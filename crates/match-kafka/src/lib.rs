use std::collections::BTreeMap;
use std::sync::Arc;

use match_core::ContractId;
use match_raft::{DeliveryFuture, DownstreamRecord, DownstreamSession, DownstreamSink, GroupId};
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};

const DELIVERY_SETTINGS: [(&str, &str); 5] = [
    ("enable.idempotence", "true"),
    ("enable.gapless.guarantee", "true"),
    ("acks", "all"),
    ("message.timeout.ms", "0"),
    ("linger.ms", "0"),
];

pub struct KafkaDownstream {
    client: ClientConfig,
    topic: Arc<str>,
    partitions: BTreeMap<ContractId, i32>,
}

impl KafkaDownstream {
    pub fn new(
        mut client: ClientConfig,
        topic: &str,
        partitions: BTreeMap<ContractId, i32>,
    ) -> Arc<Self> {
        if client.get("compression.type").is_none() && client.get("compression.codec").is_none() {
            client.set("compression.type", "lz4");
        }
        if client.get("reconnect.backoff.max.ms").is_none() {
            client.set("reconnect.backoff.max.ms", "1000");
        }
        for (key, value) in DELIVERY_SETTINGS {
            client.set(key, value);
        }
        Arc::new(Self {
            client,
            topic: topic.into(),
            partitions,
        })
    }
}

impl DownstreamSink for KafkaDownstream {
    fn supports(&self, contract_id: ContractId) -> bool {
        self.partitions.contains_key(&contract_id)
    }

    fn open(self: Arc<Self>, _: GroupId) -> anyhow::Result<Box<dyn DownstreamSession>> {
        Ok(Box::new(KafkaSession {
            producer: Some(self.client.create()?),
            downstream: self,
            failed: false,
        }))
    }
}

struct KafkaSession {
    downstream: Arc<KafkaDownstream>,
    producer: Option<FutureProducer>,
    failed: bool,
}

impl KafkaSession {
    fn enqueue(&self, record: &DownstreamRecord) -> anyhow::Result<DeliveryFuture> {
        anyhow::ensure!(!self.failed, "an earlier record of this session failed");
        let message = FutureRecord::<(), [u8]>::to(&self.downstream.topic)
            .partition(self.downstream.partitions[&record.contract_id])
            .payload(&record.payload);
        let delivery = self
            .producer
            .as_ref()
            .expect("producer lives until drop")
            .send_result(message)
            .map_err(|(error, _)| error)?;
        Ok(Box::pin(async move {
            delivery.await?.map_err(|(error, _)| error)?;
            Ok(())
        }))
    }
}

impl DownstreamSession for KafkaSession {
    fn send(&mut self, record: DownstreamRecord) -> DeliveryFuture {
        self.enqueue(&record).unwrap_or_else(|error| {
            self.failed = true;
            Box::pin(std::future::ready(Err(error)))
        })
    }
}

impl Drop for KafkaSession {
    fn drop(&mut self) {
        let producer = self.producer.take();
        std::thread::spawn(move || drop(producer));
    }
}
