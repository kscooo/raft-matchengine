use std::collections::BTreeMap;
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use match_core::ContractId;
use match_raft::{DeliveryFuture, DownstreamRecord, DownstreamSession, DownstreamSink, GroupId};
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, ResourceSpecifier};
use rdkafka::client::DefaultClientContext;
use rdkafka::producer::{FutureProducer, FutureRecord};

const DELIVERY_SETTINGS: [(&str, &str); 5] = [
    ("enable.idempotence", "true"),
    ("enable.gapless.guarantee", "true"),
    ("acks", "all"),
    ("message.timeout.ms", "0"),
    ("linger.ms", "0"),
];
const DEFAULT_SETTINGS: [(&str, &str); 3] = [
    ("message.max.bytes", "1000000"),
    ("socket.timeout.ms", "5000"),
    ("reconnect.backoff.max.ms", "1000"),
];
const RECORD_OVERHEAD: usize = 1_000;
const CHECK_TIMEOUT: Duration = Duration::from_secs(10);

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
    ) -> Result<Arc<Self>> {
        if client.get("compression.type").is_none() && client.get("compression.codec").is_none() {
            client.set("compression.type", "lz4");
        }
        for (key, value) in DEFAULT_SETTINGS {
            if client.get(key).is_none() {
                client.set(key, value);
            }
        }
        for (key, value) in DELIVERY_SETTINGS {
            client.set(key, value);
        }
        client.create_native_config()?;
        Ok(Arc::new(Self {
            client,
            topic: topic.into(),
            partitions,
        }))
    }

    pub async fn check_topic(&self, max_record_bytes: usize) -> Result<()> {
        let admin: AdminClient<DefaultClientContext> = self.client.create()?;
        let options = AdminOptions::new().request_timeout(Some(CHECK_TIMEOUT));
        let resource = ResourceSpecifier::Topic(&self.topic);
        let described = admin.describe_configs([&resource], &options).await?;
        let settings = described
            .into_iter()
            .next()
            .context("no topic settings")??;
        let setting = |name| settings.get(name).and_then(|entry| entry.value.as_deref());
        let number = |name| setting(name).and_then(|value| value.parse::<usize>().ok());

        let topic = self.topic.clone();
        let fetch = move || admin.inner().fetch_metadata(Some(&topic), CHECK_TIMEOUT);
        let metadata = tokio::task::spawn_blocking(fetch).await??;
        let found = metadata.topics()[0].partitions();

        let mut problems = vec![];
        let in_sync = number("min.insync.replicas");
        if in_sync.is_some_and(|n| n < 2) {
            problems.push("min.insync.replicas must be at least 2".to_owned());
        }
        for (contract, id) in &self.partitions {
            match found.iter().find(|partition| partition.id() == *id) {
                None => problems.push(format!("partition {id} of contract {contract} is missing")),
                Some(partition) if partition.replicas().len() <= in_sync.unwrap_or(2).max(2) => {
                    problems.push(format!("partition {id} has too few replicas"));
                }
                Some(_) => {}
            }
        }
        if setting("cleanup.policy").is_some_and(|policy| policy.contains("compact")) {
            problems.push("cleanup.policy must not include compact".to_owned());
        }
        for name in ["unclean.leader.election.enable", "write.caching"] {
            if setting(name) == Some("true") {
                problems.push(format!("{name} must be false"));
            }
        }
        let batch: usize = self
            .client
            .get("message.max.bytes")
            .unwrap_or("0")
            .parse()?;
        if max_record_bytes + RECORD_OVERHEAD > batch {
            problems.push(format!(
                "message.max.bytes {batch} is too small for the Relay"
            ));
        }
        if number("max.message.bytes").is_some_and(|limit| limit < batch) {
            problems.push(format!("max.message.bytes must be at least {batch}"));
        }
        ensure!(
            problems.is_empty(),
            "topic {} is not safe for delivery: {}",
            self.topic,
            problems.join("; ")
        );
        Ok(())
    }
}

impl DownstreamSink for KafkaDownstream {
    fn supports(&self, contract_id: ContractId) -> bool {
        self.partitions.contains_key(&contract_id)
    }

    fn open(self: Arc<Self>, _: GroupId) -> Result<Box<dyn DownstreamSession>> {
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
    fn enqueue(&self, record: &DownstreamRecord) -> Result<DeliveryFuture> {
        ensure!(!self.failed, "an earlier record of this session failed");
        let message = FutureRecord::<(), [u8]>::to(&self.downstream.topic)
            .partition(self.downstream.partitions[&record.contract_id])
            .payload(&record.payload);
        let producer = self.producer.as_ref().expect("producer lives until drop");
        let delivery = producer.send_result(message).map_err(|(error, _)| error)?;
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
            Box::pin(ready(Err(error)))
        })
    }
}

impl Drop for KafkaSession {
    fn drop(&mut self) {
        let producer = self.producer.take();
        std::thread::spawn(move || drop(producer));
    }
}
