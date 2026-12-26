use std::collections::BTreeSet;
use std::future::ready;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use match_core::ContractId;
use match_raft::{
    DeliveryFuture, DownstreamRecord, DownstreamSession, DownstreamSink, GroupId, Route, Routing,
};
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

#[derive(Debug, Clone)]
pub struct Topics {
    pub reports: Vec<String>,
    pub trades: Option<String>,
}

impl Topics {
    fn all(&self) -> impl Iterator<Item = &String> {
        self.reports.iter().chain(&self.trades)
    }
}

pub struct KafkaDownstream {
    client: ClientConfig,
    topics: Topics,
    routing: Routing,
    partitions: NonZeroU32,
}

impl KafkaDownstream {
    pub fn new(mut client: ClientConfig, topics: Topics, partitions: u32) -> Result<Arc<Self>> {
        let shards = NonZeroU64::new(topics.reports.len() as u64);
        let report_shards = shards.context("at least one report topic is required")?;
        let partitions = NonZeroU32::new(partitions);
        let partitions = partitions.context("at least one partition is required")?;
        ensure!(
            topics.reports.len() == 1 || topics.trades.is_some(),
            "sharded report topics need a trades topic"
        );
        let mut names = BTreeSet::new();
        for topic in topics.all() {
            ensure!(names.insert(topic), "topic {topic} is used twice");
        }
        let routing = Routing {
            report_shards,
            trades: topics.trades.is_some(),
        };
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
            topics,
            routing,
            partitions,
        }))
    }

    fn partition(&self, contract: ContractId) -> i32 {
        (contract % self.partitions) as i32
    }

    pub async fn check_topics(&self, max_record_bytes: usize) -> Result<()> {
        let mut problems = vec![];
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
        for topic in self.topics.all() {
            let found = self.topic_problems(topic, batch).await?;
            problems.extend(found.into_iter().map(|found| format!("{topic}: {found}")));
        }
        ensure!(
            problems.is_empty(),
            "topics are not safe for delivery: {}",
            problems.join("; ")
        );
        Ok(())
    }

    async fn topic_problems(&self, topic: &str, batch: usize) -> Result<Vec<String>> {
        let admin: AdminClient<DefaultClientContext> = self.client.create()?;
        let options = AdminOptions::new().request_timeout(Some(CHECK_TIMEOUT));
        let resource = ResourceSpecifier::Topic(topic);
        let described = admin.describe_configs([&resource], &options).await?;
        let settings = described
            .into_iter()
            .next()
            .context("no topic settings")??;
        let setting = |name| settings.get(name).and_then(|entry| entry.value.as_deref());
        let number = |name| setting(name).and_then(|value| value.parse::<usize>().ok());

        let name = topic.to_owned();
        let fetch = move || admin.inner().fetch_metadata(Some(&name), CHECK_TIMEOUT);
        let metadata = tokio::task::spawn_blocking(fetch).await??;
        let found = metadata.topics()[0].partitions();

        let mut problems = vec![];
        let in_sync = number("min.insync.replicas");
        if in_sync.is_some_and(|n| n < 2) {
            problems.push("min.insync.replicas must be at least 2".to_owned());
        }
        for id in 0..self.partitions.get() as i32 {
            match found.iter().find(|partition| partition.id() == id) {
                None => problems.push(format!("partition {id} is missing")),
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
        if number("max.message.bytes").is_some_and(|limit| limit < batch) {
            problems.push(format!("max.message.bytes must be at least {batch}"));
        }
        Ok(problems)
    }
}

impl DownstreamSink for KafkaDownstream {
    fn routing(&self) -> Routing {
        self.routing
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
        let topics = &self.downstream.topics;
        let topic = match record.route {
            Route::Reports { shard } => &topics.reports[shard as usize],
            Route::Trades => topics.trades.as_ref().context("no trades topic")?,
        };
        let message = FutureRecord::<(), [u8]>::to(topic)
            .partition(self.downstream.partition(record.contract_id))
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
