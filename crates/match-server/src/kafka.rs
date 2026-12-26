use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use match_raft::{DeliveryFuture, DownstreamSink, Session};
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, ResourceSpecifier};
use rdkafka::client::DefaultClientContext;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde::Deserialize;

const DELIVERY_SETTINGS: [(&str, &str); 5] = [
    ("enable.idempotence", "true"),
    ("enable.gapless.guarantee", "true"),
    ("acks", "all"),
    ("message.timeout.ms", "0"),
    ("linger.ms", "0"),
];
const DEFAULT_SETTINGS: [(&str, &str); 4] = [
    ("compression.type", "lz4"),
    ("message.max.bytes", "1000000"),
    ("socket.timeout.ms", "5000"),
    ("reconnect.backoff.max.ms", "1000"),
];
const PARTITION: i32 = 0;
const RECORD_OVERHEAD: usize = 1_000;
const CHECK_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Kafka {
    pub client: BTreeMap<String, String>,
    pub topic: String,
    #[serde(default = "enabled")]
    pub check_topic: bool,
}

fn enabled() -> bool {
    true
}

pub struct KafkaDownstream {
    client: ClientConfig,
    topic: String,
}

impl KafkaDownstream {
    pub async fn connect(settings: Kafka, max_record_bytes: usize) -> Result<Arc<Self>> {
        let mut client = ClientConfig::from_iter(settings.client);
        if let Some(codec) = client.get("compression.codec").map(str::to_owned) {
            client.set("compression.type", codec);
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
        let topic = settings.topic;
        let kafka = Self { client, topic };
        if settings.check_topic {
            kafka.check_topic(max_record_bytes).await?;
        }
        Ok(Arc::new(kafka))
    }

    async fn check_topic(&self, max_record_bytes: usize) -> Result<()> {
        let admin: AdminClient<DefaultClientContext> = self.client.create()?;
        let options = AdminOptions::new().request_timeout(Some(CHECK_TIMEOUT));
        let resource = ResourceSpecifier::Topic(&self.topic);
        let described = admin.describe_configs([&resource], &options).await?;
        let settings = described.into_iter().next();
        let settings = settings.context("no topic settings")??;
        let setting = |name| settings.get(name).and_then(|entry| entry.value.as_deref());
        let number = |name| setting(name).and_then(|value| value.parse::<usize>().ok());

        let topic = self.topic.clone();
        let fetch = move || admin.inner().fetch_metadata(Some(&topic), CHECK_TIMEOUT);
        let metadata = tokio::task::spawn_blocking(fetch).await??;
        let partitions = metadata.topics()[0].partitions().iter();
        let replicas = partitions.map(|p| (p.id(), p.replicas().len()));
        let replicas = replicas.filter(|&(id, _)| id == PARTITION);
        let replicas = replicas.map(|(_, count)| count).next();

        let batch = self.client.get("message.max.bytes").unwrap_or("0");
        let batch: usize = batch.parse()?;
        let in_sync = number("min.insync.replicas");
        let enabled = |name| setting(name) == Some("true");
        let checks = [
            (
                max_record_bytes + RECORD_OVERHEAD > batch,
                "the client message.max.bytes is too small for the Relay",
            ),
            (
                in_sync.is_some_and(|n| n < 2),
                "min.insync.replicas must be at least 2",
            ),
            (
                replicas.is_none_or(|n| n <= in_sync.unwrap_or(2).max(2)),
                "partition 0 needs more replicas than min.insync.replicas",
            ),
            (
                setting("cleanup.policy").is_some_and(|policy| policy.contains("compact")),
                "cleanup.policy must not include compact",
            ),
            (
                enabled("unclean.leader.election.enable"),
                "unclean.leader.election.enable must be false",
            ),
            (enabled("write.caching"), "write.caching must be false"),
            (
                number("max.message.bytes").is_some_and(|limit| limit < batch),
                "max.message.bytes must not be below the client message.max.bytes",
            ),
        ];
        let problems = checks.iter().filter(|(found, _)| *found);
        let problems: Vec<_> = problems.map(|&(_, problem)| problem).collect();
        let (topic, found) = (&self.topic, problems.join("; "));
        ensure!(problems.is_empty(), "topic {topic} is not safe: {found}");
        Ok(())
    }
}

struct Producer(Option<FutureProducer>);

impl Drop for Producer {
    fn drop(&mut self) {
        let producer = self.0.take();
        std::thread::spawn(move || drop(producer));
    }
}

impl DownstreamSink for KafkaDownstream {
    fn open(self: Arc<Self>) -> Result<Session> {
        let producer = Producer(Some(self.client.create()?));
        Ok(Box::new(move |payload: Bytes| {
            let record = FutureRecord::<(), [u8]>::to(&self.topic);
            let record = record.partition(PARTITION).payload(&payload);
            let producer = producer.0.as_ref().expect("producer lives until drop");
            let delivery = producer.send_result(record).map_err(|(error, _)| error)?;
            let delivery: DeliveryFuture = Box::pin(async move {
                delivery.await?.map_err(|(error, _)| error)?;
                Ok(())
            });
            Ok(delivery)
        }))
    }
}
