use std::collections::BTreeSet;
use std::time::Instant;

use match_server::{Kafka, KafkaDownstream};
use rdkafka::admin::TopicReplication::Fixed;
use rdkafka::admin::{AdminClient, AdminOptions, AlterConfig, NewTopic, ResourceSpecifier};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::mocking::MockCluster;
use rdkafka::producer::DefaultProducerContext;
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr::*};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};

use super::*;

const PATIENCE: Duration = Duration::from_secs(15);
const TOPIC: &str = "events";

type Broker = MockCluster<'static, DefaultProducerContext>;

fn settings(servers: &str, topic: &str, check_topic: bool, extra: &[(&str, &str)]) -> Kafka {
    let common = [("bootstrap.servers", servers), ("batch.num.messages", "1")];
    let client = common.iter().chain(extra);
    Kafka {
        client: client.map(|&(k, v)| (k.to_owned(), v.to_owned())).collect(),
        topic: topic.to_owned(),
        check_topic,
    }
}

async fn broker(brokers: i32, rtt_ms: u64) -> (Broker, Arc<KafkaDownstream>) {
    let broker = MockCluster::new(brokers).unwrap();
    broker.create_topic(TOPIC, 1, brokers).unwrap();
    let rtt = Duration::from_millis(rtt_ms);
    broker.broker_round_trip_time(1, rtt).unwrap();
    broker.partition_leader(TOPIC, 0, Some(1)).unwrap();
    let settings = settings(&broker.bootstrap_servers(), TOPIC, false, &[]);
    let kafka = KafkaDownstream::connect(settings, 900_000).await.unwrap();
    (broker, kafka)
}

fn net() -> Net {
    Net::new().listing([1, 2].map(|id| (id, Default::default())).into())
}

fn records_of(max_bytes: usize) -> impl Fn(&mut GroupOptions) {
    move |opts| opts.relay_config.max_record_bytes = max_bytes
}

fn asks(ids: std::ops::RangeInclusive<u64>) -> Vec<MatchCommand> {
    ids.map(|id| gtc(id, Ask, 100 + (id % 50) as i64, 1))
        .collect()
}

async fn confirm(g: Group<'_>, index: u64) {
    wait_until!(PATIENCE, g.watermark() >= index);
}

fn failures(n: &MultiRaftNode) -> u64 {
    stats(n).downstream_session_failures
}

#[derive(Default)]
struct History(BTreeMap<(u32, u64), MatchCommand>);

impl History {
    async fn submit(&mut self, g: Group<'_>, contract: u32, cmds: Vec<MatchCommand>) -> u64 {
        let replies = join_all(cmds.iter().map(|&cmd| g.on(contract, cmd))).await;
        let last = replies.iter().map(|r| r.log_index).max().unwrap();
        let ran = replies.into_iter().map(|r| (contract, r.last_seq));
        self.0.extend(ran.zip(cmds));
        last
    }

    async fn check(&self, servers: &str, topic: &str) -> Consumed {
        let seen = consume(servers, topic).await;
        let expected = [1, 2].map(|contract| {
            let ran = self.0.range((contract, 0)..(contract + 1, 0));
            replay(contract, &ran.map(|(_, &cmd)| cmd).collect::<Vec<_>>())
        });
        assert_eq!(seen.mq.untimed(), expected.concat());
        seen
    }
}

#[derive(Default)]
pub(super) struct Consumed {
    pub mq: Mq,
    messages: usize,
    largest: usize,
    terms: BTreeSet<u64>,
}

pub(super) async fn consume(servers: &str, topic: &str) -> Consumed {
    let mut client = ClientConfig::new();
    client
        .set("bootstrap.servers", servers)
        .set("group.id", "test");
    let consumer: BaseConsumer = client.create().unwrap();
    let mut start = TopicPartitionList::new();
    let added = start.add_partition_offset(topic, 0, Offset::Beginning);
    added.unwrap();
    consumer.assign(&start).unwrap();
    let topic = topic.to_owned();
    let read = move || {
        let mut seen = Consumed::default();
        let deadline = Instant::now() + PATIENCE;
        let (_, end) = consumer.fetch_watermarks(&topic, 0, PATIENCE).unwrap();
        let mut next = 0;
        while next < end {
            assert!(Instant::now() < deadline, "stops at {next} of {end}");
            let Some(message) = consumer.poll(Duration::from_millis(100)) else {
                continue;
            };
            let message = message.unwrap();
            let payload = message.payload().unwrap();
            seen.mq.deliver(payload).unwrap();
            seen.messages += 1;
            seen.largest = seen.largest.max(payload.len());
            let batch = EventBatch::decode(payload).unwrap();
            seen.terms.insert(batch.leader_term);
            next = message.offset() + 1;
        }
        seen
    };
    tokio::task::spawn_blocking(read).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bursts_are_merged_split_by_size_and_decoded_without_loss() {
    let (broker, kafka) = broker(1, 100).await;
    let net = net();
    let nodes = net
        .start([Voter], records_of(20_000), |_| kafka.clone())
        .await;
    let [g] = groups(&nodes);
    let mut history = History::default();
    let (max, high) = (u64::MAX, 1 << 40);
    for cmd in [
        gtc(max, Ask, high, 7),
        gtc(max, Ask, high, 7),
        place(max - 1, Bid, high, 3, Ioc),
        place(max - 2, Bid, high, 1, PostOnly),
        by_user(max, gtc(max - 3, Bid, high, 2)),
        amend(max - 3, max, high, max),
        cancel(max - 3, 9),
        cancel(max - 3, max),
    ] {
        history.submit(g, 2, vec![at(1, cmd)]).await;
    }
    let mut last = 0;
    for start in [1, 2_001, 4_001] {
        last = history.submit(g, 1, asks(start..=start + 1_999)).await;
    }
    confirm(g, last).await;
    let seen = history.check(&broker.bootstrap_servers(), TOPIC).await;
    assert_eq!(seen.mq.store.lock().duplicates, 0);
    assert!(
        (19_001..=20_000).contains(&seen.largest),
        "{}",
        seen.largest
    );
    assert!(seen.messages < 40, "{} messages", seen.messages);
    let unsupported = settings("", TOPIC, false, &[("compression.type", "unknown")]);
    let refused = KafkaDownstream::connect(unsupported, 900_000).await;
    assert!(refused.is_err());
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broker_outage_neither_blocks_matching_nor_fails_the_session() {
    let (broker, kafka) = broker(1, 5).await;
    let net = net();
    let nodes = net.start([Voter], plain, |_| kafka.clone()).await;
    let [g] = groups(&nodes);
    let mut history = History::default();
    let ready = history.submit(g, 1, asks(1..=100)).await;
    confirm(g, ready).await;

    broker.broker_down(1).unwrap();
    let down = Instant::now();
    history.submit(g, 1, asks(101..=300)).await;
    sleep(Duration::from_secs(3)).await;
    let cancels = (1..=200).map(|id| cancel(id, id)).collect();
    let held = history.submit(g, 1, cancels).await;
    assert!(down.elapsed() < Duration::from_secs(5) && g.watermark() < held);

    broker.broker_up(1).unwrap();
    let last = history.submit(g, 1, asks(301..=400)).await;
    confirm(g, last).await;
    history.check(&broker.bootstrap_servers(), TOPIC).await;
    assert_eq!(failures(&nodes[0]), 0);
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permanently_rejected_message_is_resent_before_any_later_event() {
    let (broker, kafka) = broker(1, 100).await;
    let net = net();
    let nodes = net.start([Voter], records_of(300), |_| kafka.clone()).await;
    let [g] = groups(&nodes);
    let mut history = History::default();
    let reject = |error| broker.request_errors(RDKafkaApiKey::Produce, &[error]);

    reject(RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE);
    let burst = history.submit(g, 1, asks(1..=200)).await;
    confirm(g, burst).await;
    assert_eq!(failures(&nodes[0]), 1);

    reject(RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED);
    history.submit(g, 1, asks(201..=201)).await;
    wait_until!(failures(&nodes[0]) == 2);
    let last = history.submit(g, 1, asks(202..=400)).await;
    confirm(g, last).await;
    assert_eq!(failures(&nodes[0]), 2);
    history.check(&broker.bootstrap_servers(), TOPIC).await;
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frozen_broker_is_abandoned_once_another_broker_leads_the_partition() {
    let (broker, kafka) = broker(2, 5).await;
    let net = net();
    let nodes = net.start([Voter], plain, |_| kafka.clone()).await;
    let [g] = groups(&nodes);
    let mut history = History::default();
    let ready = history.submit(g, 1, asks(1..=1)).await;
    confirm(g, ready).await;

    let frozen = Duration::from_secs(60);
    broker.broker_round_trip_time(1, frozen).unwrap();
    let last = history.submit(g, 1, asks(2..=100)).await;
    broker.partition_leader(TOPIC, 0, Some(2)).unwrap();
    confirm(g, last).await;
    broker.broker_round_trip_time(1, Duration::ZERO).unwrap();
    history.check(&broker.bootstrap_servers(), TOPIC).await;
    assert_eq!(failures(&nodes[0]), 0);
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_leader_resends_in_flight_events_while_the_old_leader_is_isolated() {
    let (broker, kafka) = broker(1, 200).await;
    let net = net();
    let nodes = net
        .start(VOTERS, records_of(5_000), |_| kafka.clone())
        .await;
    let all = groups(&nodes);
    let mut history = History::default();
    let (mut last, mut alive) = (0, 0);
    for round in 0..3 {
        let leader = wait_for_leader(&all[alive].raft, PATIENCE).await.unwrap();
        let g = all[leader as usize - 1];
        let first = round * 2_000 + 1;
        last = history.submit(g, 1, asks(first..=first)).await;
        confirm(g, last).await;
        for contract in [1, 2] {
            last = history
                .submit(g, contract, asks(first + 1..=first + 1_000))
                .await;
        }
        assert!(g.watermark() < last);
        net.isolate(leader);
        sleep(Duration::from_millis(300)).await;
        alive = leader as usize % 3;
        let raft = &all[alive].raft;
        wait_until!(
            PATIENCE,
            raft.current_leader().await.is_some_and(|l| l != leader)
        );
        net.heal(leader);
    }
    for g in all {
        confirm(g, last).await;
        wait_until!(g.pending() == 0);
    }
    broker.broker_round_trip_time(1, Duration::ZERO).unwrap();
    let seen = history.check(&broker.bootstrap_servers(), TOPIC).await;
    assert!(seen.mq.store.lock().duplicates > 0 && seen.terms.len() >= 3);
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs three real brokers in MATCH_E2E_KAFKA_BROKERS"]
async fn real_cluster_refuses_unsafe_topics_and_delivers_without_a_gap() {
    let servers = std::env::var("MATCH_E2E_KAFKA_BROKERS").unwrap();
    let name = format!("match-e2e-{}", std::process::id());
    let fragile = format!("{name}-fragile");
    let mut client = ClientConfig::new();
    let admin: AdminClient<DefaultClientContext> =
        client.set("bootstrap.servers", &servers).create().unwrap();
    let options = AdminOptions::new();
    let topics = [
        NewTopic::new(&name, 1, Fixed(3)).set("max.message.bytes", "2000"),
        NewTopic::new(&fragile, 1, Fixed(1)).set("cleanup.policy", "compact"),
    ];
    let created = admin.create_topics(&topics, &options).await;
    assert!(created.unwrap().iter().all(Result::is_ok));
    sleep(Duration::from_secs(1)).await;
    let plain = |topic, check| settings(&servers, topic, check, &[("compression.type", "none")]);
    for (topic, record_bytes, problems) in [
        (
            &fragile,
            900_000,
            ["more replicas", "must not include compact"],
        ),
        (
            &name,
            999_999,
            ["too small for the Relay", "max.message.bytes must not"],
        ),
    ] {
        let refused = KafkaDownstream::connect(plain(topic, true), record_bytes).await;
        let refused = refused.err().unwrap().to_string();
        assert!(problems.iter().all(|p| refused.contains(p)), "{refused}");
    }

    let kafka = KafkaDownstream::connect(plain(&name, false), 900_000).await;
    let kafka = kafka.unwrap();
    let net = net();
    let nodes = net
        .start([Voter], records_of(2_500), |_| kafka.clone())
        .await;
    let [g] = groups(&nodes);
    let mut history = History::default();
    let ready = history.submit(g, 1, asks(1..=1)).await;
    confirm(g, ready).await;
    let last = history.submit(g, 1, asks(2..=300)).await;
    wait_until!(PATIENCE, failures(&nodes[0]) >= 3);
    assert!(g.watermark() < last);
    let safe = AlterConfig::new(ResourceSpecifier::Topic(&name))
        .set("max.message.bytes", "1048576")
        .set("min.insync.replicas", "2");
    let altered = admin.alter_configs([&safe], &options).await.unwrap();
    altered[0].as_ref().unwrap();
    confirm(g, last).await;
    let checked = KafkaDownstream::connect(plain(&name, true), 900_000).await;
    assert!(checked.is_ok());
    let last = history.submit(g, 2, asks(1..=2_000)).await;
    confirm(g, last).await;
    history.check(&servers, &name).await;
    stop(nodes).await;
    let deleted = admin.delete_topics(&[&*name, &*fragile], &options).await;
    deleted.unwrap();
}
