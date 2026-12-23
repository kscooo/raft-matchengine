use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures::future::join_all;
use match_core::MatchCommand::{self, CancelOrder, PlaceLimit, PlaceMarket};
use match_core::Side::{self, *};
use match_core::TimeInForce::{self, *};
use match_core::{ContractId, ContractRules, MatchEvent, OrderBook, RaftResponse};
use match_events::EventBatch;
use match_kafka::KafkaDownstream;
use match_raft::metrics::GroupSnapshot;
use match_raft::{
    BatcherError, ContractGroupHandle, GroupOptions, GrpcRouter, MultiRaftNode, NodeRole,
    wait_for_leader,
};
use rdkafka::admin::TopicReplication::Fixed;
use rdkafka::admin::{AdminClient, AdminOptions, AlterConfig, NewTopic, ResourceSpecifier};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::mocking::MockCluster;
use rdkafka::producer::DefaultProducerContext;
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr::*};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use tempfile::TempDir;
use tokio::time::{Instant, sleep, timeout};

const WAIT: Duration = Duration::from_secs(15);
const TOPIC: &str = "events";
const MARKETS: [(ContractId, i32); 2] = [(1, 0), (2, 1)];

type Broker = MockCluster<'static, DefaultProducerContext>;

macro_rules! wait_until {
    ($condition:expr) => {
        timeout(WAIT, async {
            while !($condition) {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect(stringify!($condition))
    };
}

fn broker(rtt_ms: u64) -> (Broker, Arc<KafkaDownstream>) {
    let broker = MockCluster::new(1).unwrap();
    broker.create_topic(TOPIC, 2, 1).unwrap();
    let rtt = Duration::from_millis(rtt_ms);
    broker.broker_round_trip_time(1, rtt).unwrap();
    let mut client = ClientConfig::new();
    client.set("bootstrap.servers", broker.bootstrap_servers());
    client.set("batch.num.messages", "1");
    let kafka = KafkaDownstream::new(client, TOPIC, MARKETS.into()).unwrap();
    (broker, kafka)
}

struct Topic {
    servers: String,
    name: String,
}

impl From<&Broker> for Topic {
    fn from(broker: &Broker) -> Self {
        broker.broker_round_trip_time(1, Duration::ZERO).unwrap();
        Self {
            servers: broker.bootstrap_servers(),
            name: TOPIC.into(),
        }
    }
}

struct Cluster {
    nodes: Vec<MultiRaftNode>,
    addrs: Vec<SocketAddr>,
    dir: TempDir,
}

fn options(group_id: u32, contracts: &[ContractId], dir: &TempDir) -> GroupOptions {
    let contracts = contracts.iter().map(|&id| (id, ContractRules::default()));
    GroupOptions::new(group_id, contracts.collect(), NodeRole::Voter, dir.path())
}

impl Cluster {
    async fn start(
        voters: u64,
        kafka: &Arc<KafkaDownstream>,
        configure: impl Fn(&mut GroupOptions),
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (mut nodes, mut addrs) = (vec![], vec![]);
        for id in 1..=voters {
            let mut n = MultiRaftNode::new(id, GrpcRouter::default());
            let mut opts = options(1, &[1, 2], &dir);
            configure(&mut opts);
            let added = n.add_contract_group(opts, Some(kafka.clone()), None);
            added.await.unwrap();
            let served = n.serve("127.0.0.1:0".parse().unwrap()).await;
            addrs.push(served.unwrap().0);
            nodes.push(n);
        }
        let cluster = Self { nodes, addrs, dir };
        cluster.route(None);
        let started = cluster.nodes[0].bootstrap_group(1, (1..=voters).collect(), [].into());
        started.await.unwrap();
        cluster
    }

    fn route(&self, isolated: Option<u64>) {
        for n in &self.nodes {
            for (id, &addr) in (1..).zip(&self.addrs) {
                let cut = isolated.is_some_and(|cut| cut == id || cut == n.node_id);
                let dead = "127.0.0.1:1".parse().unwrap();
                n.router.add_peer(id, if cut { dead } else { addr });
            }
        }
    }

    fn group(&self) -> &ContractGroupHandle {
        self.nodes[0].group(1).unwrap()
    }

    fn stats(&self) -> GroupSnapshot {
        self.nodes[0].telemetry.snapshot().remove(&1).unwrap()
    }

    async fn stop(self) {
        for n in self.nodes {
            n.shutdown().await;
        }
    }
}

fn limit(
    order_id: u64,
    user_id: u64,
    side: Side,
    price: i64,
    qty: u64,
    tif: TimeInForce,
) -> MatchCommand {
    PlaceLimit {
        order_id,
        user_id,
        side,
        price,
        qty,
        tif,
        timestamp_ns: 1,
    }
}

fn ask(id: u64) -> MatchCommand {
    limit(id, id, Ask, 100 + (id % 50) as i64, 1, Gtc)
}

fn cancel(order_id: u64, user_id: u64) -> MatchCommand {
    CancelOrder { order_id, user_id }
}

async fn confirm(g: &ContractGroupHandle, index: u64) {
    wait_until!(g.state_machine.confirmed_watermark() >= index);
}

#[derive(Default)]
struct History(BTreeMap<ContractId, Vec<(RaftResponse, MatchCommand)>>);

impl History {
    fn add(&mut self, contract: ContractId, reply: RaftResponse, cmd: MatchCommand) {
        self.0.entry(contract).or_default().push((reply, cmd));
    }

    async fn submit(
        &mut self,
        g: &ContractGroupHandle,
        contract: ContractId,
        cmds: impl IntoIterator<Item = MatchCommand>,
    ) -> u64 {
        let send = async |cmd| (timeout(WAIT, g.batcher.submit(contract, cmd)).await, cmd);
        let mut last = 0;
        for (reply, cmd) in join_all(cmds.into_iter().map(send)).await {
            let reply = reply.unwrap().unwrap();
            last = last.max(reply.applied_log_index);
            self.add(contract, reply, cmd);
        }
        last
    }

    async fn check(&mut self, topic: impl Into<Topic>, contract: ContractId) -> Consumed {
        let commands = self.0.get_mut(&contract).unwrap();
        commands.sort_by_key(|(r, _)| r.last_seq);
        let mut book = OrderBook::new(contract, 64);
        let mut events = vec![];
        for &(_, cmd) in commands.iter() {
            book.execute(cmd, &mut events);
        }
        let seen = consume(topic.into(), contract, events.len()).await;
        assert_eq!(seen.events, events);
        seen
    }
}

#[derive(Default)]
struct Consumed {
    events: Vec<MatchEvent>,
    duplicates: usize,
    messages: usize,
    largest: usize,
    terms: BTreeSet<u64>,
}

async fn consume(topic: Topic, contract: ContractId, count: usize) -> Consumed {
    let mut config = ClientConfig::new();
    config.set("bootstrap.servers", topic.servers);
    let consumer: BaseConsumer = config.set("group.id", "test").create().unwrap();
    let mut assignment = TopicPartitionList::new();
    let partition = BTreeMap::from(MARKETS)[&contract];
    let added = assignment.add_partition_offset(&topic.name, partition, Offset::Beginning);
    added.unwrap();
    consumer.assign(&assignment).unwrap();
    let read = move || {
        let mut seen = Consumed::default();
        let deadline = Instant::now() + WAIT;
        let mut quiet = 0;
        while seen.events.len() < count || quiet < 5 {
            assert!(Instant::now() < deadline, "{} events", seen.events.len());
            let Some(message) = consumer.poll(Duration::from_millis(100)) else {
                quiet += 1;
                continue;
            };
            quiet = 0;
            let message = message.unwrap();
            let payload = message.payload().unwrap();
            let batch = EventBatch::decode(payload).unwrap();
            assert_eq!(batch.contract_id, contract);
            seen.messages += 1;
            seen.largest = seen.largest.max(payload.len());
            seen.terms.insert(batch.leader_term);
            for event in batch.events {
                let next = seen.events.len() as u64 + 1;
                assert!(event.seq() <= next, "expected {next}, got {}", event.seq());
                if event.seq() == next {
                    seen.events.push(event);
                } else {
                    assert_eq!(seen.events[event.seq() as usize - 1], event);
                    seen.duplicates += 1;
                }
            }
        }
        seen
    };
    tokio::task::spawn_blocking(read).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bursts_are_merged_split_by_size_and_decoded_without_loss() {
    let (broker, kafka) = broker(100);
    let small = |opts: &mut GroupOptions| opts.relay_config.max_record_bytes = 20_000;
    let cluster = Cluster::start(1, &kafka, small).await;
    let g = cluster.group();
    let mut history = History::default();
    let max = u64::MAX;
    let high = 1 << 40;
    let script = [
        limit(max, max, Ask, high, 7, Gtc),
        limit(max, max, Ask, high, 7, Gtc),
        limit(max - 1, 1, Bid, high, 3, Ioc),
        limit(max - 2, 2, Bid, high, 9, Fok),
        limit(max - 3, 2, Bid, high, 1, PostOnly),
        limit(max - 4, max, Bid, high, 2, Gtc),
        limit(max - 5, 3, Bid, 5, 4, Ioc),
        PlaceMarket {
            order_id: max - 6,
            user_id: 3,
            side: Bid,
            qty: 1,
            slippage_bps: 0,
            price_limit: None,
            timestamp_ns: 1,
        },
        cancel(max, 9),
        cancel(max, max),
        limit(max - 7, 4, Bid, 0, 1, Gtc),
        limit(max - 8, 4, Bid, 5, 0, Gtc),
        limit(max - 9, 4, Bid, 5, 6, Gtc),
        cancel(max - 9, 4),
    ];
    for cmd in script {
        history.submit(g, 2, [cmd]).await;
    }
    let mut last = 0;
    for start in [1, 2_001, 4_001] {
        last = history.submit(g, 1, (start..start + 2_000).map(ask)).await;
    }
    confirm(g, last).await;
    assert_eq!(g.state_machine.pending_len(), 0);
    let burst = history.check(&broker, 1).await;
    let script = history.check(&broker, 2).await;
    assert_eq!((burst.duplicates, script.duplicates), (0, 0));
    assert!((19_001..=20_000).contains(&burst.largest) && script.largest <= 20_000);
    assert!(burst.messages < 40, "{} messages", burst.messages);

    let mut stray = MultiRaftNode::new(9, GrpcRouter::default());
    let opts = options(3, &[3], &cluster.dir);
    let refused = stray.add_contract_group(opts, Some(kafka), None).await;
    let error = refused.err().unwrap().to_string();
    assert!(error.contains("no destination for contract 3"), "{error}");
    let mut unsupported = ClientConfig::new();
    unsupported.set("compression.type", "unknown");
    assert!(KafkaDownstream::new(unsupported, TOPIC, MARKETS.into()).is_err());
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broker_outage_pauses_new_orders_and_resumes_without_a_gap() {
    let (broker, kafka) = broker(5);
    let tight = |opts: &mut GroupOptions| opts.relay_config.order_reject_bytes = 100_000;
    let cluster = Cluster::start(1, &kafka, tight).await;
    let g = cluster.group();
    let mut history = History::default();
    let ready = history.submit(g, 1, (1..=100).map(ask)).await;
    confirm(g, ready).await;

    broker.broker_down(1).unwrap();
    let mut id = 101;
    let lagging = async {
        loop {
            match g.batcher.submit(1, ask(id)).await {
                Ok(r) => history.add(1, r, ask(id)),
                Err(BatcherError::DownstreamLagging) => break,
                Err(e) => panic!("{e}"),
            }
            id += 1;
        }
    };
    timeout(WAIT, lagging).await.unwrap();
    let down = Instant::now();
    let cancels = |ids: std::ops::RangeInclusive<u64>| ids.map(|id| cancel(id, id));
    history.submit(g, 1, cancels(1..=100)).await;
    assert_eq!(g.state_machine.active_orders(), id as usize - 101);
    sleep(Duration::from_secs(3)).await;
    history.submit(g, 1, cancels(101..=200)).await;
    let refused = g.batcher.submit(2, ask(1)).await;
    assert!(matches!(refused, Err(BatcherError::DownstreamLagging)));
    assert!(down.elapsed() < Duration::from_secs(5));

    broker.broker_up(1).unwrap();
    wait_until!(g.batcher.submit(1, ask(id)).await.is_ok_and(|r| {
        history.add(1, r, ask(id));
        true
    }));
    let last = history.submit(g, 1, (id + 1..id + 100).map(ask)).await;
    confirm(g, last).await;
    history.check(&broker, 1).await;
    let stats = cluster.stats();
    assert_eq!(stats.downstream_session_failures, 0);
    assert!(stats.downstream_lagging_rejected >= 2);
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permanently_rejected_message_is_resent_before_any_later_event() {
    let (broker, kafka) = broker(100);
    let small = |opts: &mut GroupOptions| opts.relay_config.max_record_bytes = 300;
    let cluster = Cluster::start(1, &kafka, small).await;
    let g = cluster.group();
    let failures = || cluster.stats().downstream_session_failures;
    let mut history = History::default();
    let reject = |error| broker.request_errors(RDKafkaApiKey::Produce, &[error]);

    reject(RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE);
    let burst = history.submit(g, 1, (1..=200).map(ask)).await;
    confirm(g, burst).await;
    assert_eq!(failures(), 1);

    reject(RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED);
    history.submit(g, 1, [ask(201)]).await;
    wait_until!(failures() == 2);
    let last = history.submit(g, 1, (202..=400).map(ask)).await;
    confirm(g, last).await;
    assert_eq!(failures(), 2);
    history.check(&broker, 1).await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frozen_broker_is_abandoned_once_another_broker_leads_the_partition() {
    let broker = MockCluster::new(2).unwrap();
    broker.create_topic(TOPIC, 2, 2).unwrap();
    broker.partition_leader(TOPIC, 0, Some(1)).unwrap();
    let mut client = ClientConfig::new();
    client.set("bootstrap.servers", broker.bootstrap_servers());
    let kafka = KafkaDownstream::new(client, TOPIC, MARKETS.into()).unwrap();
    let cluster = Cluster::start(1, &kafka, |_| {}).await;
    let g = cluster.group();
    let mut history = History::default();
    let ready = history.submit(g, 1, [ask(1)]).await;
    confirm(g, ready).await;

    let frozen = Duration::from_secs(60);
    broker.broker_round_trip_time(1, frozen).unwrap();
    let last = history.submit(g, 1, (2..=100).map(ask)).await;
    broker.partition_leader(TOPIC, 0, Some(2)).unwrap();
    confirm(g, last).await;
    history.check(&broker, 1).await;
    let stats = cluster.stats();
    assert_eq!(stats.downstream_session_failures, 0);
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_leader_resends_in_flight_events_while_the_old_leader_is_isolated() {
    let (broker, kafka) = broker(200);
    let small = |opts: &mut GroupOptions| opts.relay_config.max_record_bytes = 5_000;
    let cluster = Cluster::start(3, &kafka, small).await;
    let nodes = cluster.nodes.iter();
    let all: Vec<_> = nodes.map(|n| n.group(1).unwrap()).collect();
    let mut history = History::default();
    let (mut id, mut last, mut alive) = (1, 0, 0);
    for _ in 0..3 {
        let leader = wait_for_leader(&all[alive].raft, WAIT).await.unwrap();
        let g = all[leader as usize - 1];
        for contract in [1, 2] {
            last = history.submit(g, contract, [ask(id)]).await;
        }
        confirm(g, last).await;
        for contract in [1, 2] {
            let burst = (id + 1..=id + 1_000).map(ask);
            last = history.submit(g, contract, burst).await;
        }
        id += 1_001;
        assert!(g.state_machine.confirmed_watermark() < last);
        cluster.route(Some(leader));
        sleep(Duration::from_millis(300)).await;
        alive = leader as usize % 3;
        let raft = &all[alive].raft;
        wait_until!(raft.current_leader().await.is_some_and(|l| l != leader));
        cluster.route(None);
    }
    for g in all {
        confirm(g, last).await;
        wait_until!(g.state_machine.pending_len() == 0);
    }
    for contract in [1, 2] {
        let seen = history.check(&broker, contract).await;
        assert!(seen.duplicates > 0 && seen.terms.len() >= 3);
    }
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs three real brokers in MATCH_E2E_KAFKA_BROKERS"]
async fn real_cluster_refuses_unsafe_topics_and_delivers_without_a_gap() {
    let servers = std::env::var("MATCH_E2E_KAFKA_BROKERS").unwrap();
    let name = format!("match-e2e-{}", std::process::id());
    let mut client = ClientConfig::new();
    client.set("bootstrap.servers", &servers);
    let admin: AdminClient<DefaultClientContext> = client.create().unwrap();
    let options = AdminOptions::new();
    let topic = NewTopic::new(&name, 2, Fixed(3)).set("max.message.bytes", "2000");
    let fragile_name = format!("{name}-fragile");
    let fragile = NewTopic::new(&fragile_name, 1, Fixed(1)).set("cleanup.policy", "compact");
    let created = admin.create_topics([&topic, &fragile], &options).await;
    assert!(created.unwrap().iter().all(Result::is_ok));
    client.set("compression.type", "none");
    client.set("batch.num.messages", "1");
    let kafka = KafkaDownstream::new(client.clone(), &name, MARKETS.into()).unwrap();
    let elsewhere = KafkaDownstream::new(client.clone(), &name, [(1, 0), (9, 7)].into()).unwrap();
    let fragile = KafkaDownstream::new(client, &fragile_name, [(1, 0)].into()).unwrap();

    sleep(Duration::from_secs(1)).await;
    let refused = fragile.check_topic(900_000).await.unwrap_err().to_string();
    assert!(refused.contains("partition 0 has too few replicas"));
    assert!(refused.contains("must not include compact"));
    let refused = elsewhere
        .check_topic(999_999)
        .await
        .unwrap_err()
        .to_string();
    for problem in [
        "partition 7 of contract 9 is missing",
        "message.max.bytes 1000000 is too small",
        "max.message.bytes must be at least 1000000",
    ] {
        assert!(refused.contains(problem), "{refused}");
    }

    let oversized = |opts: &mut GroupOptions| opts.relay_config.max_record_bytes = 2_500;
    let cluster = Cluster::start(1, &kafka, oversized).await;
    let g = cluster.group();
    let failures = || cluster.stats().downstream_session_failures;
    let mut history = History::default();
    let ready = history.submit(g, 1, [ask(1)]).await;
    confirm(g, ready).await;
    let last = history.submit(g, 1, (2..=300).map(ask)).await;
    wait_until!(failures() >= 3);
    assert!(g.state_machine.confirmed_watermark() < last);
    let safe = AlterConfig::new(ResourceSpecifier::Topic(&name))
        .set("max.message.bytes", "1048576")
        .set("min.insync.replicas", "2");
    let altered = admin.alter_configs([&safe], &options).await.unwrap();
    altered[0].as_ref().unwrap();
    confirm(g, last).await;
    kafka.check_topic(900_000).await.unwrap();
    let topic = Topic {
        servers,
        name: name.clone(),
    };
    history.check(topic, 1).await;
    cluster.stop().await;
    admin
        .delete_topics(&[&name, &fragile_name], &options)
        .await
        .unwrap();
}
