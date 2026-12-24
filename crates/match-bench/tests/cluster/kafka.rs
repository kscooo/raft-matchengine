use std::collections::BTreeSet;
use std::time::Instant;

use futures::future::join_all;
use match_events::EventBatch;
use match_kafka::{KafkaDownstream, Topics};
use match_raft::Route;
use rdkafka::admin::TopicReplication::Fixed;
use rdkafka::admin::{AdminClient, AdminOptions, AlterConfig, NewTopic, ResourceSpecifier};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::mocking::MockCluster;
use rdkafka::producer::DefaultProducerContext;
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr::*};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};

use super::shards::Consumers;
use super::*;

const PATIENCE: Duration = Duration::from_secs(15);
const TOPIC: &str = "events";
const PARTITIONS: [(u32, i32); 2] = [(1, 0), (2, 1)];

type Broker = MockCluster<'static, DefaultProducerContext>;

fn single(topic: &str) -> Topics {
    Topics {
        reports: vec![topic.to_owned()],
        trades: None,
    }
}

fn sharded(prefix: &str) -> Topics {
    Topics {
        reports: (0..3).map(|shard| format!("{prefix}-{shard}")).collect(),
        trades: Some(format!("{prefix}-trades")),
    }
}

fn client(servers: &str) -> ClientConfig {
    let mut client = ClientConfig::new();
    client.set("bootstrap.servers", servers);
    client
}

fn broker(rtt_ms: u64) -> (Broker, Arc<KafkaDownstream>) {
    let broker = MockCluster::new(1).unwrap();
    broker.create_topic(TOPIC, 2, 1).unwrap();
    let rtt = Duration::from_millis(rtt_ms);
    broker.broker_round_trip_time(1, rtt).unwrap();
    let mut client = client(&broker.bootstrap_servers());
    client.set("batch.num.messages", "1");
    let kafka = KafkaDownstream::new(client, single(TOPIC), PARTITIONS.into()).unwrap();
    (broker, kafka)
}

fn relay(change: impl Fn(&mut RelayConfig)) -> impl Fn(&mut GroupOptions) {
    move |opts| {
        opts.contracts = PARTITIONS.map(|(id, _)| (id, Default::default())).into();
        opts.relay_config = RelayConfig::default();
        change(&mut opts.relay_config);
    }
}

fn ask(id: u64) -> MatchCommand {
    gtc(id, Ask, 100 + (id % 50) as i64, 1)
}

async fn confirm(g: Group<'_>, index: u64) {
    wait_until!(PATIENCE, g.watermark() >= index);
}

fn failures(n: &MultiRaftNode) -> u64 {
    stats(n).downstream_session_failures
}

#[derive(Default)]
struct History(BTreeMap<u32, Vec<(u64, MatchCommand)>>);

impl History {
    fn add(&mut self, contract: u32, reply: RaftResponse, cmd: MatchCommand) {
        let sent = self.0.entry(contract).or_default();
        sent.push((reply.last_seq, cmd));
    }

    async fn submit(
        &mut self,
        g: Group<'_>,
        contract: u32,
        cmds: impl IntoIterator<Item = MatchCommand>,
    ) -> u64 {
        let send = async |cmd| (g.on(contract, cmd).await, cmd);
        let mut last = 0;
        for (reply, cmd) in join_all(cmds.into_iter().map(send)).await {
            last = last.max(reply.applied_log_index);
            self.add(contract, reply, cmd);
        }
        last
    }

    fn model(&mut self, contract: u32) -> Vec<MatchEvent> {
        let sent = self.0.get_mut(&contract).unwrap();
        sent.sort_by_key(|&(seq, _)| seq);
        let cmds: Vec<_> = sent.iter().map(|&(_, cmd)| cmd).collect();
        replay(contract, &cmds)
    }

    async fn check(&mut self, broker: &Broker, contract: u32) -> Consumed {
        broker.broker_round_trip_time(1, Duration::ZERO).unwrap();
        self.check_topic(&broker.bootstrap_servers(), TOPIC, contract)
            .await
    }

    async fn check_topic(&mut self, servers: &str, topic: &str, contract: u32) -> Consumed {
        let events = self.model(contract);
        let seen = consume(servers, topic, contract, events.len()).await;
        assert_eq!(untimed(seen.events.clone()), events);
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

async fn consume(servers: &str, topic: &str, contract: u32, count: usize) -> Consumed {
    let consumer: BaseConsumer = client(servers).set("group.id", "test").create().unwrap();
    let mut assignment = TopicPartitionList::new();
    let partition = BTreeMap::from(PARTITIONS)[&contract];
    let added = assignment.add_partition_offset(topic, partition, Offset::Beginning);
    added.unwrap();
    consumer.assign(&assignment).unwrap();
    let read = move || {
        let mut seen = Consumed::default();
        let deadline = Instant::now() + PATIENCE;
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
    let net = Net::new();
    let small = relay(|config| config.max_record_bytes = 20_000);
    let nodes = net.start([Voter], small, |_| kafka.clone()).await;
    let [g] = groups(&nodes);
    let mut history = History::default();
    let (max, high) = (u64::MAX, 1 << 40);
    let limit = |id, user, side, price, qty, tif| by_user(user, place(id, side, price, qty, tif));
    let script = [
        limit(max, max, Ask, high, 7, Gtc),
        limit(max, max, Ask, high, 7, Gtc),
        limit(max - 1, 1, Bid, high, 3, Ioc),
        limit(max - 2, 2, Bid, high, 9, Fok),
        limit(max - 3, 2, Bid, high, 1, PostOnly),
        limit(max - 4, max, Bid, high, 2, Gtc),
        limit(max - 5, 3, Bid, 5, 4, Ioc),
        by_user(3, market(max - 6, Bid, 1, 0, None)),
        cancel(max, 9),
        cancel(max, max),
        limit(max - 7, 4, Bid, 0, 1, Gtc),
        limit(max - 8, 4, Bid, 5, 0, Gtc),
        limit(max - 9, 4, Bid, 5, 6, Gtc),
        cancel(max - 9, 4),
    ];
    for cmd in script {
        history.submit(g, 2, [at(1, cmd)]).await;
    }
    let mut last = 0;
    for start in [1, 2_001, 4_001] {
        last = history.submit(g, 1, (start..start + 2_000).map(ask)).await;
    }
    confirm(g, last).await;
    assert_eq!(g.pending(), 0);
    let burst = history.check(&broker, 1).await;
    let script = history.check(&broker, 2).await;
    assert_eq!((burst.duplicates, script.duplicates), (0, 0));
    assert!((19_001..=20_000).contains(&burst.largest) && script.largest <= 20_000);
    assert!(burst.messages < 40, "{} messages", burst.messages);

    let mut opts = net.opts(Voter);
    (opts.group_id, opts.contracts) = (3, [(3, Default::default())].into());
    let refused = node(9).add_contract_group(opts, Some(kafka)).await.err();
    let error = refused.unwrap().to_string();
    assert!(error.contains("no destination for contract 3"), "{error}");
    let refusal = |client: ClientConfig, topics| {
        let refused = KafkaDownstream::new(client, topics, PARTITIONS.into());
        refused.err().unwrap().to_string()
    };
    let mut unsupported = ClientConfig::new();
    unsupported.set("compression.type", "unknown");
    refusal(unsupported, single(TOPIC));
    let topics = |reports: &[&str], trades: Option<&str>| Topics {
        reports: reports.iter().map(|topic| topic.to_string()).collect(),
        trades: trades.map(str::to_owned),
    };
    for (topics, reason) in [
        (topics(&[], Some("t")), "at least one report topic"),
        (topics(&["a", "b"], None), "need a trades topic"),
        (topics(&["a", "a"], Some("t")), "topic a is used twice"),
        (topics(&["a", "b"], Some("b")), "topic b is used twice"),
    ] {
        let error = refusal(ClientConfig::new(), topics);
        assert!(error.contains(reason), "{error}");
    }
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broker_outage_pauses_new_orders_and_resumes_without_a_gap() {
    let (broker, kafka) = broker(5);
    let tight = relay(|config| config.order_reject_bytes = 100_000);
    let net = Net::new();
    let nodes = net.start([Voter], tight, |_| kafka.clone()).await;
    let [g] = groups(&nodes);
    let mut history = History::default();
    let ready = history.submit(g, 1, (1..=100).map(ask)).await;
    confirm(g, ready).await;

    broker.broker_down(1).unwrap();
    let mut id = 101;
    let lagging = async {
        loop {
            match g.try_on(1, ask(id)).await {
                Ok(r) => history.add(1, r, ask(id)),
                Err(BatcherError::DownstreamLagging) => break,
                Err(e) => panic!("{e}"),
            }
            id += 1;
        }
    };
    timeout(PATIENCE, lagging).await.unwrap();
    let down = Instant::now();
    let cancels = |ids: std::ops::RangeInclusive<u64>| ids.map(|id| cancel(id, id));
    history.submit(g, 1, cancels(1..=100)).await;
    assert_eq!(g.active(), id as usize - 101);
    sleep(Duration::from_secs(3)).await;
    history.submit(g, 1, cancels(101..=200)).await;
    let refused = g.try_on(2, ask(1)).await;
    assert!(matches!(refused, Err(BatcherError::DownstreamLagging)));
    assert!(down.elapsed() < Duration::from_secs(5));

    broker.broker_up(1).unwrap();
    wait_until!(
        PATIENCE,
        g.try_on(1, ask(id)).await.is_ok_and(|r| {
            history.add(1, r, ask(id));
            true
        })
    );
    let last = history.submit(g, 1, (id + 1..id + 100).map(ask)).await;
    confirm(g, last).await;
    history.check(&broker, 1).await;
    assert_eq!(failures(&nodes[0]), 0);
    assert!(stats(&nodes[0]).downstream_lagging_rejected >= 2);
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permanently_rejected_message_is_resent_before_any_later_event() {
    let (broker, kafka) = broker(100);
    let small = relay(|config| config.max_record_bytes = 300);
    let net = Net::new();
    let nodes = net.start([Voter], small, |_| kafka.clone()).await;
    let [g] = groups(&nodes);
    let mut history = History::default();
    let reject = |error| broker.request_errors(RDKafkaApiKey::Produce, &[error]);

    reject(RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE);
    let burst = history.submit(g, 1, (1..=200).map(ask)).await;
    confirm(g, burst).await;
    assert_eq!(failures(&nodes[0]), 1);

    reject(RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED);
    history.submit(g, 1, [ask(201)]).await;
    wait_until!(failures(&nodes[0]) == 2);
    let last = history.submit(g, 1, (202..=400).map(ask)).await;
    confirm(g, last).await;
    assert_eq!(failures(&nodes[0]), 2);
    history.check(&broker, 1).await;
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frozen_broker_is_abandoned_once_another_broker_leads_the_partition() {
    let broker = MockCluster::new(2).unwrap();
    broker.create_topic(TOPIC, 2, 2).unwrap();
    broker.partition_leader(TOPIC, 0, Some(1)).unwrap();
    let client = client(&broker.bootstrap_servers());
    let kafka = KafkaDownstream::new(client, single(TOPIC), PARTITIONS.into()).unwrap();
    let net = Net::new();
    let nodes = net.start([Voter], relay(|_| {}), |_| kafka.clone()).await;
    let [g] = groups(&nodes);
    let mut history = History::default();
    let ready = history.submit(g, 1, [ask(1)]).await;
    confirm(g, ready).await;

    let frozen = Duration::from_secs(60);
    broker.broker_round_trip_time(1, frozen).unwrap();
    let last = history.submit(g, 1, (2..=100).map(ask)).await;
    broker.partition_leader(TOPIC, 0, Some(2)).unwrap();
    confirm(g, last).await;
    history.check(&broker, 1).await;
    assert_eq!(failures(&nodes[0]), 0);
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_leader_resends_in_flight_events_while_the_old_leader_is_isolated() {
    let (broker, kafka) = broker(200);
    let net = Net::new();
    let small = relay(|config| config.max_record_bytes = 5_000);
    let nodes = net.start(VOTERS, small, |_| kafka.clone()).await;
    let all = groups(&nodes);
    let mut history = History::default();
    let (mut id, mut last, mut alive) = (1, 0, 0);
    for _ in 0..3 {
        let leader = wait_for_leader(&all[alive].raft, PATIENCE).await.unwrap();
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
    for contract in [1, 2] {
        let seen = history.check(&broker, contract).await;
        assert!(seen.duplicates > 0 && seen.terms.len() >= 3);
    }
    stop(nodes).await;
}

async fn drain(servers: &str, topics: Topics) -> Consumers {
    let consumer: BaseConsumer = client(servers).set("group.id", "test").create().unwrap();
    let read = move || {
        let mut seen = Consumers::new(topics.reports.len() as u64);
        let deadline = Instant::now() + 2 * PATIENCE;
        let reports = (0..).zip(topics.reports);
        let reports = reports.map(|(shard, topic)| (Route::Reports { shard }, topic));
        for (route, topic) in reports.chain(topics.trades.map(|topic| (Route::Trades, topic))) {
            for (_, partition) in PARTITIONS {
                let (_, end) = consumer
                    .fetch_watermarks(&topic, partition, PATIENCE)
                    .unwrap();
                let mut assignment = TopicPartitionList::new();
                let added = assignment.add_partition_offset(&topic, partition, Offset::Beginning);
                added.unwrap();
                consumer.assign(&assignment).unwrap();
                let mut next = 0;
                while next < end {
                    assert!(
                        Instant::now() < deadline,
                        "{topic} stops at {next} of {end}"
                    );
                    let Some(message) = consumer.poll(Duration::from_millis(100)) else {
                        continue;
                    };
                    let message = message.unwrap();
                    assert_eq!((message.topic(), message.partition()), (&*topic, partition));
                    seen.read(route, message.payload().unwrap());
                    next = message.offset() + 1;
                }
            }
        }
        seen
    };
    tokio::task::spawn_blocking(read).await.unwrap()
}

fn crossing(ids: std::ops::Range<u64>) -> impl Iterator<Item = MatchCommand> {
    ids.map(|id| {
        let side = if id.is_multiple_of(2) { Bid } else { Ask };
        by_user(id * 7 % 11, gtc(id, side, 100, 1 + id % 5))
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_counter_reads_its_own_topic_and_candles_read_every_trade_once() {
    let broker = MockCluster::new(1).unwrap();
    let topics = sharded(TOPIC);
    for topic in topics.reports.iter().chain(&topics.trades) {
        broker.create_topic(topic, 2, 1).unwrap();
    }
    let rtt = |ms| broker.broker_round_trip_time(1, Duration::from_millis(ms));
    rtt(50).unwrap();
    let mut client = client(&broker.bootstrap_servers());
    client.set("batch.num.messages", "1");
    let kafka = KafkaDownstream::new(client, topics.clone(), PARTITIONS.into()).unwrap();
    let net = Net::new();
    let small = relay(|config| config.max_record_bytes = 2_000);
    let nodes = net.start(VOTERS, small, |_| kafka.clone()).await;
    let all = groups(&nodes);
    let mut history = History::default();

    let [old, next, _] = ring(&all).await;
    let first = history.submit(all[old], 1, crossing(1..401)).await;
    confirm(all[old], first).await;
    let reject = [RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE];
    broker.request_errors(RDKafkaApiKey::Produce, &reject);
    history.submit(all[old], 2, crossing(1..401)).await;
    wait_until!(PATIENCE, failures(&nodes[old]) == 1);
    let held = history.submit(all[old], 1, crossing(401..801)).await;
    assert!(all[old].watermark() < held);
    net.isolate(old as u64 + 1);
    let raft = &all[next].raft;
    let replaced = async || {
        raft.current_leader()
            .await
            .filter(|&id| id != old as u64 + 1)
    };
    wait_until!(PATIENCE, replaced().await.is_some());
    let leader = all[replaced().await.unwrap() as usize - 1];
    leader.leads().await;
    net.heal(old as u64 + 1);
    let last = history.submit(leader, 2, crossing(401..801)).await;
    for g in all {
        confirm(g, last).await;
    }

    rtt(0).unwrap();
    let seen = drain(&broker.bootstrap_servers(), topics).await;
    assert!(seen.duplicates > 0);
    let events = untimed(seen.check());
    assert_eq!(events, [history.model(1), history.model(2)].concat());
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs three real brokers in MATCH_E2E_KAFKA_BROKERS"]
async fn real_cluster_refuses_unsafe_topics_and_delivers_without_a_gap() {
    let servers = std::env::var("MATCH_E2E_KAFKA_BROKERS").unwrap();
    let name = format!("match-e2e-{}", std::process::id());
    let mut client = client(&servers);
    let admin: AdminClient<DefaultClientContext> = client.create().unwrap();
    let options = AdminOptions::new();
    let topic = NewTopic::new(&name, 2, Fixed(3)).set("max.message.bytes", "2000");
    let fragile_name = format!("{name}-fragile");
    let fragile = NewTopic::new(&fragile_name, 1, Fixed(1)).set("cleanup.policy", "compact");
    let created = admin.create_topics([&topic, &fragile], &options).await;
    assert!(created.unwrap().iter().all(Result::is_ok));
    client.set("compression.type", "none");
    client.set("batch.num.messages", "1");
    let kafka = KafkaDownstream::new(client.clone(), single(&name), PARTITIONS.into()).unwrap();
    let elsewhere =
        KafkaDownstream::new(client.clone(), single(&name), [(1, 0), (9, 7)].into()).unwrap();
    let fragile =
        KafkaDownstream::new(client.clone(), single(&fragile_name), [(1, 0)].into()).unwrap();

    sleep(Duration::from_secs(1)).await;
    for (sink, record_bytes, problems) in [
        (
            fragile,
            900_000,
            &[
                "partition 0 has too few replicas",
                "must not include compact",
            ][..],
        ),
        (
            elsewhere,
            999_999,
            &[
                "partition 7 of contract 9 is missing",
                "message.max.bytes 1000000 is too small",
                "max.message.bytes must be at least 1000000",
            ],
        ),
    ] {
        let refused = sink.check_topics(record_bytes).await.unwrap_err();
        let refused = refused.to_string();
        assert!(problems.iter().all(|p| refused.contains(p)), "{refused}");
    }

    let oversized = relay(|config| config.max_record_bytes = 2_500);
    let net = Net::new();
    let nodes = net.start([Voter], oversized, |_| kafka.clone()).await;
    let [g] = groups(&nodes);
    let mut history = History::default();
    let ready = history.submit(g, 1, [ask(1)]).await;
    confirm(g, ready).await;
    let last = history.submit(g, 1, (2..=300).map(ask)).await;
    wait_until!(PATIENCE, failures(&nodes[0]) >= 3);
    assert!(g.watermark() < last);
    let safe = AlterConfig::new(ResourceSpecifier::Topic(&name))
        .set("max.message.bytes", "1048576")
        .set("min.insync.replicas", "2");
    let altered = admin.alter_configs([&safe], &options).await.unwrap();
    altered[0].as_ref().unwrap();
    confirm(g, last).await;
    kafka.check_topics(900_000).await.unwrap();
    history.check_topic(&servers, &name, 1).await;
    stop(nodes).await;

    let topics = sharded(&name);
    let names: Vec<_> = topics.reports.iter().chain(&topics.trades).collect();
    let several = names.iter().map(|name| {
        let topic = NewTopic::new(name, 2, Fixed(3));
        topic.set("min.insync.replicas", "2")
    });
    let several: Vec<_> = several.collect();
    let created = admin.create_topics(&several, &options);
    assert!(created.await.unwrap().iter().all(Result::is_ok));
    sleep(Duration::from_secs(1)).await;
    let kafka = KafkaDownstream::new(client, topics.clone(), PARTITIONS.into()).unwrap();
    kafka.check_topics(900_000).await.unwrap();
    let (net, mut history) = (Net::new(), History::default());
    let nodes = net.start([Voter], relay(|_| {}), |_| kafka.clone()).await;
    let [g] = groups(&nodes);
    history.submit(g, 1, crossing(1..2_001)).await;
    let last = history.submit(g, 2, crossing(1..2_001)).await;
    confirm(g, last).await;
    let events = untimed(drain(&servers, topics.clone()).await.check());
    assert_eq!(events, [history.model(1), history.model(2)].concat());
    stop(nodes).await;
    let topics = names.iter().map(|name| name.as_str());
    let topics: Vec<_> = topics.chain([&*name, &*fragile_name]).collect();
    admin.delete_topics(&topics, &options).await.unwrap();
}
