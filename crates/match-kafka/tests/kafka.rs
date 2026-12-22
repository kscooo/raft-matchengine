use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use futures::future::join_all;
use match_core::{
    ContractId, ContractRules, MatchCommand, MatchEvent, OrderBook, RaftResponse, Side, TimeInForce,
};
use match_kafka::KafkaDownstream;
use match_raft::{
    BatcherError, ContractGroupHandle, GroupOptions, InMemoryRouter, MultiRaftNode, NodeRole,
    StorageMode, wait_for_leader,
};
use match_telemetry::{Telemetry, WriteTrace};
use match_wire::EventBatch;
use openraft::BasicNode;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::mocking::MockCluster;
use rdkafka::producer::DefaultProducerContext;
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use tokio::time::{Instant, sleep, timeout};

const WAIT: Duration = Duration::from_secs(15);
const TOPIC: &str = "events";
const MARKETS: [(ContractId, i32); 2] = [(1, 0), (2, 1)];

type Broker = MockCluster<'static, DefaultProducerContext>;
type Node = MultiRaftNode<InMemoryRouter>;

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

fn broker(rtt: Duration) -> (Broker, Arc<KafkaDownstream>) {
    let broker = MockCluster::new(1).unwrap();
    broker.create_topic(TOPIC, 2, 1).unwrap();
    broker.broker_round_trip_time(1, rtt).unwrap();
    let mut client = ClientConfig::new();
    client.set("bootstrap.servers", broker.bootstrap_servers());
    (broker, KafkaDownstream::new(client, TOPIC, MARKETS.into()))
}

async fn start(
    voters: u64,
    kafka: &Arc<KafkaDownstream>,
    configure: impl Fn(&mut GroupOptions),
) -> (InMemoryRouter, Vec<Node>) {
    let router = InMemoryRouter::new(Telemetry::new());
    let mut nodes = Vec::new();
    for id in 1..=voters {
        let mut node =
            MultiRaftNode::new(id, router.clone(), Telemetry::new(), WriteTrace::disabled());
        let contracts = MARKETS.map(|(id, _)| (id, ContractRules::default())).into();
        let mut opts =
            GroupOptions::for_contracts(1, NodeRole::Voter, StorageMode::Memory, contracts);
        configure(&mut opts);
        let g = node
            .add_contract_group(opts, Some(kafka.clone()), None)
            .await
            .unwrap();
        router.register(id, 1, g.raft.clone());
        nodes.push(node);
    }
    let members = (1..=voters)
        .map(|id| (id, BasicNode::new(format!("n{id}"))))
        .collect();
    nodes[0]
        .bootstrap_group(1, members, BTreeMap::new())
        .await
        .unwrap();
    (router, nodes)
}

fn limit(id: u64, user: u64, side: Side, price: i64, qty: u64, tif: TimeInForce) -> MatchCommand {
    MatchCommand::PlaceLimit {
        order_id: id,
        user_id: user,
        side,
        price,
        qty,
        tif,
        timestamp_ns: 1,
    }
}

fn ask(id: u64) -> MatchCommand {
    limit(
        id,
        id,
        Side::Ask,
        100 + (id % 50) as i64,
        1,
        TimeInForce::Gtc,
    )
}

#[derive(Default)]
struct History(BTreeMap<ContractId, Vec<(RaftResponse, MatchCommand)>>);

impl History {
    async fn submit(
        &mut self,
        g: &ContractGroupHandle,
        contract: ContractId,
        cmds: impl IntoIterator<Item = MatchCommand>,
    ) -> u64 {
        let replies = join_all(cmds.into_iter().map(async |cmd| {
            let reply = timeout(WAIT, g.submit_for(contract, cmd)).await.unwrap();
            (reply.unwrap(), cmd)
        }))
        .await;
        let last = replies.iter().map(|(r, _)| r.applied_log_index).max();
        self.0.entry(contract).or_default().extend(replies);
        last.unwrap()
    }

    fn events(&mut self, contract: ContractId) -> Vec<MatchEvent> {
        let commands = self.0.get_mut(&contract).unwrap();
        commands.sort_by_key(|(r, _)| r.last_seq);
        let mut book = OrderBook::new(contract, 64);
        let mut events = Vec::new();
        for &(_, cmd) in commands.iter() {
            book.execute(cmd, &mut events);
        }
        events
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

async fn consume(broker: &Broker, contract: ContractId, count: usize) -> Consumed {
    broker.broker_round_trip_time(1, Duration::ZERO).unwrap();
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", broker.bootstrap_servers())
        .set("group.id", "test")
        .create()
        .unwrap();
    let partition = BTreeMap::from(MARKETS)[&contract];
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset(TOPIC, partition, Offset::Beginning)
        .unwrap();
    consumer.assign(&assignment).unwrap();
    tokio::task::spawn_blocking(move || {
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
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bursts_are_merged_split_by_size_and_decoded_without_loss() {
    let (broker, kafka) = broker(Duration::from_millis(100));
    let (_, nodes) = start(1, &kafka, |opts| {
        opts.relay_config.max_record_bytes = 20_000
    })
    .await;
    let g = nodes[0].group(1).unwrap();
    let mut history = History::default();
    let max = u64::MAX;
    let script = [
        limit(max, max, Side::Ask, 1 << 40, 7, TimeInForce::Gtc),
        limit(max, max, Side::Ask, 1 << 40, 7, TimeInForce::Gtc),
        limit(max - 1, 1, Side::Bid, 1 << 40, 3, TimeInForce::Ioc),
        limit(max - 2, 2, Side::Bid, 1 << 40, 9, TimeInForce::Fok),
        limit(max - 3, 2, Side::Bid, 1 << 40, 1, TimeInForce::PostOnly),
        limit(max - 4, max, Side::Bid, 1 << 40, 2, TimeInForce::Gtc),
        limit(max - 5, 3, Side::Bid, 5, 4, TimeInForce::Ioc),
        MatchCommand::PlaceMarket {
            order_id: max - 6,
            user_id: 3,
            side: Side::Bid,
            qty: 1,
            slippage_bps: 0,
            price_limit: None,
            timestamp_ns: 1,
        },
        MatchCommand::CancelOrder {
            order_id: max,
            user_id: 9,
        },
        MatchCommand::CancelOrder {
            order_id: max,
            user_id: max,
        },
        limit(max - 7, 4, Side::Bid, 0, 1, TimeInForce::Gtc),
        limit(max - 8, 4, Side::Bid, 5, 0, TimeInForce::Gtc),
        limit(max - 9, 4, Side::Bid, 5, 6, TimeInForce::Gtc),
        MatchCommand::CancelOrder {
            order_id: max - 9,
            user_id: 4,
        },
    ];
    for cmd in script {
        history.submit(g, 2, [cmd]).await;
    }
    let mut last = 0;
    for start in [1, 2_001, 4_001] {
        last = history.submit(g, 1, (start..start + 2_000).map(ask)).await;
    }
    wait_until!(g.state_machine.confirmed_watermark().await == last);
    assert_eq!(g.state_machine.pending_len().await, 0);

    for contract in [1, 2] {
        let events = history.events(contract);
        let seen = consume(&broker, contract, events.len()).await;
        assert_eq!(seen.events, events);
        assert_eq!(seen.duplicates, 0);
        assert!(seen.largest <= 20_000);
        if contract == 1 {
            assert!(seen.largest > 19_000);
            assert!(seen.messages < 40, "{} messages", seen.messages);
        }
    }

    let mut stray = MultiRaftNode::new(
        9,
        InMemoryRouter::new(Telemetry::new()),
        Telemetry::new(),
        WriteTrace::disabled(),
    );
    let opts = GroupOptions::default_for(3, NodeRole::Voter, StorageMode::Memory);
    let error = stray.add_contract_group(opts, Some(kafka), None).await;
    assert!(
        error
            .err()
            .unwrap()
            .to_string()
            .contains("no destination for contract 3")
    );
    for node in nodes {
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broker_outage_pauses_new_orders_and_resumes_without_a_gap() {
    let (broker, kafka) = broker(Duration::from_millis(5));
    let (_, nodes) = start(1, &kafka, |opts| {
        opts.relay_config.order_reject_bytes = 100_000;
    })
    .await;
    let g = nodes[0].group(1).unwrap();
    let mut history = History::default();
    let ready = history.submit(g, 1, (1..=100).map(ask)).await;
    wait_until!(g.state_machine.confirmed_watermark().await == ready);

    broker.broker_down(1).unwrap();
    let mut id = 100;
    timeout(WAIT, async {
        loop {
            id += 1;
            match g.submit_for(1, ask(id)).await {
                Ok(r) => history.0.get_mut(&1).unwrap().push((r, ask(id))),
                Err(BatcherError::DownstreamLagging) => break,
                Err(e) => panic!("{e}"),
            }
        }
    })
    .await
    .unwrap();
    let down = Instant::now();
    let cancel = |id| MatchCommand::CancelOrder {
        order_id: id,
        user_id: id,
    };
    history.submit(g, 1, (1..=100).map(cancel)).await;
    assert_eq!(g.state_machine.active_orders().await, id as usize - 101);
    sleep(Duration::from_secs(3)).await;
    history.submit(g, 1, (101..=200).map(cancel)).await;
    assert!(matches!(
        g.submit_for(2, ask(1)).await,
        Err(BatcherError::DownstreamLagging)
    ));
    assert!(down.elapsed() < Duration::from_secs(5));

    broker.broker_up(1).unwrap();
    wait_until!(g.submit_for(1, ask(id)).await.is_ok_and(|r| {
        history.0.get_mut(&1).unwrap().push((r, ask(id)));
        true
    }));
    let last = history.submit(g, 1, (id + 1..id + 100).map(ask)).await;
    wait_until!(g.state_machine.confirmed_watermark().await == last);
    let events = history.events(1);
    assert_eq!(consume(&broker, 1, events.len()).await.events, events);
    let metrics = &nodes[0].telemetry.snapshot().groups[&1];
    assert_eq!(metrics.downstream_session_failures, 0);
    assert!(metrics.downstream_lagging_rejected >= 2);
    for node in nodes {
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permanently_rejected_message_is_resent_before_any_later_event() {
    let (broker, kafka) = broker(Duration::from_millis(100));
    let (_, nodes) = start(1, &kafka, |_| {}).await;
    let g = nodes[0].group(1).unwrap();
    let mut history = History::default();
    let ready = history.submit(g, 1, [ask(1)]).await;
    wait_until!(g.state_machine.confirmed_watermark().await == ready);

    for (round, error) in [
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE,
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
    ]
    .into_iter()
    .enumerate()
    {
        broker.request_errors(RDKafkaApiKey::Produce, &[error]);
        let id = 2 + round as u64 * 20;
        history.submit(g, 1, [ask(id)]).await;
        let failures = || nodes[0].telemetry.snapshot().groups[&1].downstream_session_failures;
        wait_until!(failures() == round as u64 + 1);
        let last = history.submit(g, 1, (id + 1..id + 20).map(ask)).await;
        wait_until!(g.state_machine.confirmed_watermark().await == last);
        assert_eq!(failures(), round as u64 + 1);
    }
    let events = history.events(1);
    assert_eq!(consume(&broker, 1, events.len()).await.events, events);
    for node in nodes {
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_leader_resends_in_flight_events_while_the_old_leader_is_isolated() {
    let (broker, kafka) = broker(Duration::from_millis(200));
    let (router, nodes) = start(3, &kafka, |opts| {
        opts.relay_config.max_record_bytes = 5_000;
    })
    .await;
    let mut history = History::default();
    let mut id = 1;
    let mut last = 0;
    let mut alive = 0;
    for _ in 0..3 {
        let leader = wait_for_leader(&nodes[alive].group(1).unwrap().raft, WAIT)
            .await
            .unwrap();
        let g = nodes[leader as usize - 1].group(1).unwrap();
        for contract in [1, 2] {
            last = history.submit(g, contract, [ask(id)]).await;
        }
        id += 1;
        wait_until!(g.state_machine.confirmed_watermark().await >= last);
        for contract in [1, 2] {
            last = history.submit(g, contract, (id..id + 1_000).map(ask)).await;
        }
        id += 1_000;
        assert!(g.state_machine.confirmed_watermark().await < last);
        router.isolate_node(leader);
        sleep(Duration::from_millis(300)).await;
        alive = leader as usize % 3;
        let raft = &nodes[alive].group(1).unwrap().raft;
        wait_until!(raft.current_leader().await.is_some_and(|l| l != leader));
        router.heal_node(leader);
    }
    for node in &nodes {
        let sm = &node.group(1).unwrap().state_machine;
        wait_until!(sm.confirmed_watermark().await >= last && sm.pending_len().await == 0);
    }
    for contract in [1, 2] {
        let events = history.events(contract);
        let seen = consume(&broker, contract, events.len()).await;
        assert_eq!(seen.events, events);
        assert!(seen.duplicates > 0);
        assert!(seen.terms.len() >= 3);
    }
    for node in nodes {
        node.shutdown().await;
    }
}
