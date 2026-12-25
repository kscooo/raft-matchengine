use std::collections::HashMap;
use std::sync::atomic::AtomicUsize;

use match_core::CancelReason;
use match_raft::{CommandBatcher, Routing};
use rand::{Rng, SeedableRng, rngs::StdRng, seq::SliceRandom, thread_rng};
use sha2::{Digest, Sha256};
use tokio::task::JoinSet;

use super::shards::Consumers;
use super::*;

type Key = (u32, u64);

struct Flaky {
    mq: Mutex<Consumers>,
    down: AtomicBool,
}

struct FlakySession(Arc<Flaky>, bool);

impl DownstreamSink for Flaky {
    fn routing(&self) -> Routing {
        self.mq.lock().routing()
    }

    fn open(self: Arc<Self>, _: u32) -> Result<Box<dyn DownstreamSession>> {
        Ok(Box::new(FlakySession(self, false)))
    }
}

impl DownstreamSession for FlakySession {
    fn send(&mut self, record: DownstreamRecord) -> DeliveryFuture {
        let Self(sink, failed) = self;
        *failed = *failed || sink.down.load(SeqCst);
        if !*failed {
            sink.mq.lock().read(record.route, &record.payload);
            *failed = thread_rng().gen_ratio(1, 300);
        }
        let (failed, delay) = (*failed, thread_rng().gen_range(0..4));
        Box::pin(async move {
            sleep(Duration::from_millis(delay)).await;
            ensure!(!failed, "delivery failed");
            Ok(())
        })
    }
}

struct Load {
    batchers: Mutex<Vec<CommandBatcher>>,
    leader: AtomicUsize,
    orders: Mutex<HashMap<Key, MatchCommand>>,
    replies: Mutex<Vec<(Key, MatchCommand, RaftResponse)>>,
    done: AtomicBool,
}

fn owner(id: u64) -> u64 {
    id % 6 + 1
}

impl Load {
    async fn run(self: Arc<Self>, client: u64, mut rng: StdRng) {
        let mut own: Vec<Key> = vec![];
        for n in 1.. {
            if self.done.load(SeqCst) {
                return;
            }
            let recent = own[own.len().saturating_sub(40)..].choose(&mut rng);
            let (key, cmd) = match (rng.gen_range(0..100), recent, own.last()) {
                (0..25, Some(&key), _) => {
                    let stranger = u64::from(rng.gen_ratio(1, 10));
                    (key, cancel(key.1, owner(key.1) + stranger))
                }
                (25..30, Some(&key), _) => (key, self.orders.lock()[&key]),
                (70.., _, Some(&key)) if self.is_gtc(key) => {
                    let (price, qty) = (rng.gen_range(994..=1006), rng.gen_range(1..=20));
                    (key, amend(key.1, owner(key.1), price, qty))
                }
                (dice, ..) => {
                    let id = (client << 32) | n;
                    let side = if rng.r#gen() { Bid } else { Ask };
                    let (price, qty) = (rng.gen_range(994..=1006), rng.gen_range(1..=20));
                    let tif = *[Gtc, Gtc, Gtc, Ioc, Fok, PostOnly]
                        .choose(&mut rng)
                        .unwrap();
                    let cmd = match dice {
                        ..40 => market(id, side, qty, 500, None),
                        _ => place(id, side, price, qty, tif),
                    };
                    let cmd = at(unix_ns(), by_user(owner(id), cmd));
                    let key = (rng.gen_range(1..=2), id);
                    self.orders.lock().insert(key, cmd);
                    own.push(key);
                    (key, cmd)
                }
            };
            let leader = self.leader.load(SeqCst);
            let batcher = self.batchers.lock()[leader].clone();
            let reply = timeout(Duration::from_millis(1500), batcher.submit(key.0, cmd)).await;
            if let Ok(Ok(reply)) = reply {
                self.replies.lock().push((key, cmd, reply));
            } else {
                let next = (leader + 1) % 3;
                let _ = (self.leader).compare_exchange(leader, next, SeqCst, SeqCst);
                sleep(Duration::from_millis(20)).await;
            }
            sleep(Duration::from_micros(rng.gen_range(100..2000))).await;
        }
    }

    fn is_gtc(&self, key: Key) -> bool {
        matches!(self.orders.lock()[&key], PlaceLimit { tif: Gtc, .. })
    }

    fn command(&self, contract: u32, events: &[MatchEvent]) -> MatchCommand {
        let found = events.iter().find_map(|event| match *event {
            MatchEvent::OrderRejected {
                order_id,
                user_id,
                reason: OrderNotFound | Unauthorized,
                ..
            }
            | MatchEvent::OrderCanceled {
                order_id,
                user_id,
                reason: CancelReason::UserRequest,
                ..
            } => Some(cancel(order_id, user_id)),
            MatchEvent::OrderAmended {
                order_id,
                user_id,
                price,
                qty,
                ..
            } => Some(amend(order_id, user_id, price, qty)),
            MatchEvent::OrderCanceled {
                reason: CancelReason::SelfTradePrevention,
                ..
            } => None,
            MatchEvent::OrderAccepted { order_id, .. }
            | MatchEvent::OrderRejected { order_id, .. }
            | MatchEvent::OrderCanceled { order_id, .. }
            | MatchEvent::TradeExecuted {
                taker_order_id: order_id,
                ..
            } => Some(self.orders.lock()[&(contract, order_id)]),
        });
        found.expect("events without a command")
    }
}

fn leader(nodes: &[MultiRaftNode]) -> Option<usize> {
    let term = |n| {
        let metrics = group(n).raft.metrics();
        let m = metrics.borrow_watched();
        m.state.is_leader().then_some(m.current_term)
    };
    let terms = nodes.iter().map(term).enumerate();
    let leaders = terms.filter_map(|(i, term)| Some((term?, i)));
    leaders.max().map(|(_, i)| i)
}

#[derive(Debug, Clone, Copy)]
enum Fault {
    Outage,
    Partition,
    Restart,
    LeadAfterRestart,
    LeadAfterInstall,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn random_faults_never_change_what_was_matched() {
    use Fault::*;
    let env = |name: &str| std::env::var(name).ok().map(|v| v.parse().unwrap());
    let seed = env("MATCH_E2E_CHAOS_SEED").unwrap_or_else(rand::random);
    let rounds = env("MATCH_E2E_CHAOS_ROUNDS").unwrap_or(1);
    let mut rng = StdRng::seed_from_u64(seed);
    let shards = if rng.r#gen() { 1 } else { 3 };
    println!("seed {seed}, {shards} report topics");
    let net = Net::with(&s3::mock().await.0);
    let sink = Arc::new(Flaky {
        mq: Mutex::new(Consumers::new(shards)),
        down: AtomicBool::new(false),
    });
    let rules = ContractRules {
        max_fok_makers: 4,
        max_open_orders_per_user: 25,
        max_open_orders_by_user: [(1, 60), (2, 5)].into(),
        ..Default::default()
    };
    let configure = |opts: &mut GroupOptions| {
        opts.contracts = [1, 2].map(|id| (id, rules.clone())).into();
        opts.snapshot_schedule = None;
        opts.relay_config.max_record_bytes = 1500;
    };
    let mut nodes = Vec::from(net.start(CLUSTER, configure, |_| sink.clone()).await);
    let batchers = nodes[..3].iter().map(|n| group(n).batcher.clone());
    let load = Arc::new(Load {
        batchers: Mutex::new(batchers.collect()),
        leader: AtomicUsize::new(0),
        orders: Default::default(),
        replies: Default::default(),
        done: AtomicBool::new(false),
    });
    let mut clients = JoinSet::new();
    for client in 1..=12 {
        let rng = StdRng::seed_from_u64(seed ^ client);
        clients.spawn(load.clone().run(client, rng));
    }
    let restart = async |nodes: &mut Vec<MultiRaftNode>, i: usize| {
        nodes.remove(i).shutdown().await;
        let mut opts = net.opts(CLUSTER[i]);
        configure(&mut opts);
        let n = net.join(i as u64 + 1, opts, sink.clone()).await;
        if i < 3 {
            load.batchers.lock()[i] = group(&n).batcher.clone();
        }
        nodes.insert(i, n);
    };

    for _ in 0..rounds {
        let mut faults = [
            Outage,
            Partition,
            Restart,
            LeadAfterRestart,
            LeadAfterInstall,
        ];
        faults.shuffle(&mut rng);
        for fault in faults {
            sleep(Duration::from_millis(rng.gen_range(50..200))).await;
            wait_until!(leader(&nodes).is_some());
            let first = leader(&nodes).unwrap();
            let other = (first + rng.gen_range(1..=2)) % 3;
            let any = if rng.gen_bool(0.6) { first } else { other };
            let pause = Duration::from_millis(rng.gen_range(200..900));
            println!("{fault:?}, leader {first}, nodes {any} or {other}, {pause:?}");
            match fault {
                Outage => {
                    sink.down.store(true, SeqCst);
                    sleep(pause / 2).await;
                    group(&nodes[3]).trigger_snapshot().await;
                    if rng.r#gen() {
                        net.isolate(first as u64 + 1);
                        sleep(pause).await;
                        net.heal(first as u64 + 1);
                    }
                }
                Partition => {
                    net.isolate(any as u64 + 1);
                    sleep(pause).await;
                    group(&nodes[3]).trigger_snapshot().await;
                    sleep(pause / 2).await;
                    net.heal(any as u64 + 1);
                }
                Restart => {
                    sink.down.store(rng.r#gen(), SeqCst);
                    let i = if rng.gen_ratio(1, 5) { 3 } else { any };
                    restart(&mut nodes, i).await;
                }
                LeadAfterRestart | LeadAfterInstall => {
                    let id = other as u64 + 1;
                    let install = matches!(fault, LeadAfterInstall);
                    if install {
                        net.isolate(id);
                    }
                    sink.down.store(true, SeqCst);
                    sleep(Duration::from_millis(150)).await;
                    let ends = nodes.iter().map(|n| {
                        let metrics = group(n).raft.metrics();
                        metrics.borrow_watched().last_log_index.unwrap_or(0)
                    });
                    let stopped = ends.max().unwrap();
                    let learner = group(&nodes[3]);
                    wait_until!(learner.applied() > stopped);
                    let held = learner.pending();
                    wait_until!(learner.pending() > held);
                    let tip = learner.applied();
                    learner.trigger_snapshot().await;
                    if install {
                        wait_until!(group(&nodes[first]).purged() > Some(stopped));
                        net.heal(id);
                        group(&nodes[first]).reconnect(id).await;
                    } else {
                        wait_until!(group(&nodes[other]).snapshot_index() >= Some(tip));
                        restart(&mut nodes, other).await;
                    }
                    let target = group(&nodes[other]);
                    wait_until!(target.applied() >= tip);
                    wait_until!({
                        if let Some(old) = leader(&nodes).filter(|&old| old != other) {
                            let _ = group(&nodes[old]).raft.trigger().transfer_leader(id).await;
                            sleep(Duration::from_millis(100)).await;
                        }
                        leader(&nodes) == Some(other)
                    });
                    assert!(target.watermark() <= stopped && target.pending() > 0);
                }
            }
            sink.down.store(false, SeqCst);
        }
    }
    load.done.store(true, SeqCst);
    clients.join_all().await;
    sleep(Duration::from_millis(300)).await;
    wait_until!(leader(&nodes).is_some());
    let last = group(&nodes[leader(&nodes).unwrap()]);
    for contract in [1, 2] {
        for (id, side, price) in [(1, Ask, 2_000), (2, Bid, 3_000)] {
            let cmd = at(unix_ns(), by_user(100 + id, place(id, side, price, 1, Gtc)));
            load.orders.lock().insert((contract, id), cmd);
            last.on(contract, cmd).await;
        }
    }
    last.settle(&nodes).await;

    let events = sink.mq.lock().check();
    let second = events.iter().rposition(|e| e.seq() == 1).unwrap();
    let mut digest = Sha256::new_with_prefix(config_id(&nodes[0]).await);
    let mut executed = HashMap::new();
    for (contract, mut stream) in [(1, &events[..second]), (2, &events[second..])] {
        let mut book = OrderBook::with_rules(contract, 64, rules.clone());
        while !stream.is_empty() {
            let cmd = load.command(contract, stream);
            let time = stream[0].timestamp_ns();
            assert!(time >= book.timestamp_ns);
            book.timestamp_ns = time;
            let mut model = vec![];
            let trades = book.execute(cmd, &mut model);
            let (actual, rest) = stream.split_at(model.len().min(stream.len()));
            assert_eq!(actual, model, "contract {contract}, {cmd:?}");
            executed.insert((contract, book.next_seq - 1), (cmd, trades));
            stream = rest;
        }
        digest.update(book.state_hash());
    }
    assert_eq!(last.hash()[..], digest.finalize()[..]);
    let replies = std::mem::take(&mut *load.replies.lock());
    for (key, cmd, reply) in &replies {
        let (done, trades) = executed[&(key.0, reply.last_seq)];
        let cmd = match (done, *cmd) {
            (CancelOrder { .. }, AmendOrder { .. }) => cancel(key.1, owner(key.1)),
            (_, cmd) => cmd,
        };
        assert_eq!((done, trades), (cmd, reply.trades_executed), "{reply:?}");
    }
    let trades = |e: &&MatchEvent| matches!(e, MatchEvent::TradeExecuted { .. });
    let amended = |e: &&MatchEvent| matches!(e, MatchEvent::OrderAmended { .. });
    let amends = events.iter().filter(amended).count();
    let (commands, trades) = (executed.len(), events.iter().filter(trades).count());
    println!(
        "{commands} commands, {trades} trades, {amends} amends, {} replies",
        replies.len()
    );
    assert!(trades > 0 && amends > 0 && replies.len() > commands / 2);
    stop(nodes).await;
}
