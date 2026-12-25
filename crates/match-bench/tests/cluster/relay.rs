use super::*;
use match_events::EventBatch;
use match_raft::Routing;
use tokio::sync::oneshot;

type Sent = (DownstreamRecord, Option<oneshot::Sender<()>>);

#[derive(Clone)]
pub(super) struct Manual {
    routing: Routing,
    sent: Arc<Mutex<Vec<Sent>>>,
}

impl Manual {
    pub fn new(routing: Routing) -> Arc<Self> {
        let sent = Default::default();
        Arc::new(Self { routing, sent })
    }

    pub fn ack(&self, i: usize) {
        self.sent.lock()[i].1.take().unwrap().send(()).unwrap();
    }

    pub fn sent(&self) -> usize {
        self.sent.lock().len()
    }

    pub fn records(&self) -> Vec<DownstreamRecord> {
        self.sent.lock().iter().map(|(r, _)| r.clone()).collect()
    }
}

impl DownstreamSink for Manual {
    fn routing(&self) -> Routing {
        self.routing
    }

    fn open(self: Arc<Self>, _: u32) -> Result<Box<dyn DownstreamSession>> {
        Ok(Box::new(Self::clone(&self)))
    }
}

impl DownstreamSession for Manual {
    fn send(&mut self, record: DownstreamRecord) -> DeliveryFuture {
        let (tx, rx) = oneshot::channel();
        self.sent.lock().push((record, Some(tx)));
        Box::pin(async move { Ok(rx.await?) })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_head_blocks_later_batches_and_retries_without_new_input() {
    let (net, sink) = (Net::new(), Sink::new(MemoryDownstream::new()));
    let nodes = net.start([Voter], plain, |_| sink.clone()).await;
    let [g] = groups(&nodes);
    let sides = [Ask, Bid, Ask, Ask, Bid];
    let cmds: Vec<_> = (1..).zip(sides).map(|(id, side)| order(id, side)).collect();
    let events = || delivered(&sink.downstream);
    let first = g.send(cmds[0]).await;
    g.confirm(first).await;

    sink.block(true);
    let second = g.send(cmds[1]).await;
    let third = g.send(cmds[2]).await;
    let fourth = g.send(cmds[3]).await;
    wait_until!(sink.attempts.lock().len() >= 5);
    assert!(sink.attempts.lock()[1..].iter().all(|&i| i == second));
    assert_eq!(g.watermark(), first);
    assert_eq!(events(), expected(&cmds[..1]));
    sink.block(false);
    g.confirm(fourth).await;
    let mut attempts = sink.attempts.lock().clone();
    attempts.dedup();
    assert!(attempts.starts_with(&[first, second, third]) && attempts.is_sorted());
    assert_eq!(events(), expected(&cmds[..4]));

    sink.block(true);
    let last = g.send(cmds[4]).await;
    sink.stuck_on(last).await;
    assert_eq!(g.watermark(), fourth);
    sink.block(false);
    g.confirm(last).await;
    assert_eq!(events(), expected(&cmds));
    assert!(stats(&nodes[0]).downstream_session_failures >= 5);
    finish(nodes, &sink.downstream).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn records_are_pipelined_merged_and_confirmed_only_as_a_contiguous_prefix() {
    let mq = Manual::new(Routing::default());
    let sent = || mq.sent();
    let net = Net::new();
    let nodes = net.start([Voter], plain, |_| mq.clone()).await;
    let [g] = groups(&nodes);
    let cmds: Vec<_> = (1..=9).map(|id| order(id, Ask)).collect();
    let mut logs = vec![g.send(cmds[0]).await, g.send(cmds[1]).await];
    sleep(Duration::from_millis(100)).await;
    assert_eq!(sent(), 1);
    mq.ack(0);
    g.confirm(logs[0]).await;
    for (&cmd, n) in cmds[2..].iter().zip(3..) {
        logs.push(g.send(cmd).await);
        wait_until!(sent() == n.min(6));
    }
    mq.ack(3);
    mq.ack(2);
    sleep(Duration::from_millis(100)).await;
    assert_eq!((g.watermark(), sent()), (logs[0], 6));
    mq.ack(1);
    g.confirm(logs[3]).await;
    wait_until!(sent() == 7);
    let records = mq.records();
    let merged = (records[6].first_log_index, records[6].last_log_index);
    assert_eq!(merged, (logs[6], logs[8]));
    let decoded = records.iter().map(|r| EventBatch::decode(&r.payload));
    let events: Vec<_> = decoded.flat_map(|batch| batch.unwrap().events).collect();
    assert_eq!(untimed(events), expected(&cmds));
    (4..7).for_each(|i| mq.ack(i));
    g.confirm(logs[8]).await;
    assert_eq!(g.pending(), 0);
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mq_outage_rejects_new_orders_but_keeps_cancels_running_until_the_hard_limit() {
    let (net, sink) = (Net::new(), Sink::new(MemoryDownstream::new()));
    let tight = |opts: &mut GroupOptions| {
        opts.contracts = [1, 2].map(|id| (id, Default::default())).into();
        opts.relay_config.order_reject_bytes = 140;
        opts.relay_config.apply_stall_bytes = 1_000;
    };
    let nodes = net.start([Voter], tight, |_| sink.clone()).await;
    let [g] = groups(&nodes);
    let stats = || stats(&nodes[0]);
    let mut cmds = vec![order(1, Ask), order(2, Ask), order(3, Ask)];
    cmds.extend([cancel(1, 1), cancel(2, 2)]);
    let first = g.send(cmds[0]).await;
    g.confirm(first).await;
    sink.block(true);
    g.send(cmds[1]).await;
    g.send(cmds[2]).await;
    for contract in [1, 2] {
        let refused = g.try_on(contract, order(4, Bid)).await;
        assert!(matches!(refused, Err(BatcherError::DownstreamLagging)));
    }
    let refused = g.try_on(1, amend(1, 1, 100, 1)).await;
    assert!(matches!(refused, Err(BatcherError::DownstreamLagging)));
    g.send(cmds[3]).await;
    g.send(cmds[4]).await;
    assert_eq!((g.active(), g.watermark()), (1, first));

    let batcher = g.batcher.clone();
    let repeated = tokio::spawn(async move {
        for _ in 0..20 {
            batcher.submit(1, cancel(1, 1)).await.unwrap();
        }
    });
    wait_until!(stats().downstream_backlog_bytes >= 1_000);
    sleep(Duration::from_millis(200)).await;
    assert!(!repeated.is_finished());
    sink.block(false);
    timeout(WAIT, repeated).await.unwrap().unwrap();
    wait_until!(stats().downstream_backlog_bytes == 0);
    cmds.extend([cancel(1, 1); 20]);
    cmds.push(order(4, Bid));
    let last = g.send(order(4, Bid)).await;
    g.confirm(last).await;
    assert_eq!(delivered(&sink.downstream), expected(&cmds));
    let rejected = stats().downstream_lagging_rejected;
    assert_eq!((rejected, stats().write_errors), (3, 0));
    finish(nodes, &sink.downstream).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_orders_expire_unexecuted_while_cancels_and_recent_orders_run() {
    let (net, sink) = (Net::new(), Sink::new(MemoryDownstream::new()));
    let hasty = |opts: &mut GroupOptions| {
        opts.batcher_config.max_queue_wait = Duration::from_secs(2);
    };
    let nodes = net.start([Voter; 2], hasty, |_| sink.clone()).await;
    let [g, follower] = groups(&nodes);
    follower.elect(false);
    g.leads().await;
    let send = |cmd| {
        let batcher = g.batcher.clone();
        let reply = tokio::spawn(async move { batcher.submit(1, cmd).await });
        async { timeout(WAIT, reply).await.unwrap().unwrap() }
    };
    for id in 1..=5 {
        g.send(order(id, Ask)).await;
    }
    net.isolate(2);
    let stalled = send(order(6, Ask));
    wait_until!(stats(&nodes[0]).batch_size.count == 6);

    let takers = [place(7, Bid, 100, 1, Ioc), market(8, Bid, 1, 0, None)];
    let expired = [takers[0], takers[1], amend(2, 2, 100, 5)].map(send);
    let cancel = send(cancel(1, 1));
    sleep(Duration::from_millis(2_200)).await;
    let recent: Vec<_> = (100..400).map(|id| send(gtc(id, Ask, 200, 1))).collect();
    wait_until!(stats(&nodes[0]).commands_submitted == 310);
    assert_eq!(g.active(), 5);
    net.heal(2);
    for reply in expired {
        assert!(matches!(reply.await, Err(BatcherError::QueueTimeout)));
    }
    for reply in [stalled, cancel].into_iter().chain(recent) {
        let r = reply.await.unwrap();
        assert_eq!((r.rejection, r.trades_executed), (None, 0));
    }
    assert_eq!(g.active(), 305);
    let stats = stats(&nodes[0]);
    assert_eq!((stats.queue_timeout_rejected, stats.write_errors), (3, 0));
    assert!(stats.batch_size.max > 256);

    for cmd in takers {
        g.check(cmd, None, 1).await;
    }
    let last = g.send(order(9, Ask)).await;
    g.confirm(last).await;
    let mq = &sink.downstream;
    assert_eq!(
        only("trade", mq),
        ["trade 7x2 1@100 left 0", "trade 8x3 1@100 left 0"]
    );
    assert!(only("reject", mq).is_empty());
    finish(nodes, mq).await;
}

#[tokio::test(flavor = "current_thread")]
async fn slow_synchronous_mq_does_not_block_heartbeats_or_other_orders() {
    #[derive(Default)]
    struct State {
        started: AtomicBool,
        released: AtomicBool,
        gave_up: AtomicBool,
    }
    #[derive(Clone, Default)]
    struct Slow(Arc<State>);
    impl DownstreamSink for Slow {
        fn open(self: Arc<Self>, _: u32) -> Result<Box<dyn DownstreamSession>> {
            Ok(Box::new(Self::clone(&self)))
        }
    }
    impl DownstreamSession for Slow {
        fn send(&mut self, _: DownstreamRecord) -> DeliveryFuture {
            let state = self.0.clone();
            let wait = move || {
                state.started.store(true, SeqCst);
                let start = std::time::Instant::now();
                while !state.released.load(SeqCst) {
                    if start.elapsed() > Duration::from_secs(4) {
                        state.gave_up.store(true, SeqCst);
                        anyhow::bail!("delivery timed out");
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                Ok(())
            };
            Box::pin(async { tokio::task::spawn_blocking(wait).await? })
        }
    }
    let slow = Arc::new(Slow::default());
    let sink = &slow.0;
    let net = Net::new();
    let nodes = net.start(VOTERS, plain, |_| slow.clone()).await;
    let all = groups(&nodes);
    let g = all[ring(&all).await[0]];
    let metrics = g.raft.metrics();
    let term = metrics.borrow_watched().current_term;
    g.send(order(1, Ask)).await;
    wait_until!(sink.started.load(SeqCst));
    let initial = metrics.borrow_watched().last_quorum_acked;
    sleep(Duration::from_millis(750)).await;
    let last = g.send(order(2, Bid)).await;
    assert!(!sink.gave_up.load(SeqCst));
    assert!(metrics.borrow_watched().last_quorum_acked > initial);
    assert_eq!(metrics.borrow_watched().current_term, term);
    assert_eq!(g.watermark(), 0);
    sink.released.store(true, SeqCst);
    g.confirm(last).await;
    stop(nodes).await;
}
