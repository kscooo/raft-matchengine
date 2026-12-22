use super::*;
use match_wire::EventBatch;
use tokio::sync::oneshot;

fn eager(role: NodeRole) -> GroupOptions {
    let mut opts = memory(role);
    opts.relay_config.watermark_batch_interval = 1;
    opts
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_head_blocks_later_batches_and_retries_without_new_input() {
    let sink = Sink::new(MemoryDownstream::new());
    let (_, nodes) = start([Voter], eager, |_| sink.clone()).await;
    let [g] = groups(&nodes);
    let sides = [Ask, Bid, Ask, Ask, Bid];
    let cmds: Vec<_> = (1..).zip(sides).map(|(id, side)| order(id, side)).collect();
    let events = || sink.downstream.snapshot_events();
    let first = g.send(cmds[0]).await;
    g.confirm(first).await;

    sink.block(true);
    let second = g.send(cmds[1]).await;
    let third = g.send(cmds[2]).await;
    let fourth = g.send(cmds[3]).await;
    wait_until!(sink.attempts.lock().len() >= 5);
    assert!(sink.attempts.lock()[1..].iter().all(|&i| i == second));
    assert_eq!(g.watermark().await, first);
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
    assert_eq!(g.watermark().await, fourth);
    sink.block(false);
    g.confirm(last).await;
    assert_eq!(events(), expected(&cmds));
    assert!(nodes[0].telemetry.snapshot().groups[&1].downstream_session_failures >= 5);
    finish(nodes, &sink.downstream).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn records_are_pipelined_merged_and_confirmed_only_as_a_contiguous_prefix() {
    type Sent = (DownstreamRecord, Option<oneshot::Sender<()>>);
    #[derive(Clone, Default)]
    struct Manual(Arc<Mutex<Vec<Sent>>>);
    impl Manual {
        fn ack(&self, i: usize) {
            self.0.lock()[i].1.take().unwrap().send(()).unwrap();
        }
    }
    impl DownstreamSink for Manual {
        fn open(self: Arc<Self>, _: u32) -> Result<Box<dyn DownstreamSession>> {
            Ok(Box::new(Self::clone(&self)))
        }
    }
    impl DownstreamSession for Manual {
        fn send(&mut self, record: DownstreamRecord) -> DeliveryFuture {
            let (tx, rx) = oneshot::channel();
            self.0.lock().push((record, Some(tx)));
            Box::pin(async move { Ok(rx.await?) })
        }
    }
    let mq = Arc::new(Manual::default());
    let sent = || mq.0.lock().len();
    let (_, nodes) = start([Voter], eager, |_| mq.clone()).await;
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
    assert_eq!((g.watermark().await, sent()), (logs[0], 6));
    mq.ack(1);
    g.confirm(logs[3]).await;
    wait_until!(sent() == 7);
    let records: Vec<_> = mq.0.lock().iter().map(|(r, _)| r.clone()).collect();
    let merged = (records[6].first_log_index, records[6].last_log_index);
    assert_eq!(merged, (logs[6], logs[8]));
    let decoded = records.iter().map(|r| EventBatch::decode(&r.payload));
    let events: Vec<_> = decoded.flat_map(|batch| batch.unwrap().events).collect();
    assert_eq!(events, expected(&cmds));
    (4..7).for_each(|i| mq.ack(i));
    g.confirm(logs[8]).await;
    assert_eq!(g.pending().await, 0);
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mq_outage_rejects_new_orders_but_keeps_cancels_running_until_the_hard_limit() {
    let sink = Sink::new(MemoryDownstream::new());
    let opts = |role| {
        let mut opts = eager(role);
        opts.relay_config.order_reject_bytes = 300;
        opts.relay_config.apply_stall_bytes = 2_000;
        opts
    };
    let (_, nodes) = start([Voter], opts, |_| sink.clone()).await;
    let [g] = groups(&nodes);
    let stats = || nodes[0].telemetry.snapshot().groups[&1].clone();
    let mut cmds = vec![order(1, Ask), order(2, Ask), order(3, Ask)];
    cmds.extend([cancel(1, 1), cancel(2, 2)]);
    let first = g.send(cmds[0]).await;
    g.confirm(first).await;
    sink.block(true);
    g.send(cmds[1]).await;
    g.send(cmds[2]).await;
    let refused = g.submit(order(4, Bid)).await;
    assert!(matches!(refused, Err(BatcherError::DownstreamLagging)));
    g.send(cmds[3]).await;
    g.send(cmds[4]).await;
    assert_eq!((g.active().await, g.watermark().await), (1, first));

    let batcher = g.batcher(1).unwrap().clone();
    let repeated = tokio::spawn(async move {
        for _ in 0..20 {
            batcher.submit(cancel(1, 1)).await.unwrap();
        }
    });
    wait_until!(stats().downstream_backlog_bytes >= 2_000);
    sleep(Duration::from_millis(200)).await;
    assert!(!repeated.is_finished());
    sink.block(false);
    timeout(WAIT, repeated).await.unwrap().unwrap();
    wait_until!(stats().downstream_backlog_bytes == 0);
    cmds.extend([cancel(1, 1); 20]);
    cmds.push(order(4, Bid));
    let last = g.send(order(4, Bid)).await;
    g.confirm(last).await;
    assert_eq!(sink.downstream.snapshot_events(), expected(&cmds));
    let rejected = stats().downstream_lagging_rejected;
    assert_eq!((rejected, stats().write_errors), (1, 0));
    finish(nodes, &sink.downstream).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_orders_expire_unexecuted_while_cancels_and_recent_orders_run() {
    let sink = Sink::new(MemoryDownstream::new());
    let opts = |role| {
        let mut opts = memory(role);
        opts.batcher_config.max_queue_wait = Duration::from_secs(2);
        opts
    };
    let (router, nodes) = start([Voter; 2], opts, |_| sink.clone()).await;
    let [g, follower] = groups(&nodes);
    follower.elect(false);
    g.leads().await;
    let batcher = g.batcher(1).unwrap();
    let send = |cmd| {
        let batcher = batcher.clone();
        let reply = tokio::spawn(async move { batcher.submit(cmd).await });
        async { timeout(WAIT, reply).await.unwrap().unwrap() }
    };
    for id in 1..=5 {
        g.send(order(id, Ask)).await;
    }
    router.isolate_node(2);
    let stalled = send(order(6, Ask));
    wait_until!(nodes[0].telemetry.snapshot().batch_size.count == 6);

    let takers = [place(7, Bid, 100, 1, Ioc), market(8, Bid, 1, 0, None)];
    let expired = takers.map(send);
    let cancel = send(cancel(1, 1));
    sleep(Duration::from_millis(2_200)).await;
    let recent: Vec<_> = (100..400).map(|id| send(gtc(id, Ask, 200, 1))).collect();
    wait_until!(nodes[0].telemetry.snapshot().commands_submitted == 309);
    assert_eq!(g.active().await, 5);
    router.heal_node(2);
    for reply in expired {
        assert!(matches!(reply.await, Err(BatcherError::QueueTimeout)));
    }
    for reply in [stalled, cancel].into_iter().chain(recent) {
        let r = reply.await.unwrap();
        assert_eq!((r.rejection, r.trades_executed), (None, 0));
    }
    assert_eq!(g.active().await, 305);
    let stats = &nodes[0].telemetry.snapshot().groups[&1];
    assert_eq!((stats.queue_timeout_rejected, stats.write_errors), (2, 0));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timer_writes_only_the_successful_prefix_while_the_next_batch_retries() {
    let sink = Sink::new(MemoryDownstream::new());
    let opts = |role| {
        let mut opts = memory(role);
        opts.relay_config.watermark_time_interval = Duration::from_millis(200);
        opts
    };
    let (_, nodes) = start([Voter], opts, |_| sink.clone()).await;
    let [g] = groups(&nodes);
    let first = g.send(order(1, Ask)).await;
    wait_until!(sink.downstream.unique_event_count() == 2);
    sink.block(true);
    let second = g.send(order(2, Bid)).await;
    sink.stuck_on(second).await;
    g.confirm(first).await;
    assert_eq!(g.pending().await, 1);
    assert_eq!(sink.downstream.unique_event_count(), 2);
    sink.block(false);
    g.confirm(second).await;
    assert_eq!(sink.downstream.unique_event_count(), 4);
    finish(nodes, &sink.downstream).await;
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
    let (_, nodes) = start(VOTERS, memory, |_| slow.clone()).await;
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
    assert_eq!(g.watermark().await, 0);
    sink.released.store(true, SeqCst);
    g.confirm(last).await;
    stop(nodes).await;
}

#[tokio::test]
async fn lost_mq_ack_retries_identical_events_without_reexecuting_the_trade() {
    #[derive(Default)]
    struct LostAck {
        mq: MemoryDownstream,
        lost: AtomicBool,
        attempts: Mutex<Vec<(u64, Vec<MatchEvent>)>>,
    }
    impl DownstreamSink for LostAck {
        fn open(self: Arc<Self>, _: u32) -> Result<Box<dyn DownstreamSession>> {
            Session::boxed(move |record| {
                let events = EventBatch::decode(&record.payload).unwrap().events;
                self.attempts.lock().push((record.first_log_index, events));
                self.mq.deliver(record).is_ok() && !self.lost.load(SeqCst)
            })
        }
    }
    let sink = Arc::new(LostAck::default());
    let (_, nodes) = start(PAIR, memory, |_| sink.clone()).await;
    let [g, f] = groups(&nodes);
    let first = g.send(gtc(1, Ask, 100, 10)).await;
    f.confirm(first).await;
    sink.lost.store(true, SeqCst);
    let trade = g.check(order(2, Bid), None, 1).await;
    let retry = g.check(order(2, Bid), Some(DuplicateOrderId), 0).await;
    wait_until!(sink.mq.duplicate_event_count() >= 2);
    assert_eq!(g.watermark().await, first);
    assert_eq!(f.depth(1).await.1, [(100, 10)]);
    assert_eq!(g.depth(1).await.1, [(100, 9)]);
    sink.lost.store(false, SeqCst);
    g.settle(&nodes).await;
    let attempts = sink.attempts.lock().clone();
    let (last, repeated) = attempts[1..].split_last().unwrap();
    assert_eq!((repeated[0].0, last.0), (trade, retry));
    assert!(repeated.iter().all(|batch| batch == &repeated[0]));
    assert_eq!(sink.mq.assert_contiguous_no_gaps(), Ok(5));
    assert_eq!(only("trade", &sink.mq).len(), 1);
    stop(nodes).await;
}
