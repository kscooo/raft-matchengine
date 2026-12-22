use super::*;
use match_raft::BatcherError;
use tokio::sync::oneshot;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_head_blocks_later_batches_and_retries_without_new_input() {
    let sink = Sink::new(MemoryDownstream::new());
    let mut n = node(1, &InMemoryRouter::new(Telemetry::new()));
    let mut opts = GroupOptions::default_for(1, NodeRole::Voter, StorageMode::Memory);
    opts.relay_config.watermark_batch_interval = 1;
    n.add_contract_group(opts, Some(sink.clone()), None)
        .await
        .unwrap();
    bootstrap(&n).await;
    let g = n.group(1).unwrap();
    let cmds = [
        order(1, Side::Ask),
        order(2, Side::Bid),
        order(3, Side::Ask),
        order(4, Side::Ask),
        order(5, Side::Bid),
    ];
    let first = submit(g, cmds[0]).await;
    wait_until!(g.state_machine.confirmed_watermark().await == first);

    sink.blocked.store(true, Ordering::SeqCst);
    let second = submit(g, cmds[1]).await;
    let third = submit(g, cmds[2]).await;
    let fourth = submit(g, cmds[3]).await;
    wait_until!(sink.attempts.lock().len() >= 5);
    assert!(sink.attempts.lock()[1..].iter().all(|&idx| idx == second));
    assert_eq!(g.state_machine.confirmed_watermark().await, first);
    assert_eq!(sink.downstream.snapshot_events(), expected(&cmds[..1]));

    sink.blocked.store(false, Ordering::SeqCst);
    wait_until!(g.state_machine.confirmed_watermark().await == fourth);
    let mut attempts = sink.attempts.lock().clone();
    attempts.dedup();
    assert!(attempts.starts_with(&[first, second, third]) && attempts.is_sorted());
    assert_eq!(sink.downstream.snapshot_events(), expected(&cmds[..4]));

    sink.blocked.store(true, Ordering::SeqCst);
    let last = submit(g, cmds[4]).await;
    wait_until!(sink.attempts.lock().ends_with(&[last, last, last]));
    assert_eq!(g.state_machine.confirmed_watermark().await, fourth);
    sink.blocked.store(false, Ordering::SeqCst);
    wait_until!(g.state_machine.confirmed_watermark().await == last);
    assert_eq!(sink.downstream.snapshot_events(), expected(&cmds));
    assert_eq!(sink.downstream.duplicate_event_count(), 0);
    assert!(n.telemetry.snapshot().groups[&1].downstream_session_failures >= 5);
    n.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn records_are_pipelined_merged_and_confirmed_only_as_a_contiguous_prefix() {
    #[derive(Default)]
    struct Manual(Mutex<Vec<(DownstreamRecord, Option<oneshot::Sender<()>>)>>);
    impl Manual {
        fn len(&self) -> usize {
            self.0.lock().len()
        }
        fn ack(&self, i: usize) {
            self.0.lock()[i].1.take().unwrap().send(()).unwrap();
        }
    }
    struct ManualSession(Arc<Manual>);
    impl DownstreamSink for Manual {
        fn open(self: Arc<Self>, _: GroupId) -> anyhow::Result<Box<dyn DownstreamSession>> {
            Ok(Box::new(ManualSession(self)))
        }
    }
    impl DownstreamSession for ManualSession {
        fn send(&mut self, record: DownstreamRecord) -> DeliveryFuture {
            let (tx, rx) = oneshot::channel();
            self.0.0.lock().push((record, Some(tx)));
            Box::pin(async move { Ok(rx.await?) })
        }
    }

    let mq = Arc::new(Manual::default());
    let mut n = node(1, &InMemoryRouter::new(Telemetry::new()));
    let mut opts = GroupOptions::default_for(1, NodeRole::Voter, StorageMode::Memory);
    opts.relay_config.watermark_batch_interval = 1;
    n.add_contract_group(opts, Some(mq.clone()), None)
        .await
        .unwrap();
    bootstrap(&n).await;
    let g = n.group(1).unwrap();
    let cmds: Vec<_> = (1..=8).map(|id| order(id, Side::Ask)).collect();
    let mut logs = Vec::new();
    for (i, &cmd) in cmds.iter().enumerate() {
        logs.push(submit(g, cmd).await);
        wait_until!(mq.len() == (i + 1).min(5));
    }
    sleep(Duration::from_millis(100)).await;
    assert_eq!(mq.len(), 5);

    mq.ack(2);
    mq.ack(1);
    sleep(Duration::from_millis(100)).await;
    assert_eq!(g.state_machine.confirmed_watermark().await, 0);
    assert_eq!(mq.len(), 5);
    mq.ack(0);
    wait_until!(g.state_machine.confirmed_watermark().await == logs[2]);
    wait_until!(mq.len() == 6);
    {
        let sent = mq.0.lock();
        let merged = &sent[5].0;
        assert_eq!(
            (merged.first_log_index, merged.last_log_index),
            (logs[5], logs[7])
        );
        let events: Vec<_> = sent
            .iter()
            .flat_map(|(r, _)| match_wire::EventBatch::decode(&r.payload).unwrap().events)
            .collect();
        assert_eq!(events, expected(&cmds));
    }
    for i in 3..6 {
        mq.ack(i);
    }
    wait_until!(g.state_machine.confirmed_watermark().await == logs[7]);
    assert_eq!(g.state_machine.pending_len().await, 0);
    n.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mq_outage_rejects_new_orders_but_keeps_cancels_running_until_the_hard_limit() {
    let sink = Sink::new(MemoryDownstream::new());
    let mut n = node(1, &InMemoryRouter::new(Telemetry::new()));
    let mut opts = GroupOptions::default_for(1, NodeRole::Voter, StorageMode::Memory);
    opts.relay_config.order_reject_bytes = 300;
    opts.relay_config.apply_stall_bytes = 2_000;
    n.add_contract_group(opts, Some(sink.clone()), None)
        .await
        .unwrap();
    bootstrap(&n).await;
    let g = n.group(1).unwrap();
    let cancel = |id| MatchCommand::CancelOrder {
        order_id: id,
        user_id: id,
    };
    let mut cmds = vec![
        order(1, Side::Ask),
        order(2, Side::Ask),
        order(3, Side::Ask),
    ];
    let mut last = 0;
    for &cmd in &cmds[..1] {
        last = submit(g, cmd).await;
    }
    wait_until!(g.state_machine.confirmed_watermark().await == last);
    sink.blocked.store(true, Ordering::SeqCst);
    for &cmd in &cmds[1..] {
        submit(g, cmd).await;
    }
    assert!(matches!(
        g.submit(order(4, Side::Bid)).await,
        Err(BatcherError::DownstreamLagging)
    ));
    for id in 1..=2 {
        cmds.push(cancel(id));
        submit(g, cancel(id)).await;
    }
    assert_eq!(g.state_machine.active_orders().await, 1);
    assert_eq!(g.state_machine.confirmed_watermark().await, last);

    let batcher = g.batcher(1).unwrap().clone();
    let repeated = tokio::spawn(async move {
        for _ in 0..20 {
            batcher.submit(cancel(1)).await.unwrap();
        }
    });
    cmds.extend([cancel(1); 20]);
    let backlog = || n.telemetry.snapshot().groups[&1].downstream_backlog_bytes;
    wait_until!(backlog() >= 2_000);
    sleep(Duration::from_millis(200)).await;
    assert!(!repeated.is_finished());

    sink.blocked.store(false, Ordering::SeqCst);
    timeout(WAIT, repeated).await.unwrap().unwrap();
    wait_until!(backlog() == 0);
    cmds.push(order(4, Side::Bid));
    last = submit(g, cmds[cmds.len() - 1]).await;
    wait_until!(g.state_machine.confirmed_watermark().await == last);
    assert_eq!(sink.downstream.snapshot_events(), expected(&cmds));
    assert_eq!(sink.downstream.duplicate_event_count(), 0);
    let metrics = &n.telemetry.snapshot().groups[&1];
    assert_eq!(metrics.downstream_lagging_rejected, 1);
    assert_eq!(metrics.write_errors, 0);
    n.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_orders_expire_unexecuted_while_cancels_and_recent_orders_run() {
    let sink = Sink::new(MemoryDownstream::new());
    let router = InMemoryRouter::new(Telemetry::new());
    let mut nodes = Vec::new();
    for id in 1..=2 {
        let mut n = node(id, &router);
        let mut opts = GroupOptions::default_for(1, NodeRole::Voter, StorageMode::Memory);
        opts.batcher_config.max_queue_wait = Duration::from_secs(2);
        let g = n
            .add_contract_group(opts, Some(sink.clone()), None)
            .await
            .unwrap();
        g.raft.runtime_config().elect(id == 1);
        router.register(id, 1, g.raft.clone());
        nodes.push(n);
    }
    let voters = (1..=2)
        .map(|id| (id, BasicNode::new(format!("n{id}"))))
        .collect();
    nodes[0]
        .bootstrap_group(1, voters, BTreeMap::new())
        .await
        .unwrap();
    let n = &nodes[0];
    let g = n.group(1).unwrap();
    let batcher = g.batcher(1).unwrap();
    let send = |cmd| {
        let batcher = batcher.clone();
        tokio::spawn(async move { batcher.submit(cmd).await })
    };
    for id in 1..=5 {
        submit(g, order(id, Side::Ask)).await;
    }

    router.isolate_node(2);
    let stalled = send(order(6, Side::Ask));
    wait_until!(n.telemetry.snapshot().batch_size.count == 6);

    let ioc = limit(7, Side::Bid, 100, 1, TimeInForce::Ioc);
    let market = MatchCommand::PlaceMarket {
        order_id: 8,
        user_id: 8,
        side: Side::Bid,
        qty: 1,
        slippage_bps: 0,
        price_limit: None,
        timestamp_ns: 8,
    };
    let expired = [send(ioc), send(market)];
    let cancel = send(MatchCommand::CancelOrder {
        order_id: 1,
        user_id: 1,
    });
    sleep(Duration::from_millis(2_200)).await;
    let recent: Vec<_> = (100..400)
        .map(|id| send(limit(id, Side::Ask, 200, 1, TimeInForce::Gtc)))
        .collect();
    wait_until!(n.telemetry.snapshot().commands_submitted == 309);
    assert_eq!(g.state_machine.active_orders().await, 5);
    router.heal_node(2);

    for reply in expired {
        assert!(matches!(
            timeout(WAIT, reply).await.unwrap().unwrap(),
            Err(BatcherError::QueueTimeout)
        ));
    }
    for reply in [stalled, cancel].into_iter().chain(recent) {
        let r = timeout(WAIT, reply).await.unwrap().unwrap().unwrap();
        assert_eq!((r.rejection, r.trades_executed), (None, 0));
    }
    assert_eq!(g.state_machine.active_orders().await, 305);
    let metrics = &n.telemetry.snapshot().groups[&1];
    assert_eq!(metrics.queue_timeout_rejected, 2);
    assert_eq!(metrics.write_errors, 0);
    assert!(metrics.batch_size.max > 256);

    for cmd in [ioc, market] {
        let r = timeout(WAIT, g.submit(cmd)).await.unwrap().unwrap();
        assert_eq!((r.rejection, r.trades_executed), (None, 1));
    }
    let last = submit(g, order(9, Side::Ask)).await;
    wait_until!(g.state_machine.confirmed_watermark().await == last);
    sink.downstream.assert_contiguous_no_gaps().unwrap();
    let events = sink.downstream.snapshot_events();
    let trades: Vec<_> = events
        .iter()
        .filter_map(|e| match e {
            MatchEvent::TradeExecuted {
                maker_order_id,
                taker_order_id,
                ..
            } => Some((*maker_order_id, *taker_order_id)),
            _ => None,
        })
        .collect();
    assert_eq!(trades, [(2, 7), (3, 8)]);
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, MatchEvent::OrderRejected { .. }))
    );
    for n in nodes {
        n.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timer_writes_only_the_successful_prefix_while_the_next_batch_retries() {
    let sink = Sink::new(MemoryDownstream::new());
    let mut n = node(1, &InMemoryRouter::new(Telemetry::new()));
    let mut opts = GroupOptions::default_for(1, NodeRole::Voter, StorageMode::Memory);
    opts.relay_config.watermark_batch_interval = 16;
    opts.relay_config.watermark_time_interval = Duration::from_millis(200);
    n.add_contract_group(opts, Some(sink.clone()), None)
        .await
        .unwrap();
    bootstrap(&n).await;
    let g = n.group(1).unwrap();
    let first = submit(g, order(1, Side::Ask)).await;
    wait_until!(sink.downstream.unique_event_count() == 2);
    sink.blocked.store(true, Ordering::SeqCst);
    let second = submit(g, order(2, Side::Bid)).await;
    wait_until!(sink.attempts.lock().ends_with(&[second, second, second]));
    wait_until!(g.state_machine.confirmed_watermark().await == first);
    assert_eq!(g.state_machine.pending_len().await, 1);
    assert_eq!(sink.downstream.unique_event_count(), 2);
    sink.blocked.store(false, Ordering::SeqCst);
    wait_until!(g.state_machine.confirmed_watermark().await == second);
    assert_eq!(sink.downstream.assert_contiguous_no_gaps(), Ok(4));
    n.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn slow_synchronous_mq_does_not_block_heartbeats_or_other_orders() {
    struct Slow {
        started: AtomicBool,
        released: AtomicBool,
        watchdog: AtomicBool,
    }
    impl DownstreamSink for Slow {
        fn open(self: Arc<Self>, _: GroupId) -> anyhow::Result<Box<dyn DownstreamSession>> {
            Ok(Box::new(SlowSession(self)))
        }
    }
    struct SlowSession(Arc<Slow>);
    impl DownstreamSession for SlowSession {
        fn send(&mut self, _: DownstreamRecord) -> DeliveryFuture {
            let slow = self.0.clone();
            Box::pin(async move {
                let acked = tokio::task::spawn_blocking(move || slow.wait()).await?;
                anyhow::ensure!(acked, "delivery timed out");
                Ok(())
            })
        }
    }
    impl Slow {
        fn wait(&self) -> bool {
            self.started.store(true, Ordering::SeqCst);
            let start = std::time::Instant::now();
            while !self.released.load(Ordering::SeqCst) {
                if start.elapsed() > Duration::from_secs(4) {
                    self.watchdog.store(true, Ordering::SeqCst);
                    return false;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            true
        }
    }
    let sink = Arc::new(Slow {
        started: AtomicBool::new(false),
        released: AtomicBool::new(false),
        watchdog: AtomicBool::new(false),
    });
    let router = InMemoryRouter::new(Telemetry::new());
    let mut nodes = vec![];
    for id in 1..=3 {
        let mut n = node(id, &router);
        let g = n
            .add_contract_group(
                GroupOptions::default_for(1, NodeRole::Voter, StorageMode::Memory),
                Some(sink.clone()),
                None,
            )
            .await
            .unwrap();
        router.register(id, 1, g.raft.clone());
        nodes.push(n);
    }
    nodes[0]
        .bootstrap_group(
            1,
            (1..=3)
                .map(|id| (id, BasicNode::new(format!("n{id}"))))
                .collect(),
            BTreeMap::new(),
        )
        .await
        .unwrap();
    let id = wait_for_leader(&nodes[0].group(1).unwrap().raft, WAIT)
        .await
        .unwrap();
    let g = nodes[id as usize - 1].group(1).unwrap();
    let metrics = g.raft.metrics();
    let term = metrics.borrow_watched().current_term;
    submit(g, order(1, Side::Ask)).await;
    wait_until!(sink.started.load(Ordering::SeqCst));
    let initial = metrics.borrow_watched().last_quorum_acked;
    sleep(Duration::from_millis(750)).await;
    let final_index = submit(g, order(2, Side::Bid)).await;
    assert!(!sink.watchdog.load(Ordering::SeqCst));
    assert!(metrics.borrow_watched().last_quorum_acked > initial);
    assert_eq!(metrics.borrow_watched().current_term, term);
    assert_eq!(g.state_machine.confirmed_watermark().await, 0);
    sink.released.store(true, Ordering::SeqCst);
    wait_until!(g.state_machine.confirmed_watermark().await == final_index);
    for n in nodes {
        n.shutdown().await;
    }
}

#[tokio::test]
async fn lost_mq_ack_retries_identical_events_without_reexecuting_the_trade() {
    struct LostAck {
        mq: Arc<MemoryDownstream>,
        ack: AtomicBool,
        attempts: Mutex<Vec<(u64, Vec<MatchEvent>)>>,
    }
    impl DownstreamSink for LostAck {
        fn open(self: Arc<Self>, _: GroupId) -> anyhow::Result<Box<dyn DownstreamSession>> {
            Ok(Session::boxed(move |record| {
                let events = match_wire::EventBatch::decode(&record.payload)
                    .unwrap()
                    .events;
                self.attempts.lock().push((record.first_log_index, events));
                self.mq.deliver(record).is_ok() && self.ack.load(Ordering::Acquire)
            }))
        }
    }
    let sink = Arc::new(LostAck {
        mq: MemoryDownstream::new(),
        ack: AtomicBool::new(true),
        attempts: Mutex::new(Vec::new()),
    });
    let router = InMemoryRouter::new(Telemetry::new());
    let opts = |role| GroupOptions::default_for(1, role, StorageMode::Memory);
    let (v, l) = start_pair(
        &router,
        opts(NodeRole::Voter),
        opts(NodeRole::SnapshotLearner),
        sink.clone(),
    )
    .await;
    let g = v.group(1).unwrap();
    let learner = &l.group(1).unwrap().state_machine;
    let first = submit(g, limit(1, Side::Ask, 100, 10, TimeInForce::Gtc)).await;
    wait_until!(learner.confirmed_watermark().await == first);
    sink.ack.store(false, Ordering::Release);
    let trade = submit(g, order(2, Side::Bid)).await;
    let retry = g.submit(order(2, Side::Bid)).await.unwrap();
    assert_eq!(
        retry.rejection,
        Some(match_core::RejectReason::DuplicateOrderId)
    );
    wait_until!(sink.mq.duplicate_event_count() >= 2);
    assert_eq!(g.state_machine.confirmed_watermark().await, first);
    assert_eq!(learner.depth_for(1, 1).await.unwrap().1, [(100, 10)]);
    assert_eq!(g.state_machine.depth_for(1, 1).await.unwrap().1, [(100, 9)]);
    sink.ack.store(true, Ordering::Release);
    wait_until!(learner.confirmed_watermark().await == retry.applied_log_index);
    {
        let sends = sink.attempts.lock();
        assert_eq!(sends[1].0, trade);
        assert!(
            sends[1..sends.len() - 1]
                .iter()
                .all(|batch| batch == &sends[1])
        );
        assert_eq!(sends.last().unwrap().0, retry.applied_log_index);
    }
    assert_eq!(sink.mq.assert_contiguous_no_gaps(), Ok(5));
    assert_eq!(
        sink.mq
            .snapshot_events()
            .iter()
            .filter(|e| matches!(e, MatchEvent::TradeExecuted { .. }))
            .count(),
        1
    );
    assert_eq!(
        learner.state_hash().await,
        g.state_machine.state_hash().await
    );
    v.shutdown().await;
    l.shutdown().await;
}
