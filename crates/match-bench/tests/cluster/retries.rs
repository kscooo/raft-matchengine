use super::*;

const SECOND: u64 = 1_000_000_000;
const MINUTE: u64 = 60 * SECOND;

async fn books(dir: &TempDir) -> ([TestNode; 1], Arc<MemoryDownstream>) {
    let mq = MemoryDownstream::new();
    let (_, nodes) = start([Voter], |_| options(dir), |_| mq.clone()).await;
    (nodes, mq)
}

fn options(dir: &TempDir) -> GroupOptions {
    GroupOptions {
        contracts: two_books(),
        ..wal(dir, Voter)
    }
}

fn ask_at(id: u64, time: u64) -> MatchCommand {
    at(time, by_user(9, gtc(id, Ask, 99 + id as i64, 1)))
}

fn ioc_at(id: u64, time: u64) -> MatchCommand {
    at(time, by_user(99, place(id, Bid, 100, 1, Ioc)))
}

#[tokio::test]
async fn orders_too_far_in_the_future_are_rejected_before_enqueue() {
    let dir = tempdir().unwrap();
    let (nodes, mq) = books(&dir).await;
    let [g] = groups(&nodes);
    let hash = g.hash().await;
    let now = unix_ns();
    for cmd in [
        ask_at(1, now + 7 * SECOND),
        at(now + 90 * SECOND, market(2, Bid, 1, 0, None)),
        at(u64::MAX, market(2, Bid, 1, 0, None)),
    ] {
        let reply = nodes[0].submit(7, cmd).await;
        assert!(matches!(reply, Err(BatcherError::FutureTimestamp)));
    }
    let stats = nodes[0].telemetry.snapshot();
    assert_eq!(stats.groups[&1].future_timestamp_rejected, 3);
    assert_eq!(stats.groups[&1].batch_size.count, 0);
    assert_eq!((stats.commands_submitted, mq.unique_event_count()), (0, 0));
    assert_eq!(g.hash().await, hash);
    let now = unix_ns();
    g.check_on(7, ask_at(1, now + 5 * SECOND), None, 0).await;
    let last = g.check_on(7, ask_at(2, now), None, 0).await;
    g.check_on(8, at(now, gtc(2, Ask, 100, 1)), None, 0).await;
    wait_until!(g.watermark().await > last.applied_log_index);
    assert_eq!(g.active().await, 3);
    finish(nodes, &mq).await;
}

#[tokio::test]
async fn two_hour_gap_only_affects_retries_after_the_contract_clock_advances() {
    let dir = tempdir().unwrap();
    let (nodes, mq) = books(&dir).await;
    let [g] = groups(&nodes);
    let now = unix_ns();
    let old = now - 120 * MINUTE;
    let mut end = 0;
    for (cmd, rejection, trades) in [
        (ask_at(1, old), None, 0),
        (ask_at(1, old), Some(DuplicateOrderId), 0),
        (ask_at(2, old), None, 0),
        (ask_at(3, now), None, 0),
        (ask_at(1, old), Some(StaleOrder), 0),
        (ask_at(2, old), Some(StaleOrder), 0),
        (ask_at(4, old), Some(StaleOrder), 0),
        (ioc_at(5, now), None, 1),
    ] {
        let r = g.check_on(7, cmd, rejection, trades).await;
        end = r.applied_log_index;
    }
    g.confirm(end).await;
    assert_eq!(g.depth(7).await.1, [(101, 1), (102, 1)]);
    let mut events = trail(&mq);
    events.retain(|event| !event.starts_with("Ask"));
    assert_eq!(
        events,
        [
            "accept 1 1",
            "reject 1 DuplicateOrderId",
            "accept 2 1",
            "accept 3 1",
            "reject 1 StaleOrder",
            "reject 2 StaleOrder",
            "reject 4 StaleOrder",
            "trade 5x1 1@100 left 0"
        ]
    );
    finish(nodes, &mq).await;
}

#[tokio::test]
async fn unfilled_ioc_has_only_a_cancel_and_a_new_order_id_can_trade() {
    let dir = tempdir().unwrap();
    let (nodes, mq) = books(&dir).await;
    let [g] = groups(&nodes);
    let now = unix_ns();
    let old = ioc_at(7, now - 120 * MINUTE);
    g.check_on(7, old, None, 0).await;
    g.check_on(7, ask_at(1, now), None, 0).await;
    g.check_on(7, old, Some(StaleOrder), 0).await;
    let last = g.check_on(7, ioc_at(8, now), None, 1).await;
    g.confirm(last.applied_log_index).await;
    assert_eq!(mq.max_seq(), last.last_seq);
    assert_eq!(
        trail(&mq),
        [
            "cancel 7 1 IocRemainder",
            "accept 1 1",
            "Ask 100 1/1",
            "reject 7 StaleOrder",
            "trade 8x1 1@100 left 0",
            "Ask 100 0/0"
        ]
    );
    finish(nodes, &mq).await;
}

#[tokio::test]
async fn out_of_order_recovery_expires_at_the_eleventh_minute_bucket() {
    let dir = tempdir().unwrap();
    let (nodes, mq) = books(&dir).await;
    let [g] = groups(&nodes);
    let base = unix_ns() / MINUTE * MINUTE - 120 * MINUTE;
    let boundary = base + 11 * MINUTE;
    let old = ask_at(1, base);
    for (contract, cmd, rejection) in [
        (7, old, None),
        (7, ask_at(2, boundary - 1), None),
        (7, old, Some(DuplicateOrderId)),
        (7, ask_at(3, base + 1), None),
        (7, ask_at(4, boundary), None),
        (7, old, Some(StaleOrder)),
        (7, ask_at(5, base + 1), Some(StaleOrder)),
        (8, old, None),
    ] {
        g.check_on(contract, cmd, rejection, 0).await;
    }
    finish(nodes, &mq).await;
}

#[tokio::test]
async fn wal_replay_preserves_an_order_even_when_the_same_retry_is_too_far_ahead() {
    let dir = tempdir().unwrap();
    let ([n], mq) = books(&dir).await;
    let g = group(&n);
    let early = ask_at(1, unix_ns() + 90 * SECOND);
    let reply = n.submit(7, early).await;
    assert!(matches!(reply, Err(BatcherError::FutureTimestamp)));
    let (_, _, config_id) = n.router.peer_info(1, 1, 1).await.unwrap();
    let batch = RaftPayload::Batch {
        contract_id: 7,
        config_id,
        trace_batch_id: 0,
        commands: vec![early],
    };
    let committed = g.raft.client_write(batch).await.unwrap();
    assert_eq!(committed.response().len(), 1);
    assert_eq!(committed.response()[0].rejection, None);
    g.confirm(committed.log_id.index).await;
    let hash = g.hash().await;
    assert_eq!(trail(&mq)[0], "accept 1 1");
    leave(n).await;

    let n = open(1, &InMemoryRouter::default(), options(&dir), mq.clone()).await;
    let g = group(&n);
    g.leads().await;
    assert_eq!(g.hash().await, hash);
    let reply = n.submit(7, early).await;
    assert!(matches!(reply, Err(BatcherError::FutureTimestamp)));
    assert_eq!(n.telemetry.snapshot().commands_submitted, 0);
    assert_eq!(g.hash().await, hash);
    assert_eq!(g.depth(7).await.1, [(100, 1)]);
    assert_eq!(mq.unique_event_count(), 2);
    finish([n], &mq).await;
}
