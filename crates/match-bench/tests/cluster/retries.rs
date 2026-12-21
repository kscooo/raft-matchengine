use super::*;
use match_core::{RaftPayload, RejectReason};
use match_raft::BatcherError;
use match_raft::network::GroupRouter;

const SECOND: u64 = 1_000_000_000;
const MINUTE: u64 = 60 * SECOND;

fn options(dir: &tempfile::TempDir) -> GroupOptions {
    let mut opts = wal(dir, NodeRole::Voter);
    opts.contracts = super::groups::contracts();
    opts
}

async fn start() -> (tempfile::TempDir, TestNode, Arc<MemoryDownstream>) {
    let dir = tempfile::tempdir().unwrap();
    let mut n = node(1, &InMemoryRouter::new(Telemetry::new()));
    let mq = MemoryDownstream::new();
    n.add_contract_group(options(&dir), Some(mq.clone()), None)
        .await
        .unwrap();
    bootstrap(&n).await;
    (dir, n, mq)
}

fn unix_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}

fn ask_at(order_id: u64, timestamp_ns: u64) -> MatchCommand {
    MatchCommand::PlaceLimit {
        order_id,
        user_id: 9,
        side: Side::Ask,
        price: 99 + order_id as i64,
        qty: 1,
        tif: TimeInForce::Gtc,
        timestamp_ns,
    }
}

fn ioc_bid_at(order_id: u64, timestamp_ns: u64) -> MatchCommand {
    MatchCommand::PlaceLimit {
        order_id,
        user_id: 99,
        side: Side::Bid,
        price: 100,
        qty: 1,
        tif: TimeInForce::Ioc,
        timestamp_ns,
    }
}

#[tokio::test]
async fn five_second_limit_rejects_future_orders_before_enqueue() {
    let (_dir, n, mq) = start().await;
    let g = n.group(1).unwrap();
    let hash = g.state_machine.state_hash().await;
    for cmd in [
        ask_at(1, unix_ns() + 6 * SECOND),
        MatchCommand::PlaceMarket {
            order_id: 2,
            user_id: 99,
            side: Side::Bid,
            qty: 1,
            slippage_bps: 0,
            price_limit: None,
            timestamp_ns: unix_ns() + 90 * SECOND,
        },
    ] {
        assert!(matches!(
            n.submit(7, cmd).await,
            Err(BatcherError::FutureTimestamp)
        ));
    }
    let metrics = n.telemetry.snapshot();
    assert_eq!(metrics.groups[&1].future_timestamp_rejected, 2);
    assert_eq!(metrics.commands_submitted, 0);
    assert_eq!(g.state_machine.state_hash().await, hash);
    assert_eq!(mq.unique_event_count(), 0);
    let now = unix_ns();
    let first = n.submit(7, ask_at(1, now + 5 * SECOND)).await.unwrap();
    assert_eq!(first.rejection, None);
    let normal = n.submit(7, ask_at(2, now)).await.unwrap();
    assert_eq!(normal.rejection, None);
    wait_until!(g.state_machine.confirmed_watermark().await == normal.applied_log_index);
    assert_eq!(g.state_machine.active_orders().await, 2);
    n.shutdown().await;
}

#[tokio::test]
async fn two_hour_gap_only_affects_retries_after_the_contract_clock_advances() {
    let (_dir, n, mq) = start().await;
    let g = n.group(1).unwrap();
    let now = unix_ns();
    let before_outage = now - 120 * MINUTE;
    let first = n.submit(7, ask_at(1, before_outage)).await.unwrap();
    assert_eq!(first.rejection, None);
    let replay = n.submit(7, ask_at(1, before_outage)).await.unwrap();
    assert_eq!(replay.rejection, Some(RejectReason::DuplicateOrderId));
    let pending = n.submit(7, ask_at(2, before_outage)).await.unwrap();
    assert_eq!(pending.rejection, None);
    let fresh = n.submit(7, ask_at(3, now)).await.unwrap();
    assert_eq!(fresh.rejection, None);
    let mut end = 0;
    for id in [1, 2, 4] {
        let late = n.submit(7, ask_at(id, before_outage)).await.unwrap();
        assert_eq!(
            (late.rejection, late.trades_executed),
            (Some(RejectReason::StaleOrder), 0)
        );
        end = late.applied_log_index;
    }
    wait_until!(g.state_machine.confirmed_watermark().await == end);
    assert_eq!(
        g.state_machine.depth_for(7, 5).await.unwrap().1,
        [(100, 1), (101, 1), (102, 1)]
    );
    let events = mq.snapshot_events();
    for (id, accepted) in [(1, 1), (2, 1), (4, 0)] {
        let count =
            |wanted: fn(&MatchEvent, u64) -> bool| events.iter().filter(|e| wanted(e, id)).count();
        assert_eq!(
            count(
                |e, id| matches!(e, MatchEvent::OrderAccepted { order_id, .. } if *order_id == id)
            ),
            accepted
        );
        assert_eq!(
            count(|e, id| matches!(
                e,
                MatchEvent::OrderRejected {
                    order_id,
                    reason: RejectReason::StaleOrder,
                    ..
                } if *order_id == id
            )),
            1
        );
    }
    n.shutdown().await;
}

#[tokio::test]
async fn stale_retry_leaves_the_original_resting_order_tradable() {
    let (_dir, n, mq) = start().await;
    let g = n.group(1).unwrap();
    let now = unix_ns();
    let old = ask_at(1, now - 120 * MINUTE);
    assert_eq!(n.submit(7, old).await.unwrap().rejection, None);
    assert_eq!(n.submit(7, ask_at(2, now)).await.unwrap().rejection, None);
    let stale = n.submit(7, old).await.unwrap();
    assert_eq!(
        (stale.rejection, stale.trades_executed),
        (Some(RejectReason::StaleOrder), 0)
    );
    assert_eq!(
        g.state_machine.depth_for(7, 2).await.unwrap().1,
        [(100, 1), (101, 1)]
    );
    let fill = n.submit(7, ioc_bid_at(3, now)).await.unwrap();
    assert_eq!((fill.rejection, fill.trades_executed), (None, 1));
    wait_until!(g.state_machine.confirmed_watermark().await == fill.applied_log_index);
    let events = mq.snapshot_events();
    assert!(
        events
            .iter()
            .any(|e| matches!(e, MatchEvent::OrderRejected {
        order_id: 1, reason: RejectReason::StaleOrder, seq, ..
    } if *seq == stale.last_seq))
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, MatchEvent::TradeExecuted {
        maker_order_id: 1, taker_order_id: 3, qty: 1, maker_remaining: 0, seq, ..
    } if *seq > stale.last_seq))
    );
    assert_eq!(g.state_machine.depth_for(7, 2).await.unwrap().1, [(101, 1)]);
    n.shutdown().await;
}

#[tokio::test]
async fn unfilled_ioc_has_only_a_cancel_and_a_new_order_id_can_trade() {
    let (_dir, n, mq) = start().await;
    let g = n.group(1).unwrap();
    let now = unix_ns();
    let old = ioc_bid_at(7, now - 120 * MINUTE);
    let first = n.submit(7, old).await.unwrap();
    assert_eq!((first.rejection, first.trades_executed), (None, 0));
    wait_until!(g.state_machine.confirmed_watermark().await == first.applied_log_index);
    assert!(matches!(
        mq.snapshot_events().as_slice(),
        [MatchEvent::OrderCanceled {
            order_id: 7,
            canceled_qty: 1,
            ..
        }]
    ));
    assert_eq!(n.submit(7, ask_at(1, now)).await.unwrap().rejection, None);
    let stale = n.submit(7, old).await.unwrap();
    assert_eq!(
        (stale.rejection, stale.trades_executed),
        (Some(RejectReason::StaleOrder), 0)
    );
    wait_until!(g.state_machine.confirmed_watermark().await == stale.applied_log_index);
    assert_eq!(mq.assert_contiguous_no_gaps().unwrap(), stale.last_seq);
    let events = mq.snapshot_events();
    assert!(matches!(
        events.last(),
        Some(MatchEvent::OrderRejected {
            order_id: 7,
            reason: RejectReason::StaleOrder,
            ..
        })
    ));
    assert!(!events.iter().any(|e| matches!(
        e,
        MatchEvent::OrderAccepted { order_id: 7, .. } | MatchEvent::TradeExecuted { .. }
    )));
    let new_order = n.submit(7, ioc_bid_at(8, now)).await.unwrap();
    assert_eq!((new_order.rejection, new_order.trades_executed), (None, 1));
    wait_until!(g.state_machine.confirmed_watermark().await == new_order.applied_log_index);
    assert!(mq.snapshot_events().iter().any(|e| matches!(
        e,
        MatchEvent::TradeExecuted {
            taker_order_id: 8,
            maker_order_id: 1,
            qty: 1,
            ..
        }
    )));
    n.shutdown().await;
}

#[tokio::test]
async fn out_of_order_recovery_expires_at_the_eleventh_minute_bucket() {
    let (_dir, n, _mq) = start().await;
    let base = unix_ns() / MINUTE * MINUTE - 120 * MINUTE;
    let old = ask_at(1, base);
    assert_eq!(n.submit(7, old).await.unwrap().rejection, None);
    let boundary = base + 11 * MINUTE;
    assert_eq!(
        n.submit(7, ask_at(2, boundary - 1))
            .await
            .unwrap()
            .rejection,
        None
    );
    assert_eq!(
        n.submit(7, old).await.unwrap().rejection,
        Some(RejectReason::DuplicateOrderId)
    );
    assert_eq!(
        n.submit(7, ask_at(3, base + 1)).await.unwrap().rejection,
        None
    );
    assert_eq!(
        n.submit(7, ask_at(4, boundary)).await.unwrap().rejection,
        None
    );
    for cmd in [old, ask_at(5, base + 1)] {
        assert_eq!(
            n.submit(7, cmd).await.unwrap().rejection,
            Some(RejectReason::StaleOrder)
        );
    }
    assert_eq!(n.submit(8, old).await.unwrap().rejection, None);
    n.shutdown().await;
}

#[tokio::test]
async fn wal_replay_preserves_an_order_even_when_the_same_retry_is_too_far_ahead() {
    let (dir, n, mq) = start().await;
    let g = n.group(1).unwrap();
    let old = ask_at(1, unix_ns() + 90 * SECOND);
    assert!(matches!(
        n.submit(7, old).await,
        Err(BatcherError::FutureTimestamp)
    ));
    n.router.register(1, 1, g.raft.clone());
    let (_, _, config_id) = n.router.peer_info(1, 1, 1).await.unwrap();
    let committed = g
        .raft
        .client_write(RaftPayload::Batch {
            contract_id: 7,
            config_id,
            trace_batch_id: 0,
            commands: vec![old],
        })
        .await
        .unwrap();
    assert_eq!(committed.response().len(), 1);
    assert_eq!(committed.response()[0].rejection, None);
    wait_until!(g.state_machine.confirmed_watermark().await == committed.log_id.index);
    let hash = g.state_machine.state_hash().await;
    let before = mq.snapshot_events();
    assert!(matches!(
        before.first(),
        Some(MatchEvent::OrderAccepted { order_id: 1, .. })
    ));
    n.router.unregister_node(1);
    n.shutdown().await;

    let mut restarted = node(1, &InMemoryRouter::new(Telemetry::new()));
    restarted
        .add_contract_group(options(&dir), Some(mq.clone()), None)
        .await
        .unwrap();
    let g = restarted.group(1).unwrap();
    wait_until_this_node_is_leader(&g.raft, WAIT).await.unwrap();
    assert_eq!(g.state_machine.state_hash().await, hash);
    assert!(matches!(
        restarted.submit(7, old).await,
        Err(BatcherError::FutureTimestamp)
    ));
    assert_eq!(restarted.telemetry.snapshot().commands_submitted, 0);
    assert_eq!(g.state_machine.state_hash().await, hash);
    assert_eq!(g.state_machine.depth_for(7, 1).await.unwrap().1, [(100, 1)]);
    assert_eq!(mq.snapshot_events(), before);
    assert_eq!(mq.duplicate_event_count(), 0);
    restarted.shutdown().await;
}
