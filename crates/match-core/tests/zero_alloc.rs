//! Heap allocation audit verifying zero heap allocations on steady-state order matching & cancel.

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

use match_core::{MatchCommand, OrderBook, Side, TimeInForce};

#[test]
fn steady_state_place_match_cancel_has_zero_heap_allocations() {
    let _profiler = dhat::Profiler::builder().testing().build();

    let mut book = OrderBook::new(1, 4096);
    let mut events = Vec::with_capacity(64);

    // Pre-populate resting orders across 20 price levels per side so BTree nodes & FxHashMap buckets exist.
    for i in 1..=200u64 {
        let side = if i % 2 == 0 { Side::Bid } else { Side::Ask };
        let price = if side == Side::Bid {
            99_900 - ((i % 20) as i64) * 10
        } else {
            100_100 + ((i % 20) as i64) * 10
        };
        book.execute(
            MatchCommand::PlaceLimit {
                order_id: i,
                user_id: 1,
                side,
                price,
                qty: 100,
                tif: TimeInForce::Gtc,
                timestamp_ns: i,
            },
            &mut events,
        );
        events.clear();
    }

    let before = dhat::HeapStats::get();

    // Steady-state loop: place resting orders at existing price levels, cross-match, and cancel.
    for round in 0..1000u64 {
        let base_id = 10_000 + round * 4;
        // 1) Rest a bid at an existing price level
        book.execute(
            MatchCommand::PlaceLimit {
                order_id: base_id,
                user_id: 2,
                side: Side::Bid,
                price: 99_900,
                qty: 50,
                tif: TimeInForce::Gtc,
                timestamp_ns: base_id,
            },
            &mut events,
        );
        events.clear();

        // 2) Cancel it immediately
        book.execute(
            MatchCommand::CancelOrder {
                order_id: base_id,
                user_id: 2,
            },
            &mut events,
        );
        events.clear();

        // 3) Rest an ask at an existing level and cross it with an IOC bid
        book.execute(
            MatchCommand::PlaceLimit {
                order_id: base_id + 1,
                user_id: 3,
                side: Side::Ask,
                price: 100_100,
                qty: 25,
                tif: TimeInForce::Gtc,
                timestamp_ns: base_id + 1,
            },
            &mut events,
        );
        events.clear();

        book.execute(
            MatchCommand::PlaceLimit {
                order_id: base_id + 2,
                user_id: 4,
                side: Side::Bid,
                price: 100_100,
                qty: 25,
                tif: TimeInForce::Ioc,
                timestamp_ns: base_id + 2,
            },
            &mut events,
        );
        events.clear();
    }

    let after = dhat::HeapStats::get();
    let delta_blocks = after.total_blocks - before.total_blocks;
    assert_eq!(
        delta_blocks, 0,
        "Expected 0 heap allocations in steady-state hot path, got {delta_blocks}"
    );
    assert_eq!(book.pool.grow_count(), 0);
}
