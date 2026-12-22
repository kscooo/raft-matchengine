mod support;

use std::alloc::{GlobalAlloc, Layout};
use std::sync::atomic::{AtomicUsize, Ordering};

use match_core::{MatchCommand, OrderBook, Side, TimeInForce};
use support::Allocator;

struct CountingAllocator;

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;
static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);

fn count(ptr: *mut u8) -> *mut u8 {
    if !ptr.is_null() {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
    }
    ptr
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(unsafe { Allocator.alloc(layout) })
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count(unsafe { Allocator.alloc_zeroed(layout) })
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        count(unsafe { Allocator.realloc(ptr, layout, size) })
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { Allocator.dealloc(ptr, layout) }
    }
}

fn main() {
    let mut book = OrderBook::new(1, 4096);
    let mut events = Vec::with_capacity(64);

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

    let before = ALLOCATIONS.load(Ordering::Relaxed);
    let growths = book.pool.grow_count();

    for round in 0..1000u64 {
        let base_id = 10_000 + round * 4;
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

        book.execute(
            MatchCommand::CancelOrder {
                order_id: base_id,
                user_id: 2,
            },
            &mut events,
        );
        events.clear();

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

    let delta_blocks = ALLOCATIONS.load(Ordering::Relaxed) - before;
    println!(
        "allocator={} steady_state_allocations={delta_blocks} pool_growths={}",
        support::NAME,
        book.pool.grow_count() - growths
    );
}
