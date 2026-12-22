mod support;

use std::alloc::{GlobalAlloc, Layout};
use std::sync::atomic::{AtomicUsize, Ordering};

use match_core::{OrderBook, Side, TimeInForce::*};
use support::{Allocator, cancel, place};

struct CountingAllocator;

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;
static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        unsafe { Allocator.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        unsafe { Allocator.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        unsafe { Allocator.realloc(ptr, layout, size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { Allocator.dealloc(ptr, layout) }
    }
}

fn main() {
    let mut book = OrderBook::new(1, 4096);
    let mut events = Vec::with_capacity(64);
    support::fill(&mut book, &mut events, 200, 100);
    let allocations = ALLOCATIONS.load(Ordering::Relaxed);
    let growths = book.pool.grow_count();
    for round in 0..1000u64 {
        let id = 10_000 + round * 4;
        for cmd in [
            place(id, Side::Bid, 99_900, 50, Gtc),
            cancel(id),
            place(id + 1, Side::Ask, 100_100, 25, Gtc),
            place(id + 2, Side::Bid, 100_100, 25, Ioc),
        ] {
            book.execute(cmd, &mut events);
            events.clear();
        }
    }
    println!(
        "allocator={} steady_state_allocations={} pool_growths={}",
        support::NAME,
        ALLOCATIONS.load(Ordering::Relaxed) - allocations,
        book.pool.grow_count() - growths
    );
}
