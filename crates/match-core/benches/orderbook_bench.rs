mod support;

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use match_core::{OrderBook, Side, TimeInForce};
use support::{cancel, place};

#[global_allocator]
static GLOBAL: support::Allocator = support::Allocator;

fn bench_orderbook(c: &mut Criterion) {
    eprintln!("allocator={}", support::NAME);
    c.bench_function("orderbook_place_and_cancel_5000_depth", |b| {
        let mut book = OrderBook::new(1, 32_768);
        let mut events = Vec::with_capacity(64);
        support::fill(&mut book, &mut events, 10_000, 500);
        let mut id = 100_000u64;
        b.iter(|| {
            id += 1;
            let price = 100_000 - (id % 50) as i64;
            let order = place(id, Side::Bid, price, 10, TimeInForce::Gtc);
            for cmd in [order, cancel(id)] {
                book.execute(black_box(cmd), &mut events);
                events.clear();
            }
        });
    });
}

criterion_group!(benches, bench_orderbook);
criterion_main!(benches);
