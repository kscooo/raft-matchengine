mod support;

use criterion::{Criterion, black_box, criterion_group, criterion_main};
use match_core::{MatchCommand, OrderBook, Side, TimeInForce};

#[global_allocator]
static GLOBAL: support::Allocator = support::Allocator;

fn bench_orderbook(c: &mut Criterion) {
    eprintln!("allocator={}", support::NAME);
    c.bench_function("orderbook_place_and_cancel_5000_depth", |b| {
        let mut book = OrderBook::new(1, 32_768);
        let mut events = Vec::with_capacity(64);
        for i in 1..=10_000u64 {
            let side = if i % 2 == 0 { Side::Bid } else { Side::Ask };
            let offset = ((i / 2) % 500) as i64;
            let price = if side == Side::Bid {
                100_000 - offset
            } else {
                100_100 + offset
            };
            book.execute(
                MatchCommand::PlaceLimit {
                    order_id: i,
                    user_id: i % 100,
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

        let mut next_id = 100_000u64;
        b.iter(|| {
            let id = next_id;
            next_id += 1;
            book.execute(
                black_box(MatchCommand::PlaceLimit {
                    order_id: id,
                    user_id: 42,
                    side: Side::Bid,
                    price: 100_000 - (id % 50) as i64,
                    qty: 10,
                    tif: TimeInForce::Gtc,
                    timestamp_ns: id,
                }),
                &mut events,
            );
            events.clear();
            book.execute(
                black_box(MatchCommand::CancelOrder {
                    order_id: id,
                    user_id: 42,
                }),
                &mut events,
            );
            events.clear();
        });
    });
}

criterion_group!(benches, bench_orderbook);
criterion_main!(benches);
