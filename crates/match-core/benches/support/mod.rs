use match_core::{MatchCommand, MatchEvent, OrderBook, Side, TimeInForce};

#[cfg(target_os = "macos")]
pub use mimalloc::MiMalloc as Allocator;
#[cfg(not(target_os = "macos"))]
pub use tikv_jemallocator::Jemalloc as Allocator;

pub const NAME: &str = if cfg!(target_os = "macos") {
    "mimalloc"
} else {
    "jemalloc"
};

pub fn place(id: u64, side: Side, price: i64, qty: u64, tif: TimeInForce) -> MatchCommand {
    MatchCommand::PlaceLimit {
        order_id: id,
        user_id: 1,
        side,
        price,
        qty,
        tif,
        timestamp_ns: id,
    }
}

pub fn cancel(order_id: u64) -> MatchCommand {
    MatchCommand::CancelOrder {
        order_id,
        user_id: 1,
    }
}

pub fn fill(book: &mut OrderBook, events: &mut Vec<MatchEvent>, orders: u64, levels: u64) {
    for id in 1..=orders {
        let offset = (id / 2 % levels) as i64;
        let (side, price) = match id % 2 {
            0 => (Side::Bid, 100_000 - offset),
            _ => (Side::Ask, 100_100 + offset),
        };
        book.execute(place(id, side, price, 100, TimeInForce::Gtc), events);
        events.clear();
    }
}
