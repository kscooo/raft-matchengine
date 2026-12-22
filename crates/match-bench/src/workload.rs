use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use match_core::{MatchCommand, OrderId, Price, Side, TimeInForce};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const MID_PRICE: Price = 100_000;
const USERS: u64 = 10_000;

pub fn unix_ns() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.expect("clock before Unix epoch").as_nanos() as u64
}

pub struct ContractWorkload {
    rng: StdRng,
    next_order_id: Arc<AtomicU64>,
    depth: usize,
    cross_pct: u32,
    resting: [VecDeque<(OrderId, u64)>; 2],
}

impl ContractWorkload {
    pub fn new(seed: u64, depth: usize, cross_pct: u32, next_order_id: Arc<AtomicU64>) -> Self {
        Self {
            rng: StdRng::seed_from_u64(seed),
            next_order_id,
            depth,
            cross_pct,
            resting: Default::default(),
        }
    }

    pub fn next_command(&mut self) -> MatchCommand {
        let rng = &mut self.rng;
        let side = if rng.gen_bool(0.5) {
            Side::Bid
        } else {
            Side::Ask
        };
        let resting = &mut self.resting[side as usize];
        if resting.len() >= self.depth
            && rng.gen_bool(0.5)
            && let Some((order_id, user_id)) = resting.pop_front()
        {
            return MatchCommand::CancelOrder { order_id, user_id };
        }
        let order_id = self.next_order_id.fetch_add(1, Ordering::Relaxed);
        let user_id = order_id % USERS + 1;
        let qty = rng.gen_range(1..=20);
        let cross = self.cross_pct > 0 && rng.gen_range(0..100) < self.cross_pct;
        let (tif, offset) = if cross {
            (TimeInForce::Ioc, rng.gen_range(5..=25))
        } else {
            resting.push_back((order_id, user_id));
            (TimeInForce::Gtc, -rng.gen_range(1..=200))
        };
        let price = match side {
            Side::Bid => MID_PRICE + offset,
            Side::Ask => MID_PRICE - offset,
        };
        MatchCommand::PlaceLimit {
            order_id,
            user_id,
            side,
            price,
            qty,
            tif,
            timestamp_ns: unix_ns(),
        }
    }
}
