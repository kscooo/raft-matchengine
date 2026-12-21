use std::collections::VecDeque;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::{SystemTime, UNIX_EPOCH};

use match_core::{MatchCommand, OrderId, Price, Side, TimeInForce};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

pub fn unix_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock before Unix epoch")
        .as_nanos() as u64
}

pub struct ContractWorkload {
    rng: StdRng,
    next_order_id: Arc<AtomicU64>,
    mid_price: Price,
    target_depth_per_side: usize,
    cross_pct: u32,
    resting_bids: VecDeque<(OrderId, u64)>,
    resting_asks: VecDeque<(OrderId, u64)>,
    user_count: u64,
}

impl ContractWorkload {
    pub fn new(
        seed: u64,
        target_depth_per_side: usize,
        cross_pct: u32,
        user_count: u64,
        next_order_id: Arc<AtomicU64>,
    ) -> Self {
        Self {
            rng: StdRng::seed_from_u64(seed),
            next_order_id,
            mid_price: 100_000,
            target_depth_per_side,
            cross_pct: cross_pct.min(100),
            resting_bids: VecDeque::with_capacity(target_depth_per_side + 64),
            resting_asks: VecDeque::with_capacity(target_depth_per_side + 64),
            user_count: user_count.max(1),
        }
    }

    pub fn next_command(&mut self) -> MatchCommand {
        let pick_bid = self.rng.gen_bool(0.5);
        let queue = if pick_bid {
            &mut self.resting_bids
        } else {
            &mut self.resting_asks
        };

        if queue.len() >= self.target_depth_per_side
            && self.rng.gen_bool(0.5)
            && let Some((oid, uid)) = queue.pop_front()
        {
            return MatchCommand::CancelOrder {
                order_id: oid,
                user_id: uid,
            };
        }

        let oid = self.next_order_id.fetch_add(1, Ordering::Relaxed);
        let timestamp_ns = unix_ns();
        let uid = (oid % self.user_count) + 1;
        let side = if pick_bid { Side::Bid } else { Side::Ask };
        let qty = self.rng.gen_range(1..=20);

        let should_cross = self.cross_pct > 0 && self.rng.gen_range(0..100) < self.cross_pct;
        if should_cross {
            let price = match side {
                Side::Bid => self.mid_price + self.rng.gen_range(5..=25),
                Side::Ask => self.mid_price - self.rng.gen_range(5..=25),
            };
            MatchCommand::PlaceLimit {
                order_id: oid,
                user_id: uid,
                side,
                price,
                qty,
                tif: TimeInForce::Ioc,
                timestamp_ns,
            }
        } else {
            let offset = self.rng.gen_range(1..=200);
            let price = match side {
                Side::Bid => self.mid_price - offset,
                Side::Ask => self.mid_price + offset,
            };
            match side {
                Side::Bid => self.resting_bids.push_back((oid, uid)),
                Side::Ask => self.resting_asks.push_back((oid, uid)),
            }
            MatchCommand::PlaceLimit {
                order_id: oid,
                user_id: uid,
                side,
                price,
                qty,
                tif: TimeInForce::Gtc,
                timestamp_ns,
            }
        }
    }
}
