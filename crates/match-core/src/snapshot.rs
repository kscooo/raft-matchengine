use roaring::RoaringTreemap;
use rustc_hash::FxHashSet;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::book::{MinuteBucket, OpenOrders, OrderBook};
use crate::types::{
    ContractId, ContractRules, INVALID_SLOT, OrderId, Price, Qty, SeqId, Side, TimeInForce, UserId,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotOrder {
    pub order_id: OrderId,
    pub user_id: UserId,
    pub side: Side,
    pub price: Price,
    pub remaining: Qty,
    pub original_qty: Qty,
    pub tif: TimeInForce,
    pub timestamp_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderBookSnapshot {
    pub rules: ContractRules,
    pub recent: BTreeMap<u64, Arc<RoaringTreemap>>,
    pub contract_id: ContractId,
    pub next_seq: SeqId,
    pub orders: Vec<SnapshotOrder>,
}

impl OrderBookSnapshot {
    pub fn is_valid(&self) -> bool {
        if !self.rules.valid() || self.next_seq == 0 {
            return false;
        }
        let mut ids = FxHashSet::default();
        let mut open_orders = OpenOrders::default();
        let mut best_bid = None;
        let mut best_ask = None;
        for o in &self.orders {
            if !matches!(o.tif, TimeInForce::Gtc | TimeInForce::PostOnly)
                || o.price <= 0
                || o.price % self.rules.tick_size != 0
                || !self.rules.accepts_qty(o.original_qty, false)
                || (o.price as u128) * u128::from(o.original_qty) < self.rules.min_notional
                || o.remaining == 0
                || o.remaining > o.original_qty
                || !o.remaining.is_multiple_of(self.rules.qty_step)
                || !ids.insert(o.order_id)
                || open_orders
                    .try_add(o.user_id, self.rules.max_open_orders_per_user)
                    .is_none()
            {
                return false;
            }
            match o.side {
                Side::Bid => best_bid = Some(best_bid.map_or(o.price, |p: Price| p.max(o.price))),
                Side::Ask => best_ask = Some(best_ask.map_or(o.price, |p: Price| p.min(o.price))),
            }
        }
        !matches!((best_bid, best_ask), (Some(b), Some(a)) if b >= a)
    }
}

impl OrderBook {
    pub fn to_snapshot(&self) -> OrderBookSnapshot {
        let mut orders = Vec::with_capacity(self.active_orders());
        for level in self.bids.values() {
            let mut cur = level.head;
            while cur != INVALID_SLOT {
                let n = self.pool.get(cur);
                orders.push(SnapshotOrder {
                    order_id: n.order_id,
                    user_id: n.user_id,
                    side: n.side,
                    price: n.price,
                    remaining: n.remaining,
                    original_qty: n.original_qty,
                    tif: n.tif,
                    timestamp_ns: n.timestamp_ns,
                });
                cur = n.next;
            }
        }
        for level in self.asks.values() {
            let mut cur = level.head;
            while cur != INVALID_SLOT {
                let n = self.pool.get(cur);
                orders.push(SnapshotOrder {
                    order_id: n.order_id,
                    user_id: n.user_id,
                    side: n.side,
                    price: n.price,
                    remaining: n.remaining,
                    original_qty: n.original_qty,
                    tif: n.tif,
                    timestamp_ns: n.timestamp_ns,
                });
                cur = n.next;
            }
        }
        OrderBookSnapshot {
            rules: self.rules,
            recent: self
                .recent
                .iter()
                .map(|(&minute, bucket)| {
                    let ids = match bucket {
                        MinuteBucket::Active(ids) => Arc::new(ids.clone()),
                        MinuteBucket::Sealed(ids) => ids.clone(),
                    };
                    (minute, ids)
                })
                .collect(),
            contract_id: self.contract_id,
            next_seq: self.next_seq,
            orders,
        }
    }

    pub fn from_snapshot(snap: &OrderBookSnapshot, min_pool_capacity: usize) -> Self {
        Self::try_from_snapshot(snap, min_pool_capacity)
            .expect("valid snapshot rules and order counts")
    }

    pub fn try_from_snapshot(snap: &OrderBookSnapshot, min_pool_capacity: usize) -> Option<Self> {
        if !snap.rules.valid() {
            return None;
        }
        let cap = min_pool_capacity
            .max(snap.orders.len().saturating_mul(2))
            .max(64);
        let mut book = Self::with_rules(snap.contract_id, cap, snap.rules);
        let newest = snap.recent.keys().next_back();
        for (&minute, ids) in &snap.recent {
            let bucket = if Some(&minute) == newest {
                MinuteBucket::Active((**ids).clone())
            } else {
                MinuteBucket::Sealed(ids.clone())
            };
            book.recent.insert(minute, bucket);
        }
        book.next_seq = snap.next_seq;
        for o in &snap.orders {
            book.insert_resting_silent(
                o.order_id,
                o.user_id,
                o.side,
                o.price,
                o.remaining,
                o.original_qty,
                o.tif,
                o.timestamp_ns,
            )?;
        }
        Some(book)
    }

    pub fn state_hash(&self) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(self.contract_id.to_le_bytes());
        hasher.update(self.next_seq.to_le_bytes());

        hasher.update(self.rules.tick_size.to_le_bytes());
        hasher.update(self.rules.qty_step.to_le_bytes());
        hasher.update(self.rules.min_qty.to_le_bytes());
        hasher.update(self.rules.max_limit_qty.to_le_bytes());
        hasher.update(self.rules.max_market_qty.to_le_bytes());
        hasher.update(self.rules.min_notional.to_le_bytes());
        hasher.update(self.rules.max_slippage_bps.to_le_bytes());
        hasher.update([self.rules.stp_mode as u8]);
        hasher.update(self.rules.max_fok_makers.to_le_bytes());
        hasher.update(self.rules.max_open_orders_per_user.to_le_bytes());
        hasher.update((self.recent.len() as u64).to_le_bytes());
        for (minute, bucket) in &self.recent {
            let ids = bucket.ids();
            hasher.update(minute.to_le_bytes());
            hasher.update(ids.len().to_le_bytes());
            for id in ids {
                hasher.update(id.to_le_bytes());
            }
        }
        for (&price, level) in &self.bids {
            hasher.update([0u8]);
            hasher.update(price.to_le_bytes());
            hasher.update(level.total_qty.to_le_bytes());
            hasher.update(level.order_count.to_le_bytes());
            let mut cur = level.head;
            while cur != INVALID_SLOT {
                let n = self.pool.get(cur);
                hash_order_node(&mut hasher, n);
                cur = n.next;
            }
        }

        for (&price, level) in &self.asks {
            hasher.update([1u8]);
            hasher.update(price.to_le_bytes());
            hasher.update(level.total_qty.to_le_bytes());
            hasher.update(level.order_count.to_le_bytes());
            let mut cur = level.head;
            while cur != INVALID_SLOT {
                let n = self.pool.get(cur);
                hash_order_node(&mut hasher, n);
                cur = n.next;
            }
        }

        hasher.finalize().into()
    }
}

#[inline]
fn hash_order_node(hasher: &mut Sha256, n: &crate::pool::OrderNode) {
    hasher.update(n.order_id.to_le_bytes());
    hasher.update(n.user_id.to_le_bytes());
    hasher.update(n.price.to_le_bytes());
    hasher.update(n.remaining.to_le_bytes());
    hasher.update(n.original_qty.to_le_bytes());
    hasher.update(n.timestamp_ns.to_le_bytes());
    hasher.update([n.side as u8, n.tif as u8]);
}
