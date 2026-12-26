use std::collections::BTreeMap;
use std::sync::Arc;

use roaring::RoaringTreemap;
use rustc_hash::FxHashSet;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::book::{OpenOrders, OrderBook};
use crate::types::{
    ContractId, ContractRules, OrderId, Price, Qty, SeqId, Side, TimeInForce, UserId,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
    pub delisted: bool,
    pub recent: BTreeMap<u64, Arc<RoaringTreemap>>,
    pub contract_id: ContractId,
    pub next_seq: SeqId,
    pub next_public_seq: SeqId,
    pub timestamp_ns: u64,
    pub orders: Vec<SnapshotOrder>,
}

impl OrderBookSnapshot {
    pub fn is_valid(&self) -> bool {
        let rules = &self.rules;
        let mut ids = FxHashSet::default();
        let mut open_orders = OpenOrders::default();
        let prices = |side| {
            let orders = self.orders.iter().filter(move |o| o.side == side);
            orders.map(|o| o.price)
        };
        rules.valid()
            && self.next_seq.min(self.next_public_seq) > 0
            && !(self.delisted && !self.orders.is_empty())
            && self.orders.iter().all(|o| {
                matches!(o.tif, TimeInForce::Gtc | TimeInForce::PostOnly)
                    && rules.check_limit(o.price, o.original_qty).is_ok()
                    && (1..=o.original_qty).contains(&o.remaining)
                    && o.remaining.is_multiple_of(rules.qty_step)
                    && ids.insert(o.order_id)
                    && (open_orders.try_add(o.user_id, rules.max_open_orders(o.user_id))).is_some()
            })
            && !matches!((prices(Side::Bid).max(), prices(Side::Ask).min()), (Some(b), Some(a)) if b >= a)
    }
}

impl OrderBook {
    pub fn to_snapshot(&self) -> OrderBookSnapshot {
        let mut orders = Vec::with_capacity(self.active_orders());
        for level in self.levels.iter().flat_map(BTreeMap::values) {
            orders.extend(self.pool.queue(level.head).map(|n| SnapshotOrder {
                order_id: n.order_id,
                user_id: n.user_id,
                side: n.side,
                price: n.price,
                remaining: n.remaining,
                original_qty: n.original_qty,
                tif: n.tif,
                timestamp_ns: n.timestamp_ns,
            }));
        }
        OrderBookSnapshot {
            rules: self.rules.clone(),
            delisted: self.delisted,
            recent: self.recent.clone(),
            contract_id: self.contract_id,
            next_seq: self.next_seq,
            next_public_seq: self.public.next_seq,
            timestamp_ns: self.timestamp_ns,
            orders,
        }
    }

    pub fn try_from_snapshot(snap: &OrderBookSnapshot, min_pool_capacity: usize) -> Option<Self> {
        if !snap.rules.valid() {
            return None;
        }
        let capacity = min_pool_capacity
            .max(snap.orders.len().saturating_mul(2))
            .max(64);
        let mut book = Self::with_rules(snap.contract_id, capacity, snap.rules.clone());
        book.delisted = snap.delisted;
        book.recent = snap.recent.clone();
        book.next_seq = snap.next_seq;
        book.public.next_seq = snap.next_public_seq;
        book.timestamp_ns = snap.timestamp_ns;
        for order in &snap.orders {
            book.insert(order)?;
        }
        Some(book)
    }

    pub fn state_hash(&self) -> [u8; 32] {
        let mut hasher = Sha256::new();
        macro_rules! hash {
            ($($value:expr),* $(,)?) => { $(hasher.update($value.to_le_bytes());)* };
        }
        let r = &self.rules;
        hash!(
            self.contract_id,
            self.next_seq,
            self.public.next_seq,
            self.timestamp_ns,
            u8::from(self.delisted),
            r.tick_size,
            r.qty_step,
            r.min_qty
        );
        hash!(
            r.max_limit_qty,
            r.max_market_qty,
            r.min_notional,
            r.max_slippage_bps
        );
        hash!(
            r.max_fok_makers,
            r.max_open_orders_per_user,
            r.max_open_orders_by_user.len() as u64
        );
        for (user, max) in &r.max_open_orders_by_user {
            hash!(user, max);
        }
        hash!(self.recent.len() as u64);
        for (minute, ids) in &self.recent {
            hash!(minute, ids.len());
            for id in ids.iter() {
                hash!(id);
            }
        }
        for (side, levels) in self.levels.iter().enumerate() {
            for (price, level) in levels {
                hash!(side as u8, price, level.total_qty, level.order_count);
                for n in self.pool.queue(level.head) {
                    hash!(n.order_id, n.user_id, n.price, n.remaining, n.original_qty);
                    hash!(n.timestamp_ns, n.side as u8, n.tif as u8);
                }
            }
        }
        hasher.finalize().into()
    }
}
