//! Deterministic canonical snapshots and SHA-256 state hashing.
//!
//! Snapshots and hashes traverse `bids` and `asks` via `BTreeMap` and per-level FIFO
//! linked lists so every replica produces byte-identical output.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::book::OrderBook;
use crate::types::{INVALID_SLOT, MarketId, OrderId, Price, Qty, SeqId, Side, TimeInForce, UserId};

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderBookSnapshot {
    pub market_id: MarketId,
    pub next_seq: SeqId,
    /// Orders serialized in canonical order: bids (ascending price, FIFO) then asks (ascending price, FIFO).
    pub orders: Vec<SnapshotOrder>,
}

impl OrderBook {
    /// Export a canonical, deterministic snapshot of the order book.
    pub fn to_snapshot(&self) -> OrderBookSnapshot {
        let mut orders = Vec::with_capacity(self.active_orders());
        for (_, level) in &self.bids {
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
        for (_, level) in &self.asks {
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
            market_id: self.market_id,
            next_seq: self.next_seq,
            orders,
        }
    }

    /// Reconstruct an `OrderBook` from a canonical snapshot with pre-allocated pool headroom.
    pub fn from_snapshot(snap: &OrderBookSnapshot, min_pool_capacity: usize) -> Self {
        let cap = min_pool_capacity.max(snap.orders.len().saturating_mul(2)).max(64);
        let mut book = Self::new(snap.market_id, cap);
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
            );
        }
        book
    }

    /// Compute a deterministic SHA-256 digest of the entire order book state.
    pub fn state_hash(&self) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(self.market_id.to_le_bytes());
        hasher.update(self.next_seq.to_le_bytes());

        for (&price, level) in &self.bids {
            hasher.update([0u8]); // bid marker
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
            hasher.update([1u8]); // ask marker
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::MatchCommand;

    #[test]
    fn snapshot_roundtrip_preserves_exact_state_hash() {
        let mut book = OrderBook::new(7, 128);
        let mut ev = Vec::new();
        for i in 1..=20u64 {
            let side = if i % 2 == 0 { Side::Bid } else { Side::Ask };
            let price = if side == Side::Bid {
                1000 - (i as i64)
            } else {
                1010 + (i as i64)
            };
            book.execute(
                MatchCommand::PlaceLimit {
                    order_id: i,
                    user_id: i % 5,
                    side,
                    price,
                    qty: i * 10,
                    tif: TimeInForce::Gtc,
                    timestamp_ns: i,
                },
                &mut ev,
            );
        }
        let h1 = book.state_hash();
        let snap = book.to_snapshot();
        let restored = OrderBook::from_snapshot(&snap, 128);
        assert_eq!(h1, restored.state_hash());
        assert_eq!(book.depth(10), restored.depth(10));
    }
}
