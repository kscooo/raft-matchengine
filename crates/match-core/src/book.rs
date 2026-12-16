//! Deterministic in-memory limit/market order book built on `BTreeMap` + `OrderPool` + `FxHashMap`.
//!
//! Determinism guarantees:
//! - No local clock reads.
//! - Fixed-point integer prices and quantities (128-bit intermediates for slippage math).
//! - `FxHashMap` is used ONLY for O(1) point lookups (`OrderId -> SlotIdx`), NEVER iterated.
//! - All price matching, depth queries, and snapshots traverse `BTreeMap` and FIFO lists in strict order.

use std::collections::BTreeMap;

use rustc_hash::FxHashMap;

use crate::pool::{OrderNode, OrderPool};
use crate::types::{
    INVALID_SLOT, MarketId, MatchCommand, MatchEvent, OrderId, Price, Qty, RejectReason, SeqId,
    Side, SlotIdx, TimeInForce, UserId,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PriceLevel {
    pub head: SlotIdx,
    pub tail: SlotIdx,
    pub total_qty: Qty,
    pub order_count: u32,
}

impl PriceLevel {
    #[inline]
    const fn empty() -> Self {
        Self {
            head: INVALID_SLOT,
            tail: INVALID_SLOT,
            total_qty: 0,
            order_count: 0,
        }
    }
}

pub struct OrderBook {
    pub market_id: MarketId,
    /// Ascending price map; `first_key_value()` is `best_ask`.
    pub asks: BTreeMap<Price, PriceLevel>,
    /// Ascending price map; `last_key_value()` is `best_bid`.
    pub bids: BTreeMap<Price, PriceLevel>,
    /// Pre-allocated contiguous pool of resting orders.
    pub pool: OrderPool,
    /// O(1) lookup for cancel & duplicate-id rejection. NEVER iterate this map.
    pub order_index: FxHashMap<OrderId, SlotIdx>,
    /// Cached BBO for fast non-crossing checks.
    pub best_bid: Option<Price>,
    pub best_ask: Option<Price>,
    /// Monotonic event sequence number for this market.
    pub next_seq: SeqId,
}

impl OrderBook {
    pub fn new(market_id: MarketId, initial_order_capacity: usize) -> Self {
        let mut order_index = FxHashMap::default();
        order_index.reserve(initial_order_capacity);
        Self {
            market_id,
            asks: BTreeMap::new(),
            bids: BTreeMap::new(),
            pool: OrderPool::with_capacity(initial_order_capacity),
            order_index,
            best_bid: None,
            best_ask: None,
            next_seq: 1,
        }
    }

    #[inline]
    fn alloc_seq(&mut self) -> SeqId {
        let seq = self.next_seq;
        self.next_seq += 1;
        seq
    }

    #[inline]
    pub fn active_orders(&self) -> usize {
        self.pool.active_count()
    }

    #[inline]
    pub fn price_level_counts(&self) -> (usize, usize) {
        (self.bids.len(), self.asks.len())
    }

    /// Execute one deterministic command, appending all produced events into caller-owned `out`.
    /// Returns the number of trades executed by this command.
    #[inline]
    pub fn execute(&mut self, cmd: MatchCommand, out: &mut Vec<MatchEvent>) -> u32 {
        match cmd {
            MatchCommand::PlaceLimit {
                order_id,
                user_id,
                side,
                price,
                qty,
                tif,
                timestamp_ns,
            } => self.place_limit(order_id, user_id, side, price, qty, tif, timestamp_ns, out),
            MatchCommand::PlaceMarket {
                order_id,
                user_id,
                side,
                qty,
                slippage_bps,
                max_price_limit,
                timestamp_ns,
            } => self.place_market(
                order_id,
                user_id,
                side,
                qty,
                slippage_bps,
                max_price_limit,
                timestamp_ns,
                out,
            ),
            MatchCommand::CancelOrder { order_id, user_id } => {
                self.cancel_order(order_id, user_id, out);
                0
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn place_limit(
        &mut self,
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        price: Price,
        qty: Qty,
        tif: TimeInForce,
        timestamp_ns: u64,
        out: &mut Vec<MatchEvent>,
    ) -> u32 {
        if price <= 0 {
            self.emit_reject(order_id, user_id, RejectReason::InvalidPrice, out);
            return 0;
        }
        if qty == 0 {
            self.emit_reject(order_id, user_id, RejectReason::InvalidQty, out);
            return 0;
        }
        if self.order_index.contains_key(&order_id) {
            self.emit_reject(order_id, user_id, RejectReason::DuplicateOrderId, out);
            return 0;
        }

        let crosses = self.would_cross(side, price);
        if tif == TimeInForce::PostOnly && crosses {
            self.emit_reject(order_id, user_id, RejectReason::PostOnlyWouldCross, out);
            return 0;
        }
        if tif == TimeInForce::Fok && !self.can_fill_completely(side, price, qty) {
            self.emit_reject(
                order_id,
                user_id,
                RejectReason::FokInsufficientLiquidity,
                out,
            );
            return 0;
        }

        let mut remaining = qty;
        let mut trades = 0u32;
        if crosses {
            trades = self.match_against_opposite(
                order_id,
                user_id,
                side,
                Some(price),
                &mut remaining,
                out,
            );
        }

        if remaining > 0 {
            match tif {
                TimeInForce::Gtc | TimeInForce::PostOnly => {
                    self.rest_order(
                        order_id,
                        user_id,
                        side,
                        price,
                        remaining,
                        qty,
                        tif,
                        timestamp_ns,
                        out,
                    );
                }
                TimeInForce::Ioc | TimeInForce::Fok => {
                    let seq = self.alloc_seq();
                    out.push(MatchEvent::OrderCanceled {
                        seq,
                        market_id: self.market_id,
                        order_id,
                        user_id,
                        canceled_qty: remaining,
                    });
                }
            }
        }
        trades
    }

    #[allow(clippy::too_many_arguments)]
    fn place_market(
        &mut self,
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        qty: Qty,
        slippage_bps: u32,
        max_price_limit: Option<Price>,
        _timestamp_ns: u64,
        out: &mut Vec<MatchEvent>,
    ) -> u32 {
        if qty == 0 {
            self.emit_reject(order_id, user_id, RejectReason::InvalidQty, out);
            return 0;
        }
        if self.order_index.contains_key(&order_id) {
            self.emit_reject(order_id, user_id, RejectReason::DuplicateOrderId, out);
            return 0;
        }

        let Some(ref_price) = (match side {
            Side::Bid => self.best_ask,
            Side::Ask => self.best_bid,
        }) else {
            self.emit_reject(
                order_id,
                user_id,
                RejectReason::NoCounterpartyLiquidity,
                out,
            );
            return 0;
        };

        let guard_price = compute_market_guard(side, ref_price, slippage_bps, max_price_limit);
        let mut remaining = qty;
        let trades = self.match_against_opposite(
            order_id,
            user_id,
            side,
            guard_price,
            &mut remaining,
            out,
        );

        if remaining > 0 {
            let seq = self.alloc_seq();
            out.push(MatchEvent::OrderCanceled {
                seq,
                market_id: self.market_id,
                order_id,
                user_id,
                canceled_qty: remaining,
            });
        }
        trades
    }

    fn cancel_order(&mut self, order_id: OrderId, user_id: UserId, out: &mut Vec<MatchEvent>) {
        let Some(&slot) = self.order_index.get(&order_id) else {
            self.emit_reject(order_id, user_id, RejectReason::OrderNotFound, out);
            return;
        };

        let node = *self.pool.get(slot);
        if node.user_id != user_id {
            self.emit_reject(order_id, user_id, RejectReason::UnauthorizedCancel, out);
            return;
        }

        self.order_index.remove(&order_id);
        let (new_total, new_count, emptied) = self.unlink_from_level(node.side, node.price, slot);
        self.pool.free(slot);

        if emptied {
            self.refresh_bbo(node.side);
        }

        let seq1 = self.alloc_seq();
        out.push(MatchEvent::OrderCanceled {
            seq: seq1,
            market_id: self.market_id,
            order_id,
            user_id,
            canceled_qty: node.remaining,
        });
        let seq2 = self.alloc_seq();
        out.push(MatchEvent::BookLevelDelta {
            seq: seq2,
            market_id: self.market_id,
            side: node.side,
            price: node.price,
            total_qty: new_total,
            order_count: new_count,
        });
    }

    #[inline]
    fn would_cross(&self, side: Side, price: Price) -> bool {
        match side {
            Side::Bid => self.best_ask.is_some_and(|ask| price >= ask),
            Side::Ask => self.best_bid.is_some_and(|bid| price <= bid),
        }
    }

    fn can_fill_completely(&self, side: Side, limit_price: Price, required: Qty) -> bool {
        let mut available: u128 = 0;
        let need = required as u128;
        match side {
            Side::Bid => {
                for (&ask_price, level) in &self.asks {
                    if ask_price > limit_price {
                        break;
                    }
                    available += level.total_qty as u128;
                    if available >= need {
                        return true;
                    }
                }
            }
            Side::Ask => {
                for (&bid_price, level) in self.bids.iter().rev() {
                    if bid_price < limit_price {
                        break;
                    }
                    available += level.total_qty as u128;
                    if available >= need {
                        return true;
                    }
                }
            }
        }
        false
    }

    fn match_against_opposite(
        &mut self,
        taker_order_id: OrderId,
        taker_user_id: UserId,
        taker_side: Side,
        limit_price: Option<Price>,
        remaining: &mut Qty,
        out: &mut Vec<MatchEvent>,
    ) -> u32 {
        let mut trades = 0u32;
        let opp_side = taker_side.opposite();

        while *remaining > 0 {
            let best_opp_price = match taker_side {
                Side::Bid => self.asks.first_key_value().map(|(&p, _)| p),
                Side::Ask => self.bids.last_key_value().map(|(&p, _)| p),
            };
            let Some(opp_price) = best_opp_price else {
                break;
            };

            if let Some(limit) = limit_price {
                let acceptable = match taker_side {
                    Side::Bid => opp_price <= limit,
                    Side::Ask => opp_price >= limit,
                };
                if !acceptable {
                    break;
                }
            }

            let level = match opp_side {
                Side::Ask => self.asks.get_mut(&opp_price).expect("best ask exists"),
                Side::Bid => self.bids.get_mut(&opp_price).expect("best bid exists"),
            };

            let mut cur = level.head;
            let mut level_touched = false;
            while *remaining > 0 && cur != INVALID_SLOT {
                let maker_node = self.pool.get_mut(cur);
                let fill_qty = (*remaining).min(maker_node.remaining);
                *remaining -= fill_qty;
                maker_node.remaining -= fill_qty;
                let maker_order_id = maker_node.order_id;
                let maker_user_id = maker_node.user_id;
                let maker_remaining = maker_node.remaining;
                let next_slot = maker_node.next;

                level.total_qty -= fill_qty;
                level_touched = true;
                trades += 1;

                if maker_remaining == 0 {
                    level.order_count -= 1;
                    level.head = next_slot;
                    if next_slot != INVALID_SLOT {
                        self.pool.get_mut(next_slot).prev = INVALID_SLOT;
                    } else {
                        level.tail = INVALID_SLOT;
                    }
                    self.order_index.remove(&maker_order_id);
                    self.pool.free(cur);
                }

                let seq = self.next_seq;
                self.next_seq += 1;
                out.push(MatchEvent::TradeExecuted {
                    seq,
                    market_id: self.market_id,
                    maker_order_id,
                    maker_user_id,
                    taker_order_id,
                    taker_user_id,
                    taker_side,
                    price: opp_price,
                    qty: fill_qty,
                    maker_remaining,
                });

                cur = next_slot;
            }

            let level_total = level.total_qty;
            let level_count = level.order_count;
            let level_empty = level.head == INVALID_SLOT;

            if level_empty {
                match opp_side {
                    Side::Ask => {
                        self.asks.remove(&opp_price);
                    }
                    Side::Bid => {
                        self.bids.remove(&opp_price);
                    }
                }
            }

            if level_touched {
                let seq = self.alloc_seq();
                out.push(MatchEvent::BookLevelDelta {
                    seq,
                    market_id: self.market_id,
                    side: opp_side,
                    price: opp_price,
                    total_qty: level_total,
                    order_count: level_count,
                });
            }
        }

        self.refresh_bbo(opp_side);
        trades
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn rest_order(
        &mut self,
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        price: Price,
        remaining: Qty,
        original_qty: Qty,
        tif: TimeInForce,
        timestamp_ns: u64,
        out: &mut Vec<MatchEvent>,
    ) {
        let (total_qty, order_count) = self.insert_resting_silent(
            order_id,
            user_id,
            side,
            price,
            remaining,
            original_qty,
            tif,
            timestamp_ns,
        );

        let seq1 = self.alloc_seq();
        out.push(MatchEvent::OrderAccepted {
            seq: seq1,
            market_id: self.market_id,
            order_id,
            user_id,
            side,
            price,
            resting_qty: remaining,
        });
        let seq2 = self.alloc_seq();
        out.push(MatchEvent::BookLevelDelta {
            seq: seq2,
            market_id: self.market_id,
            side,
            price,
            total_qty,
            order_count,
        });
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert_resting_silent(
        &mut self,
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        price: Price,
        remaining: Qty,
        original_qty: Qty,
        tif: TimeInForce,
        timestamp_ns: u64,
    ) -> (Qty, u32) {
        let level_map = match side {
            Side::Bid => &mut self.bids,
            Side::Ask => &mut self.asks,
        };
        let level = level_map.entry(price).or_insert_with(PriceLevel::empty);
        let prev_tail = level.tail;

        let slot = self.pool.alloc(OrderNode {
            order_id,
            user_id,
            price,
            remaining,
            original_qty,
            timestamp_ns,
            prev: prev_tail,
            next: INVALID_SLOT,
            side,
            tif,
            _pad: [0; 6],
        });

        if prev_tail != INVALID_SLOT {
            self.pool.get_mut(prev_tail).next = slot;
        } else {
            level.head = slot;
        }
        level.tail = slot;
        level.total_qty += remaining;
        level.order_count += 1;

        let total_qty = level.total_qty;
        let order_count = level.order_count;

        self.order_index.insert(order_id, slot);
        match side {
            Side::Bid => {
                if self.best_bid.is_none_or(|b| price > b) {
                    self.best_bid = Some(price);
                }
            }
            Side::Ask => {
                if self.best_ask.is_none_or(|a| price < a) {
                    self.best_ask = Some(price);
                }
            }
        }
        (total_qty, order_count)
    }

    fn unlink_from_level(&mut self, side: Side, price: Price, slot: SlotIdx) -> (Qty, u32, bool) {
        let node = *self.pool.get(slot);
        let level_map = match side {
            Side::Bid => &mut self.bids,
            Side::Ask => &mut self.asks,
        };
        let level = level_map.get_mut(&price).expect("price level exists");

        if node.prev != INVALID_SLOT {
            self.pool.get_mut(node.prev).next = node.next;
        } else {
            level.head = node.next;
        }

        if node.next != INVALID_SLOT {
            self.pool.get_mut(node.next).prev = node.prev;
        } else {
            level.tail = node.prev;
        }

        level.total_qty -= node.remaining;
        level.order_count -= 1;

        let total_qty = level.total_qty;
        let order_count = level.order_count;
        let emptied = level.head == INVALID_SLOT;
        if emptied {
            level_map.remove(&price);
        }
        (total_qty, order_count, emptied)
    }

    #[inline]
    fn refresh_bbo(&mut self, side: Side) {
        match side {
            Side::Bid => {
                self.best_bid = self.bids.last_key_value().map(|(&p, _)| p);
            }
            Side::Ask => {
                self.best_ask = self.asks.first_key_value().map(|(&p, _)| p);
            }
        }
    }

    #[inline]
    fn emit_reject(
        &mut self,
        order_id: OrderId,
        user_id: UserId,
        reason: RejectReason,
        out: &mut Vec<MatchEvent>,
    ) {
        let seq = self.alloc_seq();
        out.push(MatchEvent::OrderRejected {
            seq,
            market_id: self.market_id,
            order_id,
            user_id,
            reason,
        });
    }

    /// Return top `max_levels` bid (descending) and ask (ascending) aggregated depth.
    pub fn depth(&self, max_levels: usize) -> (Vec<(Price, Qty)>, Vec<(Price, Qty)>) {
        let bids = self
            .bids
            .iter()
            .rev()
            .take(max_levels)
            .map(|(&p, l)| (p, l.total_qty))
            .collect();
        let asks = self
            .asks
            .iter()
            .take(max_levels)
            .map(|(&p, l)| (p, l.total_qty))
            .collect();
        (bids, asks)
    }
}

/// Compute deterministic market-order price guard using 128-bit integer arithmetic.
#[inline]
fn compute_market_guard(
    side: Side,
    ref_price: Price,
    slippage_bps: u32,
    max_price_limit: Option<Price>,
) -> Option<Price> {
    let bps_guard = if slippage_bps == 0 {
        None
    } else {
        let rp = ref_price as i128;
        let bps = slippage_bps as i128;
        let p = match side {
            Side::Bid => (rp * (10_000 + bps)) / 10_000,
            Side::Ask => {
                if bps >= 10_000 {
                    1
                } else {
                    ((rp * (10_000 - bps)) / 10_000).max(1)
                }
            }
        };
        Some(p.min(Price::MAX as i128) as Price)
    };

    match (bps_guard, max_price_limit) {
        (Some(a), Some(b)) => Some(match side {
            Side::Bid => a.min(b),
            Side::Ask => a.max(b),
        }),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn price_time_priority_and_cancel() {
        let mut book = OrderBook::new(1, 64);
        let mut ev = Vec::new();

        // Two asks at 100, one ask at 101
        book.execute(
            MatchCommand::PlaceLimit {
                order_id: 1,
                user_id: 10,
                side: Side::Ask,
                price: 100,
                qty: 5,
                tif: TimeInForce::Gtc,
                timestamp_ns: 1,
            },
            &mut ev,
        );
        book.execute(
            MatchCommand::PlaceLimit {
                order_id: 2,
                user_id: 11,
                side: Side::Ask,
                price: 100,
                qty: 7,
                tif: TimeInForce::Gtc,
                timestamp_ns: 2,
            },
            &mut ev,
        );
        book.execute(
            MatchCommand::PlaceLimit {
                order_id: 3,
                user_id: 12,
                side: Side::Ask,
                price: 101,
                qty: 10,
                tif: TimeInForce::Gtc,
                timestamp_ns: 3,
            },
            &mut ev,
        );
        assert_eq!(book.best_ask, Some(100));

        // Incoming bid sweeps order #1 completely and #2 partially
        ev.clear();
        let trades = book.execute(
            MatchCommand::PlaceLimit {
                order_id: 4,
                user_id: 20,
                side: Side::Bid,
                price: 100,
                qty: 8,
                tif: TimeInForce::Gtc,
                timestamp_ns: 4,
            },
            &mut ev,
        );
        assert_eq!(trades, 2);
        assert!(matches!(
            ev[0],
            MatchEvent::TradeExecuted {
                maker_order_id: 1,
                qty: 5,
                maker_remaining: 0,
                ..
            }
        ));
        assert!(matches!(
            ev[1],
            MatchEvent::TradeExecuted {
                maker_order_id: 2,
                qty: 3,
                maker_remaining: 4,
                ..
            }
        ));

        // Cancel remaining order #2
        ev.clear();
        book.execute(
            MatchCommand::CancelOrder {
                order_id: 2,
                user_id: 11,
            },
            &mut ev,
        );
        assert_eq!(book.best_ask, Some(101));
        assert_eq!(book.active_orders(), 1);
    }

    #[test]
    fn post_only_ioc_fok_and_market_slippage() {
        let mut book = OrderBook::new(1, 64);
        let mut ev = Vec::new();

        book.execute(
            MatchCommand::PlaceLimit {
                order_id: 1,
                user_id: 1,
                side: Side::Ask,
                price: 1000,
                qty: 10,
                tif: TimeInForce::Gtc,
                timestamp_ns: 1,
            },
            &mut ev,
        );
        book.execute(
            MatchCommand::PlaceLimit {
                order_id: 2,
                user_id: 1,
                side: Side::Ask,
                price: 1100, // +10% away from best_ask 1000
                qty: 10,
                tif: TimeInForce::Gtc,
                timestamp_ns: 2,
            },
            &mut ev,
        );

        // PostOnly crossing must reject
        ev.clear();
        book.execute(
            MatchCommand::PlaceLimit {
                order_id: 3,
                user_id: 2,
                side: Side::Bid,
                price: 1000,
                qty: 5,
                tif: TimeInForce::PostOnly,
                timestamp_ns: 3,
            },
            &mut ev,
        );
        assert!(matches!(
            ev[0],
            MatchEvent::OrderRejected {
                reason: RejectReason::PostOnlyWouldCross,
                ..
            }
        ));

        // FOK needing 15 at <= 1050 cannot fill completely -> reject without mutating book
        ev.clear();
        book.execute(
            MatchCommand::PlaceLimit {
                order_id: 4,
                user_id: 2,
                side: Side::Bid,
                price: 1050,
                qty: 15,
                tif: TimeInForce::Fok,
                timestamp_ns: 4,
            },
            &mut ev,
        );
        assert!(matches!(
            ev[0],
            MatchEvent::OrderRejected {
                reason: RejectReason::FokInsufficientLiquidity,
                ..
            }
        ));
        assert_eq!(book.active_orders(), 2);

        // Market buy with 5% slippage guard (500 bps): fills 1000 (qty 10), stops before 1100 (+10%)
        ev.clear();
        let trades = book.execute(
            MatchCommand::PlaceMarket {
                order_id: 5,
                user_id: 2,
                side: Side::Bid,
                qty: 15,
                slippage_bps: 500,
                max_price_limit: None,
                timestamp_ns: 5,
            },
            &mut ev,
        );
        assert_eq!(trades, 1);
        assert_eq!(book.best_ask, Some(1100));
        assert!(ev.iter().any(|e| matches!(
            e,
            MatchEvent::OrderCanceled {
                order_id: 5,
                canceled_qty: 5,
                ..
            }
        )));
    }
}
