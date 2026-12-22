use roaring::RoaringTreemap;
use std::collections::{BTreeMap, hash_map::Entry};
use std::sync::Arc;

use rustc_hash::FxHashMap;

use crate::pool::{OrderNode, OrderPool};
use crate::types::{
    CancelReason, ContractId, ContractRules, Depth, INVALID_SLOT, MatchCommand, MatchEvent,
    OrderId, Price, Qty, RejectReason, SeqId, Side, SlotIdx, TimeInForce, UserId,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PriceLevel {
    pub head: SlotIdx,
    pub tail: SlotIdx,
    pub total_qty: u128,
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

const MINUTE_NS: u64 = 60_000_000_000;
const RETENTION_MINUTES: u64 = 10;

pub(crate) enum MinuteBucket {
    Active(RoaringTreemap),
    Sealed(Arc<RoaringTreemap>),
}

impl MinuteBucket {
    pub(crate) fn ids(&self) -> &RoaringTreemap {
        match self {
            Self::Active(ids) => ids,
            Self::Sealed(ids) => ids,
        }
    }
}

pub(crate) struct OpenOrders {
    by_user: FxHashMap<UserId, SlotIdx>,
    counts: Vec<u32>,
    retired: Vec<UserId>,
    free_head: SlotIdx,
}

impl Default for OpenOrders {
    fn default() -> Self {
        Self {
            by_user: FxHashMap::default(),
            counts: Vec::new(),
            retired: Vec::new(),
            free_head: INVALID_SLOT,
        }
    }
}

impl OpenOrders {
    #[inline]
    pub(crate) fn try_add(&mut self, user_id: UserId, limit: u32) -> Option<SlotIdx> {
        self.reclaim_one(user_id);
        match self.by_user.entry(user_id) {
            Entry::Occupied(entry) => {
                let slot = *entry.get();
                let count = &mut self.counts[slot as usize];
                if *count >= limit {
                    return None;
                }
                *count += 1;
                Some(slot)
            }
            Entry::Vacant(entry) => {
                let slot = if self.free_head == INVALID_SLOT {
                    assert!(self.counts.len() < INVALID_SLOT as usize);
                    let slot = self.counts.len() as SlotIdx;
                    self.counts.push(1);
                    if self.retired.capacity() < self.counts.len() {
                        self.retired.reserve(self.counts.len() - self.retired.len());
                    }
                    slot
                } else {
                    let slot = self.free_head;
                    self.free_head = self.counts[slot as usize];
                    self.counts[slot as usize] = 1;
                    slot
                };
                entry.insert(slot);
                Some(slot)
            }
        }
    }

    #[inline]
    fn reclaim_one(&mut self, incoming: UserId) {
        if let Some(retired) = self.retired.pop()
            && retired != incoming
            && let Entry::Occupied(entry) = self.by_user.entry(retired)
        {
            let slot = *entry.get();
            if self.counts[slot as usize] == 0 {
                entry.remove();
                self.counts[slot as usize] = self.free_head;
                self.free_head = slot;
            }
        }
    }

    #[inline]
    fn remove(&mut self, user_id: UserId, slot: SlotIdx) {
        debug_assert_eq!(self.by_user.get(&user_id), Some(&slot));
        let count = &mut self.counts[slot as usize];
        *count -= 1;
        if *count == 0 {
            debug_assert!(self.retired.len() < self.retired.capacity());
            self.retired.push(user_id);
        }
    }
}

pub struct OrderBook {
    pub(crate) rules: ContractRules,
    pub(crate) recent: BTreeMap<u64, MinuteBucket>,
    pub contract_id: ContractId,
    pub asks: BTreeMap<Price, PriceLevel>,
    pub bids: BTreeMap<Price, PriceLevel>,
    pub pool: OrderPool,
    pub order_index: FxHashMap<OrderId, SlotIdx>,
    open_orders: OpenOrders,
    pub best_bid: Option<Price>,
    pub best_ask: Option<Price>,
    pub next_seq: SeqId,
}

impl OrderBook {
    pub fn new(contract_id: ContractId, initial_order_capacity: usize) -> Self {
        Self::with_rules(
            contract_id,
            initial_order_capacity,
            ContractRules::default(),
        )
    }

    pub fn with_rules(
        contract_id: ContractId,
        initial_order_capacity: usize,
        rules: ContractRules,
    ) -> Self {
        assert!(rules.valid());
        let mut order_index = FxHashMap::default();
        order_index.reserve(initial_order_capacity);
        Self {
            contract_id,
            rules,
            recent: BTreeMap::new(),
            asks: BTreeMap::new(),
            bids: BTreeMap::new(),
            pool: OrderPool::with_capacity(initial_order_capacity),
            order_index,
            open_orders: OpenOrders::default(),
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

    #[inline]
    pub fn execute(&mut self, cmd: MatchCommand, out: &mut Vec<MatchEvent>) -> u32 {
        if let MatchCommand::PlaceLimit {
            order_id,
            user_id,
            timestamp_ns,
            ..
        }
        | MatchCommand::PlaceMarket {
            order_id,
            user_id,
            timestamp_ns,
            ..
        } = cmd
        {
            let minute = timestamp_ns / MINUTE_NS;
            let last_minute = self.recent.last_key_value().map_or(0, |(&last, _)| last);
            let now = last_minute.max(minute);
            let oldest = now.saturating_sub(RETENTION_MINUTES);
            if minute < oldest {
                self.emit_reject(order_id, user_id, RejectReason::StaleOrder, out);
                return 0;
            }
            if self.order_index.contains_key(&order_id)
                || self
                    .recent
                    .range(oldest..)
                    .rev()
                    .any(|(_, bucket)| bucket.ids().contains(order_id))
            {
                self.emit_reject(order_id, user_id, RejectReason::DuplicateOrderId, out);
                return 0;
            }
            while self
                .recent
                .first_key_value()
                .is_some_and(|(&k, _)| k < oldest)
            {
                self.recent.pop_first();
            }
            if last_minute < now
                && let Some(mut last) = self.recent.last_entry()
                && let MinuteBucket::Active(ids) = last.get_mut()
            {
                let sealed = Arc::new(std::mem::take(ids));
                *last.get_mut() = MinuteBucket::Sealed(sealed);
            }
            let MinuteBucket::Active(ids) = self
                .recent
                .entry(now)
                .or_insert_with(|| MinuteBucket::Active(RoaringTreemap::new()))
            else {
                unreachable!("newest minute is active")
            };
            ids.insert(order_id);
        }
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
                price_limit,
                timestamp_ns,
            } => self.place_market(
                order_id,
                user_id,
                side,
                qty,
                slippage_bps,
                price_limit,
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
        let reason = if price <= 0 || price % self.rules.tick_size != 0 {
            Some(RejectReason::InvalidPrice)
        } else if !self.rules.accepts_qty(qty, false) {
            Some(RejectReason::InvalidQty)
        } else if (price as u128) * u128::from(qty) < self.rules.min_notional {
            Some(RejectReason::NotionalTooSmall)
        } else {
            None
        };
        if let Some(reason) = reason {
            self.emit_reject(order_id, user_id, reason, out);
            return 0;
        }
        self.execute_limit(order_id, user_id, side, price, qty, tif, timestamp_ns, out)
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_limit(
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
        let crosses = self.would_cross(side, price);
        if tif == TimeInForce::PostOnly && crosses {
            self.emit_reject(order_id, user_id, RejectReason::PostOnlyWouldCross, out);
            return 0;
        }
        if tif == TimeInForce::Fok
            && let Err(reason) = self.check_fok(user_id, side, price, qty)
        {
            self.emit_reject(order_id, user_id, reason, out);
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
                TimeInForce::Fok => unreachable!("FOK preflight and matching disagree"),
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
                TimeInForce::Ioc => {
                    let seq = self.alloc_seq();
                    out.push(MatchEvent::OrderCanceled {
                        seq,
                        contract_id: self.contract_id,
                        order_id,
                        user_id,
                        canceled_qty: remaining,
                        reason: CancelReason::IocRemainder,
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
        price_limit: Option<Price>,
        timestamp_ns: u64,
        out: &mut Vec<MatchEvent>,
    ) -> u32 {
        if !self.rules.accepts_qty(qty, true) {
            self.emit_reject(order_id, user_id, RejectReason::InvalidQty, out);
            return 0;
        }
        if slippage_bps > self.rules.max_slippage_bps {
            self.emit_reject(order_id, user_id, RejectReason::InvalidSlippage, out);
            return 0;
        }
        if price_limit.is_some_and(|price| price <= 0 || price % self.rules.tick_size != 0) {
            self.emit_reject(order_id, user_id, RejectReason::InvalidPrice, out);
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

        if (ref_price as u128) * u128::from(qty) < self.rules.min_notional {
            self.emit_reject(order_id, user_id, RejectReason::NotionalTooSmall, out);
            return 0;
        }
        let guard_price = compute_market_guard(
            side,
            ref_price,
            slippage_bps,
            price_limit,
            self.rules.tick_size,
        );
        self.execute_limit(
            order_id,
            user_id,
            side,
            guard_price,
            qty,
            TimeInForce::Ioc,
            timestamp_ns,
            out,
        )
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
        self.open_orders.remove(node.user_id, node.user_slot);
        let (new_total, new_count, emptied) = self.unlink_from_level(node.side, node.price, slot);
        self.pool.free(slot);

        if emptied {
            self.refresh_bbo(node.side);
        }

        let seq1 = self.alloc_seq();
        out.push(MatchEvent::OrderCanceled {
            seq: seq1,
            contract_id: self.contract_id,
            order_id,
            user_id,
            canceled_qty: node.remaining,
            reason: CancelReason::UserRequest,
        });
        let seq2 = self.alloc_seq();
        out.push(MatchEvent::BookLevelDelta {
            seq: seq2,
            contract_id: self.contract_id,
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

    fn check_fok(
        &self,
        taker_user_id: UserId,
        side: Side,
        limit_price: Price,
        required: Qty,
    ) -> Result<(), RejectReason> {
        match side {
            Side::Bid => {
                self.check_fok_levels(self.asks.range(..=limit_price), taker_user_id, required)
            }
            Side::Ask => self.check_fok_levels(
                self.bids.range(limit_price..).rev(),
                taker_user_id,
                required,
            ),
        }
    }

    fn check_fok_levels<'a>(
        &self,
        levels: impl Iterator<Item = (&'a Price, &'a PriceLevel)> + Clone,
        taker_user_id: UserId,
        required: Qty,
    ) -> Result<(), RejectReason> {
        let need = u128::from(required);
        let mut gross = 0u128;
        let mut budget = self.rules.max_fok_makers;
        for (_, level) in levels.clone() {
            if budget == 0 {
                return Err(RejectReason::MakerLimitExceeded);
            }
            gross += level.total_qty;
            if gross >= need {
                break;
            }
            budget = budget
                .checked_sub(level.order_count)
                .ok_or(RejectReason::MakerLimitExceeded)?;
        }
        if gross < need {
            return Err(RejectReason::FokInsufficientLiquidity);
        }

        let stp = self.rules.stp_mode;
        let mut available = 0u128;
        let mut makers_left = self.rules.max_fok_makers;
        for (_, level) in levels {
            let mut slot = level.head;
            while slot != INVALID_SLOT {
                if makers_left == 0 {
                    return Err(RejectReason::MakerLimitExceeded);
                }
                makers_left -= 1;
                let maker = self.pool.get(slot);
                if !stp.cancels_maker(maker.user_id, taker_user_id) {
                    available += u128::from(maker.remaining);
                    if available >= need {
                        return Ok(());
                    }
                }
                slot = maker.next;
            }
        }
        Err(RejectReason::FokInsufficientLiquidity)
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
        let stp = self.rules.stp_mode;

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

            while *remaining > 0 && level.head != INVALID_SLOT {
                let cur = level.head;
                let maker = self.pool.get_mut(cur);
                let seq = self.next_seq;
                self.next_seq += 1;
                let removed = if stp.cancels_maker(maker.user_id, taker_user_id) {
                    out.push(MatchEvent::OrderCanceled {
                        seq,
                        contract_id: self.contract_id,
                        order_id: maker.order_id,
                        user_id: maker.user_id,
                        canceled_qty: maker.remaining,
                        reason: CancelReason::SelfTradePrevention,
                    });
                    maker.remaining
                } else {
                    let qty = (*remaining).min(maker.remaining);
                    *remaining -= qty;
                    trades += 1;
                    out.push(MatchEvent::TradeExecuted {
                        seq,
                        contract_id: self.contract_id,
                        maker_order_id: maker.order_id,
                        maker_user_id: maker.user_id,
                        taker_order_id,
                        taker_user_id,
                        taker_side,
                        price: opp_price,
                        qty,
                        maker_remaining: maker.remaining - qty,
                    });
                    qty
                };

                maker.remaining -= removed;
                level.total_qty -= u128::from(removed);
                if maker.remaining == 0 {
                    self.order_index.remove(&maker.order_id);
                    self.open_orders.remove(maker.user_id, maker.user_slot);
                    level.order_count -= 1;
                    level.head = maker.next;
                    if level.head != INVALID_SLOT {
                        self.pool.get_mut(level.head).prev = INVALID_SLOT;
                    } else {
                        level.tail = INVALID_SLOT;
                    }
                    self.pool.free(cur);
                }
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

            let seq = self.alloc_seq();
            out.push(MatchEvent::BookLevelDelta {
                seq,
                contract_id: self.contract_id,
                side: opp_side,
                price: opp_price,
                total_qty: level_total,
                order_count: level_count,
            });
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
        let Some((total_qty, order_count)) = self.insert_resting_silent(
            order_id,
            user_id,
            side,
            price,
            remaining,
            original_qty,
            tif,
            timestamp_ns,
        ) else {
            if remaining == original_qty {
                self.emit_reject(order_id, user_id, RejectReason::OpenOrderLimitExceeded, out);
            } else {
                let seq = self.alloc_seq();
                out.push(MatchEvent::OrderCanceled {
                    seq,
                    contract_id: self.contract_id,
                    order_id,
                    user_id,
                    canceled_qty: remaining,
                    reason: CancelReason::OpenOrderLimitExceeded,
                });
            }
            return;
        };

        let seq1 = self.alloc_seq();
        out.push(MatchEvent::OrderAccepted {
            seq: seq1,
            contract_id: self.contract_id,
            order_id,
            user_id,
            side,
            price,
            resting_qty: remaining,
        });
        let seq2 = self.alloc_seq();
        out.push(MatchEvent::BookLevelDelta {
            seq: seq2,
            contract_id: self.contract_id,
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
    ) -> Option<(u128, u32)> {
        let user_slot = self
            .open_orders
            .try_add(user_id, self.rules.max_open_orders_per_user)?;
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
            _pad: [0; 2],
            user_slot,
        });

        if prev_tail != INVALID_SLOT {
            self.pool.get_mut(prev_tail).next = slot;
        } else {
            level.head = slot;
        }
        level.tail = slot;
        level.total_qty += u128::from(remaining);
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
        Some((total_qty, order_count))
    }

    fn unlink_from_level(&mut self, side: Side, price: Price, slot: SlotIdx) -> (u128, u32, bool) {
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

        level.total_qty -= u128::from(node.remaining);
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
            contract_id: self.contract_id,
            order_id,
            user_id,
            reason,
        });
    }

    pub fn depth(&self, max_levels: usize) -> Depth {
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

#[inline]
fn compute_market_guard(
    side: Side,
    reference: Price,
    slippage_bps: u32,
    price_limit: Option<Price>,
    tick: Price,
) -> Price {
    let reference = reference as u128;
    let bps = u128::from(slippage_bps);
    let tick = tick as u128;
    let denominator = 10_000 * tick;
    match side {
        Side::Bid => {
            let ticks = (reference * (10_000 + bps) / denominator).min(Price::MAX as u128 / tick);
            ((ticks * tick) as Price).min(price_limit.unwrap_or(Price::MAX))
        }
        Side::Ask => {
            let ticks = (reference * (10_000 - bps)).div_ceil(denominator);
            ((ticks * tick) as Price).max(price_limit.unwrap_or(1))
        }
    }
}
