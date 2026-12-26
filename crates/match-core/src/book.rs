use std::collections::{BTreeMap, btree_map};
use std::sync::Arc;

use roaring::RoaringTreemap;
use rustc_hash::FxHashMap;

use crate::pool::{OrderNode, OrderPool};
use crate::snapshot::SnapshotOrder;
use crate::types::{
    CancelReason, ContractId, ContractRules, Depth, INVALID_SLOT, MatchCommand, MatchEvent,
    OrderId, Price, PublicMarketEvent, Qty, RejectReason, SeqId, Side, SlotIdx, TimeInForce,
    UserId,
};

const MINUTE_NS: u64 = 60_000_000_000;
const RETENTION_MINUTES: u64 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PriceLevel {
    pub head: SlotIdx,
    pub tail: SlotIdx,
    pub total_qty: u128,
    pub order_count: u32,
}

impl PriceLevel {
    const EMPTY: Self = Self {
        head: INVALID_SLOT,
        tail: INVALID_SLOT,
        total_qty: 0,
        order_count: 0,
    };

    #[inline]
    fn unlink(&mut self, pool: &mut OrderPool, slot: SlotIdx) -> OrderNode {
        let node = *pool.get(slot);
        match node.prev {
            INVALID_SLOT => self.head = node.next,
            prev => pool.get_mut(prev).next = node.next,
        }
        match node.next {
            INVALID_SLOT => self.tail = node.prev,
            next => pool.get_mut(next).prev = node.prev,
        }
        self.total_qty -= u128::from(node.remaining);
        self.order_count -= 1;
        pool.free(slot);
        node
    }
}

#[derive(Default)]
pub(crate) struct OpenOrders {
    by_user: FxHashMap<UserId, SlotIdx>,
    counts: Vec<u32>,
    retired: Vec<UserId>,
    free: Vec<SlotIdx>,
}

impl OpenOrders {
    #[inline]
    pub(crate) fn try_add(&mut self, user_id: UserId, limit: u32) -> Option<SlotIdx> {
        if let Some(retired) = self.retired.pop()
            && retired != user_id
            && let Some(&slot) = self.by_user.get(&retired)
            && self.counts[slot as usize] == 0
        {
            self.by_user.remove(&retired);
            self.free.push(slot);
        }
        let slot = *self.by_user.entry(user_id).or_insert_with(|| {
            self.free.pop().unwrap_or_else(|| {
                let slot = self.counts.len() as SlotIdx;
                assert!(slot < INVALID_SLOT);
                self.counts.push(0);
                self.retired.reserve(self.counts.len() - self.retired.len());
                slot
            })
        });
        let count = &mut self.counts[slot as usize];
        (*count < limit).then(|| {
            *count += 1;
            slot
        })
    }

    #[inline]
    fn remove(&mut self, user_id: UserId, slot: SlotIdx) {
        let count = &mut self.counts[slot as usize];
        *count -= 1;
        if *count == 0 {
            self.retired.push(user_id);
        }
    }
}

pub struct PublicFeed {
    pub next_seq: SeqId,
    pub events: Option<Vec<PublicMarketEvent>>,
}

impl PublicFeed {
    #[inline]
    fn push(&mut self, event: impl FnOnce(SeqId) -> PublicMarketEvent) {
        if let Some(events) = &mut self.events {
            events.push(event(self.next_seq));
        }
        self.next_seq += 1;
    }
}

pub struct OrderBook {
    pub contract_id: ContractId,
    pub next_seq: SeqId,
    pub timestamp_ns: u64,
    pub public: PublicFeed,
    pub(crate) pool: OrderPool,
    pub(crate) rules: ContractRules,
    pub(crate) delisted: bool,
    pub(crate) recent: BTreeMap<u64, Arc<RoaringTreemap>>,
    pub(crate) levels: [BTreeMap<Price, PriceLevel>; 2],
    order_index: FxHashMap<OrderId, SlotIdx>,
    open_orders: OpenOrders,
}

impl OrderBook {
    pub fn new(contract_id: ContractId, capacity: usize) -> Self {
        Self::with_rules(contract_id, capacity, ContractRules::default())
    }

    pub fn with_rules(contract_id: ContractId, capacity: usize, rules: ContractRules) -> Self {
        assert!(rules.valid());
        Self {
            contract_id,
            next_seq: 1,
            timestamp_ns: 0,
            public: PublicFeed {
                next_seq: 1,
                events: None,
            },
            pool: OrderPool::with_capacity(capacity),
            rules,
            delisted: false,
            recent: BTreeMap::new(),
            levels: Default::default(),
            order_index: FxHashMap::with_capacity_and_hasher(capacity, Default::default()),
            open_orders: OpenOrders::default(),
        }
    }

    pub fn active_orders(&self) -> usize {
        self.pool.active_count()
    }

    pub fn rules(&self) -> &ContractRules {
        &self.rules
    }

    pub fn delisted(&self) -> bool {
        self.delisted
    }

    pub fn relist(&mut self, rules: ContractRules) {
        assert!(self.delisted && rules.valid());
        self.rules = rules;
        self.delisted = false;
    }

    pub fn delist(&mut self, out: &mut Vec<MatchEvent>) {
        self.delisted = true;
        out.reserve(self.active_orders());
        for side in [Side::Bid, Side::Ask] {
            while let Some(price) = self.best(side) {
                let mut level = self.levels[side as usize][&price];
                while level.order_count > 0 {
                    let node;
                    (node, level) = self.remove(level.head);
                    let reason = CancelReason::ContractDelisted;
                    self.emit_cancel(node.order_id, node.user_id, node.remaining, reason, out);
                }
                self.publish_level(side, price, level);
            }
        }
    }

    pub fn depth(&self) -> Depth {
        let [bids, asks] = &self.levels;
        let view = |(&price, l): (&Price, &PriceLevel)| (price, l.total_qty, l.order_count);
        Depth {
            seq: self.public.next_seq - 1,
            timestamp_ns: self.timestamp_ns,
            bids: bids.iter().rev().map(view).collect(),
            asks: asks.iter().map(view).collect(),
        }
    }

    pub fn execute(&mut self, cmd: MatchCommand, out: &mut Vec<MatchEvent>) -> u32 {
        let (MatchCommand::PlaceLimit {
            order_id, user_id, ..
        }
        | MatchCommand::PlaceMarket {
            order_id, user_id, ..
        }
        | MatchCommand::CancelOrder { order_id, user_id }
        | MatchCommand::AmendOrder {
            order_id, user_id, ..
        }) = cmd;
        self.try_execute(cmd, out).unwrap_or_else(|reason| {
            self.emit(out, |seq, contract_id, timestamp_ns| {
                MatchEvent::OrderRejected {
                    seq,
                    contract_id,
                    timestamp_ns,
                    order_id,
                    user_id,
                    reason,
                }
            });
            0
        })
    }

    #[inline]
    fn try_execute(
        &mut self,
        cmd: MatchCommand,
        out: &mut Vec<MatchEvent>,
    ) -> Result<u32, RejectReason> {
        if self.delisted {
            return Err(RejectReason::ContractDelisted);
        }
        let order = match cmd {
            MatchCommand::CancelOrder { order_id, user_id } => {
                return self.cancel(order_id, user_id, out);
            }
            MatchCommand::AmendOrder {
                order_id,
                user_id,
                price,
                qty,
            } => return self.amend(order_id, user_id, price, qty, out),
            MatchCommand::PlaceLimit {
                order_id,
                user_id,
                side,
                price,
                qty,
                tif,
                timestamp_ns,
            } => {
                self.record_id(order_id, timestamp_ns)?;
                self.rules.check_limit(price, qty)?;
                SnapshotOrder {
                    order_id,
                    user_id,
                    side,
                    price,
                    remaining: qty,
                    original_qty: qty,
                    tif,
                    timestamp_ns,
                }
            }
            MatchCommand::PlaceMarket {
                order_id,
                user_id,
                side,
                qty,
                slippage_bps,
                price_limit,
                timestamp_ns,
            } => {
                self.record_id(order_id, timestamp_ns)?;
                SnapshotOrder {
                    order_id,
                    user_id,
                    side,
                    price: self.guard_price(side, qty, slippage_bps, price_limit)?,
                    remaining: qty,
                    original_qty: qty,
                    tif: TimeInForce::Ioc,
                    timestamp_ns,
                }
            }
        };
        self.place(order, out)
    }

    fn record_id(&mut self, order_id: OrderId, timestamp_ns: u64) -> Result<(), RejectReason> {
        let minute = timestamp_ns / MINUTE_NS;
        let newest = self
            .recent
            .keys()
            .next_back()
            .map_or(minute, |&m| m.max(minute));
        let oldest = newest.saturating_sub(RETENTION_MINUTES);
        if minute < oldest {
            return Err(RejectReason::StaleOrder);
        }
        if self.order_index.contains_key(&order_id)
            || (self.recent.range(oldest..).rev()).any(|(_, ids)| ids.contains(order_id))
        {
            return Err(RejectReason::DuplicateOrderId);
        }
        while let Some(bucket) = self.recent.first_entry()
            && *bucket.key() < oldest
        {
            bucket.remove();
        }
        Arc::make_mut(self.recent.entry(newest).or_default()).insert(order_id);
        Ok(())
    }

    fn guard_price(
        &self,
        side: Side,
        qty: Qty,
        slippage_bps: u32,
        price_limit: Option<Price>,
    ) -> Result<Price, RejectReason> {
        let rules = &self.rules;
        if !rules.accepts_qty(qty, rules.max_market_qty) {
            return Err(RejectReason::InvalidQty);
        }
        if slippage_bps > rules.max_slippage_bps {
            return Err(RejectReason::InvalidSlippage);
        }
        if price_limit.is_some_and(|price| !rules.accepts_price(price)) {
            return Err(RejectReason::InvalidPrice);
        }
        let best = self
            .best(side.opposite())
            .ok_or(RejectReason::NoCounterpartyLiquidity)?;
        rules.check_notional(best, qty)?;
        let (best, bps, tick) = (
            best as u128,
            u128::from(slippage_bps),
            rules.tick_size as u128,
        );
        Ok(match side {
            Side::Bid => {
                let ticks =
                    (best * (10_000 + bps) / (10_000 * tick)).min(Price::MAX as u128 / tick);
                ((ticks * tick) as Price).min(price_limit.unwrap_or(Price::MAX))
            }
            Side::Ask => {
                let ticks = (best * (10_000 - bps)).div_ceil(10_000 * tick);
                ((ticks * tick) as Price).max(price_limit.unwrap_or(1))
            }
        })
    }

    fn place(
        &mut self,
        mut order: SnapshotOrder,
        out: &mut Vec<MatchEvent>,
    ) -> Result<u32, RejectReason> {
        match order.tif {
            TimeInForce::PostOnly => self.check_post_only(&order)?,
            TimeInForce::Fok => self.check_fok(&order)?,
            _ => {}
        }
        let trades = self.sweep(&mut order, out);
        if order.remaining == 0 {
            return Ok(trades);
        }
        let reason = match order.tif {
            TimeInForce::Fok => unreachable!("FOK preflight and matching disagree"),
            TimeInForce::Ioc => CancelReason::IocRemainder,
            TimeInForce::Gtc | TimeInForce::PostOnly => {
                if let Some(level) = self.insert(&order) {
                    self.emit(out, |seq, contract_id, timestamp_ns| {
                        MatchEvent::OrderAccepted {
                            seq,
                            contract_id,
                            timestamp_ns,
                            order_id: order.order_id,
                            user_id: order.user_id,
                            side: order.side,
                            price: order.price,
                            resting_qty: order.remaining,
                        }
                    });
                    self.publish_level(order.side, order.price, level);
                    return Ok(trades);
                }
                if order.remaining == order.original_qty {
                    return Err(RejectReason::OpenOrderLimitExceeded);
                }
                CancelReason::OpenOrderLimitExceeded
            }
        };
        self.emit_cancel(order.order_id, order.user_id, order.remaining, reason, out);
        Ok(trades)
    }

    fn check_post_only(&self, order: &SnapshotOrder) -> Result<(), RejectReason> {
        let best = self.best(order.side.opposite());
        match best.is_some_and(|best| order.side.crosses(order.price, best)) {
            true => Err(RejectReason::PostOnlyWouldCross),
            false => Ok(()),
        }
    }

    fn check_fok(&self, order: &SnapshotOrder) -> Result<(), RejectReason> {
        let opposite = &self.levels[order.side.opposite() as usize];
        let mut range = match order.side {
            Side::Bid => opposite.range(..=order.price),
            Side::Ask => opposite.range(order.price..),
        };
        let levels = std::iter::from_fn(move || match order.side {
            Side::Bid => range.next(),
            Side::Ask => range.next_back(),
        });

        let need = u128::from(order.remaining);
        let limit = u64::from(self.rules.max_fok_makers);
        let (mut gross, mut makers) = (0, 0);
        for (_, level) in levels.clone() {
            if makers >= limit {
                return Err(RejectReason::MakerLimitExceeded);
            }
            gross += level.total_qty;
            if gross >= need {
                break;
            }
            makers += u64::from(level.order_count);
        }
        if makers > limit {
            return Err(RejectReason::MakerLimitExceeded);
        }
        if gross < need {
            return Err(RejectReason::FokInsufficientLiquidity);
        }

        let mut available = 0;
        for (maker, visited) in levels.flat_map(|(_, l)| self.pool.queue(l.head)).zip(0..) {
            if visited == limit {
                return Err(RejectReason::MakerLimitExceeded);
            }
            if maker.user_id != order.user_id {
                available += u128::from(maker.remaining);
                if available >= need {
                    return Ok(());
                }
            }
        }
        Err(RejectReason::FokInsufficientLiquidity)
    }

    fn sweep(&mut self, order: &mut SnapshotOrder, out: &mut Vec<MatchEvent>) -> u32 {
        let side = order.side.opposite();
        let mut trades = 0;
        while order.remaining > 0 {
            let levels = &mut self.levels[side as usize];
            let best = match side {
                Side::Bid => levels.last_entry(),
                Side::Ask => levels.first_entry(),
            };
            let Some(mut entry) = best.filter(|e| order.side.crosses(order.price, *e.key())) else {
                break;
            };
            let price = *entry.key();
            let level = entry.get_mut();
            while order.remaining > 0 && level.order_count > 0 {
                let slot = level.head;
                let maker = self.pool.get_mut(slot);
                let (seq, contract_id) = (self.next_seq, self.contract_id);
                let timestamp_ns = self.timestamp_ns;
                self.next_seq += 1;
                if maker.user_id == order.user_id {
                    out.push(MatchEvent::OrderCanceled {
                        seq,
                        contract_id,
                        timestamp_ns,
                        order_id: maker.order_id,
                        user_id: maker.user_id,
                        canceled_qty: maker.remaining,
                        reason: CancelReason::SelfTradePrevention,
                    });
                } else {
                    let qty = order.remaining.min(maker.remaining);
                    order.remaining -= qty;
                    maker.remaining -= qty;
                    level.total_qty -= u128::from(qty);
                    trades += 1;
                    out.push(MatchEvent::TradeExecuted {
                        seq,
                        contract_id,
                        timestamp_ns,
                        maker_order_id: maker.order_id,
                        maker_user_id: maker.user_id,
                        taker_order_id: order.order_id,
                        taker_user_id: order.user_id,
                        taker_side: order.side,
                        price,
                        qty,
                        maker_remaining: maker.remaining,
                    });
                    self.public.push(|seq| PublicMarketEvent::Trade {
                        seq,
                        timestamp_ns,
                        taker_side: order.side,
                        price,
                        qty,
                    });
                    if maker.remaining > 0 {
                        break;
                    }
                }
                let maker = level.unlink(&mut self.pool, slot);
                self.order_index.remove(&maker.order_id);
                self.open_orders.remove(maker.user_id, maker.user_slot);
            }
            let level = *level;
            if level.order_count == 0 {
                entry.remove();
            }
            self.publish_level(side, price, level);
        }
        trades
    }

    fn cancel(
        &mut self,
        order_id: OrderId,
        user_id: UserId,
        out: &mut Vec<MatchEvent>,
    ) -> Result<u32, RejectReason> {
        let slot = self.owned(order_id, user_id)?;
        let (node, level) = self.remove(slot);
        self.emit_cancel(
            order_id,
            user_id,
            node.remaining,
            CancelReason::UserRequest,
            out,
        );
        self.publish_level(node.side, node.price, level);
        Ok(0)
    }

    fn amend(
        &mut self,
        order_id: OrderId,
        user_id: UserId,
        price: Price,
        qty: Qty,
        out: &mut Vec<MatchEvent>,
    ) -> Result<u32, RejectReason> {
        let slot = self.owned(order_id, user_id)?;
        let old = *self.pool.get(slot);
        let filled = old.original_qty - old.remaining;
        if qty <= filled {
            return self.cancel(order_id, user_id, out);
        }
        self.rules.check_limit(price, qty)?;
        let remaining = qty - filled;
        let mut order = SnapshotOrder {
            order_id,
            user_id,
            side: old.side,
            price,
            remaining,
            original_qty: qty,
            tif: old.tif,
            timestamp_ns: old.timestamp_ns,
        };
        if order.tif == TimeInForce::PostOnly {
            self.check_post_only(&order)?;
        }
        self.emit(out, |seq, contract_id, timestamp_ns| {
            MatchEvent::OrderAmended {
                seq,
                contract_id,
                timestamp_ns,
                order_id,
                user_id,
                price,
                qty,
                remaining,
            }
        });
        if price == old.price && qty <= old.original_qty {
            let node = self.pool.get_mut(slot);
            (node.remaining, node.original_qty) = (remaining, qty);
            let level = self.levels[old.side as usize].get_mut(&price);
            let level = level.expect("resting order has a price level");
            level.total_qty -= u128::from(old.remaining - remaining);
            let level = *level;
            if remaining < old.remaining {
                self.publish_level(old.side, price, level);
            }
            return Ok(0);
        }
        let (_, level) = self.remove(slot);
        if price != old.price {
            self.publish_level(old.side, old.price, level);
        }
        let trades = self.sweep(&mut order, out);
        if order.remaining > 0 {
            let level = self.insert(&order);
            let level = level.expect("the amended order freed a place");
            self.publish_level(order.side, price, level);
        }
        Ok(trades)
    }

    fn owned(&self, order_id: OrderId, user_id: UserId) -> Result<SlotIdx, RejectReason> {
        let slot = *(self.order_index.get(&order_id)).ok_or(RejectReason::OrderNotFound)?;
        if self.pool.get(slot).user_id != user_id {
            return Err(RejectReason::Unauthorized);
        }
        Ok(slot)
    }

    fn remove(&mut self, slot: SlotIdx) -> (OrderNode, PriceLevel) {
        let node = self.pool.get(slot);
        let btree_map::Entry::Occupied(mut entry) =
            self.levels[node.side as usize].entry(node.price)
        else {
            unreachable!("resting order has a price level")
        };
        let node = entry.get_mut().unlink(&mut self.pool, slot);
        let level = *entry.get();
        if level.order_count == 0 {
            entry.remove();
        }
        self.order_index.remove(&node.order_id);
        self.open_orders.remove(node.user_id, node.user_slot);
        (node, level)
    }

    pub(crate) fn insert(&mut self, order: &SnapshotOrder) -> Option<PriceLevel> {
        let user_slot =
            (self.open_orders).try_add(order.user_id, self.rules.max_open_orders(order.user_id))?;
        let level = self.levels[order.side as usize]
            .entry(order.price)
            .or_insert(PriceLevel::EMPTY);
        let slot = self.pool.alloc(OrderNode {
            order_id: order.order_id,
            user_id: order.user_id,
            price: order.price,
            remaining: order.remaining,
            original_qty: order.original_qty,
            timestamp_ns: order.timestamp_ns,
            prev: level.tail,
            next: INVALID_SLOT,
            side: order.side,
            tif: order.tif,
            user_slot,
        });
        match level.tail {
            INVALID_SLOT => level.head = slot,
            tail => self.pool.get_mut(tail).next = slot,
        }
        level.tail = slot;
        level.total_qty += u128::from(order.remaining);
        level.order_count += 1;
        self.order_index.insert(order.order_id, slot);
        Some(*level)
    }

    #[inline]
    fn best(&self, side: Side) -> Option<Price> {
        let levels = &self.levels[side as usize];
        match side {
            Side::Bid => levels.last_key_value(),
            Side::Ask => levels.first_key_value(),
        }
        .map(|(&price, _)| price)
    }

    #[inline]
    fn emit(
        &mut self,
        out: &mut Vec<MatchEvent>,
        event: impl FnOnce(SeqId, ContractId, u64) -> MatchEvent,
    ) {
        out.push(event(self.next_seq, self.contract_id, self.timestamp_ns));
        self.next_seq += 1;
    }

    fn emit_cancel(
        &mut self,
        order_id: OrderId,
        user_id: UserId,
        canceled_qty: Qty,
        reason: CancelReason,
        out: &mut Vec<MatchEvent>,
    ) {
        self.emit(out, |seq, contract_id, timestamp_ns| {
            MatchEvent::OrderCanceled {
                seq,
                contract_id,
                timestamp_ns,
                order_id,
                user_id,
                canceled_qty,
                reason,
            }
        });
    }

    fn publish_level(&mut self, side: Side, price: Price, level: PriceLevel) {
        let timestamp_ns = self.timestamp_ns;
        self.public.push(|seq| PublicMarketEvent::BookLevelDelta {
            seq,
            timestamp_ns,
            side,
            price,
            total_qty: level.total_qty,
            order_count: level.order_count,
        });
    }
}
