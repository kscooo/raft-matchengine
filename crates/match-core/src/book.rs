use std::collections::{BTreeMap, btree_map::Entry};
use std::sync::Arc;

use roaring::RoaringTreemap;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use slab::Slab;

use crate::types::*;

const MINUTE_NS: u64 = 60_000_000_000;
const RETENTION_MINUTES: u64 = 10;
const NONE: u32 = u32::MAX;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Order {
    order_id: OrderId,
    user_id: UserId,
    side: Side,
    price: Price,
    qty: Qty,
    remaining: Qty,
    tif: TimeInForce,
    timestamp_ns: u64,
}

struct Node {
    order: Order,
    prev: u32,
    next: u32,
}

type Nodes = Slab<Node>;

#[derive(Clone, Copy)]
struct Queue {
    head: u32,
    tail: u32,
    qty: u128,
    order_count: u32,
}

impl Queue {
    const EMPTY: Self = Self {
        head: NONE,
        tail: NONE,
        qty: 0,
        order_count: 0,
    };

    fn push(&mut self, nodes: &mut Nodes, order: Order) -> u32 {
        let (prev, next) = (self.tail, NONE);
        let slot = nodes.insert(Node { order, prev, next }) as u32;
        match prev {
            NONE => self.head = slot,
            _ => nodes[prev as usize].next = slot,
        }
        self.tail = slot;
        self.qty += u128::from(order.remaining);
        self.order_count += 1;
        slot
    }

    fn unlink(&mut self, nodes: &mut Nodes, slot: u32) -> Order {
        let Node { order, prev, next } = nodes.remove(slot as usize);
        match prev {
            NONE => self.head = next,
            _ => nodes[prev as usize].next = next,
        }
        match next {
            NONE => self.tail = prev,
            _ => nodes[next as usize].prev = prev,
        }
        self.qty -= u128::from(order.remaining);
        self.order_count -= 1;
        order
    }

    fn orders(self, nodes: &Nodes) -> impl Iterator<Item = &Order> {
        let at = |slot: u32| nodes.get(slot as usize);
        std::iter::successors(at(self.head), move |node| at(node.next)).map(|node| &node.order)
    }
}

#[derive(Default)]
struct Index {
    slots: FxHashMap<OrderId, u32>,
    open_orders: FxHashMap<UserId, u32>,
}

impl Index {
    fn remove(&mut self, order: &Order) {
        self.slots.remove(&order.order_id);
        let open = self.open_orders.get_mut(&order.user_id);
        let open = open.expect("resting order is counted");
        *open -= 1;
        if *open == 0 {
            self.open_orders.remove(&order.user_id);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookState {
    pub contract_id: ContractId,
    pub rules: ContractRules,
    pub delisted: bool,
    pub next_seq: u64,
    pub next_update_seq: u64,
    pub timestamp_ns: u64,
    recent: BTreeMap<u64, Arc<RoaringTreemap>>,
    #[serde(skip)]
    pub events: Vec<MatchEvent>,
    #[serde(skip)]
    pub updates: Option<Vec<BookUpdate>>,
}

impl BookState {
    pub fn valid(&self) -> bool {
        self.rules.valid() && self.next_seq.min(self.next_update_seq) > 0
    }

    fn emit(&mut self, kind: EventKind) {
        self.events.push(MatchEvent {
            contract_id: self.contract_id,
            seq: self.next_seq,
            timestamp_ns: self.timestamp_ns,
            kind,
        });
        self.next_seq += 1;
    }

    fn emit_cancel(&mut self, order: &Order, reason: CancelReason) {
        self.emit(EventKind::OrderCanceled {
            order_id: order.order_id,
            user_id: order.user_id,
            canceled_qty: order.remaining,
            reason,
        });
    }

    fn publish(&mut self, kind: UpdateKind) {
        if let Some(updates) = &mut self.updates {
            updates.push(BookUpdate {
                seq: self.next_update_seq,
                timestamp_ns: self.timestamp_ns,
                kind,
            });
        }
        self.next_update_seq += 1;
    }

    fn publish_level(&mut self, side: Side, price: Price, level: Queue) {
        self.publish(UpdateKind::LevelChange {
            side,
            price,
            qty: level.qty,
            order_count: level.order_count,
        });
    }

    fn record(&mut self, id: OrderId, timestamp_ns: u64, open: bool) -> Result<(), RejectReason> {
        let minute = timestamp_ns / MINUTE_NS;
        let newest = self.recent.last_key_value();
        let newest = newest.map_or(minute, |(&newest, _)| newest.max(minute));
        let oldest = newest.saturating_sub(RETENTION_MINUTES);
        if minute < oldest {
            return Err(RejectReason::StaleOrder);
        }
        let mut kept = self.recent.range(oldest..).rev();
        if open || kept.any(|(_, ids)| ids.contains(id)) {
            return Err(RejectReason::DuplicateOrderId);
        }
        while (self.recent.first_key_value()).is_some_and(|(&minute, _)| minute < oldest) {
            self.recent.pop_first();
        }
        Arc::make_mut(self.recent.entry(newest).or_default()).insert(id);
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookSnapshot {
    pub state: BookState,
    orders: Vec<Order>,
}

pub struct OrderBook {
    pub state: BookState,
    levels: [BTreeMap<Price, Queue>; 2],
    nodes: Nodes,
    index: Index,
}

impl OrderBook {
    pub fn new(contract_id: ContractId, rules: ContractRules) -> Self {
        Self {
            state: BookState {
                contract_id,
                rules,
                delisted: false,
                next_seq: 1,
                next_update_seq: 1,
                timestamp_ns: 0,
                recent: BTreeMap::new(),
                events: vec![],
                updates: None,
            },
            levels: Default::default(),
            nodes: Slab::new(),
            index: Index::default(),
        }
    }

    pub fn snapshot(&self) -> BookSnapshot {
        let mut orders = Vec::with_capacity(self.active_orders());
        for level in self.levels.iter().flat_map(BTreeMap::values) {
            orders.extend(level.orders(&self.nodes));
        }
        BookSnapshot {
            state: self.state.clone(),
            orders,
        }
    }

    pub fn restore(snapshot: BookSnapshot) -> Option<Self> {
        let mut book = Self {
            state: snapshot.state,
            ..Self::new(0, ContractRules::default())
        };
        for order in snapshot.orders {
            book.insert(order)?;
        }
        Some(book)
    }

    pub fn active_orders(&self) -> usize {
        self.nodes.len()
    }

    pub fn depth(&self) -> Depth {
        let level = |(&price, level): (&Price, &Queue)| Level {
            price,
            qty: level.qty,
            order_count: level.order_count,
        };
        let [bids, asks] = &self.levels;
        Depth {
            seq: self.state.next_update_seq - 1,
            timestamp_ns: self.state.timestamp_ns,
            bids: bids.iter().rev().map(level).collect(),
            asks: asks.iter().map(level).collect(),
        }
    }

    pub fn delist(&mut self) {
        self.state.delisted = true;
        for side in [Side::Bid, Side::Ask] {
            while let Some(price) = self.best(side) {
                let mut level = self.levels[side as usize][&price];
                while level.order_count > 0 {
                    let order;
                    (order, level) = self.remove(level.head);
                    (self.state).emit_cancel(&order, CancelReason::ContractDelisted);
                }
                self.state.publish_level(side, price, level);
            }
        }
        self.state.recent.clear();
        (self.nodes, self.index) = Default::default();
    }

    pub fn execute(&mut self, cmd: MatchCommand) -> Result<u32, RejectReason> {
        let result = self.try_execute(cmd);
        if let Err(reason) = result {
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
            self.state.emit(EventKind::OrderRejected {
                order_id,
                user_id,
                reason,
            });
        }
        result
    }

    fn try_execute(&mut self, cmd: MatchCommand) -> Result<u32, RejectReason> {
        if self.state.delisted {
            return Err(RejectReason::ContractDelisted);
        }
        let order = match cmd {
            MatchCommand::CancelOrder { order_id, user_id } => {
                let slot = self.owned(order_id, user_id)?;
                return Ok(self.cancel(slot));
            }
            MatchCommand::AmendOrder {
                order_id,
                user_id,
                price,
                qty,
            } => {
                let slot = self.owned(order_id, user_id)?;
                return self.amend(slot, price, qty);
            }
            MatchCommand::PlaceLimit {
                order_id,
                user_id,
                side,
                price,
                qty,
                tif,
                timestamp_ns,
            } => {
                self.record(order_id, timestamp_ns)?;
                self.state.rules.check_limit(price, qty)?;
                Order {
                    order_id,
                    user_id,
                    side,
                    price,
                    qty,
                    remaining: qty,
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
                self.record(order_id, timestamp_ns)?;
                Order {
                    order_id,
                    user_id,
                    side,
                    price: self.guard_price(side, qty, slippage_bps, price_limit)?,
                    qty,
                    remaining: qty,
                    tif: TimeInForce::Ioc,
                    timestamp_ns,
                }
            }
        };
        self.place(order)
    }

    fn record(&mut self, order_id: OrderId, timestamp_ns: u64) -> Result<(), RejectReason> {
        let open = self.index.slots.contains_key(&order_id);
        self.state.record(order_id, timestamp_ns, open)
    }

    fn guard_price(
        &self,
        side: Side,
        qty: Qty,
        slippage_bps: u32,
        price_limit: Option<Price>,
    ) -> Result<Price, RejectReason> {
        let rules = &self.state.rules;
        rules.check_qty(qty, rules.max_market_qty)?;
        if slippage_bps > rules.max_slippage_bps {
            return Err(RejectReason::InvalidSlippage);
        }
        price_limit.map_or(Ok(()), |price| rules.check_price(price))?;
        let best = self.best(side.opposite());
        let best = best.ok_or(RejectReason::NoCounterpartyLiquidity)?;
        rules.check_notional(best, qty)?;
        let (best, bps) = (best as u128, u128::from(slippage_bps));
        let tick = rules.tick_size as u128;
        Ok(match side {
            Side::Bid => {
                let ticks = best * (10_000 + bps) / (10_000 * tick);
                let price = ticks.min(Price::MAX as u128 / tick) * tick;
                (price as Price).min(price_limit.unwrap_or(Price::MAX))
            }
            Side::Ask => {
                let ticks = (best * (10_000 - bps)).div_ceil(10_000 * tick);
                ((ticks * tick) as Price).max(price_limit.unwrap_or(1))
            }
        })
    }

    fn place(&mut self, mut order: Order) -> Result<u32, RejectReason> {
        match order.tif {
            TimeInForce::PostOnly => self.check_post_only(&order)?,
            TimeInForce::Fok => self.check_fok(&order)?,
            TimeInForce::Gtc | TimeInForce::Ioc => {}
        }
        let trades = self.sweep(&mut order);
        if order.remaining == 0 {
            return Ok(trades);
        }
        let mut reason = CancelReason::IocRemainder;
        if matches!(order.tif, TimeInForce::Gtc | TimeInForce::PostOnly) {
            if let Some(level) = self.insert(order) {
                self.state.emit(EventKind::OrderAccepted {
                    order_id: order.order_id,
                    user_id: order.user_id,
                    side: order.side,
                    price: order.price,
                    resting_qty: order.remaining,
                });
                self.state.publish_level(order.side, order.price, level);
                return Ok(trades);
            }
            if order.remaining == order.qty {
                return Err(RejectReason::OpenOrderLimitExceeded);
            }
            reason = CancelReason::OpenOrderLimitExceeded;
        }
        self.state.emit_cancel(&order, reason);
        Ok(trades)
    }

    fn check_post_only(&self, order: &Order) -> Result<(), RejectReason> {
        let best = self.best(order.side.opposite());
        if best.is_some_and(|best| order.side.crosses(order.price, best)) {
            return Err(RejectReason::PostOnlyWouldCross);
        }
        Ok(())
    }

    fn check_fok(&self, order: &Order) -> Result<(), RejectReason> {
        let mut levels = self.levels[order.side.opposite() as usize].iter();
        let levels = std::iter::from_fn(|| match order.side {
            Side::Bid => levels.next(),
            Side::Ask => levels.next_back(),
        });
        let levels = levels.take_while(|&(&price, _)| order.side.crosses(order.price, price));
        let mut missing = order.remaining;
        let makers = levels.flat_map(|(_, level)| level.orders(&self.nodes));
        for (maker, visited) in makers.zip(0..) {
            if visited == self.state.rules.max_fok_makers {
                return Err(RejectReason::MakerLimitExceeded);
            }
            if maker.user_id != order.user_id {
                missing = missing.saturating_sub(maker.remaining);
                if missing == 0 {
                    return Ok(());
                }
            }
        }
        Err(RejectReason::FokInsufficientLiquidity)
    }

    fn sweep(&mut self, taker: &mut Order) -> u32 {
        let side = taker.side.opposite();
        let mut trades = 0;
        while taker.remaining > 0 {
            let levels = &mut self.levels[side as usize];
            let best = match side {
                Side::Bid => levels.last_entry(),
                Side::Ask => levels.first_entry(),
            };
            let Some(mut entry) = best.filter(|e| taker.side.crosses(taker.price, *e.key())) else {
                break;
            };
            let price = *entry.key();
            let level = entry.get_mut();
            while taker.remaining > 0 && level.order_count > 0 {
                let maker = &mut self.nodes[level.head as usize].order;
                if maker.user_id == taker.user_id {
                    (self.state).emit_cancel(maker, CancelReason::SelfTradePrevention);
                } else {
                    let qty = taker.remaining.min(maker.remaining);
                    taker.remaining -= qty;
                    maker.remaining -= qty;
                    level.qty -= u128::from(qty);
                    trades += 1;
                    self.state.emit(EventKind::TradeExecuted {
                        maker_order_id: maker.order_id,
                        maker_user_id: maker.user_id,
                        taker_order_id: taker.order_id,
                        taker_user_id: taker.user_id,
                        taker_side: taker.side,
                        price,
                        qty,
                        maker_remaining: maker.remaining,
                    });
                    self.state.publish(UpdateKind::Trade {
                        taker_side: taker.side,
                        price,
                        qty,
                    });
                    if maker.remaining > 0 {
                        break;
                    }
                }
                let maker = level.unlink(&mut self.nodes, level.head);
                self.index.remove(&maker);
            }
            let level = *level;
            if level.order_count == 0 {
                entry.remove();
            }
            self.state.publish_level(side, price, level);
        }
        trades
    }

    fn cancel(&mut self, slot: u32) -> u32 {
        let (order, level) = self.remove(slot);
        (self.state).emit_cancel(&order, CancelReason::UserRequest);
        self.state.publish_level(order.side, order.price, level);
        0
    }

    fn amend(&mut self, slot: u32, price: Price, qty: Qty) -> Result<u32, RejectReason> {
        let old = self.nodes[slot as usize].order;
        let filled = old.qty - old.remaining;
        if qty <= filled {
            return Ok(self.cancel(slot));
        }
        self.state.rules.check_limit(price, qty)?;
        let remaining = qty - filled;
        let mut order = Order {
            price,
            qty,
            remaining,
            ..old
        };
        if order.tif == TimeInForce::PostOnly {
            self.check_post_only(&order)?;
        }
        self.state.emit(EventKind::OrderAmended {
            order_id: order.order_id,
            user_id: order.user_id,
            price,
            qty,
            remaining,
        });
        if price == old.price && qty <= old.qty {
            self.nodes[slot as usize].order = order;
            let level = self.levels[old.side as usize].get_mut(&price);
            let level = level.expect("resting order has a price level");
            level.qty -= u128::from(old.remaining - remaining);
            if remaining < old.remaining {
                self.state.publish_level(old.side, price, *level);
            }
            return Ok(0);
        }
        let (_, level) = self.remove(slot);
        if price != old.price {
            self.state.publish_level(old.side, old.price, level);
        }
        let trades = self.sweep(&mut order);
        if order.remaining > 0 {
            let level = self.insert(order);
            let level = level.expect("the amended order freed a place");
            self.state.publish_level(order.side, price, level);
        }
        Ok(trades)
    }

    fn owned(&self, order_id: OrderId, user_id: UserId) -> Result<u32, RejectReason> {
        let slot = self.index.slots.get(&order_id);
        let slot = *slot.ok_or(RejectReason::OrderNotFound)?;
        if self.nodes[slot as usize].order.user_id != user_id {
            return Err(RejectReason::Unauthorized);
        }
        Ok(slot)
    }

    fn remove(&mut self, slot: u32) -> (Order, Queue) {
        let Order { side, price, .. } = self.nodes[slot as usize].order;
        let Entry::Occupied(mut entry) = self.levels[side as usize].entry(price) else {
            unreachable!("resting order has a price level")
        };
        let order = entry.get_mut().unlink(&mut self.nodes, slot);
        let level = *entry.get();
        if level.order_count == 0 {
            entry.remove();
        }
        self.index.remove(&order);
        (order, level)
    }

    fn insert(&mut self, order: Order) -> Option<Queue> {
        let open = self.index.open_orders.entry(order.user_id).or_default();
        if *open >= self.state.rules.max_open_orders(order.user_id) {
            return None;
        }
        *open += 1;
        let level = self.levels[order.side as usize].entry(order.price);
        let level = level.or_insert(Queue::EMPTY);
        let slot = level.push(&mut self.nodes, order);
        self.index.slots.insert(order.order_id, slot);
        Some(*level)
    }

    fn best(&self, side: Side) -> Option<Price> {
        let levels = &self.levels[side as usize];
        let best = match side {
            Side::Bid => levels.last_key_value(),
            Side::Ask => levels.first_key_value(),
        };
        best.map(|(&price, _)| price)
    }
}
