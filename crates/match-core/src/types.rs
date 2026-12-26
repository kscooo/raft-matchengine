use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

pub type ContractId = u32;
pub type OrderId = u64;
pub type UserId = u64;
pub type Price = i64;
pub type Qty = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Side {
    Bid = 0,
    Ask = 1,
}

impl Side {
    pub const fn opposite(self) -> Self {
        match self {
            Side::Bid => Side::Ask,
            Side::Ask => Side::Bid,
        }
    }

    pub(crate) fn crosses(self, limit: Price, opposite: Price) -> bool {
        match self {
            Side::Bid => limit >= opposite,
            Side::Ask => limit <= opposite,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimeInForce {
    Gtc,
    Ioc,
    Fok,
    PostOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CancelReason {
    UserRequest,
    IocRemainder,
    SelfTradePrevention,
    OpenOrderLimitExceeded,
    ContractDelisted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RejectReason {
    InvalidPrice,
    InvalidQty,
    DuplicateOrderId,
    OrderNotFound,
    Unauthorized,
    PostOnlyWouldCross,
    FokInsufficientLiquidity,
    NoCounterpartyLiquidity,
    InvalidSlippage,
    NotionalTooSmall,
    StaleOrder,
    MakerLimitExceeded,
    OpenOrderLimitExceeded,
    ContractDelisted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContractRules {
    pub tick_size: Price,
    pub qty_step: Qty,
    pub min_qty: Qty,
    pub max_limit_qty: Qty,
    pub max_market_qty: Qty,
    pub min_notional: u128,
    pub max_slippage_bps: u32,
    pub max_fok_makers: u32,
    pub max_open_orders_per_user: u32,
    pub max_open_orders_by_user: BTreeMap<UserId, u32>,
}

impl Default for ContractRules {
    fn default() -> Self {
        Self {
            tick_size: 1,
            qty_step: 1,
            min_qty: 1,
            max_limit_qty: Qty::MAX,
            max_market_qty: Qty::MAX,
            min_notional: 0,
            max_slippage_bps: 9999,
            max_fok_makers: 1_000,
            max_open_orders_per_user: 500,
            max_open_orders_by_user: BTreeMap::new(),
        }
    }
}

impl ContractRules {
    pub fn valid(&self) -> bool {
        self.tick_size > 0
            && self.qty_step > 0
            && self.min_qty > 0
            && self.min_qty.is_multiple_of(self.qty_step)
            && self.min_qty <= self.max_limit_qty.min(self.max_market_qty)
            && self.max_slippage_bps < 10_000
            && self.max_fok_makers > 0
            && self.max_open_orders_per_user > 0
            && self.max_open_orders_by_user.values().all(|&max| max > 0)
    }

    pub(crate) fn max_open_orders(&self, user: UserId) -> u32 {
        let own = self.max_open_orders_by_user.get(&user);
        own.copied().unwrap_or(self.max_open_orders_per_user)
    }

    pub(crate) fn check_price(&self, price: Price) -> Result<(), RejectReason> {
        let valid = price > 0 && price % self.tick_size == 0;
        valid.then_some(()).ok_or(RejectReason::InvalidPrice)
    }

    pub(crate) fn check_qty(&self, qty: Qty, max: Qty) -> Result<(), RejectReason> {
        let valid = (self.min_qty..=max).contains(&qty) && qty.is_multiple_of(self.qty_step);
        valid.then_some(()).ok_or(RejectReason::InvalidQty)
    }

    pub(crate) fn check_notional(&self, price: Price, qty: Qty) -> Result<(), RejectReason> {
        let valid = price as u128 * u128::from(qty) >= self.min_notional;
        valid.then_some(()).ok_or(RejectReason::NotionalTooSmall)
    }

    pub(crate) fn check_limit(&self, price: Price, qty: Qty) -> Result<(), RejectReason> {
        self.check_price(price)?;
        self.check_qty(qty, self.max_limit_qty)?;
        self.check_notional(price, qty)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum MatchCommand {
    PlaceLimit {
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        price: Price,
        qty: Qty,
        tif: TimeInForce,
        timestamp_ns: u64,
    },
    PlaceMarket {
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        qty: Qty,
        slippage_bps: u32,
        price_limit: Option<Price>,
        timestamp_ns: u64,
    },
    CancelOrder {
        order_id: OrderId,
        user_id: UserId,
    },
    AmendOrder {
        order_id: OrderId,
        user_id: UserId,
        price: Price,
        qty: Qty,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MatchEvent {
    pub contract_id: ContractId,
    pub seq: u64,
    pub timestamp_ns: u64,
    pub kind: EventKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EventKind {
    OrderAccepted {
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        price: Price,
        resting_qty: Qty,
    },
    OrderRejected {
        order_id: OrderId,
        user_id: UserId,
        reason: RejectReason,
    },
    TradeExecuted {
        maker_order_id: OrderId,
        maker_user_id: UserId,
        taker_order_id: OrderId,
        taker_user_id: UserId,
        taker_side: Side,
        price: Price,
        qty: Qty,
        maker_remaining: Qty,
    },
    OrderCanceled {
        order_id: OrderId,
        user_id: UserId,
        canceled_qty: Qty,
        reason: CancelReason,
    },
    OrderAmended {
        order_id: OrderId,
        user_id: UserId,
        price: Price,
        qty: Qty,
        remaining: Qty,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BookUpdate {
    pub seq: u64,
    pub timestamp_ns: u64,
    pub kind: UpdateKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateKind {
    Trade {
        taker_side: Side,
        price: Price,
        qty: Qty,
    },
    LevelChange {
        side: Side,
        price: Price,
        qty: u128,
        order_count: u32,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Level {
    pub price: Price,
    pub qty: u128,
    pub order_count: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Depth {
    pub seq: u64,
    pub timestamp_ns: u64,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}
