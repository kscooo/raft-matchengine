use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

pub type ContractId = u32;
pub type OrderId = u64;
pub type UserId = u64;
pub type SeqId = u64;
pub type Price = i64;
pub type Qty = u64;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Depth {
    pub seq: SeqId,
    pub timestamp_ns: u64,
    pub bids: Vec<(Price, u128, u32)>,
    pub asks: Vec<(Price, u128, u32)>,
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

    pub(crate) fn accepts_qty(&self, qty: Qty, max: Qty) -> bool {
        (self.min_qty..=max).contains(&qty) && qty.is_multiple_of(self.qty_step)
    }

    pub(crate) fn accepts_price(&self, price: Price) -> bool {
        price > 0 && price % self.tick_size == 0
    }

    pub(crate) fn check_notional(&self, price: Price, qty: Qty) -> Result<(), RejectReason> {
        ((price as u128) * u128::from(qty) >= self.min_notional)
            .then_some(())
            .ok_or(RejectReason::NotionalTooSmall)
    }

    pub(crate) fn check_limit(&self, price: Price, qty: Qty) -> Result<(), RejectReason> {
        if !self.accepts_price(price) {
            return Err(RejectReason::InvalidPrice);
        }
        if !self.accepts_qty(qty, self.max_limit_qty) {
            return Err(RejectReason::InvalidQty);
        }
        self.check_notional(price, qty)
    }
}

pub type SlotIdx = u32;

pub const INVALID_SLOT: SlotIdx = u32::MAX;

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Side {
    Bid = 0,
    Ask = 1,
}

impl Side {
    #[inline]
    pub const fn opposite(self) -> Self {
        match self {
            Side::Bid => Side::Ask,
            Side::Ask => Side::Bid,
        }
    }

    #[inline]
    pub(crate) fn crosses(self, limit: Price, opposite: Price) -> bool {
        match self {
            Side::Bid => limit >= opposite,
            Side::Ask => limit <= opposite,
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TimeInForce {
    Gtc = 0,
    Ioc = 1,
    Fok = 2,
    PostOnly = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CancelReason {
    UserRequest,
    IocRemainder,
    SelfTradePrevention,
    OpenOrderLimitExceeded,
    ContractDelisted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RaftPayload {
    Batch {
        contract_id: ContractId,
        config_id: [u8; 32],
        timestamp_ns: u64,
        commands: Vec<MatchCommand>,
    },
    List {
        contract_id: ContractId,
        config_id: [u8; 32],
        rules: ContractRules,
    },
    Delist {
        contract_id: ContractId,
        config_id: [u8; 32],
        timestamp_ns: u64,
    },
    AdvanceWatermark {
        confirmed_log_index: u64,
    },
}

impl std::fmt::Display for RaftPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RaftPayload::Batch {
                contract_id,
                commands,
                ..
            } => write!(f, "Batch(contract={contract_id}, cmds={})", commands.len()),
            RaftPayload::List { contract_id, .. } => write!(f, "List(contract={contract_id})"),
            RaftPayload::Delist { contract_id, .. } => write!(f, "Delist(contract={contract_id})"),
            RaftPayload::AdvanceWatermark {
                confirmed_log_index,
            } => write!(f, "AdvanceWatermark(idx={confirmed_log_index})"),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftResponse {
    pub applied_log_index: u64,
    pub last_seq: SeqId,
    pub trades_executed: u32,
    pub rejection: Option<RejectReason>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MatchEvent {
    OrderAccepted {
        seq: SeqId,
        contract_id: ContractId,
        timestamp_ns: u64,
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        price: Price,
        resting_qty: Qty,
    },
    OrderRejected {
        seq: SeqId,
        contract_id: ContractId,
        timestamp_ns: u64,
        order_id: OrderId,
        user_id: UserId,
        reason: RejectReason,
    },
    TradeExecuted {
        seq: SeqId,
        contract_id: ContractId,
        timestamp_ns: u64,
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
        seq: SeqId,
        contract_id: ContractId,
        timestamp_ns: u64,
        order_id: OrderId,
        user_id: UserId,
        canceled_qty: Qty,
        reason: CancelReason,
    },
    OrderAmended {
        seq: SeqId,
        contract_id: ContractId,
        timestamp_ns: u64,
        order_id: OrderId,
        user_id: UserId,
        price: Price,
        qty: Qty,
        remaining: Qty,
    },
}

impl MatchEvent {
    #[inline]
    pub const fn seq(&self) -> SeqId {
        match *self {
            MatchEvent::OrderAccepted { seq, .. }
            | MatchEvent::OrderRejected { seq, .. }
            | MatchEvent::TradeExecuted { seq, .. }
            | MatchEvent::OrderCanceled { seq, .. }
            | MatchEvent::OrderAmended { seq, .. } => seq,
        }
    }

    #[inline]
    pub const fn timestamp_ns(&self) -> u64 {
        match *self {
            MatchEvent::OrderAccepted { timestamp_ns, .. }
            | MatchEvent::OrderRejected { timestamp_ns, .. }
            | MatchEvent::TradeExecuted { timestamp_ns, .. }
            | MatchEvent::OrderCanceled { timestamp_ns, .. }
            | MatchEvent::OrderAmended { timestamp_ns, .. } => timestamp_ns,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PublicMarketEvent {
    Trade {
        seq: SeqId,
        timestamp_ns: u64,
        taker_side: Side,
        price: Price,
        qty: Qty,
    },
    BookLevelDelta {
        seq: SeqId,
        timestamp_ns: u64,
        side: Side,
        price: Price,
        total_qty: u128,
        order_count: u32,
    },
}

impl PublicMarketEvent {
    #[inline]
    pub const fn seq(&self) -> SeqId {
        match *self {
            PublicMarketEvent::Trade { seq, .. }
            | PublicMarketEvent::BookLevelDelta { seq, .. } => seq,
        }
    }

    #[inline]
    pub const fn timestamp_ns(&self) -> u64 {
        match *self {
            PublicMarketEvent::Trade { timestamp_ns, .. }
            | PublicMarketEvent::BookLevelDelta { timestamp_ns, .. } => timestamp_ns,
        }
    }
}
