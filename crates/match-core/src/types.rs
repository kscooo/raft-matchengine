use serde::{Deserialize, Serialize};

pub type ContractId = u32;
pub type OrderId = u64;
pub type UserId = u64;
pub type SeqId = u64;
pub type Price = i64;
pub type Qty = u64;
pub type Depth = (Vec<(Price, u128)>, Vec<(Price, u128)>);

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StpMode {
    CancelMaker = 0,
}

impl StpMode {
    #[inline]
    pub(crate) fn cancels_maker(self, maker: UserId, taker: UserId) -> bool {
        match self {
            Self::CancelMaker => maker == taker,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContractRules {
    pub tick_size: Price,
    pub qty_step: Qty,
    pub min_qty: Qty,
    pub max_limit_qty: Qty,
    pub max_market_qty: Qty,
    pub min_notional: u128,
    pub max_slippage_bps: u32,
    pub stp_mode: StpMode,
    pub max_fok_makers: u32,
    pub max_open_orders_per_user: u32,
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
            stp_mode: StpMode::CancelMaker,
            max_fok_makers: 1_000,
            max_open_orders_per_user: 500,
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum RejectReason {
    InvalidPrice,
    InvalidQty,
    DuplicateOrderId,
    OrderNotFound,
    UnauthorizedCancel,
    PostOnlyWouldCross,
    FokInsufficientLiquidity,
    NoCounterpartyLiquidity,
    InvalidSlippage,
    NotionalTooSmall,
    StaleOrder,
    MakerLimitExceeded,
    OpenOrderLimitExceeded,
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
        #[serde(alias = "max_price_limit")]
        price_limit: Option<Price>,
        timestamp_ns: u64,
    },
    CancelOrder {
        order_id: OrderId,
        user_id: UserId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RaftPayload {
    Batch {
        contract_id: ContractId,
        config_id: [u8; 32],
        trace_batch_id: u64,
        commands: Vec<MatchCommand>,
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
                trace_batch_id,
                commands,
                ..
            } => write!(
                f,
                "Batch(contract={contract_id}, trace={}, cmds={})",
                trace_batch_id,
                commands.len()
            ),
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
    pub commands_processed: u32,
    pub trades_executed: u32,
    pub rejection: Option<RejectReason>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MatchEvent {
    OrderAccepted {
        seq: SeqId,
        #[serde(alias = "market_id")]
        contract_id: ContractId,
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        price: Price,
        resting_qty: Qty,
    },
    OrderRejected {
        seq: SeqId,
        #[serde(alias = "market_id")]
        contract_id: ContractId,
        order_id: OrderId,
        user_id: UserId,
        reason: RejectReason,
    },
    TradeExecuted {
        seq: SeqId,
        #[serde(alias = "market_id")]
        contract_id: ContractId,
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
        #[serde(alias = "market_id")]
        contract_id: ContractId,
        order_id: OrderId,
        user_id: UserId,
        canceled_qty: Qty,
        reason: CancelReason,
    },
    BookLevelDelta {
        seq: SeqId,
        #[serde(alias = "market_id")]
        contract_id: ContractId,
        side: Side,
        price: Price,
        total_qty: u128,
        order_count: u32,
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
            | MatchEvent::BookLevelDelta { seq, .. } => seq,
        }
    }

    #[inline]
    pub const fn to_public(&self) -> Option<PublicMarketEvent> {
        match *self {
            MatchEvent::TradeExecuted {
                seq,
                contract_id,
                taker_side,
                price,
                qty,
                ..
            } => Some(PublicMarketEvent::Trade {
                seq,
                contract_id,
                taker_side,
                price,
                qty,
            }),
            MatchEvent::BookLevelDelta {
                seq,
                contract_id,
                side,
                price,
                total_qty,
                order_count,
            } => Some(PublicMarketEvent::BookLevelDelta {
                seq,
                contract_id,
                side,
                price,
                total_qty,
                order_count,
            }),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PublicMarketEvent {
    Trade {
        seq: SeqId,
        #[serde(alias = "market_id")]
        contract_id: ContractId,
        taker_side: Side,
        price: Price,
        qty: Qty,
    },
    BookLevelDelta {
        seq: SeqId,
        #[serde(alias = "market_id")]
        contract_id: ContractId,
        side: Side,
        price: Price,
        total_qty: u128,
        order_count: u32,
    },
}
