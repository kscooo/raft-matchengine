//! Core domain types, fixed-point aliases, commands, events, and Raft log payloads.

use serde::{Deserialize, Serialize};

pub type MarketId = u32;
pub type OrderId = u64;
pub type UserId = u64;
pub type SeqId = u64;
/// Fixed-point price in integer tick units (strictly > 0 for valid limit prices).
pub type Price = i64;
/// Fixed-point quantity in integer lot units (strictly > 0 for valid order sizes).
pub type Qty = u64;
/// 32-bit slot index into the pre-allocated contiguous `OrderPool`.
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
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TimeInForce {
    /// Good-Till-Cancel: rest unfilled remainder on the book.
    Gtc = 0,
    /// Immediate-Or-Cancel: match immediately, cancel any unfilled remainder.
    Ioc = 1,
    /// Fill-Or-Kill: either fill 100% immediately or reject without mutating the book.
    Fok = 2,
    /// Maker-only: reject immediately if the order would cross the opposite BBO.
    PostOnly = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RejectReason {
    InvalidPrice,
    InvalidQty,
    DuplicateOrderId,
    OrderNotFound,
    UnauthorizedCancel,
    PostOnlyWouldCross,
    FokInsufficientLiquidity,
    NoCounterpartyLiquidity,
}

/// Deterministic input commands persisted in the Raft log.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MatchCommand {
    PlaceLimit {
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        price: Price,
        qty: Qty,
        tif: TimeInForce,
        /// Assigned by Leader before proposing to Raft (never read from local clock inside SM).
        timestamp_ns: u64,
    },
    PlaceMarket {
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        qty: Qty,
        /// Deterministic slippage guard in basis points (e.g. 500 = 5% from opposite BBO; 0 = unlimited).
        slippage_bps: u32,
        /// Optional absolute price guard; when set alongside `slippage_bps`, the stricter bound wins.
        max_price_limit: Option<Price>,
        timestamp_ns: u64,
    },
    CancelOrder {
        order_id: OrderId,
        user_id: UserId,
    },
}

/// Raft log entry payload for a single market Raft group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RaftPayload {
    /// Micro-batched business commands proposed by Leader.
    ///
    /// `trace_batch_id` is a logical correlation ID (0 = disabled) whose host monotonic
    /// timestamp lives only in process-local telemetry memory, never in Raft logs.
    Batch {
        trace_batch_id: u64,
        commands: Vec<MatchCommand>,
    },
    /// Control entry written periodically by Leader's Relay after downstream MQ acknowledgement.
    ///
    /// Drives Voting Followers to advance their delayed `pending` queue up to
    /// `confirmed_log_index`. Applying this entry MUST NOT emit downstream business events
    /// or trigger another watermark write.
    AdvanceWatermark { confirmed_log_index: u64 },
}

impl std::fmt::Display for RaftPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RaftPayload::Batch {
                trace_batch_id,
                commands,
            } => write!(
                f,
                "Batch(trace={}, cmds={})",
                trace_batch_id,
                commands.len()
            ),
            RaftPayload::AdvanceWatermark {
                confirmed_log_index,
            } => write!(f, "AdvanceWatermark(idx={confirmed_log_index})"),
        }
    }
}

/// Compact response returned to `client_write` callers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftResponse {
    pub applied_log_index: u64,
    pub last_seq: SeqId,
    pub commands_processed: u32,
    pub trades_executed: u32,
}

/// Deterministic output events produced by the matching engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MatchEvent {
    OrderAccepted {
        seq: SeqId,
        market_id: MarketId,
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        price: Price,
        resting_qty: Qty,
    },
    OrderRejected {
        seq: SeqId,
        market_id: MarketId,
        order_id: OrderId,
        user_id: UserId,
        reason: RejectReason,
    },
    TradeExecuted {
        seq: SeqId,
        market_id: MarketId,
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
        market_id: MarketId,
        order_id: OrderId,
        user_id: UserId,
        canceled_qty: Qty,
    },
    BookLevelDelta {
        seq: SeqId,
        market_id: MarketId,
        side: Side,
        price: Price,
        /// Aggregate quantity remaining at `price` after this change (`0` means level deleted).
        total_qty: Qty,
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

    /// Project a private matching event into a public market-data event (stripping `user_id`),
    /// returning `None` for purely private order lifecycle notifications.
    #[inline]
    pub const fn to_public(&self) -> Option<PublicMarketEvent> {
        match *self {
            MatchEvent::TradeExecuted {
                seq,
                market_id,
                taker_side,
                price,
                qty,
                ..
            } => Some(PublicMarketEvent::Trade {
                seq,
                market_id,
                taker_side,
                price,
                qty,
            }),
            MatchEvent::BookLevelDelta {
                seq,
                market_id,
                side,
                price,
                total_qty,
                order_count,
            } => Some(PublicMarketEvent::BookLevelDelta {
                seq,
                market_id,
                side,
                price,
                total_qty,
                order_count,
            }),
            _ => None,
        }
    }
}

/// Public market-data event emitted directly by a `MarketDataLearner`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PublicMarketEvent {
    Trade {
        seq: SeqId,
        market_id: MarketId,
        taker_side: Side,
        price: Price,
        qty: Qty,
    },
    BookLevelDelta {
        seq: SeqId,
        market_id: MarketId,
        side: Side,
        price: Price,
        total_qty: Qty,
        order_count: u32,
    },
}
