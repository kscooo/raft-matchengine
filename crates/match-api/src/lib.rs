use std::collections::BTreeMap;

use anyhow::{Context, Result};
use bytes::Bytes;
use match_core::*;
use prost::Message;
use serde::{Deserialize, Serialize};

pub mod proto {
    tonic::include_proto!("exchange.v1");
}
use proto::{event, order_request, update};

const EVENTS_TAG: u32 = 4;
const MAX_HEADER_BYTES: usize = 33;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventBatch {
    pub leader_term: u64,
    pub first_log_index: u64,
    pub last_log_index: u64,
    pub events: Vec<MatchEvent>,
}

impl EventBatch {
    pub fn decode(payload: &[u8]) -> Result<Self> {
        let batch = proto::EventBatch::decode(payload)?;
        Wire::decode(batch).context("unknown event")
    }
}

pub struct BatchEncoder {
    payload: Vec<u8>,
    limit: usize,
}

impl BatchEncoder {
    pub fn new(limit: usize) -> Self {
        let payload = Vec::new();
        Self { payload, limit }
    }

    pub fn push(&mut self, event: MatchEvent) -> bool {
        let len = self.payload.len();
        prost::encoding::message::encode(EVENTS_TAG, &event.encode(), &mut self.payload);
        let fits = len == 0 || self.payload.len() + MAX_HEADER_BYTES <= self.limit;
        if !fits {
            self.payload.truncate(len);
        }
        fits
    }

    pub fn finish(mut self, header: EventBatch) -> Bytes {
        let encoded = header.encode().encode(&mut self.payload);
        encoded.expect("a Vec grows on demand");
        self.payload.into()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Executed {
    pub log_index: u64,
    pub last_seq: u64,
    pub trades: u32,
    pub reject_reason: Option<RejectReason>,
}

pub trait Wire<T>: Sized {
    fn encode(self) -> T;
    fn decode(value: T) -> Option<Self>;
}

impl<T: Wire<U>, U> Wire<Vec<U>> for Vec<T> {
    fn encode(self) -> Vec<U> {
        self.into_iter().map(Wire::encode).collect()
    }

    fn decode(values: Vec<U>) -> Option<Self> {
        values.into_iter().map(Wire::decode).collect()
    }
}

impl Wire<i32> for Option<RejectReason> {
    fn encode(self) -> i32 {
        self.map_or(0, Wire::encode)
    }

    fn decode(value: i32) -> Option<Self> {
        match value {
            0 => Some(None),
            _ => Wire::decode(value).map(Some),
        }
    }
}

impl Wire<Option<proto::Uint128>> for u128 {
    fn encode(self) -> Option<proto::Uint128> {
        let (low, high) = (self as u64, (self >> 64) as u64);
        Some(proto::Uint128 { low, high })
    }

    fn decode(value: Option<proto::Uint128>) -> Option<Self> {
        let value = value.unwrap_or_default();
        Some(u128::from(value.high) << 64 | u128::from(value.low))
    }
}

macro_rules! same {
    ($($type:ty),+) => {$(
        impl Wire<$type> for $type {
            fn encode(self) -> $type {
                self
            }

            fn decode(value: $type) -> Option<$type> {
                Some(value)
            }
        }
    )+};
}

macro_rules! enums {
    ($($name:ident { $($variant:ident),+ $(,)? })+) => {$(
        impl Wire<i32> for $name {
            fn encode(self) -> i32 {
                match self {
                    $(Self::$variant => proto::$name::$variant.into(),)+
                }
            }

            fn decode(value: i32) -> Option<Self> {
                match proto::$name::try_from(value) {
                    $(Ok(proto::$name::$variant) => Some(Self::$variant),)+
                    _ => None,
                }
            }
        }
    )+};
}

macro_rules! structs {
    ($($name:ident: $wire:ident { $($field:ident),+ $(,)? })+) => {$(
        impl Wire<proto::$wire> for $name {
            fn encode(self) -> proto::$wire {
                proto::$wire { $($field: self.$field.encode(),)+ }
            }

            fn decode(value: proto::$wire) -> Option<Self> {
                Some(Self { $($field: Wire::decode(value.$field)?,)+ })
            }
        }
    )+};
}

macro_rules! oneofs {
    ($($name:ident: $module:ident::$wire:ident {
        $($variant:ident { $($field:ident),+ $(,)? })+
    })+) => {$(
        impl Wire<Option<$module::$wire>> for $name {
            fn encode(self) -> Option<$module::$wire> {
                Some(match self {
                    $(Self::$variant { $($field,)+ } => $module::$wire::$variant(
                        proto::$variant { $($field: $field.encode(),)+ }
                    ),)+
                })
            }

            fn decode(value: Option<$module::$wire>) -> Option<Self> {
                Some(match value? {
                    $($module::$wire::$variant(value) => Self::$variant {
                        $($field: Wire::decode(value.$field)?,)+
                    },)+
                })
            }
        }
    )+};
}

same!(u32, u64, i64, Option<i64>, BTreeMap<u64, u32>);

enums! {
    Side { Bid, Ask }
    TimeInForce { Gtc, Ioc, Fok, PostOnly }
    CancelReason {
        UserRequest, IocRemainder, SelfTradePrevention, OpenOrderLimitExceeded, ContractDelisted,
    }
    RejectReason {
        InvalidPrice, InvalidQty, DuplicateOrderId, OrderNotFound, Unauthorized,
        PostOnlyWouldCross, FokInsufficientLiquidity, NoCounterpartyLiquidity, InvalidSlippage,
        NotionalTooSmall, StaleOrder, MakerLimitExceeded, OpenOrderLimitExceeded, ContractDelisted,
    }
}

structs! {
    EventBatch: EventBatch { leader_term, first_log_index, last_log_index, events }
    MatchEvent: Event { contract_id, seq, timestamp_ns, kind }
    Executed: Executed { log_index, last_seq, trades, reject_reason }
    Level: Level { price, qty, order_count }
    Depth: Depth { seq, timestamp_ns, bids, asks }
    ContractRules: ContractRules {
        tick_size, qty_step, min_qty, max_limit_qty, max_market_qty, min_notional,
        max_slippage_bps, max_fok_makers, max_open_orders_per_user, max_open_orders_by_user,
    }
}

oneofs! {
    EventKind: event::Kind {
        OrderAccepted { order_id, user_id, side, price, resting_qty }
        OrderRejected { order_id, user_id, reason }
        TradeExecuted {
            maker_order_id, maker_user_id, taker_order_id, taker_user_id, taker_side, price, qty,
            maker_remaining,
        }
        OrderCanceled { order_id, user_id, canceled_qty, reason }
        OrderAmended { order_id, user_id, price, qty, remaining }
    }
    MatchCommand: order_request::Command {
        PlaceLimit { order_id, user_id, side, price, qty, tif, timestamp_ns }
        PlaceMarket { order_id, user_id, side, qty, slippage_bps, price_limit, timestamp_ns }
        CancelOrder { order_id, user_id }
        AmendOrder { order_id, user_id, price, qty }
    }
    UpdateKind: update::Kind {
        Trade { taker_side, price, qty }
        LevelChange { side, price, qty, order_count }
    }
}
