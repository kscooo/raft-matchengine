use bytes::Bytes;
use match_core::{CancelReason, ContractId, MatchEvent, RejectReason, SeqId, Side};
use prost::Message;
use prost::encoding::message;
use thiserror::Error;

pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/exchange.events.v1.rs"));
}
use proto::event::Kind;

const ITEMS_TAG: u32 = 2;
const MAX_HEADER_BYTES: usize = 39;

#[derive(Debug, Error)]
pub enum DecodeError {
    #[error(transparent)]
    Protobuf(#[from] prost::DecodeError),
    #[error("unknown {0}")]
    Unknown(&'static str),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventBatch {
    pub contract_id: ContractId,
    pub leader_term: u64,
    pub first_log_index: u64,
    pub last_log_index: u64,
    pub events: Vec<MatchEvent>,
}

impl EventBatch {
    pub fn decode(payload: &[u8]) -> Result<Self, DecodeError> {
        let batch = proto::EventBatch::decode(payload)?;
        let events = batch.events.into_iter().map(|event| {
            let kind = event.kind.ok_or(DecodeError::Unknown("event"))?;
            decode_event(event.seq, batch.contract_id, event.timestamp_ns, kind)
        });
        Ok(Self {
            contract_id: batch.contract_id,
            leader_term: batch.leader_term,
            first_log_index: batch.first_log_index,
            last_log_index: batch.last_log_index,
            events: events.collect::<Result<_, _>>()?,
        })
    }
}

pub struct BatchEncoder {
    payload: Vec<u8>,
    limit: usize,
}

impl BatchEncoder {
    pub fn new(limit: usize) -> Self {
        Self {
            payload: Vec::new(),
            limit,
        }
    }

    pub fn push(&mut self, event: MatchEvent) -> bool {
        self.append(&proto::Event {
            seq: event.seq(),
            timestamp_ns: event.timestamp_ns(),
            kind: Some(encode_event(event)),
        })
    }

    pub fn push_trade(&mut self, event: MatchEvent) -> bool {
        let MatchEvent::TradeExecuted {
            seq,
            timestamp_ns,
            taker_side,
            price,
            qty,
            ..
        } = event
        else {
            return true;
        };
        self.append(&proto::Trade {
            seq,
            timestamp_ns,
            taker_side: taker_side.encode(),
            price,
            qty,
        })
    }

    fn append(&mut self, item: &impl Message) -> bool {
        let len = self.payload.len();
        message::encode(ITEMS_TAG, item, &mut self.payload);
        let fits = len == 0 || self.payload.len() + MAX_HEADER_BYTES <= self.limit;
        if !fits {
            self.payload.truncate(len);
        }
        fits
    }

    pub fn finish(
        mut self,
        contract_id: ContractId,
        leader_term: u64,
        first_log_index: u64,
        last_log_index: u64,
    ) -> Bytes {
        let header = proto::EventBatch {
            contract_id,
            leader_term,
            first_log_index,
            last_log_index,
            events: vec![],
        };
        let encoded = header.encode(&mut self.payload);
        encoded.expect("a Vec grows on demand");
        self.payload.into()
    }
}

pub trait Wire<T>: Sized {
    fn encode(self) -> T;
    fn decode(value: T) -> Result<Self, DecodeError>;
}

macro_rules! wire_numbers {
    ($($number:ty),+) => {$(
        impl Wire<$number> for $number {
            fn encode(self) -> $number {
                self
            }

            fn decode(value: $number) -> Result<Self, DecodeError> {
                Ok(value)
            }
        }
    )+};
}

macro_rules! wire_enum {
    ($name:ident: $($variant:ident),+ $(,)?) => {
        impl Wire<i32> for $name {
            fn encode(self) -> i32 {
                match self {
                    $(Self::$variant => proto::$name::$variant.into(),)+
                }
            }

            fn decode(value: i32) -> Result<Self, DecodeError> {
                match proto::$name::try_from(value) {
                    $(Ok(proto::$name::$variant) => Ok(Self::$variant),)+
                    _ => Err(DecodeError::Unknown(stringify!($name))),
                }
            }
        }
    };
}

macro_rules! wire_events {
    ($($name:ident { $($field:ident),+ })+) => {
        fn encode_event(event: MatchEvent) -> Kind {
            match event {
                $(MatchEvent::$name { $($field,)+ .. } => Kind::$name(proto::$name {
                    $($field: Wire::encode($field),)+
                }),)+
            }
        }

        fn decode_event(
            seq: SeqId,
            contract_id: ContractId,
            timestamp_ns: u64,
            kind: Kind,
        ) -> Result<MatchEvent, DecodeError> {
            Ok(match kind {
                $(Kind::$name(e) => MatchEvent::$name {
                    seq,
                    contract_id,
                    timestamp_ns,
                    $($field: Wire::decode(e.$field)?,)+
                },)+
            })
        }
    };
}

wire_numbers!(u64, i64);
wire_enum!(Side: Bid, Ask);
wire_enum!(
    CancelReason: UserRequest, IocRemainder, SelfTradePrevention, OpenOrderLimitExceeded,
    ContractDelisted,
);
wire_enum!(
    RejectReason: InvalidPrice, InvalidQty, DuplicateOrderId, OrderNotFound, Unauthorized,
    PostOnlyWouldCross, FokInsufficientLiquidity, NoCounterpartyLiquidity, InvalidSlippage,
    NotionalTooSmall, StaleOrder, MakerLimitExceeded, OpenOrderLimitExceeded, ContractDelisted,
);
wire_events! {
    OrderAccepted { order_id, user_id, side, price, resting_qty }
    OrderRejected { order_id, user_id, reason }
    TradeExecuted {
        maker_order_id, maker_user_id, taker_order_id, taker_user_id, taker_side, price, qty,
        maker_remaining
    }
    OrderCanceled { order_id, user_id, canceled_qty, reason }
    OrderAmended { order_id, user_id, price, qty, remaining }
}
