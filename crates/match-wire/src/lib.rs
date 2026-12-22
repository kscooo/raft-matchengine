use bytes::Bytes;
use match_core::{CancelReason, ContractId, MatchEvent, RejectReason, SeqId, Side};
use prost::Message;
use prost::encoding::encoded_len_varint;
use thiserror::Error;

mod proto {
    include!(concat!(env!("OUT_DIR"), "/exchange.events.v1.rs"));
}
use proto::event::Kind;

const MAX_HEADER_BYTES: usize = 50;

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
    pub first_seq: SeqId,
    pub leader_term: u64,
    pub first_log_index: u64,
    pub last_log_index: u64,
    pub events: Vec<MatchEvent>,
}

impl EventBatch {
    pub fn decode(payload: &[u8]) -> Result<Self, DecodeError> {
        let batch = proto::EventBatch::decode(payload)?;
        let events = (batch.first_seq..).zip(batch.events);
        let events = events.map(|(seq, event)| {
            let kind = event.kind.ok_or(DecodeError::Unknown("event"))?;
            decode_event(seq, batch.contract_id, kind)
        });
        Ok(Self {
            contract_id: batch.contract_id,
            first_seq: batch.first_seq,
            leader_term: batch.leader_term,
            first_log_index: batch.first_log_index,
            last_log_index: batch.last_log_index,
            events: events.collect::<Result<_, _>>()?,
        })
    }
}

pub struct BatchEncoder {
    events: Vec<proto::Event>,
    bytes: usize,
    limit: usize,
}

impl BatchEncoder {
    pub fn new(limit: usize) -> Self {
        Self {
            events: Vec::new(),
            bytes: MAX_HEADER_BYTES,
            limit,
        }
    }

    pub fn push(&mut self, event: &MatchEvent) -> bool {
        let kind = Some(encode_event(*event));
        let event = proto::Event { kind };
        let len = event.encoded_len();
        let bytes = self.bytes + 1 + encoded_len_varint(len as u64) + len;
        if bytes > self.limit && !self.events.is_empty() {
            return false;
        }
        self.bytes = bytes;
        self.events.push(event);
        true
    }

    pub fn finish(
        self,
        contract_id: ContractId,
        first_seq: SeqId,
        leader_term: u64,
        first_log_index: u64,
        last_log_index: u64,
    ) -> Bytes {
        let batch = proto::EventBatch {
            contract_id,
            first_seq,
            leader_term,
            first_log_index,
            last_log_index,
            events: self.events,
        };
        batch.encode_to_vec().into()
    }
}

trait Wire<T>: Sized {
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
                MatchEvent::BookLevelDelta { side, price, total_qty, order_count, .. } => {
                    Kind::BookLevelDelta(proto::BookLevelDelta {
                        side: Wire::encode(side),
                        price,
                        total_qty_low: total_qty as u64,
                        total_qty_high: (total_qty >> 64) as u64,
                        order_count,
                    })
                }
            }
        }

        fn decode_event(
            seq: SeqId,
            contract_id: ContractId,
            kind: Kind,
        ) -> Result<MatchEvent, DecodeError> {
            Ok(match kind {
                $(Kind::$name(e) => MatchEvent::$name {
                    seq,
                    contract_id,
                    $($field: Wire::decode(e.$field)?,)+
                },)+
                Kind::BookLevelDelta(e) => MatchEvent::BookLevelDelta {
                    seq,
                    contract_id,
                    side: Wire::decode(e.side)?,
                    price: e.price,
                    total_qty: u128::from(e.total_qty_high) << 64 | u128::from(e.total_qty_low),
                    order_count: e.order_count,
                },
            })
        }
    };
}

wire_numbers!(u64, i64);
wire_enum!(Side: Bid, Ask);
wire_enum!(CancelReason: UserRequest, IocRemainder, SelfTradePrevention, OpenOrderLimitExceeded);
wire_enum!(
    RejectReason: InvalidPrice, InvalidQty, DuplicateOrderId, OrderNotFound, UnauthorizedCancel,
    PostOnlyWouldCross, FokInsufficientLiquidity, NoCounterpartyLiquidity, InvalidSlippage,
    NotionalTooSmall, StaleOrder, MakerLimitExceeded, OpenOrderLimitExceeded,
);
wire_events! {
    OrderAccepted { order_id, user_id, side, price, resting_qty }
    OrderRejected { order_id, user_id, reason }
    TradeExecuted {
        maker_order_id, maker_user_id, taker_order_id, taker_user_id, taker_side, price, qty,
        maker_remaining
    }
    OrderCanceled { order_id, user_id, canceled_qty, reason }
}
