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
        let events = (batch.first_seq..)
            .zip(batch.events)
            .map(|(seq, event)| decode_event(seq, batch.contract_id, event))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            contract_id: batch.contract_id,
            first_seq: batch.first_seq,
            leader_term: batch.leader_term,
            first_log_index: batch.first_log_index,
            last_log_index: batch.last_log_index,
            events,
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
        let event = encode_event(event);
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
        proto::EventBatch {
            contract_id,
            first_seq,
            leader_term,
            first_log_index,
            last_log_index,
            events: self.events,
        }
        .encode_to_vec()
        .into()
    }
}

macro_rules! wire_enum {
    ($encode:ident, $decode:ident, $name:ident, $($variant:ident),+ $(,)?) => {
        fn $encode(value: $name) -> i32 {
            match value {
                $($name::$variant => proto::$name::$variant.into(),)+
            }
        }

        fn $decode(value: i32) -> Result<$name, DecodeError> {
            match proto::$name::try_from(value) {
                $(Ok(proto::$name::$variant) => Ok($name::$variant),)+
                _ => Err(DecodeError::Unknown(stringify!($name))),
            }
        }
    };
}

wire_enum!(encode_side, decode_side, Side, Bid, Ask);
wire_enum!(
    encode_reject,
    decode_reject,
    RejectReason,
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
);
wire_enum!(
    encode_cancel,
    decode_cancel,
    CancelReason,
    UserRequest,
    IocRemainder,
    SelfTradePrevention,
    OpenOrderLimitExceeded,
);

fn encode_event(event: &MatchEvent) -> proto::Event {
    let kind = match *event {
        MatchEvent::OrderAccepted {
            order_id,
            user_id,
            side,
            price,
            resting_qty,
            ..
        } => Kind::OrderAccepted(proto::OrderAccepted {
            order_id,
            user_id,
            side: encode_side(side),
            price,
            resting_qty,
        }),
        MatchEvent::OrderRejected {
            order_id,
            user_id,
            reason,
            ..
        } => Kind::OrderRejected(proto::OrderRejected {
            order_id,
            user_id,
            reason: encode_reject(reason),
        }),
        MatchEvent::TradeExecuted {
            maker_order_id,
            maker_user_id,
            taker_order_id,
            taker_user_id,
            taker_side,
            price,
            qty,
            maker_remaining,
            ..
        } => Kind::TradeExecuted(proto::TradeExecuted {
            maker_order_id,
            maker_user_id,
            taker_order_id,
            taker_user_id,
            taker_side: encode_side(taker_side),
            price,
            qty,
            maker_remaining,
        }),
        MatchEvent::OrderCanceled {
            order_id,
            user_id,
            canceled_qty,
            reason,
            ..
        } => Kind::OrderCanceled(proto::OrderCanceled {
            order_id,
            user_id,
            canceled_qty,
            reason: encode_cancel(reason),
        }),
        MatchEvent::BookLevelDelta {
            side,
            price,
            total_qty,
            order_count,
            ..
        } => Kind::BookLevelDelta(proto::BookLevelDelta {
            side: encode_side(side),
            price,
            total_qty_low: total_qty as u64,
            total_qty_high: (total_qty >> 64) as u64,
            order_count,
        }),
    };
    proto::Event { kind: Some(kind) }
}

fn decode_event(
    seq: SeqId,
    contract_id: ContractId,
    event: proto::Event,
) -> Result<MatchEvent, DecodeError> {
    Ok(match event.kind.ok_or(DecodeError::Unknown("event"))? {
        Kind::OrderAccepted(e) => MatchEvent::OrderAccepted {
            seq,
            contract_id,
            order_id: e.order_id,
            user_id: e.user_id,
            side: decode_side(e.side)?,
            price: e.price,
            resting_qty: e.resting_qty,
        },
        Kind::OrderRejected(e) => MatchEvent::OrderRejected {
            seq,
            contract_id,
            order_id: e.order_id,
            user_id: e.user_id,
            reason: decode_reject(e.reason)?,
        },
        Kind::TradeExecuted(e) => MatchEvent::TradeExecuted {
            seq,
            contract_id,
            maker_order_id: e.maker_order_id,
            maker_user_id: e.maker_user_id,
            taker_order_id: e.taker_order_id,
            taker_user_id: e.taker_user_id,
            taker_side: decode_side(e.taker_side)?,
            price: e.price,
            qty: e.qty,
            maker_remaining: e.maker_remaining,
        },
        Kind::OrderCanceled(e) => MatchEvent::OrderCanceled {
            seq,
            contract_id,
            order_id: e.order_id,
            user_id: e.user_id,
            canceled_qty: e.canceled_qty,
            reason: decode_cancel(e.reason)?,
        },
        Kind::BookLevelDelta(e) => MatchEvent::BookLevelDelta {
            seq,
            contract_id,
            side: decode_side(e.side)?,
            price: e.price,
            total_qty: u128::from(e.total_qty_high) << 64 | u128::from(e.total_qty_low),
            order_count: e.order_count,
        },
    })
}
