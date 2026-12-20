mod store;

use std::hash::{BuildHasher, RandomState};
use std::path::Path;
use std::sync::Arc;

use match_core::{
    ContractId, MatchCommand, OrderId, Price, Qty, RaftResponse, RejectReason, Side, TimeInForce,
    UserId,
};
use match_raft::{BatcherError, CommandBatcher};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{Mutex, Semaphore};

pub const MAX_COUNTER: u64 = (1 << 48) - 1;

pub fn order_id(shard_id: u16, counter: u64) -> Result<OrderId, GatewayError> {
    if !(1..=MAX_COUNTER).contains(&counter) {
        return Err(GatewayError::Exhausted(shard_id));
    }
    Ok((u64::from(shard_id) << 48) | counter)
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub enum OrderKind {
    Limit {
        price: Price,
        tif: TimeInForce,
    },
    Market {
        slippage_bps: u32,
        price_limit: Option<Price>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct NewOrder {
    pub user_id: UserId,
    pub client_order_id: Option<String>,
    pub side: Side,
    pub qty: Qty,
    pub kind: OrderKind,
}

impl NewOrder {
    fn command(&self, id: OrderId, timestamp_ns: u64) -> MatchCommand {
        let (user_id, side, qty) = (self.user_id, self.side, self.qty);
        match self.kind {
            OrderKind::Limit { price, tif } => MatchCommand::PlaceLimit {
                order_id: id,
                user_id,
                side,
                price,
                qty,
                tif,
                timestamp_ns,
            },
            OrderKind::Market {
                slippage_bps,
                price_limit,
            } => MatchCommand::PlaceMarket {
                order_id: id,
                user_id,
                side,
                qty,
                slippage_bps,
                price_limit,
                timestamp_ns,
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderStatus {
    pub order_id: OrderId,
    pub timestamp_ns: u64,
    pub response: Option<RaftResponse>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderReceipt {
    pub order_id: OrderId,
    pub response: RaftResponse,
}

#[derive(Debug, Error)]
pub enum GatewayError {
    #[error("invalid client order ID")]
    InvalidClientOrderId,
    #[error("client order ID already used for a different request")]
    Conflict,
    #[error("order counter exhausted for shard {0}")]
    Exhausted(u16),
    #[error("order store unavailable: {0}")]
    Storage(String),
    #[error("order store stopped")]
    Closed,
    #[error("order {order_id} submission failed: {source}")]
    Submission {
        order_id: OrderId,
        source: BatcherError,
    },
    #[error("original outcome unknown for order {0}, reconcile before retrying")]
    OutcomeUnknown(OrderId),
}

#[derive(Debug, Clone, Hash, Eq, PartialEq)]
struct Key {
    contract_id: ContractId,
    user_id: UserId,
    client_order_id: String,
}

impl Key {
    fn new(contract_id: ContractId, user_id: UserId, value: &str) -> Result<Self, GatewayError> {
        if !(1..=36).contains(&value.len())
            || !value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_./:".contains(&b))
        {
            return Err(GatewayError::InvalidClientOrderId);
        }
        Ok(Self {
            contract_id,
            user_id,
            client_order_id: value.to_owned(),
        })
    }
}

struct Inner {
    store: store::Store,
    inflight: Arc<Semaphore>,
    locks: Vec<Mutex<()>>,
    hash: RandomState,
}

#[derive(Clone)]
pub struct Gateway(Arc<Inner>);

impl Gateway {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, GatewayError> {
        Ok(Self(Arc::new(Inner {
            store: store::Store::open(path.as_ref())?,
            inflight: Arc::new(Semaphore::new(8192)),
            locks: (0..4096).map(|_| Mutex::new(())).collect(),
            hash: RandomState::new(),
        })))
    }

    pub fn shard(&self, shard_id: u16) -> OrderShard {
        OrderShard {
            inner: self.0.clone(),
            shard_id,
        }
    }

    pub async fn lookup(
        &self,
        contract_id: ContractId,
        user_id: UserId,
        client_order_id: &str,
    ) -> Result<Option<OrderStatus>, GatewayError> {
        let key = Key::new(contract_id, user_id, client_order_id)?;
        self.0.store.run(store::Action::Lookup(key)).await
    }
}

#[derive(Clone)]
pub struct OrderShard {
    inner: Arc<Inner>,
    shard_id: u16,
}

impl OrderShard {
    pub async fn place(
        &self,
        batcher: &CommandBatcher,
        order: NewOrder,
    ) -> Result<OrderReceipt, GatewayError> {
        let key = order
            .client_order_id
            .as_deref()
            .map(|value| Key::new(batcher.contract_id(), order.user_id, value))
            .transpose()?;
        let permit = self
            .inner
            .inflight
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| GatewayError::Closed)?;
        let shard = self.clone();
        let target = batcher.clone();
        tokio::spawn(async move {
            let _permit = permit;
            shard.process(target, order, key).await
        })
        .await
        .map_err(|_| GatewayError::Closed)?
    }

    async fn process(
        &self,
        target: CommandBatcher,
        order: NewOrder,
        key: Option<Key>,
    ) -> Result<OrderReceipt, GatewayError> {
        let inner = &self.inner;
        let _guard = if let Some(k) = &key {
            let idx = inner.hash.hash_one(k) as usize % inner.locks.len();
            Some(inner.locks[idx].lock().await)
        } else {
            None
        };
        let status = inner
            .store
            .run(store::Action::Prepare(
                self.shard_id,
                key.clone(),
                order.clone(),
            ))
            .await?
            .ok_or(GatewayError::Closed)?;
        let order_id = status.order_id;
        if let Some(response) = status.response {
            return Ok(OrderReceipt { order_id, response });
        }
        let command = order.command(order_id, status.timestamp_ns);
        let response = target
            .submit(command)
            .await
            .map_err(|source| GatewayError::Submission { order_id, source })?;
        if matches!(
            response.rejection,
            Some(RejectReason::DuplicateOrderId | RejectReason::StaleOrder)
        ) {
            if let Some(k) = key
                && let Some(saved) = inner
                    .store
                    .run(store::Action::Lookup(k))
                    .await?
                    .and_then(|v| v.response)
            {
                return Ok(OrderReceipt {
                    order_id,
                    response: saved,
                });
            }
            return Err(GatewayError::OutcomeUnknown(order_id));
        }
        if let Some(k) = key {
            inner
                .store
                .run(store::Action::Finish(
                    k,
                    OrderStatus {
                        response: Some(response),
                        ..status
                    },
                ))
                .await?;
        }
        Ok(OrderReceipt { order_id, response })
    }
}
