//! Pure synchronous, deterministic, zero-allocation hot-path matching engine core.

pub mod book;
pub mod pool;
pub mod snapshot;
pub mod types;

pub use book::{OrderBook, PriceLevel};
pub use pool::{OrderNode, OrderPool};
pub use snapshot::{OrderBookSnapshot, SnapshotOrder};
pub use types::{
    INVALID_SLOT, MarketId, MatchCommand, MatchEvent, OrderId, Price, PublicMarketEvent, Qty,
    RaftPayload, RaftResponse, RejectReason, SeqId, Side, SlotIdx, TimeInForce, UserId,
};
