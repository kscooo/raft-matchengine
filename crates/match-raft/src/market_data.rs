use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use futures::stream::{self, BoxStream};
use futures::{Stream, StreamExt};
use match_core::{ContractId, Depth, MatchEvent, Price, PublicMarketEvent, Side, UserId};
use parking_lot::RwLock;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tonic::service::Routes;
use tonic::{Request, Response, Status};

use crate::state_machine::MatchStateMachine;

pub mod proto {
    tonic::include_proto!("exchange.market.v1");
}

use proto::market_data_server::{MarketData, MarketDataServer};
use proto::update::Kind;
use proto::{ContractRequest, Fill, FillBatch, FillsRequest, Level, Trade, Update, UpdateBatch};

const MAX_UPDATES: usize = 4096;

pub(crate) type ServedContracts = Arc<RwLock<HashMap<ContractId, MatchStateMachine>>>;

struct Subscriber<T> {
    tx: UnboundedSender<Arc<[T]>>,
    queued: Arc<AtomicUsize>,
}

pub(crate) struct Subscribers<T>(Vec<Subscriber<T>>);

#[derive(Default)]
pub(crate) struct Feeds {
    pub updates: Subscribers<PublicMarketEvent>,
    pub fills: Subscribers<MatchEvent>,
}

impl<T> Default for Subscribers<T> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<T> Subscribers<T> {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn publish(&mut self, events: Vec<T>, limit: usize) {
        if events.is_empty() {
            return;
        }
        let events: Arc<[T]> = events.into();
        self.0.retain(|s| {
            s.queued.fetch_add(events.len(), Relaxed) < limit && s.tx.send(events.clone()).is_ok()
        });
    }

    pub fn subscribe(&mut self) -> impl Stream<Item = Arc<[T]>> + use<T> {
        let (tx, mut rx) = unbounded_channel::<Arc<[T]>>();
        let queued = Arc::new(AtomicUsize::new(0));
        self.0.retain(|s| !s.tx.is_closed());
        self.0.push(Subscriber {
            tx,
            queued: queued.clone(),
        });
        stream::poll_fn(move |cx| {
            rx.poll_recv(cx).map(|events| {
                let events = events?;
                queued.fetch_sub(events.len(), Relaxed);
                Some(events)
            })
        })
    }
}

fn side(side: Side) -> i32 {
    let side = match side {
        Side::Bid => proto::Side::Bid,
        Side::Ask => proto::Side::Ask,
    };
    side.into()
}

fn level(price: Price, qty: u128, order_count: u32) -> Level {
    Level {
        price,
        qty_low: qty as u64,
        qty_high: (qty >> 64) as u64,
        order_count,
    }
}

fn update(event: PublicMarketEvent) -> Update {
    let kind = match event {
        PublicMarketEvent::Trade {
            taker_side,
            price,
            qty,
            ..
        } => {
            let taker_side = side(taker_side);
            Kind::Trade(Trade {
                taker_side,
                price,
                qty,
            })
        }
        PublicMarketEvent::BookLevelDelta {
            side,
            price,
            total_qty,
            order_count,
            ..
        } => {
            let level = level(price, total_qty, order_count);
            match side {
                Side::Bid => Kind::Bid(level),
                Side::Ask => Kind::Ask(level),
            }
        }
    };
    Update { kind: Some(kind) }
}

fn fill(event: MatchEvent, user: Option<UserId>) -> Option<Fill> {
    let MatchEvent::TradeExecuted {
        seq,
        timestamp_ns,
        maker_order_id,
        maker_user_id,
        taker_order_id,
        taker_user_id,
        taker_side,
        price,
        qty,
        maker_remaining,
        ..
    } = event
    else {
        return None;
    };
    let wanted = user.is_none_or(|user| user == maker_user_id || user == taker_user_id);
    wanted.then(|| Fill {
        seq,
        maker_order_id,
        maker_user_id,
        taker_order_id,
        taker_user_id,
        taker_side: side(taker_side),
        price,
        qty,
        maker_remaining,
        timestamp_ns,
    })
}

fn update_batch(events: &[PublicMarketEvent]) -> Option<UpdateBatch> {
    Some(UpdateBatch {
        first_seq: events[0].seq(),
        timestamp_ns: events[0].timestamp_ns(),
        updates: events.iter().copied().map(update).collect(),
    })
}

fn fill_batch(events: &[MatchEvent], user: Option<UserId>) -> Option<FillBatch> {
    let fills = events.iter().filter_map(|&event| fill(event, user));
    let fills: Vec<_> = fills.collect();
    let last_seq = fills.last()?.seq;
    Some(FillBatch { last_seq, fills })
}

type Pushed<B> = BoxStream<'static, Result<B, Status>>;

fn push<T, B>(
    first: Option<B>,
    events: impl Stream<Item = Arc<[T]>> + Send + 'static,
    encode: impl Fn(&[T]) -> Option<B> + Send + 'static,
) -> Response<Pushed<B>>
where
    T: Send + Sync + 'static,
    B: Send + 'static,
{
    let batches = events.flat_map(move |events| {
        let batches: Vec<_> = events.chunks(MAX_UPDATES).filter_map(&encode).collect();
        stream::iter(batches)
    });
    let end = Status::aborted("subscription ended, subscribe again");
    let batches = stream::iter(first).chain(batches).map(Ok);
    Response::new(batches.chain(stream::iter([Err(end)])).boxed())
}

fn on_leader() -> Status {
    Status::unavailable("the leader does not serve market data, use another node")
}

struct MarketDataService(ServedContracts);

impl MarketDataService {
    fn contract(&self, id: ContractId) -> Result<MatchStateMachine, Status> {
        let sm = self.0.read().get(&id).cloned();
        sm.ok_or_else(|| Status::not_found(format!("contract {id} not served here")))
    }
}

#[tonic::async_trait]
impl MarketData for MarketDataService {
    type SubscribeStream = Pushed<UpdateBatch>;
    type SubscribeFillsStream = Pushed<FillBatch>;

    async fn get_depth(
        &self,
        request: Request<ContractRequest>,
    ) -> Result<Response<proto::Depth>, Status> {
        let id = request.into_inner().contract_id;
        let sm = self.contract(id)?;
        if sm.leads() {
            return Err(on_leader());
        }
        let Depth {
            seq,
            timestamp_ns,
            bids,
            asks,
        } = sm.depth(id).expect("served contract");
        let [bids, asks] = [bids, asks].map(|side| {
            let levels = side.into_iter();
            levels.map(|(price, qty, n)| level(price, qty, n)).collect()
        });
        Ok(Response::new(proto::Depth {
            seq,
            timestamp_ns,
            bids,
            asks,
        }))
    }

    async fn subscribe(
        &self,
        request: Request<ContractRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let id = request.into_inner().contract_id;
        let opened = (self.contract(id)?).subscribe(id, |feeds, _| feeds.updates.subscribe());
        Ok(push(None, opened.ok_or_else(on_leader)?, update_batch))
    }

    async fn subscribe_fills(
        &self,
        request: Request<FillsRequest>,
    ) -> Result<Response<Self::SubscribeFillsStream>, Status> {
        let FillsRequest {
            contract_id,
            user_id,
        } = request.into_inner();
        let sm = self.contract(contract_id)?;
        let opened = sm.subscribe(contract_id, |feeds, book| {
            (book.next_seq - 1, feeds.fills.subscribe())
        });
        let (last_seq, events) = opened.ok_or_else(on_leader)?;
        let fills = vec![];
        let start = FillBatch { last_seq, fills };
        Ok(push(Some(start), events, move |events| {
            fill_batch(events, user_id)
        }))
    }
}

pub(crate) fn market_data_service(contracts: ServedContracts) -> Routes {
    Routes::new(MarketDataServer::new(MarketDataService(contracts)))
}
