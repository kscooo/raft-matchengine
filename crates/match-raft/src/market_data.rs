use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use futures::stream::{self, BoxStream};
use futures::{Stream, StreamExt};
use match_core::{ContractId, Depth, Price, PublicMarketEvent, Side};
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
use proto::{ContractRequest, Level, Trade, Update, UpdateBatch};

const MAX_UPDATES: usize = 4096;

pub(crate) type ServedContracts = Arc<RwLock<HashMap<ContractId, MatchStateMachine>>>;

pub(crate) type Events = Arc<[PublicMarketEvent]>;

struct Subscriber {
    tx: UnboundedSender<Events>,
    queued: Arc<AtomicUsize>,
}

#[derive(Default)]
pub(crate) struct Subscribers(Vec<Subscriber>);

impl Subscribers {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn publish(&mut self, events: Vec<PublicMarketEvent>, limit: usize) {
        let events = Events::from(events);
        self.0.retain(|s| {
            s.queued.fetch_add(events.len(), Relaxed) < limit && s.tx.send(events.clone()).is_ok()
        });
    }

    pub fn subscribe(&mut self) -> impl Stream<Item = Events> + use<> {
        let (tx, mut rx) = unbounded_channel::<Events>();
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
            let taker_side = match taker_side {
                Side::Bid => proto::Side::Bid,
                Side::Ask => proto::Side::Ask,
            };
            Kind::Trade(Trade {
                taker_side: taker_side.into(),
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

fn batches(events: Events) -> impl Iterator<Item = UpdateBatch> {
    (0..events.len()).step_by(MAX_UPDATES).map(move |start| {
        let part = &events[start..events.len().min(start + MAX_UPDATES)];
        UpdateBatch {
            first_seq: part[0].seq(),
            updates: part.iter().copied().map(update).collect(),
        }
    })
}

fn on_leader() -> Status {
    Status::unavailable("the leader does not serve market data, use another node")
}

struct MarketDataService(ServedContracts);

impl MarketDataService {
    fn contract(
        &self,
        request: Request<ContractRequest>,
    ) -> Result<(MatchStateMachine, ContractId), Status> {
        let id = request.into_inner().contract_id;
        let sm = self.0.read().get(&id).cloned();
        let sm = sm.ok_or_else(|| Status::not_found(format!("contract {id} not served here")))?;
        Ok((sm, id))
    }
}

#[tonic::async_trait]
impl MarketData for MarketDataService {
    type SubscribeStream = BoxStream<'static, Result<UpdateBatch, Status>>;

    async fn get_depth(
        &self,
        request: Request<ContractRequest>,
    ) -> Result<Response<proto::Depth>, Status> {
        let (sm, id) = self.contract(request)?;
        if sm.leads() {
            return Err(on_leader());
        }
        let Depth { seq, bids, asks } = sm.depth(id).expect("served contract");
        let [bids, asks] = [bids, asks].map(|side| {
            let levels = side.into_iter();
            levels.map(|(price, qty, n)| level(price, qty, n)).collect()
        });
        Ok(Response::new(proto::Depth { seq, bids, asks }))
    }

    async fn subscribe(
        &self,
        request: Request<ContractRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let (sm, id) = self.contract(request)?;
        let updates = sm.subscribe(id).ok_or_else(on_leader)?;
        let updates = updates.flat_map(|events| stream::iter(batches(events).map(Ok)));
        let end = Status::aborted("subscription ended, subscribe again and pull the full book");
        let updates = updates.chain(stream::iter([Err(end)]));
        Ok(Response::new(updates.boxed()))
    }
}

pub(crate) fn market_data_service(contracts: ServedContracts) -> Routes {
    Routes::new(MarketDataServer::new(MarketDataService(contracts)))
}
