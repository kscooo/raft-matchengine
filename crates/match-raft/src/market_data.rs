use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use futures::stream::{self, BoxStream};
use futures::{Stream, StreamExt};
use match_api::Wire;
use match_api::proto::market_data_server::{MarketData, MarketDataServer};
use match_api::proto::{ContractRequest, Depth, FillBatch, Update, UpdateBatch};
use match_core::{BookUpdate, ContractId, MatchEvent};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tonic::service::Routes;
use tonic::{Request, Response, Status};

use crate::config::Contracts;
use crate::state_machine::MatchStateMachine;

const MAX_UPDATES: usize = 4096;

struct Subscriber<T> {
    tx: UnboundedSender<Arc<[T]>>,
    queued: Arc<AtomicUsize>,
}

pub(crate) struct Subscribers<T>(Vec<Subscriber<T>>);

#[derive(Default)]
pub(crate) struct Feeds {
    pub updates: Subscribers<BookUpdate>,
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

    pub fn publish(&mut self, items: Vec<T>, limit: usize) {
        if items.is_empty() {
            return;
        }
        let items: Arc<[T]> = items.into();
        self.0.retain(|s| {
            s.queued.fetch_add(items.len(), Relaxed) < limit && s.tx.send(items.clone()).is_ok()
        });
    }

    fn subscribe(&mut self) -> impl Stream<Item = Arc<[T]>> + use<T> {
        let (tx, mut rx) = unbounded_channel::<Arc<[T]>>();
        let queued = Arc::new(AtomicUsize::new(0));
        self.0.retain(|s| !s.tx.is_closed());
        self.0.push(Subscriber {
            tx,
            queued: queued.clone(),
        });
        let items = stream::poll_fn(move |cx| rx.poll_recv(cx));
        items.inspect(move |items| {
            queued.fetch_sub(items.len(), Relaxed);
        })
    }
}

fn update_batch(updates: &[BookUpdate]) -> UpdateBatch {
    let updates_of = |u: &BookUpdate| Update {
        kind: u.kind.encode(),
    };
    UpdateBatch {
        first_seq: updates[0].seq,
        timestamp_ns: updates[0].timestamp_ns,
        updates: updates.iter().map(updates_of).collect(),
    }
}

fn fill_batch(fills: &[MatchEvent]) -> FillBatch {
    FillBatch {
        last_seq: fills[fills.len() - 1].seq,
        fills: fills.to_vec().encode(),
    }
}

type Pushed<B> = BoxStream<'static, Result<B, Status>>;

fn push<T: Send + Sync + 'static, B: Send + 'static>(
    first: Option<B>,
    items: impl Stream<Item = Arc<[T]>> + Send + 'static,
    encode: fn(&[T]) -> B,
) -> Response<Pushed<B>> {
    let batches = items.flat_map(move |items| {
        let batches: Vec<_> = items.chunks(MAX_UPDATES).map(encode).collect();
        stream::iter(batches)
    });
    let end = Status::aborted("subscription ended, subscribe again");
    let batches = stream::iter(first).chain(batches).map(Ok);
    Response::new(batches.chain(stream::iter([Err(end)])).boxed())
}

fn on_leader() -> Status {
    Status::unavailable("the leader does not serve market data, use another node")
}

struct MarketDataService(Contracts);

impl MarketDataService {
    fn contract(&self, id: ContractId) -> Result<MatchStateMachine, Status> {
        let sm = self.0.read().get(&id).map(|c| c.sm.clone());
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
    ) -> Result<Response<Depth>, Status> {
        let id = request.into_inner().contract_id;
        let depth = (self.contract(id)?).follow(id, |_, book| book.depth());
        Ok(Response::new(depth.ok_or_else(on_leader)?.encode()))
    }

    async fn subscribe(
        &self,
        request: Request<ContractRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let id = request.into_inner().contract_id;
        let updates = (self.contract(id)?).follow(id, |feeds, _| feeds.updates.subscribe());
        Ok(push(None, updates.ok_or_else(on_leader)?, update_batch))
    }

    async fn subscribe_fills(
        &self,
        request: Request<ContractRequest>,
    ) -> Result<Response<Self::SubscribeFillsStream>, Status> {
        let id = request.into_inner().contract_id;
        let opened = (self.contract(id)?).follow(id, |feeds, book| {
            (book.state.next_seq - 1, feeds.fills.subscribe())
        });
        let (last_seq, fills) = opened.ok_or_else(on_leader)?;
        let start = FillBatch {
            last_seq,
            fills: vec![],
        };
        Ok(push(Some(start), fills, fill_batch))
    }
}

pub(crate) fn market_data_service(contracts: Contracts) -> Routes {
    Routes::new(MarketDataServer::new(MarketDataService(contracts)))
}
