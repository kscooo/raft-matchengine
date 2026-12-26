use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::future::ready;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::stream::{self, BoxStream, FuturesUnordered};
use futures::{FutureExt, StreamExt};
use match_core::{ContractRules, MatchCommand, RaftPayload, RaftResponse, Side, TimeInForce};
use match_events::Wire;
use openraft::errors::{ClientWriteError, ForwardToLeader, RaftError};
use parking_lot::Mutex;
use tokio::sync::mpsc::{
    OwnedPermit, Sender, UnboundedReceiver, UnboundedSender, channel, unbounded_channel,
};
use tokio::time::timeout;
use tonic::transport::Channel;
use tonic::{Request, Response, Status, Streaming};

use crate::batcher::BatcherError;
use crate::config::{GroupId, NodeId, TypeConfig};
use crate::directory::{Directory, ServedGroup};
use crate::network::{GrpcRouter, Lane};

pub mod proto {
    tonic::include_proto!("exchange.order.v1");
}

use proto::order_entry_client::OrderEntryClient;
use proto::order_entry_server::OrderEntry;
use proto::order_reply::Result as Outcome;
use proto::order_request::Command;
use proto::{
    ContractReply, DelistContractRequest, Executed, Failure, ListContractRequest, OrderReply,
    OrderRequest,
};

const MAX_IN_FLIGHT: usize = 8192;
const LISTING_TIMEOUT: Duration = Duration::from_secs(5);

type Reply = Result<OrderReply, Status>;
type Client = OrderEntryClient<Channel>;

impl From<BatcherError> for Failure {
    fn from(error: BatcherError) -> Self {
        match error {
            BatcherError::InvalidContract => Self::ContractNotListed,
            BatcherError::FutureTimestamp => Self::FutureTimestamp,
            BatcherError::Busy => Self::Busy,
            BatcherError::QueueTimeout => Self::QueueTimeout,
            BatcherError::DownstreamLagging => Self::DownstreamLagging,
            BatcherError::Closed | BatcherError::NotLeader => Self::NoLeader,
            BatcherError::Raft(_) => Self::OutcomeUnknown,
        }
    }
}

fn reply(request_id: u64, result: Result<RaftResponse, Failure>) -> OrderReply {
    let result = match result {
        Ok(r) => Outcome::Executed(Executed {
            log_index: r.applied_log_index,
            last_seq: r.last_seq,
            trades: r.trades_executed,
            reject_reason: r.rejection.map_or(0, Wire::encode),
        }),
        Err(failure) => Outcome::Failed(failure.into()),
    };
    OrderReply {
        request_id,
        result: Some(result),
    }
}

fn command(request: &OrderRequest) -> Option<MatchCommand> {
    let side = |side| Side::decode(side).ok();
    Some(match request.command? {
        Command::PlaceLimit(o) => MatchCommand::PlaceLimit {
            order_id: o.order_id,
            user_id: o.user_id,
            side: side(o.side)?,
            price: o.price,
            qty: o.qty,
            tif: match o.time_in_force() {
                proto::TimeInForce::Gtc => TimeInForce::Gtc,
                proto::TimeInForce::Ioc => TimeInForce::Ioc,
                proto::TimeInForce::Fok => TimeInForce::Fok,
                proto::TimeInForce::PostOnly => TimeInForce::PostOnly,
                proto::TimeInForce::Unspecified => return None,
            },
            timestamp_ns: o.timestamp_ns,
        },
        Command::PlaceMarket(o) => MatchCommand::PlaceMarket {
            order_id: o.order_id,
            user_id: o.user_id,
            side: side(o.side)?,
            qty: o.qty,
            slippage_bps: o.slippage_bps,
            price_limit: o.price_limit,
            timestamp_ns: o.timestamp_ns,
        },
        Command::Cancel(o) => MatchCommand::CancelOrder {
            order_id: o.order_id,
            user_id: o.user_id,
        },
        Command::Amend(o) => MatchCommand::AmendOrder {
            order_id: o.order_id,
            user_id: o.user_id,
            price: o.price,
            qty: o.qty,
        },
    })
}

impl From<MatchCommand> for Command {
    fn from(command: MatchCommand) -> Self {
        match command {
            MatchCommand::PlaceLimit {
                order_id,
                user_id,
                side,
                price,
                qty,
                tif,
                timestamp_ns,
            } => Self::PlaceLimit(proto::PlaceLimit {
                order_id,
                user_id,
                side: side.encode(),
                price,
                qty,
                time_in_force: match tif {
                    TimeInForce::Gtc => proto::TimeInForce::Gtc,
                    TimeInForce::Ioc => proto::TimeInForce::Ioc,
                    TimeInForce::Fok => proto::TimeInForce::Fok,
                    TimeInForce::PostOnly => proto::TimeInForce::PostOnly,
                }
                .into(),
                timestamp_ns,
            }),
            MatchCommand::PlaceMarket {
                order_id,
                user_id,
                side,
                qty,
                slippage_bps,
                price_limit,
                timestamp_ns,
            } => Self::PlaceMarket(proto::PlaceMarket {
                order_id,
                user_id,
                side: side.encode(),
                qty,
                slippage_bps,
                price_limit,
                timestamp_ns,
            }),
            MatchCommand::CancelOrder { order_id, user_id } => {
                Self::Cancel(proto::Cancel { order_id, user_id })
            }
            MatchCommand::AmendOrder {
                order_id,
                user_id,
                price,
                qty,
            } => Self::Amend(proto::Amend {
                order_id,
                user_id,
                price,
                qty,
            }),
        }
    }
}

impl From<ContractRules> for proto::ContractRules {
    fn from(rules: ContractRules) -> Self {
        Self {
            tick_size: rules.tick_size,
            qty_step: rules.qty_step,
            min_qty: rules.min_qty,
            max_limit_qty: rules.max_limit_qty,
            max_market_qty: rules.max_market_qty,
            min_notional_low: rules.min_notional as u64,
            min_notional_high: (rules.min_notional >> 64) as u64,
            max_slippage_bps: rules.max_slippage_bps,
            max_fok_makers: rules.max_fok_makers,
            max_open_orders_per_user: rules.max_open_orders_per_user,
            max_open_orders_by_user: rules.max_open_orders_by_user.into_iter().collect(),
        }
    }
}

fn rules(rules: proto::ContractRules) -> Option<ContractRules> {
    let rules = ContractRules {
        tick_size: rules.tick_size,
        qty_step: rules.qty_step,
        min_qty: rules.min_qty,
        max_limit_qty: rules.max_limit_qty,
        max_market_qty: rules.max_market_qty,
        min_notional: u128::from(rules.min_notional_high) << 64
            | u128::from(rules.min_notional_low),
        max_slippage_bps: rules.max_slippage_bps,
        max_fok_makers: rules.max_fok_makers,
        max_open_orders_per_user: rules.max_open_orders_per_user,
        max_open_orders_by_user: rules.max_open_orders_by_user.into_iter().collect(),
    };
    rules.valid().then_some(rules)
}

struct Slot {
    request_id: u64,
    permit: OwnedPermit<Reply>,
}

impl Slot {
    fn reply(self, result: Result<RaftResponse, Failure>) {
        self.permit.send(Ok(reply(self.request_id, result)));
    }
}

struct Waiting {
    slot: Slot,
    sent: bool,
}

struct Link {
    requests: UnboundedSender<OrderRequest>,
    waiting: Arc<Mutex<Option<HashMap<u64, Waiting>>>>,
}

impl Link {
    fn open(client: Client) -> Self {
        let (requests, queued) = unbounded_channel();
        let link = Self {
            requests,
            waiting: Arc::new(Mutex::new(Some(HashMap::new()))),
        };
        tokio::spawn(forward(client, queued, link.waiting.clone()));
        link
    }

    fn send(&self, request: OrderRequest, slot: Slot) -> Result<(), Slot> {
        let mut waiting = self.waiting.lock();
        let Some(waiting) = &mut *waiting else {
            return Err(slot);
        };
        match waiting.entry(request.request_id) {
            Entry::Occupied(_) => slot.reply(Err(Failure::InvalidRequest)),
            Entry::Vacant(_) if self.requests.send(request).is_err() => return Err(slot),
            Entry::Vacant(entry) => {
                entry.insert(Waiting { slot, sent: false });
            }
        }
        Ok(())
    }
}

async fn forward(
    mut client: Client,
    mut queued: UnboundedReceiver<OrderRequest>,
    waiting: Arc<Mutex<Option<HashMap<u64, Waiting>>>>,
) {
    let sending = waiting.clone();
    let requests = stream::poll_fn(move |cx| queued.poll_recv(cx));
    let requests = requests.take_while(move |r| {
        let mut waiting = sending.lock();
        let request = waiting.as_mut().and_then(|w| w.get_mut(&r.request_id));
        ready(request.map(|request| request.sent = true).is_some())
    });
    if let Ok(answers) = client.submit(requests).await {
        let mut answers = answers.into_inner();
        while let Ok(Some(answer)) = answers.message().await {
            let request = waiting
                .lock()
                .as_mut()
                .and_then(|w| w.remove(&answer.request_id));
            if let Some(request) = request {
                request.slot.permit.send(Ok(answer));
            }
        }
    }
    let unanswered = waiting.lock().take();
    for request in unanswered.into_iter().flat_map(HashMap::into_values) {
        request.slot.reply(Err(match request.sent {
            true => Failure::OutcomeUnknown,
            false => Failure::NoLeader,
        }));
    }
}

enum Leader<T> {
    Here(T),
    There(NodeId, Client),
}

#[derive(Clone)]
pub(crate) struct OrderEntryService {
    pub directory: Directory,
    pub router: Option<GrpcRouter>,
}

impl OrderEntryService {
    fn remote<T>(&self, leader: ForwardToLeader<TypeConfig>) -> Option<Leader<T>> {
        let id = leader.leader_id?;
        let channel = self.router.as_ref()?.channel(id, Lane::Orders).ok()?;
        Some(Leader::There(id, Client::new(channel)))
    }

    async fn serve(self, mut requests: Streaming<OrderRequest>, replies: Sender<Reply>) {
        let mut links = HashMap::<NodeId, Link>::new();
        let mut running = FuturesUnordered::new();
        let mut free = None;
        loop {
            tokio::select! {
                reserved = async { replies.clone().reserve_owned().await }, if free.is_none() => {
                    let Ok(permit) = reserved else {
                        return;
                    };
                    free = Some(permit);
                }
                request = requests.message(), if free.is_some() => {
                    let (Ok(Some(request)), Some(permit)) = (request, free.take()) else {
                        break;
                    };
                    let request_id = request.request_id;
                    let slot = Slot { request_id, permit };
                    match self.enqueue(&request) {
                        Ok(Leader::Here(result)) => running.push(result.map(|result| {
                            slot.reply(result.map_err(Failure::from));
                        })),
                        Ok(Leader::There(id, client)) => {
                            let open = || Link::open(client.clone());
                            let link = links.entry(id).or_insert_with(open);
                            if let Err(slot) = link.send(request, slot) {
                                *link = open();
                                if let Err(slot) = link.send(request, slot) {
                                    slot.reply(Err(Failure::NoLeader));
                                }
                            }
                        }
                        Err(failure) => slot.reply(Err(failure)),
                    }
                }
                Some(()) = running.next() => {}
            }
        }
        drop(links);
        while running.next().await.is_some() {}
    }

    fn enqueue(
        &self,
        request: &OrderRequest,
    ) -> Result<Leader<impl Future<Output = Result<RaftResponse, BatcherError>> + use<>>, Failure>
    {
        let contract_id = request.contract_id;
        let group_id = {
            let contracts = self.directory.contracts.read();
            let served = contracts.get(&contract_id).filter(|c| c.listed);
            served.ok_or(Failure::ContractNotListed)?.group_id
        };
        let forward = {
            let groups = self.directory.groups.read();
            let group = groups.get(&group_id).ok_or(Failure::NoLeader)?;
            match group.raft.as_leader() {
                Ok(_) => {
                    let command = command(request).ok_or(Failure::InvalidRequest)?;
                    let queued = group.batcher.enqueue(contract_id, command)?;
                    return Ok(Leader::Here(queued));
                }
                Err(forward) => forward,
            }
        };
        self.remote(forward).ok_or(Failure::NoLeader)
    }

    fn leader(&self, group_id: GroupId) -> Result<Leader<ServedGroup>, Status> {
        let group = self.directory.groups.read().get(&group_id).cloned();
        let group = group.ok_or_else(|| Status::not_found(format!("no group {group_id} here")))?;
        match group.raft.as_leader() {
            Ok(_) => Ok(Leader::Here(group)),
            Err(forward) => {
                let remote = self.remote(forward);
                remote.ok_or_else(|| Status::unavailable("no leader"))
            }
        }
    }

    fn group_of(&self, contract_id: u32) -> Option<GroupId> {
        let contracts = self.directory.contracts.read();
        contracts.get(&contract_id).map(|c| c.group_id)
    }
}

async fn write(
    group: ServedGroup,
    group_id: GroupId,
    payload: RaftPayload,
) -> Result<Response<ContractReply>, Status> {
    let unknown = |e: &dyn ToString| {
        let reason = e.to_string();
        Status::unknown(format!("the outcome is unknown, send it again: {reason}"))
    };
    let written = timeout(LISTING_TIMEOUT, group.raft.client_write(payload)).await;
    let written = written.map_err(|e| unknown(&e))?.map_err(|e| match e {
        RaftError::APIError(ClientWriteError::ForwardToLeader(_)) => {
            Status::unavailable("no leader")
        }
        e => unknown(&e),
    })?;
    let applied = written.response().first();
    let applied = applied.ok_or_else(|| {
        Status::already_exists("the contract is listed with different rules, delist it first")
    })?;
    Ok(Response::new(ContractReply {
        group_id,
        log_index: applied.applied_log_index,
        last_seq: applied.last_seq,
    }))
}

#[tonic::async_trait]
impl OrderEntry for OrderEntryService {
    type SubmitStream = BoxStream<'static, Result<OrderReply, Status>>;

    async fn submit(
        &self,
        requests: Request<Streaming<OrderRequest>>,
    ) -> Result<Response<Self::SubmitStream>, Status> {
        let (replies, mut ready) = channel(MAX_IN_FLIGHT);
        tokio::spawn(self.clone().serve(requests.into_inner(), replies));
        let ready = stream::poll_fn(move |cx| ready.poll_recv(cx));
        Ok(Response::new(ready.boxed()))
    }

    async fn list_contract(
        &self,
        request: Request<ListContractRequest>,
    ) -> Result<Response<ContractReply>, Status> {
        let mut request = request.into_inner();
        let contract_id = request.contract_id;
        let current = self.group_of(contract_id);
        let lowest = || self.directory.groups.read().keys().next().copied();
        let group_id = request.group_id.or(current).or_else(lowest);
        let group_id = group_id.ok_or_else(|| Status::unavailable("no groups here"))?;
        if let Some(current) = current.filter(|&current| current != group_id) {
            return Err(Status::failed_precondition(format!(
                "contract {contract_id} belongs to group {current}"
            )));
        }
        let group = match self.leader(group_id)? {
            Leader::Here(group) => group,
            Leader::There(_, mut client) => {
                request.group_id = Some(group_id);
                return client.list_contract(request).await;
            }
        };
        let rules = request.rules.and_then(rules);
        let rules = rules.ok_or_else(|| Status::invalid_argument("invalid contract rules"))?;
        let payload = RaftPayload::List {
            contract_id,
            config_id: group.config_id,
            rules,
        };
        write(group, group_id, payload).await
    }

    async fn delist_contract(
        &self,
        request: Request<DelistContractRequest>,
    ) -> Result<Response<ContractReply>, Status> {
        let request = request.into_inner();
        let contract_id = request.contract_id;
        let group_id = self.group_of(contract_id);
        let group_id =
            group_id.ok_or_else(|| Status::not_found("the contract was never listed"))?;
        let group = match self.leader(group_id)? {
            Leader::Here(group) => group,
            Leader::There(_, mut client) => return client.delist_contract(request).await,
        };
        let now = SystemTime::now().duration_since(UNIX_EPOCH);
        let payload = RaftPayload::Delist {
            contract_id,
            config_id: group.config_id,
            timestamp_ns: now.unwrap_or_default().as_nanos() as u64,
        };
        write(group, group_id, payload).await
    }
}
