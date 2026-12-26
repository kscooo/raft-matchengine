use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;

use futures::stream::{self, BoxStream, FuturesUnordered};
use futures::{FutureExt, StreamExt};
use match_api::proto::order_entry_client::OrderEntryClient;
use match_api::proto::order_entry_server::OrderEntry;
use match_api::proto::order_reply::Result as Outcome;
use match_api::proto::{
    ContractReply, ContractRequest, Failure, ListContractRequest, OrderReply, OrderRequest,
};
use match_api::{Executed, Wire};
use match_core::{ContractId, ContractRules};
use openraft::errors::{ClientWriteError, ForwardToLeader, RaftError};
use parking_lot::Mutex;
use tokio::sync::mpsc::{
    OwnedPermit, Sender, UnboundedReceiver, UnboundedSender, channel, unbounded_channel,
};
use tokio::time::timeout;
use tonic::transport::Channel;
use tonic::{Request, Response, Status, Streaming};

use crate::config::{Directory, GroupId, MatchRaft, NodeId, RaftPayload, TypeConfig};
use crate::network::{GrpcRouter, Lane};
use crate::unix_ns;

const MAX_IN_FLIGHT: usize = 8192;
const LISTING_TIMEOUT: Duration = Duration::from_secs(5);

type Reply = Result<OrderReply, Status>;
type Client = OrderEntryClient<Channel>;

struct Slot {
    request_id: u64,
    permit: OwnedPermit<Reply>,
}

impl Slot {
    fn reply(self, result: Result<Executed, Failure>) {
        let result = Some(match result {
            Ok(executed) => Outcome::Executed(executed.encode()),
            Err(failure) => Outcome::Failed(failure.into()),
        });
        self.permit.send(Ok(OrderReply {
            request_id: self.request_id,
            result,
        }));
    }
}

struct Waiting {
    slot: Slot,
    sent: bool,
}

type Unanswered = Arc<Mutex<Option<HashMap<u64, Waiting>>>>;

struct Link {
    requests: UnboundedSender<OrderRequest>,
    unanswered: Unanswered,
}

impl Link {
    fn open(client: Client) -> Self {
        let (requests, queued) = unbounded_channel();
        let unanswered = Unanswered::new(Mutex::new(Some(HashMap::new())));
        tokio::spawn(forward(client, queued, unanswered.clone()));
        Self {
            requests,
            unanswered,
        }
    }

    fn send(&self, request: OrderRequest, slot: Slot) -> Result<(), Slot> {
        let mut unanswered = self.unanswered.lock();
        let Some(unanswered) = &mut *unanswered else {
            return Err(slot);
        };
        match unanswered.entry(request.request_id) {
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
    unanswered: Unanswered,
) {
    let sending = unanswered.clone();
    let requests = stream::poll_fn(move |cx| queued.poll_recv(cx));
    let requests = requests.take_while(move |r| {
        let mut unanswered = sending.lock();
        let request = unanswered.as_mut().and_then(|u| u.get_mut(&r.request_id));
        ready(request.map(|request| request.sent = true).is_some())
    });
    if let Ok(replies) = client.submit(requests).await {
        let mut replies = replies.into_inner();
        while let Ok(Some(reply)) = replies.message().await {
            let mut unanswered = unanswered.lock();
            let request = unanswered
                .as_mut()
                .and_then(|u| u.remove(&reply.request_id));
            if let Some(request) = request {
                request.slot.permit.send(Ok(reply));
            }
        }
    }
    let unanswered = unanswered.lock().take();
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
                        Ok(Leader::Here(result)) => running.push(result.map(|r| slot.reply(r))),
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
    ) -> Result<Leader<impl Future<Output = Result<Executed, Failure>> + use<>>, Failure> {
        let contract_id = request.contract_id;
        let group_id = {
            let contracts = self.directory.contracts.read();
            let served = contracts.get(&contract_id).filter(|c| c.listed);
            served.ok_or(Failure::ContractNotListed)?.sm.group_id()
        };
        let forward = {
            let groups = self.directory.groups.read();
            let group = groups.get(&group_id).ok_or(Failure::NoLeader)?;
            match group.raft.as_leader() {
                Ok(_) => {
                    let command = Wire::decode(request.command);
                    let command = command.ok_or(Failure::InvalidRequest)?;
                    let queued = group.batcher.enqueue(contract_id, command)?;
                    return Ok(Leader::Here(queued));
                }
                Err(forward) => forward,
            }
        };
        self.remote(forward).ok_or(Failure::NoLeader)
    }

    fn leader(&self, group_id: GroupId) -> Result<Leader<MatchRaft>, Status> {
        let groups = self.directory.groups.read();
        let raft = groups.get(&group_id).map(|group| group.raft.clone());
        let raft = raft.ok_or_else(|| Status::not_found(format!("no group {group_id} here")))?;
        match raft.as_leader() {
            Ok(_) => Ok(Leader::Here(raft)),
            Err(forward) => {
                let remote = self.remote(forward);
                remote.ok_or_else(|| Status::unavailable("no leader"))
            }
        }
    }

    fn group_of(&self, contract_id: ContractId) -> Option<GroupId> {
        let contracts = self.directory.contracts.read();
        contracts.get(&contract_id).map(|c| c.sm.group_id())
    }
}

async fn write(
    raft: MatchRaft,
    group_id: GroupId,
    payload: RaftPayload,
) -> Result<Response<ContractReply>, Status> {
    let unknown = |e: &dyn ToString| {
        let reason = e.to_string();
        Status::unknown(format!("the outcome is unknown, send it again: {reason}"))
    };
    let written = timeout(LISTING_TIMEOUT, raft.client_write(payload)).await;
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
        log_index: applied.log_index,
        last_seq: applied.last_seq,
    }))
}

#[tonic::async_trait]
impl OrderEntry for OrderEntryService {
    type SubmitStream = BoxStream<'static, Reply>;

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
        let raft = match self.leader(group_id)? {
            Leader::Here(raft) => raft,
            Leader::There(_, mut client) => {
                request.group_id = Some(group_id);
                return client.list_contract(request).await;
            }
        };
        let rules = request.rules.and_then(Wire::decode);
        let rules = rules.filter(ContractRules::valid);
        let rules = rules.ok_or_else(|| Status::invalid_argument("invalid contract rules"))?;
        write(raft, group_id, RaftPayload::List { contract_id, rules }).await
    }

    async fn delist_contract(
        &self,
        request: Request<ContractRequest>,
    ) -> Result<Response<ContractReply>, Status> {
        let request = request.into_inner();
        let contract_id = request.contract_id;
        let group_id = self.group_of(contract_id);
        let group_id =
            group_id.ok_or_else(|| Status::not_found("the contract was never listed"))?;
        let raft = match self.leader(group_id)? {
            Leader::Here(raft) => raft,
            Leader::There(_, mut client) => return client.delist_contract(request).await,
        };
        let timestamp_ns = unix_ns();
        let payload = RaftPayload::Delist {
            contract_id,
            timestamp_ns,
        };
        write(raft, group_id, payload).await
    }
}
