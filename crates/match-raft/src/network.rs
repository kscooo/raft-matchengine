use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use bytes::Bytes;
use match_core::RaftPayload;
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::v2::RaftNetworkV2;
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendError, AppendResult, ConflictHint, SnapshotResponse,
    TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::{BasicNode, EntryPayload, OptionalSend};
use parking_lot::RwLock;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::timeout;
use tonic::service::Routes;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request, Response, Status, Streaming};

use crate::config::{GroupId, LogId, MatchRaft, NodeId, Snapshot, SnapshotData, TypeConfig, Vote};
use crate::metrics::{GroupObserver, monotonic_ns};
use crate::state_machine::NodeRole;
use crate::storage::snapshot;

pub mod proto {
    tonic::include_proto!("matchengine.raft.v2");
}

use proto::raft_transport_client::RaftTransportClient;
use proto::raft_transport_server::{RaftTransport, RaftTransportServer};
use proto::{RaftReply, RaftRequest};

const CHUNK: usize = 1 << 20;
const MAX_MESSAGE: usize = 256 << 20;
const MAX_SNAPSHOT: usize = 8 << 30;
const STREAM_WINDOW: u32 = 8 << 20;
const CONNECTION_WINDOW: u32 = 32 << 20;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
const APPEND_TIMEOUT: Duration = Duration::from_secs(5);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(1);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(3);

pub type PeerInfo = (NodeId, NodeRole, [u8; 32]);
pub type DispatchTable = Arc<RwLock<HashMap<GroupId, MatchRaft>>>;

type Client = RaftTransportClient<Channel>;
type RpcResult = Result<Response<RaftReply>, Status>;
pub type AppendReply = Result<Option<LogId>, Result<(LogId, Option<Vec<LogId>>), Vote>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Lane {
    Replication,
    Heartbeat,
    Snapshot,
}

#[derive(Serialize, Deserialize)]
pub enum Rpc {
    PeerInfo,
    AppendEntries(AppendEntriesRequest<TypeConfig>),
    Vote(VoteRequest<TypeConfig>),
    PreVote(VoteRequest<TypeConfig>),
    TransferLeader(TransferLeaderRequest<TypeConfig>),
}

fn internal(error: impl ToString) -> Status {
    Status::internal(error.to_string())
}

fn encode(value: &impl Serialize) -> Result<Bytes, Status> {
    rmp_serde::to_vec(value).map(Bytes::from).map_err(internal)
}

fn decode<T: DeserializeOwned>(payload: &[u8]) -> Result<T, Status> {
    rmp_serde::from_slice(payload).map_err(|e| Status::invalid_argument(e.to_string()))
}

#[derive(Clone, Default)]
pub struct GrpcRouter {
    peers: Arc<RwLock<HashMap<NodeId, SocketAddr>>>,
    clients: Arc<RwLock<HashMap<(NodeId, Lane), Client>>>,
}

impl GrpcRouter {
    pub fn add_peer(&self, node_id: NodeId, addr: SocketAddr) {
        let mut clients = self.clients.write();
        self.peers.write().insert(node_id, addr);
        clients.retain(|&(target, _), _| target != node_id);
    }

    fn client(&self, target: NodeId, lane: Lane) -> Result<Client, Status> {
        if let Some(client) = self.clients.read().get(&(target, lane)) {
            return Ok(client.clone());
        }
        let mut clients = self.clients.write();
        let addr = self.peers.read().get(&target).copied();
        let addr = addr.ok_or_else(|| Status::not_found(format!("unknown peer {target}")))?;
        let endpoint = Endpoint::from_shared(format!("http://{addr}")).map_err(internal)?;
        let channel = endpoint
            .connect_timeout(CONNECT_TIMEOUT)
            .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
            .keep_alive_timeout(KEEPALIVE_TIMEOUT)
            .keep_alive_while_idle(true)
            .connect_lazy();
        let client = clients.entry((target, lane));
        Ok(client.or_insert(Client::new(channel)).clone())
    }

    pub async fn call<T: DeserializeOwned>(
        &self,
        target: NodeId,
        lane: Lane,
        group_id: GroupId,
        rpc: Rpc,
        ttl: Duration,
    ) -> Result<T, Unreachable<TypeConfig>> {
        let send = async {
            let payload = encode(&rpc)?;
            let mut client = self.client(target, lane)?;
            let reply = client.call(RaftRequest { group_id, payload }).await?;
            decode(&reply.into_inner().payload)
        };
        flatten(timeout(ttl, send).await)
    }

    pub async fn install_snapshot(
        &self,
        target: NodeId,
        group_id: GroupId,
        vote: Vote,
        mut data: SnapshotData,
        ttl: Duration,
    ) -> Result<SnapshotResponse<TypeConfig>, Unreachable<TypeConfig>> {
        let send = async {
            let vote = encode(&vote)?;
            let chunks = std::iter::from_fn(move || {
                let next = data.split_to(data.len().min(CHUNK));
                (!next.is_empty()).then_some(next)
            });
            let parts = std::iter::once(vote).chain(chunks);
            let parts = parts.map(move |payload| RaftRequest { group_id, payload });
            let mut client = self.client(target, Lane::Snapshot)?;
            let reply = client
                .install_snapshot(futures::stream::iter(parts))
                .await?;
            decode(&reply.into_inner().payload)
        };
        flatten(timeout(ttl, send).await)
    }
}

fn flatten<T, E: std::error::Error + 'static>(
    result: Result<Result<T, Status>, E>,
) -> Result<T, Unreachable<TypeConfig>> {
    result
        .map_err(|e| Unreachable::new(&e))?
        .map_err(|e| Unreachable::new(&e))
}

struct RaftService(DispatchTable);

impl RaftService {
    fn group(&self, group_id: GroupId) -> Result<MatchRaft, Status> {
        let raft = self.0.read().get(&group_id).cloned();
        raft.ok_or_else(|| Status::not_found(format!("group {group_id} not found")))
    }
}

#[tonic::async_trait]
impl RaftTransport for RaftService {
    async fn call(&self, request: Request<RaftRequest>) -> RpcResult {
        let RaftRequest { group_id, payload } = request.into_inner();
        let raft = self.group(group_id)?;
        let payload = match decode(&payload)? {
            Rpc::PeerInfo => {
                let info = raft.with_state_machine(|sm| Box::pin(async move { sm.peer_info() }));
                encode(&info.await.map_err(internal)?)
            }
            Rpc::AppendEntries(rpc) => {
                let result = raft.append_entries(rpc).await.map_err(internal)?;
                let reply: AppendReply = result.map_err(|e| match e {
                    AppendError::Conflict { log_id, hint } => Ok((log_id, hint.map(|h| h.log_ids))),
                    AppendError::HigherVote(vote) => Err(vote),
                });
                encode(&reply)
            }
            Rpc::Vote(rpc) => encode(&raft.vote(rpc).await.map_err(internal)?),
            Rpc::PreVote(rpc) => encode(&raft.pre_vote(rpc).await.map_err(internal)?),
            Rpc::TransferLeader(rpc) => {
                encode(&raft.handle_transfer_leader(rpc).await.map_err(internal)?)
            }
        }?;
        Ok(Response::new(RaftReply { payload }))
    }

    async fn install_snapshot(&self, request: Request<Streaming<RaftRequest>>) -> RpcResult {
        let mut parts = request.into_inner();
        let first = parts.message().await?;
        let first = first.ok_or_else(|| Status::invalid_argument("empty snapshot stream"))?;
        let raft = self.group(first.group_id)?;
        let vote = decode(&first.payload)?;
        let mut data = Vec::new();
        while let Some(part) = parts.message().await? {
            if data.len() + part.payload.len() > MAX_SNAPSHOT {
                return Err(Status::invalid_argument("oversized snapshot"));
            }
            data.extend_from_slice(&part.payload);
        }
        let parsed = spawn_blocking(move || snapshot::parse(data.into())).await;
        let parsed = parsed.map_err(internal)?;
        let (_, snapshot) = parsed.map_err(|e| Status::data_loss(e.to_string()))?;
        let reply = raft.install_full_snapshot(vote, snapshot).await;
        let payload = encode(&reply.map_err(internal)?)?;
        Ok(Response::new(RaftReply { payload }))
    }
}

pub(crate) fn raft_service(groups: DispatchTable) -> Routes {
    let service = RaftTransportServer::new(RaftService(groups));
    Routes::new(service.max_decoding_message_size(MAX_MESSAGE))
}

pub(crate) async fn spawn_grpc_server(
    bind_addr: SocketAddr,
    name: &'static str,
    services: Routes,
) -> io::Result<(SocketAddr, JoinHandle<()>)> {
    let incoming = TcpIncoming::bind(bind_addr)?.with_nodelay(Some(true));
    let local_addr = incoming.local_addr()?;
    let server = Server::builder()
        .initial_stream_window_size(STREAM_WINDOW)
        .initial_connection_window_size(CONNECTION_WINDOW)
        .http2_keepalive_interval(Some(KEEPALIVE_INTERVAL))
        .http2_keepalive_timeout(Some(KEEPALIVE_TIMEOUT))
        .add_routes(services)
        .serve_with_incoming(incoming);
    let handle = tokio::spawn(async move {
        if let Err(e) = server.await {
            tracing::error!("{name} gRPC server on {local_addr} stopped: {e}");
        }
    });
    Ok((local_addr, handle))
}

#[derive(Clone)]
pub struct GroupNetwork {
    router: GrpcRouter,
    observer: Arc<GroupObserver>,
    target: NodeId,
    lane: Lane,
}

impl GroupNetwork {
    pub(crate) fn new(router: GrpcRouter, observer: Arc<GroupObserver>) -> Self {
        Self {
            router,
            target: observer.node_id,
            observer,
            lane: Lane::Replication,
        }
    }

    fn client(&self, target: NodeId, lane: Lane) -> Self {
        Self {
            target,
            lane,
            ..self.clone()
        }
    }

    async fn call<T: DeserializeOwned>(
        &self,
        rpc: Rpc,
        option: RPCOption,
    ) -> Result<T, RPCError<TypeConfig>> {
        let (group_id, ttl) = (self.observer.group_id, option.hard_ttl());
        let reply = self.router.call(self.target, self.lane, group_id, rpc, ttl);
        Ok(reply.await?)
    }

    fn record_first_send(&self, rpc: &AppendEntriesRequest<TypeConfig>) {
        let unsent = &self.observer.unsent_batch;
        let id = unsent.load(Relaxed);
        let carries = |entry: &crate::config::Entry| matches!(&entry.payload, EntryPayload::Normal(RaftPayload::Batch { batch_id, .. }) if *batch_id == id);
        if id != 0
            && rpc.entries.iter().any(carries)
            && unsent.compare_exchange(id, 0, Relaxed, Relaxed).is_ok()
        {
            self.observer
                .metrics
                .submit_to_first_rpc_ns
                .record_since(id);
        }
    }
}

impl RaftNetworkV2<TypeConfig> for GroupNetwork {
    type SnapshotData = SnapshotData;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let replicates = !rpc.entries.is_empty();
        let option = if replicates {
            RPCOption::new(APPEND_TIMEOUT)
        } else {
            option
        };
        self.record_first_send(&rpc);
        let start_ns = monotonic_ns();
        let reply: AppendReply = self.call(Rpc::AppendEntries(rpc), option).await?;
        if replicates {
            self.observer
                .metrics
                .replication_rpc_ns
                .record_since(start_ns);
        }
        Ok(reply.map_err(|e| match e {
            Ok((log_id, hint)) => {
                let hint = hint.map(ConflictHint::new);
                AppendError::Conflict { log_id, hint }
            }
            Err(vote) => AppendError::HigherVote(vote),
        }))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call(Rpc::Vote(rpc), option).await
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call(Rpc::PreVote(rpc), option).await
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let start_ns = monotonic_ns();
        let GroupObserver {
            group_id, metrics, ..
        } = &*self.observer;
        let (data, ttl) = (snapshot.snapshot, option.hard_ttl());
        let send = self
            .router
            .install_snapshot(self.target, *group_id, vote, data, ttl);
        let result = tokio::select! {
            closed = cancel => Err(StreamingError::Closed(closed)),
            reply = send => reply.map_err(StreamingError::Unreachable),
        };
        metrics.snapshot_rpc_ns.record_since(start_ns);
        metrics.snapshot_rpc_errors.add(result.is_err().into());
        result
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call(Rpc::TransferLeader(req), option).await
    }
}

impl RaftNetworkFactory<TypeConfig> for GroupNetwork {
    type Network = Self;

    async fn new_client(&mut self, target: NodeId, _: &BasicNode) -> Self {
        self.client(target, Lane::Replication)
    }

    async fn new_heartbeat_client(&mut self, target: NodeId, _: &BasicNode) -> Self {
        self.client(target, Lane::Heartbeat)
    }

    async fn new_snapshot_client(&mut self, target: NodeId, _: &BasicNode) -> Self {
        self.client(target, Lane::Snapshot)
    }
}
