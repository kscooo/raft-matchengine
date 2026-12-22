use std::collections::HashMap;
use std::future::Future;
use std::io::{self, Cursor};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::Stream;
use match_telemetry::{Telemetry, monotonic_ns};
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use parking_lot::RwLock;
use serde::Serialize;
use serde::de::DeserializeOwned;
use sha2::{Digest, Sha256};
use tokio::task::JoinHandle;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request, Response, Status, Streaming};

use super::{GroupRouter, Lane, PeerInfo};
use crate::config::{AppendReply, GroupId, MatchRaft, NodeId, Snapshot, TypeConfig, Vote};
use crate::storage::SnapshotHub;
use crate::storage::snapshot::{CHUNK, SnapshotSpool};

pub mod proto {
    tonic::include_proto!("matchengine.raft.v1");
}

use proto::raft_transport_client::RaftTransportClient;
use proto::raft_transport_server::{RaftTransport, RaftTransportServer};
use proto::snapshot_part::Part;
use proto::{RaftReply, RaftRequest, SnapshotHeader, SnapshotPart};

const MAX_MESSAGE: usize = 256 * 1024 * 1024;
const MAX_SNAPSHOT: u64 = 8 << 30;
const STREAM_WINDOW: u32 = 8 * 1024 * 1024;
const CONNECTION_WINDOW: u32 = 32 * 1024 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(1);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(3);

type Client = RaftTransportClient<Channel>;
type Clients = HashMap<(NodeId, NodeId, Lane), Client>;
type RpcResult = Result<Response<RaftReply>, Status>;

fn encode(value: &impl Serialize) -> Result<Bytes, rmp_serde::encode::Error> {
    rmp_serde::to_vec(value).map(Bytes::from)
}

fn header_digest(header: &SnapshotHeader) -> Sha256 {
    Sha256::new()
        .chain_update(header.group_id.to_be_bytes())
        .chain_update(header.len.to_be_bytes())
        .chain_update(&header.payload)
}

fn snapshot_parts(
    group_id: GroupId,
    payload: Bytes,
    mut data: Bytes,
) -> impl Stream<Item = SnapshotPart> + Send + 'static {
    let header = SnapshotHeader {
        group_id,
        len: data.len() as u64,
        payload,
    };
    let mut digest = Some(header_digest(&header));
    let body = std::iter::from_fn(move || {
        if data.is_empty() {
            let sum = digest.take()?.finalize();
            return Some(Part::Sha256(Bytes::copy_from_slice(&sum)));
        }
        let chunk = data.split_to(data.len().min(CHUNK));
        digest.as_mut()?.update(&chunk);
        Some(Part::Chunk(chunk))
    });
    futures::stream::iter(
        std::iter::once(Part::Header(header))
            .chain(body)
            .map(|part| SnapshotPart { part: Some(part) }),
    )
}

async fn finish<T: DeserializeOwned>(
    option: RPCOption,
    call: impl Future<Output = RpcResult>,
) -> Result<T, Unreachable<TypeConfig>> {
    let reply = tokio::time::timeout(option.hard_ttl(), call)
        .await
        .map_err(|e| Unreachable::new(&e))?
        .map_err(|e| Unreachable::new(&e))?;
    rmp_serde::from_slice(&reply.into_inner().payload).map_err(|e| Unreachable::new(&e))
}

#[derive(Clone)]
pub struct GrpcRouter {
    snapshots: SnapshotHub,
    peers: Arc<RwLock<HashMap<NodeId, SocketAddr>>>,
    clients: Arc<RwLock<Clients>>,
    lane: Lane,
    telemetry: Arc<Telemetry>,
}

impl GrpcRouter {
    pub fn new(peers: HashMap<NodeId, SocketAddr>, telemetry: Arc<Telemetry>) -> Self {
        Self {
            snapshots: Default::default(),
            peers: Arc::new(RwLock::new(peers)),
            clients: Default::default(),
            lane: Lane::Replication,
            telemetry,
        }
    }

    pub fn add_peer(&self, node_id: NodeId, addr: SocketAddr) {
        let mut clients = self.clients.write();
        self.peers.write().insert(node_id, addr);
        clients.retain(|&(_, target, _), _| target != node_id);
    }

    fn client(&self, from: NodeId, target: NodeId) -> Result<Client, Unreachable<TypeConfig>> {
        let key = (from, target, self.lane);
        if let Some(client) = self.clients.read().get(&key) {
            return Ok(client.clone());
        }
        let mut clients = self.clients.write();
        if let Some(client) = clients.get(&key) {
            return Ok(client.clone());
        }
        let addr = *self
            .peers
            .read()
            .get(&target)
            .ok_or_else(|| Unreachable::new(&io::Error::from(io::ErrorKind::NotFound)))?;
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .map_err(|e| Unreachable::new(&e))?
            .connect_timeout(CONNECT_TIMEOUT)
            .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
            .keep_alive_timeout(KEEPALIVE_TIMEOUT)
            .keep_alive_while_idle(true)
            .connect_lazy();
        let client = RaftTransportClient::new(channel);
        clients.insert(key, client.clone());
        Ok(client)
    }

    async fn call<T, F>(
        &self,
        (from, target, group_id): (NodeId, NodeId, GroupId),
        option: RPCOption,
        rpc: &(impl Serialize + Sync),
        send: impl FnOnce(Client, RaftRequest) -> F + Send,
    ) -> Result<T, Unreachable<TypeConfig>>
    where
        T: DeserializeOwned,
        F: Future<Output = RpcResult> + Send,
    {
        let client = self.client(from, target)?;
        let payload = encode(rpc).map_err(|e| Unreachable::new(&e))?;
        finish(option, send(client, RaftRequest { group_id, payload })).await
    }
}

impl GroupRouter for GrpcRouter {
    fn lane(&self, lane: Lane) -> Self {
        Self {
            lane,
            ..self.clone()
        }
    }

    async fn peer_info(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
    ) -> anyhow::Result<PeerInfo> {
        let option = RPCOption::new(Duration::from_secs(3));
        let route = (from, target, group_id);
        Ok(self
            .call(route, option, &(), |mut client, request| async move {
                client.peer_info(request).await
            })
            .await?)
    }

    fn snapshot_hub(&self) -> Option<&SnapshotHub> {
        Some(&self.snapshots)
    }

    async fn append_entries(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let start = monotonic_ns();
        let route = (from, target, group_id);
        let reply: Result<AppendReply, _> = self
            .call(route, option, &rpc, |mut client, request| async move {
                client.append_entries(request).await
            })
            .await;
        if !rpc.entries.is_empty() && reply.is_ok() {
            self.telemetry
                .repl_rpc_rtt_ns
                .record(monotonic_ns().saturating_sub(start));
        }
        reply.map(AppendResult::from).map_err(RPCError::Unreachable)
    }

    async fn vote(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let route = (from, target, group_id);
        self.call(route, option, &rpc, |mut client, request| async move {
            client.vote(request).await
        })
        .await
        .map_err(RPCError::Unreachable)
    }

    async fn pre_vote(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let route = (from, target, group_id);
        self.call(route, option, &rpc, |mut client, request| async move {
            client.pre_vote(request).await
        })
        .await
        .map_err(RPCError::Unreachable)
    }

    async fn full_snapshot(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let mut client = self
            .client(from, target)
            .map_err(StreamingError::Unreachable)?;
        let payload = encode(&(vote, snapshot.meta))
            .map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))?;
        let parts = snapshot_parts(group_id, payload, snapshot.snapshot.into_inner());
        tokio::select! {
            closed = cancel => Err(StreamingError::Closed(closed)),
            reply = finish(option, client.install_snapshot(parts)) => {
                reply.map_err(StreamingError::Unreachable)
            }
        }
    }

    async fn transfer_leader(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        req: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        let route = (from, target, group_id);
        self.call(route, option, &req, |mut client, request| async move {
            client.transfer_leader(request).await
        })
        .await
        .map_err(RPCError::Unreachable)
    }
}

pub struct DispatchTarget {
    pub(crate) raft: MatchRaft,
    pub(crate) snapshot_dir: Option<PathBuf>,
}

pub type DispatchTable = Arc<RwLock<HashMap<GroupId, Arc<DispatchTarget>>>>;

struct RaftService {
    groups: DispatchTable,
}

fn decode<T: DeserializeOwned>(payload: &[u8]) -> Result<T, Status> {
    rmp_serde::from_slice(payload).map_err(|e| Status::invalid_argument(e.to_string()))
}

fn reply<T: Serialize>(result: Result<T, impl std::fmt::Display>) -> RpcResult {
    let value = result.map_err(|e| Status::internal(e.to_string()))?;
    let payload = encode(&value).map_err(|e| Status::internal(e.to_string()))?;
    Ok(Response::new(RaftReply { payload }))
}

async fn receive_snapshot(
    parts: &mut Streaming<SnapshotPart>,
    header: &SnapshotHeader,
    dir: Option<PathBuf>,
) -> Result<Bytes, Status> {
    let mut left = header.len;
    if left == 0 || left > MAX_SNAPSHOT {
        return Err(Status::invalid_argument("invalid snapshot size"));
    }
    let mut digest = header_digest(header);
    let mut spool = SnapshotSpool::new(dir).await?;
    loop {
        match parts.message().await?.and_then(|p| p.part) {
            Some(Part::Chunk(chunk)) if !chunk.is_empty() && chunk.len() as u64 <= left => {
                digest.update(&chunk);
                spool.append(&chunk).await?;
                left -= chunk.len() as u64;
            }
            Some(Part::Sha256(sum)) if left == 0 => {
                if sum[..] != digest.finalize()[..] {
                    return Err(Status::data_loss("snapshot transfer checksum mismatch"));
                }
                return Ok(spool.finish().await?);
            }
            _ => return Err(Status::invalid_argument("malformed snapshot stream")),
        }
    }
}

impl RaftService {
    fn group(&self, group_id: GroupId) -> Result<Arc<DispatchTarget>, Status> {
        self.groups
            .read()
            .get(&group_id)
            .cloned()
            .ok_or_else(|| Status::not_found(format!("group {group_id} not found")))
    }

    fn open<T: DeserializeOwned>(
        &self,
        request: Request<RaftRequest>,
    ) -> Result<(Arc<DispatchTarget>, T), Status> {
        let request = request.into_inner();
        Ok((self.group(request.group_id)?, decode(&request.payload)?))
    }
}

#[tonic::async_trait]
impl RaftTransport for RaftService {
    async fn peer_info(&self, request: Request<RaftRequest>) -> RpcResult {
        let (group, ()) = self.open(request)?;
        let info = group
            .raft
            .with_state_machine(|sm| Box::pin(async move { sm.peer_info() }))
            .await;
        reply(info)
    }

    async fn append_entries(&self, request: Request<RaftRequest>) -> RpcResult {
        let (group, rpc) = self.open(request)?;
        reply(group.raft.append_entries(rpc).await.map(AppendReply::from))
    }

    async fn vote(&self, request: Request<RaftRequest>) -> RpcResult {
        let (group, rpc) = self.open(request)?;
        reply(group.raft.vote(rpc).await)
    }

    async fn pre_vote(&self, request: Request<RaftRequest>) -> RpcResult {
        let (group, rpc) = self.open(request)?;
        reply(group.raft.pre_vote(rpc).await)
    }

    async fn transfer_leader(&self, request: Request<RaftRequest>) -> RpcResult {
        let (group, rpc) = self.open(request)?;
        reply(group.raft.handle_transfer_leader(rpc).await)
    }

    async fn install_snapshot(&self, request: Request<Streaming<SnapshotPart>>) -> RpcResult {
        let mut parts = request.into_inner();
        let Some(Part::Header(header)) = parts.message().await?.and_then(|p| p.part) else {
            return Err(Status::invalid_argument("snapshot header expected"));
        };
        let group = self.group(header.group_id)?;
        let (vote, meta) = decode(&header.payload)?;
        let data = receive_snapshot(&mut parts, &header, group.snapshot_dir.clone()).await?;
        let snapshot = Snapshot {
            meta,
            snapshot: Cursor::new(data),
        };
        reply(group.raft.install_full_snapshot(vote, snapshot).await)
    }
}

pub async fn spawn_grpc_server(
    bind_addr: SocketAddr,
    groups: DispatchTable,
) -> io::Result<(SocketAddr, JoinHandle<()>)> {
    let incoming = TcpIncoming::bind(bind_addr)?.with_nodelay(Some(true));
    let local_addr = incoming.local_addr()?;
    let service =
        RaftTransportServer::new(RaftService { groups }).max_decoding_message_size(MAX_MESSAGE);
    let server = Server::builder()
        .initial_stream_window_size(STREAM_WINDOW)
        .initial_connection_window_size(CONNECTION_WINDOW)
        .http2_keepalive_interval(Some(KEEPALIVE_INTERVAL))
        .http2_keepalive_timeout(Some(KEEPALIVE_TIMEOUT))
        .add_service(service)
        .serve_with_incoming_shutdown(incoming, std::future::pending());
    let handle = tokio::spawn(async move {
        if let Err(e) = server.await {
            tracing::error!("Raft gRPC server on {local_addr} stopped: {e}");
        }
    });
    Ok((local_addr, handle))
}
