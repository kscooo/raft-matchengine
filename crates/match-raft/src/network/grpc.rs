use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::Stream;
use openraft::error::Unreachable;
use openraft::network::RPCOption;
use parking_lot::RwLock;
use serde::Serialize;
use serde::de::DeserializeOwned;
use sha2::{Digest, Sha256};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request, Response, Status, Streaming};

use super::{GroupRouter, Lane, Rpc, RpcReply};
use crate::config::{GroupId, MatchRaft, NodeId, TypeConfig};
use crate::storage::SnapshotHub;
use crate::storage::snapshot::{CHUNK, SnapshotSpool, from_parts};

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

fn encode(value: &impl Serialize) -> Result<Bytes, Status> {
    let bytes = rmp_serde::to_vec(value);
    bytes
        .map(Bytes::from)
        .map_err(|e| Status::internal(e.to_string()))
}

fn decode<T: DeserializeOwned>(payload: &[u8]) -> Result<T, Status> {
    rmp_serde::from_slice(payload).map_err(|e| Status::invalid_argument(e.to_string()))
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
    let len = data.len() as u64;
    let header = SnapshotHeader {
        group_id,
        len,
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
    let parts = std::iter::once(Part::Header(header)).chain(body);
    futures::stream::iter(parts.map(|part| SnapshotPart { part: Some(part) }))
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

#[derive(Clone, Default)]
pub struct GrpcRouter {
    snapshots: SnapshotHub,
    peers: Arc<RwLock<HashMap<NodeId, SocketAddr>>>,
    clients: Arc<RwLock<Clients>>,
    lane: Lane,
}

impl GrpcRouter {
    pub fn add_peer(&self, node_id: NodeId, addr: SocketAddr) {
        let mut clients = self.clients.write();
        self.peers.write().insert(node_id, addr);
        clients.retain(|&(_, target, _), _| target != node_id);
    }

    fn client(&self, from: NodeId, target: NodeId) -> Result<Client, Status> {
        let key = (from, target, self.lane);
        if let Some(client) = self.clients.read().get(&key) {
            return Ok(client.clone());
        }
        let mut clients = self.clients.write();
        if let Some(client) = clients.get(&key) {
            return Ok(client.clone());
        }
        let addr = self.peers.read().get(&target).copied();
        let addr = addr.ok_or_else(|| Status::not_found(format!("unknown peer {target}")))?;
        let endpoint = Endpoint::from_shared(format!("http://{addr}"));
        let channel = endpoint
            .map_err(|e| Status::internal(e.to_string()))?
            .connect_timeout(CONNECT_TIMEOUT)
            .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
            .keep_alive_timeout(KEEPALIVE_TIMEOUT)
            .keep_alive_while_idle(true)
            .connect_lazy();
        let client = RaftTransportClient::new(channel);
        clients.insert(key, client.clone());
        Ok(client)
    }
}

impl GroupRouter for GrpcRouter {
    async fn call(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        rpc: Rpc,
        option: RPCOption,
    ) -> Result<RpcReply, Unreachable<TypeConfig>> {
        let send = async {
            let mut client = self.client(from, target)?;
            macro_rules! unary {
                ($variant:ident, $method:ident, $rpc:expr) => {{
                    let payload = encode($rpc)?;
                    let reply = client.$method(RaftRequest { group_id, payload }).await?;
                    RpcReply::$variant(decode(&reply.into_inner().payload)?)
                }};
            }
            Ok::<_, Status>(match rpc {
                Rpc::PeerInfo => unary!(PeerInfo, peer_info, &()),
                Rpc::AppendEntries(rpc) => unary!(AppendEntries, append_entries, &rpc),
                Rpc::Vote(rpc) => unary!(Vote, vote, &rpc),
                Rpc::PreVote(rpc) => unary!(PreVote, pre_vote, &rpc),
                Rpc::TransferLeader(rpc) => unary!(TransferLeader, transfer_leader, &rpc),
                Rpc::InstallSnapshot(vote, snapshot) => {
                    let payload = encode(&(vote, snapshot.meta))?;
                    let parts = snapshot_parts(group_id, payload, snapshot.snapshot.into_inner());
                    let reply = client.install_snapshot(parts).await?;
                    RpcReply::InstallSnapshot(decode(&reply.into_inner().payload)?)
                }
            })
        };
        let reply = timeout(option.hard_ttl(), send).await;
        reply
            .map_err(|e| Unreachable::new(&e))?
            .map_err(|e| Unreachable::new(&e))
    }

    fn lane(&self, lane: Lane) -> Self {
        Self {
            lane,
            ..self.clone()
        }
    }

    fn snapshot_hub(&self) -> Option<&SnapshotHub> {
        Some(&self.snapshots)
    }
}

pub struct DispatchTarget {
    pub(crate) raft: MatchRaft,
    pub(crate) snapshot_dir: Option<PathBuf>,
}

pub type DispatchTable = Arc<RwLock<HashMap<GroupId, Arc<DispatchTarget>>>>;

struct RaftService(DispatchTable);

impl RaftService {
    fn group(&self, group_id: GroupId) -> Result<Arc<DispatchTarget>, Status> {
        let group = self.0.read().get(&group_id).cloned();
        group.ok_or_else(|| Status::not_found(format!("group {group_id} not found")))
    }

    async fn unary<T: DeserializeOwned>(
        &self,
        request: Request<RaftRequest>,
        rpc: impl FnOnce(T) -> Rpc,
    ) -> RpcResult {
        let RaftRequest { group_id, payload } = request.into_inner();
        let group = self.group(group_id)?;
        serve(&group, rpc(decode(&payload)?)).await
    }
}

async fn serve(group: &DispatchTarget, rpc: Rpc) -> RpcResult {
    let reply = rpc.serve(&group.raft).await.map_err(Status::internal)?;
    let payload = encode(&reply)?;
    Ok(Response::new(RaftReply { payload }))
}

#[tonic::async_trait]
impl RaftTransport for RaftService {
    async fn peer_info(&self, request: Request<RaftRequest>) -> RpcResult {
        self.unary(request, |()| Rpc::PeerInfo).await
    }

    async fn append_entries(&self, request: Request<RaftRequest>) -> RpcResult {
        self.unary(request, Rpc::AppendEntries).await
    }

    async fn vote(&self, request: Request<RaftRequest>) -> RpcResult {
        self.unary(request, Rpc::Vote).await
    }

    async fn pre_vote(&self, request: Request<RaftRequest>) -> RpcResult {
        self.unary(request, Rpc::PreVote).await
    }

    async fn transfer_leader(&self, request: Request<RaftRequest>) -> RpcResult {
        self.unary(request, Rpc::TransferLeader).await
    }

    async fn install_snapshot(&self, request: Request<Streaming<SnapshotPart>>) -> RpcResult {
        let mut parts = request.into_inner();
        let Some(Part::Header(header)) = parts.message().await?.and_then(|p| p.part) else {
            return Err(Status::invalid_argument("snapshot header expected"));
        };
        let group = self.group(header.group_id)?;
        let (vote, meta) = decode(&header.payload)?;
        let data = receive_snapshot(&mut parts, &header, group.snapshot_dir.clone()).await?;
        serve(&group, Rpc::InstallSnapshot(vote, from_parts(meta, data))).await
    }
}

pub async fn spawn_grpc_server(
    bind_addr: SocketAddr,
    groups: DispatchTable,
) -> io::Result<(SocketAddr, JoinHandle<()>)> {
    let incoming = TcpIncoming::bind(bind_addr)?.with_nodelay(Some(true));
    let local_addr = incoming.local_addr()?;
    let service = RaftTransportServer::new(RaftService(groups));
    let server = Server::builder()
        .initial_stream_window_size(STREAM_WINDOW)
        .initial_connection_window_size(CONNECTION_WINDOW)
        .http2_keepalive_interval(Some(KEEPALIVE_INTERVAL))
        .http2_keepalive_timeout(Some(KEEPALIVE_TIMEOUT))
        .add_service(service.max_decoding_message_size(MAX_MESSAGE))
        .serve_with_incoming_shutdown(incoming, std::future::pending());
    let handle = tokio::spawn(async move {
        if let Err(e) = server.await {
            tracing::error!("Raft gRPC server on {local_addr} stopped: {e}");
        }
    });
    Ok((local_addr, handle))
}
