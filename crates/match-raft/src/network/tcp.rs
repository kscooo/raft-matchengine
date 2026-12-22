use std::collections::HashMap;
use std::future::Future;
use std::io::{self, Cursor};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use super::{Lane, PeerInfo};
use crate::storage::snapshot::{CHUNK, SnapshotSpool};
use bytes::Bytes;
use futures::TryStreamExt;
use match_telemetry::{Telemetry, monotonic_ns};
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use parking_lot::RwLock;
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Semaphore, mpsc, oneshot};

const MAX_FRAME: usize = 256 * 1024 * 1024;
const MAX_IN_FLIGHT: usize = 128;
use tokio::task::JoinHandle;

use crate::config::{AppendReply, GroupId, MatchRaft, NodeId, Snapshot, TypeConfig, Vote};
use crate::network::{GroupRouter, RaftWireRequest, RaftWireResponse};

async fn write_frame<W: AsyncWriteExt + Unpin>(w: &mut W, payload: &[u8]) -> io::Result<()> {
    if payload.len() > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let len = payload.len() as u32;
    if payload.len() >= 64 * 1024 {
        w.write_all(&len.to_be_bytes()).await?;
        w.write_all(payload).await?;
        return w.flush().await;
    }
    let mut frame = Vec::with_capacity(4 + payload.len());
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(payload);
    w.write_all(&frame).await?;
    w.flush().await
}

async fn read_frame<R: AsyncReadExt + Unpin>(r: &mut R) -> io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    r.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf).await?;
    Ok(buf)
}

struct Outbound {
    id: u64,
    deadline: tokio::time::Instant,
    frame: Vec<u8>,
    body: Option<Bytes>,
}

impl Outbound {
    async fn write(&self, writer: &mut (impl AsyncWriteExt + Unpin)) -> io::Result<()> {
        write_frame(writer, &self.frame).await?;
        if let Some(body) = &self.body {
            let mut digest = Sha256::new().chain_update(&self.frame);
            for chunk in body.chunks(CHUNK) {
                digest.update(chunk);
                write_frame(writer, chunk).await?;
            }
            writer.write_all(&digest.finalize()).await?;
            writer.flush().await?;
        }
        Ok(())
    }
}

async fn receive_snapshot(
    reader: &mut (impl AsyncReadExt + Unpin),
    frame: &[u8],
    mut left: u64,
    mut spool: Option<SnapshotSpool>,
) -> io::Result<Bytes> {
    if left == 0 || left > (8u64 << 30) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid snapshot size",
        ));
    }
    let mut digest = Sha256::new().chain_update(frame);
    let mut buf = vec![0; left.min(CHUNK as u64) as usize];
    while left != 0 {
        let n = left.min(CHUNK as u64) as usize;
        if reader.read_u32().await? as usize != n {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "wrong snapshot chunk length",
            ));
        }
        reader.read_exact(&mut buf[..n]).await?;
        digest.update(&buf[..n]);
        if let Some(spool) = &mut spool {
            spool.append(&buf[..n]).await?;
        }
        left -= n as u64;
    }
    let mut checksum = [0; 32];
    reader.read_exact(&mut checksum).await?;
    if checksum[..] != digest.finalize()[..] {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot transfer checksum mismatch",
        ));
    }
    match spool {
        Some(spool) => spool.finish().await,
        None => Ok(Bytes::new()),
    }
}

type Pending = Arc<parking_lot::Mutex<HashMap<u64, (GroupId, oneshot::Sender<RaftWireResponse>)>>>;
type Slots = HashMap<(NodeId, NodeId, Lane), Arc<Mutex<Option<Arc<Connection>>>>>;

struct InFlight<'a> {
    id: u64,
    pending: &'a Pending,
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.pending.lock().remove(&self.id);
    }
}

struct Connection {
    outbound: mpsc::Sender<Outbound>,
    pending: Pending,
    next: AtomicU64,
    capacity: Semaphore,
}

impl Connection {
    async fn connect(addr: SocketAddr) -> io::Result<Arc<Self>> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        let (mut reader, mut writer) = stream.into_split();
        let (outbound, mut queue) = mpsc::channel::<Outbound>(MAX_IN_FLIGHT);
        let pending: Pending = Default::default();
        let calls = pending.clone();
        tokio::spawn(async move {
            let read = async {
                while let Ok(bytes) = read_frame(&mut reader).await {
                    let Ok((id, group, reply)) =
                        rmp_serde::from_slice::<(u64, GroupId, RaftWireResponse)>(&bytes)
                    else {
                        break;
                    };
                    if let Some((expected, tx)) = calls.lock().remove(&id) {
                        if expected != group {
                            break;
                        }
                        let _ = tx.send(reply);
                    }
                }
            };
            let write = async {
                while let Some(call) = queue.recv().await {
                    if !calls.lock().contains_key(&call.id) {
                        continue;
                    }
                    if !matches!(
                        tokio::time::timeout_at(call.deadline, call.write(&mut writer)).await,
                        Ok(Ok(()))
                    ) {
                        break;
                    }
                }
            };
            tokio::select! { _ = read => {}, _ = write => {} }
            queue.close();
            calls.lock().clear();
        });
        Ok(Arc::new(Self {
            outbound,
            pending,
            next: AtomicU64::new(1),
            capacity: Semaphore::new(MAX_IN_FLIGHT),
        }))
    }

    async fn request(
        &self,
        req: &RaftWireRequest,
        deadline: tokio::time::Instant,
    ) -> io::Result<RaftWireResponse> {
        let _permit = self.capacity.acquire().await.map_err(io::Error::other)?;
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let frame = rmp_serde::to_vec(&(id, req)).map_err(io::Error::other)?;
        let body = match req {
            RaftWireRequest::SnapshotStream { data, .. } => Some(data.clone()),
            _ => None,
        };
        let (tx, rx) = oneshot::channel();
        self.pending.lock().insert(id, (req.group_id(), tx));
        let _guard = InFlight {
            id,
            pending: &self.pending,
        };
        self.outbound
            .send(Outbound {
                id,
                deadline,
                frame,
                body,
            })
            .await
            .map_err(|_| io::ErrorKind::BrokenPipe)?;
        rx.await.map_err(|_| io::ErrorKind::BrokenPipe.into())
    }
}

#[derive(Clone)]
pub struct TcpRouter {
    snapshots: crate::storage::SnapshotHub,
    peers: Arc<RwLock<HashMap<NodeId, SocketAddr>>>,
    conns: Arc<RwLock<Slots>>,
    lane: Lane,
    telemetry: Arc<Telemetry>,
}

impl TcpRouter {
    pub fn new(peers: HashMap<NodeId, SocketAddr>, telemetry: Arc<Telemetry>) -> Self {
        Self {
            snapshots: Default::default(),
            peers: Arc::new(RwLock::new(peers)),
            conns: Default::default(),
            lane: Lane::Replication,
            telemetry,
        }
    }

    pub fn add_peer(&self, node_id: NodeId, addr: SocketAddr) {
        self.peers.write().insert(node_id, addr);
        self.conns
            .write()
            .retain(|&(_, target, _), _| target != node_id);
    }

    async fn send_rpc(
        &self,
        from: NodeId,
        target: NodeId,
        option: RPCOption,
        req: &RaftWireRequest,
    ) -> Result<RaftWireResponse, Unreachable<TypeConfig>> {
        let slot = self
            .conns
            .write()
            .entry((from, target, self.lane))
            .or_default()
            .clone();
        let deadline = tokio::time::Instant::now() + option.hard_ttl();
        let call = async {
            let conn = {
                let mut current = slot.lock().await;
                if let Some(conn) = current.as_ref().filter(|c| !c.outbound.is_closed()) {
                    conn.clone()
                } else {
                    let addr = *self
                        .peers
                        .read()
                        .get(&target)
                        .ok_or(io::ErrorKind::NotFound)?;
                    let conn = Connection::connect(addr).await?;
                    *current = Some(conn.clone());
                    conn
                }
            };
            conn.request(req, deadline).await
        };
        tokio::time::timeout_at(deadline, call)
            .await
            .map_err(|e| Unreachable::new(&e))?
            .map_err(|e| Unreachable::new(&e))
    }
}

impl GroupRouter for TcpRouter {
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
        match self
            .send_rpc(
                from,
                target,
                RPCOption::new(Duration::from_secs(3)),
                &RaftWireRequest::PeerInfo { group_id },
            )
            .await?
        {
            RaftWireResponse::PeerInfo(info) => info.map_err(anyhow::Error::msg),
            _ => anyhow::bail!("unexpected peer info response"),
        }
    }

    fn snapshot_hub(&self) -> Option<&crate::storage::SnapshotHub> {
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
        let has_entries = !rpc.entries.is_empty();
        let start = monotonic_ns();
        let resp = self
            .send_rpc(
                from,
                target,
                option,
                &RaftWireRequest::AppendEntries { group_id, rpc },
            )
            .await
            .map_err(RPCError::Unreachable)?;
        if has_entries {
            self.telemetry
                .repl_rpc_rtt_ns
                .record(monotonic_ns().saturating_sub(start));
        }
        match resp {
            RaftWireResponse::AppendEntries(Ok(reply)) => Ok(AppendResult::from(reply)),
            RaftWireResponse::AppendEntries(Err(msg)) => Err(RPCError::Unreachable(
                Unreachable::new(&io::Error::other(msg)),
            )),
            _ => Err(RPCError::Unreachable(Unreachable::new(&io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected response variant",
            )))),
        }
    }

    async fn vote(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let resp = self
            .send_rpc(
                from,
                target,
                option,
                &RaftWireRequest::Vote { group_id, rpc },
            )
            .await
            .map_err(RPCError::Unreachable)?;
        match resp {
            RaftWireResponse::Vote(Ok(v)) => Ok(v),
            RaftWireResponse::Vote(Err(msg)) => Err(RPCError::Unreachable(Unreachable::new(
                &io::Error::other(msg),
            ))),
            _ => Err(RPCError::Unreachable(Unreachable::new(&io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected vote response",
            )))),
        }
    }

    async fn pre_vote(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let resp = self
            .send_rpc(
                from,
                target,
                option,
                &RaftWireRequest::PreVote { group_id, rpc },
            )
            .await
            .map_err(RPCError::Unreachable)?;
        match resp {
            RaftWireResponse::PreVote(Ok(v)) => Ok(v),
            RaftWireResponse::PreVote(Err(msg)) => Err(RPCError::Unreachable(Unreachable::new(
                &io::Error::other(msg),
            ))),
            _ => Err(RPCError::Unreachable(Unreachable::new(&io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected pre_vote response",
            )))),
        }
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
        let data = snapshot.snapshot.into_inner();
        let req = RaftWireRequest::SnapshotStream {
            group_id,
            vote,
            meta: snapshot.meta,
            len: data.len() as u64,
            data,
        };
        let send = self.send_rpc(from, target, option, &req);
        let resp = tokio::select! {
            closed = cancel => return Err(StreamingError::Closed(closed)),
            res = send => res.map_err(StreamingError::Unreachable)?,
        };
        match resp {
            RaftWireResponse::FullSnapshot(Ok(r)) => Ok(r),
            RaftWireResponse::FullSnapshot(Err(msg)) => Err(StreamingError::Unreachable(
                Unreachable::new(&io::Error::other(msg)),
            )),
            _ => Err(StreamingError::Unreachable(Unreachable::new(
                &io::Error::new(io::ErrorKind::InvalidData, "unexpected snapshot response"),
            ))),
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
        let resp = self
            .send_rpc(
                from,
                target,
                option,
                &RaftWireRequest::TransferLeader { group_id, req },
            )
            .await
            .map_err(RPCError::Unreachable)?;
        match resp {
            RaftWireResponse::TransferLeader(Ok(r)) => Ok(r),
            RaftWireResponse::TransferLeader(Err(msg)) => Err(RPCError::Unreachable(
                Unreachable::new(&io::Error::other(msg)),
            )),
            _ => Err(RPCError::Unreachable(Unreachable::new(&io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected transfer_leader response",
            )))),
        }
    }
}

pub struct DispatchTarget {
    pub(crate) raft: MatchRaft,
    pub(crate) snapshot_dir: Option<PathBuf>,
}

pub type DispatchTable = Arc<RwLock<HashMap<GroupId, Arc<DispatchTarget>>>>;

pub async fn spawn_tcp_server(
    bind_addr: SocketAddr,
    groups: DispatchTable,
) -> io::Result<(SocketAddr, JoinHandle<()>)> {
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;

    let handle = tokio::spawn(async move {
        let mut clients = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                Some(_) = clients.join_next(), if !clients.is_empty() => {},
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break };
                    clients.spawn(serve_connection(stream, groups.clone()));
                }
            }
        }
    });

    Ok((local_addr, handle))
}

async fn serve_connection(stream: TcpStream, groups: DispatchTable) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let (reader, mut writer) = stream.into_split();
    let incoming = futures::stream::try_unfold(reader, |mut reader| {
        let groups = groups.clone();
        async move {
            let frame = read_frame(&mut reader).await?;
            let (id, mut req): (u64, RaftWireRequest) =
                rmp_serde::from_slice(&frame).map_err(io::Error::other)?;
            let target = groups.read().get(&req.group_id()).cloned();
            if let RaftWireRequest::SnapshotStream { len, data, .. } = &mut req {
                let spool = match &target {
                    Some(group) => Some(SnapshotSpool::new(group.snapshot_dir.clone()).await?),
                    None => None,
                };
                *data = receive_snapshot(&mut reader, &frame, *len, spool).await?;
            }
            Ok::<_, io::Error>(Some(((id, target, req), reader)))
        }
    });
    let replies = incoming
        .map_ok(|(id, target, req)| async move {
            let group = req.group_id();
            let reply = dispatch_wire_request(target.as_ref().map(|g| &g.raft), req).await;
            rmp_serde::to_vec(&(id, group, reply)).map_err(io::Error::other)
        })
        .try_buffer_unordered(MAX_IN_FLIGHT);
    tokio::pin!(replies);
    while let Some(frame) = replies.try_next().await? {
        write_frame(&mut writer, &frame).await?;
    }
    Ok(())
}

async fn dispatch_wire_request(
    target: Option<&MatchRaft>,
    req: RaftWireRequest,
) -> RaftWireResponse {
    match req {
        RaftWireRequest::PeerInfo { group_id } => {
            let info = match target {
                Some(raft) => raft
                    .with_state_machine(|sm| Box::pin(async move { sm.peer_info() }))
                    .await
                    .map_err(|e| e.to_string()),
                None => Err(format!("group {group_id} not found")),
            };
            RaftWireResponse::PeerInfo(info)
        }
        RaftWireRequest::AppendEntries { group_id, rpc } => match target {
            Some(raft) => match raft.append_entries(rpc).await {
                Ok(r) => RaftWireResponse::AppendEntries(Ok(AppendReply::from(r))),
                Err(e) => RaftWireResponse::AppendEntries(Err(e.to_string())),
            },
            None => RaftWireResponse::AppendEntries(Err(format!("group {group_id} not found"))),
        },
        RaftWireRequest::Vote { group_id, rpc } => match target {
            Some(raft) => match raft.vote(rpc).await {
                Ok(r) => RaftWireResponse::Vote(Ok(r)),
                Err(e) => RaftWireResponse::Vote(Err(e.to_string())),
            },
            None => RaftWireResponse::Vote(Err(format!("group {group_id} not found"))),
        },
        RaftWireRequest::PreVote { group_id, rpc } => match target {
            Some(raft) => match raft.pre_vote(rpc).await {
                Ok(r) => RaftWireResponse::PreVote(Ok(r)),
                Err(e) => RaftWireResponse::PreVote(Err(e.to_string())),
            },
            None => RaftWireResponse::PreVote(Err(format!("group {group_id} not found"))),
        },
        RaftWireRequest::SnapshotStream {
            group_id,
            vote,
            meta,
            data,
            ..
        } => match target {
            Some(raft) => {
                let snap = Snapshot {
                    meta,
                    snapshot: Cursor::new(data),
                };
                match raft.install_full_snapshot(vote, snap).await {
                    Ok(r) => RaftWireResponse::FullSnapshot(Ok(r)),
                    Err(e) => RaftWireResponse::FullSnapshot(Err(e.to_string())),
                }
            }
            None => RaftWireResponse::FullSnapshot(Err(format!("group {group_id} not found"))),
        },
        RaftWireRequest::TransferLeader { group_id, req } => match target {
            Some(raft) => match raft.handle_transfer_leader(req).await {
                Ok(r) => RaftWireResponse::TransferLeader(Ok(r)),
                Err(e) => RaftWireResponse::TransferLeader(Err(e.to_string())),
            },
            None => RaftWireResponse::TransferLeader(Err(format!("group {group_id} not found"))),
        },
    }
}
