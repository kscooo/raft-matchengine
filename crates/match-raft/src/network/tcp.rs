use std::collections::HashMap;
use std::future::Future;
use std::io::{self, Cursor};
use std::net::SocketAddr;
use std::sync::Arc;

use super::{Lane, PeerInfo};
use futures::TryStreamExt;
use match_telemetry::{Telemetry, monotonic_ns};
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use parking_lot::RwLock;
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
    outbound: mpsc::Sender<(u64, tokio::time::Instant, Vec<u8>)>,
    pending: Pending,
    next: AtomicU64,
    capacity: Semaphore,
}

impl Connection {
    async fn connect(addr: SocketAddr) -> io::Result<Arc<Self>> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        let (mut reader, mut writer) = stream.into_split();
        let (outbound, mut queue) =
            mpsc::channel::<(u64, tokio::time::Instant, Vec<u8>)>(MAX_IN_FLIGHT);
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
                while let Some((id, deadline, bytes)) = queue.recv().await {
                    if !calls.lock().contains_key(&id) {
                        continue;
                    }
                    if !matches!(
                        tokio::time::timeout_at(deadline, write_frame(&mut writer, &bytes)).await,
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
        let bytes = rmp_serde::to_vec(&(id, req)).map_err(io::Error::other)?;
        let (tx, rx) = oneshot::channel();
        self.pending.lock().insert(id, (req.group_id(), tx));
        let _guard = InFlight {
            id,
            pending: &self.pending,
        };
        self.outbound
            .send((id, deadline, bytes))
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
        let req = RaftWireRequest::FullSnapshot {
            group_id,
            vote,
            meta: snapshot.meta,
            data: snapshot.snapshot.into_inner().to_vec(),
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

pub async fn spawn_tcp_server(
    bind_addr: SocketAddr,
    groups: Arc<RwLock<HashMap<GroupId, MatchRaft>>>,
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

async fn serve_connection(
    stream: TcpStream,
    groups: Arc<RwLock<HashMap<GroupId, MatchRaft>>>,
) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let (reader, mut writer) = stream.into_split();
    let incoming = futures::stream::try_unfold(reader, |mut reader| async move {
        let frame = read_frame(&mut reader).await?;
        Ok::<_, io::Error>(Some((frame, reader)))
    });
    let replies = incoming
        .map_ok(|frame| {
            let groups = groups.clone();
            async move {
                let (id, req): (u64, RaftWireRequest) =
                    rmp_serde::from_slice(&frame).map_err(io::Error::other)?;
                drop(frame);
                let group = req.group_id();
                let reply = dispatch_wire_request(&groups, req).await;
                rmp_serde::to_vec(&(id, group, reply)).map_err(io::Error::other)
            }
        })
        .try_buffer_unordered(MAX_IN_FLIGHT);
    tokio::pin!(replies);
    while let Some(frame) = replies.try_next().await? {
        write_frame(&mut writer, &frame).await?;
    }
    Ok(())
}

async fn dispatch_wire_request(
    groups: &Arc<RwLock<HashMap<GroupId, MatchRaft>>>,
    req: RaftWireRequest,
) -> RaftWireResponse {
    match req {
        RaftWireRequest::PeerInfo { group_id } => {
            let target = groups.read().get(&group_id).cloned();
            let info = match target {
                Some(raft) => raft
                    .with_state_machine(|sm| Box::pin(async move { sm.peer_info() }))
                    .await
                    .map_err(|e| e.to_string()),
                None => Err(format!("group {group_id} not found")),
            };
            RaftWireResponse::PeerInfo(info)
        }
        RaftWireRequest::AppendEntries { group_id, rpc } => {
            let maybe = groups.read().get(&group_id).cloned();
            match maybe {
                Some(raft) => match raft.append_entries(rpc).await {
                    Ok(r) => RaftWireResponse::AppendEntries(Ok(AppendReply::from(r))),
                    Err(e) => RaftWireResponse::AppendEntries(Err(e.to_string())),
                },
                None => RaftWireResponse::AppendEntries(Err(format!("group {group_id} not found"))),
            }
        }
        RaftWireRequest::Vote { group_id, rpc } => {
            let maybe = groups.read().get(&group_id).cloned();
            match maybe {
                Some(raft) => match raft.vote(rpc).await {
                    Ok(r) => RaftWireResponse::Vote(Ok(r)),
                    Err(e) => RaftWireResponse::Vote(Err(e.to_string())),
                },
                None => RaftWireResponse::Vote(Err(format!("group {group_id} not found"))),
            }
        }
        RaftWireRequest::PreVote { group_id, rpc } => {
            let maybe = groups.read().get(&group_id).cloned();
            match maybe {
                Some(raft) => match raft.pre_vote(rpc).await {
                    Ok(r) => RaftWireResponse::PreVote(Ok(r)),
                    Err(e) => RaftWireResponse::PreVote(Err(e.to_string())),
                },
                None => RaftWireResponse::PreVote(Err(format!("group {group_id} not found"))),
            }
        }
        RaftWireRequest::FullSnapshot {
            group_id,
            vote,
            meta,
            data,
        } => {
            let maybe = groups.read().get(&group_id).cloned();
            match maybe {
                Some(raft) => {
                    let snap = Snapshot {
                        meta,
                        snapshot: Cursor::new(data.into()),
                    };
                    match raft.install_full_snapshot(vote, snap).await {
                        Ok(r) => RaftWireResponse::FullSnapshot(Ok(r)),
                        Err(e) => RaftWireResponse::FullSnapshot(Err(e.to_string())),
                    }
                }
                None => RaftWireResponse::FullSnapshot(Err(format!("group {group_id} not found"))),
            }
        }
        RaftWireRequest::TransferLeader { group_id, req } => {
            let maybe = groups.read().get(&group_id).cloned();
            match maybe {
                Some(raft) => match raft.handle_transfer_leader(req).await {
                    Ok(r) => RaftWireResponse::TransferLeader(Ok(r)),
                    Err(e) => RaftWireResponse::TransferLeader(Err(e.to_string())),
                },
                None => {
                    RaftWireResponse::TransferLeader(Err(format!("group {group_id} not found")))
                }
            }
        }
    }
}
