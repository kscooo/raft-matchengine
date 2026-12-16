//! Native length-prefixed binary TCP transport for Multi-Raft clusters.
//!
//! Frame format: `[u32_be payload_len][bincode-encoded RaftWireRequest / RaftWireResponse]`.
//! Each peer pair reuses a persistent TCP connection (auto-reconnecting on error), avoiding
//! HTTP/2 framing and Protobuf copy overhead.

use std::collections::HashMap;
use std::future::Future;
use std::io::{self, Cursor};
use std::net::SocketAddr;
use std::sync::Arc;

use match_telemetry::{Telemetry, monotonic_ns};
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use parking_lot::RwLock;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::config::{AppendReply, GroupId, MatchRaft, NodeId, Snapshot, TypeConfig, Vote};
use crate::network::{GroupRouter, RaftWireRequest, RaftWireResponse};

async fn write_frame<W: AsyncWriteExt + Unpin>(w: &mut W, payload: &[u8]) -> io::Result<()> {
    let len = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "frame too large"))?;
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
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf).await?;
    Ok(buf)
}

/// Shared TCP client router multiplexing all Raft groups onto per-target persistent TCP streams.
#[derive(Clone)]
pub struct TcpRouter {
    peers: Arc<RwLock<HashMap<NodeId, SocketAddr>>>,
    conns: Arc<RwLock<HashMap<NodeId, Arc<Mutex<Option<TcpStream>>>>>>,
    telemetry: Arc<Telemetry>,
}

impl TcpRouter {
    pub fn new(peers: HashMap<NodeId, SocketAddr>, telemetry: Arc<Telemetry>) -> Self {
        let mut conns = HashMap::new();
        for &nid in peers.keys() {
            conns.insert(nid, Arc::new(Mutex::new(None)));
        }
        Self {
            peers: Arc::new(RwLock::new(peers)),
            conns: Arc::new(RwLock::new(conns)),
            telemetry,
        }
    }

    pub fn add_peer(&self, node_id: NodeId, addr: SocketAddr) {
        self.peers.write().insert(node_id, addr);
        self.conns
            .write()
            .entry(node_id)
            .or_insert_with(|| Arc::new(Mutex::new(None)));
    }

    async fn send_rpc(
        &self,
        target: NodeId,
        req: &RaftWireRequest,
    ) -> Result<RaftWireResponse, Unreachable<TypeConfig>> {
        let addr = *self.peers.read().get(&target).ok_or_else(|| {
            Unreachable::new(&io::Error::new(
                io::ErrorKind::NotFound,
                format!("unknown TCP peer {target}"),
            ))
        })?;

        let conn_slot = {
            let mut guard = self.conns.write();
            guard
                .entry(target)
                .or_insert_with(|| Arc::new(Mutex::new(None)))
                .clone()
        };

        let encoded = rmp_serde::to_vec(req)
            .map_err(|e| Unreachable::new(&io::Error::new(io::ErrorKind::InvalidData, e)))?;

        let mut stream_guard = conn_slot.lock().await;
        for attempt in 0..2 {
            if stream_guard.is_none() {
                let s = TcpStream::connect(addr)
                    .await
                    .map_err(|e| Unreachable::new(&e))?;
                let _ = s.set_nodelay(true);
                *stream_guard = Some(s);
            }
            let stream = stream_guard.as_mut().expect("connected");
            match async {
                write_frame(stream, &encoded).await?;
                read_frame(stream).await
            }
            .await
            {
                Ok(resp_bytes) => {
                    let resp: RaftWireResponse =
                        rmp_serde::from_slice(&resp_bytes).map_err(|e| {
                            Unreachable::new(&io::Error::new(io::ErrorKind::InvalidData, e))
                        })?;
                    return Ok(resp);
                }
                Err(e) => {
                    *stream_guard = None;
                    if attempt == 1 {
                        return Err(Unreachable::new(&e));
                    }
                }
            }
        }
        Err(Unreachable::new(&io::Error::new(
            io::ErrorKind::BrokenPipe,
            "tcp retry exhausted",
        )))
    }
}

impl GroupRouter for TcpRouter {
    async fn append_entries(
        &self,
        _from: NodeId,
        target: NodeId,
        group_id: GroupId,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let has_entries = !rpc.entries.is_empty();
        let start = monotonic_ns();
        let resp = self
            .send_rpc(target, &RaftWireRequest::AppendEntries { group_id, rpc })
            .await
            .map_err(RPCError::Unreachable)?;
        if has_entries {
            self.telemetry
                .repl_rpc_rtt_ns
                .record(monotonic_ns().saturating_sub(start));
        }
        match resp {
            RaftWireResponse::AppendEntries(Ok(reply)) => Ok(AppendResult::from(reply)),
            RaftWireResponse::AppendEntries(Err(msg)) => {
                Err(RPCError::Unreachable(Unreachable::new(&io::Error::other(msg))))
            }
            _ => Err(RPCError::Unreachable(Unreachable::new(&io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected response variant",
            )))),
        }
    }

    async fn vote(
        &self,
        _from: NodeId,
        target: NodeId,
        group_id: GroupId,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let resp = self
            .send_rpc(target, &RaftWireRequest::Vote { group_id, rpc })
            .await
            .map_err(RPCError::Unreachable)?;
        match resp {
            RaftWireResponse::Vote(Ok(v)) => Ok(v),
            RaftWireResponse::Vote(Err(msg)) => {
                Err(RPCError::Unreachable(Unreachable::new(&io::Error::other(msg))))
            }
            _ => Err(RPCError::Unreachable(Unreachable::new(&io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected vote response",
            )))),
        }
    }

    async fn pre_vote(
        &self,
        _from: NodeId,
        target: NodeId,
        group_id: GroupId,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let resp = self
            .send_rpc(target, &RaftWireRequest::PreVote { group_id, rpc })
            .await
            .map_err(RPCError::Unreachable)?;
        match resp {
            RaftWireResponse::PreVote(Ok(v)) => Ok(v),
            RaftWireResponse::PreVote(Err(msg)) => {
                Err(RPCError::Unreachable(Unreachable::new(&io::Error::other(msg))))
            }
            _ => Err(RPCError::Unreachable(Unreachable::new(&io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected pre_vote response",
            )))),
        }
    }

    async fn full_snapshot(
        &self,
        _from: NodeId,
        target: NodeId,
        group_id: GroupId,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let req = RaftWireRequest::FullSnapshot {
            group_id,
            vote,
            meta: snapshot.meta,
            data: snapshot.snapshot.into_inner(),
        };
        let send = self.send_rpc(target, &req);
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
        _from: NodeId,
        target: NodeId,
        group_id: GroupId,
        req: TransferLeaderRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        let resp = self
            .send_rpc(target, &RaftWireRequest::TransferLeader { group_id, req })
            .await
            .map_err(RPCError::Unreachable)?;
        match resp {
            RaftWireResponse::TransferLeader(Ok(r)) => Ok(r),
            RaftWireResponse::TransferLeader(Err(msg)) => {
                Err(RPCError::Unreachable(Unreachable::new(&io::Error::other(msg))))
            }
            _ => Err(RPCError::Unreachable(Unreachable::new(&io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected transfer_leader response",
            )))),
        }
    }
}

/// Spawn a TCP server that dispatches inbound Multi-Raft binary RPCs to local groups.
pub async fn spawn_tcp_server(
    bind_addr: SocketAddr,
    groups: Arc<RwLock<HashMap<GroupId, MatchRaft>>>,
) -> io::Result<(SocketAddr, JoinHandle<()>)> {
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;

    let handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let _ = stream.set_nodelay(true);
            let groups = groups.clone();
            tokio::spawn(async move {
                while let Ok(bytes) = read_frame(&mut stream).await {
                    let req = match rmp_serde::from_slice::<RaftWireRequest>(&bytes) {
                        Ok(r) => r,
                        Err(e) => {
                            tracing::warn!("tcp wire decode error: {e}");
                            break;
                        }
                    };
                    let resp = dispatch_wire_request(&groups, req).await;
                    let encoded = match rmp_serde::to_vec(&resp) {
                        Ok(b) => b,
                        Err(e) => {
                            tracing::warn!("tcp wire encode error: {e}");
                            break;
                        }
                    };
                    if write_frame(&mut stream, &encoded).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    Ok((local_addr, handle))
}

async fn dispatch_wire_request(
    groups: &Arc<RwLock<HashMap<GroupId, MatchRaft>>>,
    req: RaftWireRequest,
) -> RaftWireResponse {
    match req {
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
                        snapshot: Cursor::new(data),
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
