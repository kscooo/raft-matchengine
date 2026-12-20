use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use match_telemetry::{Telemetry, monotonic_ns};
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use parking_lot::RwLock;

use crate::config::{GroupId, MatchRaft, NodeId, Snapshot, TypeConfig, Vote};
use crate::network::GroupRouter;

struct RouterInner {
    groups: HashMap<(NodeId, GroupId), MatchRaft>,
    isolated_nodes: HashSet<NodeId>,
    link_delay: Duration,
}

#[derive(Clone)]
pub struct InMemoryRouter {
    inner: Arc<RwLock<RouterInner>>,
    snapshots: crate::storage::SnapshotHub,
    telemetry: Arc<Telemetry>,
}

impl InMemoryRouter {
    pub fn new(telemetry: Arc<Telemetry>) -> Self {
        Self {
            snapshots: Default::default(),
            inner: Arc::new(RwLock::new(RouterInner {
                groups: HashMap::new(),
                isolated_nodes: HashSet::new(),
                link_delay: Duration::ZERO,
            })),
            telemetry,
        }
    }

    pub fn register(&self, node_id: NodeId, group_id: GroupId, raft: MatchRaft) {
        self.inner.write().groups.insert((node_id, group_id), raft);
    }

    pub fn unregister_node(&self, node_id: NodeId) {
        self.inner
            .write()
            .groups
            .retain(|&(nid, _), _| nid != node_id);
    }

    pub fn isolate_node(&self, node_id: NodeId) {
        self.inner.write().isolated_nodes.insert(node_id);
    }

    pub fn heal_node(&self, node_id: NodeId) {
        self.inner.write().isolated_nodes.remove(&node_id);
    }

    pub fn set_link_delay(&self, delay: Duration) {
        self.inner.write().link_delay = delay;
    }

    fn resolve(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
    ) -> Result<(MatchRaft, Duration), Unreachable<TypeConfig>> {
        let guard = self.inner.read();
        if guard.isolated_nodes.contains(&from) || guard.isolated_nodes.contains(&target) {
            return Err(Unreachable::new(&std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                format!("node isolated: from={from} target={target}"),
            )));
        }
        let raft = guard
            .groups
            .get(&(target, group_id))
            .cloned()
            .ok_or_else(|| {
                Unreachable::new(&std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("target not registered: node={target} group={group_id}"),
                ))
            })?;
        Ok((raft, guard.link_delay))
    }
}

impl GroupRouter for InMemoryRouter {
    async fn peer_info(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
    ) -> anyhow::Result<super::PeerInfo> {
        let (raft, _) = self.resolve(from, target, group_id)?;
        Ok(raft
            .with_state_machine(|sm| Box::pin(async move { sm.peer_info() }))
            .await?)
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
        _option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let has_entries = !rpc.entries.is_empty();
        let start = monotonic_ns();
        let (raft, delay) = self
            .resolve(from, target, group_id)
            .map_err(RPCError::Unreachable)?;
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let res = raft
            .append_entries(rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        if has_entries {
            self.telemetry
                .repl_rpc_rtt_ns
                .record(monotonic_ns().saturating_sub(start));
        }
        Ok(res)
    }

    async fn vote(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let (raft, delay) = self
            .resolve(from, target, group_id)
            .map_err(RPCError::Unreachable)?;
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        raft.vote(rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }

    async fn pre_vote(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let (raft, delay) = self
            .resolve(from, target, group_id)
            .map_err(RPCError::Unreachable)?;
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        raft.pre_vote(rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }

    async fn full_snapshot(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let (raft, delay) = self
            .resolve(from, target, group_id)
            .map_err(StreamingError::Unreachable)?;
        let data = snapshot.snapshot.into_inner();
        let rebuilt = Snapshot {
            meta: snapshot.meta,
            snapshot: Cursor::new(data),
        };
        let fut = async move {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            raft.install_full_snapshot(vote, rebuilt)
                .await
                .map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))
        };
        tokio::select! {
            closed = cancel => Err(StreamingError::Closed(closed)),
            res = fut => res,
        }
    }

    async fn transfer_leader(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        req: TransferLeaderRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        let (raft, _) = self
            .resolve(from, target, group_id)
            .map_err(RPCError::Unreachable)?;
        raft.handle_transfer_leader(req)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }
}
