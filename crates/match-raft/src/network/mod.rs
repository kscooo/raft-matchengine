pub mod memory;
pub mod tcp;

use match_core::RaftPayload;
use match_telemetry::{GroupMetrics, TraceRecord, WriteTrace, monotonic_ns};
use openraft::EntryPayload;
use openraft::entry::RaftEntry;
use parking_lot::Mutex;
use std::future::Future;
use std::sync::Arc;

use openraft::BasicNode;
use openraft::error::{RPCError, ReplicationClosed, StreamingError};
use openraft::network::v2::RaftNetworkV2;
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use serde::{Deserialize, Serialize};

use crate::config::{AppendReply, GroupId, NodeId, Snapshot, SnapshotMeta, TypeConfig, Vote};
use crate::state_machine::NodeRole;
use crate::storage::SnapshotHub;

pub type PeerInfo = (NodeId, NodeRole, [u8; 32]);

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq, Hash)]
pub enum Lane {
    #[default]
    Replication,
    Heartbeat,
    Snapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RaftWireRequest {
    PeerInfo {
        group_id: GroupId,
    },
    AppendEntries {
        group_id: GroupId,
        rpc: AppendEntriesRequest<TypeConfig>,
    },
    Vote {
        group_id: GroupId,
        rpc: VoteRequest<TypeConfig>,
    },
    PreVote {
        group_id: GroupId,
        rpc: VoteRequest<TypeConfig>,
    },
    TransferLeader {
        group_id: GroupId,
        req: TransferLeaderRequest<TypeConfig>,
    },
    SnapshotStream {
        group_id: GroupId,
        vote: Vote,
        meta: SnapshotMeta,
        len: u64,
        #[serde(skip)]
        data: bytes::Bytes,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RaftWireResponse {
    PeerInfo(Result<PeerInfo, String>),
    AppendEntries(Result<AppendReply, String>),
    Vote(Result<VoteResponse<TypeConfig>, String>),
    PreVote(Result<VoteResponse<TypeConfig>, String>),
    FullSnapshot(Result<SnapshotResponse<TypeConfig>, String>),
    TransferLeader(Result<TransferLeaderResponse<TypeConfig>, String>),
}

impl RaftWireRequest {
    fn group_id(&self) -> GroupId {
        match self {
            Self::PeerInfo { group_id }
            | Self::AppendEntries { group_id, .. }
            | Self::Vote { group_id, .. }
            | Self::PreVote { group_id, .. }
            | Self::SnapshotStream { group_id, .. }
            | Self::TransferLeader { group_id, .. } => *group_id,
        }
    }
}

pub trait GroupRouter: Clone + Send + Sync + 'static {
    fn lane(&self, _lane: Lane) -> Self {
        self.clone()
    }

    fn peer_info(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
    ) -> impl Future<Output = anyhow::Result<PeerInfo>> + Send;

    fn snapshot_hub(&self) -> Option<&SnapshotHub> {
        None
    }

    fn append_entries(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> impl Future<Output = Result<AppendResult<TypeConfig>, RPCError<TypeConfig>>> + Send;

    fn vote(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> impl Future<Output = Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>>> + Send;

    fn pre_vote(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> impl Future<Output = Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>>> + Send;

    #[allow(clippy::too_many_arguments)]
    fn full_snapshot(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        option: RPCOption,
    ) -> impl Future<Output = Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>>> + Send;

    fn transfer_leader(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        req: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> impl Future<Output = Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>>> + Send;
}

pub(crate) struct ReplicationObserver {
    pub node_id: NodeId,
    pub group_id: GroupId,
    pub metrics: Arc<GroupMetrics>,
    pub trace: Arc<WriteTrace>,
    pub pending: Mutex<Option<(u64, u64)>>,
}

impl ReplicationObserver {
    fn first_send(&self, rpc: &AppendEntriesRequest<TypeConfig>, now: u64) {
        let mut pending = self.pending.lock();
        if let Some((id,start))=*pending && rpc.entries.iter().any(|e| matches!(&e.payload,EntryPayload::Normal(RaftPayload::Batch {trace_batch_id,..}) if *trace_batch_id==id)) {
            *pending=None;
            drop(pending);
            self.metrics.submit_to_first_rpc_ns.record(now.saturating_sub(start));
        }
    }
}

#[derive(Clone)]
pub struct GroupNetworkAdapter<R: GroupRouter> {
    observer: Arc<ReplicationObserver>,
    router: R,
    from: NodeId,
    target: NodeId,
    group_id: GroupId,
}

impl<R: GroupRouter> RaftNetworkV2<TypeConfig> for GroupNetworkAdapter<R> {
    type SnapshotData = crate::config::SnapshotData;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let span = rpc
            .entries
            .first()
            .zip(rpc.entries.last())
            .map(|(first, last)| {
                let now = monotonic_ns();
                self.observer.first_send(&rpc, now);
                (first.index(), last.index(), now)
            });
        let result = self
            .router
            .append_entries(self.from, self.target, self.group_id, rpc, option)
            .await;
        if let Some((first_index, last_index, start_ns)) = span {
            let end_ns = monotonic_ns();
            self.observer
                .metrics
                .replication_rpc_ns
                .record(end_ns.saturating_sub(start_ns));
            self.observer.trace.record_span(TraceRecord {
                node_id: self.from,
                peer_id: Some(self.target),
                group_id: self.group_id,
                contract_id: None,
                phase: if result.is_ok() {
                    "replication_rpc"
                } else {
                    "replication_rpc_error"
                },
                first_index,
                last_index,
                trace_batch_id: 0,
                start_ns,
                end_ns,
            });
        }
        result
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.router
            .vote(self.from, self.target, self.group_id, rpc, option)
            .await
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.router
            .pre_vote(self.from, self.target, self.group_id, rpc, option)
            .await
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + openraft::OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let started = monotonic_ns();
        let result = self
            .router
            .full_snapshot(
                self.from,
                self.target,
                self.group_id,
                vote,
                snapshot,
                cancel,
                option,
            )
            .await;
        self.observer
            .metrics
            .snapshot_rpc_ns
            .record(monotonic_ns().saturating_sub(started));
        if result.is_err() {
            self.observer
                .metrics
                .snapshot_rpc_errors
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        result
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.router
            .transfer_leader(self.from, self.target, self.group_id, req, option)
            .await
    }
}

#[derive(Clone)]
pub struct GroupNetworkFactory<R: GroupRouter> {
    router: R,
    observer: Arc<ReplicationObserver>,
}

impl<R: GroupRouter> GroupNetworkFactory<R> {
    pub(crate) fn new(router: R, observer: Arc<ReplicationObserver>) -> Self {
        Self { router, observer }
    }
}

impl<R: GroupRouter> RaftNetworkFactory<TypeConfig> for GroupNetworkFactory<R> {
    type Network = GroupNetworkAdapter<R>;

    async fn new_client(&mut self, target: NodeId, _node: &BasicNode) -> Self::Network {
        GroupNetworkAdapter {
            router: self.router.clone(),
            from: self.observer.node_id,
            target,
            group_id: self.observer.group_id,
            observer: self.observer.clone(),
        }
    }

    async fn new_heartbeat_client(&mut self, target: NodeId, node: &BasicNode) -> Self::Network {
        GroupNetworkAdapter {
            router: self.router.lane(Lane::Heartbeat),
            ..self.new_client(target, node).await
        }
    }

    async fn new_snapshot_client(&mut self, target: NodeId, node: &BasicNode) -> Self::Network {
        GroupNetworkAdapter {
            router: self.router.lane(Lane::Snapshot),
            ..self.new_client(target, node).await
        }
    }
}
