//! Multi-Raft network abstractions (`GroupRouter`, `RaftNetworkV2` adapter) plus
//! in-memory fault-injectable and native binary TCP transports.

pub mod memory;
pub mod tcp;

use std::future::Future;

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

/// Wire-serializable Raft RPC request envelope routed by `GroupId` (`MarketId`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RaftWireRequest {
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
    FullSnapshot {
        group_id: GroupId,
        vote: Vote,
        meta: SnapshotMeta,
        data: Vec<u8>,
    },
    TransferLeader {
        group_id: GroupId,
        req: TransferLeaderRequest<TypeConfig>,
    },
}

/// Wire-serializable Raft RPC response envelope.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RaftWireResponse {
    AppendEntries(Result<AppendReply, String>),
    Vote(Result<VoteResponse<TypeConfig>, String>),
    PreVote(Result<VoteResponse<TypeConfig>, String>),
    FullSnapshot(Result<SnapshotResponse<TypeConfig>, String>),
    TransferLeader(Result<TransferLeaderResponse<TypeConfig>, String>),
}

/// Shared transport router used by all Raft groups hosted on a node.
pub trait GroupRouter: Clone + Send + Sync + 'static {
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

/// Binds a shared `GroupRouter` to a specific `(from, target, group_id)` implementing `RaftNetworkV2`.
#[derive(Clone)]
pub struct GroupNetworkAdapter<R: GroupRouter> {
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
        self.router
            .append_entries(self.from, self.target, self.group_id, rpc, option)
            .await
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
        self.router
            .full_snapshot(self.from, self.target, self.group_id, vote, snapshot, cancel, option)
            .await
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

/// Factory creating per-target `GroupNetworkAdapter` instances for one `(node_id, group_id)`.
#[derive(Clone)]
pub struct GroupNetworkFactory<R: GroupRouter> {
    router: R,
    from: NodeId,
    group_id: GroupId,
}

impl<R: GroupRouter> GroupNetworkFactory<R> {
    pub fn new(router: R, from: NodeId, group_id: GroupId) -> Self {
        Self {
            router,
            from,
            group_id,
        }
    }
}

impl<R: GroupRouter> RaftNetworkFactory<TypeConfig> for GroupNetworkFactory<R> {
    type Network = GroupNetworkAdapter<R>;

    async fn new_client(&mut self, target: NodeId, _node: &BasicNode) -> Self::Network {
        GroupNetworkAdapter {
            router: self.router.clone(),
            from: self.from,
            target,
            group_id: self.group_id,
        }
    }
}
