pub mod grpc;
pub mod memory;

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use futures::TryFutureExt;
use match_core::RaftPayload;
use match_telemetry::{TraceRecord, monotonic_ns};
use openraft::entry::RaftEntry;
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::v2::RaftNetworkV2;
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::{BasicNode, EntryPayload, OptionalSend};
use serde::Serialize;

use crate::config::{
    AppendReply, GroupId, MatchRaft, NodeId, Snapshot, SnapshotData, TypeConfig, Vote,
};
use crate::observer::GroupObserver;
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

pub enum Rpc {
    PeerInfo,
    AppendEntries(AppendEntriesRequest<TypeConfig>),
    Vote(VoteRequest<TypeConfig>),
    PreVote(VoteRequest<TypeConfig>),
    TransferLeader(TransferLeaderRequest<TypeConfig>),
    InstallSnapshot(Vote, Snapshot),
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum RpcReply {
    PeerInfo(PeerInfo),
    AppendEntries(AppendReply),
    Vote(VoteResponse<TypeConfig>),
    PreVote(VoteResponse<TypeConfig>),
    TransferLeader(TransferLeaderResponse<TypeConfig>),
    InstallSnapshot(SnapshotResponse<TypeConfig>),
}

impl Rpc {
    async fn serve(self, raft: &MatchRaft) -> Result<RpcReply, String> {
        macro_rules! reply {
            ($variant:ident, $call:expr) => {
                $call
                    .await
                    .map(RpcReply::$variant)
                    .map_err(|e| e.to_string())
            };
        }
        match self {
            Self::PeerInfo => reply!(
                PeerInfo,
                raft.with_state_machine(|sm| Box::pin(async move { sm.peer_info() }))
            ),
            Self::AppendEntries(rpc) => reply!(
                AppendEntries,
                raft.append_entries(rpc).map_ok(AppendReply::from)
            ),
            Self::Vote(rpc) => reply!(Vote, raft.vote(rpc)),
            Self::PreVote(rpc) => reply!(PreVote, raft.pre_vote(rpc)),
            Self::TransferLeader(rpc) => reply!(TransferLeader, raft.handle_transfer_leader(rpc)),
            Self::InstallSnapshot(vote, snapshot) => {
                reply!(InstallSnapshot, raft.install_full_snapshot(vote, snapshot))
            }
        }
    }
}

pub trait GroupRouter: Clone + Send + Sync + 'static {
    fn call(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
        rpc: Rpc,
        option: RPCOption,
    ) -> impl Future<Output = Result<RpcReply, Unreachable<TypeConfig>>> + Send;

    fn lane(&self, _lane: Lane) -> Self {
        self.clone()
    }

    fn snapshot_hub(&self) -> Option<&SnapshotHub> {
        None
    }

    fn peer_info(
        &self,
        from: NodeId,
        target: NodeId,
        group_id: GroupId,
    ) -> impl Future<Output = anyhow::Result<PeerInfo>> + Send {
        let option = RPCOption::new(Duration::from_secs(3));
        async move {
            let reply = self.call(from, target, group_id, Rpc::PeerInfo, option);
            match reply.await? {
                RpcReply::PeerInfo(info) => Ok(info),
                other => anyhow::bail!("unexpected reply {other:?}"),
            }
        }
    }
}

#[derive(Clone)]
pub struct GroupNetwork<R> {
    router: R,
    observer: Arc<GroupObserver>,
    target: NodeId,
}

macro_rules! call {
    ($net:ident, $option:ident, $variant:ident($($rpc:expr),*)) => {{
        let (from, group_id) = ($net.observer.node_id, $net.observer.group_id);
        let rpc = Rpc::$variant($($rpc),*);
        match $net.router.call(from, $net.target, group_id, rpc, $option).await? {
            RpcReply::$variant(reply) => reply,
            other => {
                let error = io::Error::other(format!("unexpected reply {other:?}"));
                return Err(Unreachable::new(&error).into());
            }
        }
    }};
}

impl<R: GroupRouter> GroupNetwork<R> {
    pub(crate) fn new(router: R, observer: Arc<GroupObserver>) -> Self {
        let target = observer.node_id;
        Self {
            router,
            observer,
            target,
        }
    }

    fn client(&self, target: NodeId, lane: Lane) -> Self {
        Self {
            router: self.router.lane(lane),
            observer: self.observer.clone(),
            target,
        }
    }

    fn record_first_send(&self, rpc: &AppendEntriesRequest<TypeConfig>, now: u64) {
        let mut unsent = self.observer.unsent_batch.lock();
        let Some((id, start_ns)) = *unsent else {
            return;
        };
        let sent = rpc.entries.iter().any(|e| {
            matches!(&e.payload, EntryPayload::Normal(RaftPayload::Batch { trace_batch_id, .. }) if *trace_batch_id == id)
        });
        if sent {
            *unsent = None;
            let latency = &self.observer.metrics.submit_to_first_rpc_ns;
            latency.record(now.saturating_sub(start_ns));
        }
    }
}

impl<R: GroupRouter> RaftNetworkV2<TypeConfig> for GroupNetwork<R> {
    type SnapshotData = SnapshotData;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let bounds = rpc.entries.first().zip(rpc.entries.last());
        let bounds = bounds.map(|(first, last)| (first.index(), last.index()));
        let start_ns = monotonic_ns();
        if bounds.is_some() {
            self.record_first_send(&rpc, start_ns);
        }
        let result: Result<AppendReply, RPCError<TypeConfig>> =
            async { Ok(call!(self, option, AppendEntries(rpc))) }.await;
        if let Some((first, last)) = bounds {
            let phase = match result {
                Ok(_) => "replication_rpc",
                Err(_) => "replication_rpc_error",
            };
            let span = TraceRecord {
                peer_id: Some(self.target),
                ..self.observer.span(phase, first, last, start_ns)
            };
            if result.is_ok() {
                let telemetry = &self.observer.telemetry;
                telemetry.repl_rpc_rtt_ns.record(span.elapsed_ns());
            }
            let latency = &self.observer.metrics.replication_rpc_ns;
            latency.record(span.elapsed_ns());
            self.observer.trace.record_span(span);
        }
        result.map(Into::into)
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        Ok(call!(self, option, Vote(rpc)))
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        Ok(call!(self, option, PreVote(rpc)))
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let start_ns = monotonic_ns();
        let send = async { Ok(call!(self, option, InstallSnapshot(vote, snapshot))) };
        let result = tokio::select! {
            closed = cancel => Err(StreamingError::Closed(closed)),
            reply = send => reply,
        };
        let metrics = &self.observer.metrics;
        metrics.snapshot_rpc_ns.record_since(start_ns);
        if result.is_err() {
            metrics.snapshot_rpc_errors.add(1);
        }
        result
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        Ok(call!(self, option, TransferLeader(req)))
    }
}

impl<R: GroupRouter> RaftNetworkFactory<TypeConfig> for GroupNetwork<R> {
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
