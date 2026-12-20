use super::*;
use match_core::{RaftPayload, RejectReason};
use match_raft::config::{Snapshot, TypeConfig, Vote};
use match_raft::network::{GroupRouter, PeerInfo};
use openraft::EntryPayload;
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use tokio::sync::Notify;

#[derive(Clone)]
struct PrefixRouter {
    inner: InMemoryRouter,
    cut: Arc<Mutex<Option<(u64, u64, u64)>>>,
    copied: Arc<Notify>,
}

impl GroupRouter for PrefixRouter {
    async fn peer_info(&self, from: u64, target: u64, group: u32) -> anyhow::Result<PeerInfo> {
        self.inner.peer_info(from, target, group).await
    }

    async fn append_entries(
        &self,
        from: u64,
        target: u64,
        group: u32,
        mut rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let cut = *self.cut.lock();
        if let Some((old, next, other)) = cut
            && from == old
            && target == next
            && let Some(pos) = rpc.entries.iter().position(|e| {
                matches!(
                    &e.payload,
                    EntryPayload::Normal(RaftPayload::Batch { contract_id: 7, .. })
                )
            })
        {
            assert!(matches!(
                rpc.entries.get(pos + 1).map(|e| &e.payload),
                Some(EntryPayload::Normal(RaftPayload::Batch {
                    contract_id: 8,
                    ..
                }))
            ));
            rpc.entries.truncate(pos + 1);
            let result = self
                .inner
                .append_entries(from, target, group, rpc, option)
                .await?;
            if result.is_ok() {
                self.inner.isolate_node(old);
                self.inner.heal_node(other);
                *self.cut.lock() = None;
                self.copied.notify_one();
                return Err(RPCError::Unreachable(Unreachable::new(
                    &std::io::Error::other("reply lost after prefix"),
                )));
            }
            return Ok(result);
        }
        self.inner
            .append_entries(from, target, group, rpc, option)
            .await
    }

    async fn vote(
        &self,
        from: u64,
        target: u64,
        group: u32,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.inner.vote(from, target, group, rpc, option).await
    }

    async fn pre_vote(
        &self,
        from: u64,
        target: u64,
        group: u32,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.inner.pre_vote(from, target, group, rpc, option).await
    }

    async fn full_snapshot(
        &self,
        from: u64,
        target: u64,
        group: u32,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        self.inner
            .full_snapshot(from, target, group, vote, snapshot, cancel, option)
            .await
    }

    async fn transfer_leader(
        &self,
        from: u64,
        target: u64,
        group: u32,
        req: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.inner
            .transfer_leader(from, target, group, req, option)
            .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_replicated_prefix_survives_election_and_retry_fills_missing_contract_once() {
    let router = PrefixRouter {
        inner: InMemoryRouter::new(Telemetry::new()),
        cut: Default::default(),
        copied: Default::default(),
    };
    let dir = tempfile::tempdir().unwrap();
    let sink = MemoryDownstream::new();
    let mut nodes = Vec::new();
    for id in 1..=3 {
        let mut node =
            MultiRaftNode::new(id, router.clone(), Telemetry::new(), WriteTrace::disabled());
        let mut opts = wal(&dir, NodeRole::Voter);
        opts.contracts = BTreeMap::from([(7, Default::default()), (8, Default::default())]);
        opts.batcher_config.max_batch_size = 2;
        opts.batcher_config.max_batch_wait = Duration::from_millis(50);
        let g = node
            .add_contract_group(opts, Some(sink.clone()), None)
            .await
            .unwrap();
        router.inner.register(id, 1, g.raft.clone());
        nodes.push(node);
    }
    let voters = (1..=3)
        .map(|i| (i, BasicNode::new(format!("n{i}"))))
        .collect();
    nodes[0]
        .bootstrap_group(1, voters, BTreeMap::new())
        .await
        .unwrap();
    let group = |id: u64| nodes[id as usize - 1].group(1).unwrap();
    let old = wait_for_leader(&group(1).raft, WAIT).await.unwrap();
    let next = old % 3 + 1;
    let other = next % 3 + 1;
    let first = group(old);
    let leader = group(next);
    let ask = limit(1, Side::Ask, 100, 20, TimeInForce::Gtc);
    let (a, b) = tokio::join!(biased;first.submit_for(7,ask),first.submit_for(8,ask));
    let end = b.unwrap().applied_log_index;
    assert_eq!(a.unwrap().applied_log_index + 1, end);
    for n in &nodes {
        wait_until!(
            n.group(1)
                .unwrap()
                .state_machine
                .confirmed_watermark()
                .await
                == end
        );
    }
    group(other).raft.runtime_config().elect(false);
    router.inner.isolate_node(other);
    *router.cut.lock() = Some((old, next, other));
    let buy = limit(777, Side::Bid, 100, 10, TimeInForce::Ioc);
    let seven = first.batcher(7).unwrap().clone();
    let eight = first.batcher(8).unwrap().clone();
    let pending =
        tokio::spawn(async move { tokio::join!(biased;seven.submit(buy),eight.submit(buy)) });
    timeout(WAIT, router.copied.notified()).await.unwrap();
    wait_until_this_node_is_leader(&leader.raft, WAIT)
        .await
        .unwrap();
    wait_until!(leader.state_machine.depth_for(7, 1).await.unwrap().1 == [(100, 10)]);
    assert_eq!(
        leader.state_machine.depth_for(8, 1).await.unwrap().1,
        [(100, 20)]
    );
    let (a, b) = tokio::join!(biased;leader.submit_for(7,buy),leader.submit_for(8,buy));
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(
        (a.rejection, a.trades_executed),
        (Some(RejectReason::DuplicateOrderId), 0)
    );
    assert_eq!((b.rejection, b.trades_executed), (None, 1));
    assert_eq!(a.applied_log_index + 1, b.applied_log_index);
    router.inner.heal_node(old);
    let (first_reply, second_reply) = timeout(WAIT, pending).await.unwrap().unwrap();
    if let Ok(r) = first_reply {
        assert_eq!((r.rejection, r.trades_executed), (None, 1));
    }
    assert!(second_reply.is_err());
    wait_until!(leader.state_machine.confirmed_watermark().await == b.applied_log_index);
    for n in &nodes {
        let sm = &n.group(1).unwrap().state_machine;
        wait_until!(sm.state_hash().await == leader.state_machine.state_hash().await);
        for id in [7, 8] {
            assert_eq!(sm.depth_for(id, 1).await.unwrap().1, [(100, 10)]);
        }
    }
    assert_eq!(
        sink.snapshot_events()
            .iter()
            .filter(|e| matches!(
                e,
                MatchEvent::TradeExecuted {
                    taker_order_id: 777,
                    ..
                }
            ))
            .count(),
        2
    );
    for n in nodes {
        n.shutdown().await;
    }
}
