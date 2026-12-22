use super::*;
use match_raft::config::{AppendReply, Entry, TypeConfig};
use match_raft::network::{Rpc, RpcReply};
use openraft::EntryPayload;
use openraft::error::Unreachable;
use openraft::network::RPCOption;
use tokio::sync::Notify;

#[derive(Clone)]
struct PrefixRouter {
    inner: InMemoryRouter,
    cut: Arc<Mutex<Option<(u64, u64, u64)>>>,
    copied: Arc<Notify>,
}

fn contract_of(entry: Option<&Entry>) -> Option<u32> {
    match &entry?.payload {
        EntryPayload::Normal(RaftPayload::Batch { contract_id, .. }) => Some(*contract_id),
        _ => None,
    }
}

impl GroupRouter for PrefixRouter {
    async fn call(
        &self,
        from: u64,
        target: u64,
        group: u32,
        mut rpc: Rpc,
        option: RPCOption,
    ) -> Result<RpcReply, Unreachable<TypeConfig>> {
        let mut cut = None;
        if let Rpc::AppendEntries(append) = &mut rpc
            && let Some((old, next, other)) = *self.cut.lock()
            && (from, target) == (old, next)
            && let Some(pos) = append
                .entries
                .iter()
                .position(|e| contract_of(Some(e)) == Some(7))
        {
            assert_eq!(contract_of(append.entries.get(pos + 1)), Some(8));
            append.entries.truncate(pos + 1);
            cut = Some((old, other));
        }
        let reply = self.inner.call(from, target, group, rpc, option).await?;
        if let Some((old, other)) = cut
            && let RpcReply::AppendEntries(AppendReply::Accepted(_)) = reply
        {
            self.inner.isolate_node(old);
            self.inner.heal_node(other);
            *self.cut.lock() = None;
            self.copied.notify_one();
            let lost = std::io::Error::other("reply lost after prefix");
            return Err(Unreachable::new(&lost));
        }
        Ok(reply)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_replicated_prefix_survives_election_and_retry_fills_missing_contract_once() {
    let router = PrefixRouter {
        inner: InMemoryRouter::default(),
        cut: Default::default(),
        copied: Default::default(),
    };
    let dir = tempdir().unwrap();
    let mq = MemoryDownstream::new();
    let mut nodes = Vec::new();
    for id in 1..=3 {
        let mut n = node(id, &router);
        let mut opts = wal(&dir, Voter);
        opts.contracts = two_books();
        opts.batcher_config.max_batch_size = 2;
        opts.batcher_config.max_batch_wait = Duration::from_millis(50);
        let added = n.add_contract_group(opts, Some(mq.clone()), None);
        let raft = added.await.unwrap().raft.clone();
        router.inner.register(id, 1, raft);
        nodes.push(n);
    }
    bootstrap(&nodes, 1).await;
    let all: Vec<_> = nodes.iter().map(group).collect();
    let [old, next, other] = ring(&all).await.map(|i| all[i]);
    let ask = gtc(1, Ask, 100, 20);
    let (a, b) = tokio::join!(biased; old.on(7, ask), old.on(8, ask));
    assert_eq!(a.applied_log_index + 1, b.applied_log_index);
    old.settle(&nodes).await;

    other.elect(false);
    router.inner.isolate_node(other.node_id);
    *router.cut.lock() = Some((old.node_id, next.node_id, other.node_id));
    let buy = place(777, Bid, 100, 10, Ioc);
    let pending = async { tokio::join!(biased; old.submit_for(7, buy), old.submit_for(8, buy)) };
    let failover = async {
        timeout(WAIT, router.copied.notified()).await.unwrap();
        next.leads().await;
        wait_until!(next.depth(7).await.1 == [(100, 10)]);
        assert_eq!(next.depth(8).await.1, [(100, 20)]);
        let (a, b) = tokio::join!(biased;
            next.check_on(7, buy, Some(DuplicateOrderId), 0),
            next.check_on(8, buy, None, 1),
        );
        assert_eq!(a.applied_log_index + 1, b.applied_log_index);
        router.inner.heal_node(old.node_id);
    };
    let (replies, ()) = tokio::join!(timeout(WAIT * 2, pending), failover);
    let (first, second) = replies.unwrap();
    if let Ok(r) = first {
        assert_eq!((r.rejection, r.trades_executed), (None, 1));
    }
    assert!(second.is_err());
    next.settle(&nodes).await;
    for contract in [7, 8] {
        assert_eq!(next.depth(contract).await.1, [(100, 10)]);
    }
    assert_eq!(only("trade 777", &mq).len(), 2);
    stop(nodes).await;
}
