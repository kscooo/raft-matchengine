use super::*;
use match_core::PublicMarketEvent;
use match_raft::MarketDataSink;
use std::sync::atomic::AtomicU64;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learners_offload_snapshots_and_market_data_without_affecting_quorum() {
    let dir = tempdir().unwrap();
    let router = InMemoryRouter::default();
    let mq = MemoryDownstream::new();
    let counts = Arc::new([const { AtomicU64::new(0) }; 2]);
    let counted = counts.clone();
    let market_data: MarketDataSink = Arc::new(move |_, events| {
        for event in events {
            let deltas = matches!(event, PublicMarketEvent::BookLevelDelta { .. });
            counted[usize::from(deltas)].fetch_add(1, SeqCst);
        }
    });
    let opts = |role| GroupOptions {
        max_in_snapshot_log_to_keep: 5,
        snapshot_schedule: Some(SnapshotSchedule {
            min_interval: Duration::ZERO,
            wal_bytes: 1,
            ..Default::default()
        }),
        ..wal(&dir, role)
    };
    let mut nodes = vec![];
    let roles = CLUSTER.into_iter().chain([MarketDataLearner]);
    for (id, role) in (1..).zip(roles) {
        let mut n = node(id, &router);
        let sink = (role == MarketDataLearner).then(|| market_data.clone());
        let added = n.add_contract_group(opts(role), Some(mq.clone()), sink);
        added.await.unwrap();
        register(&n);
        nodes.push(n);
    }
    bootstrap(&nodes, 1).await;
    let first = group(&nodes[0]);
    let leader = wait_for_leader(&first.raft, WAIT).await.unwrap();
    let g = group(&nodes[leader as usize - 1]);
    for id in 1..=40 {
        g.send(match id % 4 {
            0 => market(id, Bid, 5, 500, None),
            2 => gtc(id, Ask, 10_100 + id as i64, 10),
            _ => gtc(id, Bid, 9_900 - id as i64, 10),
        })
        .await;
    }
    let count = |i: usize| counts[i].load(SeqCst);
    wait_until!(g.purged().is_some() && count(0) >= 5 && count(1) >= 20);

    router.isolate_node(5);
    for id in 41..=50 {
        g.send(gtc(id, Bid, 9_800, 10)).await;
    }
    let joiner = join(6, &router, wal(&dir, SnapshotLearner), mq.clone()).await;
    g.admit(&joiner).await;
    router.heal_node(5);
    g.settle(&nodes).await;
    g.settle(std::slice::from_ref(&joiner)).await;
    assert!(group(&joiner).snapshot_index().is_some());
    finish(nodes.into_iter().chain([joiner]), &mq).await;
}
