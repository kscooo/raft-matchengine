use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use match_core::{MatchCommand, PublicMarketEvent, Side, TimeInForce};
use match_raft::{
    BatcherConfig, GroupOptions, InMemoryRouter, MarketDataSink, MultiRaftNode, NodeId, NodeRole,
    NoopDownstream, RelayConfig, StorageMode, wait_for_leader,
};
use match_telemetry::{Telemetry, WriteTrace};
use openraft::{BasicNode, async_runtime::WatchReceiver};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learners_offload_snapshots_and_market_data_without_affecting_quorum() {
    let telemetry = Telemetry::new();
    let trace = WriteTrace::disabled();
    let router = InMemoryRouter::new(telemetry.clone());
    let contract_id = 1u32;

    let md_trades = Arc::new(AtomicU64::new(0));
    let md_deltas = Arc::new(AtomicU64::new(0));
    let t_cb = md_trades.clone();
    let d_cb = md_deltas.clone();
    let md_sink: MarketDataSink = Arc::new(move |_idx, evs| {
        for ev in evs {
            match ev {
                PublicMarketEvent::Trade { .. } => {
                    t_cb.fetch_add(1, Ordering::Relaxed);
                }
                PublicMarketEvent::BookLevelDelta { .. } => {
                    d_cb.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    });

    let tmp = tempfile::tempdir().unwrap();
    let storage = StorageMode::Wal {
        root_dir: tmp.path().to_path_buf(),
        flush_batch_wait: Duration::ZERO,
    };

    let specs = [
        (1u64, NodeRole::Voter),
        (2u64, NodeRole::Voter),
        (3u64, NodeRole::Voter),
        (4u64, NodeRole::SnapshotLearner),
        (5u64, NodeRole::MarketDataLearner),
    ];

    let mut nodes = Vec::new();
    for (nid, role) in specs {
        let mut node = MultiRaftNode::new(nid, router.clone(), telemetry.clone(), trace.clone());
        let mut opts = GroupOptions::default_for(contract_id, role, storage.clone());
        opts.snapshot_schedule = Some(match_raft::SnapshotSchedule {
            min_interval: Duration::ZERO,
            wal_bytes: 1,
            ..Default::default()
        });
        opts.max_in_snapshot_log_to_keep = 5;
        opts.batcher_config = BatcherConfig {
            queue_capacity: 1024,
            max_batch_size: 1,
            max_batch_wait: Duration::ZERO,
            ..Default::default()
        };
        opts.relay_config = RelayConfig {
            watermark_batch_interval: 5,
            watermark_time_interval: Duration::from_millis(15),
            enable_watermark_writeback: true,
        };
        let md_opt = if role == NodeRole::MarketDataLearner {
            Some(md_sink.clone())
        } else {
            None
        };
        let g = node
            .add_contract_group(opts, Some(Arc::new(NoopDownstream)), md_opt)
            .await
            .unwrap();
        router.register(nid, contract_id, g.raft.clone());
        nodes.push(node);
    }

    let voters: BTreeMap<NodeId, BasicNode> = (1..=3)
        .map(|id| (id, BasicNode::new(format!("node-{id}"))))
        .collect();
    let learners: BTreeMap<NodeId, BasicNode> = (4..=5)
        .map(|id| (id, BasicNode::new(format!("node-{id}"))))
        .collect();
    nodes[0]
        .bootstrap_group(contract_id, voters, learners)
        .await
        .unwrap();

    let leader_id = wait_for_leader(
        &nodes[0].group(contract_id).unwrap().raft,
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    let leader_idx = nodes.iter().position(|n| n.node_id == leader_id).unwrap();

    for i in 1..=40u64 {
        let cmd = if i % 4 == 0 {
            MatchCommand::PlaceMarket {
                order_id: i,
                user_id: i,
                side: Side::Bid,
                qty: 5,
                slippage_bps: 500,
                price_limit: None,
                timestamp_ns: i,
            }
        } else {
            MatchCommand::PlaceLimit {
                order_id: i,
                user_id: i,
                side: if i % 2 == 0 { Side::Ask } else { Side::Bid },
                price: if i % 2 == 0 {
                    10_100 + (i as i64)
                } else {
                    9_900 - (i as i64)
                },
                qty: 10,
                tif: TimeInForce::Gtc,
                timestamp_ns: i,
            }
        };
        nodes[leader_idx]
            .group(contract_id)
            .unwrap()
            .submit(cmd)
            .await
            .unwrap();
    }

    let leader = nodes[leader_idx].group(contract_id).unwrap();
    tokio::time::timeout(Duration::from_secs(6), async {
        while leader.raft.metrics().borrow_watched().purged.is_none()
            || md_trades.load(Ordering::Relaxed) < 5
            || md_deltas.load(Ordering::Relaxed) < 20
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        md_trades.load(Ordering::Relaxed) >= 5,
        "MarketDataLearner should have emitted public trades"
    );
    assert!(
        md_deltas.load(Ordering::Relaxed) >= 20,
        "MarketDataLearner should have emitted public book deltas"
    );

    router.isolate_node(5);
    for i in 41..=50u64 {
        nodes[leader_idx]
            .group(contract_id)
            .unwrap()
            .submit(MatchCommand::PlaceLimit {
                order_id: i,
                user_id: i,
                side: Side::Bid,
                price: 9_800,
                qty: 10,
                tif: TimeInForce::Gtc,
                timestamp_ns: i,
            })
            .await
            .unwrap();
    }

    let mut node6 = MultiRaftNode::new(6, router.clone(), telemetry.clone(), trace.clone());
    let opts6 = GroupOptions::default_for(contract_id, NodeRole::SnapshotLearner, storage.clone());
    let g6 = node6.add_contract_group(opts6, None, None).await.unwrap();
    router.register(6, contract_id, g6.raft.clone());
    nodes[leader_idx]
        .group(contract_id)
        .unwrap()
        .raft
        .add_learner(6, BasicNode::new("node-6"), true)
        .await
        .unwrap();

    router.heal_node(5);
    let end = leader.state_machine.book_applied_index().await;
    tokio::time::timeout(Duration::from_secs(6), async {
        for n in nodes.iter().chain(std::iter::once(&node6)) {
            while n
                .group(contract_id)
                .unwrap()
                .state_machine
                .book_applied_index()
                .await
                < end
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    })
    .await
    .unwrap();
    assert!(
        node6
            .group(contract_id)
            .unwrap()
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .is_some()
    );

    let expected_hash = nodes[leader_idx]
        .group(contract_id)
        .unwrap()
        .state_machine
        .state_hash()
        .await;

    for n in nodes.iter().chain(std::iter::once(&node6)) {
        let h = n
            .group(contract_id)
            .unwrap()
            .state_machine
            .state_hash()
            .await;
        assert_eq!(
            h,
            expected_hash,
            "node {} ({:?}) state hash mismatch",
            n.node_id,
            n.group(contract_id).unwrap().role
        );
    }

    for n in nodes {
        n.shutdown().await;
    }
    node6.shutdown().await;
}
