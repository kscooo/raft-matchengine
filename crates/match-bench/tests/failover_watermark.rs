//! E2E test: Voting Follower delayed watermark gating + Leader crash failover with zero event loss.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use match_core::{MatchCommand, Side, TimeInForce};
use match_raft::{
    BatcherConfig, DownstreamSink, GroupOptions, InMemoryRouter, MemoryDownstream, MultiRaftNode,
    NodeId, NodeRole, RelayConfig, StorageMode, wait_for_leader,
};
use match_telemetry::{Telemetry, WriteTrace};
use openraft::BasicNode;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_failover_drains_pending_with_zero_downstream_loss() {
    let telemetry = Telemetry::new();
    let trace = WriteTrace::disabled();
    let router = InMemoryRouter::new(telemetry.clone());
    let downstream = MemoryDownstream::new();
    let market_id = 1u32;

    let tmp = tempfile::tempdir().unwrap();
    let storage = StorageMode::Wal {
        root_dir: tmp.path().to_path_buf(),
        flush_batch_wait: Duration::ZERO,
    };

    let mut nodes = Vec::new();
    for nid in 1..=3u64 {
        let mut node = MultiRaftNode::new(nid, router.clone(), telemetry.clone(), trace.clone());
        let mut opts = GroupOptions::default_for(market_id, NodeRole::Voter, storage.clone());
        opts.heartbeat_interval_ms = 50;
        opts.election_timeout_min_ms = 150;
        opts.election_timeout_max_ms = 300;
        opts.batcher_config = BatcherConfig {
            queue_capacity: 1024,
            max_batch_size: 1,
            max_batch_wait: Duration::ZERO,
        };
        opts.relay_config = RelayConfig {
            watermark_batch_interval: 1,
            watermark_time_interval: Duration::from_millis(10),
            enable_watermark_writeback: true,
        };
        let g = node
            .add_market_group(
                opts,
                Some(downstream.clone() as Arc<dyn DownstreamSink>),
                None,
            )
            .await
            .unwrap();
        router.register(nid, market_id, g.raft.clone());
        nodes.push(node);
    }

    let voters: BTreeMap<NodeId, BasicNode> = (1..=3)
        .map(|id| (id, BasicNode::new(format!("node-{id}"))))
        .collect();
    nodes[0]
        .bootstrap_market(market_id, voters, BTreeMap::new())
        .await
        .unwrap();

    let old_leader_id = wait_for_leader(
        &nodes[0].group(market_id).unwrap().raft,
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    let old_leader_idx = nodes
        .iter()
        .position(|n| n.node_id == old_leader_id)
        .unwrap();

    // Phase 1: submit 5 orders with downstream healthy -> watermark advances, followers execute them.
    for i in 1..=5u64 {
        nodes[old_leader_idx]
            .group(market_id)
            .unwrap()
            .submit(MatchCommand::PlaceLimit {
                order_id: i,
                user_id: 100 + i,
                side: Side::Ask,
                price: 10_000 + (i as i64) * 10,
                qty: 10,
                tif: TimeInForce::Gtc,
                timestamp_ns: i,
            })
            .await
            .unwrap();
    }

    // Wait for Relay watermark writeback to propagate to all Voting Followers.
    tokio::time::sleep(Duration::from_millis(200)).await;
    for n in &nodes {
        if n.node_id != old_leader_id {
            let sm = &n.group(market_id).unwrap().state_machine;
            assert_eq!(sm.pending_len().await, 0, "follower should drain up to watermark");
            assert_eq!(sm.active_orders().await, 5);
        }
    }
    let wm_before_stall = nodes[old_leader_idx]
        .group(market_id)
        .unwrap()
        .state_machine
        .confirmed_watermark()
        .await;

    // Phase 2: pause downstream so Relay cannot deliver or advance watermark, then commit 5 more orders!
    downstream.set_paused(true);
    for i in 6..=10u64 {
        nodes[old_leader_idx]
            .group(market_id)
            .unwrap()
            .submit(MatchCommand::PlaceLimit {
                order_id: i,
                user_id: 200 + i,
                side: Side::Bid,
                price: 10_050, // crosses orders 1..5
                qty: 5,
                tif: TimeInForce::Gtc,
                timestamp_ns: i,
            })
            .await
            .unwrap();
    }

    // Wait for Raft replication to Voting Followers while watermark remains frozen.
    tokio::time::sleep(Duration::from_millis(150)).await;
    for n in &nodes {
        if n.node_id != old_leader_id {
            let sm = &n.group(market_id).unwrap().state_machine;
            assert!(
                sm.pending_len().await >= 5,
                "follower {} must buffer unconfirmed commands in pending, got {}",
                n.node_id,
                sm.pending_len().await
            );
            assert!(
                sm.book_applied_index().await <= wm_before_stall,
                "follower {} must NOT advance book past confirmed_watermark",
                n.node_id
            );
        }
    }

    // Phase 3: isolate old Leader (simulating crash before Relay delivered orders 6..10) & unpause downstream.
    router.isolate_node(old_leader_id);
    downstream.set_paused(false);

    let survivor_idx = nodes
        .iter()
        .position(|n| n.node_id != old_leader_id)
        .unwrap();
    let mut new_leader_id = old_leader_id;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if let Ok(lid) = wait_for_leader(
            &nodes[survivor_idx].group(market_id).unwrap().raft,
            Duration::from_millis(300),
        )
        .await
            && lid != old_leader_id
        {
            new_leader_id = lid;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_ne!(new_leader_id, old_leader_id, "new leader must be elected");

    let new_leader_idx = nodes
        .iter()
        .position(|n| n.node_id == new_leader_id)
        .unwrap();

    // Submit 3 more orders to new Leader.
    for i in 11..=13u64 {
        nodes[new_leader_idx]
            .group(market_id)
            .unwrap()
            .submit(MatchCommand::PlaceLimit {
                order_id: i,
                user_id: 300 + i,
                side: Side::Bid,
                price: 9_900,
                qty: 7,
                tif: TimeInForce::Gtc,
                timestamp_ns: i,
            })
            .await
            .unwrap();
    }

    // Heal old Leader and wait for full cluster convergence & watermark catch-up.
    router.heal_node(old_leader_id);
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Verify zero gaps in downstream sequence!
    let max_seq = downstream
        .assert_contiguous_no_gaps()
        .expect("downstream must have strictly contiguous seqs with zero loss");
    assert!(max_seq > 10, "expected full event sequence delivered, got {max_seq}");

    // Verify all 3 Voting nodes have identical OrderBook SHA-256 hash and empty pending queues.
    let expected_hash = nodes[new_leader_idx]
        .group(market_id)
        .unwrap()
        .state_machine
        .state_hash()
        .await;
    for n in &nodes {
        let sm = &n.group(market_id).unwrap().state_machine;
        assert_eq!(sm.pending_len().await, 0, "node {} pending not drained", n.node_id);
        assert_eq!(
            sm.state_hash().await,
            expected_hash,
            "node {} state hash diverged after failover",
            n.node_id
        );
    }

    for n in nodes {
        n.shutdown().await;
    }
}
