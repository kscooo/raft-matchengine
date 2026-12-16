//! E2E test: Multi-Raft sharding by MarketId over native binary TCP transport.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use match_core::{MarketId, MatchCommand, Side, TimeInForce};
use match_raft::{
    BatcherConfig, GroupOptions, MultiRaftNode, NodeId, NodeRole, NoopDownstream, RelayConfig,
    StorageMode, TcpRouter, spawn_tcp_server, wait_for_leader,
};
use match_telemetry::{Telemetry, WriteTrace};
use openraft::BasicNode;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_raft_four_markets_converge_over_tcp() {
    let telemetry = Telemetry::new();
    let trace = WriteTrace::disabled();
    let market_ids: Vec<MarketId> = vec![1, 2, 3, 4];

    let tmp = tempfile::tempdir().unwrap();
    let storage = StorageMode::Wal {
        root_dir: tmp.path().to_path_buf(),
        flush_batch_wait: Duration::ZERO,
    };

    let tcp_router = TcpRouter::new(HashMap::new(), telemetry.clone());
    let mut peers: HashMap<NodeId, SocketAddr> = HashMap::new();
    let mut nodes = Vec::new();
    let mut servers = Vec::new();

    for nid in 1..=3u64 {
        let mut node =
            MultiRaftNode::new(nid, tcp_router.clone(), telemetry.clone(), trace.clone());
        let (addr, srv) =
            spawn_tcp_server("127.0.0.1:0".parse().unwrap(), node.dispatch_table.clone())
                .await
                .unwrap();
        peers.insert(nid, addr);
        tcp_router.add_peer(nid, addr);
        servers.push(srv);

        for &mid in &market_ids {
            let mut opts = GroupOptions::default_for(mid, NodeRole::Voter, storage.clone());
            opts.batcher_config = BatcherConfig {
                queue_capacity: 1024,
                max_batch_size: 8,
                max_batch_wait: Duration::from_micros(50),
            };
            opts.relay_config = RelayConfig {
                watermark_batch_interval: 2,
                watermark_time_interval: Duration::from_millis(15),
                enable_watermark_writeback: true,
            };
            node.add_market_group(opts, Some(Arc::new(NoopDownstream)), None)
                .await
                .unwrap();
        }
        nodes.push(node);
    }

    let voters: BTreeMap<NodeId, BasicNode> = peers
        .iter()
        .map(|(&id, addr)| (id, BasicNode::new(addr.to_string())))
        .collect();
    for &mid in &market_ids {
        nodes[0]
            .bootstrap_market(mid, voters.clone(), BTreeMap::new())
            .await
            .unwrap();
    }

    // Drive concurrent orders across all 4 market Raft groups simultaneously.
    let mut handles = Vec::new();
    for &mid in &market_ids {
        let lid = wait_for_leader(&nodes[0].group(mid).unwrap().raft, Duration::from_secs(5))
            .await
            .unwrap();
        let batcher = nodes
            .iter()
            .find(|n| n.node_id == lid)
            .unwrap()
            .group(mid)
            .unwrap()
            .batcher
            .clone();

        handles.push(tokio::spawn(async move {
            for i in 1..=60u64 {
                let side = if i % 2 == 0 { Side::Bid } else { Side::Ask };
                let price = if i % 6 == 0 {
                    10_000 // crossing order
                } else if side == Side::Bid {
                    9_950 - (i as i64)
                } else {
                    10_050 + (i as i64)
                };
                batcher
                    .submit(MatchCommand::PlaceLimit {
                        order_id: (mid as u64) * 1000 + i,
                        user_id: i % 10 + 1,
                        side,
                        price,
                        qty: 10,
                        tif: TimeInForce::Gtc,
                        timestamp_ns: i,
                    })
                    .await
                    .unwrap();
            }
        }));
    }

    for h in handles {
        h.await.unwrap();
    }

    // Wait for Relay watermark propagation across all 4 groups.
    tokio::time::sleep(Duration::from_millis(400)).await;

    for &mid in &market_ids {
        let lid = wait_for_leader(&nodes[0].group(mid).unwrap().raft, Duration::from_secs(5))
            .await
            .unwrap();
        let expected_hash = nodes
            .iter()
            .find(|n| n.node_id == lid)
            .unwrap()
            .group(mid)
            .unwrap()
            .state_machine
            .state_hash()
            .await;

        for n in &nodes {
            let sm = &n.group(mid).unwrap().state_machine;
            assert_eq!(
                sm.state_hash().await,
                expected_hash,
                "market {mid} hash mismatch on node {}",
                n.node_id
            );
            assert_eq!(sm.pending_len().await, 0);
        }
    }

    for n in nodes {
        n.shutdown().await;
    }
    for s in servers {
        s.abort();
    }
}
