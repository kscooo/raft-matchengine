use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::time::Duration;

use match_core::{ContractId, MatchCommand, Side, TimeInForce};
use match_raft::{
    BatcherConfig, GroupOptions, GrpcRouter, MemoryDownstream, MultiRaftNode, NodeId, NodeRole,
    RelayConfig, StorageMode, spawn_grpc_server, wait_for_leader,
};
use match_telemetry::{Telemetry, WriteTrace};
use openraft::BasicNode;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_raft_four_contracts_converge_over_tcp() {
    let telemetry = Telemetry::new();
    let trace = WriteTrace::disabled();
    let contract_ids: Vec<ContractId> = vec![1, 2, 3, 4];
    let sinks: BTreeMap<_, _> = contract_ids
        .iter()
        .map(|&id| (id, MemoryDownstream::new()))
        .collect();

    let tmp = tempfile::tempdir().unwrap();
    let storage = StorageMode::Wal {
        root_dir: tmp.path().to_path_buf(),
        flush_batch_wait: Duration::ZERO,
    };

    let tcp_router = GrpcRouter::new(HashMap::new(), telemetry.clone());
    let mut peers: HashMap<NodeId, SocketAddr> = HashMap::new();
    let mut nodes = Vec::new();
    let mut servers = Vec::new();

    for nid in 1..=3u64 {
        let mut node =
            MultiRaftNode::new(nid, tcp_router.clone(), telemetry.clone(), trace.clone());
        let (addr, srv) =
            spawn_grpc_server("127.0.0.1:0".parse().unwrap(), node.dispatch_table.clone())
                .await
                .unwrap();
        peers.insert(nid, addr);
        tcp_router.add_peer(nid, addr);
        servers.push(srv);

        for &contract_id in &contract_ids {
            let mut opts = GroupOptions::default_for(contract_id, NodeRole::Voter, storage.clone());
            opts.batcher_config = BatcherConfig {
                queue_capacity: 1024,
                max_batch_size: 8,
                max_batch_wait: Duration::from_micros(50),
                ..Default::default()
            };
            opts.relay_config = RelayConfig {
                watermark_batch_interval: 2,
                watermark_time_interval: Duration::from_millis(15),
                enable_watermark_writeback: true,
            };
            node.add_contract_group(opts, Some(sinks[&contract_id].clone()), None)
                .await
                .unwrap();
        }
        nodes.push(node);
    }

    let voters: BTreeMap<NodeId, BasicNode> = peers
        .iter()
        .map(|(&id, addr)| (id, BasicNode::new(addr.to_string())))
        .collect();
    for &contract_id in &contract_ids {
        nodes[0]
            .bootstrap_group(contract_id, voters.clone(), BTreeMap::new())
            .await
            .unwrap();
    }

    let mut handles = Vec::new();
    for &contract_id in &contract_ids {
        let lid = wait_for_leader(
            &nodes[0].group(contract_id).unwrap().raft,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        let batcher = nodes
            .iter()
            .find(|n| n.node_id == lid)
            .unwrap()
            .group(contract_id)
            .unwrap()
            .batcher(contract_id)
            .unwrap()
            .clone();

        handles.push(tokio::spawn(async move {
            for i in 1..=60u64 {
                let side = if i % 2 == 0 { Side::Bid } else { Side::Ask };
                let price = if i % 6 == 0 {
                    10_000
                } else if side == Side::Bid {
                    9_950 - (i as i64)
                } else {
                    10_050 + (i as i64)
                };
                batcher
                    .submit(MatchCommand::PlaceLimit {
                        order_id: (contract_id as u64) * 1000 + i,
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

    tokio::time::sleep(Duration::from_millis(400)).await;

    for &contract_id in &contract_ids {
        let lid = wait_for_leader(
            &nodes[0].group(contract_id).unwrap().raft,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        let expected_hash = nodes
            .iter()
            .find(|n| n.node_id == lid)
            .unwrap()
            .group(contract_id)
            .unwrap()
            .state_machine
            .state_hash()
            .await;

        for n in &nodes {
            let sm = &n.group(contract_id).unwrap().state_machine;
            assert_eq!(sm.group_id(), contract_id);
            assert_eq!(
                sm.state_hash().await,
                expected_hash,
                "contract {contract_id} hash mismatch on node {}",
                n.node_id
            );
            assert_eq!(sm.pending_len().await, 0);
        }
        let events = sinks[&contract_id].snapshot_events();
        assert!(!events.is_empty());
        let check_id = |event: serde_json::Value| {
            let fields = event.as_object().unwrap().values().next().unwrap();
            assert_eq!(fields["contract_id"], contract_id);
            assert!(fields.get("market_id").is_none());
        };
        for event in events {
            check_id(serde_json::to_value(event).unwrap());
            if let Some(public) = event.to_public() {
                check_id(serde_json::to_value(public).unwrap());
            }
        }
    }

    for n in nodes {
        n.shutdown().await;
    }
    for s in servers {
        s.abort();
    }
}
