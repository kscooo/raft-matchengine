use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use match_core::{Depth, MatchCommand, RejectReason, Side, TimeInForce};
use match_raft::{
    DownstreamSink, GroupOptions, GrpcRouter, MarketDataSink, MemoryDownstream, MultiRaftNode,
    NodeRole, S3Snapshots, wait_for_leader,
};
use tokio::time::{sleep, timeout};

use crate::{ALLOCATOR, serve, workload};

const CONTRACT: u32 = 1;

pub async fn run(s3_bucket: Option<String>) -> Result<()> {
    println!(
        "Starting 5-node cluster (3 Voters + 1 SnapshotLearner + 1 MarketDataLearner), allocator={ALLOCATOR}"
    );
    let router = GrpcRouter::default();
    let downstream = MemoryDownstream::new();
    let published = Arc::new(AtomicU64::new(0));
    let published_by_sink = published.clone();
    let md_sink: MarketDataSink = Arc::new(move |_, events| {
        published_by_sink.fetch_add(events.len() as u64, Ordering::Relaxed);
    });
    let dir = tempfile::tempdir()?;
    let mut s3 = None;
    if let Some(bucket) = s3_bucket {
        let prefix = format!("demo/{:016x}", rand::random::<u64>());
        println!("Snapshot prefix s3://{bucket}/{prefix}/");
        let snapshots = S3Snapshots::from_env(&bucket, &prefix)?;
        s3 = Some(snapshots.with_poll_interval(Duration::from_millis(500)));
    }

    let mut nodes = Vec::new();
    for id in 1..=5 {
        let role = match id {
            4 => NodeRole::SnapshotLearner,
            5 => NodeRole::MarketDataLearner,
            _ => NodeRole::Voter,
        };
        let mut node = MultiRaftNode::new(id, router.clone());
        let mut opts = GroupOptions::new(
            CONTRACT,
            [(CONTRACT, Default::default())].into(),
            role,
            dir.path(),
        );
        opts.s3_snapshots = s3.clone();
        opts.relay_config.watermark_batch_interval = 1;
        let sink: Arc<dyn DownstreamSink> = downstream.clone();
        let added = node.add_contract_group(opts, Some(sink), Some(md_sink.clone()));
        added.await?;
        serve(&node).await?;
        nodes.push(node);
    }
    let bootstrap = nodes[0].bootstrap_group(CONTRACT, [1, 2, 3].into(), [4, 5].into());
    bootstrap.await?;
    let groups: Vec<_> = nodes.iter().filter_map(|n| n.group(CONTRACT)).collect();
    let leader_id = wait_for_leader(&groups[0].raft, Duration::from_secs(5)).await?;
    let leader = groups[leader_id as usize - 1];

    let timestamp_ns = workload::unix_ns();
    for (order_id, user_id, side, price, qty) in [
        (1, 101, Side::Ask, 100_100, 10),
        (2, 102, Side::Ask, 100_200, 20),
        (3, 103, Side::Bid, 99_900, 15),
    ] {
        let order = MatchCommand::PlaceLimit {
            order_id,
            user_id,
            side,
            price,
            qty,
            tif: TimeInForce::Gtc,
            timestamp_ns,
        };
        let reply = leader.batcher.submit(CONTRACT, order).await?;
        ensure!(reply.rejection.is_none(), "demo order rejected");
    }
    let market = MatchCommand::PlaceMarket {
        order_id: 4,
        user_id: 104,
        side: Side::Bid,
        qty: 12,
        slippage_bps: 500,
        price_limit: None,
        timestamp_ns,
    };
    let reply = leader.batcher.submit(CONTRACT, market).await?;
    ensure!(
        (reply.rejection, reply.trades_executed) == (None, 2),
        "expected two fills"
    );
    let retry = leader.batcher.submit(CONTRACT, market).await?;
    ensure!(
        (retry.rejection, retry.trades_executed) == (Some(RejectReason::DuplicateOrderId), 0),
        "duplicate market order was not rejected"
    );
    println!("Order 4 retry rejected as DuplicateOrderId with no additional fills");

    let confirmed = async {
        for g in &groups {
            while g.state_machine.confirmed_watermark() < retry.applied_log_index {
                sleep(Duration::from_millis(10)).await;
            }
        }
    };
    let confirmed = timeout(Duration::from_secs(10), confirmed).await;
    confirmed.context("timed out waiting for the replicated watermark")?;

    if s3.is_some() {
        let producer = groups[3];
        let index = producer.state_machine.last_applied_index();
        producer.raft.trigger().snapshot().await?;
        let cached = async {
            for g in &groups {
                loop {
                    let snapshot = g.raft.get_snapshot().await?;
                    let id = snapshot.and_then(|s| s.meta.last_log_id);
                    if id.is_some_and(|id| id.index == index) {
                        break;
                    }
                    sleep(Duration::from_millis(50)).await;
                }
            }
            Ok::<_, anyhow::Error>(())
        };
        let cached = timeout(Duration::from_secs(30), cached).await;
        cached.with_context(|| format!("timed out waiting for S3 snapshot {index}"))??;
        println!("All nodes cached S3 snapshot at log {index}");
    }

    let max_seq = downstream.assert_contiguous_no_gaps();
    let max_seq = max_seq.map_err(anyhow::Error::msg)?;
    let expected = leader.state_machine.state_hash();
    for g in &groups {
        let (id, sm) = (g.node_id, &g.state_machine);
        let hash = sm.state_hash();
        let [a, b, c, d, ..] = hash;
        println!(
            "Node {id} ({:?}): applied={} watermark={} pending={} active_orders={} hash={a:02x}{b:02x}{c:02x}{d:02x}..",
            g.role,
            sm.last_applied_index(),
            sm.confirmed_watermark(),
            sm.pending_len(),
            sm.active_orders(),
        );
        ensure!(hash == expected, "state hash mismatch on node {id}");
    }
    let depth = leader.state_machine.depth(CONTRACT);
    let Depth { seq, bids, asks } = depth.context("missing contract")?;
    ensure!(
        bids == [(99_900, 15, 1)] && asks == [(100_200, 18, 1)],
        "unexpected depth after retry"
    );
    println!("Depth seq={seq} bids={bids:?} asks={asks:?}");
    println!(
        "Downstream contiguous seqs=1..={max_seq} | MarketDataLearner emitted {} public events",
        published.load(Ordering::Relaxed)
    );
    for node in nodes {
        node.shutdown().await;
    }
    Ok(())
}
