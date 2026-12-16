//! CLI runner for Raft MatchEngine demo, multi-market benchmarks, and A/B diff reporting.

mod workload;

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::{Parser, Subcommand, ValueEnum};
use match_core::{MarketId, MatchCommand, Side, TimeInForce};
use match_raft::{
    BatcherConfig, GroupOptions, InMemoryRouter, MarketDataSink, MemoryDownstream, MultiRaftNode,
    NodeId, NodeRole, NoopDownstream, RelayConfig, StorageMode, TcpRouter, spawn_tcp_server,
    wait_for_leader,
};
use match_telemetry::{
    BenchSummary, ResourceSnapshot, Telemetry, WalFlushSummary, WriteTrace, compare_summaries,
};
use openraft::BasicNode;
use workload::MarketWorkload;

#[cfg(feature = "alloc-mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(all(not(feature = "alloc-mimalloc"), feature = "alloc-jemalloc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn active_allocator_name() -> &'static str {
    #[cfg(feature = "alloc-mimalloc")]
    {
        "mimalloc"
    }
    #[cfg(all(not(feature = "alloc-mimalloc"), feature = "alloc-jemalloc"))]
    {
        "jemalloc"
    }
    #[cfg(all(not(feature = "alloc-mimalloc"), not(feature = "alloc-jemalloc")))]
    {
        "system"
    }
}

#[derive(Parser)]
#[command(name = "match-bench", about = "Rust + OpenRaft Matching Engine Demo & Benchmark")]
struct Cli {
    #[command(subcommand)]
    cmd: Command,
}

#[derive(Clone, Copy, ValueEnum)]
enum StorageArg {
    Mem,
    Wal,
}

#[derive(Clone, Copy, ValueEnum)]
enum TransportArg {
    Mem,
    Tcp,
}

#[derive(Subcommand)]
enum Command {
    /// Run a 5-node cluster (3 Voters + 1 SnapshotLearner + 1 MarketDataLearner) demo.
    Demo,
    /// Run a Multi-Raft closed-loop throughput & waterfall latency benchmark.
    Bench {
        #[arg(long, default_value = "baseline")]
        tag: String,
        #[arg(long, value_enum, default_value = "mem")]
        storage: StorageArg,
        #[arg(long, value_enum, default_value = "mem")]
        transport: TransportArg,
        #[arg(long, default_value_t = 1)]
        markets: usize,
        #[arg(long, default_value_t = 5)]
        duration_secs: u64,
        #[arg(long, default_value_t = 64)]
        concurrency: usize,
        #[arg(long, default_value_t = 128)]
        batch_size: usize,
        #[arg(long, default_value_t = 0)]
        batch_wait_us: u64,
        #[arg(long, default_value_t = 0)]
        wal_flush_wait_us: u64,
        #[arg(long, default_value_t = 500)]
        depth: usize,
        #[arg(long, default_value_t = 5)]
        cross_pct: u32,
        #[arg(long, default_value_t = false)]
        trace: bool,
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(long)]
        trace_out: Option<PathBuf>,
    },
    /// Compare two saved JSON benchmark summaries side-by-side.
    Compare {
        baseline: PathBuf,
        candidate: PathBuf,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .init();

    let cli = Cli::parse();
    match cli.cmd {
        Command::Demo => run_demo().await,
        Command::Bench {
            tag,
            storage,
            transport,
            markets,
            duration_secs,
            concurrency,
            batch_size,
            batch_wait_us,
            wal_flush_wait_us,
            depth,
            cross_pct,
            trace,
            out,
            trace_out,
        } => {
            run_bench(
                tag,
                storage,
                transport,
                markets,
                duration_secs,
                concurrency,
                batch_size,
                batch_wait_us,
                wal_flush_wait_us,
                depth,
                cross_pct,
                trace,
                out,
                trace_out,
            )
            .await
        }
        Command::Compare {
            baseline,
            candidate,
        } => {
            let base = BenchSummary::load_json(&baseline)?;
            let cand = BenchSummary::load_json(&candidate)?;
            println!("{}", compare_summaries(&base, &cand));
            Ok(())
        }
    }
}

async fn run_demo() -> Result<()> {
    println!(
        "Starting 5-node cluster (3 Voters + 1 SnapshotLearner + 1 MarketDataLearner), allocator={}",
        active_allocator_name()
    );
    let telemetry = Telemetry::new();
    let trace = WriteTrace::enabled(16_384);
    let router = InMemoryRouter::new(telemetry.clone());
    let downstream = MemoryDownstream::new();
    let md_events = Arc::new(AtomicU64::new(0));
    let md_events_cb = md_events.clone();
    let md_sink: MarketDataSink = Arc::new(move |_idx, evs| {
        md_events_cb.fetch_add(evs.len() as u64, Ordering::Relaxed);
    });

    let tmp = tempfile::tempdir()?;
    let storage = StorageMode::Wal {
        root_dir: tmp.path().to_path_buf(),
        flush_batch_wait: Duration::from_micros(100),
    };

    let market_id: MarketId = 1;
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
        let mut opts = GroupOptions::default_for(market_id, role, storage.clone());
        opts.relay_config.watermark_batch_interval = 1;
        opts.relay_config.watermark_time_interval = Duration::from_millis(10);
        let sink_opt = if role == NodeRole::Voter {
            Some(downstream.clone() as Arc<dyn match_raft::DownstreamSink>)
        } else {
            None
        };
        let md_opt = if role == NodeRole::MarketDataLearner {
            Some(md_sink.clone())
        } else {
            None
        };
        let g = node.add_market_group(opts, sink_opt, md_opt).await?;
        router.register(nid, market_id, g.raft.clone());
        nodes.push(node);
    }

    let voters: BTreeMap<NodeId, BasicNode> = (1..=3)
        .map(|id| (id, BasicNode::new(format!("node-{id}"))))
        .collect();
    let learners: BTreeMap<NodeId, BasicNode> = (4..=5)
        .map(|id| (id, BasicNode::new(format!("node-{id}"))))
        .collect();
    nodes[0].bootstrap_market(market_id, voters, learners).await?;

    let leader_id = wait_for_leader(&nodes[0].group(market_id).unwrap().raft, Duration::from_secs(5)).await?;
    let leader_node = nodes.iter().find(|n| n.node_id == leader_id).unwrap();
    let leader_group = leader_node.group(market_id).unwrap();

    // Place resting asks & bids, then cross with a limit & market order.
    let cmds = vec![
        MatchCommand::PlaceLimit {
            order_id: 1,
            user_id: 101,
            side: Side::Ask,
            price: 100_100,
            qty: 10,
            tif: TimeInForce::Gtc,
            timestamp_ns: 1,
        },
        MatchCommand::PlaceLimit {
            order_id: 2,
            user_id: 102,
            side: Side::Ask,
            price: 100_200,
            qty: 20,
            tif: TimeInForce::Gtc,
            timestamp_ns: 2,
        },
        MatchCommand::PlaceLimit {
            order_id: 3,
            user_id: 103,
            side: Side::Bid,
            price: 99_900,
            qty: 15,
            tif: TimeInForce::Gtc,
            timestamp_ns: 3,
        },
        MatchCommand::PlaceMarket {
            order_id: 4,
            user_id: 104,
            side: Side::Bid,
            qty: 12,
            slippage_bps: 500,
            max_price_limit: None,
            timestamp_ns: 4,
        },
    ];
    for c in cmds {
        leader_group.submit(c).await?;
    }

    // Wait briefly for Relay watermark writeback & Learner catch-up.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let max_seq = downstream.assert_contiguous_no_gaps().map_err(anyhow::Error::msg)?;
    let expected_hash = leader_group.state_machine.state_hash().await;
    for n in &nodes {
        let g = n.group(market_id).unwrap();
        let h = g.state_machine.state_hash().await;
        println!(
            "Node {} ({:?}): book_idx={} watermark={} pending={} active_orders={} hash={:02x}{:02x}{:02x}{:02x}..",
            n.node_id,
            g.role,
            g.state_machine.book_applied_index().await,
            g.state_machine.confirmed_watermark().await,
            g.state_machine.pending_len().await,
            g.state_machine.active_orders().await,
            h[0],
            h[1],
            h[2],
            h[3]
        );
        assert_eq!(h, expected_hash, "state hash mismatch on node {}", n.node_id);
    }

    let (bids, asks) = leader_group.state_machine.depth(5).await;
    println!("Depth bids={bids:?} asks={asks:?}");
    println!(
        "Downstream contiguous seqs=1..={max_seq} | MarketDataLearner emitted {} public events",
        md_events.load(Ordering::Relaxed)
    );

    for n in nodes {
        n.shutdown().await;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_bench(
    tag: String,
    storage_arg: StorageArg,
    transport_arg: TransportArg,
    markets: usize,
    duration_secs: u64,
    concurrency: usize,
    batch_size: usize,
    batch_wait_us: u64,
    wal_flush_wait_us: u64,
    depth: usize,
    cross_pct: u32,
    enable_trace: bool,
    out: Option<PathBuf>,
    trace_out: Option<PathBuf>,
) -> Result<()> {
    let telemetry = Telemetry::new();
    let trace = if enable_trace {
        WriteTrace::enabled(200_000)
    } else {
        WriteTrace::disabled()
    };

    let tmp = tempfile::tempdir()?;
    let (storage_mode, storage_label) = match storage_arg {
        StorageArg::Mem => (StorageMode::Memory, "mem".to_string()),
        StorageArg::Wal => (
            StorageMode::Wal {
                root_dir: tmp.path().to_path_buf(),
                flush_batch_wait: Duration::from_micros(wal_flush_wait_us),
            },
            format!("wal(wait={}us)", wal_flush_wait_us),
        ),
    };

    let market_ids: Vec<MarketId> = (1..=(markets as u32)).collect();
    let batcher_cfg = BatcherConfig {
        queue_capacity: (concurrency * 4).max(4096),
        max_batch_size: batch_size,
        max_batch_wait: Duration::from_micros(batch_wait_us),
    };
    let relay_cfg = RelayConfig {
        watermark_batch_interval: 32,
        watermark_time_interval: Duration::from_millis(20),
        enable_watermark_writeback: true,
    };

    let res_before = ResourceSnapshot::capture();

    let (summary_wal, total_cmds, elapsed_secs) = match transport_arg {
        TransportArg::Mem => {
            let router = InMemoryRouter::new(telemetry.clone());
            let mut nodes = Vec::new();
            for nid in 1..=3u64 {
                let mut node =
                    MultiRaftNode::new(nid, router.clone(), telemetry.clone(), trace.clone());
                for &mid in &market_ids {
                    let mut opts =
                        GroupOptions::default_for(mid, NodeRole::Voter, storage_mode.clone());
                    opts.batcher_config = batcher_cfg;
                    opts.relay_config = relay_cfg;
                    let g = node
                        .add_market_group(opts, Some(Arc::new(NoopDownstream)), None)
                        .await?;
                    router.register(nid, mid, g.raft.clone());
                }
                nodes.push(node);
            }
            let voters: BTreeMap<NodeId, BasicNode> = (1..=3)
                .map(|id| (id, BasicNode::new(format!("node-{id}"))))
                .collect();
            for &mid in &market_ids {
                nodes[0]
                    .bootstrap_market(mid, voters.clone(), BTreeMap::new())
                    .await?;
            }

            let (total, secs, wal_sum) =
                drive_load(&nodes, &market_ids, duration_secs, concurrency, depth, cross_pct)
                    .await?;
            for n in nodes {
                n.shutdown().await;
            }
            (wal_sum, total, secs)
        }
        TransportArg::Tcp => {
            let mut peers: HashMap<NodeId, SocketAddr> = HashMap::new();
            let tcp_router = TcpRouter::new(HashMap::new(), telemetry.clone());
            let mut nodes = Vec::new();
            let mut servers = Vec::new();

            for nid in 1..=3u64 {
                let mut node =
                    MultiRaftNode::new(nid, tcp_router.clone(), telemetry.clone(), trace.clone());
                let (addr, srv) =
                    spawn_tcp_server("127.0.0.1:0".parse()?, node.dispatch_table.clone()).await?;
                peers.insert(nid, addr);
                tcp_router.add_peer(nid, addr);
                servers.push(srv);
                for &mid in &market_ids {
                    let mut opts =
                        GroupOptions::default_for(mid, NodeRole::Voter, storage_mode.clone());
                    opts.batcher_config = batcher_cfg;
                    opts.relay_config = relay_cfg;
                    node.add_market_group(opts, Some(Arc::new(NoopDownstream)), None)
                        .await?;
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
                    .await?;
            }

            let (total, secs, wal_sum) =
                drive_load(&nodes, &market_ids, duration_secs, concurrency, depth, cross_pct)
                    .await?;
            for n in nodes {
                n.shutdown().await;
            }
            for s in servers {
                s.abort();
            }
            (wal_sum, total, secs)
        }
    };

    let res_after = ResourceSnapshot::capture();
    let summary = BenchSummary {
        tag,
        allocator: active_allocator_name().to_string(),
        storage_mode: storage_label,
        transport_mode: match transport_arg {
            TransportArg::Mem => "mem".to_string(),
            TransportArg::Tcp => "tcp".to_string(),
        },
        markets,
        duration_secs: elapsed_secs,
        total_commands: total_cmds,
        throughput_ops_sec: total_cmds as f64 / elapsed_secs.max(1e-6),
        telemetry: telemetry.snapshot(),
        wal_flush: summary_wal,
        resources: res_after.delta_since(res_before),
    };

    println!("{}", summary.format_waterfall());
    if let Some(path) = out {
        summary.save_json(&path)?;
        println!("Saved summary JSON to {}", path.display());
    }
    if let Some(tpath) = trace_out {
        let count = trace.export_jsonl(&tpath)?;
        println!(
            "Exported {count} trace spans (dropped={}) to {}",
            trace.dropped(),
            tpath.display()
        );
    }
    Ok(())
}

async fn drive_load<R: match_raft::network::GroupRouter>(
    nodes: &[MultiRaftNode<R>],
    market_ids: &[MarketId],
    duration_secs: u64,
    concurrency: usize,
    depth: usize,
    cross_pct: u32,
) -> Result<(u64, f64, Option<WalFlushSummary>)> {
    let mut leaders = Vec::with_capacity(market_ids.len());
    for &mid in market_ids {
        let lid = wait_for_leader(&nodes[0].group(mid).unwrap().raft, Duration::from_secs(5)).await?;
        let node = nodes.iter().find(|n| n.node_id == lid).unwrap();
        leaders.push((mid, node.group(mid).unwrap().batcher.clone()));
    }

    let deadline = Instant::now() + Duration::from_secs(duration_secs);
    let total_done = Arc::new(AtomicU64::new(0));
    let start = Instant::now();

    let mut tasks = Vec::new();
    let per_market_workers = (concurrency / market_ids.len()).max(1);
    for (idx, (mid, batcher)) in leaders.into_iter().enumerate() {
        for w in 0..per_market_workers {
            let batcher = batcher.clone();
            let done = total_done.clone();
            let seed = ((mid as u64) << 32) ^ ((idx as u64) << 16) ^ (w as u64 + 1);
            tasks.push(tokio::spawn(async move {
                let mut wl = MarketWorkload::new(seed, depth, cross_pct, 10_000);
                while Instant::now() < deadline {
                    let cmd = wl.next_command();
                    if batcher.submit(cmd).await.is_ok() {
                        done.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }));
        }
    }

    for t in tasks {
        let _ = t.await;
    }
    let elapsed = start.elapsed().as_secs_f64();

    // Aggregate WAL flush metrics across all leader groups if WAL mode was active.
    let mut wal_agg: Option<WalFlushSummary> = None;
    for n in nodes {
        for &mid in market_ids {
            if let Some(ws) = n.group(mid).unwrap().wal_flush_summary().await {
                let entry = wal_agg.get_or_insert_with(WalFlushSummary::default);
                entry.append_count += ws.append_count;
                entry.write_count += ws.write_count;
                entry.sync_count += ws.sync_count;
                entry.write_bytes += ws.write_bytes;
            }
        }
    }

    Ok((total_done.load(Ordering::Relaxed), elapsed, wal_agg))
}
