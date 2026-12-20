mod paced;
mod workload;

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::{Parser, Subcommand, ValueEnum};
use match_core::{ContractId, MatchCommand, RaftResponse, Side, TimeInForce};
use match_gateway::{Gateway, NewOrder, OrderKind, OrderShard};
use match_raft::{
    BatcherConfig, GroupOptions, InMemoryRouter, MarketDataSink, MemoryDownstream, MultiRaftNode,
    NodeId, NodeRole, NoopDownstream, RelayConfig, S3Snapshots, StorageMode, TcpRouter,
    spawn_tcp_server, wait_for_leader,
};
use match_telemetry::{
    BenchSummary, LatencyHist, ResourceSnapshot, Telemetry, WalFlushSummary, WriteTrace,
    compare_summaries,
};
use openraft::BasicNode;
use workload::ContractWorkload;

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
#[command(
    name = "match-bench",
    about = "Rust + OpenRaft Matching Engine Demo & Benchmark"
)]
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
    #[command(
        about = "Run a 5-node cluster (3 Voters + 1 SnapshotLearner + 1 MarketDataLearner) demo."
    )]
    Demo {
        #[arg(long)]
        s3_bucket: Option<String>,
    },
    #[command(about = "Run a Multi-Raft throughput & waterfall latency benchmark.")]
    Bench {
        #[arg(long, default_value = "baseline")]
        tag: String,
        #[arg(long, value_enum, default_value = "mem")]
        storage: StorageArg,
        #[arg(long, value_enum, default_value = "mem")]
        transport: TransportArg,
        #[arg(long, alias = "markets", default_value_t = 1)]
        contracts: usize,
        #[arg(long, default_value_t = 1)]
        contracts_per_group: usize,
        #[arg(
            long,
            default_value_t = 0,
            help = "Give the first N contracts one group each"
        )]
        dedicated_contracts: usize,
        #[arg(
            long,
            value_delimiter = ',',
            help = "Target command rates per contract, in contract ID order"
        )]
        rates: Vec<u32>,
        #[arg(
            long,
            default_value_t = 0,
            conflicts_with = "rates",
            help = "Persist client order IDs in this many local gateway shards (0 for direct submission)"
        )]
        gateway_shards: u16,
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
    #[command(about = "Compare two saved JSON benchmark summaries side-by-side.")]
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
        Command::Demo { s3_bucket } => run_demo(s3_bucket).await,
        Command::Bench {
            tag,
            storage,
            transport,
            contracts,
            contracts_per_group,
            dedicated_contracts,
            rates,
            gateway_shards,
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
                contracts,
                contracts_per_group,
                dedicated_contracts,
                rates,
                gateway_shards,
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

async fn run_demo(s3_bucket: Option<String>) -> Result<()> {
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

    let contract_id: ContractId = 1;
    let s3 = if let Some(bucket) = s3_bucket {
        let prefix = format!("demo/{:016x}", rand::random::<u64>());
        println!("Snapshot prefix s3://{bucket}/{prefix}/");
        Some(
            S3Snapshots::from_env(&bucket, &prefix)?.with_poll_interval(Duration::from_millis(500)),
        )
    } else {
        None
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
        opts.s3_snapshots = s3.clone();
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
        let g = node.add_contract_group(opts, sink_opt, md_opt).await?;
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
        .await?;

    let leader_id = wait_for_leader(
        &nodes[0].group(contract_id).unwrap().raft,
        Duration::from_secs(5),
    )
    .await?;
    let leader_node = nodes.iter().find(|n| n.node_id == leader_id).unwrap();
    let leader_group = leader_node.group(contract_id).unwrap();

    let gateway = Gateway::open(tmp.path().join("gateway.sqlite"))?;
    let batcher = leader_group.batcher(contract_id).unwrap();
    for (user_id, side, price, qty) in [
        (101, Side::Ask, 100_100, 10),
        (102, Side::Ask, 100_200, 20),
        (103, Side::Bid, 99_900, 15),
    ] {
        let request = NewOrder {
            user_id,
            client_order_id: Some(format!("limit-{user_id}")),
            side,
            qty,
            kind: OrderKind::Limit {
                price,
                tif: TimeInForce::Gtc,
            },
        };
        let receipt = gateway.shard(1).place(batcher, request).await?;
        anyhow::ensure!(receipt.response.rejection.is_none(), "demo order rejected");
    }
    let market = NewOrder {
        user_id: 104,
        client_order_id: Some("market-104".into()),
        side: Side::Bid,
        qty: 12,
        kind: OrderKind::Market {
            slippage_bps: 500,
            price_limit: None,
        },
    };
    let receipt = gateway.shard(2).place(batcher, market.clone()).await?;
    anyhow::ensure!(receipt.response.trades_executed == 2, "expected two fills");
    let replay = gateway.shard(1).place(batcher, market).await?;
    anyhow::ensure!(replay == receipt, "retry changed receipt");
    println!(
        "Cross-shard retry returned order {} at log {}",
        receipt.order_id, receipt.response.applied_log_index
    );
    let last = receipt.response.applied_log_index;

    tokio::time::timeout(Duration::from_secs(10), async {
        for n in &nodes {
            while n
                .group(contract_id)
                .unwrap()
                .state_machine
                .confirmed_watermark()
                .await
                < last
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("timed out waiting for the replicated watermark"))?;

    if s3.is_some() {
        let producer = nodes
            .iter()
            .filter_map(|n| n.group(contract_id))
            .find(|g| g.role == NodeRole::SnapshotLearner)
            .unwrap();
        let index = producer.state_machine.last_applied_index().await;
        producer.raft.trigger().snapshot().await?;
        tokio::time::timeout(Duration::from_secs(30), async {
            for n in &nodes {
                let g = n.group(contract_id).unwrap();
                while g
                    .raft
                    .get_snapshot()
                    .await?
                    .and_then(|s| s.meta.last_log_id)
                    .is_none_or(|id| id.index != index)
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .map_err(|_| anyhow::anyhow!("timed out waiting for S3 snapshot {index}"))??;
        println!("All nodes cached S3 snapshot at log {index}");
    }

    let max_seq = downstream
        .assert_contiguous_no_gaps()
        .map_err(anyhow::Error::msg)?;
    let expected_hash = leader_group.state_machine.state_hash().await;
    for n in &nodes {
        let g = n.group(contract_id).unwrap();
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
        assert_eq!(
            h, expected_hash,
            "state hash mismatch on node {}",
            n.node_id
        );
    }

    let (bids, asks) = leader_group
        .state_machine
        .depth_for(contract_id, 5)
        .await
        .unwrap();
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
    contracts: usize,
    contracts_per_group: usize,
    dedicated_contracts: usize,
    rates: Vec<u32>,
    gateway_shards: u16,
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
    let mut shards = Vec::new();
    if gateway_shards > 0 {
        let gateway = Gateway::open(tmp.path().join("gateway.sqlite"))?;
        shards.extend((0..gateway_shards).map(|i| gateway.shard(i)));
    }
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

    anyhow::ensure!(
        contracts > 0
            && contracts <= u32::MAX as usize
            && dedicated_contracts <= contracts
            && contracts_per_group > 0
            && concurrency >= contracts
            && batch_size > 0
            && duration_secs > 0,
        "invalid benchmark dimensions, need at least one worker per contract"
    );
    let contract_ids: Vec<ContractId> = (1..=(contracts as u32)).collect();
    anyhow::ensure!(
        rates.is_empty() || (rates.len() == contracts && rates.iter().all(|&r| r > 0)),
        "provide one positive rate per contract"
    );
    let (dedicated, pooled) = contract_ids.split_at(dedicated_contracts);
    let parts: Vec<_> = dedicated
        .chunks(1)
        .chain(pooled.chunks(contracts_per_group))
        .collect();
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

    let (summary_wal, counts, elapsed_secs) = match transport_arg {
        TransportArg::Mem => {
            let router = InMemoryRouter::new(telemetry.clone());
            let mut nodes = Vec::new();
            for nid in 1..=3u64 {
                let mut node =
                    MultiRaftNode::new(nid, router.clone(), telemetry.clone(), trace.clone());
                for ids in &parts {
                    let group_id = ids[0];
                    let mut opts = GroupOptions::for_contracts(
                        group_id,
                        NodeRole::Voter,
                        storage_mode.clone(),
                        ids.iter().map(|&id| (id, Default::default())).collect(),
                    );
                    opts.batcher_config = batcher_cfg;
                    opts.relay_config = relay_cfg;
                    let g = node
                        .add_contract_group(opts, Some(Arc::new(NoopDownstream)), None)
                        .await?;
                    router.register(nid, group_id, g.raft.clone());
                }
                nodes.push(node);
            }
            let voters: BTreeMap<NodeId, BasicNode> = (1..=3)
                .map(|id| (id, BasicNode::new(format!("node-{id}"))))
                .collect();
            for ids in &parts {
                nodes[0]
                    .bootstrap_group(ids[0], voters.clone(), BTreeMap::new())
                    .await?;
            }

            let (total, secs, wal_sum) = drive_load(
                &nodes,
                &contract_ids,
                &rates,
                &shards,
                duration_secs,
                concurrency,
                depth,
                cross_pct,
            )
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
                for ids in &parts {
                    let group_id = ids[0];
                    let mut opts = GroupOptions::for_contracts(
                        group_id,
                        NodeRole::Voter,
                        storage_mode.clone(),
                        ids.iter().map(|&id| (id, Default::default())).collect(),
                    );
                    opts.batcher_config = batcher_cfg;
                    opts.relay_config = relay_cfg;
                    node.add_contract_group(opts, Some(Arc::new(NoopDownstream)), None)
                        .await?;
                }
                nodes.push(node);
            }

            let voters: BTreeMap<NodeId, BasicNode> = peers
                .iter()
                .map(|(&id, addr)| (id, BasicNode::new(addr.to_string())))
                .collect();
            for ids in &parts {
                nodes[0]
                    .bootstrap_group(ids[0], voters.clone(), BTreeMap::new())
                    .await?;
            }

            let (total, secs, wal_sum) = drive_load(
                &nodes,
                &contract_ids,
                &rates,
                &shards,
                duration_secs,
                concurrency,
                depth,
                cross_pct,
            )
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
        contracts,
        concurrency,
        gateway_shards,
        submit_ok_ns: counts.submit_ok_ns.snapshot(),
        place_ok_ns: counts.place_ok_ns.snapshot(),
        duration_secs: elapsed_secs,
        groups: parts.len(),
        total_commands: counts.accepted,
        business_rejections: counts.rejected.values().sum(),
        rejection_reasons: counts
            .rejected
            .into_iter()
            .map(|(reason, n)| (format!("{reason:?}"), n))
            .collect(),
        submission_errors: counts.failed,
        executed_trades: counts.trades,
        throughput_ops_sec: counts.accepted as f64 / elapsed_secs.max(1e-6),
        telemetry: telemetry.snapshot(),
        wal_flush: summary_wal,
        wal_by_group: counts.wal_by_group,
        rates,
        load_shed: counts.load_shed,
        scheduled_reply_ns: counts
            .scheduled
            .into_iter()
            .map(|(k, h)| (k, h.snapshot()))
            .collect(),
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

#[derive(Default)]
struct LoadCounts {
    accepted: u64,
    submit_ok_ns: LatencyHist,
    place_ok_ns: LatencyHist,
    rejected: BTreeMap<match_core::RejectReason, u64>,
    failed: u64,
    trades: u64,
    wal_by_group: BTreeMap<u32, WalFlushSummary>,
    load_shed: u64,
    scheduled: BTreeMap<ContractId, LatencyHist>,
}

impl LoadCounts {
    fn record<E>(
        &mut self,
        cmd: MatchCommand,
        result: std::result::Result<RaftResponse, E>,
        latency_ns: u64,
    ) {
        match result {
            Ok(r) => {
                if let Some(reason) = r.rejection {
                    *self.rejected.entry(reason).or_default() += 1;
                } else {
                    self.submit_ok_ns.record(latency_ns);
                    if !matches!(cmd, MatchCommand::CancelOrder { .. }) {
                        self.place_ok_ns.record(latency_ns);
                    }
                    self.accepted += 1;
                    self.trades += u64::from(r.trades_executed);
                }
            }
            Err(_) => self.failed += 1,
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn drive_load<R: match_raft::network::GroupRouter>(
    nodes: &[MultiRaftNode<R>],
    contract_ids: &[ContractId],
    rates: &[u32],
    shards: &[OrderShard],
    duration_secs: u64,
    concurrency: usize,
    depth: usize,
    cross_pct: u32,
) -> Result<(LoadCounts, f64, Option<WalFlushSummary>)> {
    let mut leaders = Vec::with_capacity(contract_ids.len());
    for &contract_id in contract_ids {
        let lid = wait_for_leader(
            &nodes[0].group_for(contract_id).unwrap().raft,
            Duration::from_secs(5),
        )
        .await?;
        let node = nodes.iter().find(|n| n.node_id == lid).unwrap();
        leaders.push((
            contract_id,
            node.group_for(contract_id)
                .unwrap()
                .batcher(contract_id)
                .unwrap()
                .clone(),
        ));
    }

    let (mut counts, elapsed) = if rates.is_empty() {
        run_workers(
            leaders,
            shards,
            duration_secs,
            concurrency,
            depth,
            cross_pct,
        )
        .await?
    } else {
        paced::run(leaders, rates, duration_secs, concurrency, depth, cross_pct).await?
    };
    let mut wal_agg: Option<WalFlushSummary> = None;
    for n in nodes {
        for g in n.groups.values() {
            if let Some(ws) = g.wal_flush_summary().await {
                wal_agg
                    .get_or_insert_with(WalFlushSummary::default)
                    .merge(&ws);
                counts
                    .wal_by_group
                    .entry(g.group_id)
                    .or_default()
                    .merge(&ws);
            }
        }
    }

    Ok((counts, elapsed, wal_agg))
}

async fn run_workers(
    leaders: Vec<(ContractId, match_raft::CommandBatcher)>,
    shards: &[OrderShard],
    duration_secs: u64,
    concurrency: usize,
    depth: usize,
    cross_pct: u32,
) -> Result<(LoadCounts, f64)> {
    let (start_tx, _) = tokio::sync::watch::channel(Instant::now());
    let mut counts = LoadCounts::default();

    let mut tasks = Vec::new();
    let contract_count = leaders.len();
    let per_contract_workers = (concurrency / contract_count).max(1);
    for (idx, (contract_id, batcher)) in leaders.into_iter().enumerate() {
        let next_id = Arc::new(AtomicU64::new(1));
        let workers = per_contract_workers + usize::from(idx < concurrency % contract_count);
        for w in 0..workers {
            let batcher = batcher.clone();
            let next_id = next_id.clone();
            let shard = shards.get(tasks.len() % shards.len().max(1)).cloned();
            let seed = ((contract_id as u64) << 32) ^ ((idx as u64) << 16) ^ (w as u64 + 1);
            let mut ready = start_tx.subscribe();
            let mut done = LoadCounts::default();
            tasks.push(tokio::spawn(async move {
                ready.changed().await.expect("benchmark start");
                let start = *ready.borrow_and_update();
                let deadline = start + Duration::from_secs(duration_secs);
                let mut wl = ContractWorkload::new(seed, depth, cross_pct, 10_000, next_id);
                while Instant::now() < deadline {
                    let cmd = wl.next_command();
                    let submitted = Instant::now();
                    let result = wl.submit(cmd, &batcher, shard.as_ref()).await;
                    let latency_ns = submitted.elapsed().as_nanos() as u64;
                    done.record(cmd, result, latency_ns);
                }
                done
            }));
        }
    }

    let start = Instant::now();
    start_tx.send_replace(start);
    let results = futures::future::try_join_all(tasks).await?;
    let elapsed = start.elapsed().as_secs_f64();
    for done in results {
        counts.submit_ok_ns.merge(done.submit_ok_ns);
        counts.place_ok_ns.merge(done.place_ok_ns);
        counts.accepted += done.accepted;
        counts.failed += done.failed;
        for (reason, n) in done.rejected {
            *counts.rejected.entry(reason).or_default() += n;
        }
        counts.trades += done.trades;
    }

    Ok((counts, elapsed))
}
