mod demo;
mod entry;
mod load;
mod report;
mod workload;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use clap::{Args, Parser, ValueEnum};
use match_core::ContractId;
use match_raft::{
    BatcherConfig, GroupOptions, GrpcRouter, MultiRaftNode, NodeRole, NoopDownstream, RelayConfig,
    wait_for_leader,
};
use tracing_subscriber::EnvFilter;

use entry::{Desk, Target};
use report::{GroupReport, Report, cpu_and_rss};

#[cfg(not(target_os = "macos"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[derive(Parser)]
#[command(
    name = "match-bench",
    about = "Rust + OpenRaft matching engine demo and benchmark"
)]
enum Cli {
    #[command(about = "Run 3 Voters, 1 SnapshotLearner and 1 MarketDataLearner on loopback")]
    Demo {
        #[arg(long)]
        s3_bucket: Option<String>,
    },
    #[command(about = "Measure throughput and latency of 3 Voters with gRPC and a real WAL")]
    Bench(BenchArgs),
}

#[derive(Clone, Copy, ValueEnum)]
enum Entry {
    Leader,
    Follower,
}

#[derive(Args, Clone)]
struct BenchArgs {
    #[arg(long, default_value = "baseline")]
    tag: String,
    #[arg(long, default_value_t = 1)]
    contracts: usize,
    #[arg(long, default_value_t = 1)]
    contracts_per_group: usize,
    #[arg(long, default_value_t = 0)]
    #[arg(help = "Give the first N contracts one group each")]
    dedicated_contracts: usize,
    #[arg(long, value_delimiter = ',')]
    #[arg(help = "Target command rates per contract, in contract ID order")]
    rates: Vec<u32>,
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
    #[arg(long)]
    #[arg(help = "Send each contract over one gRPC order entry stream to this kind of node")]
    entry: Option<Entry>,
    #[arg(long)]
    out: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
    tracing_subscriber::fmt().with_env_filter(filter).init();
    match Cli::parse() {
        Cli::Demo { s3_bucket } => demo::run(s3_bucket).await,
        Cli::Bench(args) => run_bench(args).await,
    }
}

async fn serve(node: &MultiRaftNode) -> Result<()> {
    let (addr, _) = node.serve("127.0.0.1:0".parse()?).await?;
    node.router.add_peer(node.node_id, addr);
    Ok(())
}

async fn run_bench(args: BenchArgs) -> Result<()> {
    ensure!(
        args.contracts > 0
            && args.contracts <= u32::MAX as usize
            && args.dedicated_contracts <= args.contracts
            && args.contracts_per_group > 0
            && args.concurrency >= args.contracts
            && args.batch_size > 0
            && args.duration_secs > 0,
        "invalid benchmark dimensions, need at least one worker per contract"
    );
    ensure!(
        args.rates.is_empty()
            || args.rates.len() == args.contracts && args.rates.iter().all(|&r| r > 0),
        "provide one positive rate per contract"
    );
    let contracts: Vec<ContractId> = (1..=args.contracts as u32).collect();
    let (dedicated, pooled) = contracts.split_at(args.dedicated_contracts);
    let pooled = pooled.chunks(args.contracts_per_group);
    let groups: Vec<_> = dedicated.chunks(1).chain(pooled).collect();
    let dir = tempfile::tempdir()?;
    let router = GrpcRouter::default();
    let mut nodes = Vec::new();
    for id in 1..=3 {
        let mut node = MultiRaftNode::new(id, router.clone());
        for ids in &groups {
            let contracts = ids.iter().map(|&id| (id, Default::default())).collect();
            let mut opts = GroupOptions::new(ids[0], contracts, NodeRole::Voter, dir.path());
            opts.wal_flush_wait = Duration::from_micros(args.wal_flush_wait_us);
            opts.batcher_config = BatcherConfig {
                queue_capacity: (args.concurrency * 4).max(4096),
                max_batch_size: args.batch_size,
                max_batch_wait: Duration::from_micros(args.batch_wait_us),
                ..Default::default()
            };
            opts.relay_config = RelayConfig {
                watermark_batch_interval: 32,
                watermark_time_interval: Duration::from_millis(20),
                ..Default::default()
            };
            let sink = Arc::new(NoopDownstream);
            node.add_contract_group(opts, Some(sink)).await?;
        }
        serve(&node).await?;
        nodes.push(node);
    }

    let mut leaders = BTreeMap::new();
    for ids in &groups {
        let id = ids[0];
        let bootstrap = nodes[0].bootstrap_group(id, (1..=3).collect(), [].into());
        bootstrap.await?;
        let raft = &nodes[0].groups[&id].raft;
        let leader = wait_for_leader(raft, Duration::from_secs(5)).await?;
        leaders.insert(id, &nodes[leader as usize - 1]);
    }
    let mut targets = Vec::new();
    for (&group, leader) in &leaders {
        let node = match args.entry {
            Some(Entry::Follower) => &nodes[leader.node_id as usize % 3],
            _ => leader,
        };
        let (addr, _) = node.serve_orders("127.0.0.1:0".parse()?).await?;
        let ids = groups.iter().find(|ids| ids[0] == group);
        for &contract in ids.context("missing group")?.iter() {
            let target = match args.entry {
                Some(_) => Target::Stream(Arc::new(Desk::open(addr).await?)),
                None => Target::Queue(leader.groups[&group].batcher.clone()),
            };
            targets.push((contract, target));
        }
    }
    let before = cpu_and_rss();
    let (counts, elapsed) = if args.rates.is_empty() {
        load::run_closed(targets, &args).await?
    } else {
        load::run_paced(targets, &args).await?
    };
    let after = cpu_and_rss();

    let mut telemetry = BTreeMap::new();
    for (&id, leader) in &leaders {
        let group = leader.group(id).context("missing group")?;
        let wal = group.wal_metrics().await;
        let report = GroupReport {
            metrics: group.metrics.snapshot(),
            wal_syncs: wal.sync_batch_count,
            wal_bytes: wal.write_bytes,
        };
        telemetry.insert(id, report);
    }
    let reasons = counts.rejected.iter();
    let scheduled = counts.scheduled.iter();
    let report = Report {
        tag: args.tag,
        contracts: args.contracts,
        concurrency: args.concurrency,
        duration_secs: elapsed,
        total_commands: counts.accepted,
        throughput_ops_sec: counts.accepted as f64 / elapsed.max(1e-6),
        executed_trades: counts.trades,
        rejections: reasons.map(|(r, &n)| (format!("{r:?}"), n)).collect(),
        submission_errors: counts.failed,
        load_shed: counts.load_shed,
        submit_ok_ns: counts.submit_ok_ns.snapshot(),
        place_ok_ns: counts.place_ok_ns.snapshot(),
        scheduled_reply_ns: scheduled.map(|(&id, h)| (id, h.snapshot())).collect(),
        cpu_ms: after.0 - before.0,
        max_rss_mb: after.1,
        groups: telemetry,
    };
    println!("{report}");
    if let Some(path) = args.out {
        std::fs::write(&path, serde_json::to_string_pretty(&report)?)?;
        println!("Saved {}", path.display());
    }
    for node in nodes {
        node.shutdown().await;
    }
    Ok(())
}
