mod demo;
mod load;
mod workload;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, ensure};
use clap::{Args, Parser, ValueEnum};
use match_core::ContractId;
use match_raft::network::GroupRouter;
use match_raft::{
    BatcherConfig, GroupOptions, GrpcRouter, InMemoryRouter, MultiRaftNode, NodeId, NodeRole,
    NoopDownstream, RelayConfig, StorageMode, spawn_grpc_server, wait_for_leader,
};
use match_telemetry::{
    BenchSummary, ResourceSnapshot, Telemetry, WalFlushSummary, WriteTrace, compare_summaries,
};
use openraft::BasicNode;
use tracing_subscriber::EnvFilter;

cfg_if::cfg_if! {
    if #[cfg(all(not(target_os = "macos"), feature = "alloc-jemalloc"))] {
        #[global_allocator]
        static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
        const ALLOCATOR: &str = "jemalloc";
    } else if #[cfg(all(target_os = "macos", feature = "alloc-mimalloc"))] {
        #[global_allocator]
        static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;
        const ALLOCATOR: &str = "mimalloc";
    } else if #[cfg(any(feature = "alloc-jemalloc", feature = "alloc-mimalloc"))] {
        compile_error!("unsupported allocator for this target, use the default features");
    } else {
        const ALLOCATOR: &str = "system";
    }
}

#[derive(Clone, Copy, PartialEq, ValueEnum)]
enum StorageArg {
    Mem,
    Wal,
}

#[derive(Clone, Copy, PartialEq, ValueEnum)]
enum TransportArg {
    Mem,
    Grpc,
}

#[derive(Parser)]
#[command(
    name = "match-bench",
    about = "Rust + OpenRaft Matching Engine Demo & Benchmark"
)]
enum Cli {
    #[command(
        about = "Run a 5-node cluster (3 Voters + 1 SnapshotLearner + 1 MarketDataLearner) demo."
    )]
    Demo {
        #[arg(long)]
        s3_bucket: Option<String>,
    },
    #[command(about = "Run a Multi-Raft throughput & waterfall latency benchmark.")]
    Bench(BenchArgs),
    #[command(about = "Compare two saved JSON benchmark summaries side-by-side.")]
    Compare {
        baseline: PathBuf,
        candidate: PathBuf,
    },
}

#[derive(Args, Clone)]
struct BenchArgs {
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
    trace: bool,
    #[arg(long)]
    out: Option<PathBuf>,
    #[arg(long)]
    trace_out: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
    tracing_subscriber::fmt().with_env_filter(filter).init();
    match Cli::parse() {
        Cli::Demo { s3_bucket } => demo::run(s3_bucket).await,
        Cli::Bench(args) => run_bench(args).await,
        Cli::Compare {
            baseline,
            candidate,
        } => {
            let baseline = BenchSummary::load_json(baseline)?;
            let candidate = BenchSummary::load_json(candidate)?;
            println!("{}", compare_summaries(&baseline, &candidate));
            Ok(())
        }
    }
}

fn members(ids: impl Iterator<Item = NodeId>) -> BTreeMap<NodeId, BasicNode> {
    ids.map(|id| (id, BasicNode::new(format!("node-{id}"))))
        .collect()
}

struct Cluster<'a> {
    args: &'a BenchArgs,
    contracts: &'a [ContractId],
    groups: &'a [&'a [ContractId]],
    storage: StorageMode,
    telemetry: Arc<Telemetry>,
    trace: Arc<WriteTrace>,
}

impl Cluster<'_> {
    async fn start<R: GroupRouter>(&self, router: &R) -> Result<Vec<MultiRaftNode<R>>> {
        let batcher_config = BatcherConfig {
            queue_capacity: (self.args.concurrency * 4).max(4096),
            max_batch_size: self.args.batch_size,
            max_batch_wait: Duration::from_micros(self.args.batch_wait_us),
            ..Default::default()
        };
        let relay_config = RelayConfig {
            watermark_batch_interval: 32,
            watermark_time_interval: Duration::from_millis(20),
            ..Default::default()
        };
        let mut nodes = Vec::new();
        for id in 1..=3 {
            let (telemetry, trace) = (self.telemetry.clone(), self.trace.clone());
            let mut node = MultiRaftNode::new(id, router.clone(), telemetry, trace);
            for ids in self.groups {
                let contracts = ids.iter().map(|&id| (id, Default::default())).collect();
                let storage = self.storage.clone();
                let opts = GroupOptions {
                    batcher_config,
                    relay_config,
                    ..GroupOptions::for_contracts(ids[0], NodeRole::Voter, storage, contracts)
                };
                node.add_contract_group(opts, Some(Arc::new(NoopDownstream)), None)
                    .await?;
            }
            nodes.push(node);
        }
        Ok(nodes)
    }

    async fn run<R: GroupRouter>(
        &self,
        nodes: Vec<MultiRaftNode<R>>,
    ) -> Result<(load::LoadCounts, f64)> {
        for ids in self.groups {
            let bootstrap = nodes[0].bootstrap_group(ids[0], members(1..=3), BTreeMap::new());
            bootstrap.await?;
        }
        let mut leaders = Vec::new();
        for &contract in self.contracts {
            let raft = &nodes[0].group_for(contract).expect("contract group").raft;
            let leader = wait_for_leader(raft, Duration::from_secs(5)).await? as usize;
            let group = nodes[leader - 1].group_for(contract);
            let batcher = group.and_then(|g| g.batcher(contract));
            leaders.push((contract, batcher.expect("contract batcher").clone()));
        }
        let (mut counts, elapsed) = if self.args.rates.is_empty() {
            load::run_closed(leaders, self.args).await?
        } else {
            load::run_paced(leaders, self.args).await?
        };
        for g in nodes.iter().flat_map(|n| n.groups.values()) {
            if let Some(summary) = g.wal_flush_summary().await {
                let group = counts.wal_by_group.entry(g.group_id).or_default();
                group.merge(&summary);
            }
        }
        for node in nodes {
            node.shutdown().await;
        }
        Ok((counts, elapsed))
    }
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
    let groups = dedicated.chunks(1);
    let groups: Vec<_> = groups
        .chain(pooled.chunks(args.contracts_per_group))
        .collect();
    let tmp = tempfile::tempdir()?;
    let (storage, storage_label) = match args.storage {
        StorageArg::Mem => (StorageMode::Memory, "mem".to_owned()),
        StorageArg::Wal => {
            let wait = args.wal_flush_wait_us;
            let storage = StorageMode::Wal {
                root_dir: tmp.path().to_path_buf(),
                flush_batch_wait: Duration::from_micros(wait),
            };
            (storage, format!("wal(wait={wait}us)"))
        }
    };
    let telemetry = Telemetry::new();
    let trace = WriteTrace::enabled(if args.trace { 200_000 } else { 0 });
    let cluster = Cluster {
        args: &args,
        contracts: &contracts,
        groups: &groups,
        storage,
        telemetry: telemetry.clone(),
        trace: trace.clone(),
    };

    let before = ResourceSnapshot::capture();
    let (transport, (counts, elapsed)) = match args.transport {
        TransportArg::Mem => {
            let router = InMemoryRouter::default();
            let nodes = cluster.start(&router).await?;
            for g in nodes.iter().flat_map(|n| n.groups.values()) {
                router.register(g.node_id, g.group_id, g.raft.clone());
            }
            ("mem", cluster.run(nodes).await?)
        }
        TransportArg::Grpc => {
            let router = GrpcRouter::default();
            let nodes = cluster.start(&router).await?;
            for node in &nodes {
                let table = node.dispatch_table.clone();
                let (addr, _) = spawn_grpc_server("127.0.0.1:0".parse()?, table).await?;
                router.add_peer(node.node_id, addr);
            }
            ("grpc", cluster.run(nodes).await?)
        }
    };
    let resources = ResourceSnapshot::capture().delta_since(before);

    let mut wal_flush: Option<WalFlushSummary> = None;
    for summary in counts.wal_by_group.values() {
        wal_flush.get_or_insert_default().merge(summary);
    }
    let reasons = counts.rejected.iter();
    let scheduled = counts.scheduled.iter();
    let summary = BenchSummary {
        tag: args.tag,
        allocator: ALLOCATOR.to_owned(),
        storage_mode: storage_label,
        transport_mode: transport.to_owned(),
        contracts: args.contracts,
        concurrency: args.concurrency,
        submit_ok_ns: counts.submit_ok_ns.snapshot(),
        place_ok_ns: counts.place_ok_ns.snapshot(),
        duration_secs: elapsed,
        groups: groups.len(),
        total_commands: counts.accepted,
        business_rejections: counts.rejected.values().sum(),
        rejection_reasons: reasons.map(|(r, &n)| (format!("{r:?}"), n)).collect(),
        submission_errors: counts.failed,
        executed_trades: counts.trades,
        throughput_ops_sec: counts.accepted as f64 / elapsed.max(1e-6),
        telemetry: telemetry.snapshot(),
        wal_flush,
        wal_by_group: counts.wal_by_group,
        rates: args.rates,
        load_shed: counts.load_shed,
        scheduled_reply_ns: scheduled.map(|(&id, h)| (id, h.snapshot())).collect(),
        resources,
    };
    println!("{summary}");
    if let Some(path) = args.out {
        summary.save_json(&path)?;
        println!("Saved summary JSON to {}", path.display());
    }
    if let Some(path) = args.trace_out {
        let count = trace.export_jsonl(&path)?;
        let (dropped, path) = (trace.dropped(), path.display());
        println!("Exported {count} trace spans (dropped={dropped}) to {path}");
    }
    Ok(())
}
