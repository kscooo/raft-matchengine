mod load;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, ensure};
use clap::{Parser, ValueEnum};
use futures::FutureExt;
use futures::future::ready;
use match_api::Wire;
use match_api::proto::ListContractRequest;
use match_api::proto::order_entry_client::OrderEntryClient;
use match_core::ContractRules;
use match_raft::{
    DownstreamSink, GroupOptions, GrpcRouter, MultiRaftNode, NodeRole, Session, wait_for_leader,
};
use serde_json::json;
use tokio::time::sleep;

use load::{Desk, Target};

#[cfg(not(target_os = "macos"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[derive(Clone, Copy, PartialEq, ValueEnum)]
enum Entry {
    Queue,
    Leader,
    Follower,
}

#[derive(Parser)]
#[command(about = "Measure 3 Voters on one machine with gRPC replication and a real WAL")]
struct Args {
    #[arg(long, default_value_t = 1)]
    contracts: u32,
    #[arg(long, default_value_t = 1)]
    #[arg(help = "Raft groups, the contracts are spread evenly over them")]
    groups: u32,
    #[arg(long, default_value_t = 256)]
    concurrency: u32,
    #[arg(long, default_value_t = 128)]
    batch_size: usize,
    #[arg(long, default_value_t = 3)]
    duration_secs: u64,
    #[arg(long, default_value_t = 8)]
    #[arg(help = "Resting orders per worker and side before it starts to cancel")]
    depth: usize,
    #[arg(long, default_value_t = 5)]
    #[arg(help = "Percentage of new orders that take liquidity")]
    cross_pct: u32,
    #[arg(long)]
    #[arg(help = "Total commands per second, as fast as possible by default")]
    rate: Option<u32>,
    #[arg(long, value_enum, default_value_t = Entry::Queue)]
    #[arg(help = "Submit in process, or over gRPC to the leader or to a follower")]
    entry: Entry,
}

struct Discard;

impl DownstreamSink for Discard {
    fn open(self: Arc<Self>) -> Result<Session> {
        Ok(Box::new(|_| Ok(ready(Ok(())).boxed())))
    }
}

fn cpu_ms_and_rss_mib() -> (f64, f64) {
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    let millis = |t: libc::timeval| t.tv_sec as f64 * 1e3 + t.tv_usec as f64 / 1e3;
    let unit = if cfg!(target_os = "macos") { 1 } else { 1024 };
    let rss = (usage.ru_maxrss * unit) as f64 / f64::from(1 << 20);
    (millis(usage.ru_utime) + millis(usage.ru_stime), rss)
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let args = Args::parse();
    ensure!(
        args.groups > 0 && args.groups <= args.contracts && args.contracts <= args.concurrency,
        "need at least one contract per group and one worker per contract"
    );
    ensure!(
        args.batch_size > 0 && args.duration_secs > 0 && args.rate != Some(0),
        "batch size, duration and rate must be positive"
    );
    let end = |group| group * args.contracts / args.groups;
    let contracts = |group| end(group - 1) + 1..=end(group);
    let dir = tempfile::tempdir()?;
    let router = GrpcRouter::default();
    let mut nodes = Vec::new();
    for id in 1..=3 {
        let mut node = MultiRaftNode::new(id, router.clone());
        for group in 1..=args.groups {
            let mut opts = GroupOptions::new(group, NodeRole::Voter, dir.path());
            opts.contract_range = contracts(group);
            opts.batcher_config.queue_capacity = args.concurrency as usize;
            opts.batcher_config.max_batch_size = args.batch_size;
            let sink = Arc::new(Discard);
            node.add_contract_group(opts, Some(sink)).await?;
        }
        let (addr, _) = node.serve("127.0.0.1:0".parse()?).await?;
        router.add_peer(id, addr);
        nodes.push(node);
    }

    let mut leaders = BTreeMap::new();
    let mut targets = Vec::new();
    for group in 1..=args.groups {
        let bootstrap = nodes[0].bootstrap_group(group, (1..=3).collect(), [].into());
        bootstrap.await?;
        let leader = wait_for_leader(&nodes[0].groups[&group].raft, Duration::from_secs(5));
        let leader = leader.await? as usize - 1;
        let node = &nodes[(leader + usize::from(args.entry == Entry::Follower)) % 3];
        let (addr, _) = node.serve_orders("127.0.0.1:0".parse()?).await?;
        let mut client = OrderEntryClient::connect(format!("http://{addr}")).await?;
        let leader = &nodes[leader].groups[&group];
        for contract_id in contracts(group) {
            let request = ListContractRequest {
                contract_id,
                rules: Some(ContractRules::default().encode()),
            };
            client.list_contract(request).await?;
            let replica = &node.groups[&group].state_machine;
            while replica.rules(contract_id).is_none() {
                sleep(Duration::from_millis(1)).await;
            }
            let target = match args.entry {
                Entry::Queue => Target::Queue(leader.batcher.clone()),
                _ => Target::Stream(Desk::open(&mut client).await?),
            };
            targets.push((contract_id, target));
        }
        leaders.insert(group, leader);
    }

    let before = cpu_ms_and_rss_mib();
    let (counts, elapsed) = load::run(targets, &args).await;
    let after = cpu_ms_and_rss_mib();
    let mut groups = BTreeMap::new();
    for (id, leader) in leaders {
        let mut group = serde_json::to_value(leader.metrics.snapshot())?;
        let wal = leader.wal_metrics().await;
        group["wal_syncs"] = wal.sync_batch_count.into();
        group["wal_bytes"] = wal.write_bytes.into();
        groups.insert(id, group);
    }
    let report = json!({
        "tps": (counts.accepted as f64 / elapsed).round(),
        "accepted": counts.accepted,
        "trades": counts.trades,
        "rejected": counts.rejected,
        "failed": counts.failed,
        "latency_ns": counts.latency_ns.snapshot(),
        "duration_secs": elapsed,
        "cpu_ms": after.0 - before.0,
        "max_rss_mib": after.1,
        "groups": groups,
    });
    println!("{report:#}");
    for node in nodes {
        node.shutdown().await;
    }
    Ok(())
}
