use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};

use anyhow::Result;
use match_core::{ContractId, MatchCommand, RaftResponse, RejectReason};
use match_raft::{BatcherError, CommandBatcher};
use match_telemetry::{LatencyHist, WalFlushSummary};
use tokio::sync::watch;
use tokio::task::{JoinSet, spawn_blocking};

use crate::BenchArgs;
use crate::workload::ContractWorkload;

pub type Leaders = Vec<(ContractId, CommandBatcher)>;

#[derive(Default)]
pub struct LoadCounts {
    pub accepted: u64,
    pub submit_ok_ns: LatencyHist,
    pub place_ok_ns: LatencyHist,
    pub rejected: BTreeMap<RejectReason, u64>,
    pub failed: u64,
    pub trades: u64,
    pub wal_by_group: BTreeMap<u32, WalFlushSummary>,
    pub load_shed: u64,
    pub scheduled: BTreeMap<ContractId, LatencyHist>,
}

impl LoadCounts {
    fn record(
        &mut self,
        cmd: MatchCommand,
        result: Result<RaftResponse, BatcherError>,
        latency: Duration,
    ) {
        match result.map(|r| (r.rejection, r.trades_executed)) {
            Err(_) => self.failed += 1,
            Ok((Some(reason), _)) => *self.rejected.entry(reason).or_default() += 1,
            Ok((None, trades)) => {
                self.accepted += 1;
                self.trades += u64::from(trades);
                self.submit_ok_ns.record(latency.as_nanos() as u64);
                if !matches!(cmd, MatchCommand::CancelOrder { .. }) {
                    self.place_ok_ns.record(latency.as_nanos() as u64);
                }
            }
        }
    }

    fn merge(&mut self, other: Self) {
        self.accepted += other.accepted;
        self.failed += other.failed;
        self.trades += other.trades;
        self.submit_ok_ns.merge(other.submit_ok_ns);
        self.place_ok_ns.merge(other.place_ok_ns);
        for (reason, n) in other.rejected {
            *self.rejected.entry(reason).or_default() += n;
        }
    }
}

pub async fn run_closed(leaders: Leaders, args: &BenchArgs) -> Result<(LoadCounts, f64)> {
    let (start_tx, _) = watch::channel(Instant::now());
    let duration = Duration::from_secs(args.duration_secs);
    let mut tasks = JoinSet::new();
    let contracts = leaders.len();
    for (idx, (contract_id, batcher)) in leaders.into_iter().enumerate() {
        let next_id = Arc::new(AtomicU64::new(1));
        let extra = usize::from(idx < args.concurrency % contracts);
        for w in 0..args.concurrency / contracts + extra {
            let batcher = batcher.clone();
            let seed = (u64::from(contract_id) << 32) ^ ((idx as u64) << 16) ^ (w as u64 + 1);
            let mut workload =
                ContractWorkload::new(seed, args.depth, args.cross_pct, next_id.clone());
            let mut ready = start_tx.subscribe();
            let mut done = LoadCounts::default();
            tasks.spawn(async move {
                ready.changed().await.expect("benchmark start");
                let deadline = *ready.borrow_and_update() + duration;
                while Instant::now() < deadline {
                    let cmd = workload.next_command();
                    let submitted = Instant::now();
                    let result = batcher.submit(cmd).await;
                    done.record(cmd, result, submitted.elapsed());
                }
                done
            });
        }
    }
    let start = Instant::now();
    start_tx.send_replace(start);
    let results = tasks.join_all().await;
    let elapsed = start.elapsed().as_secs_f64();
    let mut counts = LoadCounts::default();
    results.into_iter().for_each(|done| counts.merge(done));
    Ok((counts, elapsed))
}

struct Sample {
    id: ContractId,
    command: MatchCommand,
    result: Result<RaftResponse, BatcherError>,
    latency: Duration,
    scheduled: Duration,
}

impl Sample {
    fn record(self, counts: &mut LoadCounts) {
        if self.result.is_ok() {
            let scheduled = counts.scheduled.entry(self.id).or_default();
            scheduled.record(self.scheduled.as_nanos() as u64);
        }
        counts.record(self.command, self.result, self.latency);
    }
}

pub async fn run_paced(leaders: Leaders, args: &BenchArgs) -> Result<(LoadCounts, f64)> {
    let args = args.clone();
    let duration = Duration::from_secs(args.duration_secs);
    let (mut jobs, mut counts, start) = spawn_blocking(move || -> Result<_> {
        let mut counts = LoadCounts::default();
        let mut jobs = JoinSet::<Sample>::new();
        let mut schedule = BinaryHeap::new();
        let mut workloads = Vec::new();
        let offset = |i: usize, n: u64| {
            let k = args.rates.len() as u128;
            let rate = u128::from(args.rates[i]);
            let ns = (u128::from(n) * k + i as u128) * 1_000_000_000 / (rate * k);
            Duration::from_nanos(ns.min(u128::from(u64::MAX)) as u64)
        };
        for (i, &(id, _)) in leaders.iter().enumerate() {
            let ids = Arc::new(AtomicU64::new(1));
            let workload = ContractWorkload::new(id.into(), args.depth, args.cross_pct, ids);
            workloads.push(workload);
            schedule.push(Reverse((offset(i, 0), i, 0u64)));
        }
        let start = Instant::now();
        while let Some(Reverse((delay, i, n))) = schedule.pop() {
            if delay >= duration {
                break;
            }
            let planned = start + delay;
            std::thread::sleep(planned.saturating_duration_since(Instant::now()));
            while let Some(sample) = jobs.try_join_next() {
                sample?.record(&mut counts);
            }
            if jobs.len() == args.concurrency {
                counts.load_shed += 1;
            } else {
                let command = workloads[i].next_command();
                let (id, batcher) = leaders[i].clone();
                jobs.spawn(async move {
                    let submitted = Instant::now();
                    let result = batcher.submit(command).await;
                    let end = Instant::now();
                    Sample {
                        id,
                        command,
                        result,
                        latency: end - submitted,
                        scheduled: end - planned,
                    }
                });
            }
            schedule.push(Reverse((offset(i, n + 1), i, n + 1)));
        }
        Ok((jobs, counts, start))
    })
    .await??;
    while let Some(sample) = jobs.join_next().await {
        sample?.record(&mut counts);
    }
    let elapsed = start.elapsed().max(duration);
    Ok((counts, elapsed.as_secs_f64()))
}
