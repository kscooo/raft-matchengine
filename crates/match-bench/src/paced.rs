use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::{Arc, atomic::AtomicU64};
use std::time::{Duration, Instant};

use anyhow::Result;
use match_core::{ContractId, MatchCommand, RaftResponse};
use match_raft::{BatcherError, CommandBatcher};
use tokio::task::JoinSet;

use crate::{LoadCounts, workload::ContractWorkload};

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
            counts
                .scheduled
                .entry(self.id)
                .or_default()
                .record(self.scheduled.as_nanos() as u64);
        }
        counts.record(self.command, self.result, self.latency.as_nanos() as u64);
    }
}

pub async fn run(
    leaders: Vec<(ContractId, CommandBatcher)>,
    rates: &[u32],
    seconds: u64,
    concurrency: usize,
    depth: usize,
    cross_pct: u32,
) -> Result<(LoadCounts, f64)> {
    let rates = rates.to_vec();
    let (mut jobs, mut counts, start) = tokio::task::spawn_blocking(move || -> Result<_> {
        let mut counts = LoadCounts::default();
        let mut jobs = JoinSet::<Sample>::new();
        let mut schedule = BinaryHeap::new();
        let mut workloads = Vec::new();
        let offset = |i: usize, n: u64| {
            let k = rates.len() as u128;
            let ns = (u128::from(n) * k + i as u128) * 1_000_000_000 / (u128::from(rates[i]) * k);
            Duration::from_nanos(ns.min(u128::from(u64::MAX)) as u64)
        };
        for (i, (id, _)) in leaders.iter().enumerate() {
            workloads.push(ContractWorkload::new(
                u64::from(*id),
                depth,
                cross_pct,
                10_000,
                Arc::new(AtomicU64::new(1)),
            ));
            schedule.push(Reverse((offset(i, 0), i, 0u64)));
        }
        let start = Instant::now();
        let duration = Duration::from_secs(seconds);
        while let Some(Reverse((delay, i, n))) = schedule.pop() {
            if delay >= duration {
                break;
            }
            let planned = start + delay;
            if let Some(wait) = planned.checked_duration_since(Instant::now()) {
                std::thread::sleep(wait);
            }
            while let Some(sample) = jobs.try_join_next() {
                sample?.record(&mut counts);
            }
            if jobs.len() == concurrency {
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
    Ok((counts, start.elapsed().as_secs_f64().max(seconds as f64)))
}
