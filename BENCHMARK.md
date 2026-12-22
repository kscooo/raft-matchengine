# Benchmark report

English | [简体中文](./BENCHMARK.zh-CN.md)

Three voters on one machine, with the WAL synced to NVMe, process about **1.96 million successful commands per second** across 16 contracts in mixed groups.

| Scenario | Concurrency | Batch limit | Successful TPS | Reply P99 ms | Placements/s | Trades/s |
|---|---:|---:|---:|---:|---:|---:|
| 1 contract | 8,192 | 4,096 | 731,902 | 45.94 | 411,112 | 35,837 |
| 16 contracts in one group | 32,768 | 16,384 | 1,332,017 | 28.98 | 788,545 | 68,693 |
| 16 contracts, mixed groups | 32,768 | 16,384 | 1,959,430 | 31.29 | 1,123,995 | 97,995 |

**Read these points before using the numbers.**

- One successful placement or cancel counts as 1 TPS. Rejected commands do not count.
- Time runs from submission to reply. It covers queueing, replication, WAL sync and matching. It excludes the order management system, client network, MQ confirmation and snapshot builds.
- All three replicas share one machine and one disk, and each run lasts 5 seconds. These are short peaks, not the sustained capacity of a real deployment.
- The data was measured on 2026-12-21, when nodes used a custom TCP protocol and before the code was condensed. See [the effect of gRPC](#effect-of-grpc) below.

Each configuration ran three times and the tables show medians. All 20 configurations are in [wal.csv](./benchmarks/wal.csv). For the effect of the allocator, see [jemalloc and mimalloc compared](./benchmarks/allocators.md).

## Choosing groups

One group submission writes several entries with a single `client_write_many` call, one entry per contract. Grouping decides the batch size and what can run in parallel.

| Concurrency 256, batch limit 128 | Commands per call | Entries per call | Syncs per run, 3 replicas | Successful TPS | P99 ms |
|---|---:|---:|---:|---:|---:|
| 1 contract | 128 | 1.0 | 10,084 | 78,026 | 4.76 |
| 4 contracts in one group | 128 | 4.0 | 10,807 | 82,120 | 4.62 |
| 4 contracts in 4 groups | 33 | 1.0 | 46,570 | 94,205 | 4.56 |
| 16 contracts, mixed groups | 33 | 2.9 | 47,743 | 91,787 | 5.17 |

Four separate groups raise TPS by 15% but need 4.3 times as many syncs as one shared group.

**Separating hot and cold contracts.** Three hot contracts receive 5,000 commands/s each and four cold ones 50 commands/s each, at a fixed rate. Latency starts at the planned send time and shows the slowest contract of each kind.

| Grouping | Groups | Hot P99 ms | Cold P99 ms | CPU ms per run |
|---|---:|---:|---:|---:|
| All separate | 7 | 4.02 | 1.80 | 2,992 |
| Hot separate, cold shared | 4 | 4.04 | 2.83 | 2,742 |
| All shared | 1 | 4.06 | 4.27 | 1,223 |

Sharing saves CPU. Separate groups are faster for cold contracts. Each cold contract has only 250 samples per run, so treat its tail as indicative.

## Concurrency and latency

| Contracts / groups | Concurrency | Successful TPS | P50 ms | P99 ms | Peak RSS |
|---|---:|---:|---:|---:|---:|
| 1 / 1 | 64 | 23,378 | 2.48 | 4.30 | 0.2 GiB |
| 1 / 1 | 256 | 78,026 | 3.04 | 4.76 | 0.4 GiB |
| 1 / 1 | 8,192 | 731,902 | 10.35 | 45.94 | 4.5 GiB |
| 4 / 4 | 16,384 | 1,599,541 | 9.84 | 17.07 | 9.2 GiB |
| 16 / 4 mixed | 16,384 | 1,470,460 | 10.85 | 21.76 | 9.1 GiB |
| 16 / 4 mixed | 32,768 | 1,959,430 | 16.74 | 31.29 | 17.0 GiB |

- A single contract peaks near concurrency 8,192. At 16,384 it drops to 677,415 TPS.
- P99 for a single contract at 8,192 varies widely. The three main runs gave 19 to 48 ms and a later [rerun](./benchmarks/wal-recheck.csv) gave 14 to 15 ms. WAL flush P99 fell from 15.5 ms to 2.1 ms over the same runs. The cause is not known.
- From commit to the start of execution on the Leader, P99 stays below 0.1 ms at concurrency 256 and is about 5 ms with 16 contracts at 32,768.

## Effect of gRPC

The versions before and after the change ran alternately on the same machine on 2026-12-22, for 3 seconds per run. Custom TCP is left of the arrow and gRPC is right.

| Scenario | Runs | Successful TPS | P50 ms | P99 ms | P99.9 ms | CPU ms per run |
|---|---:|---:|---:|---:|---:|---:|
| WAL, 1 contract, concurrency 64 | 9 | 23,249 → 22,375 | 2.57 → 2.66 | 4.44 → 4.39 | 6.48 → 7.82 | 772 → 1,034 |
| WAL, 4 groups, fixed 2,100 commands/s | 9 | 2,073 → 2,073 | 1.96 → 1.99 | 4.05 → 4.25 | 8.97 → 11.20 | 1,158 → 2,255 |
| WAL, 16 contracts mixed, concurrency 32,768 | 3 | 1,879,785 → 1,818,863 | 17.73 → 18.17 | 32.77 → 32.16 | 36.41 → 35.46 | 34,697 → 34,488 |
| In-memory log, 1 contract, concurrency 64 | 3 | 733,327 → 399,380 | 0.080 → 0.147 | 0.206 → 0.378 | 0.377 → 0.612 | 10,921 → 10,817 |

With a WAL, disk sync dominates the replication round trip. Throughput drops by 3% to 4% and P99 barely changes. CPU use rises clearly under light load. Networks between machines have not been measured.

## Slow or interrupted MQ

Three voters in one process, gRPC with a WAL, only resting GTC orders, concurrency 1,024, one run each. The new version writes to one partition of a mock cluster through `match-kafka`. The old version delivered one batch at a time and waited for its confirmation, with a fixed delay and the old TCP transport.

| Confirmation delay | Version | Accepted, orders/s | Delivered, orders/s |
|---|---|---:|---:|
| 5 ms | Old | 298,000 | 119,000 |
| 5 ms | New | 316,000 | 316,000 |

With the mock broker down under full load, new orders were refused after about 12.9 seconds. By then 4.97 million orders had been accepted and the memory of the three replicas had grown by 2.8 GB in total. The P99 of cancels during the outage was 1.6 to 2.3 ms. After the broker returned, orders were accepted again within 1.4 to 1.9 seconds and the backlog was delivered within 2.3 seconds.

After a planned leadership transfer, the events of the new Leader's first order were confirmed in about 16 to 25 ms with a 5 ms confirmation delay. These figures predate the condensed code and use a mock broker.

### Real Kafka and Redpanda

Kafka 4.4.0 and Redpanda 26.2.2 were tested on 2026-12-23, each with three nodes, 3 replicas, `min.insync.replicas=2` and one partition. Each Redpanda node was limited to 1 core, with write caching off and normal disk sync. Kafka ran with its defaults, which confirm before syncing to disk. The two ran on different machines, each together with the matching nodes, so **they cannot be compared with each other**. Network latency between machines is not included.

| Broker | Concurrency | Accepted and delivered, orders/s | Confirmation P50 ms | Confirmation P99 ms |
|---|---:|---:|---:|---:|
| Kafka | 1,024 | 277,000 | 0.24 | 0.83 |
| Kafka | 64 | 22,600 | 0.24 | 0.59 |
| Kafka | 1 | 658 | 0.21 | 0.57 |
| Redpanda | 1,024 | 117,000 | 3.67 | 5.19 |
| Redpanda | 64 | 4,100 | 3.23 | 4.60 |
| Redpanda | 1 | 123 | 3.09 | 5.00 |

Each row is one run of 4 seconds. Delivery kept up with accepted orders and left no backlog. The accepted rate was limited by how fast each machine synced the matching WAL.

**How long delivery pauses during a fault.** Faults were injected under a steady load, and the table shows the longest time without watermark progress. Matching was not affected.

| Fault | `socket.timeout.ms` | Runs | Kafka, seconds | Redpanda, seconds |
|---|---:|---:|---:|---:|
| Partition leader killed | 60,000 | 1 | 8.9 | 4.5 |
| Partition leader frozen | 60,000 | 1 | 60.9 | 60.8 |
| Partition leader frozen | 10,000 | 5 | 11.4 to 21.9 | 11.8 to 21.8 |
| Partition leader frozen | 5,000 (default) | 5 | 11.8 to 16.9 | 7.8 to 11.8 |
| Another replica frozen | 5,000 (default) | 1 | 8.1 | Not measured |

Brokers were frozen with `SIGSTOP` or `docker pause`, which leaves connections open. When librdkafka refreshes its metadata it may ask the frozen broker again and wait for another timeout, so the results fall into two groups. Kafka takes 9 seconds by default to declare a broker lost, and a shorter client timeout cannot reduce that part.

After two brokers were killed together and restarted, delivery resumed in about 12 seconds on Kafka and 7 seconds on Redpanda. No fault caused a gap or a duplicate. With 8 leadership changes per run under full load, 3 runs on each broker had no gaps, and the repeated events can be removed by `seq`.

## Restart and leadership change

Three voters and one Snapshot Learner in one process, with the in-memory router and a WAL on NVMe. Each size ran once.

| Orders in snapshot | Orders after it | WAL MiB | Old Leader re-elected to first reply ms | Reopen group ms |
|---:|---:|---:|---:|---:|
| 0 | 1 million | 50 | 7.5 | 385 |
| 0 | 5 million | 252 | 8.8 | 1,949 |
| 1 million | 640,000 | 32 | 9.4 | 631 |
| 1 million | 2.56 million | 129 | 8.1 | 1,317 |
| 1 million | 5.12 million | 258 | 8.8 | 2,496 |

A leadership change does not replay the WAL, so its time does not depend on WAL size. Restart time grows with the WAL at about 130 MiB/s of replay. The snapshot thresholds are based on that rate. The two time columns come from different runs, [snapshot-resume.csv](./benchmarks/snapshot-resume.csv) and [snapshot-replay.csv](./benchmarks/snapshot-replay.csv).

**Snapshot install.** An empty node installs over loopback TCP. A voter is then disconnected and reconnected.

| Resting orders | Snapshot MB | Build ms | Install RPC ms | Voter catch-up after reconnect ms | Peak process RSS |
|---:|---:|---:|---:|---:|---:|
| 1 million | 12.07 | 320 | 256 | 444 | 1.3 GiB |
| 5 million | 60.18 | 1,472 | 1,137 | 1,427 | 6.2 GiB |

The data is in [snapshot-install.csv](./benchmarks/snapshot-install.csv). Larger books need a longer `install_snapshot_timeout_ms`. The default is 5 seconds.

## Order book microbenchmark

With 5,000 resting orders on each side, one placement plus cancel takes 58.05 ns, with a 95% confidence interval of 57.84–58.26 ns. After warm-up, 1,000 rounds of placing, canceling and matching made 4 heap allocations and never grew the order pool.

## Method

- Debian 13, Linux 6.12, Ryzen 9 9955HX (16 cores, 32 threads), 92 GiB of memory, ext4, Rust 1.100.1, jemalloc. The machine also ran other jobs.
- About 5% of new orders are aggressive IOC and the rest are GTC. Each worker targets a depth of 8 per side and cancels once it gets there. The downstream is `NoopDownstream`.
- Extra waits for batching and the WAL are 0, and every append requests a durable sync. Each group's queue holds 4 times the total concurrency.
- The 60 runs completed 247 million commands with no submission errors, `Busy` replies or shed load. All business rejections were cancels of orders no longer on the book.
- Adding self-trade prevention and the FOK limit changed TPS by -0.7% to +4.1% across three configurations. The older data is in [wal-baseline.csv](./benchmarks/wal-baseline.csv).
- The source checksum is `aeeabb303ba27bbcd719aaf7179e95ecdc3991e183c9e358f5cedd0be96a29ba`.
- These figures predate the condensed code. A comparison with 1 and 16 contracts showed about 2% lower throughput and about 20 ns more matching time per command. Two runs of the same old build differed by less than 1% in throughput.

To reproduce one run of 16 contracts in mixed groups, use the command below. Take the parameters of other configurations from the CSV.

```bash
TMPDIR=/var/tmp cargo run --release --locked -p match-bench -- bench \
  --storage wal --transport grpc --contracts 16 --dedicated-contracts 3 \
  --contracts-per-group 13 --concurrency 32768 --batch-size 16384 \
  --depth 8 --cross-pct 5 --duration-secs 5 --out bench_results/mixed16.json
```
