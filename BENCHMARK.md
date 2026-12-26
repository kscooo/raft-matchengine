# Benchmark report

English | [简体中文](./BENCHMARK.zh-CN.md)

Measured on 2026-12-26 with three voters on one machine and the WAL synced to NVMe, 16 contracts in 4 groups process about **3.11 million successful commands per second**. The replicas share one machine and one disk and each run lasts only 3 seconds, so this is a short peak, not the sustained capacity of a real deployment.

## Throughput and latency

Time runs from submission to reply without MQ acks. Rejected commands do not count towards TPS. Each row is the median of 4 runs.

| Contracts / groups | Concurrency | Batch limit | Successful TPS | P50 ms | P99 ms | Peak RSS |
|---|---:|---:|---:|---:|---:|---:|
| 1 / 1 | 256 | 128 | 80,765 | 2.83 | 4.59 | 0.2 GiB |
| 1 / 1 | 8,192 | 4,096 | 964,208 | 8.19 | 10.68 | 1.1 GiB |
| 4 / 1 | 256 | 128 | 78,166 | 2.97 | 5.26 | 0.2 GiB |
| 4 / 4 | 256 | 128 | 93,798 | 2.44 | 4.33 | 0.3 GiB |
| 16 / 4 | 32,768 | 16,384 | 3,111,644 | 9.47 | 18.87 | 3.6 GiB |
| 4 / 4 at a fixed 2,100/s | 256 | 128 | 2,005 | 1.29 | 3.01 | 0.2 GiB |

The same load through the gRPC [order entry](./DESIGN.md#order-entry), one stream per contract, with the client on the same machine:

| Contracts / groups | Concurrency | Leader, TPS | P50 ms | P99 ms | Follower, TPS | P50 ms | P99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 / 1 | 256 | 79,900 | 2.86 | 4.62 | 79,177 | 2.89 | 4.62 |
| 1 / 1 | 8,192 | 813,831 | 10.06 | 13.21 | 782,628 | 10.26 | 12.75 |
| 16 / 4 | 32,768 | 2,353,269 | 12.68 | 21.36 | 2,103,654 | 14.35 | 24.31 |

## Restart, failover and snapshots

A failover does not replay the WAL. Restart time grows with the WAL, which is the basis for the snapshot thresholds.

| Orders in the snapshot | Orders after it | Re-election to first reply ms | Reopening the group ms |
|---:|---:|---:|---:|
| 0 | 1,000,000 | 7.7 | 383 |
| 1,000,000 | 640,000 | 7.4 | 606 |
| 1,000,000 | 2,560,000 | 7.4 | 1,300 |

| Resting orders | Snapshot MB | Lock held ms | Build ms | Install RPC ms | Voter caught up ms |
|---:|---:|---:|---:|---:|---:|
| 1,000,000 | 20.2 | 101 | 282 | 194 | 396 |
| 5,000,000 | 101.6 | 581 | 1,439 | 1,021 | 1,243 |

## Real Kafka and Redpanda

Measured on 2026-12-23 with an earlier version of the code, Kafka 4.4.0 and Redpanda 26.2.2 on three nodes with 3 replicas. When the partition leader was killed or frozen, or two brokers were killed and restarted, delivery paused for 4.5 to 16.9 s. Matching was not affected and no scenario left a gap.

## Method

Debian 13, Ryzen 9 9955HX (16 cores, 32 threads), 92 GiB of memory, ext4, Rust 1.100, jemalloc. About 5% of new orders are aggressive IOC and the rest GTC. Each task fills 8 orders per side and then starts to cancel. The downstream sends nothing. The command is in the [README](./README.md#tests-and-benchmarks).
