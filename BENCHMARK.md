# Benchmark report

English | [简体中文](./BENCHMARK.zh-CN.md)

Three voters on one machine, with the WAL synced to NVMe, process about **1.76 million successful commands per second** across 16 contracts in mixed groups. The replicas share one machine and one disk and each run lasts only 3 seconds, so this is a short peak, not the sustained capacity of a real deployment.

## Throughput and latency

Measured on 2026-12-23. Each row is the median of 4 runs, see [wal.csv](./benchmarks/wal.csv). Time runs from submission to reply without the client network and MQ acks. Rejected commands do not count towards TPS.

| Contracts / groups | Concurrency | Batch limit | Successful TPS | P50 ms | P99 ms | Peak RSS |
|---|---:|---:|---:|---:|---:|---:|
| 1 / 1 | 64 | 128 | 22,636 | 2.62 | 4.36 | 0.2 GiB |
| 1 / 1 | 256 | 128 | 86,409 | 2.70 | 4.41 | 0.3 GiB |
| 1 / 1 | 8,192 | 4,096 | 610,177 | 13.07 | 16.91 | 1.3 GiB |
| 4 / 1 shared | 256 | 128 | 84,585 | 2.75 | 4.50 | 0.3 GiB |
| 4 / 4 separate | 256 | 128 | 98,386 | 2.42 | 4.28 | 0.3 GiB |
| 16 / 1 shared | 32,768 | 16,384 | 1,208,973 | 26.14 | 33.48 | 3.7 GiB |
| 16 / 4 mixed | 32,768 | 16,384 | 1,762,085 | 15.07 | 36.57 | 4.1 GiB |
| 4 / 4 at a fixed 2,100/s in total | 256 | 128 | 2,075 | 1.76 | 3.92 | 0.3 GiB |

One group for each of 4 contracts reaches 16% more TPS than one shared group, at 4.3 times the WAL syncs and 2.8 times the CPU.

## Restart, failover and snapshots

| Orders in the snapshot | Orders after it | WAL MiB | Re-election to first reply ms | Reopening the group ms |
|---:|---:|---:|---:|---:|
| 0 | 1,000,000 | 49 | 7.6 | 382 |
| 1,000,000 | 640,000 | 32 | 6.5 | 589 |
| 1,000,000 | 2,560,000 | 127 | 7.7 | 1,328 |

A failover does not replay the WAL, so its time does not depend on the WAL size. Restart time grows with the WAL, which is the basis for the snapshot thresholds.

| Resting orders | Snapshot MB | Lock held ms | Build ms | Install RPC ms | Voter caught up ms |
|---:|---:|---:|---:|---:|---:|
| 1,000,000 | 12.06 | 107 | 263 | 174 | 378 |
| 5,000,000 | 59.72 | 589 | 1,388 | 1,021 | 1,170 |

See [restart.csv](./benchmarks/restart.csv) and [snapshot-install.csv](./benchmarks/snapshot-install.csv).

## Real Kafka and Redpanda

Measured on 2026-12-23 with Kafka 4.4.0 and Redpanda 26.2.2 on three nodes with 3 replicas and one partition, when events still included book changes. The machines and flush settings differ, so **do not compare them with each other**.

| Item | Kafka | Redpanda |
|---|---:|---:|
| Accepted and delivered per second, concurrency 1,024 | 277,000 | 117,000 |
| Ack P50 / P99 ms, concurrency 1,024 | 0.24 / 0.83 | 3.67 / 5.19 |
| Partition leader killed, seconds without delivery | 8.9 | 4.5 |
| Partition leader frozen, seconds without delivery | 11.8 to 16.9 | 7.8 to 11.8 |
| Two brokers killed and restarted, seconds without delivery | about 12 | about 7 |

Matching was not affected during the faults, and no scenario left a gap.

## Method

Debian 13, Ryzen 9 9955HX (16 cores, 32 threads), 92 GiB of memory, ext4, Rust 1.100, jemalloc. About 5% of new orders are aggressive IOC and the rest GTC. Each task targets a depth of 8 per side and then starts to cancel. The downstream is `NoopDownstream`.

```bash
TMPDIR=/var/tmp cargo run --release --locked -p match-bench -- bench \
  --contracts 16 --dedicated-contracts 3 --contracts-per-group 13 \
  --concurrency 32768 --batch-size 16384 --depth 8 --cross-pct 5 --duration-secs 3
```
