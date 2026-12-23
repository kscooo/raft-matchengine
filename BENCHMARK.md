# Benchmark report

English | [简体中文](./BENCHMARK.zh-CN.md)

Three voters on one machine, with the WAL synced to NVMe, process about **1.76 million successful commands per second** across 16 contracts in mixed groups.

- One successful order or cancel counts as 1 TPS. Rejected commands do not count.
- Time runs from submission to reply and covers queueing, replication, WAL sync and matching. It excludes the gateway, the client network and MQ acks.
- The three replicas share one machine and one disk, and each run lasts only 3 seconds. This is a short peak, not the sustained capacity of a real deployment.

## Throughput and latency

Measured on 2026-12-23. Each row is the median of 4 runs, see [wal.csv](./benchmarks/wal.csv).

| Contracts / groups | Concurrency | Batch limit | Successful TPS | P50 ms | P99 ms | Peak RSS |
|---|---:|---:|---:|---:|---:|---:|
| 1 / 1 | 64 | 128 | 22,636 | 2.62 | 4.36 | 0.2 GiB |
| 1 / 1 | 256 | 128 | 86,409 | 2.70 | 4.41 | 0.3 GiB |
| 1 / 1 | 8,192 | 4,096 | 610,177 | 13.07 | 16.91 | 1.3 GiB |
| 16 / 1 shared | 32,768 | 16,384 | 1,208,973 | 26.14 | 33.48 | 3.7 GiB |
| 16 / 4 mixed | 32,768 | 16,384 | 1,762,085 | 15.07 | 36.57 | 4.1 GiB |
| 4 / 4 at a fixed 2,100/s in total | 256 | 128 | 2,075 | 1.76 | 3.92 | 0.3 GiB |

**How to group**　4 contracts with a total concurrency of 256. Separate groups reach 16% more TPS, at 4.3 times the WAL syncs and 2.8 times the CPU.

| Grouping | Commands/write | Entries/write | WAL syncs/run | Successful TPS | P99 ms | CPU ms/run |
|---|---:|---:|---:|---:|---:|---:|
| One shared group | 128 | 4 | 2,234 | 84,585 | 4.50 | 1,610 |
| One group each | 33 | 1 | 9,687 | 98,386 | 4.28 | 4,441 |

With three busy contracts at 5,000/s each and four quiet ones at 50/s each, the P99 of the quiet contracts was 1.80 ms in separate groups and 4.27 ms in one shared group (older build, 2026-12-21).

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

Nodes use gRPC over loopback. See [restart.csv](./benchmarks/restart.csv) and [snapshot-install.csv](./benchmarks/snapshot-install.csv).

**A lagging Follower**　One Follower is cut off for 2 s at full load on a 1 Gbit/s link. One group catches up in 7.6 s while the load continues. With 16 groups the gap shrinks slowly, and closes 1.6 s after the load stops.

## Real Kafka and Redpanda

Measured on 2026-12-23 with Kafka 4.4.0 and Redpanda 26.2.2 with the build before the simplification. The simplified build repeated the failovers and the first two and the last fault for both brokers in Docker on one machine, again without a gap. Book changes have since been removed from the events, which has not been measured again. Both used three nodes, 3 replicas, `min.insync.replicas=2` and one partition. In the tables below they ran on different machines and differ in whether they flush before the ack, so **do not compare them with each other**.

| Broker | Concurrency | Accepted and delivered (per second) | Ack P50 ms | Ack P99 ms |
|---|---:|---:|---:|---:|
| Kafka | 1,024 | 277,000 | 0.24 | 0.83 |
| Kafka | 64 | 22,600 | 0.24 | 0.59 |
| Redpanda | 1,024 | 117,000 | 3.67 | 5.19 |
| Redpanda | 64 | 4,100 | 3.23 | 4.60 |

**How long delivery stops during a fault**　Matching was not affected. No scenario left a gap, and repeated events can be removed by `seq`.

| Fault | Kafka s | Redpanda s |
|---|---:|---:|
| Kill the partition leader | 8.9 | 4.5 |
| Freeze the partition leader, `socket.timeout.ms` 5,000 (default) | 11.8 to 16.9 | 7.8 to 11.8 |
| Freeze the partition leader, `socket.timeout.ms` 60,000 | 60.9 | 60.8 |
| Kill two brokers at once, then restart them | about 12 | about 7 |

## Allocators and microbenchmark

- **jemalloc and mimalloc**　Throughput and tail latency are about equal, and the median TPS differs by at most 1.7%. jemalloc mostly uses less memory at high concurrency and more at low load. It is the default on Linux. 60 runs on 2026-12-21 with an older build, see [allocators.csv](./benchmarks/allocators.csv).
- **Order book**　With 5,000 resting orders per side, one place plus one cancel takes about 32 ns. After warm-up, 1,000 rounds of place, cancel and match make 4 heap allocations in total.

## Method

- Debian 13, Ryzen 9 9955HX (16 cores, 32 threads), 92 GiB of memory, ext4, Rust 1.100, jemalloc. The machine also runs other jobs.
- About 5% of new orders are aggressive IOC and the rest GTC. Each task targets a depth of 8 per side and then starts to cancel. The downstream is `NoopDownstream`.
- There were no submission errors, `Busy` replies or shed commands. All business rejections were cancels of orders no longer on the book.
- Runs alternated with `e463d97`, the build before the simplification. TPS changed by -1.6% to +2.1% and P99 by -1.8% to +7.6%, depending on the configuration.
- After book changes left the MQ, alternating with the previous `2e7ca55` for 4 to 10 runs, the TPS of each configuration changes by +0.1% to +3.2% and P99 by -3.9% to +4.1%. Events per command drop from 2.0 to 1.0, and the peak memory of unconfirmed events drops by 54% to 57%. The tables above were not measured again.

```bash
TMPDIR=/var/tmp cargo run --release --locked -p match-bench -- bench \
  --contracts 16 --dedicated-contracts 3 --contracts-per-group 13 \
  --concurrency 32768 --batch-size 16384 --depth 8 --cross-pct 5 --duration-secs 3
```
