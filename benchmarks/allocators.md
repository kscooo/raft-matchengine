# jemalloc and mimalloc compared

English | [简体中文](./allocators.zh-CN.md)

**Throughput and tail latency are nearly equal. Median TPS is at most 1.7% higher with mimalloc, and the memory gap depends on the workload.** Linux builds default to jemalloc. It uses less memory in most high-concurrency runs and more under light load.

Measured on 2026-12-21 on one Linux machine from one source tree. Each of the 5 scenarios ran 6 pairs with 5 seconds of load per run, for 60 recorded runs. See the [per-run data](./allocators.csv).

| Scenario | TPS jemalloc / mimalloc | Paired change | P99 ms | Paired change | Peak RSS MiB | Paired change |
|---|---:|---:|---:|---:|---:|---:|
| 1 contract, concurrency 8,192 | 792,578 / 797,755 | -0.83% | 14.54 / 13.98 | +2.55% | 4,702 / 4,974 | -5.43% |
| 16 contracts in one group, concurrency 32,768 | 1,348,651 / 1,373,562 | -1.67% | 28.59 / 27.35 | +2.17% | 16,760 / 16,718 | +0.29% |
| 16 contracts, mixed groups, concurrency 32,768 | 1,962,913 / 1,985,650 | -0.51% | 30.30 / 30.20 | -1.02% | 17,366 / 17,858 | -2.74% |
| 4 contracts in one group, concurrency 256 | 87,627 / 87,931 | -0.36% | 4.47 / 4.40 | +1.87% | 417 / 353 | +18.48% |
| 7 contracts, fixed 15,200 commands/s | 14,859 / 14,858 | about 0% | 3.98 / 3.97 | -1.21% | 303 / 198 | +52.22% |

Values are medians of 6 runs. The paired change is the median of `jemalloc / mimalloc − 1` over the pairs. A positive number means jemalloc is higher.

- **The memory gap is consistent.** All 6 pairs agree in direction in every scenario except 16 contracts in one group.
- **The latency gap is not.** Each side won some pairs in every scenario, and single P99 changes ranged from -83% to +44%. The data does not show which side has the better tail.
- **The fixed-rate scenario is the fairest memory comparison.** Both sides process exactly the same commands. In closed-loop runs the faster side processes more.

## Method

Three voters in one process, loopback TCP, synchronous WAL on NVMe ext4, `--cross-pct 5`, tracing off. Debian 13, Ryzen 9 9955HX, 32 threads, 92 GiB of memory, Rust 1.100.1, `tikv-jemallocator 0.6.1`, `mimalloc 0.1.52`.

- Pairs ran serially with alternating order. Each start required at least 95% idle CPU, at most 5% disk activity, no build jobs and no swapping. A disturbed pair was rerun in full. No run was dropped because of its result.
- Recorded runs had no submission errors, `Busy` replies or shed load. All business rejections were cancels of orders no longer on the book.
- Runs of 5 seconds say nothing about long-term memory use or fragmentation.

Linux builds of this repository support only jemalloc. To reproduce, work in a copy. Move `mimalloc` to the non-macOS dependency section and make the mimalloc branch in `main.rs` depend only on `feature = "alloc-mimalloc"`. Then build once with `--no-default-features --features alloc-jemalloc` and once with `alloc-mimalloc`. The CSV lists the parameters of each scenario.
