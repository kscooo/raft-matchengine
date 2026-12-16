# raft-matchengine

High-performance spot matching engine demo built with **Rust + OpenRaft (`0.10`) + Multi-Raft per-market sharding + zero-allocation BTree order book**.

See [DESIGN.md](./DESIGN.md) for the complete technical architecture, data structures, Rust memory/cache practices, and telemetry pipeline.

## Key Features

- **Deterministic In-Memory Order Book (`match-core`)**:
  - `BTreeMap<Price, PriceLevel>` + pre-allocated 64-byte `OrderNode` contiguous `OrderPool` (index-based intrusive doubly-linked FIFO queue, zero `unsafe`) + `FxHashMap<OrderId, SlotIdx>` for $O(1)$ cancel lookups.
  - Supports `GTC`, `IOC`, `FOK`, `PostOnly` limit orders, market orders with deterministic basis-point slippage guards (`slippage_bps`), and `CancelOrder`.
  - Canonical snapshots and deterministic SHA-256 state hashing across replicas.
  - Verified **0 heap allocations** on the steady-state hot path via `dhat`.
- **Multi-Raft Consensus & Role Separation (`match-raft`)**:
  - One Raft Group per market shard (`MarketId`), sharing transport connections (both fault-injectable `InMemoryRouter` and native length-prefixed binary `TcpRouter`).
  - **Append-only segmented WAL** powered by `raft-log` (`0.4.8`) with configurable group commit (`flush_batch_wait`), plus an in-memory log baseline (`MemLogStore`) for A/B comparison.
  - **Zero-loss failover**: Voting Followers buffer unconfirmed commands in a `pending` queue gated by `AdvanceWatermark` written back asynchronously by Leader's `Relay`. Upon leader promotion, the new Leader drains `pending` and redelivers through its `Relay` (deduplicated downstream by contiguous `seq`).
  - **Non-voting Learners**: `SnapshotLearner` (offloads periodic snapshots and cold-start catch-up) and `MarketDataLearner` (emits public trade & book-level delta events directly via `MarketDataSink` without dragging quorum).
- **End-to-End Pipeline Telemetry (`match-telemetry`)**:
  - Stage-by-stage `HdrHistogram` waterfall (`T0→T8`: batch wait, Raft intake, WAL append/flush, replication RTT, commit→apply, per-command matching nanoseconds, relay deliver, watermark roundtrip), `getrusage` CPU/RSS, optional pre-allocated JSONL write-trace export, and `compare` A/B diff tool.
- **Pluggable Global Allocators**:
  - `mimalloc` (default), `tikv-jemallocator` (`--no-default-features --features alloc-jemalloc`), or system allocator (`--no-default-features --features alloc-system`).

## Quick Start

Requires Rust `1.88+` (Edition 2024).

### 1. Run Unit, Zero-Alloc & E2E Tests

```bash
# Run all unit tests + failover/learner/multi-raft E2E tests
cargo test --workspace

# Run heap-allocation audit (asserts 0 allocations on steady-state hot path)
cargo test -p match-core --test zero_alloc
```

### 2. Run the 5-Node Cluster Demo

Starts 3 Voters + 1 SnapshotLearner + 1 MarketDataLearner on segmented WAL, submits orders/trades, and verifies identical SHA-256 state hashes and contiguous downstream sequences:

```bash
cargo run --release -p match-bench -- demo
```

### 3. Run Benchmarks & A/B Compare

```bash
# Baseline: in-memory log, 4 markets over native TCP
cargo run --release -p match-bench -- bench \
  --tag mem-tcp-4m --storage mem --transport tcp --markets 4 \
  --duration-secs 5 --concurrency 64 --batch-size 128 \
  --out bench_results/mem_tcp_4m.json

# Candidate: segmented WAL (flush wait = 200us), 4 markets over native TCP + trace export
cargo run --release -p match-bench -- bench \
  --tag wal-tcp-4m --storage wal --wal-flush-wait-us 200 --transport tcp --markets 4 \
  --duration-secs 5 --concurrency 64 --batch-size 128 \
  --trace --out bench_results/wal_tcp_4m.json --trace-out bench_results/wal_tcp_4m_trace.jsonl

# Compare two runs side-by-side
cargo run --release -p match-bench -- compare \
  bench_results/mem_tcp_4m.json bench_results/wal_tcp_4m.json
```

### 4. Pure OrderBook Microbenchmark

```bash
cargo bench -p match-core
```

## Workspace Layout

| Crate | Purpose |
|---|---|
| `crates/match-telemetry` | Monotonic clock, `HdrHistogram` phase metrics, pre-allocated `WriteTrace`, `getrusage`, waterfall & A/B diff reporting |
| `crates/match-core` | Pure synchronous, deterministic order book (`BTreeMap` + 64B `OrderPool` + `FxHashMap`), snapshots, SHA-256 state hash |
| `crates/match-raft` | OpenRaft `0.10` integration, `WalLogStore`/`MemLogStore`/`TracedLogStore`, `MatchStateMachine`, `Relay`, `CommandBatcher`, `MultiRaftNode`, `InMemoryRouter` & `TcpRouter` |
| `crates/match-bench` | CLI (`demo`, `bench`, `compare`), workload generator, and E2E integration tests (`failover_watermark`, `learner_snapshot`, `multi_market`) |
