# raft-matchengine

High-performance matching engine demo built with **Rust + OpenRaft (`0.10`) + configurable Multi-Raft groups + preallocated BTree order book**.

See the [design](./DESIGN.md), [WAL benchmark report](./BENCHMARK.md) and [per-run measurements](./benchmarks/wal.csv).

## Key Features

- **Deterministic In-Memory Order Book (`match-core`)**:
  - `BTreeMap<Price, PriceLevel>` + pre-allocated 64-byte `OrderNode` contiguous `OrderPool` (index-based intrusive doubly-linked FIFO queue, zero `unsafe`) + `FxHashMap<OrderId, SlotIdx>` for $O(1)$ cancel lookups.
  - Supports `GTC`, `IOC`, `FOK`, `PostOnly` limit orders, market orders with deterministic basis-point slippage guards (`slippage_bps`), and `CancelOrder`.
  - Prevents self-trades for matching `user_id` values with mandatory `CancelMaker` on every contract.
  - Canonical snapshots and deterministic SHA-256 state hashing across replicas.
  - The `allocations` benchmark reports heap allocations and pool growth after warm-up.
- **Multi-Raft Consensus & Role Separation (`match-raft`)**:
  - One or more contracts per Raft group. The TCP transport matches out-of-order replies by request and group, with dedicated heartbeat and snapshot connections. The in-memory router supports fault injection.
  - Per-contract tick and quantity rules, exact recent-order deduplication with a 64-bit Roaring bitmap, and `u128` aggregate depth. Market orders execute as protected IOC orders.
  - **Append-only segmented WAL** powered by `raft-log` (`0.4.8`) with configurable group commit (`flush_batch_wait`), plus an in-memory log baseline (`MemLogStore`) for A/B comparison.
  - **Ordered, at-least-once delivery**. The Relay retries a failed batch before reading the next one. A new Leader replays unconfirmed inputs in order. Downstream consumers must deduplicate by `(contract_id, seq)`.
  - **One live book per contract on the Leader**. The Leader matches committed batches immediately and retains unconfirmed inputs. An applied MQ watermark releases those inputs without executing them again.
  - **Snapshot recovery**. Voting Followers and `SnapshotLearner` execute through the replicated MQ watermark. Only `SnapshotLearner` builds snapshots. It decodes and validates the exact bytes before saving or publishing them. Voters reuse those bytes and Raft metadata without rebuilding the live book. WAL groups persist a local copy before log compaction.
  - **Market data**. `MarketDataLearner` executes committed commands immediately and publishes trades and book deltas via `MarketDataSink`.
- **End-to-End Pipeline Telemetry (`match-telemetry`)**:
  - Stage-by-stage `HdrHistogram` waterfall (`T0→T8`: batch wait, Raft intake, WAL append/flush, replication RTT, commit→apply, per-command matching nanoseconds, relay deliver, watermark roundtrip), `getrusage` CPU/RSS, optional pre-allocated JSONL write-trace export, and `compare` A/B diff tool.
  - `commit_to_apply_ns` measures the interval from entry into `save_committed` until the Leader starts applying each business log entry. Both aggregate and per-group histograms work with tracing off. Control records and replay are excluded.
- **Pluggable Global Allocators**:
  - `mimalloc` (default), `tikv-jemallocator` (`--no-default-features --features alloc-jemalloc`), or system allocator (`--no-default-features --features alloc-system`).

## Contracts and groups

`GroupOptions::default_for(contract_id, role, storage)` assigns one contract to a group with the same ID. Use `GroupOptions::for_contracts(group_id, role, storage, rules)` to place several contracts in one group. All replicas of a group must agree on the mapping and rules. Create groups with `add_contract_group` and initialize each group once with `bootstrap_group`. A voter needs an explicit downstream sink. The benchmark opts into `NoopDownstream`.

Submit with `node.submit(contract_id, command)`. Inspect `response.rejection` for the individual business outcome. The group owns one log, one ordered Relay, one watermark and one snapshot. Each contract owns its book, sequence and recent order IDs. Reuse the original order ID and trusted timestamp on retries. The deduplication window covers the current minute plus ten preceding minutes of replicated order time.

All contracts in a group share one bounded queue. One `client_write_many` call carries one log entry per represented contract. FIFO is scoped to a contract. After a leadership change only a prefix may survive. The receiving node rejects limit and market orders more than five seconds ahead of its Unix clock with `FutureTimestamp` before enqueueing them. This limit is fixed. Replaying committed entries never checks the wall clock.

Use `node.group_for(contract_id)` for business routing and `node.group(group_id)` for consensus operations. A shared group requires an explicit contract ID for orders and depth. An MQ outage for any contract blocks subsequent deliveries in that group.

**Upgrade boundary.** The TCP frames, log batches, snapshots and aggregate depth format have changed. Start a fresh test cluster with a separate WAL root and S3 prefix. Existing installations require a verified offline migration before switching. Mixing versions or reusing legacy files is unsupported. The node directory holds `group.meta`, `snapshot.bin` and a separate `wal/` for log segments. Startup checks the node, role, group and rules recorded in `group.meta`. It rejects unmarked non-empty directories and missing segment directories.

Group configuration version **5** covers the STP policy, the FOK preflight limit and the per-user open order limit. Older groups fail the configuration check before replay or snapshot installation. Preserve the original data and migrate offline before changing rules or versions.

## Self-trade prevention and open orders

`ContractRules.stp_mode` uses `StpMode::CancelMaker`. When a taker reaches its own order, the matcher cancels the maker's entire remaining quantity. It continues with the next order in price and FIFO order with the taker's quantity unchanged. The comparison uses the exact `user_id` on the contract. There is no per-order override or grouping across different user IDs.

`ContractRules.max_fok_makers` defaults to 1,000. FOK preflight checks the first N eligible makers in price and FIFO order. Own orders count against N and contribute no liquidity. A fill on maker N succeeds. If more eligible orders exist but the first N cannot fill the order, the rejection is `MakerLimitExceeded`. Exhausting the available orders within N gives `FokInsufficientLiquidity`. Rejection leaves all resting orders intact.

GTC, IOC and market orders can match beyond N, including STP cancellations. Market orders keep the original price guard. IOC and market remainders expire with `IocRemainder`. A crossing PostOnly rejects before touching any maker. User cancellations carry `UserRequest` and STP cancellations carry `SelfTradePrevention`.

`ContractRules.max_open_orders_per_user` defaults to 500 resting orders per user per contract, counting both sides together. Both limits must be positive. Only the resting part of a GTC or PostOnly uses a slot. A partial maker fill keeps its slot. A full fill, user cancellation or STP cancellation frees it immediately.

A user at the limit can still take liquidity. If no slot remains after matching, an unfilled GTC or PostOnly is rejected with `RejectReason::OpenOrderLimitExceeded`. A partially filled GTC keeps all fills and reports only the canceled remainder with `CancelReason::OpenOrderLimitExceeded`. Each book rebuilds its counts from the resting orders on recovery.

## Order entry and retries

The external order management system assigns a unique `u64` order ID per contract, supplies a trusted Unix timestamp in nanoseconds and maps client retries to the same command. It enforces `reduce_only` against positions and reconciles fills and cancellations. The matcher accepts internal orders and cancels. It stores no positions or client ID mappings. Both `client_order_id` and `reduce_only` are rejected as unknown fields on an internal order.

```rust
use match_core::{MatchCommand, RejectReason, Side, TimeInForce};

let order = MatchCommand::PlaceLimit {
    order_id,
    user_id,
    side: Side::Ask,
    price: 100,
    qty: 10,
    tif: TimeInForce::Gtc,
    timestamp_ns,
};
let first = leader.submit(contract_id, order).await?;
assert_eq!(first.rejection, None);
let retry = leader.submit(contract_id, order).await?;
assert_eq!(retry.rejection, Some(RejectReason::DuplicateOrderId));
assert_eq!(retry.trades_executed, 0);
```

When the outcome is uncertain, the caller must reconcile the complete event stream for the contract. A stale retry can leave a live order on the book. An unfilled IOC can emit only a cancellation. Retry the original command unchanged only if the caller still authorizes a first execution. Never refresh the timestamp or assign a new ID automatically. See [deduplication and recovery](./DESIGN.md#36-去重范围).

## Snapshot deployment

Set `GroupOptions.s3_snapshots` on every replica to use the same bucket and a prefix dedicated to this cluster. Keep the WAL and `snapshot.bin` local to each node. With S3 enabled, only the Snapshot Learner uploads objects. The Leader and Followers fetch the published bytes in the background. A single-process demo can leave this option unset to exchange snapshots through its router.

```rust
let s3 = match_raft::S3Snapshots::from_env("matching-snapshots", "cluster-a")?;
opts.s3_snapshots = Some(s3.clone());
```

Use an [IAM role with temporary credentials](https://docs.aws.amazon.com/IAM/latest/UserGuide/best-practices.html) on AWS. The Learner needs read and write access to the cluster prefix. Consumers only read objects. See [the recovery design](./DESIGN.md#21-快照发布与日志清理) for the initial manifest lookup, conditional writes and recovery checks.

If S3 or the Learner goes offline, matching and delivery continue while a quorum and storage remain available. Voters keep the WAL after their last verified recovery point. A node can restart from that local copy during an outage. If a purged WAL has lost its local snapshot, the node can recover from S3 only when the latest snapshot matches its committed log. Monitor disk space until publication resumes.

An invalid snapshot stops the affected Learner's Raft group before it can replace the previous file or publish to S3. Investigate the failing group and restore the Learner from a known good snapshot and WAL. Online compaction requires a manifest with `learner_verified: true`. An older v2 manifest without the flag can still be checked in full during recovery of an already purged WAL. Only trusted Snapshot Learners should have write access to the prefix.

## Quick Start

Requires Rust `1.88+` (Edition 2024).

### 1. Run the E2E tests

The default E2E suite runs a loopback HTTP service that emulates S3 GET, PUT, ETags and conditional writes. It needs no AWS account, external storage or Docker. See [the scenario matrix](./DESIGN.md#23-e2e-验证).

```bash
cargo test --locked -p match-bench --test '*'
```

#### Run against Moto

For a separate S3-compatible endpoint, start [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html) on the development machine in an isolated Python environment.

```bash
python -m pip install 'moto[server]'
moto_server -H 127.0.0.1 -p 5000
```

In a second terminal, create the test bucket and run the suite. The process crash, S3 restore and election scenarios use the supplied loopback port with test credentials. Fault injection still uses the built-in HTTP service.

```bash
curl --fail -X PUT http://127.0.0.1:5000/matching-e2e
MATCH_E2E_MOTO_PORT=5000 cargo test --locked -p match-bench --test '*'
```

### 2. Run the 5-Node Cluster Demo

The demo starts three voters, one Snapshot Learner and one Market Data Learner on segmented WAL. It submits internal commands and retries a filled market order with the same ID and timestamp. It checks that the retry is rejected without another fill, all five state hashes agree and the downstream event sequence has no gaps.

```bash
cargo run --release -p match-bench -- demo
```

To observe S3 publication with the same Moto bucket, use the following command. The demo generates a fresh prefix, triggers a snapshot on the Learner and waits until all five nodes have cached it. Use these HTTP and credential settings only with the loopback emulator.

```bash
AWS_ENDPOINT=http://127.0.0.1:5000 AWS_ALLOW_HTTP=true AWS_DEFAULT_REGION=us-east-1 \
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
cargo run --release -p match-bench -- demo --s3-bucket matching-e2e
```

### 3. Run Benchmarks & A/B Compare

For durable WAL measurements, point `TMPDIR` at a directory on the intended disk and verify its filesystem. The benchmark creates a temporary log root there. With Linux, `findmnt -T /var/tmp` shows the backing device. A tmpfs run measures memory-backed files.

Each worker times successful calls from just before submission through the individual matching reply. The report merges the workers’ histograms before calculating percentiles. `submit_ok_ns` covers placements and cancellations. `place_ok_ns` covers placements only. Both include queueing. `wal_flush_ns` covers append through the sync callback across all replicas. The asynchronous MQ acknowledgement is outside the client latency metric.

`--contracts 4` creates four independent groups by default. Add `--contracts-per-group 2` to put them in two groups or `--contracts-per-group 4` to share a single group. Total concurrency is split across contracts. The report counts successful commands, business rejections by reason, submission failures and executed trades separately. Throughput excludes rejected commands and measures Leader application before MQ acknowledgement. Older reports included rejections and cannot be directly compared.

To exercise group batching, submit to four contracts in the same group. The workload generates synthetic IDs for this disposable benchmark only.

```bash
TMPDIR=/var/tmp cargo run --locked --release -p match-bench -- bench \
  --storage wal --transport tcp --contracts 4 --contracts-per-group 4 \
  --concurrency 256 --batch-size 128 --depth 8 --duration-secs 5 \
  --out bench_results/shared.json
```

To measure three dedicated and four shared contracts with fixed arrival rates, use the following command. The report includes per-group batch sizes, first replication request delay and actual WAL sync counts, plus per-contract reply percentiles. Check `load_shed` before comparing paced runs.

```bash
TMPDIR=/var/tmp cargo run --release -p match-bench -- bench \
  --storage wal --transport tcp --contracts 7 --dedicated-contracts 3 \
  --contracts-per-group 4 --rates 5000,5000,5000,50,50,50,50 \
  --duration-secs 5 --concurrency 256 --out bench_results/mixed.json
```

```bash
cargo run --release -p match-bench -- bench \
  --tag mem-tcp-4c --storage mem --transport tcp --contracts 4 \
  --duration-secs 5 --concurrency 64 --batch-size 128 \
  --out bench_results/mem_tcp_4c.json

cargo run --release -p match-bench -- bench \
  --tag wal-tcp-4c --storage wal --wal-flush-wait-us 200 --transport tcp --contracts 4 \
  --duration-secs 5 --concurrency 64 --batch-size 128 \
  --trace --out bench_results/wal_tcp_4c.json --trace-out bench_results/wal_tcp_4c_trace.jsonl

cargo run --release -p match-bench -- compare \
  bench_results/mem_tcp_4c.json bench_results/wal_tcp_4c.json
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
| `crates/match-bench` | CLI (`demo`, `bench`, `compare`), workload generator, and E2E integration tests (`bench_report`, `cluster`, `failover_watermark`, `learner_snapshot`, `multi_contract`, `rpc_correlation`) |
