# raft-matchengine

High-performance matching engine demo built with **Rust + OpenRaft (`0.10`) + configurable Multi-Raft groups + preallocated BTree order book**.

See the [design](./DESIGN.md), [WAL benchmark report](./BENCHMARK.md) and [per-run measurements](./benchmarks/wal.csv).

## Key Features

- **Deterministic In-Memory Order Book (`match-core`)**:
  - `BTreeMap<Price, PriceLevel>` + pre-allocated 64-byte `OrderNode` contiguous `OrderPool` (index-based intrusive doubly-linked FIFO queue, zero `unsafe`) + `FxHashMap<OrderId, SlotIdx>` for $O(1)$ cancel lookups.
  - Supports `GTC`, `IOC`, `FOK`, `PostOnly` limit orders, market orders with deterministic basis-point slippage guards (`slippage_bps`), and `CancelOrder`.
  - Canonical snapshots and deterministic SHA-256 state hashing across replicas.
  - The `allocations` benchmark reports heap allocations and pool growth after warm-up.
- **Order entry (`match-gateway`)** uses shard-prefixed 64-bit order IDs and a persistent client ID registry. The matcher keeps no positions or client ID mappings.
- **Multi-Raft Consensus & Role Separation (`match-raft`)**:
  - One or more contracts per Raft group. The TCP transport matches out-of-order replies by request and group, with dedicated heartbeat and snapshot connections. The in-memory router supports fault injection.
  - Per-contract tick and quantity rules, exact recent-order deduplication with a 64-bit Roaring bitmap, and `u128` aggregate depth. Market orders execute as protected IOC orders.
  - **Append-only segmented WAL** powered by `raft-log` (`0.4.8`) with configurable group commit (`flush_batch_wait`), plus an in-memory log baseline (`MemLogStore`) for A/B comparison.
  - **Ordered, at-least-once delivery**. The Relay retries a failed batch before reading the next one. A new Leader replays unconfirmed inputs in order. Downstream consumers must deduplicate by `(contract_id, seq)`.
  - **One live book per contract on the Leader**. The Leader matches committed batches immediately and retains unconfirmed inputs. An applied MQ watermark releases those inputs without executing them again.
  - **Snapshot recovery**. Voting Followers and `SnapshotLearner` execute through the replicated MQ watermark. Only `SnapshotLearner` builds snapshots, including the confirmed book and all unconfirmed inputs. Voters reuse the original bytes and Raft metadata. WAL groups persist a local copy before log compaction.
  - **Market data**. `MarketDataLearner` executes committed commands immediately and publishes trades and book deltas via `MarketDataSink`.
- **End-to-End Pipeline Telemetry (`match-telemetry`)**:
  - Stage-by-stage `HdrHistogram` waterfall (`T0→T8`: batch wait, Raft intake, WAL append/flush, replication RTT, commit→apply, per-command matching nanoseconds, relay deliver, watermark roundtrip), `getrusage` CPU/RSS, optional pre-allocated JSONL write-trace export, and `compare` A/B diff tool.
- **Pluggable Global Allocators**:
  - `mimalloc` (default), `tikv-jemallocator` (`--no-default-features --features alloc-jemalloc`), or system allocator (`--no-default-features --features alloc-system`).

## Contracts and groups

`GroupOptions::default_for(contract_id, role, storage)` assigns one contract to a group with the same ID. Use `GroupOptions::for_contracts(group_id, role, storage, rules)` to place several contracts in one group. All replicas of a group must agree on the mapping and rules. Create groups with `add_contract_group` and initialize each group once with `bootstrap_group`. A voter needs an explicit downstream sink. The benchmark opts into `NoopDownstream`.

Submit with `node.submit(contract_id, command)`. Inspect `response.rejection` for the individual business outcome. The group owns one log, one ordered Relay, one watermark and one snapshot. Each contract owns its book, sequence and recent order IDs. Reuse the original order ID and trusted timestamp on retries. The deduplication window covers the current minute plus ten preceding minutes of replicated order time. The upstream gateway owns long-lived client idempotency.

All contracts in a group share one bounded queue. One `client_write_many` call carries one log entry per represented contract. FIFO is scoped to a contract. After a leadership change only a prefix may survive. Retry uncertain calls with the original ID and timestamp. The ingress rejects new orders more than five seconds ahead of the server's Unix clock. Direct callers must supply unique IDs. The external account service enforces position limits and reduce-only constraints before forwarding executable quantities. It must reconcile fills and cancel acknowledgements before releasing reservations.

Use `node.group_for(contract_id)` for business routing and `node.group(group_id)` for consensus operations. A shared group requires an explicit contract ID for orders and depth. An MQ outage for any contract blocks subsequent deliveries in that group.

**Upgrade boundary.** The TCP frames, log batches, snapshots and aggregate depth format have changed. Start a fresh test cluster with a separate WAL root and S3 prefix. Existing installations require a verified offline migration before switching. Mixing versions or reusing legacy files is unsupported. The node directory holds `group.meta`, `snapshot.bin` and a separate `wal/` for log segments. Startup checks the node, role, group and rules recorded in `group.meta`. It rejects unmarked non-empty directories and missing segment directories.

## Order entry and retries

Open one `Gateway` on a persistent local database and share it across shards. Pass a batcher for the intended contract on its current Leader. The gateway generates the internal ID and order timestamp. The demo creates a disposable database for each run.

```rust
use match_core::{Side, TimeInForce};
use match_gateway::{Gateway, NewOrder, OrderKind};

let gateway = Gateway::open("orders.sqlite")?;
let route = leader.group_for(7).unwrap().batcher(7).unwrap();
let order = NewOrder {
    user_id: 42,
    client_order_id: Some("019445ec-203b-7091-b74c-f76e19a306b4".into()),
    side: Side::Ask,
    qty: 10,
    kind: OrderKind::Limit { price: 100, tif: TimeInForce::Gtc },
};
let receipt = gateway.shard(1).place(route, order.clone()).await?;
let retry = gateway.shard(2).place(route, order).await?;
assert_eq!(receipt, retry);
```

The high 16 bits identify the issuing shard. Each shard reserves blocks of up to 4,096 low 48-bit counters. Restart skips unused IDs. SQLite commits the original request, ID and timestamp before submission and persists the individual reply before returning it. A key is unique across shards for the same contract and account. The gateway retains it after termination or business rejection. A different payload returns `Conflict`. Without a client ID, each call gets a new internal ID.

Use `gateway.lookup(contract_id, user_id, client_order_id)` to check a pending request. Retry an uncertain submission on the current Leader using the original key and payload. If the matcher has already seen the order or its window has elapsed and the receipt is missing, reconcile `OutcomeUnknown` against downstream events. Never invent a new ID to resolve an uncertain execution.

Keep the SQLite database on one host. Back it up independently of Raft snapshots. Do not reset or clone it across active writers. The example has no automatic pruning or reconciliation. See [failure handling and deployment limits](./DESIGN.md#36-去重范围).

## Snapshot deployment

Set `GroupOptions.s3_snapshots` on every replica to use the same bucket and a prefix dedicated to this cluster. Keep the WAL and `snapshot.bin` local to each node. With S3 enabled, only the Snapshot Learner uploads objects. The Leader and Followers fetch the published bytes in the background. A single-process demo can leave this option unset to exchange snapshots through its router.

```rust
let s3 = match_raft::S3Snapshots::from_env("matching-snapshots", "cluster-a")?;
opts.s3_snapshots = Some(s3.clone());
```

Use an [IAM role with temporary credentials](https://docs.aws.amazon.com/IAM/latest/UserGuide/best-practices.html) on AWS. The Learner needs read and write access to the cluster prefix. Consumers only read objects. See [the recovery design](./DESIGN.md#21-快照发布与日志清理) for the initial manifest lookup, conditional writes and recovery checks.

If S3 or the Learner goes offline, matching and delivery continue while a quorum and storage remain available. Voters keep the WAL after their last verified recovery point. A node can restart from that local copy during an outage. If a purged WAL has lost its local snapshot, the node can recover from S3 only when the latest snapshot matches its committed log. Monitor disk space until publication resumes.

## Quick Start

Requires Rust `1.88+` (Edition 2024) and a C compiler for bundled SQLite.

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

The demo starts three voters, one Snapshot Learner and one Market Data Learner on segmented WAL. It places orders, retries a market order through another shard and checks the original receipt, matching state hashes and contiguous downstream sequences.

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

Use `--gateway-shards 16` for a closed-loop run with 16 logical issuing shards sharing one SQLite WAL. Each placement uses a distinct client ID and its timing includes both database commits. Cancels use the returned internal IDs directly. The default is direct submission. The Raft WAL sync counters exclude SQLite. The gateway option cannot be combined with paced `--rates`.

```bash
TMPDIR=/var/tmp cargo run --locked --release -p match-bench -- bench \
  --storage wal --transport tcp --contracts 4 --contracts-per-group 4 \
  --gateway-shards 16 --concurrency 256 --batch-size 128 --depth 8 \
  --duration-secs 5 --out bench_results/gateway.json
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
| `crates/match-gateway` | Sharded order IDs, persistent client idempotency and receipt lookup |
| `crates/match-core` | Pure synchronous, deterministic order book (`BTreeMap` + 64B `OrderPool` + `FxHashMap`), snapshots, SHA-256 state hash |
| `crates/match-raft` | OpenRaft `0.10` integration, `WalLogStore`/`MemLogStore`/`TracedLogStore`, `MatchStateMachine`, `Relay`, `CommandBatcher`, `MultiRaftNode`, `InMemoryRouter` & `TcpRouter` |
| `crates/match-bench` | CLI (`demo`, `bench`, `compare`), workload generator, and E2E integration tests (`cluster`, `failover_watermark`, `learner_snapshot`, `multi_contract`, `rpc_correlation`) |
