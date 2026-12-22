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
  - One or more contracts per Raft group. Nodes talk over gRPC (`tonic`), with dedicated heartbeat and snapshot connections shared by all groups. The in-memory router supports fault injection.
  - Per-contract tick and quantity rules, exact recent-order deduplication with a 64-bit Roaring bitmap, and `u128` aggregate depth. Market orders execute as protected IOC orders.
  - **Append-only segmented WAL** powered by `raft-log` (`0.4.8`) with configurable group commit (`flush_batch_wait`), plus an in-memory log baseline (`MemLogStore`) for A/B comparison.
  - **Ordered, at-least-once delivery**. The Relay merges the events of each contract into messages, keeps up to five in flight and confirms only a contiguous log prefix. After a failure it resends from the first unconfirmed message. A new Leader replays unconfirmed inputs in order. Downstream consumers must deduplicate by `(contract_id, seq)`.
  - **One live book per contract on the Leader**. The Leader matches committed batches immediately and retains unconfirmed inputs. An applied MQ watermark releases those inputs without executing them again.
  - **Snapshot recovery**. Voting Followers and `SnapshotLearner` execute through the replicated MQ watermark. Only `SnapshotLearner` builds snapshots. It decodes and validates the exact bytes before saving or publishing them. Voters reuse those bytes and Raft metadata without rebuilding the live book. WAL groups persist a local copy before log compaction.
  - **Market data**. `MarketDataLearner` executes committed commands immediately and publishes trades and book deltas via `MarketDataSink`.
- **End-to-End Pipeline Telemetry (`match-telemetry`)**:
  - Stage-by-stage `HdrHistogram` waterfall (`T0→T8`: batch wait, Raft intake, WAL append/flush, replication RTT, commit→apply, per-command matching nanoseconds, relay deliver, watermark roundtrip), `getrusage` CPU/RSS, optional pre-allocated JSONL write-trace export, and `compare` A/B diff tool.
  - `commit_to_apply_ns` measures the interval from entry into `save_committed` until the Leader starts applying each business log entry. Both aggregate and per-group histograms work with tracing off. Control records and replay are excluded.
- **Benchmark allocators**. Run published benchmarks on Linux with **jemalloc** (`tikv-jemallocator`). The CLI and both order book benchmarks select it automatically. Local macOS builds of these tools use mimalloc. The engine libraries leave allocator selection to the executable.

## Contracts and groups

`GroupOptions::default_for(contract_id, role, storage)` assigns one contract to a group with the same ID. Use `GroupOptions::for_contracts(group_id, role, storage, rules)` to place several contracts in one group. All replicas of a group must agree on the mapping and rules. Create groups with `add_contract_group` and initialize each group once with `bootstrap_group`. A voter needs an explicit downstream sink that has a destination for every contract in the group. The benchmark opts into `NoopDownstream`. See [Downstream delivery](#downstream-delivery) for Kafka.

Submit with `node.submit(contract_id, command)`. Inspect `response.rejection` for the individual business outcome. The group owns one log, one ordered Relay, one watermark and one snapshot. Each contract owns its book, sequence and recent order IDs. Reuse the original order ID and trusted timestamp on retries. The deduplication window covers the current minute plus ten preceding minutes of replicated order time.

All contracts in a group share one bounded queue. One `client_write_many` call carries one log entry per represented contract. FIFO is scoped to a contract. After a leadership change only a prefix may survive. The receiving node rejects limit and market orders more than five seconds ahead of its Unix clock with `FutureTimestamp` before enqueueing them. This limit is fixed. A limit or market order that waits in the queue longer than `BatcherConfig::max_queue_wait`, five seconds by default, returns `QueueTimeout` before it reaches the log. That attempt did not execute and did not register its order ID. Cancels never expire. Replaying committed entries never checks the wall clock.

Use `node.group_for(contract_id)` for business routing and `node.group(group_id)` for consensus operations. A shared group requires an explicit contract ID for orders and depth. A contract whose MQ partition is unavailable holds back the watermark of its whole group. Other contracts in the group keep delivering until the backlog limit is reached.

Start each experiment with a fresh WAL root and, if used, a separate S3 prefix. The node directory holds `group.meta`, `snapshot.bin` and a separate `wal/` for log segments. Startup checks the node, role, group and rules recorded in `group.meta`. It rejects unmarked non-empty directories and missing segment directories.

Group configuration version **5** covers the STP policy, the FOK preflight limit and the per-user open order limit. The configuration must match before replay or snapshot installation.

## Downstream delivery

`match-kafka` delivers to any broker that speaks the Kafka protocol, such as Kafka, Redpanda or AutoMQ. Each contract is written to one fixed partition.

```rust
let mut client = ClientConfig::new();
client.set("bootstrap.servers", "broker-1:9092,broker-2:9092");
let kafka = KafkaDownstream::new(client, "match-events", BTreeMap::from([(7, 0), (8, 1)]));
node.add_contract_group(opts, Some(kafka), None).await?;
```

The adapter always sets `enable.idempotence=true`, `enable.gapless.guarantee=true`, `acks=all`, `message.timeout.ms=0` and `linger.ms=0`. Every other client setting comes from the caller. The build omits TLS and SASL. Enable the `ssl` or `sasl` feature of `rdkafka` if the brokers require them.

- **Messages**. Each value is a Protobuf `EventBatch`, defined in [events.proto](./crates/match-wire/proto/events.proto). The sequence of event `i`, counted from zero, is `first_seq + i`. Rust consumers can use `match_wire::EventBatch::decode`.
- **Consumers**. Process an event when its `seq` is the last one plus one. Skip it when `seq` is not greater than the last one. Stop and alert on a gap. A message can start with events you have already seen, so check every event.
- **Message size**. `RelayConfig::max_record_bytes` defaults to 900,000. The client's `message.max.bytes` and the topic's `max.message.bytes` must both be larger. Raise all three for brokers with write latencies of hundreds of milliseconds.
- **Topics**. Use three replicas with `min.insync.replicas=2`. Do not enable compaction. Messages carry no key.
- **Backlog limits**. When unconfirmed events and their commands reach `order_reject_bytes`, 1 GiB per group by default, new limit and market orders return `DownstreamLagging` before they reach the log. Cancels keep running. At `apply_stall_bytes`, 2 GiB by default, the group stops applying log entries until the broker confirms more.

The adapter has been tested against librdkafka's mock cluster, not against a real broker. See [DESIGN.md](./DESIGN.md#kafka-协议适配器) for the reasons behind these settings and the measured throughput. Implement `DownstreamSink` and `DownstreamSession` from `match-raft` to deliver elsewhere.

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

## Snapshot experiments

The demo always reads and writes V3. A single zstd level 1 stream holds byte-shuffled orders, native Roaring bitmaps and named metadata. Local files and S3 manifests also use version 3.

The default `GroupOptions.snapshot_schedule` triggers after 32 MiB of new WAL writes and at least 30 seconds, after 128 MiB regardless of age, or after five minutes with new applied logs. A restarted Snapshot Learner requests a snapshot on its first check if committed WAL replay advanced past the saved snapshot. Memory groups use the time trigger. Set `opts.snapshot_schedule = None` to trigger snapshots manually in a test.

Tune the thresholds using measured recovery times and per-group WAL growth. These thresholds bound the WAL replayed on restart. Leadership changes do not replay the WAL. A demoted Leader keeps its book and the events awaiting acknowledgement, and resends those events if it is elected again. Snapshot construction, publication and adoption can extend the WAL beyond the trigger. The default snapshot RPC timeout is 5,000 ms, configurable through `install_snapshot_timeout_ms`. It covers the entire transfer, rebuild and durable installation.

WAL groups map immutable snapshot files read-only. Give each node exclusive use of its directory. Never truncate or edit a live snapshot in place. Allow space for incoming data and old generations still in use. Every snapshot travels in a checksummed gRPC stream with chunks of up to 1 MiB and an 8 GiB transfer limit.

Set `GroupOptions.s3_snapshots` on every replica to use the same bucket and a prefix dedicated to this cluster. Keep the WAL and `snapshot.bin` local to each node. With S3 enabled, only the Snapshot Learner uploads objects. The Leader and Followers fetch the published bytes in the background. A single-process demo can leave this option unset to exchange snapshots through its router.

```rust
let s3 = match_raft::S3Snapshots::from_env("matching-snapshots", "cluster-a")?;
opts.s3_snapshots = Some(s3.clone());
```

Use an [IAM role with temporary credentials](https://docs.aws.amazon.com/IAM/latest/UserGuide/best-practices.html) on AWS. The Learner needs read and write access to the cluster prefix. Consumers only read objects. See [the recovery design](./DESIGN.md#21-快照发布与日志清理) for the initial manifest lookup, conditional writes and recovery checks.

If S3 or the Learner goes offline, matching and delivery continue while a quorum and storage remain available. Voters keep the WAL after their last verified recovery point. A node can restart from that local copy during an outage. If a purged WAL has lost its local snapshot, the node can recover from S3 only when the latest snapshot matches its committed log. Monitor disk space until publication resumes.

An invalid snapshot stops the affected Learner's Raft group before it can replace the previous file or publish to S3. Investigate the failing group and restore the Learner from a known good snapshot and WAL. Online compaction requires a manifest with `learner_verified: true`. Startup recovery from S3 requires the same verification flag. Only trusted Snapshot Learners should have write access to the prefix.

## Quick Start

Requires Rust `1.88+` (Edition 2024).

### 1. Run the E2E tests

The default E2E suite runs a loopback HTTP service that emulates S3 GET, PUT, ETags and conditional writes. The Kafka tests run against librdkafka's built-in mock cluster. The suite needs no AWS account, external storage, broker or Docker. Building `match-kafka` compiles the bundled librdkafka and needs a C compiler and `make`. See [the scenario matrix](./DESIGN.md#23-e2e-验证).

```bash
cargo test --locked -p match-bench -p match-kafka --test '*'
```

For the million-order recovery check, use a release build. The test requires one successful installation RPC, Leader acknowledgement, replay of a later order and a matching state hash after restart. Set `MATCH_E2E_SNAPSHOT_ORDERS` to change the order count. To probe a shorter deadline, set `MATCH_E2E_INSTALL_TIMEOUT_MS=200`. A retry fails the check even if the receiver eventually catches up.

```bash
cargo test --locked --release -p match-bench --test snapshot_tcp_install -- --nocapture
MATCH_E2E_SNAPSHOT_ORDERS=5000000 cargo test --locked --release -p match-bench --test snapshot_tcp_install -- --nocapture
MATCH_E2E_SNAPSHOT_S3=1 cargo test --locked --release -p match-bench --test snapshot_tcp_install -- --nocapture
```

The S3 variant routes publication through the local emulator or the configured Moto endpoint. The new replica has neither S3 nor access to the shared in-process snapshot channel. The test also disconnects a voter, forces compaction beyond its last log, and checks that it installs a second snapshot after reconnecting.

To measure the first reply after leadership returns to the old Leader and the time to reopen a group, set the initial V3 snapshot size in orders and the number of additional orders in the WAL. Set `MATCH_E2E_REPLAY_BASE=0` to run without a snapshot. The test holds back the final acknowledgement. It checks that the demoted Leader keeps its book, then compares the confirmed book and pending batch count after the restart.

```bash
MATCH_E2E_REPLAY_BASE=1000000 MATCH_E2E_REPLAY_ORDERS=640000 \
  cargo test --locked --release -p match-bench --test cluster wal_tail_restores -- --nocapture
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

Run the following commands on Linux with the default features. Check for `Alloc: jemalloc` in the report and `"allocator": "jemalloc"` in the JSON. Reserve local macOS runs for smoke tests. Keep the CLI's optional system allocator (`--no-default-features --features alloc-system`) out of published results.

For durable WAL measurements, point `TMPDIR` at a directory on the intended disk. The benchmark creates a temporary log root there. Check the backing device with `findmnt -T /var/tmp`. A tmpfs run measures memory-backed files. See the [benchmark host and run settings](./BENCHMARK.md#方法和复现).

Each worker times successful calls from just before submission through the individual matching reply. The report merges the workers’ histograms before calculating percentiles. `submit_ok_ns` covers placements and cancellations. `place_ok_ns` covers placements only. Both include queueing. `wal_flush_ns` covers append through the sync callback across all replicas. The asynchronous MQ acknowledgement is outside the client latency metric.

`--contracts 4` creates four independent groups by default. Add `--contracts-per-group 2` to put them in two groups or `--contracts-per-group 4` to share a single group. Total concurrency is split across contracts. The report counts successful commands, business rejections by reason, submission failures and executed trades separately. Throughput excludes rejected commands and measures Leader application before MQ acknowledgement. Older reports included rejections and cannot be directly compared.

To exercise group batching, submit to four contracts in the same group. The workload generates synthetic IDs for this disposable benchmark only.

```bash
TMPDIR=/var/tmp cargo run --locked --release -p match-bench -- bench \
  --storage wal --transport grpc --contracts 4 --contracts-per-group 4 \
  --concurrency 256 --batch-size 128 --depth 8 --duration-secs 5 \
  --out bench_results/shared.json
```

To measure three dedicated and four shared contracts with fixed arrival rates, use the following command. The report includes per-group batch sizes, first replication request delay and actual WAL sync counts, plus per-contract reply percentiles. Check `load_shed` before comparing paced runs.

```bash
TMPDIR=/var/tmp cargo run --locked --release -p match-bench -- bench \
  --storage wal --transport grpc --contracts 7 --dedicated-contracts 3 \
  --contracts-per-group 4 --rates 5000,5000,5000,50,50,50,50 \
  --duration-secs 5 --concurrency 256 --out bench_results/mixed.json
```

```bash
cargo run --locked --release -p match-bench -- bench \
  --tag mem-grpc-4c --storage mem --transport grpc --contracts 4 \
  --duration-secs 5 --concurrency 64 --batch-size 128 \
  --out bench_results/mem_grpc_4c.json

TMPDIR=/var/tmp cargo run --locked --release -p match-bench -- bench \
  --tag wal-grpc-4c --storage wal --wal-flush-wait-us 200 --transport grpc --contracts 4 \
  --duration-secs 5 --concurrency 64 --batch-size 128 \
  --trace --out bench_results/wal_grpc_4c.json --trace-out bench_results/wal_grpc_4c_trace.jsonl

cargo run --locked --release -p match-bench -- compare \
  bench_results/mem_grpc_4c.json bench_results/wal_grpc_4c.json
```

### 4. Pure OrderBook Microbenchmark

Run both benchmarks on the same Linux host and check for `allocator=jemalloc`. Criterion times a placement and cancellation pair. The separate allocation counter wraps the same allocator and measures successful allocations and reallocations after warm-up.

```bash
CRITERION_HOME="$PWD/target/criterion" cargo bench --locked -p match-core \
  --bench orderbook_bench --bench allocations
```

## Workspace Layout

| Crate | Purpose |
|---|---|
| `crates/match-telemetry` | Monotonic clock, `HdrHistogram` phase metrics, pre-allocated `WriteTrace`, `getrusage`, waterfall & A/B diff reporting |
| `crates/match-core` | Pure synchronous, deterministic order book (`BTreeMap` + 64B `OrderPool` + `FxHashMap`), snapshots, SHA-256 state hash |
| `crates/match-wire` | Protobuf definition and codec for downstream events |
| `crates/match-raft` | OpenRaft `0.10` integration, `WalLogStore`/`MemLogStore`/`TracedLogStore`, `MatchStateMachine`, `Relay`, `CommandBatcher`, `MultiRaftNode`, `InMemoryRouter` & `GrpcRouter` |
| `crates/match-kafka` | Kafka protocol adapter for the Relay, with E2E tests against a mock cluster |
| `crates/match-bench` | CLI (`demo`, `bench`, `compare`), workload generator, and E2E integration tests (`bench_report`, `cluster`, `failover_watermark`, `grpc_transport`, `learner_snapshot`, `multi_contract`, `snapshot_tcp_install`) |
