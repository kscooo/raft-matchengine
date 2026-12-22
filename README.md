# raft-matchengine

English | [简体中文](./README.zh-CN.md)

A matching engine built with **Rust, OpenRaft 0.10 and an in-memory order book**. Contracts are sharded across Raft groups. Each group has its own log, delivery queue, confirmed watermark and snapshot.

[Design](./DESIGN.md) · [Benchmarks](./BENCHMARK.md) · [Allocator comparison](./benchmarks/allocators.md)

## Features

- **Order types.** GTC, IOC, FOK and PostOnly limit orders, market orders with slippage protection, and cancels.
- **Contract rules.** Tick size, quantity step, notional, self-trade prevention, a FOK preflight limit and an open order limit per user, all set per contract.
- **Consistency.** Every replica executes the same log and reaches the same book, events and SHA-256 state hash.
- **Delivery.** Ordered and at least once per contract, with a Kafka protocol adapter included. A new Leader resends unconfirmed events. Consumers deduplicate by `(contract_id, seq)`.
- **Recovery.** Only the Snapshot Learner builds snapshots. It validates each one before publishing it to S3 or to nodes in the same process. The Leader never walks its book.
- **Market data.** The Market Data Learner matches as soon as an entry commits and emits public trades and depth changes.

## Quick start

Requires Rust 1.88 or later. Building `match-kafka` also needs a C compiler and `make` for the bundled librdkafka.

```bash
cargo test --locked -p match-bench -p match-kafka --test '*'
cargo run --release -p match-bench -- demo
```

The tests use built-in S3 and Kafka emulators and need no AWS account, broker or Docker. The demo starts three voters, one Snapshot Learner and one Market Data Learner. It resends a filled market order, then checks the state hash of all five nodes and the downstream sequence.

## Usage

```rust
let contracts = BTreeMap::from([(7, ContractRules::default()), (8, ContractRules::default())]);
let opts = GroupOptions::for_contracts(42, NodeRole::Voter, storage, contracts);
node.add_contract_group(opts, Some(downstream), None).await?;
node.bootstrap_group(42, voters, learners).await?;

let order = MatchCommand::PlaceLimit {
    order_id,
    user_id,
    side: Side::Ask,
    price: 100,
    qty: 10,
    tif: TimeInForce::Gtc,
    timestamp_ns,
};
let reply = node.submit(7, order).await?;
let retry = node.submit(7, order).await?;
assert_eq!(retry.rejection, Some(RejectReason::DuplicateOrderId));
```

Keep these points in mind when integrating.

- **The caller assigns IDs and timestamps.** `order_id` is unique within a contract. `timestamp_ns` is a trusted Unix time in nanoseconds. New orders more than 5 seconds ahead of the receiving node are rejected.
- **Retry the original command unchanged.** When the outcome is unknown, check the event stream first. Never refresh the timestamp or order ID automatically. Deduplication covers the current minute and the 10 before it. See [order time and deduplication](./DESIGN.md#35-order-time-and-deduplication).
- **The caller handles reduce-only and client order IDs.** Commands carrying `reduce_only` or `client_order_id` are rejected.
- **Contracts in a group affect each other.** When the partition of one contract is unavailable, the watermark of the whole group stops. Once the backlog reaches its limit, the whole group refuses new orders. Use separate groups for isolation.
- **Each node owns its directory.** Never edit a live `snapshot.bin` in place. Give a new cluster a new WAL directory and S3 prefix.

Across machines, give every replica the same S3 prefix to share snapshots.

```rust
opts.s3_snapshots = Some(S3Snapshots::from_env("matching-snapshots", "cluster-a")?);
```

The Snapshot Learner needs read and write access. Other nodes only read. Matching continues while S3 or the Learner is offline, but the WAL keeps growing, so monitor disk space.

## Downstream delivery

`match-kafka` writes to Kafka and Redpanda. Each contract goes to one fixed partition.

```rust
let mut client = ClientConfig::new();
client.set("bootstrap.servers", "broker-1:9092,broker-2:9092");
let kafka = KafkaDownstream::new(client, "match-events", BTreeMap::from([(7, 0), (8, 1)]))?;
kafka.check_topic(opts.relay_config.max_record_bytes).await?;
node.add_contract_group(opts, Some(kafka), None).await?;
```

- **Consuming.** Decode with `match_wire::EventBatch::decode`. Process an event when its `seq` is the last one plus one, skip it when `seq` is not greater than the last one, and stop and alert on a gap. Sometimes only the later events of a message are new, so check each event.
- **Topic check.** `check_topic` verifies the topic at deployment and reports every problem it finds. It needs a reachable broker, so skip it when restarting a node during an MQ outage.
- **Topic requirements.** 3 replicas, `min.insync.replicas=2`, no compaction and no unclean leader election. Turn write caching off on Redpanda.
- **Message size.** Keep `max_record_bytes` < the client's `message.max.bytes` ≤ the topic's `max.message.bytes`. The defaults already satisfy this.
- **Backlog.** When a group has 1 GiB unconfirmed, new orders return `DownstreamLagging` and cancels keep running. At 2 GiB it stops applying the log.
- **Encryption.** TLS and SASL are not built in by default. Enable the `ssl` or `sasl` feature of `rdkafka` if you need them.

The adapter has been tested on three-node clusters of Kafka 4.4.0 and Redpanda 26.2.2. See the [results](./BENCHMARK.md#real-kafka-and-redpanda). The [design document](./DESIGN.md#kafka-adapter) explains the settings. To deliver elsewhere, implement `DownstreamSink` and `DownstreamSession`.

## Benchmarks

Run on Linux with `TMPDIR` on a real disk. Check it with `findmnt -T /var/tmp`.

```bash
TMPDIR=/var/tmp cargo run --locked --release -p match-bench -- bench \
  --storage wal --transport grpc --contracts 4 --contracts-per-group 4 \
  --concurrency 256 --duration-secs 5 --out bench_results/shared.json
cargo run --release -p match-bench -- compare base.json candidate.json
cargo bench --locked -p match-core --bench orderbook_bench --bench allocations
```

| Option | Effect |
|---|---|
| `--contracts`, `--contracts-per-group` | Number of contracts and contracts per group. The default is one contract per group |
| `--dedicated-contracts N` | Gives each of the first N contracts its own group |
| `--rates 5000,50` | Sends at a fixed rate per contract without waiting for replies. Check that `load_shed` is 0 before comparing |
| `--batch-size`, `--batch-wait-us`, `--wal-flush-wait-us` | Batch size and batching delays |
| `--trace --trace-out FILE` | Exports every phase as JSONL |

Throughput counts successful placements and cancels and does not wait for MQ confirmation. Check that the output shows `Alloc: jemalloc`.

## More checks

**Large snapshot recovery.** Installs 1 million resting orders on a new node over the network, then restarts it and compares state.

```bash
cargo test --locked --release -p match-bench --test snapshot_tcp_install -- --nocapture
```

Set `MATCH_E2E_SNAPSHOT_ORDERS` for the order count, `MATCH_E2E_SNAPSHOT_S3=1` to publish through S3 and `MATCH_E2E_INSTALL_TIMEOUT_MS` for the install timeout.

**Restart and leadership change time.** `MATCH_E2E_REPLAY_BASE` is the number of orders in the snapshot. `MATCH_E2E_REPLAY_ORDERS` is the number written to the WAL after it.

```bash
MATCH_E2E_REPLAY_BASE=1000000 MATCH_E2E_REPLAY_ORDERS=640000 \
  cargo test --locked --release -p match-bench --test cluster wal_tail_restores -- --nocapture
```

**Real Kafka or Redpanda.** Needs at least three brokers. The test creates and deletes a temporary topic.

```bash
MATCH_E2E_KAFKA_BROKERS=broker-1:9092 cargo test --locked -p match-kafka --test kafka -- --ignored
```

**A separate S3 service.** [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html) can replace the built-in emulator. Run `pip install 'moto[server]'` and `moto_server -H 127.0.0.1 -p 5000` first.

```bash
curl --fail -X PUT http://127.0.0.1:5000/matching-e2e
MATCH_E2E_MOTO_PORT=5000 cargo test --locked -p match-bench --test '*'
AWS_ENDPOINT=http://127.0.0.1:5000 AWS_ALLOW_HTTP=true AWS_DEFAULT_REGION=us-east-1 \
  AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
  cargo run --release -p match-bench -- demo --s3-bucket matching-e2e
```

## Layout

| Crate | Contents |
|---|---|
| `match-core` | Order book, book snapshots and state hash |
| `match-raft` | Consensus integration, WAL, snapshots, networking, batching and delivery |
| `match-wire` | Protobuf definition and codec for downstream events |
| `match-kafka` | Kafka protocol delivery adapter |
| `match-telemetry` | Histograms, tracing and benchmark reports |
| `match-bench` | `demo`, `bench`, `compare` and the E2E tests |
