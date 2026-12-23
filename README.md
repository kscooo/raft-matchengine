# raft-matchengine

English | [简体中文](./README.zh-CN.md)

A matching engine built with **Rust, OpenRaft 0.10 and in-memory order books**. Contracts are sharded into Raft groups. Each group has its own log, delivery queue, confirmed watermark and snapshots.

> The project is at an early stage. It uses gRPC to get the features right first and leaves out extreme optimizations such as Aeron, see [performance trade-offs](./DESIGN.md#performance-trade-offs).

[Design](./DESIGN.md) · [Benchmarks](./BENCHMARK.md)

- **Orders**　GTC, IOC, FOK and PostOnly limit orders, market orders with slippage protection, and cancels. Tick, quantity, notional, self-trade and open-order limits are set per contract.
- **Consistency**　Every replica matches the same log right after commit and reaches the same books, events and state hash.
- **Delivery**　Events reach Kafka or Redpanda in order per contract, at least once. Consumers deduplicate by `(contract_id, seq)`.
- **Recovery**　Only the Snapshot Learner builds snapshots. They are verified and then published to S3, so the leader never pauses for them.
- **Market data**　Every node except the leader pushes public trades and book changes over gRPC and serves the full book. Both share one contiguous numbering, outside the MQ.

## Quick start

Rust 1.100 or later is required. Building `match-kafka` also needs a C compiler and `make`.

```bash
cargo test --locked -p match-bench -p match-kafka --test '*'
cargo run --release -p match-bench -- demo
```

The tests bring their own S3 and Kafka mocks and need nothing external. The demo starts five nodes, resends a filled market order and compares the state hash of every node.

## Usage

```rust
let contracts = BTreeMap::from([(7, ContractRules::default()), (8, ContractRules::default())]);
let mut opts = GroupOptions::new(42, contracts, NodeRole::Voter, "/data/match");
opts.s3_snapshots = Some(S3Snapshots::from_env("matching-snapshots", "cluster-a")?);

let mut client = ClientConfig::new();
client.set("bootstrap.servers", "broker-1:9092,broker-2:9092");
let kafka = KafkaDownstream::new(client, "match-events", BTreeMap::from([(7, 0), (8, 1)]))?;
kafka.check_topic(opts.relay_config.max_record_bytes).await?;

let mut node = MultiRaftNode::new(1, router);
node.serve(bind_addr).await?;
node.serve_market_data(market_data_addr).await?;
let batcher = node.add_contract_group(opts, Some(kafka), None).await?.batcher.clone();
node.bootstrap_group(42, voters, learners).await?;
let reply = batcher.submit(7, command).await?;
```

Every node first registers its peers with `GrpcRouter::add_peer`. `bootstrap_group` is called once for the whole cluster.

- **The caller owns IDs and timestamps.** `order_id` is unique within a contract. `timestamp_ns` is trusted Unix time in nanoseconds and is rejected when it is more than 5 seconds ahead of the receiving node.
- **Retries must be identical.** Deduplication covers the current minute and the 10 before it. When a result is unknown, check the event stream first, see [order time and deduplication](./DESIGN.md#order-time-and-deduplication).
- **Contracts in one group affect each other.** If the partition of one contract is down, the watermark of the whole group stops. Use separate groups for isolation.
- **Snapshots need S3.** Learners need read and write access, other nodes read only. Without S3, or while S3 or the learner is down, matching continues but the WAL of the voters keeps growing, so monitor the disk.
- **Market data has its own port.** Generate a client from [market_data.proto](./crates/match-raft/proto/market_data.proto), no knowledge of Raft needed. Call `Subscribe`, then `GetDepth`, and repeat both after a disconnect, see [market data](./DESIGN.md#market-data).
- **All nodes of a cluster must run the same version.** A new cluster needs a new directory and a new S3 prefix.

## Downstream

- **Consuming**　Decode with `match_events::EventBatch::decode`. Process an event when `seq` is the last one plus 1, skip it when it is not larger, and stop with an alert on a gap. Sometimes only the second half of a message is new, so check every event.
- **Topic**　3 replicas, `min.insync.replicas=2`, no compaction, no unclean leader election, and write caching off on Redpanda. `check_topic` returns every problem it finds.
- **Message size**　`max_record_bytes` < client `message.max.bytes` ≤ topic `max.message.bytes`. The defaults satisfy this.
- **Backlog**　When a group has 1 GiB of unconfirmed events, new orders return `DownstreamLagging` and cancels still work. At 2 GiB the group stops applying its log.
- **Encryption**　TLS and SASL are off by default. Enable the `ssl` or `sasl` feature of `rdkafka` if needed.

To deliver to another system, implement `DownstreamSink` and `DownstreamSession`.

## Benchmarks and further checks

`TMPDIR` must be on a real disk. Use `--contracts`, `--contracts-per-group` and `--dedicated-contracts` for grouping, and `--rates 5000,50` for fixed rates.

```bash
TMPDIR=/var/tmp cargo run --locked --release -p match-bench -- bench \
  --contracts 4 --contracts-per-group 4 --concurrency 256 --out shared.json
```

| Check | Command |
|---|---|
| Install and recover a snapshot of a million orders | `cargo test --release -p match-bench --test cluster lagging_node -- --nocapture` |
| Random faults, 1 round by default | `MATCH_E2E_CHAOS_ROUNDS=100 cargo test --release -p match-bench --test cluster random_faults -- --nocapture` |
| Restart and failover time | `MATCH_E2E_REPLAY_BASE=1000000 MATCH_E2E_REPLAY_ORDERS=640000 cargo test --release -p match-bench --test cluster wal_tail -- --nocapture` |
| Real Kafka or Redpanda, at least three brokers | `MATCH_E2E_KAFKA_BROKERS=broker-1:9092 cargo test -p match-kafka --test kafka -- --ignored` |
| [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html), with bucket `matching-e2e` created first | `MATCH_E2E_MOTO_PORT=5000 cargo test -p match-bench --test cluster` |
| Order book micro-benchmarks | `cargo bench -p match-core --bench orderbook_bench --bench allocations` |
