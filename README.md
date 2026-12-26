# raft-matchengine

English | [简体中文](./README.zh-CN.md)

A matching engine built with **Rust, OpenRaft 0.10 and in-memory order books**. Contracts are sharded into Raft groups, events go to Kafka or Redpanda, and every node except the leader serves market data over gRPC.

> The project is at an early stage. It uses gRPC to get the features right first and leaves out extreme optimizations such as Aeron, see [performance trade-offs](./DESIGN.md#performance-trade-offs).

[Design](./DESIGN.md) · [Benchmarks](./BENCHMARK.md)

## Quick start

Rust 1.100 or later, a C compiler and `make` are required. The tests bring their own S3 and Kafka mocks and need nothing external.

```bash
cargo test --locked -p match-bench
cargo run --release -p match-bench -- demo
```

## Deployment

All nodes use the same config and differ only in `--node-id`:

```bash
cargo build --release -p match-server
./target/release/match-server match.toml --node-id 1
```

```toml
data_dir = "/data/match"
raft_addr = "0.0.0.0:7000"
order_addr = "0.0.0.0:7001"
market_data_addr = "0.0.0.0:7002"

[kafka]
client = { "bootstrap.servers" = "broker-1:9092,broker-2:9092" }
reports = ["match-events"]
partitions = 1

[s3]
bucket = "matching-snapshots"
prefix = "cluster-a"

[[nodes]]
id = 1
addr = "match-1:7000"

[[nodes]]
id = 2
addr = "match-2:7000"

[[nodes]]
id = 3
addr = "match-3:7000"

[[nodes]]
id = 4
addr = "match-4:7000"

[[groups]]
id = 1
voters = [1, 2, 3]
snapshot_learners = [4]
```

- **Startup**　The voters form the cluster by themselves once all are up, and recover by themselves after a restart. `Ctrl-C` or `SIGTERM` stops a node cleanly.
- **Contracts**　They are not in the config. List them with `ListContract` after startup, see [listing and delisting](./DESIGN.md#listing-and-delisting).
- **Options**　`kafka.trades` names a separate topic for trades. A group can also have `market_data_learners`. Without `[s3]` there is no snapshot backup and the WAL keeps growing.
- **Limits**　The voters of a group cannot be changed through the config yet. All nodes must run the same version.

The gateway connects to `order_addr` of any node, see [order entry](./DESIGN.md#order-entry):

```rust
let mut client = OrderEntryClient::connect("http://match-1:7001").await?;
let rules = Some(ContractRules::default().into());
client.list_contract(ListContractRequest { contract_id: 7, group_id: None, rules }).await?;

let request = OrderRequest { request_id: 1, contract_id: 7, command: Some(command.into()) };
let mut replies = client.submit(futures::stream::iter([request])).await?.into_inner();
let reply = replies.message().await?;
```

Before integrating, read [order entry](./DESIGN.md#order-entry), [delivery](./DESIGN.md#delivery), [market data](./DESIGN.md#market-data), [snapshots](./DESIGN.md#snapshots) and [order time and deduplication](./DESIGN.md#order-time-and-deduplication) in the design.

## Benchmarks and further checks

`TMPDIR` must be on a real disk. `bench --help` lists the options for grouping, fixed rates and the gRPC entry.

| Check | Command |
|---|---|
| Benchmark | `TMPDIR=/var/tmp cargo run --release -p match-bench -- bench --contracts 16 --dedicated-contracts 3 --contracts-per-group 13 --concurrency 32768 --batch-size 16384 --depth 8 --duration-secs 3` |
| Install and recover a snapshot of a million orders | `cargo test --release -p match-bench --test cluster lagging_node -- --nocapture` |
| Random faults | `MATCH_E2E_CHAOS_ROUNDS=100 cargo test --release -p match-bench --test cluster random_faults -- --nocapture` |
| Restart and failover time | `MATCH_E2E_REPLAY_BASE=1000000 MATCH_E2E_REPLAY_ORDERS=640000 cargo test --release -p match-bench --test cluster wal_tail -- --nocapture` |
| Real Kafka or Redpanda, at least three brokers | `MATCH_E2E_KAFKA_BROKERS=broker-1:9092 cargo test -p match-bench --test cluster real_cluster -- --ignored` |
| [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html), with bucket `matching-e2e` created first | `MATCH_E2E_MOTO_PORT=5000 cargo test -p match-bench --test cluster` |
| Order book micro-benchmarks | `cargo bench -p match-core` |
