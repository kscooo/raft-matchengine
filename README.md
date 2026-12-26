# raft-matchengine

English | [简体中文](./README.zh-CN.md)

A matching engine built with **Rust, OpenRaft 0.10 and in-memory order books**. Contracts are sharded into Raft groups, events go to Kafka or Redpanda, and every node except the leader serves market data over gRPC. The project is at an early stage, see [performance trade-offs](./DESIGN.md#performance-trade-offs).

[Design](./DESIGN.md) · [Benchmarks](./BENCHMARK.md)

## Deployment

Rust 1.100 or later, a C compiler and `make` are required. All nodes use the same config and differ only in `--node-id`:

```bash
cargo build --release -p match-server
./target/release/match-server match.toml --node-id 1
```

```toml
data_dir = "/data/match"
raft_addr = "0.0.0.0:7000"
order_addr = "0.0.0.0:7001"
market_data_addr = "0.0.0.0:7002"
nodes = [
  { id = 1, addr = "match-1:7000" },
  { id = 2, addr = "match-2:7000" },
  { id = 3, addr = "match-3:7000" },
  { id = 4, addr = "match-4:7000" },
]

[kafka]
client = { "bootstrap.servers" = "broker-1:9092,broker-2:9092" }
topic = "match-events"

[s3]
bucket = "matching-snapshots"
prefix = "cluster-a"

[[groups]]
id = 1
contract_range = [1, 999999]
voters = [1, 2, 3]
snapshot_learners = [4]
```

The voters form the cluster by themselves once all are up, and recover by themselves after a restart. Without `[s3]` there is no snapshot backup and the WAL keeps growing. A group can also have `market_data_learners`. The voters of a group cannot be changed through the config yet.

Contracts are not in the config. After startup, [list them](./DESIGN.md#listing-and-delisting) and [place orders](./DESIGN.md#order-entry) through `order_addr` of any node:

```rust
let mut client = OrderEntryClient::connect("http://match-1:7001").await?;
let rules = Some(ContractRules::default().encode());
client.list_contract(ListContractRequest { contract_id: 7, rules }).await?;

let request = OrderRequest { request_id: 1, contract_id: 7, command: command.encode() };
let mut replies = client.submit(futures::stream::iter([request])).await?.into_inner();
let reply = replies.message().await?;
```

## Tests and benchmarks

`cargo test --locked -p match-bench` runs all tests with built-in S3 and Kafka mocks and needs nothing external. Further checks are below. `TMPDIR` must be on a real disk:

| Check | Command |
|---|---|
| Benchmark, `--help` lists the other options | `TMPDIR=/var/tmp cargo run --release -p match-bench -- --contracts 16 --groups 4 --concurrency 32768 --batch-size 16384` |
| Install and recover a snapshot of a million orders | `cargo test --release -p match-bench --test cluster lagging_node -- --nocapture` |
| Random faults | `MATCH_E2E_CHAOS_ROUNDS=100 cargo test --release -p match-bench --test cluster random_faults -- --nocapture` |
| Restart and failover time | `MATCH_E2E_REPLAY_BASE=1000000 MATCH_E2E_REPLAY_ORDERS=640000 cargo test --release -p match-bench --test cluster wal_tail -- --nocapture` |
| Real Kafka or Redpanda, at least three brokers | `MATCH_E2E_KAFKA_BROKERS=broker-1:9092 cargo test -p match-bench --test cluster real_cluster -- --ignored` |
| [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html), with bucket `matching-e2e` created first | `MATCH_E2E_MOTO_PORT=5000 cargo test -p match-bench --test cluster` |
