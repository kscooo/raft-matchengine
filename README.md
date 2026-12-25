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

## Usage

```rust
let contracts = BTreeMap::from([(7, ContractRules::default()), (8, ContractRules::default())]);
let mut opts = GroupOptions::new(42, contracts, NodeRole::Voter, "/data/match");
opts.s3_snapshots = Some(S3Snapshots::from_env("matching-snapshots", "cluster-a")?);

let mut client = ClientConfig::new();
client.set("bootstrap.servers", "broker-1:9092,broker-2:9092");
let topics = Topics { reports: vec!["match-events".into()], trades: None };
let kafka = KafkaDownstream::new(client, topics, BTreeMap::from([(7, 0), (8, 1)]))?;
kafka.check_topics(opts.relay_config.max_record_bytes).await?;

let mut node = MultiRaftNode::new(1, router);
node.serve(bind_addr).await?;
node.serve_market_data(market_data_addr).await?;
let batcher = node.add_contract_group(opts, Some(kafka)).await?.batcher.clone();
node.bootstrap_group(42, voters, learners).await?;
let reply = batcher.submit(7, command).await?;
```

Every node first registers its peers with `GrpcRouter::add_peer`. `bootstrap_group` is called once for the whole cluster. All nodes must run the same version.

Before integrating, read [delivery](./DESIGN.md#delivery), [market data](./DESIGN.md#market-data), [snapshots](./DESIGN.md#snapshots) and [order time and deduplication](./DESIGN.md#order-time-and-deduplication) in the design.

## Benchmarks and further checks

`TMPDIR` must be on a real disk. `bench --help` lists the options for grouping and fixed rates.

| Check | Command |
|---|---|
| Benchmark | `TMPDIR=/var/tmp cargo run --release -p match-bench -- bench --contracts 16 --dedicated-contracts 3 --contracts-per-group 13 --concurrency 32768 --batch-size 16384 --depth 8 --duration-secs 3` |
| Install and recover a snapshot of a million orders | `cargo test --release -p match-bench --test cluster lagging_node -- --nocapture` |
| Random faults | `MATCH_E2E_CHAOS_ROUNDS=100 cargo test --release -p match-bench --test cluster random_faults -- --nocapture` |
| Restart and failover time | `MATCH_E2E_REPLAY_BASE=1000000 MATCH_E2E_REPLAY_ORDERS=640000 cargo test --release -p match-bench --test cluster wal_tail -- --nocapture` |
| Real Kafka or Redpanda, at least three brokers | `MATCH_E2E_KAFKA_BROKERS=broker-1:9092 cargo test -p match-bench --test cluster real_cluster -- --ignored` |
| [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html), with bucket `matching-e2e` created first | `MATCH_E2E_MOTO_PORT=5000 cargo test -p match-bench --test cluster` |
| Order book micro-benchmarks | `cargo bench -p match-core` |
