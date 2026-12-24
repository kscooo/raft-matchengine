# raft-matchengine

[English](./README.md) | 简体中文

用 **Rust、OpenRaft 0.10 和内存订单簿**实现的撮合引擎。合约按 Raft 组分片，成交回报写入 Kafka 或 Redpanda，行情由 Leader 以外的节点通过 gRPC 提供。

> 项目处于早期，先用 gRPC 把功能做正确，暂不考虑 Aeron 一类的极致优化，见[性能取舍](./DESIGN.zh-CN.md#性能取舍)。

[设计文档](./DESIGN.zh-CN.md) · [压测报告](./BENCHMARK.zh-CN.md)

## 快速开始

需要 Rust 1.100 以上、C 编译器和 `make`。测试内置 S3 和 Kafka 模拟服务，不需要外部环境。

```bash
cargo test --locked -p match-bench
cargo run --release -p match-bench -- demo
```

## 使用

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

每个节点先用 `GrpcRouter::add_peer` 登记对端地址，整个集群只调用一次 `bootstrap_group`。所有节点必须使用同一版本。

- **下单**　`order_id` 在合约内唯一，`timestamp_ns` 是可信的 Unix 纳秒时间，重试必须原样重发，见[订单时间与去重](./DESIGN.zh-CN.md#订单时间与去重)。
- **分组**　同组合约互相影响，一个合约的分区不可用时，整组的水位停止推进。需要隔离时分到不同的组。
- **快照**　Learner 需要 S3 读写权限，其他节点只读。S3 或 Learner 离线时撮合照常，但投票节点的 WAL 会持续增长，需要监控磁盘。
- **消费回报**　用 `match_events::EventBatch::decode` 解码后逐条判断。`seq` 等于上次加 1 时处理，不大于上次时跳过，跳号时停止消费并报警。柜台分片时可以写多个 topic，规则见[写入的 topic](./DESIGN.zh-CN.md#写入的-topic)。
- **主题**　3 副本，`min.insync.replicas=2`，不压实，不允许落后副本当选 Leader，Redpanda 关闭 write caching。`check_topics` 会返回全部不合格项。
- **行情**　先 `Subscribe` 再 `GetDepth`，断开后重做一遍。做市商用 `SubscribeFills` 直接收成交，见[行情](./DESIGN.zh-CN.md#行情)。

## 压测和更多验证

`TMPDIR` 要指向真实磁盘，`bench --help` 列出分组和定速参数。

| 验证 | 命令 |
|---|---|
| 压测 | `TMPDIR=/var/tmp cargo run --release -p match-bench -- bench --contracts 4 --contracts-per-group 4 --concurrency 256` |
| 百万挂单快照的安装和恢复 | `cargo test --release -p match-bench --test cluster lagging_node -- --nocapture` |
| 随机故障 | `MATCH_E2E_CHAOS_ROUNDS=100 cargo test --release -p match-bench --test cluster random_faults -- --nocapture` |
| 重启与切主耗时 | `MATCH_E2E_REPLAY_BASE=1000000 MATCH_E2E_REPLAY_ORDERS=640000 cargo test --release -p match-bench --test cluster wal_tail -- --nocapture` |
| 真实 Kafka 或 Redpanda，至少三个 broker | `MATCH_E2E_KAFKA_BROKERS=broker-1:9092 cargo test -p match-bench --test cluster real_cluster -- --ignored` |
| [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html)，先建好存储桶 `matching-e2e` | `MATCH_E2E_MOTO_PORT=5000 cargo test -p match-bench --test cluster` |
| 订单簿微基准 | `cargo bench -p match-core` |
