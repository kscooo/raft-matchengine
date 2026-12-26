# raft-matchengine

[English](./README.md) | 简体中文

用 **Rust、OpenRaft 0.10 和内存订单簿**实现的撮合引擎。合约按 Raft 组分片，成交回报写入 Kafka 或 Redpanda，行情由 Leader 以外的节点通过 gRPC 提供。项目处于早期，见[性能取舍](./DESIGN.zh-CN.md#性能取舍)。

[设计文档](./DESIGN.zh-CN.md) · [压测报告](./BENCHMARK.zh-CN.md)

## 部署

需要 Rust 1.100 以上、C 编译器和 `make`。所有节点用同一份配置，只有 `--node-id` 不同：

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

投票节点到齐后自动组成集群，重启时自动恢复。不配 `[s3]` 时没有快照备份，WAL 会持续增长。每个组还可以加 `market_data_learners`。组的投票节点目前不能靠改配置增减。

合约不写在配置里，启动后通过任意节点的 `order_addr` [上币](./DESIGN.zh-CN.md#上币与下币)和[下单](./DESIGN.zh-CN.md#下单入口)：

```rust
let mut client = OrderEntryClient::connect("http://match-1:7001").await?;
let rules = Some(ContractRules::default().encode());
client.list_contract(ListContractRequest { contract_id: 7, rules }).await?;

let request = OrderRequest { request_id: 1, contract_id: 7, command: command.encode() };
let mut replies = client.submit(futures::stream::iter([request])).await?.into_inner();
let reply = replies.message().await?;
```

## 测试和压测

`cargo test --locked -p match-bench` 运行全部测试，内置 S3 和 Kafka 模拟服务，不需要外部环境。更多验证如下，`TMPDIR` 要指向真实磁盘：

| 验证 | 命令 |
|---|---|
| 压测，`--help` 列出其他参数 | `TMPDIR=/var/tmp cargo run --release -p match-bench -- --contracts 16 --groups 4 --concurrency 32768 --batch-size 16384` |
| 百万挂单快照的安装和恢复 | `cargo test --release -p match-bench --test cluster lagging_node -- --nocapture` |
| 随机故障 | `MATCH_E2E_CHAOS_ROUNDS=100 cargo test --release -p match-bench --test cluster random_faults -- --nocapture` |
| 重启与切主耗时 | `MATCH_E2E_REPLAY_BASE=1000000 MATCH_E2E_REPLAY_ORDERS=640000 cargo test --release -p match-bench --test cluster wal_tail -- --nocapture` |
| 真实 Kafka 或 Redpanda，至少三个 broker | `MATCH_E2E_KAFKA_BROKERS=broker-1:9092 cargo test -p match-bench --test cluster real_cluster -- --ignored` |
| [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html)，先建好存储桶 `matching-e2e` | `MATCH_E2E_MOTO_PORT=5000 cargo test -p match-bench --test cluster` |
