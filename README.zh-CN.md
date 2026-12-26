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

## 部署

所有节点用同一份配置，只有 `--node-id` 不同：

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

- **启动**　投票节点到齐后自动组成集群，不需要额外操作，重启时自动恢复。`Ctrl-C` 或 `SIGTERM` 正常退出。
- **合约**　不写在配置里，启动后用 `ListContract` 上币，见[上币与下币](./DESIGN.zh-CN.md#上币与下币)。
- **可选项**　`kafka.trades` 配置单独的成交 topic。每个组还可以加 `market_data_learners`。不配 `[s3]` 时没有快照备份，WAL 会持续增长。
- **限制**　组的投票节点目前不能靠改配置增减。所有节点必须使用同一版本。

柜台连接任意节点的 `order_addr` 下单，见[下单入口](./DESIGN.zh-CN.md#下单入口)：

```rust
let mut client = OrderEntryClient::connect("http://match-1:7001").await?;
let rules = Some(ContractRules::default().into());
client.list_contract(ListContractRequest { contract_id: 7, group_id: None, rules }).await?;

let request = OrderRequest { request_id: 1, contract_id: 7, command: Some(command.into()) };
let mut replies = client.submit(futures::stream::iter([request])).await?.into_inner();
let reply = replies.message().await?;
```

接入前先读设计文档中的[下单入口](./DESIGN.zh-CN.md#下单入口)、[投递](./DESIGN.zh-CN.md#投递)、[行情](./DESIGN.zh-CN.md#行情)、[快照](./DESIGN.zh-CN.md#快照)、[订单时间与去重](./DESIGN.zh-CN.md#订单时间与去重)。

## 压测和更多验证

`TMPDIR` 要指向真实磁盘，`bench --help` 列出分组、定速和 gRPC 入口的参数。

| 验证 | 命令 |
|---|---|
| 压测 | `TMPDIR=/var/tmp cargo run --release -p match-bench -- bench --contracts 16 --dedicated-contracts 3 --contracts-per-group 13 --concurrency 32768 --batch-size 16384 --depth 8 --duration-secs 3` |
| 百万挂单快照的安装和恢复 | `cargo test --release -p match-bench --test cluster lagging_node -- --nocapture` |
| 随机故障 | `MATCH_E2E_CHAOS_ROUNDS=100 cargo test --release -p match-bench --test cluster random_faults -- --nocapture` |
| 重启与切主耗时 | `MATCH_E2E_REPLAY_BASE=1000000 MATCH_E2E_REPLAY_ORDERS=640000 cargo test --release -p match-bench --test cluster wal_tail -- --nocapture` |
| 真实 Kafka 或 Redpanda，至少三个 broker | `MATCH_E2E_KAFKA_BROKERS=broker-1:9092 cargo test -p match-bench --test cluster real_cluster -- --ignored` |
| [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html)，先建好存储桶 `matching-e2e` | `MATCH_E2E_MOTO_PORT=5000 cargo test -p match-bench --test cluster` |
| 订单簿微基准 | `cargo bench -p match-core` |
