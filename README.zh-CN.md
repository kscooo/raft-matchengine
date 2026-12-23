# raft-matchengine

[English](./README.md) | 简体中文

用 **Rust、OpenRaft 0.10 和内存订单簿**实现的撮合引擎。合约按 Raft 组分片，每组有自己的日志、投递队列、确认水位和快照。

> 项目处于早期，先用 gRPC 把功能做正确，暂不考虑 Aeron 一类的极致优化，见[性能取舍](./DESIGN.zh-CN.md#性能取舍)。

[设计文档](./DESIGN.zh-CN.md) · [压测报告](./BENCHMARK.zh-CN.md)

- **订单**　GTC、IOC、FOK、PostOnly 限价单，带滑点保护的市价单，撤单。价位、数量、名义额、自成交防护和挂单上限按合约配置。
- **一致性**　所有副本在提交后按同一份日志撮合，得到相同的订单簿、事件和状态哈希。
- **投递**　每个合约按序、至少一次写入 Kafka 或 Redpanda，下游按 `(contract_id, seq)` 去重。
- **恢复**　只有 Snapshot Learner 构建快照，校验后发布到 S3，Leader 不为快照停顿。
- **行情**　Leader 以外的节点通过 gRPC 推送公开成交和盘口变化，并提供全量盘口。两者用同一套连续编号对齐，不经过 MQ。

## 快速开始

需要 Rust 1.100 以上。编译 `match-kafka` 还需要 C 编译器和 `make`。

```bash
cargo test --locked -p match-bench -p match-kafka --test '*'
cargo run --release -p match-bench -- demo
```

测试内置 S3 和 Kafka 模拟服务，不需要外部环境。Demo 启动五个节点，重发一笔已成交的市价单，再核对所有节点的状态哈希。

## 使用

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

每个节点先用 `GrpcRouter::add_peer` 登记对端地址，整个集群只调用一次 `bootstrap_group`。

- **发号和时间戳由调用方负责。** `order_id` 在合约内唯一，`timestamp_ns` 是可信的 Unix 纳秒时间，比接单节点快 5 秒以上会被拒绝。
- **重试必须原样重发。** 去重只覆盖当前分钟和之前 10 分钟。结果未知时先核对回报流，见[订单时间与去重](./DESIGN.zh-CN.md#订单时间与去重)。
- **同组合约互相影响。** 一个合约的分区不可用时，整组的水位停止推进。需要隔离时分到不同的组。
- **快照依赖 S3。** Learner 需要读写权限，其他节点只读。不配置 S3，或者 S3、Learner 离线时，撮合照常进行，但投票节点的 WAL 会持续增长，需要监控磁盘。
- **行情接口用单独的端口。** 客户端从 [market_data.proto](./crates/match-raft/proto/market_data.proto) 生成，不需要了解 Raft。先 `Subscribe` 再 `GetDepth`，断开后重做一遍，见[行情](./DESIGN.zh-CN.md#行情)。
- **同一集群的节点必须使用同一版本。** 新集群使用新的目录和 S3 前缀。

## 下游

- **消费**　用 `match_events::EventBatch::decode` 解码。`seq` 等于上次加 1 时处理，不大于上次时跳过，跳号时停止消费并报警。一条消息可能只有后半段是新的，需要逐条判断。
- **主题**　3 副本，`min.insync.replicas=2`，不压实，不允许落后副本当选 Leader，Redpanda 关闭 write caching。`check_topic` 会返回全部不合格项。
- **消息大小**　须满足 `max_record_bytes` < 客户端 `message.max.bytes` ≤ 主题 `max.message.bytes`，默认值已经满足。
- **积压**　每组未确认的回报达到 1 GiB 时，新单返回 `DownstreamLagging`，撤单照常。达到 2 GiB 时停止应用日志。
- **加密**　默认不含 TLS 和 SASL，需要时开启 `rdkafka` 的 `ssl` 或 `sasl` feature。

投递到其他系统时，实现 `DownstreamSink` 和 `DownstreamSession`。

## 压测和更多验证

`TMPDIR` 要指向真实磁盘。用 `--contracts`、`--contracts-per-group`、`--dedicated-contracts` 分组，用 `--rates 5000,50` 定速发送。

```bash
TMPDIR=/var/tmp cargo run --locked --release -p match-bench -- bench \
  --contracts 4 --contracts-per-group 4 --concurrency 256 --out shared.json
```

| 验证 | 命令 |
|---|---|
| 百万挂单快照的安装和恢复 | `cargo test --release -p match-bench --test cluster lagging_node -- --nocapture` |
| 随机故障，默认 1 轮 | `MATCH_E2E_CHAOS_ROUNDS=100 cargo test --release -p match-bench --test cluster random_faults -- --nocapture` |
| 重启与切主耗时 | `MATCH_E2E_REPLAY_BASE=1000000 MATCH_E2E_REPLAY_ORDERS=640000 cargo test --release -p match-bench --test cluster wal_tail -- --nocapture` |
| 真实 Kafka 或 Redpanda，至少三个 broker | `MATCH_E2E_KAFKA_BROKERS=broker-1:9092 cargo test -p match-kafka --test kafka -- --ignored` |
| [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html)，先建好存储桶 `matching-e2e` | `MATCH_E2E_MOTO_PORT=5000 cargo test -p match-bench --test cluster` |
| 订单簿微基准 | `cargo bench -p match-core --bench orderbook_bench --bench allocations` |
