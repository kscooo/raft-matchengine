# raft-matchengine

[English](./README.md) | 简体中文

用 **Rust、OpenRaft 0.10 和内存订单簿**实现的撮合引擎。合约按 Raft 组分片，每组有自己的日志、投递队列、确认水位和快照。

[设计文档](./DESIGN.zh-CN.md) · [压测报告](./BENCHMARK.zh-CN.md) · [分配器对照](./benchmarks/allocators.zh-CN.md)

## 功能

- **订单类型**　GTC、IOC、FOK、PostOnly 限价单，带滑点保护的市价单，撤单。
- **合约规则**　最小变动价位、数量步长、名义额、自成交防护、FOK 预检上限和每用户挂单上限，按合约配置。
- **一致性**　所有副本按同一份日志执行，得到相同的订单簿、事件和 SHA-256 状态哈希。
- **投递**　每个合约按序、至少一次，自带 Kafka 协议适配器。切主后补发未确认的回报，下游按 `(contract_id, seq)` 去重。
- **恢复**　只有 Snapshot Learner 构建快照，先校验再发布到 S3 或同进程节点。Leader 不遍历订单簿。
- **行情**　Market Data Learner 在提交后立即撮合，输出公开成交和盘口变化。

## 快速开始

需要 Rust 1.88 以上。编译 `match-kafka` 还需要 C 编译器和 `make`，用来构建自带的 librdkafka。

```bash
cargo test --locked -p match-bench -p match-kafka --test '*'
cargo run --release -p match-bench -- demo
```

测试使用内置的 S3 和 Kafka 模拟服务，不需要 AWS 账号、broker 或 Docker。Demo 启动三个投票节点、一个 Snapshot Learner 和一个 Market Data Learner，重发一笔已成交的市价单，然后核对五个节点的状态哈希和下游序号。

## 使用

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

接入时注意以下几点。

- **发号和时间戳由调用方负责。** `order_id` 在合约内唯一，`timestamp_ns` 是可信的 Unix 纳秒时间。比接单节点快 5 秒以上的新单会被拒绝。
- **重试必须原样重发。** 结果未知时先核对回报流，不要自动更换时间戳或订单号。去重只覆盖当前分钟和之前 10 分钟，见[订单时间与去重](./DESIGN.zh-CN.md#35-订单时间与去重)。
- **调用方负责只减仓和客户端订单号。** 内部指令带有 `reduce_only` 或 `client_order_id` 时会被拒绝。
- **同组合约互相影响。** 一个合约的分区不可用时，整组的水位停止推进，积压达到上限后全组停止接收新单。需要隔离时分到不同的组。
- **每个节点独占自己的目录。** 不要原地修改正在使用的 `snapshot.bin`。新集群使用新的 WAL 目录和 S3 前缀。

多机部署时，给每个副本设置同一个 S3 前缀来共享快照。

```rust
opts.s3_snapshots = Some(S3Snapshots::from_env("matching-snapshots", "cluster-a")?);
```

Snapshot Learner 需要读写权限，其他节点只读。S3 或 Learner 离线时撮合照常进行，但 WAL 会持续增长，需要监控磁盘。

## 下游投递

`match-kafka` 可写入 Kafka 和 Redpanda，每个合约固定写入一个分区。

```rust
let mut client = ClientConfig::new();
client.set("bootstrap.servers", "broker-1:9092,broker-2:9092");
let kafka = KafkaDownstream::new(client, "match-events", BTreeMap::from([(7, 0), (8, 1)]))?;
kafka.check_topic(opts.relay_config.max_record_bytes).await?;
node.add_contract_group(opts, Some(kafka), None).await?;
```

- **消费**　用 `match_wire::EventBatch::decode` 解码。`seq` 等于上次加 1 时处理，不大于上次时跳过，出现跳号时停止消费并报警。一条消息可能只有后半段是新的，需要逐条判断。
- **主题检查**　`check_topic` 在部署时核对主题，不合格就返回全部问题。它需要连上 broker，MQ 中断期间重启节点时可以跳过。
- **主题要求**　3 副本，`min.insync.replicas=2`，不压实，不允许落后副本当选 Leader。Redpanda 关闭 write caching。
- **消息大小**　须满足 `max_record_bytes` < 客户端 `message.max.bytes` ≤ 主题 `max.message.bytes`。三者的默认值已经满足。
- **积压**　每组未确认的内容达到 1 GiB 时，新单返回 `DownstreamLagging`，撤单照常。达到 2 GiB 时停止应用日志。
- **加密**　默认不含 TLS 和 SASL，需要时开启 `rdkafka` 的 `ssl` 或 `sasl` feature。

适配器已在真实的 Kafka 4.4.0 和 Redpanda 26.2.2 三节点集群上测过，结果见[压测报告](./BENCHMARK.zh-CN.md#真实-kafka-和-redpanda)。设置的原因见[设计文档](./DESIGN.zh-CN.md#kafka-适配器)。投递到其他系统时，实现 `DownstreamSink` 和 `DownstreamSession`。

## 压测

在 Linux 上运行，`TMPDIR` 指向真实磁盘，可用 `findmnt -T /var/tmp` 确认。

```bash
TMPDIR=/var/tmp cargo run --locked --release -p match-bench -- bench \
  --storage wal --transport grpc --contracts 4 --contracts-per-group 4 \
  --concurrency 256 --duration-secs 5 --out bench_results/shared.json
cargo run --release -p match-bench -- compare base.json candidate.json
cargo bench --locked -p match-core --bench orderbook_bench --bench allocations
```

| 参数 | 作用 |
|---|---|
| `--contracts`、`--contracts-per-group` | 合约数和每组合约数，默认每个合约一组 |
| `--dedicated-contracts N` | 前 N 个合约各占一组 |
| `--rates 5000,50` | 按合约定速发送，不等待回包。比较前先看 `load_shed` 是否为 0 |
| `--batch-size`、`--batch-wait-us`、`--wal-flush-wait-us` | 批大小和攒批等待 |
| `--trace --trace-out FILE` | 导出每个阶段的 JSONL 明细 |

吞吐只计成功的下单和撤单，不等待 MQ 确认。确认输出中有 `Alloc: jemalloc`。

## 更多验证

**大快照恢复**　默认 100 万笔挂单，经网络安装到新节点，再重启核对。

```bash
cargo test --locked --release -p match-bench --test snapshot_tcp_install -- --nocapture
```

可用环境变量有 `MATCH_E2E_SNAPSHOT_ORDERS`（挂单数）、`MATCH_E2E_SNAPSHOT_S3=1`（经 S3 发布）和 `MATCH_E2E_INSTALL_TIMEOUT_MS`（安装超时）。

**重启与切主耗时**　`MATCH_E2E_REPLAY_BASE` 是快照中的挂单数，`MATCH_E2E_REPLAY_ORDERS` 是之后写入 WAL 的订单数。

```bash
MATCH_E2E_REPLAY_BASE=1000000 MATCH_E2E_REPLAY_ORDERS=640000 \
  cargo test --locked --release -p match-bench --test cluster wal_tail_restores -- --nocapture
```

**真实的 Kafka 或 Redpanda**　需要至少三个 broker。用例会创建并删除一个临时主题。

```bash
MATCH_E2E_KAFKA_BROKERS=broker-1:9092 cargo test --locked -p match-kafka --test kafka -- --ignored
```

**独立的 S3 服务**　用 [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html) 替换内置模拟服务。先执行 `pip install 'moto[server]'` 和 `moto_server -H 127.0.0.1 -p 5000`。

```bash
curl --fail -X PUT http://127.0.0.1:5000/matching-e2e
MATCH_E2E_MOTO_PORT=5000 cargo test --locked -p match-bench --test '*'
AWS_ENDPOINT=http://127.0.0.1:5000 AWS_ALLOW_HTTP=true AWS_DEFAULT_REGION=us-east-1 \
  AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
  cargo run --release -p match-bench -- demo --s3-bucket matching-e2e
```

## 目录

| Crate | 内容 |
|---|---|
| `match-core` | 订单簿、订单簿快照和状态哈希 |
| `match-raft` | 共识接入、WAL、快照、网络、攒批和投递 |
| `match-wire` | 下游回报的 Protobuf 定义与编解码 |
| `match-kafka` | Kafka 协议的投递适配器 |
| `match-telemetry` | 直方图、追踪和压测报表 |
| `match-bench` | `demo`、`bench`、`compare` 和 E2E 用例 |
