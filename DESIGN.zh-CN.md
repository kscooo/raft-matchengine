# raft-matchengine 设计文档

[English](./DESIGN.md) | 简体中文

用 Rust、OpenRaft 0.10 和内存订单簿实现的撮合引擎。合约按 Raft 组分片。本文说明架构、恢复与投递语义、数据结构和各项默认值。运行方法见 [README](./README.zh-CN.md)，性能数据见[压测报告](./BENCHMARK.zh-CN.md)。

## 1. 架构

### 1.1 职责边界

- **外部柜台**发放 `order_id`，保存 `client_order_id` 映射，校验 `reduce_only`，管理鉴权、资金、保证金、持仓和清算。
- **撮合**处理下单、撤单和投递水位，按合约维护订单簿和近期订单号，产出有序回报。它不保存持仓和客户端号映射。内部指令带有未知字段时拒绝反序列化，因此误传 `reduce_only` 会直接失败，不会被当成普通单。

Raft 日志只记录输入指令。各副本从同一订单簿开始，按相同顺序执行到同一业务批次，必须得到相同的订单簿、事件和序号。为此状态机遵守四条规则。

1. 不读本机时钟，只使用日志里的时间戳。
2. 不用浮点数。价格和数量是整数，金额与滑点的中间值用 `u128`。
3. 不遍历哈希表。哈希索引只做点查，遍历走有序 `BTreeMap` 和 FIFO 链表。
4. 不依赖运行时配置。滑点写在指令里，交易规则写进组配置摘要。

### 1.2 合约与 Raft 组

业务路由使用 `contract_id`，共识、WAL、快照和确认水位使用 `group_id`，两者都是 `u32`。一个组可以承载多个合约。同组合约共用队列、日志、水位和快照，但订单簿、事件序号和订单号空间各自独立。需要隔离投递延迟或选举影响时，把合约放到不同的组。

```rust
let contracts = BTreeMap::from([
    (7, ContractRules::default()),
    (8, ContractRules { tick_size: 5, ..Default::default() }),
]);
let opts = GroupOptions::for_contracts(42, role, storage, contracts);
node.add_contract_group(opts, downstream, market_data).await?;
node.bootstrap_group(42, voters, learners).await?;
let outcome = node.submit(7, command).await?;
```

每个节点先建组，整个集群只调用一次 `bootstrap_group`。建组时拒绝重复的组或合约、空组、不合法的规则，以及没有投递端、或投递端不支持某个合约的投票节点。初始化和成员变更会核对对端的节点 ID、配置摘要和投票资格，两种 Learner 不能成为投票者。底层 OpenRaft 句柄不做这些检查，管理端应走带校验的入口。

组配置摘要是 `(GROUP_CONFIG_VERSION, group_id, 按合约排序的规则)` 的 SHA-256。每条业务日志、每份快照和 `group.meta` 都带有它，不匹配时停止恢复或执行。凡是可能让同一组指令产生不同回报、序号或订单簿的改动，都必须提升 `GROUP_CONFIG_VERSION`，当前为 5。在线迁组和规则热更新需要另行设计迁移方案。

### 1.3 组内攒批

每个组有一条有界队列和一个写入任务。写入任务取出一轮指令，按合约分桶，用一次 `client_write_many` 提交，每个合约生成一条日志。

```mermaid
flowchart LR
    E["ETH①、SOL①、ETH②"] --> Q["组 42 队列"]
    Q --> W["一次 client_write_many"]
    W --> L["日志 i · ETH①、ETH②"]
    W --> R["日志 i+1 · SOL①"]
    L --> B1["ETH 订单簿"]
    R --> B2["SOL 订单簿"]
```

| `BatcherConfig` | 默认值 | 含义 |
|---|---:|---|
| `queue_capacity` | 8192 | 队列满时当前请求返回 `Busy` |
| `max_batch_size` | 4096 | 一轮最多取的指令数，积压不足时有多少取多少 |
| `max_batch_wait` | 0 | 凑批的额外等待时间 |
| `max_queue_wait` | 5 秒 | 新单的排队时限，见 [3.5 节](#35-订单时间与去重) |

- 同一合约内保持 FIFO，不同合约之间没有先后承诺。
- 一轮日志的索引连续，但提交和回包逐条完成。切主后可能只有前缀保留下来，所以一轮不是跨合约的原子交易。
- 每条响应都校验日志索引和结果数量，再按顺序分发。单条失败只影响该条，写入中断时尚未完成的调用返回错误。
- 调用方取消等待只会丢弃回包，已入队的指令仍可能执行。

### 1.4 角色与确认水位

```mermaid
flowchart TB
    Client["外部柜台"] -->|按 contract_id 提交| L
    subgraph GROUP["一个 Raft 组"]
        L["Leader<br/>提交即撮合"]
        F["Voting Follower × 2<br/>执行到确认水位"]
        S["Snapshot Learner<br/>执行到确认水位，生成快照"]
        M["MarketData Learner<br/>提交即撮合，输出行情"]
        L -->|复制日志| F
        L -.->|复制日志，不计入多数派| S
        L -.->|复制日志，不计入多数派| M
    end
    L -->|按字节限量的队列| RL["Relay"] -->|按合约合并、流水线投递| MQ[("下游 MQ")]
    RL -.->|确认后回写 AdvanceWatermark| L
    S -->|条件写入| S3[("S3")]
    S3 -.->|后台下载并校验| L
    S3 -.-> F
```

| 进度 | 含义 |
|---|---|
| `last_applied_log` | 已处理的最后一条日志，包括业务批次、水位、成员变更和空日志 |
| `book_applied_index` | 已执行到订单簿的最后一个业务批次 |
| `confirmed_watermark` | 到此为止的业务批次都已得到 MQ 确认，且该确认已通过 Raft 应用 |

| 角色 | 收到业务批次 | 收到水位 | 快照 |
|---|---|---|---|
| Leader | 立即撮合，交给 Relay，在 `pending` 中保留输入和回报 | 释放已确认的输入 | 复用已发布的快照，按需转发给落后节点 |
| Voting Follower | 按序暂存在 `pending` | 执行已确认的部分 | 复用已发布的快照 |
| Snapshot Learner | 同上 | 同上 | 构建、校验并发布 |
| MarketData Learner | 立即撮合并回调 `MarketDataSink` | 记录水位 | 安装后静默执行 `pending`，不重复推送行情 |

### 1.5 顺序投递

投递语义是**至少一次**。下游必须按 `(contract_id, seq)` 持久去重。

Relay 为组内每个合约维护一条投递通道。

- **合并与拆分**　一条消息只含一个合约、`seq` 连续的回报，可以跨多条日志。每个合约最多 5 条消息在途，其余回报在内存中等待，腾出位置后合并发送。单条正文不超过 `max_record_bytes`（默认 900,000 字节），超出时在回报边界拆开。
- **顺序确认**　一条日志的全部回报及其之前的日志都得到确认后，水位才推进到这条日志。一个合约变慢时，同组其他合约照常发送，但水位停在它第一条未确认的日志之前。
- **失败重发**　任一消息失败就作废整个会话，再打开新会话，从每个合约第一条未确认的消息起按原内容重发。等待时间从 1 ms 翻倍到 1 秒，收到确认后复位。
- **首条单发**　每个合约在新会话中先单独发送第一条，得到确认后才放开到 5 条在途。broker 没有某个生产者的记录时会接受任意序号，第一条被永久拒绝而后面的已经发出，下游就会缺号。
- **备用会话**　每个投票节点启动时就打开会话，当选前不发送。Kafka 幂等生产者新建后约需 0.5 秒才能确认第一条消息，提前建好可省去这段等待。
- **水位回写**　每 16 批或每 10 ms 把连续确认的前缀写成 `AdvanceWatermark`，与投递并发进行。重复或较小的水位不会让进度回退。

**接口**　`DownstreamSink::open` 打开会话，`DownstreamSession::send` 发送一条 `DownstreamRecord` 并返回 Future。适配器须遵守三条约定。

1. `send` 不得阻塞。同步客户端应在返回的 Future 中使用阻塞线程池。
2. 同一会话内，同一合约的消息按调用顺序写入。
3. 某条消息失败后，本会话之后的消息不得写入，否则下游会先看到后面的回报。返回错误表示放弃整个会话，可恢复的错误由适配器自行重试。

正文是 Protobuf 编码的 `EventBatch`，见 [events.proto](./crates/match-wire/proto/events.proto)。第 i 条回报（从 0 数起）的 `seq` 等于 `first_seq + i`。

#### MQ 变慢或中断

每组按字节限制未确认的回报和对应的输入指令。

| 未确认字节 | 行为 |
|---|---|
| 低于 `order_reject_bytes`，默认 1 GiB | 正常接单，回报在内存中排队 |
| 达到 `order_reject_bytes` | 新的限价单和市价单在入口返回 `DownstreamLagging`，撤单照常。回落后自动恢复 |
| 达到 `apply_stall_bytes`，默认 2 GiB | 停止应用新日志，撤单也要等待 |

已入队的新单不再检查，实际用量会略高于上限。实测数据见[压测报告](./BENCHMARK.zh-CN.md#mq-变慢或中断)。

#### Kafka 适配器

`match-kafka` 面向 Kafka 和 Redpanda，每个投票节点的每个组使用一个生产者。以下设置由适配器强制写入。

| 设置 | 值 | 原因 |
|---|---|---|
| `enable.idempotence`、`acks` | `true`、`all` | 客户端重试不重复、不乱序，所有同步副本收到后才确认 |
| `message.timeout.ms` | `0` | 设为有限值时，超时的消息会永久缺失，后面的却照常写入 |
| `enable.gapless.guarantee` | `true` | 消息被永久拒绝时整个生产者失败，由 Relay 重发。这是 librdkafka 的实验选项 |
| `linger.ms` | `0` | 合并由 Relay 完成 |

以下设置只在调用方没有指定时使用。

| 设置 | 默认值 | 原因 |
|---|---|---|
| `socket.timeout.ms` | `5000` | broker 卡死但连接未断时，要等请求超时才会改发给新 Leader。librdkafka 默认等 60 秒。提前超时只会重试，broker 按序号去重 |
| `reconnect.backoff.max.ms` | `1000` | broker 恢复后尽快重连 |
| `message.max.bytes` | `1000000` | 与 librdkafka 默认值相同，供主题检查使用 |
| `compression.type` | `lz4` | 减少网络和磁盘用量 |

客户端设置无效时，`KafkaDownstream::new` 直接返回错误。

- **分区**　每个合约固定写入配置中指定的分区，运行中不改变。消息不带键，不能写入开启压实的主题。幂等生产者对每个 broker 最多 5 个请求在途，热门合约应独占组。
- **部署**　使用 3 副本。Kafka 设置 `min.insync.replicas=2`，Redpanda 关闭 write caching。
- **主题检查**　`check_topic` 核对分区是否存在、副本数、`min.insync.replicas`、压实、落后副本当选、write caching 和消息上限。librdkafka 会把几条消息并成一个不超过 `message.max.bytes` 的批次，所以主题上限不能低于它。启动时不自动检查，否则 MQ 中断期间节点无法重启。
- **事务**　不使用。切主后的重复由消费者按 `seq` 去除。

在 Kafka 4.4.0 和 Redpanda 26.2.2 的三节点集群上，杀死或冻结 broker、消息被拒绝和满载切主都没有造成缺号，数据见[压测报告](./BENCHMARK.zh-CN.md#真实-kafka-和-redpanda)。常规 E2E 使用 librdkafka 自带的模拟集群，它不检查幂等序号。多条在途时中间一条被拒绝的情况，由连接真实集群的用例覆盖。

### 1.6 切主

- 新 Leader 在任期开始时按日志顺序处理一遍 `pending`，不需要等新订单。还没执行的批次此时执行，执行过的批次直接补发保留的回报。
- 旧 Leader 卸任时不回退订单簿，因为已提交的日志在所有副本上最终结果相同。之后它的 `book_applied_index` 可能暂时大于 `confirmed_watermark`，比较副本哈希前要等两者一致。
- 恢复投递的耗时只取决于未确认批次，与快照新旧、WAL 长度、S3 和 Learner 是否在线无关。
- 消息带有发送者任期。旧 Relay 看到更高任期后停止发送，水位写入也校验 Leader 身份和任期。网络分区或 MQ 确认丢失仍可能造成重发。
- 启动回放和安装快照都不投递，只有当选后才补发。

### 1.7 节点间传输

节点间使用 gRPC（`tonic`），协议见 [raft_transport.proto](./crates/match-raft/proto/raft_transport.proto)。每次调用携带组号和一段 MessagePack 编码的 Raft 消息。编码随 Raft 类型变化，同一集群的节点必须使用同一版本。

每对节点之间，日志复制、心跳和快照各用一条连接，多个组共用。连接超时 1 秒，单条消息上限 256 MiB。

| 情况 | 处理 |
|---|---|
| 调用超时或取消 | 只重置这次请求的流，同连接的其他请求继续。对端可能已经处理了该请求 |
| 组未注册 | 返回 `NOT_FOUND`。快照在读到流头时就拒绝，发送端停止上传 |
| 连接断开 | 未完成的请求返回错误，之后自动重连 |
| 网络静默中断 | 每 1 秒发送 PING，3 秒无应答就关闭连接并重连 |

快照使用客户端流，依次发送流头、不超过 1 MiB 的数据块和 SHA-256。接收端边收边写临时文件，长度和摘要都符合后才安装，单份上限 8 GiB。失败后从头重传，不影响同连接的其他请求。`install_snapshot_timeout_ms` 默认 5,000 ms，覆盖连接、传输、解码、重建、落盘和应答。

连接为明文，没有节点身份认证，只能部署在隔离的内网。

## 2. 存储与恢复

每个组的目录是 `node-<node_id>-market-<group_id>`，由该节点独占。

| 文件 | 内容 |
|---|---|
| `group.meta` | 格式标记、节点、组、角色和配置摘要。打开 WAL 前校验，不一致、缺失或缺少分段目录时拒绝启动 |
| `wal/` | `raft-log` 的分段顺序日志。后台线程合并刷盘，`flush_batch_wait` 可配，清理时整段回收 |
| `snapshot.bin` | 最近一份可用快照。写临时文件，刷盘，原子替换，再同步目录 |

`snapshot.bin` 以只读方式映射，旧读者继续使用旧文件，因此任何工具都不得原地修改或截断它。关停时先停止 Raft 核心，再等待所有 WAL 读写和正在进行的快照落盘结束，`shutdown()` 返回后可以立即重开原目录。`StorageMode::Memory` 使用内存日志，仅用于对照测试。

### 2.1 快照

设快照覆盖到日志 S，其中的确认水位为 W。快照包含三部分。

- 执行到 W 的全部订单簿，包括规则、近期订单号和下一事件序号。
- 区间 `(W, S]` 内的业务批次，按索引存入 `pending`。
- 截至 S 的 Raft 日志标识和成员配置。

**触发**　只有 Snapshot Learner 自动构建快照，设 `snapshot_schedule = None` 可关闭。默认每秒检查一次，条件如下。

| 条件 | 行为 |
|---|---|
| 新写入 WAL 满 32 MiB，且距上次完成满 30 秒 | 构建 |
| 新写入 WAL 满 128 MiB | 立即请求，忽略最小间隔 |
| 距上次完成满 5 分钟，且有新日志 | 构建。内存组只用这一条 |
| 重启时重放位置超过本地快照 | 第一次检查就请求，不需要新写入 |
| 没有新日志 | 跳过 |

构建期间的写入计入下一个周期。OpenRaft 可能合并或丢弃触发请求，调度器会重试。阈值按约 130 MiB/s 的重放速度选取，32 MiB 约需 0.25 秒，128 MiB 约需 1 秒。实际恢复时间还包括加载快照，以及构建和发布期间新增的日志，阈值本身不保证停顿上限。

**格式 V3**　明文头为 `MATCH-SM`、版本字节 3、组 ID 和配置摘要，正文是一条带校验和的 zstd level 1 流。规则和 `pending` 使用带字段名的 MessagePack，近期订单号使用 Roaring 原生格式。挂单按价位和档内 FIFO 排列，每 1,024 笔把 56 字节定长记录按字节列重排。解码时不按声明的长度预先分配内存。本地文件另有文件头、Raft 元数据和末尾的 SHA-256。

**先验证，再发布**　Learner 只在复制元数据、订单簿和未确认输入时持锁，编码在阻塞线程池完成。随后它用恢复时的解码器重读将要落盘的同一份字节，并检查以下各项。

- 组 ID、配置摘要、合约集合和规则一致，构建者不是投票成员。
- `book_applied_index == W <= S`，`pending` 的索引严格递增且位于 `(W, S]`。
- 每笔挂单的价格、数量、类型、订单号唯一性和用户挂单数合法，买卖盘不交叉。
- 解码结果与冻结的状态逐字段相等。

任何一项失败，该 Learner 上的组就停止，原文件和已发布的快照不变，投票节点保留上一个恢复点和之后的 WAL。这项检查不能证明历史成交正确。

### 2.2 通过 S3 发布

配置 `GroupOptions.s3_snapshots` 后，发布和读取都走 S3。未配置时，同一路由器内的节点通过进程内通道交换快照。每个集群使用独立前缀，重建集群时换新前缀。

1. Learner 先把快照落盘，再由后台任务上传。撮合、投递和选举不等待 S3。
2. 正文以 `If-None-Match: *` 写入 `<prefix>/market-<group_id>/<index>-<sha256>.bin`。
3. 正文成功后，用 ETag 条件更新 `latest.json`。竞争失败时重读清单，迟到的上传不能覆盖更新的恢复点。
4. 失败时持续重试，可以直接跳到最新快照。Learner 重启后会重新发布本地快照，不需要等新订单。

清单记录版本、组、发布者、`learner_verified`、日志标识、水位、对象键、长度和 SHA-256。投票节点默认每 5 秒检查一次，满足以下条件才复用。

- 清单版本为 3，组匹配，`learner_verified` 为真，发布者在快照的成员配置中不是投票者。
- 快照比本地恢复点新，且本地已应用到 S，W 不超过本地水位。
- 对象的长度、摘要、配置摘要、日志标识和成员配置都一致。如果字节完整但成员或日志不符，就记住该对象，不再重复下载。

复用只登记恢复点，不改动实时订单簿、水位和下游。落盘之后才允许 OpenRaft 清理日志。Learner 或 S3 离线时，投票节点沿用已有恢复点并保留之后的 WAL，撮合照常进行，但磁盘占用会持续增长，需要监控。

权限上，Learner 需要读写，其他节点只读。首次发布前清单不存在，缺少 `s3:ListBucket` 时 S3 会返回 403，而实现只把 404 当作不存在。旧对象不会自动清理，设置生命周期时要保留当前清单引用的对象。

### 2.3 重启与安装

| 本地状态 | 行为 |
|---|---|
| 快照完好，且覆盖已清理的日志 | 直接使用，不需要 S3 |
| 没有快照，WAL 完整 | 从 WAL 重放 |
| 日志已清理，快照丢失、损坏或覆盖不足 | 从 S3 取最新快照。S 必须覆盖已清理位置，且不超过本地已提交位置 |
| 同上，但 S3 不可用或快照与 WAL 不匹配 | 拒绝启动，需从健康副本重新同步 |

落后节点缺少已清理的日志时，由 Leader 转发手中的快照，不需要 Learner 在线。安装后从 S 的下一条日志继续。

## 3. 订单簿

### 3.1 数据结构

```rust
pub struct OrderBook {
    pub contract_id: ContractId,                    // u32
    pub next_seq: SeqId,                            // u64，合约内递增
    pub pool: OrderPool,                            // 预分配的 64 字节槽位
    rules: ContractRules,
    recent: BTreeMap<u64, Arc<RoaringTreemap>>,     // 分钟 → 订单号
    levels: [BTreeMap<Price, PriceLevel>; 2],       // 按 Side 索引
    order_index: FxHashMap<OrderId, SlotIdx>,
    open_orders: OpenOrders,
}
```

- 价格是 `i64`，数量是 `u64`，同档总量、深度和名义额用 `u128`。
- 同价位订单用 32 位下标 `prev` 和 `next` 组成双向链表，队尾挂单，队头成交。撤单按订单号查槽位，O(1) 摘除。
- 快照与 `recent` 共享只读的分钟桶，之后的写入由 `Arc::make_mut` 复制当前分钟。
- 每个有挂单的用户占一个计数槽，槽号存在订单节点里，移除挂单时直接减一。计数归零的用户在后续入簿时逐个回收，因此槽数不超过同时持有挂单的用户数峰值。计数不进快照和状态哈希，恢复时从挂单重建。

### 3.2 指令

`RaftPayload` 有两种，`Batch { contract_id, config_id, trace_batch_id, commands }` 和 `AdvanceWatermark { confirmed_log_index }`。`trace_batch_id` 只用于关联埋点。指令有三种。

| 指令 | 字段 |
|---|---|
| `PlaceLimit` | `order_id, user_id, side, price, qty, tif, timestamp_ns`，`tif` 为 GTC、IOC、FOK 或 PostOnly |
| `PlaceMarket` | `order_id, user_id, side, qty, slippage_bps, price_limit, timestamp_ns` |
| `CancelOrder` | `order_id, user_id` |

每条指令返回一个 `RaftResponse`，包含 `rejection`、`trades_executed` 和 `last_seq`。业务拒绝也会产生有序回报。`Busy`、`FutureTimestamp` 和 `QueueTimeout` 发生在复制之前，没有回报。

只减仓由柜台保证。发出撤单并不释放额度，要等按序收到撤单和成交回报后才能重新计算可平量。

### 3.3 交易规则

`ContractRules` 按合约配置 `tick_size`、`qty_step`、`min_qty`、`max_limit_qty`、`max_market_qty`、`min_notional` 和 `max_slippage_bps`。默认值很宽松，便于测试，接入时应按合约规格设置。目前没有外部标记价格带。

市价单按带保护价的 IOC 执行。参考价是执行前的对手最优价，只计算一次。买单保护价 `ask1 × (10000 + bps) / 10000` 向下对齐 tick，卖单 `bid1 × (10000 − bps) / 10000` 向上对齐。同时给出 `price_limit` 时取更严格的一个。对侧为空则拒绝，越过保护价的余量立即撤销。

例如买一为 3、数量 1，买二为 2、数量 100，市价卖出 50，滑点 500 bps。保护价 2.85 向上对齐到 3，成交 1，撤销 49。

### 3.4 自成交防护与两个上限

**自成交**　固定使用 `CancelMaker`，按同一合约内相等的 `user_id` 判断。遇到自己的挂单时撤掉它的全部余量，吃单数量不变，继续撮合下一笔。撤单原因为 `SelfTradePrevention`，不计入成交数。市价单的保护价不会因为撤掉自己的最优档而重算。

**FOK 预检**　`max_fok_makers` 默认 1,000，只检查限价内按价格和 FIFO 排列的前 N 笔挂单。自己的挂单占名额但不计可成交量，恰好在第 N 笔凑足也算成功。N 笔内凑不足且后面还有挂单时返回 `MakerLimitExceeded`，挂单已用尽则返回 `FokInsufficientLiquidity`。其他订单类型不受限制，大额吃单可能产生大量回报。

**每用户挂单数**　`max_open_orders_per_user` 默认 500，按合约合计买卖两侧。名额在入簿时占用，部分成交仍占用，完全成交或撤单后立即释放。满额用户仍可吃单。

| 余量无法入簿的订单 | 结果 |
|---|---|
| 没有成交的 GTC、PostOnly | 拒绝，`RejectReason::OpenOrderLimitExceeded` |
| 部分成交的 GTC | 保留成交，余量撤销，`CancelReason::OpenOrderLimitExceeded` |
| 会交叉的 PostOnly | 优先按 `PostOnlyWouldCross` 拒绝 |
| IOC、市价单的余量 | 撤销，`IocRemainder` |

### 3.5 订单时间与去重

柜台提供可信的 Unix 纳秒时间戳，并保证 `order_id` 在同一合约内唯一。重试必须原样保留合约、订单号、时间戳和所有业务参数。

| 情况 | 结果 |
|---|---|
| 时间戳比接单节点快 5 秒以上 | 入队前返回 `FutureTimestamp` |
| 未确认的回报达到 `order_reject_bytes` | 入队前返回 `DownstreamLagging` |
| 新单排队超过 `max_queue_wait` | 写 Raft 前返回 `QueueTimeout` |
| 时间戳比该合约最新分钟早 10 分钟以上 | `StaleOrder` |
| 订单号仍在簿上，或在窗口内出现过 | `DuplicateOrderId` |

- 前三项不登记订单号，也不检查撤单。它们只在入口执行，WAL 重放和快照恢复不受本机时间影响。
- 已交给 Raft 的一轮不再检查排队时限。写入任务等待上一轮时，调用方要到恢复后才会收到 `QueueTimeout`，柜台仍需自己的请求超时。
- 去重窗口按合约推进，是当前分钟加前 10 个分钟。12:00 的订单到 12:11:00 才过期。订单号在其他业务校验之前登记，因此被业务拒绝的订单也会占用订单号。
- 窗口由订单时间推进，中断两小时本身不会让旧单过期。补发时一笔较晚的订单就可能让较早的订单过期。

**结果未知时的处理**　重复、过期和各种入口拒绝都只说明这次尝试没有执行，不能说明原订单的状态。

1. 按 `(contract_id, order_id)` 核对完整回报流，至少核对到响应中的 `last_seq`。成交要同时检查 maker 和 taker 两侧。
2. 只有原委托仍有效，并且允许它现在首次执行，才原样重试。
3. 没有成交的 IOC 可能只有一条 `OrderCanceled`。没有看到受理或成交，不代表订单没有处理过。
4. 不要自动更换时间戳或订单号，换号后的订单可能立即成交。

位图大小取决于订单号分布。100 万笔 IOC 的实验中，连续号增加约 0.23 MB 私有内存，16 个分片的号段约 0.43 MB，毫秒时间左移 22 位的雪花号约 43 MB，随机 64 位号约 254 MB。容量评估应使用真实发号样本。

## 4. 性能与观测

**内存**　`match-bench` 在 Linux 上默认使用 jemalloc，在 macOS 上使用 mimalloc，库本身不选择分配器。订单池预分配，事件缓冲区跨批次复用，跨线程计数器按缓存行对齐。Release 使用 `opt-level = 3`、thin LTO 和单代码单元。

**指标**　统计直方图常开，`--trace` 另外记录每个阶段的明细并导出 JSONL。各阶段会重叠，P99 不能相加。

| 字段 | 范围 |
|---|---|
| `submit_ok_ns`、`place_ok_ns` | 成功指令从提交到回包，后者只含下单 |
| `scheduled_reply_ns[contract]` | 定速模式下，从计划发送时刻到回包 |
| `ingest_batch_wait_ns`、`batch_size`、`entries_per_batch` | 每轮首条指令的排队时间、指令数和日志条数 |
| `raft_intake_ns`、`raft_write_ns` | 一次 `client_write_many` 到处理完回包，分别为全局和每组统计 |
| `submit_to_first_rpc_ns` | 发起写入到第一个携带本轮日志的复制请求 |
| `replication_rpc_ns`、`repl_rpc_rtt_ns` | 带日志的复制请求往返时间 |
| `wal_flush_ns` | 追加到同步回调。内存日志只代表内存追加 |
| `commit_to_apply_ns` | 进入 `save_committed` 到 Leader 开始执行该条业务日志，每条一个样本，不含控制日志和重放 |
| `e2e_commit_apply_ns` | 仅追踪时统计，从打包完成到撮合结束 |
| `snapshot_freeze_ns`、`snapshot_build_ns`、`snapshot_rpc_ns` | 持锁复制状态、完整构建和发送端看到的安装耗时 |
| `write_errors`、`future_timestamp_rejected`、`queue_timeout_rejected`、`downstream_lagging_rejected` | 每组的失败和入口拒绝计数 |
| `downstream_backlog_bytes`、`downstream_backlog_peak_bytes`、`downstream_session_failures` | 每组未确认的字节数、峰值和投递会话失败次数 |

线上应监控队列长度、未确认字节数、`last_applied` 与 `confirmed_watermark` 的差、WAL 增长、恢复点位置和磁盘余量。

## 5. E2E 验证

仓库只有 E2E 用例，没有单元测试。用例通过 `MultiRaftNode` 启动真实 OpenRaft 节点，从下单入口提交指令，下游是可控制成败的内存接收器。S3 用例默认使用内置的 HTTP 模拟服务，可注入 503、清单写入失败、并发覆盖和下载损坏。

| 用例 | 覆盖 |
|---|---|
| `cluster/matching.rs` | 价时优先、各订单类型、市价保护、合约规则、超大深度、去重窗口、撤单与成交竞争 |
| `cluster/stp.rs`、`maker_limit.rs`、`open_orders.rs` | 自成交防护、FOK 预检和每用户挂单上限，以及它们在 WAL 和快照恢复后的行为 |
| `cluster/groups.rs` | 共享组的攒批、回包、背压、去重，两个合约跨快照安装和切主，配置冲突，Learner 不得投票，四个组的 gRPC 复制 |
| `cluster/partial_commit.rs` | 一轮日志只复制了前缀就切主，重试后不多成交也不漏成交 |
| `cluster/relay.rs` | 队头失败重发、最多 5 条在途、乱序确认只推进连续前缀、未确认字节超限、排队超时、水位定时回写、慢下游不影响心跳、MQ 确认丢失 |
| `cluster/retries.rs` | 超前时间戳、两小时中断后的重试、分钟边界、WAL 重放不检查时钟 |
| `cluster/election.rs` | 未确认成交跨两次切主，S3 中断时转发快照，旧 Leader 再次当选，下游停顿时故障切换 |
| `cluster/snapshot.rs` | 调度、发布、清理、七种损坏的快照正文、未验证或迟到的清单、成员变更、关停和重启 |
| `cluster/process.rs`、`learners.rs` | 强制终止独立进程中的 Learner，行情节点隔离，新 Learner 追赶 |
| `grpc_transport.rs` | 迟到的回复，断线和静默中断，未注册或阻塞的组，损坏的快照流，超过 4 MiB 的日志 |
| `snapshot_tcp_install.rs` | 100 万笔挂单的快照经 gRPC 安装，投票节点断连后重新追平，重启后哈希一致 |
| `match-kafka/tests/kafka.rs` | 写入模拟 Kafka 集群再逐条消费核对。合并与拆分、broker 中断或卡死、消息被永久拒绝、三次隔离 Leader 后由新主补发。另有一个用例连接真实集群，默认跳过 |
| `bench_report.rs` | 压测 CLI 的计数、追踪和定速输入，五节点 Demo |

## 6. 代码结构

| 位置 | 职责 |
|---|---|
| `match-core` | 订单池、撮合、订单簿快照和状态哈希 |
| `match-raft/batcher.rs`、`relay.rs` | 入口攒批、下游投递和水位回写 |
| `match-raft/multi_raft.rs`、`multi_raft/schedule.rs` | 建组、成员检查、关停和快照调度 |
| `match-raft/state_machine.rs`、`state_machine/` | 日志应用与切主重放、V3 编解码、快照发布与复用 |
| `match-raft/storage/` | 日志（WAL 与内存共用一个 `LogStore`）、本地快照文件、S3 |
| `match-raft/network/` | OpenRaft 网络适配、内存路由和 gRPC |
| `match-raft/observer.rs`、`match-telemetry` | 每组观测上下文、直方图、追踪、资源采样和报表 |
| `match-wire` | 回报的 Protobuf 定义与编解码，供 Relay 和 Rust 消费端共用 |
| `match-kafka` | Kafka 协议的投递适配器及其 E2E 用例 |
| `match-bench` | `demo`、`bench`、`compare` 和其余 E2E 用例 |

主要依赖有 `openraft 0.10.2`、`raft-log 0.4.8`、`tokio`、`tonic`、`rdkafka`、`object_store`、`roaring`、`rustc-hash`、`zstd`、`memmap2`、`rmp-serde` 和 `hdrhistogram`。选择 `raft-log` 是因为它专为 Raft 日志设计，顺序追加、整段回收，没有 LSM 的压缩开销。
