# 设计文档

[English](./DESIGN.md) | 简体中文

本文说明架构、恢复与投递语义、数据结构和默认值。运行方法见 [README](./README.zh-CN.md)，性能数据见[压测报告](./BENCHMARK.zh-CN.md)。

## 1. 架构

```mermaid
flowchart TB
    Client["外部柜台"] -->|按 contract_id 提交| L
    subgraph GROUP["一个 Raft 组"]
        L["Leader"] -->|复制日志| F["Voting Follower × 2"]
        L -.->|复制日志，不计入多数派| S["Snapshot Learner"]
        L -.->|复制日志，不计入多数派| M["Market Data Learner"]
    end
    L -->|Relay 按合约流水线投递| MQ[("Kafka / Redpanda")]
    MQ -.->|确认后写入 AdvanceWatermark| L
    M -->|gRPC 行情| MM["内部做市商"]
    F -.->|也可以由 Follower 提供| MM
    F -->|gRPC 行情| MD["行情盘口服务"]
    S -->|发布快照| S3[("S3")]
    S3 -.->|下载并校验| L
    S3 -.-> F
```

**外部柜台**发放 `order_id`，保存 `client_order_id` 映射，校验 `reduce_only`，管理鉴权、资金、持仓和清算。**撮合**处理下单、撤单和投递，不保存持仓。内部指令带有未知字段时拒绝反序列化，误传 `reduce_only` 会直接失败。

Raft 日志只记录输入指令。所有副本在提交后按相同顺序执行，必须得到相同的订单簿、事件和序号，因此状态机遵守四条规则。

1. 不读本机时钟，只使用日志里的时间戳。
2. 不用浮点数。价格和数量是整数，中间值用 `u128`。
3. 不遍历哈希表。
4. 不依赖运行时配置。滑点写在指令里，交易规则写进组配置摘要。

### 合约与 Raft 组

一个组承载一个或多个合约。同组合约共用队列、日志、水位和快照，订单簿、回报和行情的编号、订单号空间各自独立。

组配置摘要是 `(GROUP_CONFIG_VERSION, group_id, 按合约排序的规则)` 的 SHA-256。每条业务日志、每份快照和 `group.meta` 都带有它，不匹配时停止恢复或执行。凡是可能让同一组指令产生不同结果的改动，都必须提升 `GROUP_CONFIG_VERSION`，当前为 6。规则热更新和在线迁组需要另行设计。

建组时拒绝重复的组或合约、空组、不合法的规则和没有投递端的投票节点。`bootstrap_group` 和 `change_membership` 会核对对端的节点 ID、配置摘要和投票资格，两种 Learner 不能成为投票者。底层 OpenRaft 句柄不做这些检查。

### 攒批

每组有一条有界队列和一个写入任务。每轮取出积压的指令，按合约分桶，用一次 `client_write_many` 写入，每个合约一条日志，按合约号排列。

| `BatcherConfig` | 默认值 | 含义 |
|---|---:|---|
| `queue_capacity` | 8192 | 队列满时返回 `Busy` |
| `max_batch_size` | 4096 | 一轮最多取的指令数 |
| `max_batch_wait` | 0 | 额外的攒批等待 |
| `max_queue_wait` | 5 秒 | 新单排队超过此值返回 `QueueTimeout`，撤单不受限 |

- 一轮不是跨合约的原子交易，切主后可能只保留前缀。
- 调用方取消等待只会丢弃回包，已入队的指令仍可能执行。

### 投递

语义是**至少一次**，下游按 `(contract_id, seq)` 持久去重。每个副本都在 `pending` 中保留未确认的回报，只有 Leader 发送。Relay 为每个合约维护一条通道。

- **合并与拆分**　一条消息只含一个合约、`seq` 连续的回报。每个合约最多 5 条在途，其余在内存中等待合并。正文不超过 `max_record_bytes`，默认 900,000 字节。
- **顺序确认**　一条日志及其之前的全部回报都得到确认后，水位才推进到这条日志。每 16 批或每 10 ms 写一条 `AdvanceWatermark`，各副本据此释放 `pending`。
- **失败重发**　任一消息失败就作废整个会话，再从每个合约第一条未确认的消息起重发。等待时间从 1 ms 翻倍到 1 秒。
- **首条单发**　每个合约在新会话中先单独发送第一条，确认后才放开到 5 条。broker 没有某个生产者的记录时会接受任意序号，第一条被拒绝而后面的已经写入，下游就会缺号。
- **备用会话**　每个投票节点启动时就打开会话。幂等生产者新建后约需 0.5 秒才能确认第一条消息。

适配器须遵守三条约定：`send` 不阻塞；同一会话内，同一合约的消息按调用顺序写入；某条失败后，本会话之后的消息不得写入。正文格式见 [events.proto](./crates/match-events/proto/events.proto)。

每组按字节限制未确认的回报。

| 未确认字节 | 行为 |
|---|---|
| 达到 `order_reject_bytes`，默认 1 GiB | 新单返回 `DownstreamLagging`，撤单照常。回落后自动恢复 |
| 达到 `apply_stall_bytes`，默认 2 GiB | 停止应用新日志，撤单也要等待 |

**Kafka 适配器**　每个投票节点的每个组使用一个生产者，每个合约固定写入一个分区，消息不带键。

| 设置 | 值 | 原因 |
|---|---|---|
| `enable.idempotence`、`acks` | `true`、`all`，强制 | 客户端重试不重复、不乱序 |
| `message.timeout.ms` | `0`，强制 | 有限值会让超时的消息永久缺失，后面的却照常写入 |
| `enable.gapless.guarantee` | `true`，强制 | 消息被永久拒绝时整个生产者失败，由 Relay 重发 |
| `linger.ms` | `0`，强制 | 合并由 Relay 完成 |
| `socket.timeout.ms` | 默认 `5000` | broker 卡死但连接未断时，要等请求超时才会改发给新 Leader |
| `reconnect.backoff.max.ms` | 默认 `1000` | broker 恢复后尽快重连 |
| `compression.type` | 默认 `lz4` | 减少网络和磁盘用量 |

`check_topic` 不在启动时自动执行，否则 MQ 中断期间节点无法重启。不使用事务，切主后的重复由消费者去除。

### 行情

MQ 只接收四种回报：`OrderAccepted`、`OrderRejected`、`TradeExecuted` 和 `OrderCanceled`。盘口变化不进 MQ，由 Leader 以外的节点通过 gRPC 提供，协议见 [market_data.proto](./crates/match-raft/proto/market_data.proto)。`serve_market_data` 使用单独的端口，不与 Raft 共用。

| 方式 | 接口 | 内容 |
|---|---|---|
| 推送增量 | `Subscribe` | 公开成交，以及变化的价位现在的总量和笔数，笔数为 0 时删除该价位 |
| 拉取全量 | `GetDepth` | 全部价位，以及已包含的最后一个行情编号 `seq` |

- **单独编号**　每个合约的行情从 1 起连续编号，与回报的 `seq` 无关。所有副本都计数，并写入快照和状态哈希，所以重启后接着编号，各节点的编号相同，换节点也能接上。
- **对齐**　客户端先订阅，再拉全量，丢弃编号不大于 `seq` 的增量，从 `seq + 1` 接着更新。同一个订阅内编号连续，换节点后跳号就重新拉取。
- **中断**　增量不保留，也不重发。节点安装快照、当选 Leader 或关闭时，订阅以 `ABORTED` 结束，客户端重新订阅并拉取全量。节点与 Leader 失联时订阅不会结束，只是没有新行情，需要监控节点的落后量。
- **慢客户端**　积压达到 `subscriber_backlog` 条（默认 65,536）就结束它的订阅，不影响撮合和其他订阅。
- **不占用 Leader**　Leader 对两个接口都返回 `UNAVAILABLE`，客户端改连其他节点。
- **接入限制**　连接为明文，没有身份认证，只供内网服务使用。全量超过约 20 万档时，客户端要调大默认 4 MB 的接收上限。用户订阅、合并推送和截取档位由行情盘口服务负责。

用途由部署配置指定，引擎不选主。

| 用途 | 节点 |
|---|---|
| 内部做市商 | 专用的 Market Data Learner，或任意 Follower。专用的不会因切主中断，也不与其他行情共用 |
| 行情盘口服务 | 任意 Follower，断开后换另一个 |
| 快照 | 一个专用的 Snapshot Learner，投票节点不构建快照 |

Learner 用单独的进程运行，可以与投票节点同机，所以最少三台机器。不要向 Snapshot Learner 订阅行情，百万挂单时它每次打快照都会让推送停顿约 0.1 秒。

同一进程内也可以用 `MarketDataSink` 回调接收增量，只在 Market Data Learner 上生效。它持有状态机的锁，不能阻塞，也不能调用 `depth`。

### 切主

- 所有投票节点在日志提交后立即撮合，不等 MQ 确认。MQ 只决定回报何时送达，不影响撮合结果。
- 新 Leader 在任期开始时补发 `pending` 中的回报，不重新撮合，耗时只取决于未确认的数量。
- 旧 Leader 卸任时不回退订单簿，因为它只执行已提交的日志。
- 消息带有发送者任期，旧 Relay 看到更高任期后停止发送。网络分区或确认丢失仍可能造成重发。
- 启动回放和安装快照都不投递，当选后才补发。

### 节点间传输

节点间使用 gRPC，协议见 [raft_transport.proto](./crates/match-raft/proto/raft_transport.proto)。载荷是 MessagePack 编码的 Raft 消息，随 Raft 类型变化。日志复制、心跳和快照各用一条连接，由所有组共用。

| 情况 | 处理 |
|---|---|
| 调用超时或取消 | 只重置这次请求的流。对端可能已经处理 |
| 连接断开 | 未完成的请求返回错误，之后自动重连 |
| 网络静默中断 | 每 1 秒发送 PING，3 秒无应答就重连 |
| 快照损坏或不完整 | 接收端先核对 SHA-256 再安装，失败后从头重传 |

单条消息上限 256 MiB，快照上限 8 GiB。携带日志的请求约每 65,536 条指令分一次，超时固定为 5 秒，不随心跳间隔缩短，否则落后的节点会反复超时，永远追不上。`install_snapshot_timeout_ms` 默认 5,000 ms，覆盖传输、解码、重建和落盘，挂单越多越需要调大。连接为明文，没有身份认证，只能部署在隔离的内网。

### 性能取舍

项目处于早期，先用 gRPC 把功能和恢复做正确，暂不追求 Aeron 一类的极致延迟。

| 环节 | 现在 | 以后可以换成 |
|---|---|---|
| 跨机传输 | gRPC，走内核 TCP，每条消息都要编解码 | Aeron UDP，配合免解码的 SBE 格式 |
| 同机进程间 | 同样走 gRPC 回环 | Aeron IPC，通过共享内存零拷贝 |
| 落盘 | 每批先同步到磁盘，再确认 | 只写页缓存、靠多副本兜底。这是 Aeron Cluster 的默认做法，多数节点同时断电会丢数据 |
| 线程 | tokio 多线程调度 | 绑核并忙等 |

单机压测中提交到回包约 1.4 ms，其中一次 WAL 同步约 0.8 ms，gRPC 推送一跳只有约 15 µs，所以应先优化落盘，再换传输。传输只在 `network.rs` 和 `market_data.rs` 中实现，更换时不影响订单簿、日志和恢复。

## 2. 存储与恢复

每个组独占目录 `node-<node_id>-market-<group_id>`。

| 文件 | 内容 |
|---|---|
| `group.meta` | 节点、组、角色和配置摘要。与 WAL 不符或缺失时拒绝启动 |
| `wal/` | `raft-log` 的分段顺序日志，清理时整段回收 |
| `snapshot.bin` | 最近一份快照。写临时文件，刷盘，原子替换，再同步目录 |

`shutdown()` 等待所有 WAL 读写结束，返回后可以立即重开原目录。

### 快照

设快照覆盖到日志 S，其中的确认水位为 W。它包含执行到 S 的全部订单簿、区间 `(W, S]` 内未确认的回报，以及截至 S 的日志标识和成员配置。

构建百万挂单的快照要持锁 0.1 秒以上，所以只由 **Snapshot Learner** 构建，不影响 Leader。它每秒检查一次，有新日志且满足任一条件就构建。

| `SnapshotSchedule` | 默认值 | 依据 |
|---|---|---|
| `wal_bytes` | 128 MiB | 重放约需 1 秒 |
| `max_interval` | 5 分钟 | 限制低流量组的重放长度 |

重启时重放位置超过本地快照，也会立即构建一次。设 `snapshot_schedule = None` 可关闭自动构建。

**格式**　`MATCH-SNAPSHOT-5`、元数据、zstd 正文和末尾的 SHA-256，落盘、S3 和节点间传输使用同一份字节。挂单按价位和 FIFO 排列，每 1,024 笔把 56 字节定长记录按字节列重排，百万挂单从 58 MB 减到 12 MB。

**先验证，再发布**　Learner 用恢复时的解码器重读将要落盘的字节，确认组和规则一致、`W <= S`、未确认回报的索引和序号连续、每笔挂单合法且买卖盘不交叉，并与冻结的状态逐字段相等。任何一项失败，该 Learner 上的组就停止，已发布的快照不变。

### S3

每组一个对象 `<prefix>/market-<group_id>.snapshot`，元数据 `log-index` 记录 S。每个集群使用独立前缀，重建集群时换新前缀。`bootstrap_group` 会生成随机的集群标识，写进成员配置和 WAL，节点据此拒绝其他集群的快照。

1. Learner 先落盘，再由后台任务上传，失败时持续重试。重启后会重新发布本地快照。
2. 上传按 ETag 条件覆盖，对象已有更新的快照时跳过并记录警告，迟到的上传不能覆盖更新的恢复点。
3. 投票节点每 5 秒检查一次。快照比本地恢复点新、本地已应用到 S，并且校验和、配置摘要、日志标识和成员配置都一致时才采用，落盘后才清理 WAL。

首次发布前对象不存在，缺少 `s3:ListBucket` 时 S3 返回 403 而不是 404，会被当作错误持续重试。

### 重启与安装

| 本地状态 | 行为 |
|---|---|
| 快照完好，且覆盖已清理的日志 | 直接使用，不需要 S3 |
| 没有快照，WAL 完整 | 从 WAL 重放 |
| 日志已清理，快照丢失、损坏或过旧 | 从 S3 取最新快照，再重放 WAL |
| 同上，但 S3 不可用，或快照来自其他集群、与 WAL 不匹配、比本地已提交的日志新 | 拒绝启动，需从健康副本重新同步 |

落后节点缺少已清理的日志时，由 Leader 转发手中的快照，不需要 Learner 在线。

## 3. 订单簿

`OrderBook` 由预分配的 64 字节订单槽、两侧的 `BTreeMap<Price, PriceLevel>`、订单号索引、近期订单号和每用户挂单计数组成。

- 价格是 `i64`，数量是 `u64`，同档总量和名义额用 `u128`。
- 同价位订单用槽位下标组成双向链表，队尾挂单，队头成交，撤单 O(1) 摘除。
- 近期订单号按分钟存入 Roaring 位图，快照与它共享只读的桶。
- 用户挂单计数不进快照和状态哈希，恢复时从挂单重建。

每条指令返回 `RaftResponse`，包含 `rejection`、`trades_executed` 和 `last_seq`。业务拒绝也会产生有序回报，入口拒绝发生在复制之前，没有回报。

### 交易规则

**市价单**按带保护价的 IOC 执行。买单保护价 `ask1 × (10000 + bps) / 10000` 向下对齐 tick，卖单 `bid1 × (10000 − bps) / 10000` 向上对齐，与 `price_limit` 取更严格的一个。参考价只计算一次，对侧为空则拒绝。

**自成交**固定撤掉自己的挂单，按 `user_id` 判断。吃单数量不变，继续撮合下一笔，撤单原因为 `SelfTradePrevention`。

**FOK 预检**只检查限价内的前 `max_fok_makers` 笔挂单，默认 1,000。自己的挂单占名额但不计可成交量。N 笔内凑不足且后面还有挂单时返回 `MakerLimitExceeded`，否则返回 `FokInsufficientLiquidity`。

**每用户挂单数** `max_open_orders_per_user` 默认 500，买卖两侧合计，完全成交或撤单后释放。满额用户仍可吃单，没有成交的 GTC 和 PostOnly 被拒绝，部分成交的 GTC 撤销余量，原因都是 `OpenOrderLimitExceeded`。

其他规则有 `tick_size`、`qty_step`、`min_qty`、`max_limit_qty`、`max_market_qty`、`min_notional` 和 `max_slippage_bps`。默认值很宽松，接入时应按合约设置。

### 订单时间与去重

柜台提供可信的时间戳，并保证 `order_id` 在合约内唯一。重试必须原样保留所有参数。

| 情况 | 结果 |
|---|---|
| 时间戳比接单节点快 5 秒以上 | 入队前返回 `FutureTimestamp`，WAL 重放不检查 |
| 时间戳比该合约最新分钟早 10 分钟以上 | `StaleOrder` |
| 订单号仍在簿上，或在窗口内出现过 | `DuplicateOrderId` |

窗口是当前分钟加前 10 个分钟，由该合约的订单时间推进。订单号在其他业务校验之前登记，被业务拒绝的订单也会占用订单号。

**结果未知时**，重复、过期和入口拒绝都只说明这次尝试没有执行，不能说明原订单的状态。

1. 按 `(contract_id, order_id)` 核对回报流，至少核对到响应中的 `last_seq`，成交要检查 maker 和 taker 两侧。
2. 只有原委托仍有效，并且允许它现在首次执行，才原样重试。
3. 不要自动更换时间戳或订单号，换号后的订单可能立即成交。

位图大小取决于订单号分布。100 万笔 IOC 中，连续号约占 0.23 MB，毫秒时间左移 22 位的雪花号约 43 MB，随机 64 位号约 254 MB。

## 4. 观测

`node.telemetry.snapshot()` 返回每组的直方图和计数器，压测报告使用同一份数据。各阶段会重叠，P99 不能相加。

| 字段 | 范围 |
|---|---|
| `contract_submit_ns` | 每个合约从提交到回包 |
| `queue_wait_ns`、`raft_write_ns` | 每轮首条指令的排队时间，以及写入到处理完回包 |
| `replication_rpc_ns`、`wal_flush_ns` | 复制往返和 WAL 刷盘 |
| `commit_to_apply_ns`、`match_batch_ns` | Leader 从提交到开始撮合，以及一批的撮合耗时 |
| `relay_deliver_ns`、`watermark_rt_ns` | 投递确认和水位写入 |
| `snapshot_freeze_ns`、`snapshot_build_ns`、`snapshot_rpc_ns` | 持锁复制、完整构建和安装 |
| `downstream_backlog_bytes`、`downstream_session_failures`、`*_rejected`、`write_errors` | 积压、会话失败、入口拒绝和写入失败 |

线上应监控未确认字节数、水位落后量、WAL 增长、恢复点位置和磁盘余量。

## 5. 验证

仓库只有 E2E 用例，没有单元测试。每个节点都是真实的 OpenRaft、gRPC 和 WAL，下游、S3 和 Kafka 使用可注入故障的模拟服务。

| 用例 | 覆盖 |
|---|---|
| `cluster/books.rs` | 撮合规则表，在线、快照安装和重启后逐条核对回报 |
| `cluster/groups.rs`、`retries.rs`、`partial_commit.rs` | 共享组攒批、背压、配置冲突、重试，只复制了前缀就切主 |
| `cluster/relay.rs`、`election.rs` | 流水线与重发、积压上限，未确认成交跨两次切主，快照和 Follower 领先于停顿的 Leader |
| `cluster/chaos.rs` | 并发下单时随机断网、切主、重启和中断 MQ，再用单机订单簿逐条核对回报、回包和状态哈希 |
| `cluster/snapshot.rs`、`large_snapshot.rs`、`learners.rs`、`process.rs` | 调度、发布、损坏的快照、S3 中断、百万挂单安装、强制终止 Learner，漏掉行情后用全量盘口接上 |
| `cluster/market_data.rs` | 边下单边订阅和拉全量，各节点编号一致，安装快照、切主和关闭时结束订阅，换节点接着读，慢客户端 |
| `cluster/transport.rs` | 迟到的回复、断线、静默中断、损坏的快照流，慢速链路上的 Follower 分批追上 |
| `match-kafka/tests/kafka.rs` | broker 中断或卡死、消息被永久拒绝、隔离 Leader。模拟集群不检查幂等序号，另有默认跳过的真实集群用例 |

## 6. 代码结构

| 位置 | 职责 |
|---|---|
| `match-core` | 订单簿、指令、事件和状态哈希 |
| `match-raft` | 攒批、投递、状态机、WAL、快照、S3、节点间传输、行情接口和指标 |
| `match-events`、`match-kafka` | 回报的 Protobuf 编解码和 Kafka 适配器 |
| `match-bench` | `demo`、`bench` 和 E2E 用例 |
