# 设计文档

[English](./DESIGN.md) | 简体中文

运行方法见 [README](./README.zh-CN.md)，性能数据见[压测报告](./BENCHMARK.zh-CN.md)。

## 1. 架构

```mermaid
flowchart TB
    Client["外部柜台"] -->|按 contract_id 提交| L
    subgraph GROUP["一个 Raft 组"]
        L["Leader"] -->|复制日志| F["Voting Follower × 2"]
        L -.->|复制日志，不计入多数派| S["Snapshot Learner"]
        L -.->|复制日志，不计入多数派| M["Market Data Learner"]
    end
    L -->|按合约流水线投递| MQ[("Kafka / Redpanda")]
    M -->|gRPC 行情| MM["内部做市商"]
    F -->|gRPC 行情| MD["行情盘口服务"]
    S -->|发布快照| S3[("S3")]
    S3 -.->|下载并校验| L
    S3 -.-> F
```

- **外部柜台**　发放 `order_id`，管理鉴权、资金、持仓和 `reduce_only`。撮合只处理下单、撤单和投递，指令带有未知字段时直接拒绝。
- **复制**　日志只记录输入指令，所有副本在提交后按相同顺序撮合，结果必须完全相同。因此状态机不读本机时钟，不用浮点数，不遍历哈希表，不依赖运行时配置。
- **Raft 组**　承载一个或多个合约。同组合约共用队列、日志、水位和快照，订单簿、编号和订单号空间各自独立。
- **配置摘要**　由组号和交易规则算出，写进每条日志、每份快照和 `group.meta`，不匹配就停止。凡是会改变撮合结果的代码改动，都要提升 `GROUP_CONFIG_VERSION`。
- **成员检查**　`bootstrap_group` 和 `change_membership` 会核对对端的节点 ID、摘要和投票资格，底层 OpenRaft 句柄不检查。Learner 不能成为投票者。

### 攒批

每组一条有界队列。每轮取出积压的指令，按合约分桶，每个合约写一条日志。一轮不是跨合约的原子交易，切主后可能只保留前缀。

| `BatcherConfig` | 默认值 | 含义 |
|---|---:|---|
| `queue_capacity` | 8192 | 队列满时返回 `Busy` |
| `max_batch_size` | 4096 | 一轮最多取的指令数 |
| `max_batch_wait` | 0 | 额外的攒批等待 |
| `max_queue_wait` | 5 秒 | 新单排队超过此值返回 `QueueTimeout`，撤单不受限 |

### 投递

语义是**至少一次**，下游按 `(contract_id, seq)` 去重。每个副本都保留未确认的回报，只有 Leader 发送。

- **合并**　一条消息只含一个合约、`seq` 连续的回报，不超过 `max_record_bytes`，默认 900,000 字节。每个合约最多 5 条在途。
- **水位**　一条日志及其之前的回报全部确认后，水位才推进到它。每 16 批或每 10 ms 写一条 `AdvanceWatermark`，各副本据此释放回报。
- **重发**　任一消息失败就作废整个会话，从每个合约第一条未确认的消息重发，间隔从 1 ms 翻倍到 1 秒。
- **首条单发**　新会话先单独发送第一条，确认后才放开到 5 条。否则第一条被拒绝而后面的已经写入，下游就会缺号。
- **积压**　每组未确认的回报达到 `order_reject_bytes`（1 GiB）时，新单返回 `DownstreamLagging`，撤单照常。达到 `apply_stall_bytes`（2 GiB）时停止应用日志。

其他系统可以实现 `DownstreamSink`，须遵守三条约定：`send` 不阻塞；同一合约的消息按调用顺序写入；某条失败后，本会话之后的消息不得写入。格式见 [events.proto](./crates/match-events/proto/events.proto)。

**Kafka 适配器**　每个投票节点的每个组使用一个生产者，每个合约固定写入一个分区。

| 设置 | 值 | 原因 |
|---|---|---|
| `enable.idempotence`、`acks` | `true`、`all`，强制 | 客户端重试不重复、不乱序 |
| `message.timeout.ms` | `0`，强制 | 有限值会让超时的消息永久缺失，后面的却照常写入 |
| `enable.gapless.guarantee` | `true`，强制 | 消息被永久拒绝时整个生产者失败，由 Relay 重发 |
| `linger.ms` | `0`，强制 | 合并由 Relay 完成 |
| `socket.timeout.ms` | 默认 `5000` | broker 卡死时，要等请求超时才会改发给新 Leader |

### 行情

盘口变化不进 MQ，由 Leader 以外的节点通过 gRPC 提供，用 `serve_market_data` 开单独的端口，协议见 [market_data.proto](./crates/match-raft/proto/market_data.proto)。

| 接口 | 内容 |
|---|---|
| `Subscribe` 推送增量 | 公开成交，以及变化的价位现在的总量和笔数，笔数为 0 时删除该价位 |
| `GetDepth` 拉取全量 | 全部价位，以及已包含的最后一个行情编号 `seq` |
| `SubscribeFills` 推送成交 | 含双方订单号和 `user_id` 的成交，编号与 MQ 回报的 `seq` 相同。带 `user_id` 时只推该用户的成交，不带时推全部 |

- **行情编号**　每个合约从 1 起连续编号，与回报的 `seq` 无关。各节点编号相同，重启和换节点后都能接上。
- **对齐**　先订阅，再拉全量，丢弃编号不大于 `seq` 的增量。跳号就重新拉取。
- **中断**　增量不重发。节点安装快照、当选 Leader、关闭，或客户端积压达到 `subscriber_backlog` 条（65,536）时，订阅以 `ABORTED` 结束，客户端重做对齐。节点与 Leader 失联时订阅不会结束，需要监控落后量。
- **成交补漏**　`SubscribeFills` 不等 MQ 确认，先返回起始编号 `last_seq`，之后的成交全部推送。断开期间的成交，即上次收到的编号之后到新的 `last_seq` 为止，从 MQ 回报中补上。
- **成交不公开**　接口没有鉴权，`user_id` 只用来过滤。成交含双方身份，只供内部使用，不能转给散户。
- **不占用 Leader**　Leader 对三个接口都返回 `UNAVAILABLE`。

用途由部署配置指定，引擎不选主。Learner 用单独的进程运行，可以与投票节点同机，所以最少三台机器。

| 用途 | 节点 |
|---|---|
| 内部做市商 | 专用的 Market Data Learner（不会因切主中断），或任意 Follower |
| 行情盘口服务 | 任意 Follower，断开后换另一个 |
| 快照 | 一个专用的 Snapshot Learner。不要向它订阅行情，百万挂单时每次打快照会停顿约 0.1 秒 |

### 切主

- 日志提交后立即撮合，不等 MQ 确认，所以旧 Leader 卸任时不需要回退订单簿。
- 新 Leader 补发未确认的回报，不重新撮合，耗时只取决于未确认的数量。
- 旧 Relay 看到更高任期后停止发送。网络分区或确认丢失仍可能造成重发。

### 节点间传输

使用 gRPC，日志复制、心跳和快照各用一条连接，由所有组共用，协议见 [raft_transport.proto](./crates/match-raft/proto/raft_transport.proto)。所有端口都是明文，没有身份认证，只能部署在隔离的内网。

- 每 1 秒发送 PING，3 秒无应答就重连。
- 携带日志的请求约每 65,536 条指令分一次，超时固定为 5 秒，否则落后的节点会反复超时，永远追不上。
- 快照先核对 SHA-256 再安装，失败后从头重传。`install_snapshot_timeout_ms` 默认 5,000 ms，挂单越多越需要调大。

### 性能取舍

项目处于早期，先用 gRPC 把功能和恢复做正确，暂不追求 Aeron 一类的极致延迟。单机提交到回包约 1.4 ms，其中 WAL 同步约 0.8 ms，gRPC 一跳只有约 15 µs，所以应先优化落盘，再考虑 Aeron UDP、共享内存和绑核。传输只在 `network.rs` 和 `market_data.rs` 中实现，更换时不影响其他部分。

## 2. 存储与恢复

每个组独占目录 `node-<node_id>-market-<group_id>`，内有 `group.meta`（节点、角色和配置摘要）、`wal/` 和 `snapshot.bin`。

### 快照

快照包含执行到日志 S 的全部订单簿和未确认的回报。百万挂单要持锁 0.1 秒以上，所以只由 **Snapshot Learner** 构建，不影响 Leader。WAL 新增 128 MiB 或距上次 5 分钟时构建一次，由 `SnapshotSchedule` 设置。

1. Learner 用恢复时的解码器重读字节，与冻结的状态逐字段相等才落盘，否则停止该组，已发布的快照不变。
2. 后台上传到 S3 的 `<prefix>/market-<group_id>.snapshot`，失败时持续重试。上传按 ETag 条件覆盖，迟到的旧快照不能覆盖新的。
3. 投票节点每 5 秒检查一次，快照比本地新，并且校验和、摘要、日志标识和成员配置都一致时才采用，落盘后才清理 WAL。

每个集群使用独立的 S3 前缀，节点会拒绝其他集群的快照。缺少 `s3:ListBucket` 时，首次发布前 S3 返回 403 而不是 404，会被当作错误持续重试。

### 重启

| 本地状态 | 行为 |
|---|---|
| 快照完好，且覆盖已清理的日志 | 直接使用，不需要 S3 |
| 没有快照，WAL 完整 | 从 WAL 重放 |
| 日志已清理，快照丢失、损坏或过旧 | 从 S3 取最新快照，再重放 WAL |
| 同上，但 S3 不可用或快照与 WAL 不匹配 | 拒绝启动，需从健康副本重新同步 |

运行中的节点落后到日志已清理时，由 Leader 转发手中的快照，不需要 Learner 在线。

## 3. 订单簿

价格是 `i64`，数量是 `u64`，中间值用 `u128`。同价位按 FIFO 成交，撤单 O(1)。

- **市价单**　按带保护价的 IOC 执行。买单保护价 `ask1 × (10000 + bps) / 10000` 向下对齐 tick，卖单 `bid1 × (10000 − bps) / 10000` 向上对齐，与 `price_limit` 取更严格的一个。对侧为空则拒绝。
- **自成交**　撤掉自己的挂单，吃单继续撮合，按 `user_id` 判断。
- **FOK**　只检查限价内的前 `max_fok_makers` 笔挂单（1,000），自己的挂单占名额但不计可成交量。名额内凑不足且后面还有挂单时返回 `MakerLimitExceeded`。
- **每用户挂单数**　`max_open_orders_per_user` 默认 500，两侧合计，可用 `max_open_orders_by_user` 给做市商等用户单独设置。它们属于交易规则，建组后不能修改。满额用户仍可吃单，但不能再挂单，部分成交的 GTC 撤销余量。
- **其他规则**　见 `ContractRules`，默认值很宽松，接入时应按合约设置。

### 订单时间与去重

柜台提供可信的时间戳，并保证 `order_id` 在合约内唯一。重试必须原样保留所有参数。

| 情况 | 结果 |
|---|---|
| 时间戳比接单节点快 5 秒以上 | 入队前返回 `FutureTimestamp` |
| 时间戳比该合约最新分钟早 10 分钟以上 | `StaleOrder` |
| 订单号仍在簿上，或在最近 10 分钟内出现过 | `DuplicateOrderId`，被业务拒绝的订单也占用订单号 |

**结果未知时**，这些拒绝只说明这次尝试没有执行，不能说明原订单的状态。先按 `(contract_id, order_id)` 核对回报流，至少核对到响应中的 `last_seq`。原委托仍然需要、并且允许现在首次执行时，才原样重试，不要更换时间戳或订单号。

位图大小取决于订单号分布。100 万笔 IOC 中，连续号约占 0.23 MB，雪花号约 43 MB，随机 64 位号约 254 MB。

## 4. 观测

`group.metrics.snapshot()` 返回每组的直方图和计数器，字段见 [metrics.rs](./crates/match-raft/src/metrics.rs)，以 `_ns` 结尾的单位为纳秒。各阶段会重叠，P99 不能相加。线上应监控未确认字节数、水位落后量、WAL 增长、恢复点位置和磁盘余量。
