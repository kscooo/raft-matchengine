# Rust + OpenRaft 高性能撮合引擎技术设计方案

本文档描述 `raft-matchengine` 的完整技术设计，基于 **Rust + OpenRaft (`0.10`) + Multi-Raft 合约分片 + 内存 BTree 订单簿**，覆盖架构拓扑、共识与防漏发语义、核心数据结构、Rust 内存与缓存最佳实践、全链路性能埋点体系以及三方库选型。

---

## 1. 架构总览与核心边界

### 1.1 撮合、接入与账户的职责

- 外部柜台负责发放 `order_id`、保存 `client_order_id` 幂等映射、校验 `reduce_only`，并管理鉴权、资金、保证金、持仓与清算。
- 撮合状态机处理下单、撤单和投递水位，按合约维护订单簿和近期订单号，产出单调递增的成交回报与盘口增量。状态机、Raft 日志和快照均不保存持仓或客户端号映射。
- **请求共识（Deterministic Command Log）**
  - 每个 Raft Group 内按日志顺序执行，业务日志只持久化**输入指令**（`PlaceLimit` / `PlaceMarket` / `CancelOrder` / `AdvanceWatermark`）。
  - **确定性要求**　从同一订单簿开始，按相同顺序执行到同一业务批次，各副本必须得到相同的订单簿、事件内容和序号。比较哈希时应对齐订单簿执行位置。
    1. **状态机禁止读取本机时钟**。柜台生成 Unix 纳秒时间戳，接单节点在入队前检查超前上限，Leader 将通过检查的原值写入 Raft。所有副本执行和恢复只使用日志里的时间；
    2. **禁止浮点数运算**（价格、数量全采用固定精度整型定点数，金额与滑点计算中间值使用 `u128`）；
    3. **禁止遍历哈希表**（哈希索引仅用于按 `OrderId` 做 $O(1)$ 点查，一切遍历、撮合与快照导出仅走有序 `BTreeMap` 与 FIFO 链表）；
    4. **禁止受外部运行时配置漂移影响**（如市价单滑点保护比例 `slippage_bps` 直接固化在指令内，由撮合瞬间确定性盘口计算保护价）。

### 1.2 整体拓扑：Multi-Raft 合约分片与四类角色

一个合约币对在一个集群内只归属一个 Raft Group。每个组可以承载一个或多个合约。业务路由使用 `contract_id`，共识、选举、WAL、快照和确认水位使用 `group_id`。两者都用 `u32` 表示。单合约快捷配置让二者取相同数值。

例如，组 42 承载合约 7 和 8。两份订单簿可以同时有订单 777，两个合约都从事件 1 开始。即使买卖价格交叉也不会跨合约成交。两者共用一个有界队列和一个攒批任务。每次组提交可包含多条日志，每条业务日志只含一个合约。组 42 的一次选举、一次快照和一条确认水位同时覆盖两个合约。需要隔离投递延迟或选举影响时，把合约分配到不同组。

```rust
let contracts = BTreeMap::from([
    (7, ContractRules::default()),
    (8, ContractRules { tick_size: 5, ..Default::default() }),
]);
let opts = GroupOptions::for_contracts(42, role, storage, contracts);
node.add_contract_group(opts, downstream, market_data).await?;
node.bootstrap_group(42, voters, learners).await?;
let outcome = node.submit(7, command).await?;
let depth = node.group_for(7).unwrap().state_machine.depth_for(7, 10).await;
```

每个节点先创建组，只在初始化集群时发起一次 `bootstrap_group`。同一节点拒绝重复组、重复合约、空组和不合法的规则。投票节点必须显式配置投递端，未配置时拒绝建组。压测使用显式的 `NoopDownstream`。初始化时逐个核对节点 ID、组配置摘要和投票资格。成员变更时检查新增投票节点。两个专职 Learner 均关闭自动竞选，不能通过管理接口成为投票者。安装快照、应用成员日志时也检查本机角色。底层 OpenRaft 句柄供内部使用，管理端需要走带校验的入口。

组配置摘要覆盖格式版本、组 ID 和按合约 ID 排序的交易规则。所有业务批次和快照都携带摘要，副本遇到不匹配时停止恢复或执行。当前按静态配置建组，在线迁组和规则热更新另需带切换位置的迁移方案。

凡是可能让同一组指令产生不同回报、序号或订单簿状态的改动，都必须提升 `GROUP_CONFIG_VERSION`。版本 5 的 `ContractRules` 包含自成交策略 `stp_mode`、FOK 预检上限 `max_fok_makers` 和单用户挂单上限 `max_open_orders_per_user`。三者都写入快照、组配置摘要和订单簿状态哈希。`MatchCommand` 布局和 S3 清单版本保持不变。打开 WAL 前会校验 `group.meta`，旧版本的目录、批次和快照均不能直接复用。保留原始数据，按下文的升级要求离线迁移和核对。不得通过修改目录标记来强行重放。

#### 组内攒批与部分提交

热门合约可以独占组，低频合约可以共用组。每个组按自己的 `BatcherConfig` 限制队列容量、每批指令总数和额外等待时间，默认分别为 8192、128 和 0。合约句柄把合约 ID、指令和独立回包通道一起送入同一队列。队列满时仅当前请求返回 `Busy`。等待时间为 0 时直接取现有积压。上一轮写入还在进行时，新指令仍会排队。

以 BTC、ETH、SOL 三个币对为例，BTC 独占组 10，ETH 和 SOL 共享组 42。两个组各有一条队列，分别推进共识。组 42 这一轮取到 ETH①、SOL①、ETH②，先按合约首次出现的次序分桶，再调用一次 [OpenRaft client_write_many](https://docs.rs/openraft/latest/openraft/raft/struct.Raft.html#method.client_write_many) 提交两条日志。每条业务日志有独立的 `contract_id`、组配置摘要和追踪 ID。

| 步骤 | 以前按币对分别攒批 | 现在按组统一攒批 |
|---|---|---|
| 等待提交 | ETH 和 SOL 各自排队 | 同组请求共用队列和总批量上限 |
| 交给 Raft | ETH 与 SOL 各自发起写入 | 组 42 一次提交两条业务日志 |
| 执行与回复 | 各币对分别撮合 | 仍按币对分别撮合，每个调用方收到对应指令的结果 |

```mermaid
flowchart LR
    A["BTC①"] --> Q1["组 10 队列"]
    Q1 --> W1["组 10 提交一次"]
    W1 --> B1["BTC 订单簿"]
    E["ETH①、SOL①、ETH②"] --> Q2["组 42 队列"]
    Q2 --> W2["一次 client_write_many"]
    W2 --> L["日志 i · ETH①、ETH②"]
    W2 --> R["日志 i+1 · SOL①"]
    L --> B2["ETH 订单簿"]
    R --> B3["SOL 订单簿"]
```

图中的 ETH 对应合约 7，SOL 对应合约 8。ETH① 在 ETH② 之前执行。不同币对之间没有全局先后承诺，也不会互相成交。批量上限 128 表示一轮最多取 128 条指令。如果这批涉及 4 个币对，会生成 4 条业务日志。只有一个币对时也走同一条路径，只生成 1 条业务日志。

同一轮入选的日志索引连续，但提交与回包逐条完成。若切主时新主只收到第一条，它可以提交第一条并覆盖第二条。每条成功响应都校验日志索引和结果数量，校验通过后按该合约的指令顺序分发。单条失败只影响该条。未收到结果就中断时，对尚未完成的调用返回错误，已有成功结果保留。取消等待只丢弃本调用的回包，已入队的指令仍可执行。结果未知时，柜台先按合约和订单号核对回报。只有原委托仍有效且允许首次执行时，才按 3.6 节原样重试。不能把一轮当作跨合约原子交易，也不能假设一次提交只会产生一次刷盘或一条网络消息。

Relay 仍逐条按组日志顺序投递。第一条投递失败时持续原位重试，第二条不能越过它推进水位。快照保存已确认的各合约订单簿和带日志索引的未确认输入，切主后按日志顺序重放。

```mermaid
flowchart TB
    Client["外部柜台<br/>发号、客户幂等、只减仓校验"] -->|"① 按 contract_id 路由<br/>组内攒批提交"| L

    subgraph GROUP["Raft Group 42（合约 7 和 8）"]
        L["Leader（Voter）<br/>攒批 → Raft 共识 → 提交即撮合"]
        F1["Voting Follower 1（Voter）<br/>高可用热备：按 confirmed_watermark 延迟推进"]
        F2["Voting Follower 2（Voter）<br/>高可用热备：按 confirmed_watermark 延迟推进"]
        LN_S["Snapshot Learner（不投票）<br/>按确认水位撮合，定期生成恢复快照"]
        LN_M["MarketData Learner（不投票）<br/>提交即撮合，回调输出公有盘口/成交"]
        RL["异步 Relay<br/>顺序投递，失败时重试队头"]

        L -->|"② 流式复制 Raft 日志（分段顺序 WAL）"| F1
        L -->|"② 流式复制 Raft 日志"| F2
        L -.->|"缺失日志已清理时转发 Learner 快照"| F2
        L -->|"② 直推日志（不计入 Quorum）"| LN_S
        L -->|"② 直推日志（不计入 Quorum）"| LN_M
        L -->|"③ 有界队列"| RL
        RL -.->|"⑤ 下游确认后，按批/定时回写<br/>AdvanceWatermark(confirmed_idx)"| L
    end

    RL -->|"④ 批量投递成交回报 / 盘口增量"| MQ[("下游通道 / MQ")]
    LN_S -->|"异步 PUT 快照正文，成功后条件更新 latest.json"| SNAP[("S3<br/>按集群和组隔离")]
    SNAP -.->|"后台下载并校验，实时订单簿保持不变"| L
    SNAP -.->|"校验日志位置，保存本地恢复点"| F1
    SNAP -.->|"校验日志位置，保存本地恢复点"| F2
    SNAP -.->|"复用恢复点"| LN_M
    LN_M -->|"MarketDataSink 回调（无 MQ 零跳）"| MM["做市商 / 行情消费端"]
```

### 1.3 确认水位与顺序投递

每个 Raft Group 独立维护三个进度，单位均为 Raft 日志索引。一个业务批次可以生成多个事件，事件序号 `seq` 在各自合约内递增。

| 进度 | 含义 |
|---|---|
| `last_applied_log` | 已处理的最后一条已提交日志，包含业务批次、水位、成员变更和空日志 |
| `book_applied_index` | 已实际执行到当前订单簿的最后一个业务批次 |
| `confirmed_watermark` | 已通过 Raft 应用的下游确认位置。到此为止，所有应投递的业务批次都已得到整批 MQ 确认 |

Leader 执行已提交的业务批次，将事件按日志顺序送入有界通道。每组只有一条顺序投递队列。组内其他合约不可越过失败批次。同步 MQ 调用通过 `spawn_blocking` 在阻塞线程池执行，Raft 心跳和写回任务可以继续运行。只有 `DownstreamSink::deliver` 返回 `true` 才能取下一批。失败或确认结果不明时，保留原批次和原序号，从 1 ms 开始指数退避，最长间隔 100 ms，持续重试。即使之后没有新订单，也会继续重试。

Relay 按已成功投递的**连续业务前缀**回写 `AdvanceWatermark(confirmed_log_index)`。日志中可夹杂控制记录，无需相邻业务索引相差 1。默认每 16 批或每 10 ms 尝试合并回写。投递和回写并发推进，等待水位提交时仍能消费通道，后续批次退避重试时也能回写此前的成功位置。MQ 适配器要为单次同步调用设置超时并在超时时返回 `false`。Raft 写入失败会再次尝试，只有已应用的水位才允许释放未确认输入。重复或较小的水位不会回退进度。

### 1.4 各角色如何执行与恢复

| 角色 | 收到已提交的业务批次 | 收到水位 | 快照职责 |
|---|---|---|---|
| Leader | 立即撮合并交给 Relay，保留未确认输入 | 仅释放已确认输入，无须再次撮合 | 从 S3 复用快照，按需转发给落后节点 |
| Voting Follower | 在 `pending` 中按序暂存 | 静默执行已确认部分 | 从 S3 复用快照，缺日志时由 Raft 安装 |
| Snapshot Learner | 与 Voting Follower 相同 | 与 Voting Follower 相同 | 负责遍历订单簿、序列化和上传 S3 |
| MarketData Learner | 立即撮合并输出公开行情 | 记录水位 | 安装后静默执行快照中的 `pending`，避免重复推送历史行情 |

**Leader 每个合约只维护一份实时订单簿。** 水位落后时，Leader 在 `pending` 中保留原始业务输入。收到新快照时，后台任务保存快照的原始字节和元数据，实时簿、事件序号和 Relay 均保持原状。Leader 不遍历订单簿生成恢复快照。

Snapshot Learner 默认每 500 条日志生成一次快照。设快照元数据中的 `last_log_id.index` 为 S，快照内的 `confirmed_watermark` 为 W。恢复所需的内容包括以下三部分。

- 执行到 W 的全部合约订单簿，包含各自的交易规则、近期订单号和下一事件序号，满足 `book_applied_index == W <= S`。
- 区间 `(W, S]` 内的所有业务批次，按原始日志索引递增存入 `pending`。其间的控制日志无需撮合。
- 截至 S 的完整 Raft 日志标识和成员配置。复用时原样保留，不能用接收节点更新的执行位置替换 S。

**复用与安装的区别**　已追平的节点将快照登记为本地恢复点。落后节点若缺少已清理的日志，由当前 Leader 通过 OpenRaft 转发已保存的 Learner 快照。接收节点安装后，从 S 的下一条日志开始追赶。Leader 和落后节点都无需在线请求 Learner 重新生成快照。

### 1.5 失败重试、快照追赶与切主

下图假设已确认到业务批次 #98。#99 的确认写在控制日志 #101 中，#100 仍需补发。

```mermaid
sequenceDiagram
    participant L as Leader
    participant R as Relay
    participant MQ as 下游 MQ
    participant S as Snapshot Learner
    participant B as S3
    participant F as 落后的 Voting Follower
    L->>L: 提交并撮合 #99 和 #100，保留两批输入
    L->>S: 复制业务日志 #99 和 #100
    S->>S: 暂存两批，订单簿停在 #98
    L->>R: 交付两批事件
    R->>MQ: 投递 #99
    MQ-->>R: 确认 #99
    R->>L: 提交 AdvanceWatermark(99)
    L->>S: 复制控制日志 #101
    S->>S: 静默执行 #99，保留 #100
    loop #100 未确认且仍为本任期 Leader
        R->>MQ: 用原序号重试 #100
        MQ-->>R: 投递失败或确认超时
    end
    S->>S: 反序列化最终字节，校验订单簿、水位和 pending，成功后落盘
    S->>B: PUT 快照 S=101，W=99，pending 含 #100
    B-->>S: 正文写入成功
    S->>B: 条件更新 latest.json，标明 learner_verified
    L->>B: 后台读取清单并下载快照
    L->>L: 核对清单、摘要与本地日志，落盘并登记，实时簿仍在 #100
    Note over L,B: 此后即使 Learner 和 S3 离线也可转发
    L->>F: 缺失日志已清理，转发同一份快照
    F->>F: 安装至日志 #101，订单簿在 #99，保留 #100
    Note over L,F: 旧主宕机，F 当选
    F->>F: 应用新任期首条空日志，重放 #100
    F->>MQ: 新 Relay 先补发 #100，再发送后续事件
    MQ-->>F: 确认 #100
    F->>F: 提交 AdvanceWatermark(100)
    F->>S: Learner 恢复后补齐日志
    S->>S: 静默执行 #100，清除对应输入
```

- 新主每个任期只重放一次未确认输入，无需等待新订单。重放后仍保留输入，直到对应水位提交并应用。确认前再次切主仍可重放。
- 旧主应用新任期日志时，若实时簿领先本地确认水位 C，先用最近快照还原订单簿，再静默执行快照中已确认的输入和 `(S, C]` 的本地业务日志。没有快照时从完整日志开始。重建到 C 后保留 C 以后的输入，缺失必要日志时停止恢复。该开销只在需要回退的任期切换时发生，耗时受最近快照之后的日志长度影响。
- 发送批次携带当前发送者任期。旧 Relay 观察到更高任期后停止旧任期重试，水位写入还会校验 Leader 身份和任期。网络分区期间旧主可能尚未获知新任期，MQ 已接收但确认丢失也可能导致重发。下游需按 `(contract_id, seq)` 持久幂等处理，语义为至少一次投递。
- 控制日志只推进确认状态，不产生新的下游事件。安装快照和启动回放不向 MQ 补发，只有当选后才启动对应任期的补发。

---

### 1.6 TCP 超时与回复匹配

同一源节点和目标节点之间，日志复制、心跳和整份快照各用一条按需建立的 TCP 连接。通过 OpenRaft 的 `new_heartbeat_client` 和 `new_snapshot_client` 选择连接。每条连接最多同时等待 128 个请求，帧上限为 256 MiB。多个组可以复用同一条复制连接。独立读写任务负责完整帧，调用方取消仅撤销等待登记，断线时所有未完成请求返回错误，下一次请求重连。

```mermaid
sequenceDiagram
    participant A as 组 7
    participant B as 组 8
    participant C as TCP 连接
    participant P as 对端
    A->>C: 请求 101
    C->>P: 101，组 7
    B->>C: 请求 102
    C->>P: 102，组 8
    A-->>C: 请求 101 超时，移除登记
    P-->>C: 迟到回复 101，组 7
    Note over C: 无等待者，丢弃 101
    P-->>C: 回复 102，组 8
    C-->>B: 仅唤醒等待 102 的调用
```

旧连接按读到的先后顺序分配响应，超时后可能把 101 的回复当成 102 的结果。同一组连续发两个请求也会遇到这个问题。现在按连接内唯一的 `request_id` 寻址，再校验组号和响应类型。请求 102 可以先完成。请求号只负责本次网络往返，业务重试仍须携带原订单号。

## 2. 共识层与 WAL 复用策略

基于 `openraft = "0.10.2"` 与 `raft-log = "0.4.8"`：
- **Raft 核心**：`openraft 0.10.2` 提供异步事件循环、流式复制、批量写入、原生 Learner 与异步 `IOFlushed` 回调。
- **分段顺序 WAL（`WalLogStore`）**：基于 `raft-log 0.4.8` 实现 `RaftLogStorage`。纯顺序追加分段文件，purge 整段回收，无 LSM Compaction 写放大与尾延迟毛刺；内置后台 Group Commit 刷盘线程、可配 `flush_batch_wait`、`FlushObserver` 回调与 `FlushMetrics`。
- **内存日志基线（`MemLogStore`）**：纯内存 `BTreeMap` 实现 `RaftLogStorage`，用于与 `WalLogStore` 做 A/B 压测剥离磁盘开销。
- **无侵入埋点包装（`TracedLogStore<S>`）**：装饰器包裹任意 `RaftLogStorage`，统一记录 `wal_append_ns` 与 `wal_flush_ns`。

### 2.1 快照发布与日志清理

每个集群使用独立的 S3 前缀，每个 Raft Group 维护一份清单。各节点的 WAL 和 `snapshot.bin` 仍保存在各自的本地磁盘。只有 `NodeRole::SnapshotLearner` 启用周期性快照，生成间隔由 `GroupOptions.snapshot_logs_since_last` 控制。

在每个副本创建组之前设置同一个 bucket 和集群前缀。不同组可以克隆同一个 `S3Snapshots` 客户端来复用连接。

```rust
let snapshots = S3Snapshots::from_env("matching-snapshots", "cluster-a")?;
let mut opts = GroupOptions::default_for(contract_id, role, storage);
opts.s3_snapshots = Some(snapshots.clone());
node.add_contract_group(opts, downstream, market_data).await?;
```

配置 S3 后，即使节点运行在同一进程内，发布和读取也走 S3。仅用于单进程演示时，可以保留默认值 `None`，共用同一个路由器的节点通过进程内通道复用快照。未配置 S3 且路由器相互独立的节点不能通过该通道交换快照。

#### 格式与升级

业务回报和行情事件携带 `contract_id`，复制与存储按 `group_id` 定位。目录为 `node-<node_id>-market-<group_id>`，S3 前缀为 `<prefix>/market-<group_id>/`。路径中的 `market-` 仅为历史命名。清单版本为 2，写入 `group_id`，读取时也接受同一版本内的 `contract_id` 或 `market_id` 别名。

节点组目录内的 `wal/` 只存放日志分段，`snapshot.bin` 与 `group.meta` 存放在它的上一级。首次使用时写入并同步 `group.meta`，记录格式、节点、组、角色和配置摘要。非空目录缺少标记、已有标记但缺少分段目录或身份不一致时，在打开日志之前拒绝启动。

本次改变了 RPC 帧、业务日志、状态哈希、快照与深度总量格式。**旧二进制快照、旧 WAL 和旧节点不支持直接混用。** 旧快照缺少终态订单去重信息。新建测试集群使用独立的 WAL 目录和 S3 前缀。已有数据需要先备份，在独立环境从可信历史指令重建并核对成交、未完成订单、去重记录、序号和水位。仓库未提供自动迁移工具。

#### 先验证能恢复，再发布

Snapshot Learner 持锁固定同一时刻的 Raft 元数据、各合约订单簿和未确认输入。释放状态锁后，在阻塞线程池序列化，使用恢复时的解码器重新读取**将要落盘和发布的同一份字节**。拒绝解码错误和尾随数据，核对下列条件。

- 组 ID、配置摘要、合约集合与交易规则匹配，Learner 不在投票成员中。
- `book_applied_index == confirmed_watermark <= last_log_id.index`。待执行批次的索引严格递增，位于 `(W, S]`，合约有效。
- 只在 Snapshot Learner 上扫描挂单，检查价格、数量、步长、原始名义额、剩余量、挂单类型、订单号唯一性、事件序号和买卖盘是否交叉。部分成交后的剩余量可以低于最小下单量。
- 解码结果与冻结的快照逐字段相等，包括各合约的近期订单号位图、挂单顺序、下一事件序号和全部未确认输入。清单水位取自验证过的正文。

例如，订单簿执行到 #3，却把控制日志 #4 写成确认水位。即使字节能正常解码，也必须在替换 `snapshot.bin`、通知 OpenRaft 或发布 S3 之前失败。OpenRaft 将构建失败作为存储错误，停止该 Learner 上的对应组。投票节点保留上一个可用恢复点及其后的 WAL，仍可撮合和投递。排查错误后从可信快照和 WAL 恢复 Learner，下一份通过验证的快照才允许继续清理。

这项验证能检查快照格式、内部约束和序列化往返一致性，无法独立证明全部历史成交正确。Leader 在线复用时只检查发布信息、字节完整性和本地 Raft 边界，无需完整解码或维护第二份订单簿。重启、安装与切主回退仍按实际恢复需要解码。

#### 发布顺序

1. Learner 验证成功后，在 WAL 模式先持久化本地快照，再将不可变字节交给后台上传任务。单进程通道也只在同一校验成功后通知。撮合、投递、选举均不等待 S3 请求。
2. 发布者读取 `<prefix>/market-<group_id>/latest.json`，跳过已验证或过期的索引，拒绝同索引不同日志标识或水位倒退的候选。相同日志标识的旧清单缺少验证标记时，Learner 可以在验证后重新发布。正文包含组 ID、发布节点、确认水位、Raft 元数据和原始快照字节。
3. 计算正文的 SHA-256，以 `If-None-Match: *` 创建 `<prefix>/market-<group_id>/<index>-<sha256>.bin`。若上次已写完正文但未能发布清单，重试时先校验已有对象。
4. 正文写入成功后才更新清单。首次创建使用 `If-None-Match: *`，后续更新用先前读到的 ETag 发起 `If-Match` 条件写。竞争失败时重新读取清单，迟到的上传不能覆盖较新的恢复点。详见 [S3 条件写入](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)。
5. 失败后后台任务持续重试，等待期间可以合并到最新的完整快照。Learner 重启时重新发布本地持久化的恢复点，无需等到下一笔订单。该合并策略仅用于自包含的快照，Relay 仍须逐批按序投递。

| 清单字段 | 消费方用途 |
|---|---|
| `version`、`group_id`、`source` | 核对格式、组 ID 及发布节点身份 |
| `learner_verified` | 受信任的 Snapshot Learner 已通过完整校验。缺失或为 `false` 时禁止在线复用和推进清理。 |
| `last_log_id`、`confirmed_watermark` | 分别表示覆盖的 Raft 日志和已确认的业务批次 |
| `key`、`size`、`sha256` | 校验集群前缀、对象名、长度与内容完整性。ETag 用于并发控制 |

#### 投票节点的复用条件

- 只有受信任的 Snapshot Learner 可以写入清单和对象。`learner_verified` 标记依赖发布者和写权限。旧版 v2 清单缺少标记时，在线节点保留现有恢复点。若 WAL 已清理且本地快照丢失，启动恢复仍可读取旧清单，执行完整解码、正文水位和本地 WAL 校验。
- 后台任务默认每 5 秒检查一次进度，可用 `with_poll_interval` 调整。在本地有更新日志且存在非投票成员时才读取清单。候选快照须比本地恢复点新，且本地已应用到 S。
- 下载后验证对象大小、SHA-256、组 ID、配置摘要、完整 `LogId` 和成员配置。发布者必须是该配置中的非投票节点。W 不得超过本地已应用的确认水位。复用不会替换实时簿、变更水位或生成下游事件。
- WAL 模式先将快照写入临时文件并刷盘，原子替换 `snapshot.bin` 后同步目录。完成本地保存后才向 OpenRaft 登记该快照，允许清理对应的日志前缀。内存模式的恢复点仅在进程内有效。
- Learner 离线、S3 请求失败、仅有正文没有新清单或下载校验失败时，投票节点沿用已有恢复点。首次成功前须保留完整 WAL。只要投票节点仍有多数派且存储可用，撮合、投递和切主可以继续。Learner 自身可依据已持久化的本地快照恢复并重试上传。

#### 凭据与容量

生产环境建议通过 [IAM 角色和临时凭据](https://docs.aws.amazon.com/IAM/latest/UserGuide/best-practices.html) 授权。投票节点和行情节点只需读取本集群的对象，Snapshot Learner 还需写入。首次发布前 `latest.json` 尚不存在，发布者要能区分对象不存在和权限错误。普通 S3 桶在缺少 `s3:ListBucket` 权限时可能返回 403，当前实现只把 404 当作清单不存在。详见 [S3 GetObject 权限说明](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)。

集群重建时使用新前缀，避免混用历史日志。当前实现用单次 PUT 上传完整快照，不自动清理旧对象。清理或设置生命周期时需保留当前清单引用的正文，并为在途下载留出时间。监控清单覆盖位置、节点恢复点、WAL 增长和磁盘余量。S3 长期不可用会延后投票节点的日志清理，MQ 长期不可用会使未确认输入积压并触发背压。

### 2.2 WAL 重启与快照安装

| 启动条件 | 节点行为 |
|---|---|
| 本地快照完好且覆盖已清理的日志前缀 | 直接使用本地快照，启动无需 S3 在线。 |
| 本地无快照且 WAL 完整 | 按本地已提交日志恢复。空节点通过正常 Raft 流程加入集群。 |
| WAL 前缀已清理，本地快照丢失、文件校验失败或覆盖不足 | 尝试从 S3 取回清单所指的快照。要求 S 覆盖已清理位置，且不超过本地能证明已提交的位置。比对已清理边界或仍在 WAL 中的完整 `LogId`，检查正文水位和未确认输入后重新落盘。 |
| 必要前缀已清理，S3 不可用或最新清单与本地 WAL 不匹配 | 拒绝启动，不会自动遍历历史对象或使用无法验证的更新快照。可从健康副本重新同步。 |

安装时恢复成员配置、最后日志位置、订单簿和 `pending`，随后从 S 的下一条日志回放已提交 WAL。历史提议者身份不能触发 Relay。挂接 Relay 后再启动选举，只有新 Leader 在新任期重放尚未确认的输入。

### 2.3 E2E 验证

用例集中在 `crates/match-bench/tests/`。执行以下命令即可运行所有 E2E 用例。

```bash
cargo test --locked -p match-bench --test '*'
```

用例通过 `MultiRaftNode` 启动 OpenRaft 节点，从下单入口提交指令。MQ 由可独立控制各发送节点成败的内存接收器模拟。默认 S3 用例使用回环地址上的 HTTP 服务，检查请求签名头和条件写入，并注入 503、清单写入失败、并发覆盖及下载损坏。测试使用固定的模拟凭据，无需 AWS 账号。设置 `MATCH_E2E_MOTO_PORT` 后，跨进程、远端恢复和双切主用例可连接独立的 [Moto 模拟服务](https://docs.getmoto.org/en/latest/docs/server_mode.html)，具体步骤见 [README](./README.md#run-against-moto)。

| 用例 | 操作与预期结果 |
|---|---|
| `bench_report.rs` | 从 CLI 运行 TCP 和 WAL，检查逐笔采样、每组批量与同步计数、复制追踪、独立组和共享组的定速输入。开启和关闭追踪时都核对全局及每组的 `commit_to_apply_ns` 样本。五节点 Demo 直接重发已成交市价单，验证重复拒绝与下游序号。 |
| `cluster/matching.rs` | 核对价时优先、撤单归属、PostOnly、FOK、受保护 IOC、买卖取整、低价档、步长、名义额、批内逐条拒绝原因、超大深度重复和过期订单，以及先撤、先成交、部分成交再撤的数量守恒。 |
| `cluster/stp.rs` | 核对两侧 FOK 排除自身挂单、PostOnly 拒单、连续撤挂单、保护价、撤单原因、WAL 重放和重试。 |
| `cluster/maker_limit.rs` | 核对 FOK 预检上限、同档和跨档、临界成交、普通吃单超过 FOK 上限、配置冲突与 WAL 重放。 |
| `cluster/open_orders.rs` | 覆盖跨合约隔离、双侧合计、部分成交、撤单和 STP 释放名额、满额吃单、快照恢复及后续 WAL 重放。 |
| `cluster/partial_commit.rs` | 三个 WAL 投票节点收同一轮两条业务日志。仅复制第一条到一个副本，丢弃应答并隔离旧主。选出新主后重试同号订单，第一条重复拒绝，第二条仅成交一次，旧主重新加入后核对全部订单簿。 |
| `cluster/groups.rs` | 同一市价单并发重发 32 次只成交一次，另一个合约能独立使用相同的 64 位订单号。WAL 重启后，两份订单簿都能识别重发。还覆盖交错合约、调用取消、共享队列背压、超前时间戳和未知字段拒绝。两个合约使用相同订单号和事件序号，阻塞组内队头，断开 S3 和 Learner，由落后节点安装快照并切主。检查已确认及待确认的重试均不重复成交。旧主三批共六条业务日志采样六次，新主重放两条待确认输入时不增加计数，后续六条新日志各计一次。还覆盖缺少下游、冲突路由、配置不一致、两种 Learner 的初始化与提升限制、无标记目录与错误配置重启。 |
| `cluster/retries.rs` | 检查入队前固定 5 秒的上限，以及中断两小时后同一合约的去重窗口。覆盖过期重试后原挂单仍可成交、零成交 IOC 只有撤销回报、乱序补单跨过分钟边界和同组不同合约互不影响。通过底层 Raft 写入一笔历史订单，验证 WAL 重启后入队检查拒绝原样重试，原挂单仍保留。 |
| `rpc_correlation.rs` | 回环 TCP 代理延迟、逆序、拆分响应及断线。检查同组和跨组超时、半帧取消、同连接并发与重连。 |
| `cluster/relay.rs` | 单线程运行时阻塞 MQ 超过选举超时，检查心跳、任期和下单。阻塞队头并填满通道，确认后续批次无法越过失败批次。停止下单后，成功前缀仍按时回写，失败尾批持续重试。模拟 MQ 已写入但 ACK 丢失，检查重投内容一致、订单不二次成交。 |
| `cluster/process.rs` | 通过 TCP 连接独立的 Snapshot Learner 进程。强制终止后验证回报完整且投票节点清理位置不变。用原 WAL 重启后确认 S3 快照发布和清理恢复。 |
| `cluster/snapshot.rs` | 先保存有效快照，再通过底层 Raft 接口注入指向控制日志的错误水位。验证 Learner 拒绝生成、原文件与 S3 发布数不变、双方清理边界不变。继续下单，重启投票节点，从上个快照和 WAL 恢复相同哈希，Learner 恢复后才继续清理。另测清单缺失验证标记时不复用。 |
| `cluster/snapshot.rs` | S3 不可用期间继续撮合和确认。恢复后先返回损坏数据，直到验证成功才允许清理日志。正文已上传、清单更新失败时，重启 Learner 后无需新订单即可重新发布。 |
| `cluster/snapshot.rs` | 两个 Learner 竞争更新清单，旧请求迟到时应被拒绝。清理日志后分别测试 S3 离线时的本地重启，以及本地快照丢失后从 v2 清单及其字段别名恢复，检查未确认成交与 WAL 尾部事件。 |
| `cluster/election.rs` | Leader 与 Follower 从 S3 获取相同字节。落后节点通过 Raft 安装转发的快照。分别在 S3 可用和中断时连续切主两次，核对未确认批次中的自成交撤单、后续成交、各副本的哈希和完整回报。 |
| `learner_snapshot.rs`、`failover_watermark.rs`、`multi_contract.rs` | 验证行情节点隔离、增加落后 Learner、切主时的回报连续性，以及四个合约的 TCP 复制和回报中的合约 ID。 |

**本轮验证**　65 个 E2E 在 Debug 和 Release 下全部通过，包括 53 个集群用例、6 个 RPC 用例、3 个独立集成用例和 3 个 CLI 用例。本轮使用内置 S3 模拟服务。

**历史验证**　加入自成交防护前，在 Moto 5.2.7 环境运行了当时全部 39 个集群用例和五节点 Demo，需要注入错误的用例仍使用内置服务。`cluster/retries.rs` 的 6 个用例在 Release 下额外重复 8 轮，全部通过。五节点 Demo 提交三笔限价单和一笔市价单，市价单成交两笔后原样重发。各副本订单簿哈希一致，下游事件序号从 1 连续到 11，第 11 条为重复下单的拒绝事件。

**验收边界**　E2E 覆盖模拟下游、回环 TCP、进程重启和可注入异常的 S3 兼容接口。真实 MQ 的持久确认语义、跨主机网络与磁盘故障、真实存储权限、长时间积压恢复、旧数据迁移、容量及尾延迟目标仍需在部署环境验证。

---

## 3. 核心数据结构设计

### 3.1 基础类型与定点数（全 ID 化、无浮点）

引擎、Raft 日志与快照使用整型 ID。价格以最小报价单位表示，数量以最小交易单位表示，计算滑点时使用 `u128` 中间值。事件序号 `SeqId` 在每个合约内严格递增。

```rust
pub type ContractId = u32;
pub type OrderId  = u64;
pub type UserId   = u64;
pub type SeqId    = u64;
pub type Price    = i64;
pub type Qty      = u64;
pub type SlotIdx  = u32;

pub const INVALID_SLOT: SlotIdx = u32::MAX;
```

### 3.2 内存订单簿：`BTreeMap` + 预分配 `OrderPool` 索引型侵入式链表 + `FxHashMap`

`OrderPool` 预分配连续槽位，每个订单节点占 64 字节。同价位订单通过 32 位下标 `prev` 和 `next` 组成双向链表，按队尾挂单、队头成交。`BTreeMap` 管理有序价位，`FxHashMap<OrderId, SlotIdx>` 按订单号定位待撤订单。

```rust
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderNode {
    pub order_id: OrderId,
    pub user_id: UserId,
    pub price: Price,
    pub remaining: Qty,
    pub original_qty: Qty,
    pub timestamp_ns: u64,
    pub prev: SlotIdx,
    pub next: SlotIdx,
    pub side: Side,
    pub tif: TimeInForce,
    pub _pad: [u8; 6],
}

pub struct PriceLevel {
    pub head: SlotIdx,
    pub tail: SlotIdx,
    pub total_qty: u128,
    pub order_count: u32,
}

pub struct OrderBook {
    pub(crate) rules: ContractRules,
    pub(crate) recent: BTreeMap<u64, RoaringTreemap>,
    pub contract_id: ContractId,
    pub asks: BTreeMap<Price, PriceLevel>,
    pub bids: BTreeMap<Price, PriceLevel>,
    pub pool: OrderPool,
    pub order_index: FxHashMap<OrderId, SlotIdx>,
    open_orders: OpenOrders,
    pub best_bid: Option<Price>,
    pub best_ask: Option<Price>,
    pub next_seq: SeqId,
}
```

### 3.3 指令批（Raft Entry）与确定性命令结构

Raft 日志以微批 `RaftPayload::Batch` 为最小复制单元均摊网络 RTT 与 WAL 刷盘开销。限价单支持 GTC、IOC、FOK 和 PostOnly。市价单的 `slippage_bps` 以对侧最优价为基准，500 表示 5%，与绝对限价同时存在时取更严格的限制。每条业务日志都有独立的 `trace_batch_id: u64`。进程内计数器用单调时钟读数初始化，仅用于关联提交和复制，不能用于幂等、排序或解释业务时间。不开详细追踪也会分配 ID，开启后才保存进程内时间表和明细。

```rust
pub enum RaftPayload {
    Batch {
        contract_id: ContractId,
        config_id: [u8; 32],
        trace_batch_id: u64,
        commands: Vec<MatchCommand>,
    },
    AdvanceWatermark {
        confirmed_log_index: u64,
    },
}

pub enum MatchCommand {
    PlaceLimit {
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        price: Price,
        qty: Qty,
        tif: TimeInForce,
        timestamp_ns: u64,
    },
    PlaceMarket {
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        qty: Qty,
        slippage_bps: u32,
        price_limit: Option<Price>,
        timestamp_ns: u64,
    },
    CancelOrder {
        order_id: OrderId,
        user_id: UserId,
    },
}
```

### 3.4 公开接口与内部指令

对照四家合约下单接口，保留能决定撮合结果的字段。表中是语义映射，具体平台的下单类型、可选项和计价单位有差别。

| 内部语义 | [Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#place-an-order) | [Bybit](https://bybit-exchange.github.io/docs/v5/order/create-order) | [OKX](https://www.okx.com/docs-v5/en/#order-book-trading-trade-post-place-order) | [Binance USDⓈ-M](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/New-Order) |
|---|---|---|---|---|
| 合约、方向 | `a`、`b` | `symbol`、`side` | `instId`、`side` | `symbol`、`side` |
| 价格、数量 | `p`、`s` | `price`、`qty` | `px`、`sz` | `price`、`quantity` |
| 类型、有效方式 | `t.limit.tif` | `orderType`、`timeInForce` | `ordType` | `type`、`timeInForce` |
| 客户端标识 | `c` | `orderLinkId` | `clOrdId` | `newClientOrderId` |
| 只减仓 | `r` | `reduceOnly` | `reduceOnly` | `reduceOnly` |

五节点 Demo 通过 `node.submit(contract_id, command)` 直接提交 `MatchCommand`。演示用固定订单号模拟外部柜台传入的订单。上表最后两行由外部柜台处理。撮合内部指令按字段名反序列化时拒绝未知字段，直接传入 `client_order_id` 或 `reduce_only` 会失败，防止请求被静默当成普通单。这里提供 Rust 接口，没有交易所 REST 服务。

| 交易所 | 系统订单号的公开约定 | 客户端标识 |
|---|---|---|
| [Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint) | `oid` 使用 u64，按客户端标识查询时允许 16 字节的十六进制字符串 | `c` / `cloid` |
| [Bybit 下单](https://bybit-exchange.github.io/docs/v5/order/create-order) 与 [查单](https://bybit-exchange.github.io/docs/v5/order/open-order) | `orderId` 是字符串。现货下单示例为数字，查单示例有 UUID 格式。未承诺 UUIDv7 | `orderLinkId` |
| [OKX](https://www.okx.com/docs-v5/en/#order-book-trading-trade-post-place-order) | `ordId` 为字符串，官方示例为十进制数字 | `clOrdId` |
| [Binance USDⓈ-M](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/Query-Order) | `orderId` 为 LONG，按 `symbol` 各自递增 | `newClientOrderId` |

这些字段能说明接口格式和部分唯一性约束，无法单凭示例推断内部发号算法。上表不承诺任何接口接受任意格式的 UUID。

| 外部客户端标识 | 重复与复用约束 |
|---|---|
| [Hyperliquid](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#place-an-order) | 可选 128 位十六进制标识。下单接口未声明重复提交时返回原结果。 |
| [Bybit](https://bybit-exchange.github.io/docs/v5/order/create-order) | 合约客户端号可选，最多 36 个字符，要求唯一。[110072](https://bybit-exchange.github.io/docs/v5/error) 表示重复。 |
| [OKX](https://www.okx.com/docs-v5/en/#order-book-trading-trade-post-place-order) | 最多 32 个大小写敏感的字母数字字符。同一账户全部未完成委托中唯一，终态后可复用，按号查询有多个匹配时只返回最近一笔。[51016](https://www.okx.com/docs-v5/en/#error-code) 表示客户端单号已存在。 |
| [Binance USDⓈ-M](https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/New-Order) | 最长 36 个字符，未传时自动生成，在未完成订单中唯一。[-4116](https://developers.binance.com/docs/derivatives/usds-margined-futures/error-code) 表示重复。 |

公开接口的唯一性范围和复用规则各异。外部柜台负责鉴权、单位转换、发号和客户端幂等。它应在首次提交前保存请求与内部订单号的对应关系，按其对外协议处理重试、冲突、查单和终态复用。

**只减仓由外部柜台保证**。持有多仓 10 时，两笔各卖 8 的只减仓单需要共享可平量。外部柜台可以先撤旧单，等到按序消费撤单和成交回报，再核算可用数量并决定是否重挂。仅仅发出撤单不能释放额度。若挂单量为 10，先撤则成交 0、撤销 10，先成交 4 则最多再撤 6，全部成交后撤单返回 `OrderNotFound`。撮合按合约内的复制顺序执行，只报告实际成交和撤销量。外部柜台必须同时协调其他平仓和强平，无法保证只减仓时应拒绝请求。

每条指令独立返回 `RaftResponse`，其中 `rejection` 表示业务拒绝，`trades_executed` 和 `last_seq` 对应该指令。业务拒绝本身也产生有序回报。入口拒绝发生在复制前，不生成成交或业务回报。

### 3.5 市价保护和数量规则

使用 [Bybit 的对手最优价与 IOC 思路](https://bybit-exchange.github.io/docs/v5/order/create-order)。保护参考价取状态机执行这笔订单前的卖一或买一。买单保护价按 `ask1 × (10000 + bps) / 10000` 向下对齐 tick，卖单按 `bid1 × (10000 - bps) / 10000` 向上对齐 tick。若指定 `price_limit`，买方取较小上限，卖方取较大下限。0 bps 只允许最优档。对侧为空时拒绝，越过保护价的剩余量立即撤销。例子中买一为 3、数量 1，买二为 2、数量 100。市价卖出 50，滑点 500 bps，最低价 2.85 向上对齐到 3，成交 1 后撤销 49。

每个合约独立配置 `ContractRules`。限价和显式保护价必须为正且符合 `tick_size`。数量必须为 `qty_step` 的整数倍，满足 `min_qty` 与对应的 `max_limit_qty` 或 `max_market_qty`。最小名义额按限价或市价参考价乘下单量校验，单位为两个整数单位之积。中间运算、同档总量、深度、FOK 累计和盘口增量使用 `u128`。单笔数量仍为 `u64`。默认配置使用单位步长、最小量 1、单笔上限 `u64::MAX`、最小名义额 0 和最大滑点 9999 bps，便于边界测试。实际接入时应从合约规格配置具体阈值，参考 [Bybit 合约规格](https://bybit-exchange.github.io/docs/v5/market/instrument)。当前没有外部标记价格带。

#### 自成交防护、FOK 预检和每用户挂单上限

各合约固定使用 `StpMode::CancelMaker`，以同一合约内相等的 `user_id` 判定自成交。没有逐单开关，也不合并不同子账户。撮合到自己的挂单时撤销它的全部剩余量，吃单数量不变，继续按价格和同档 FIFO 撮合。吃单已满足或下一档超过价格限制时停止，不撤销尚未遇到的挂单。

每个合约独立配置两个正整数上限。

- `max_fok_makers` 默认 1,000，仅用于 FOK 预检。按价格和同档 FIFO 顺序检查限价范围内的前 N 笔。自己的挂单占用检查名额，可成交量按零计。第一阶段按价位合计 `total_qty`，用 `order_count` 限制跨档扫描。第二阶段从最优档逐单核对，恰好在第 N 笔全成也允许成交。若前 N 笔不足且限价内还有挂单，回报 `RejectReason::MakerLimitExceeded`。若 N 笔以内已经用尽限价内的挂单，回报 `FokInsufficientLiquidity`。拒单不撤销原挂单，照常登记订单号。
- `max_open_orders_per_user` 默认 500，按合约和 `user_id` 合计买卖两侧所有价位的在簿订单。每个订单簿用一张 `FxHashMap<UserId, u32>` 统计持单数，实际入簿时增加。部分成交保留名额，完全成交、主动撤单和 STP 撤单立即释放，计数归零删除键。快照保存挂单，恢复时重建计数并拒绝超额数据。派生计数表不单独序列化或参与哈希。

额度在尝试挂簿时检查。满额用户仍可吃单，同一条指令中 STP 释放的名额可以复用。未成交且无空位的 GTC 或 PostOnly 回报 `RejectReason::OpenOrderLimitExceeded`。已经部分成交的 GTC 保留成交，余量无法挂簿时回报 `CancelReason::OpenOrderLimitExceeded`。PostOnly 若会交叉则优先按 `PostOnlyWouldCross` 拒绝。

GTC、IOC 和市价单不受 FOK 笔数上限约束。IOC 和市价单余量按 `IocRemainder` 撤销。多个用户的真实成交可产生大量回报，接入时需结合最大委托量、数量步长和批次大小评估延迟与内存。

市价单的保护价只算一次。若卖一 100 是自己的挂单，卖二 101 属于其他人，0 bps 的市价买单撤掉卖一后仍不能以 101 成交。

主动撤单使用 `UserRequest`。防自成交撤挂单使用 `SelfTradePrevention`，回报携带挂单的订单号、用户和实际撤销量，不计入 `trades_executed`。同一档的撤单与成交按遍历顺序产生私有回报，处理完该档后发送一次最终深度变化。公开行情中没有撤单原因或虚构成交。

### 3.6 去重范围

#### 撮合只按内部订单号去重

撮合把 `order_id` 当作外部提供的 `u64`，不分配号码，不解析分片位，也不要求单调递增。外部柜台必须保证同一合约内跨用户、跨分片的内部号唯一。重发一笔已有订单时，应保留首次的合约、订单号、时间戳和业务参数。

| 情况 | 撮合结果 |
|---|---|
| 首次收到合约 7 的订单 777 | 按盘口和合约规则执行，登记近期订单号 |
| 同合约重发已成交的 777，仍在去重窗口内 | 返回 `DuplicateOrderId`，不再次撮合，不返回首次回执 |
| 合约 8 第一次使用 777 | 只查合约 8 的去重集合，正常执行 |
| 回包丢失后切主或 WAL 恢复 | 新主通过快照和日志恢复去重集合。外部柜台先核对原始回报，仍允许执行的委托才可原样重试 |
| 原时间戳已早于窗口 | 返回 `StaleOrder`，本次下单未执行。原挂单仍可能成交 |
| 订单时间相对接单节点的超前量大于 5 秒 | 入队前返回 `FutureTimestamp`，不产生撮合回报，原订单状态不变 |

重复拒绝只表明当前请求没有再次执行，不能据此推断原订单成交、挂单或被拒。重复和过期等业务拒绝会产生独立的有序回报。撤单使用原订单号定位挂单，不走新单去重。

#### 订单号分布与位图

**历史订单号分布实验**　用 Release 订单簿在空簿上执行 100 万笔 IOC，输入预先生成，订单时间均匀分布在 10 个分钟桶中。各配置独立启动 3 次，取中位数。内存是执行前后 Linux 进程 `Private_Dirty` 差值，MB 按十进制计算，包含分配器及其他写时复制开销。耗时包括检查、插入、撮合和产生回报，未经过 Raft 或网络。该实验用于比较分布，不能据此承诺生产内存上限。

| ID 分布 | 私有脏页增量 MB | 空簿 IOC 平均耗时 ns |
|---|---:|---:|
| 连续号 | 0.23 | 32 |
| 16 分片各领 10000 个号，轮转发单 | 0.43 | 45 |
| 高 16 位中使用 16 个分片号 | 1.49 | 53 |
| 高 16 位中使用 1024 个分片号 | 5.28 | 157 |
| 毫秒时间左移 22 位，附分片和序列位 | 43.35 | 99 |
| 分散的 64 位无重复值 | 254.37 | 718 |

相同的 16 分片计数器若将 100 万笔集中在一个分钟桶，私有脏页增量约 0.19 MB。桶内密度、活跃分片数和计数器跨度都影响压缩效果。号段和分片前缀均可用，接入时还要权衡发号器可用性和持久化成本。

#### 窗口与恢复

**入口检查固定为 5 秒。** 柜台提供可信的 Unix 纳秒时间戳。限价单和市价单仅在 `timestamp_ns > 接单节点当前时间 + 5 秒` 时触发 `FutureTimestamp`，等于上限可通过这项检查。被拒的请求不入队、不写 Raft、不登记订单号，也不产生 MQ 回报。撤单不走这项检查。节点需要同步时钟。状态机只使用日志中的时间，WAL 重放和快照恢复不会按本机时间重新筛单。重启后拒绝原样重试，不会撤销或回滚已经提交的订单。底层 Raft 写入和直接调用 `OrderBook::execute` 仅适用于可信路径。

**去重窗口按合约推进。** 每个合约用 [RoaringTreemap](https://docs.rs/roaring/latest/roaring/treemap/struct.RoaringTreemap.html) 精确记录订单号。取订单时间所在的分钟 `m` 和该合约已登记的最新分钟，两者的较大值为 `M`。状态机先判断过期，再查挂单索引和窗口内的订单号。

- `M - m > 10` 时返回 `StaleOrder`，即使同号挂单仍在簿上也先返回过期。否则，挂单或窗口内已有该号时返回 `DuplicateOrderId`。
- 通过上述检查后，把订单号记入 `M` 对应的桶，保留当前和之前 10 个分钟桶。登记发生在价格、数量等业务校验之前，后续业务拒绝也会占用该号。快照和确定性哈希包含各合约的规则、去重桶、订单和事件序号。
- 例如，12:00 的订单在该合约推进到 12:10:59 时仍在窗口内，到 12:11:00 才过期。实际覆盖约 10 至 11 分钟。同组其他合约的订单不会推进这个窗口。

**中断后的处理由外部柜台负责。** 中断两小时本身不会推进窗口。若该合约没有登记更晚的订单，窗口内已处理过的原单仍会判重，从未到达的旧单却可能首次成交。即使暂停所有实时新单，分片间乱序补发的较晚订单也能让早期订单过期。不要按停机时长决定是否批量重发。

1. 按 `(contract_id, order_id)` 核对完整回报流，按 `(contract_id, seq)` 持久去重并补齐缺口。取得响应时至少核对到该次的 `last_seq`。核对挂单受理、成交、撤销和拒绝回报，成交须同时检查 `maker_order_id` 和 `taker_order_id`。区分原请求与重试。公开行情过滤了私有回报，不能用来确认订单终态。
2. 仅当原委托仍有效且允许它现在首次执行时，才保留原合约、订单号、时间戳及全部业务参数原样重试。`DuplicateOrderId`、`StaleOrder` 和 `FutureTimestamp` 都只说明这次尝试的结果。若需要撤掉原挂单，按原号撤单并核对后续撤销和成交回报。
3. 零成交 IOC 可能只有 `OrderCanceled`。即使回报连续且没有 `OrderAccepted` 或 `TradeExecuted`，也不能据此认定原单未经处理。结果未明时保留待核对状态，不自动改时间或换号重下。只有收到新的委托指令才能另行下单，因为换号后的订单可能立即成交。

窗口外重用已结束的订单号并改写时间戳，撮合可能无法识别。长周期防重、客户端幂等映射和恢复决策均由外部柜台负责。评估位图容量时应使用真实分片发号样本，并计入活跃挂单、去重桶和快照峰值。连续号压测无法代表稀疏或随机号场景。

---

## 4. Rust 高性能与内存管理最佳实践

1. **全局内存分配器**默认使用 `mimalloc`。在 Linux 上可用 `--no-default-features --features alloc-jemalloc` 选择 `tikv-jemallocator`，或用 `--no-default-features --features alloc-system` 选择系统分配器，比较跨线程释放内存的开销。
2. **撮合内存复用**　`OrderPool` 预分配槽位，`OrderBook::execute` 跨批次复用事件缓冲区。新增价位、去重桶扩容、订单池扩容或缓冲区增长仍可能分配内存。`cargo bench -p match-core --bench allocations` 通过 `dhat` 报告预热后挂单、撮合和撤单的堆分配次数与订单池扩容次数。
3. **防伪共享与有界背压**：
   - 所有跨线程原子计数器使用 `crossbeam_utils::CachePadded<AtomicU64>`（128 字节对齐，适配 x86 64B 与 ARM/Apple Silicon 128B Cache Line）；
   - 入口 `CommandBatcher` 队列满时返回 `BatcherError::Busy`。已提交的回报在 Relay 通道满时等待空位。MQ 长时间不可用会导致背压和未确认输入积压，需监控队列长度及水位差。
4. **Release 编译优化**：启用 `opt-level = 3`、`lto = "thin"`、`codegen-units = 1`、`panic = "abort"`、`debug = true`（保留符号表供 `perf` / `samply` / `flamegraph` 采样）。

---

## 5. 全链路埋点与性能观测体系

单笔调用从 `CommandBatcher::submit` 前开始计时，收到该笔撮合返回时结束。包含入口排队、等待上一批、Raft 复制与提交、撮合及回包调度。MQ 是异步投递。队列满时，背压仍会延长前台耗时。

```mermaid
flowchart LR
    A["提交一条指令"] --> B["按组排队，同合约指令写入同一条日志"]
    B --> C["调用 raft.client_write_many"]
    C --> D["本机 WAL 同步"]
    C --> E["向副本复制并等待回复"]
    D --> F["达到提交条件"]
    E --> F
    F --> K["T4 进入 save_committed"]
    K -->|保存提交位置、等待调度和读取日志| M["T5 Leader 开始应用该条业务日志"]
    M --> G["执行撮合，交给 Relay"]
    G --> H["返回该条指令的结果"]
    G --> I["下游投递及确认"]
    I --> J["回写组水位"]
```

| 报表字段 | 采样范围 |
|---|---|
| `submit_ok_ns` | 每条成功下单或撤单从提交到返回的耗时。样本总数等于成功指令数。 |
| `place_ok_ns` | 上一行中仅下单的子集。包含成功提交但未成交的 IOC。 |
| `ingest_batch_wait_ns` | 每批首条指令入队到打包的耗时。 |
| `batch_size` | 一次组提交内各合约的指令数之和。 |
| `raft_intake_ns` | 从调用 `client_write_many` 到处理完本轮回包，包括复制、应用和结果分发。 |
| `telemetry.groups[group_id].batch_size`、`entries_per_batch` | 该组每轮的指令数和业务日志条数。后者也等于该轮涉及的合约数。 |
| `raft_write_ns`、`submit_to_first_rpc_ns` | 该组写入耗时，以及从发起写入到首次调用携带本轮首条日志的复制 RPC。后者含 Raft 调度和复制等待，只统计实际发起的请求。单节点无复制时无样本。 |
| `replication_rpc_ns`、`wal_flush_ns` | 该组带日志的复制尝试耗时和实际 WAL 追加到刷盘回调的时间。 |
| `contract_submit_ns[contract_id]` | 从进入提交函数到收到该合约的业务结果，包含业务拒绝。取消等待、未入队和 Raft 错误不计入。 |
| `write_errors`、`future_timestamp_rejected` | 组内写入失败或结果不完整的业务条目数，以及入队前拒绝的超前时间戳指令数。 |
| `wal_by_group[group_id]` | 压测中聚合该组各副本的追加请求、写批、实际同步批次和字节数。一次同步可能覆盖多次追加，不能用回调数替代。线上可按节点调用 `wal_flush_summary()` 分别采集。 |
| `wal_flush_ns` | 三个节点合并统计，从调用追加到收到同步完成回调。包含排队及写入。内存日志模式下只代表内存追加。 |
| `repl_rpc_rtt_ns` | 带日志的复制 RPC 往返时间，包含对端处理。 |
| `commit_to_apply_ns`、`telemetry.groups[group_id].commit_to_apply_ns` | 从 OpenRaft 进入本节点 `save_committed` 到 Leader 准备执行该条业务日志。每条业务日志一次，包含保存提交位置、状态机排队、读取日志及等待前序条目的时间。排除自身撮合、下游投递、Follower 和 Learner 执行、水位及成员等控制日志、快照安装、启动及切主重放。无需开启追踪。 |
| `e2e_commit_apply_ns` | 仅开启追踪时，从批次打包完成后的追踪起点到 Leader 撮合结束。 |

OpenRaft 0.10.2 的 `SaveCommittedAndApply` 先保存提交位置，再把该区间交给状态机。T4 取本地存储接口入口的单调时间，只有保存成功才登记，无法从这个接口观测更早的多数派投票时刻。每个投票节点的每个组各自按提交上界排队，按应用索引消费。同一次提交覆盖的多条日志共用起点，后面的条目还会等待前面的条目执行。队列最多保留 4096 个未消费区间，溢出时跳过被淘汰的样本，禁止用后一个区间的时间补齐。计时信息只驻留在本机内存里。

闭环模式下每个并发任务独立记录逐笔直方图，计时结束后合并样本再计算分位数。组和合约直方图只按已配置的 ID 分配，使用两位有效数字并按需扩容。压测的共享遥测对象会合并所有副本，同一日志的多个 RPC 和刷盘回调会分别计数。按批次统计的延迟与逐笔统计权重不同，部分阶段还会重叠，不可将各阶段 P99 相加。

### 压测统计口径

最新的单币对、共享组、独立组与混合分组结果见 [WAL 压测报告](./BENCHMARK.md) 和 [各轮明细](./benchmarks/wal.csv)。

闭环和定速模式都直接向对应合约的 `CommandBatcher` 提交内部指令。压测客户端只为本轮负载生成合约内唯一的合成订单号。吞吐与延迟不含外部柜台发号、客户端幂等、只减仓校验和真实 MQ 确认。

`--contracts` 指定合约数，`--contracts-per-group` 指定每组最多承载的连续合约数，默认 1。`--dedicated-contracts N` 让前 N 个合约各自独占组，其余按 `--contracts-per-group` 分组。`--concurrency` 是总并发。统计成功指令数、按原因拆分的业务拒绝、提交错误和 Leader 返回的成交笔数。吞吐只计算业务成功的下单及撤单，未等待 MQ 确认。闭环压测应同时报告组数、并发、批大小、吞吐及尾延迟。旧报告把业务拒绝计入了成功数，跨版本对比跳过吞吐差值。

加上 `--rates 5000,5000,5000,50,50,50,50` 时按合约指定每秒的目标指令数，发包不等待上一次返回。定速模式以 `--concurrency` 限制在途数，超过上限时跳过该时隙并累计 `load_shed`，不会把跳过的请求记为成功。`scheduled_reply_ns[contract_id]` 从原定发送时刻计到业务回包，包含发包调度延迟。定速测量用来比较同一输入下的尾延迟。闭环模式用于测量给定并发下的吞吐。

#### 组级合批 WAL 对照

本节保留组内攒批改造时的历史对照和定速冷热负载。当前版本的闭环数据见 [WAL 压测报告](./BENCHMARK.md)。

Release 单机三投票节点，回环 TCP，共用一块 NVMe 的 ext4 分区，显式模拟 MQ 成功。每种配置独立启动 3 轮，每轮 5 秒，轮换运行顺序。表中每列为 3 轮的中位数，P99 为每轮 P99 的中位数。改造前、后使用各自二进制。共 30 轮，无入口背压、提交错误或定速跳过。组最大批量 128，攒批和 WAL 额外等待均为 0，每次追加仍请求持久同步。

闭环总并发 64，混合流量使用 `--depth 500`，包括下单和撤单。业务拒绝均为撤销已不在簿中的订单。纯下单实验用 `--depth 50000` 避免触发撤单，核对每轮成功下单数与成功指令数一致且无拒绝。两者的新单均约 5% 为主动 IOC 限价单。

| 流量 | 模式 | 合约 / 组 | 每轮提交平均指令数 | 成功指令/秒 | 成功指令 P99 ms | 三副本同步批次/轮 |
|---|---|---:|---:|---:|---:|---:|
| 混合 | 组内合批 | 1 / 1 | 32.54 | 23,846 | 4.26 | 11,694 |
| 混合 | 原按合约攒批 | 4 / 1 | 8.04 | 12,828 | 5.93 | 11,814 |
| 混合 | 组内合批 | 4 / 1 | 36.58 | 26,157 | 4.27 | 11,660 |
| 混合 | 每个合约独占一组 | 4 / 4 | 8.03 | 23,957 | 4.24 | 48,198 |
| 纯下单 | 原按合约攒批 | 4 / 1 | 8.04 | 12,770 | 5.94 | 11,792 |
| 纯下单 | 组内合批 | 4 / 1 | 35.66 | 25,764 | 4.27 | 11,647 |
| 纯下单 | 每个合约独占一组 | 4 / 4 | 8.03 | 24,282 | 4.27 | 48,228 |

四合约共享组混合流量下，每次提交平均约 3.62 条业务日志，从组提交到首个复制请求平均约 0.10 ms。增大一次提交覆盖的指令数后，相近的同步次数可以处理更多指令。四独立组并行复制，实际同步批次更多。

定速输入包含三个热门合约各 5000 条指令/秒、四个低频合约各 50 条指令/秒，总在途上限 256。各轮都发出 76000 条指令，74325 条成功，1675 条撤单返回 `OrderNotFound`，成交 3499 笔。表中从计划发送时间计时，在每轮分别取热门与低频合约中最大的单合约 P99，再取三轮中位数。每个低频合约每轮只有 250 个样本，尾部易受个别慢请求影响。

| 分组策略 | 组数 | 热门最慢 P99 ms | 低频最慢 P99 ms | 进程 CPU 毫秒/轮 |
|---|---:|---:|---:|---:|
| 全独立 | 7 | 4.02 | 1.80 | 2992 |
| 热门独立，低频共享 | 4 | 4.04 | 2.83 | 2742 |
| 全共享 | 1 | 4.06 | 4.27 | 1223 |

另开追踪复核 3 种分组，每种各 1 轮。按组和日志索引关联返回最快的副本，低频独立组有 0/1000 条业务日志提交时上一轮复制仍未结束，低频共享有 16/1000 条，且前一轮均只包含非业务日志。该轮低频共享组最慢 P99 为 1.92 ms，未重现非追踪轮的全部尾延迟。追踪说明复制等待可能影响低频订单，不能归因全部差异。所有合约共享时低频请求也会在入口等待热门合约上一轮提交。组数应结合延迟目标、资源和故障隔离要求决定，固定输入下成功率相同不能证明最大容量相同。

```bash
TMPDIR=/var/tmp cargo run --release -p match-bench -- bench \
  --storage wal --transport tcp --contracts 7 --contracts-per-group 4 \
  --dedicated-contracts 3 --rates 5000,5000,5000,50,50,50,50 \
  --concurrency 256 --duration-secs 5 --out bench_results/mixed.json
```

#### 历史基准（按合约独立攒批）

本节保留改造前的对照数据。内存日志没有磁盘同步开销，容量评估请参考 WAL 和真实部署环境的测量。

同一 Release 二进制在一台 Linux 开发机上运行 3 个投票节点，使用回环 TCP、同一个 Tokio 运行时和 `NoopDownstream`。WAL 放在同一块 NVMe 的 ext4 分区。每轮检查各组所有副本的磁盘日志分段和文件大小，并核对 `sync_count`、写入字节数和逐笔样本数。追加使用 `flush(true, ...)`，`--wal-flush-wait-us 0` 表示没有额外的合批等待时间，仍执行同步。

每种配置独立启动 3 次，变换运行顺序。WAL 每轮 7 秒，内存日志每轮 4 秒。表中每列取三轮中位数，P99 列取三轮各自 P99 的中位数。30 轮提交错误和队列拒绝均为 0。业务拒绝均为撤单时的 `OrderNotFound`。

| 日志 | 合约数 | 组数 | 总并发 | 每批指令 P50 | 成功指令/秒 | 其中下单/秒 | 指令 P99 毫秒 | 下单 P99 毫秒 | WAL 同步回调 P99 毫秒 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| WAL | 1 | 1 | 16 | 8 | 5,931 | 4,298 | 4.24 | 4.25 | 2.40 |
| WAL | 1 | 1 | 64 | 34 | 24,811 | 17,739 | 4.26 | 4.26 | 2.39 |
| WAL | 4 | 4 | 64 | 8 | 24,232 | 17,427 | 4.17 | 4.19 | 2.43 |
| WAL | 4 | 1 | 64 | 8 | 12,883 | 11,405 | 5.95 | 5.94 | 2.78 |
| WAL | 1 | 1 | 256 | 128 | 88,180 | 65,082 | 4.37 | 4.41 | 2.01 |
| WAL | 4 | 4 | 256 | 35 | 103,756 | 73,294 | 4.12 | 4.15 | 2.40 |
| 内存 | 1 | 1 | 64 | 37 | 811,590 | 434,678 | 0.192 | 0.193 | — |
| 内存 | 4 | 4 | 64 | 8 | 450,816 | 245,111 | 0.496 | 0.495 | — |
| 内存 | 4 | 1 | 64 | 8 | 702,120 | 377,171 | 0.236 | 0.236 | — |
| 内存 | 4 | 4 | 256 | 37 | 1,205,546 | 666,559 | 0.766 | 0.768 | — |

旧实现中每个合约的攒批器单独等待 `client_write`。四个合约共享一组时每批平均约 8 条，独立组可并行等待各自的 WAL。按日志索引关联旧实现的提交和复制时间，四合约共享组约 99% 的业务条目发起提交时上一轮复制尚未返回，平均等约 1.2 毫秒才发起复制。实际 RPC 往返约 1.25 毫秒。新实现将同组积压指令一次送入 Raft，同时保留每个合约的独立日志和返回结果。

压测器在新订单中按 `--cross-pct 5` 生成约 5% 的主动 IOC 限价单，其余为 GTC 限价单，另有撤单。`--depth` 是每个并发任务的目标深度，短测包含建簿阶段，各轮实际下单与撤单比例会变化。市价保护路径由 `cluster/matching.rs` 验证。跨机网络、独立磁盘、真实 MQ 和长时间稳态容量还需单独测量。

复现四合约四组的一轮，先确认目标机器的临时目录位于磁盘上。

```bash
findmnt -T /var/tmp
TMPDIR=/var/tmp cargo run --release -p match-bench -- bench \
  --storage wal --transport tcp --contracts 4 --contracts-per-group 1 \
  --concurrency 64 --duration-secs 7 --batch-size 128 --batch-wait-us 0 \
  --wal-flush-wait-us 0 --depth 500 --cross-pct 5 --out bench_results/wal.json
```

### 双轨采集与分析闭环
- **常驻统计轨（默认开启）**：基于 `HdrHistogram`（全局 3 位、组和合约 2 位有效精度）+ `CachePadded<AtomicU64>` 记录各阶段 P50 / P90 / P99 / P99.9、`batch_size`、WAL `FlushMetrics`（`appends`/`writes`/`syncs`/`syncs per append`）、订单池水位与扩容次数、`getrusage` CPU/RSS。
- **精细追踪**通过 `--trace` 开启。预分配内存缓冲记录每个 `(node_id, group_id, phase, first_index, last_index, start_ns, end_ns)`，`client_write`、`commit_to_apply` 与 `match_exec` 带 `contract_id` 和条目追踪 ID。复制阶段 `replication_rpc`、`replication_rpc_error` 记录目标 `peer_id`。通过同组日志索引和时间范围关联请求，遇到切主及重试需核对节点和实际条目。计时使用 `CLOCK_MONOTONIC_RAW`，压测结束导出 `trace.jsonl`。同机可比较不同节点的时间戳，跨机器部署只在同一节点内计算时间差。
- **自动瀑布报告与 A/B Diff**：`match-bench bench` 结束自动打印分阶段延迟瀑布表并落盘 `summary.json`；`match-bench compare base.json cand.json` 自动输出优化前后吞吐与各阶段 P99 变化百分比。

---

## 6. 三方库选型矩阵

| 层次 | 选型 Crate | 说明 |
|---|---|---|
| Raft 共识 | `openraft = "0.10.2"` | 异步流式复制、批处理、原生 Learner、异步 `IOFlushed` 回调 |
| 分段顺序 WAL | `raft-log = "0.4.8"` + `rmp-serde = "1.3"` | 专用于 Raft 日志的分段顺序追加 WAL，支持 Group Commit 与整段 purge 回收 |
| 异步运行时 | `tokio = "1"` | 多线程异步调度与 TCP 网络 I/O |
| S3 快照 | `object_store` 的 `aws` 功能、`sha2`、`serde_json` | 签名请求、条件发布清单和快照校验 |
| 序列化 | `bincode = "1.3"` / `rmp-serde = "1.3"` / `serde_json` | 内部 RPC 与快照用紧凑二进制，报表用 JSON |
| 全局分配器 | `mimalloc`（默认） / `tikv-jemallocator`（Linux 可选） | 消除多线程跨线程释放 arena 锁争用 |
| 数据结构与并发 | `roaring`、`BTreeMap`、`rustc-hash`、`crossbeam-utils`、`parking_lot`、`sha2` | cache 友好有序盘口、快速整型哈希、128B 防伪共享、状态一致性 SHA-256 |
| 埋点与压测 | `hdrhistogram`、`criterion`、`dhat`、`tracing`、`clap`、`libc` | 全链路百分位统计、纯撮合微基准、堆分配统计、资源采样 |

---

## 7. Workspace 模块结构

| 模块 | 职责 |
|---|---|
| `match-core` | 订单池、确定性撮合、订单簿快照和状态哈希 |
| `match-raft` | OpenRaft 适配、WAL、快照发布与恢复、状态机、Relay、入口攒批、内存和 TCP 传输 |
| `match-telemetry` | 时钟、HdrHistogram、WriteTrace、CPU 与内存采样、压测报表 |
| `match-bench` | 演示、压测、结果比较和集群 E2E 用例 |
