# Rust + OpenRaft 高性能撮合引擎技术设计方案

本文档描述 `raft-matchengine` 的完整技术设计，基于 **Rust + OpenRaft (`0.10`) + Multi-Raft 币对分片 + 内存 BTree 订单簿**，覆盖架构拓扑、共识与防漏发语义、核心数据结构、Rust 内存与缓存最佳实践、全链路性能埋点体系以及三方库选型。

---

## 1. 架构总览与核心边界

### 1.1 系统边界：纯撮合引擎 + 确定性请求共识
- **职责单一（不耦合资金账本）**：资金校验、保证金冻结、持仓与清算由上游柜台负责；撮合引擎仅维护按交易对分片的**确定性内存订单簿**，执行价格优先、时间优先撮合，并产出带严格单调递增序号（`seq`）的成交回报与盘口增量事件。
- **请求共识（Deterministic Command Log）**：
  - 每个交易对分片内采用**单线程确定性执行**，Raft 日志只持久化**原始输入指令**（`PlaceLimit` / `PlaceMarket` / `CancelOrder` / `AdvanceWatermark`）。
  - **确定性铁律**：所有副本在相同快照与相同日志序列下必须产出字节级完全一致的状态与事件序列：
    1. **禁止读取本机系统时钟**（业务时间戳由 Leader 在写入日志前固化进指令，或以逻辑序号替代）；
    2. **禁止浮点数运算**（价格、数量全采用固定精度整型定点数，金额与滑点计算中间值使用 `i128`）；
    3. **禁止遍历哈希表**（哈希索引仅用于按 `OrderId` 做 $O(1)$ 点查，一切遍历、撮合与快照导出仅走有序 `BTreeMap` 与 FIFO 链表）；
    4. **禁止受外部运行时配置漂移影响**（如市价单滑点保护比例 `slippage_bps` 直接固化在指令内，由撮合瞬间确定性盘口计算保护价）。

### 1.2 整体拓扑：Multi-Raft 币对分片与四类角色

每个交易对分片对应一个独立的 **Raft Group**（Multi-Raft）：
- **热门交易对**（如 `BTCUSDT`、`ETHUSDT`）：各自独占 1 个 Raft Group 与独立撮合核心，避免长尾流量抢占 CPU 与污染 L2/L3 Cache；
- **长尾交易对**：按组分桶共享 1 个 Raft Group，所有 Raft Group 共享节点间底层网络连接。

```mermaid
flowchart TB
    GW["上游柜台 / 压测客户端"] -->|"① 按 MarketId 路由至对应 Raft Group<br/>入口微批打包 CommandBatch"| L

    subgraph GROUP["单个币对分片（Raft Group，如 BTCUSDT）"]
        L["Leader（Voter）<br/>攒批 → Raft 共识 → 提交即撮合"]
        F1["Voting Follower 1（Voter）<br/>高可用热备：按 confirmed_watermark 延迟推进"]
        F2["Voting Follower 2（Voter）<br/>高可用热备：按 confirmed_watermark 延迟推进"]
        LN_S["Snapshot Learner（不投票）<br/>提交即撮合，异步卸载快照"]
        LN_M["MarketData Learner（不投票）<br/>提交即撮合，回调输出公有盘口/成交"]
        RL["独立 Relay 线程<br/>异步消费成交/盘口流，按批投递下游"]

        L -->|"② 流式复制 Raft 日志（分段顺序 WAL）"| F1
        L -->|"② 流式复制 Raft 日志"| F2
        L -->|"② 直推日志（不计入 Quorum）"| LN_S
        L -->|"② 直推日志（不计入 Quorum）"| LN_M
        L -->|"③ 有界队列"| RL
        RL -.->|"⑤ 下游确认后，按批/定时回写<br/>AdvanceWatermark(confirmed_idx)"| L
    end

    RL -->|"④ 批量投递成交回报 / 盘口增量"| MQ[("下游通道 / MQ")]
    LN_S -.->|"定期导出全量订单簿快照"| SNAP[("快照存储 / 冷启动恢复")]
    LN_M -->|"MarketDataSink 回调（无 MQ 零跳）"| MM["做市商 / 行情消费端"]
```

### 1.3 投票 Follower 延迟执行（`pending` 输入队列）与切主防漏发

在 Raft 撮合引擎中，存在两个天然错位的水位：
1. **`commit_index`（Raft 多数派 WAL 落盘水位）**：指令复制至多数派落盘确认后，`commit_index` 立刻推进，Leader 将其发给 Follower，触发 OpenRaft 的 `RaftStateMachine::apply()`。
2. **`downstream_confirmed_index`（下游 MQ 确认水位）**：Leader 必须等日志先 commit 之后才执行撮合并异步交给 `Relay` 投递下游，常态下存在 `downstream_confirmed_index < commit_index`。

为防止旧 Leader 在 `Relay` 尚未送达下游前宕机导致切主漏发，**投票 Follower 采用基于 `pending` 输入队列的延迟执行机制**：
- Follower 收到 `apply` 中 `log_index > confirmed_watermark` 的业务批次时，先暂存进 `pending` 队列，暂不修改内存订单簿；
- 当 Leader 的 `Relay` 收到下游确认并按批回写 `AdvanceWatermark(confirmed_log_index)` 复制提交后，Follower 才将 `pending` 中 `<= confirmed_log_index` 的指令按序执行进订单簿（不对外发事件）；
- 一旦发生切主，新 Leader 当选并应用本任期首条 `Blank`（Noop）日志时，状态机立刻按序排空 `pending` 中 `(confirmed_watermark, last_applied]` 的指令进订单簿，并将产出事件交给新 `Relay` 补发，下游按连续 `seq` 幂等去重，实现零漏发与所有副本状态完全一致。

```mermaid
sequenceDiagram
    participant GW as 上游柜台
    participant L as Leader（状态机）
    participant RL as Leader Relay
    participant MQ as 下游 MQ
    participant F as Voting Follower（状态机）
    participant LN as Learner（状态机）

    Note over L,LN: 初始状态：下游已确认到 #98（confirmed_watermark = 98）

    GW->>L: ① 提交业务指令批次 #99, #100
    L->>F: ② Raft 日志复制 #99, #100（多数派落盘 → commit_index = 100）
    L->>LN: ② Raft 日志复制 #99, #100（不计入 Quorum）

    L->>L: ③ openraft apply(#99, #100) → 立刻撮合
    L->>RL: ④ 撮合事件异步移交 Relay
    LN->>LN: ③ openraft apply(#99, #100) → 立刻撮合（不受水位限制）
    F->>F: ③ openraft apply(#99, #100) → 99,100 > 98，暂存 pending 队列

    Note over RL,MQ: 正常路径：Relay 投递成功并按批回写水位
    RL->>MQ: ⑤ 投递 #99 成交/盘口回报
    MQ-->>RL: ⑥ 下游确认 #99
    RL->>L: ⑦ 按批/定时提交控制日志 AdvanceWatermark(99)
    L->>F: ⑧ 复制并提交 AdvanceWatermark(99)
    F->>F: ⑨ apply(AdvanceWatermark(99)) → 将 pending 中 #99 执行进订单簿（不发下游）

    Note over L,F: 异常路径：#100 尚未到达下游 MQ，旧 Leader 突然宕机
    F->>F: ⑩ 赢得选举成为新 Leader（term+1），openraft 提交新 term 首条 Blank 日志
    F->>F: ⑪ apply(新 term Blank) → 确认升主，排空 pending 中 #100 进订单簿
    F->>MQ: ⑫ 经新 Relay 补发 #100（下游按连续 seq 幂等去重）
```

**关键防呆规则**：
1. **`AdvanceWatermark` 绝不触发循环**：应用 `AdvanceWatermark` 时只更新水位并推进 Follower 的 `pending`，绝不产出业务事件给 Relay，也不触发新的水位写入。
2. **水位按批/定时合并回写**：Relay 每累计 N 批或每隔 T 毫秒合并回写一条 `AdvanceWatermark`。
3. **旧主苏醒自动隔离（Fencing）**：旧主迟到的写入会被更高 `term` 拒绝；降级为 Follower 后，对 `<= book_applied_index` 的条目幂等跳过。
4. **快照完整性**：状态机快照统一携带 `(book_snapshot, book_applied_index, confirmed_watermark, pending)`，确保日志压缩与快照安装绝不丢失未推进指令。

---

## 2. 共识层与 WAL 复用策略

基于 `openraft = "0.10.2"` 与 `raft-log = "0.4.8"`：
- **Raft 核心**：`openraft 0.10.2` 提供异步事件循环、流式复制、批量写入、原生 Learner 与异步 `IOFlushed` 回调。
- **分段顺序 WAL（`WalLogStore`）**：基于 `raft-log 0.4.8` 实现 `RaftLogStorage`。纯顺序追加分段文件，purge 整段回收，无 LSM Compaction 写放大与尾延迟毛刺；内置后台 Group Commit 刷盘线程、可配 `flush_batch_wait`、`FlushObserver` 回调与 `FlushMetrics`。
- **内存日志基线（`MemLogStore`）**：纯内存 `BTreeMap` 实现 `RaftLogStorage`，用于与 `WalLogStore` 做 A/B 压测剥离磁盘开销。
- **无侵入埋点包装（`TracedLogStore<S>`）**：装饰器包裹任意 `RaftLogStorage`，统一记录 `wal_append_ns` 与 `wal_flush_ns`。

---

## 3. 核心数据结构设计

### 3.1 基础类型与定点数（全 ID 化、无浮点）

所有外部名称仅存在于配置与展示层；引擎内部、Raft 日志与快照全使用紧凑整型 ID。价格与数量采用按市场固定精度缩放后的整型定点数，滑点与金额乘法中间值统一使用 `i128` 防溢出。

```rust
pub type MarketId = u32;
pub type OrderId  = u64;
pub type UserId   = u64;
pub type SeqId    = u64;   // 单市场严格单调递增的事件序号（下游幂等去重键）
pub type Price    = i64;   // 缩放后整型价格（tick 单位，> 0）
pub type Qty      = u64;   // 缩放后整型数量（lot 单位）
pub type SlotIdx  = u32;   // Arena 槽位索引（4 字节替代 8 字节指针）

pub const INVALID_SLOT: SlotIdx = u32::MAX;
```

### 3.2 内存订单簿：`BTreeMap` + 预分配 `OrderPool` 索引型侵入式链表 + `FxHashMap`

所有存活订单存放在启动时预分配的连续内存池 `OrderPool(Vec<OrderNode>)` 中，同价位订单通过 32 位下标 `prev`/`next` 构成侵入式 FIFO 双向链表（零 `unsafe`、单节点精确 64 字节对齐 1 个 x86 Cache Line），价格档位由 `BTreeMap` 有序管理，撤单通过 `FxHashMap<OrderId, SlotIdx>` 在 $O(1)$ 内完成定位与摘链，稳态热路径零堆分配。

```rust
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderNode {
    pub order_id: OrderId,     // 8B
    pub user_id: UserId,       // 8B
    pub price: Price,          // 8B
    pub remaining: Qty,        // 8B
    pub original_qty: Qty,     // 8B
    pub timestamp_ns: u64,     // 8B (由 Leader 在提议前写入指令)
    pub prev: SlotIdx,         // 4B (同价位前驱，INVALID_SLOT 表示队头)
    pub next: SlotIdx,         // 4B (同价位后继，INVALID_SLOT 表示队尾)
    pub side: Side,            // 1B
    pub tif: TimeInForce,      // 1B
    pub _pad: [u8; 6],         // 6B 对齐补齐
} // 编译期断言 size_of::<OrderNode>() == 64

pub struct PriceLevel {
    pub head: SlotIdx,         // 队头（时间优先成交）
    pub tail: SlotIdx,         // 队尾（新挂单尾插）
    pub total_qty: Qty,        // 该价位总挂单量（O(1) 产出深度增量）
    pub order_count: u32,      // 该价位挂单笔数
}

pub struct OrderBook {
    pub market_id: MarketId,
    pub asks: BTreeMap<Price, PriceLevel>,     // first_key_value() = 卖一
    pub bids: BTreeMap<Price, PriceLevel>,     // last_key_value()  = 买一
    pub pool: OrderPool,                       // 连续预分配订单池（空槽单链表复用）
    pub order_index: FxHashMap<OrderId, SlotIdx>, // 仅点查，严禁遍历
    pub best_bid: Option<Price>,               // 缓存 BBO 快速不交叉判定
    pub best_ask: Option<Price>,
    pub next_seq: SeqId,                       // 严格单调递增事件序号
}
```

### 3.3 指令批（Raft Entry）与确定性命令结构

Raft 日志以微批 `RaftPayload::Batch` 为最小复制单元均摊网络 RTT 与 WAL `fdatasync` 开销。主机单调时钟不写入 Raft 日志，仅携带逻辑 `trace_batch_id: u64`（`0` = 未启用追踪），时间戳保存在本机进程内 `WriteTrace` 表中。

```rust
pub enum RaftPayload {
    Batch {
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
        tif: TimeInForce, // GTC / IOC / FOK / PostOnly
        timestamp_ns: u64,
    },
    PlaceMarket {
        order_id: OrderId,
        user_id: UserId,
        side: Side,
        qty: Qty,
        slippage_bps: u32,            // 相对撮合瞬间对侧最优价的最大滑点基点（如 500 = 5%）
        max_price_limit: Option<Price>,
        timestamp_ns: u64,
    },
    CancelOrder {
        order_id: OrderId,
        user_id: UserId,
    },
}
```

---

## 4. Rust 高性能与内存管理最佳实践

1. **全局内存分配器替换**：通过 `#[global_allocator]` 与 Cargo features 支持 `mimalloc`（默认跨平台）、`tikv-jemallocator`（Linux 可选 `--features alloc-jemalloc`）与 `system`（`--no-default-features --features alloc-system`）一键 A/B 压测，消除多线程跨线程释放时的 arena 锁争用。
2. **热路径零堆分配**：
   - `OrderPool` 启动预分配固定槽位，运行期挂单/撤单 0 次 `malloc/free`；
   - `OrderBook::execute(cmd, &mut event_buf)` 跨批次复用调用方输出缓冲；
   - 内置 `dhat` 堆分配审计测试（`crates/match-core/tests/zero_alloc.rs`），在 CI/单测中硬断言稳态下单、撮合、撤单堆分配块数 `== 0`。
3. **防伪共享与有界背压**：
   - 所有跨线程原子计数器使用 `crossbeam_utils::CachePadded<AtomicU64>`（128 字节对齐，适配 x86 64B 与 ARM/Apple Silicon 128B Cache Line）；
   - 全链路禁用无界通道；入口 `CommandBatcher` 与 `Relay` 均使用固定容量有界通道，过载时立即返回 `BatcherError::Busy`。
4. **Release 编译优化**：启用 `opt-level = 3`、`lto = "thin"`、`codegen-units = 1`、`panic = "abort"`、`debug = true`（保留符号表供 `perf` / `samply` / `flamegraph` 采样）。

---

## 5. 全链路埋点与性能观测体系

埋点系统严格区分**同步关键路径（`T0 → T6`）**与**异步旁路路径（`T6 → T8`）**，并将 Leader 本地 WAL 落盘与 Follower 复制落盘显式拆为并行路径。

```mermaid
flowchart TB
    subgraph SYNC["同步关键路径：请求提交至撮合完成（T0 → T6）"]
        direction LR
        T0["T0: 入口收单"] -->|"① batch_wait_us<br/>微批攒批等待"| T1["T1: 打包发 Raft"]
        T1 -->|"② raft_intake_us<br/>入队与准备复制"| T2["T2: 发起写盘 & 复制"]

        T2 -->|"③a wal_flush_us<br/>(并行) Leader WAL 落盘"| T3["T3: Leader Flush 完成"]
        T2 -->|"③b repl_rpc_rtt_us<br/>(并行) RPC + Follower WAL + ACK"| T4["T4: 多数派到达"]

        T3 --> J(("Quorum<br/>Commit"))
        T4 --> J
        J -->|"④ commit_to_apply_us<br/>唤醒状态机调度"| T5["T5: apply 入口"]
        T5 -->|"⑤ match_exec_ns<br/>纯内存 BTree+Pool 撮合"| T6["T6: 撮合完成"]
    end

    subgraph ASYNC["异步旁路路径：Relay 投递与水位闭环（不阻塞 T0→T6）"]
        direction LR
        T6 -.->|"⑥ relay_deliver_us"| T7["T7: 下游 MQ ACK"]
        T7 -.->|"⑦ watermark_rt_us<br/>按批回写 AdvanceWatermark 提交"| T8["T8: Follower 推进 pending"]
    end
```

### 双轨采集与分析闭环
- **常驻统计轨（默认开启）**：基于 `HdrHistogram`（3 位有效精度）+ `CachePadded<AtomicU64>` 记录各阶段 P50 / P90 / P99 / P99.9、`batch_size`、WAL `FlushMetrics`（`appends`/`writes`/`syncs`/`syncs per append`）、订单池水位与扩容次数、`getrusage` CPU/RSS。
- **精细 Trace 轨（`--trace` 按需开启）**：预分配内存缓冲记录每个 `(node_id, market_id, phase, first_index, last_index, start_ns, end_ns)`，使用 `CLOCK_MONOTONIC_RAW`，压测结束导出 `trace.jsonl`（单机多节点可做跨节点 Hop 差值；跨机器部署仅对同节点内分段做差）。
- **自动瀑布报告与 A/B Diff**：`match-bench bench` 结束自动打印分阶段延迟瀑布表并落盘 `summary.json`；`match-bench compare base.json cand.json` 自动输出优化前后吞吐与各阶段 P99 变化百分比。

---

## 6. 三方库选型矩阵

| 层次 | 选型 Crate | 说明 |
|---|---|---|
| Raft 共识 | `openraft = "0.10.2"` | 异步流式复制、批处理、原生 Learner、异步 `IOFlushed` 回调 |
| 分段顺序 WAL | `raft-log = "0.4.8"` + `rmp-serde = "1.3"` | 专用于 Raft 日志的分段顺序追加 WAL，支持 Group Commit 与整段 purge 回收 |
| 异步运行时 | `tokio = "1"` | 多线程异步调度与 TCP 网络 I/O |
| 序列化 | `bincode = "1.3"` / `rmp-serde = "1.3"` / `serde_json` | 内部 RPC 与快照用紧凑二进制，报表用 JSON |
| 全局分配器 | `mimalloc`（默认） / `tikv-jemallocator`（Linux 可选） | 消除多线程跨线程释放 arena 锁争用 |
| 数据结构与并发 | `BTreeMap`、`rustc-hash`、`smallvec`、`crossbeam-utils`、`parking_lot`、`sha2` | cache 友好有序盘口、快速整型哈希、128B 防伪共享、状态一致性 SHA-256 |
| 埋点与压测 | `hdrhistogram`、`criterion`、`dhat`、`tracing`、`clap`、`libc` | 全链路百分位统计、纯撮合微基准、热路径 0 分配断言、资源采样 |

---

## 7. Workspace 模块结构

```text
raft-matchengine/
├── Cargo.toml
├── README.md
├── DESIGN.md
└── crates/
    ├── match-telemetry/   # 时钟、HdrHistogram、WriteTrace、CPU/RSS 采样、瀑布报表与 A/B Diff
    ├── match-core/        # 纯同步确定性撮合核心（OrderPool + BTreeMap + Snapshot + SHA-256 + dhat 0-alloc）
    ├── match-raft/        # OpenRaft 0.10 适配、Mem/WAL 存储、TracedLogStore、角色状态机、Relay、Batcher、Multi-Raft 网络（Memory + TCP）
    └── match-bench/       # CLI（demo / bench / compare）与 E2E 集成测试（切主防漏发 / Learner 快照 / Multi-Raft TCP）
```
