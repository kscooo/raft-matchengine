# raft-matchengine design

English | [简体中文](./DESIGN.zh-CN.md)

A matching engine built with Rust, OpenRaft 0.10 and an in-memory order book. Contracts are sharded across Raft groups. This document covers the architecture, recovery and delivery semantics, data structures and defaults. See the [README](./README.md) to run it and the [benchmark report](./BENCHMARK.md) for performance data.

## 1. Architecture

### 1.1 Responsibilities

- **The external order management system (OMS)** assigns `order_id`, stores the `client_order_id` mapping, enforces `reduce_only`, and handles authentication, funds, margin, positions and liquidation.
- **The matcher** handles placements, cancels and delivery watermarks. It keeps an order book and recent order IDs per contract and emits ordered events. It stores no positions or client ID mappings. Internal commands with unknown fields fail to deserialize, so a stray `reduce_only` is an error instead of a silent ordinary order.

The Raft log records only input commands. Replicas that start from the same book and execute the same business batches in order must reach the same book, events and sequence numbers. The state machine follows four rules to guarantee this.

1. It never reads the local clock and uses only the timestamps in the log.
2. It uses no floating point. Prices and quantities are integers, and notional and slippage math uses `u128`.
3. It never iterates a hash map. Hash indexes serve point lookups. Iteration uses an ordered `BTreeMap` and FIFO lists.
4. It depends on no runtime configuration. Slippage travels in the command, and trading rules are part of the group configuration digest.

### 1.2 Contracts and Raft groups

Business routing uses `contract_id`. Consensus, WAL, snapshots and watermarks use `group_id`. Both are `u32`. A group can hold several contracts. They share the queue, log, watermark and snapshot, while each contract has its own book, event sequence and order ID space. Put contracts in different groups to isolate them from each other's delivery delays and elections.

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

Every node creates the group first, then the cluster calls `bootstrap_group` once. Creation rejects duplicate groups or contracts, empty groups, invalid rules and voters whose downstream sink is missing or does not support one of the contracts. Bootstrap and membership changes check each peer's node ID, configuration digest and right to vote. Neither kind of Learner can become a voter. The raw OpenRaft handle skips these checks, so admin tools should use the validated entry points.

The group configuration digest is the SHA-256 of `(GROUP_CONFIG_VERSION, group_id, rules sorted by contract)`. Every business entry, every snapshot and `group.meta` carry it, and a mismatch stops recovery or execution. Any change that could make the same commands produce different events, sequence numbers or books must raise `GROUP_CONFIG_VERSION`, currently 5. Moving contracts between live groups and changing rules at runtime need a separate migration design.

### 1.3 Batching within a group

Each group has one bounded queue and one writer task. The writer takes a round of commands, splits them by contract and submits them with a single `client_write_many` call, one entry per contract.

```mermaid
flowchart LR
    E["ETH①, SOL①, ETH②"] --> Q["Group 42 queue"]
    Q --> W["One client_write_many"]
    W --> L["Entry i · ETH①, ETH②"]
    W --> R["Entry i+1 · SOL①"]
    L --> B1["ETH book"]
    R --> B2["SOL book"]
```

| `BatcherConfig` | Default | Meaning |
|---|---:|---|
| `queue_capacity` | 8192 | When the queue is full, the current request returns `Busy` |
| `max_batch_size` | 4096 | Most commands taken in one round. A shorter backlog is taken as is |
| `max_batch_wait` | 0 | Extra time to wait for a fuller batch |
| `max_queue_wait` | 5 s | Queueing limit for new orders, see [3.5](#35-order-time-and-deduplication) |

- Order is FIFO within a contract. Nothing is promised across contracts.
- The entries of a round have consecutive indexes but commit and reply one by one. Only a prefix may survive a leadership change, so a round is not an atomic transaction across contracts.
- Every reply is checked for its log index and result count, then handed out in order. A failed entry affects only itself. If the write breaks off, unfinished calls return an error.
- Cancelling the wait drops only the reply. A queued command may still execute.

### 1.4 Roles and the confirmed watermark

```mermaid
flowchart TB
    Client["External OMS"] -->|submit by contract_id| L
    subgraph GROUP["One Raft group"]
        L["Leader<br/>matches on commit"]
        F["Voting Follower × 2<br/>executes up to the watermark"]
        S["Snapshot Learner<br/>executes up to the watermark, builds snapshots"]
        M["Market Data Learner<br/>matches on commit, emits market data"]
        L -->|log replication| F
        L -.->|log replication, outside the quorum| S
        L -.->|log replication, outside the quorum| M
    end
    L -->|byte-limited queue| RL["Relay"] -->|merged and pipelined per contract| MQ[("Downstream MQ")]
    RL -.->|AdvanceWatermark after confirmation| L
    S -->|conditional write| S3[("S3")]
    S3 -.->|background download and check| L
    S3 -.-> F
```

| Progress | Meaning |
|---|---|
| `last_applied_log` | Last log entry processed, including business batches, watermarks, membership changes and blank entries |
| `book_applied_index` | Last business batch executed on the book |
| `confirmed_watermark` | Every business batch up to here was confirmed by the MQ, and that confirmation was applied through Raft |

| Role | On a business batch | On a watermark | Snapshots |
|---|---|---|---|
| Leader | Matches at once, hands events to the Relay, keeps input and events in `pending` | Releases confirmed input | Reuses published snapshots and forwards them to lagging nodes |
| Voting Follower | Holds it in `pending`, in order | Executes the confirmed part | Reuses published snapshots |
| Snapshot Learner | Same as above | Same as above | Builds, validates and publishes |
| Market Data Learner | Matches at once and calls `MarketDataSink` | Records the watermark | Executes `pending` silently after an install and never repeats market data |

### 1.5 Ordered delivery

Delivery is **at least once**. Consumers must deduplicate durably by `(contract_id, seq)`.

The Relay keeps one delivery lane per contract in the group.

- **Merging and splitting.** A message holds events of one contract with consecutive `seq` values and can span several log entries. Each contract has at most 5 messages in flight. Further events wait in memory and are merged when a place frees up. A payload is at most `max_record_bytes` (900,000 bytes by default) and is split between events when larger.
- **Confirmation in order.** The watermark reaches a log entry only after all of its events and every earlier entry are confirmed. When one contract is slow, the others in the group keep sending, but the watermark waits before its first unconfirmed entry.
- **Resending.** If any message fails, the whole session is discarded. A new session resends the same content from the first unconfirmed message of each contract. The wait doubles from 1 ms to 1 second and resets after a confirmation.
- **First message alone.** In a new session, each contract sends its first message alone and opens up to 5 in flight after it is confirmed. A broker with no record of a producer accepts any sequence number. If the first message were permanently rejected with others already sent, consumers would see a gap.
- **Standby sessions.** Every voter opens a session at startup and sends nothing until it is elected. A new idempotent Kafka producer needs about 0.5 seconds to confirm its first message, and opening it early avoids that wait.
- **Watermark writes.** Every 16 batches or 10 ms, the contiguous confirmed prefix is written as `AdvanceWatermark`, concurrently with delivery. A repeated or smaller watermark never moves progress back.

**Interface.** `DownstreamSink::open` opens a session. `DownstreamSession::send` sends one `DownstreamRecord` and returns a future. Adapters must follow three rules.

1. `send` must not block. A synchronous client should use the blocking thread pool inside the returned future.
2. Within a session, messages of one contract are written in call order.
3. After a message fails, no later message of that session may be written, or consumers would see later events first. Returning an error gives up the whole session, so the adapter retries recoverable errors itself.

The payload is a Protobuf `EventBatch`, defined in [events.proto](./crates/match-wire/proto/events.proto). The `seq` of event i, counted from zero, is `first_seq + i`.

#### Slow or interrupted MQ

Each group limits the bytes of unconfirmed events and the commands that caused them.

| Unconfirmed bytes | Behavior |
|---|---|
| Below `order_reject_bytes`, 1 GiB by default | Orders are accepted and events queue in memory |
| At `order_reject_bytes` | New limit and market orders return `DownstreamLagging` at the entry. Cancels keep running. Recovery is automatic |
| At `apply_stall_bytes`, 2 GiB by default | No new log entries are applied, so cancels wait too |

Orders already queued are not checked again, so actual use can slightly exceed the limit. See the [benchmark report](./BENCHMARK.md#slow-or-interrupted-mq) for measurements.

#### Kafka adapter

`match-kafka` targets Kafka and Redpanda. Each voter uses one producer per group. The adapter always sets the following.

| Setting | Value | Reason |
|---|---|---|
| `enable.idempotence`, `acks` | `true`, `all` | Client retries neither repeat nor reorder. All in-sync replicas must receive a message before it is confirmed |
| `message.timeout.ms` | `0` | With a finite value, an expired message is lost for good while later ones are still written |
| `enable.gapless.guarantee` | `true` | A permanently rejected message fails the whole producer and the Relay resends. This is an experimental librdkafka option |
| `linger.ms` | `0` | The Relay already merges |

The following apply only when the caller has not set them.

| Setting | Default | Reason |
|---|---|---|
| `socket.timeout.ms` | `5000` | When a broker freezes without closing its connections, messages go to the new leader only after the request times out. librdkafka waits 60 seconds by default. An early timeout only causes a retry, which the broker deduplicates by sequence |
| `reconnect.backoff.max.ms` | `1000` | Reconnects soon after a broker returns |
| `message.max.bytes` | `1000000` | Same as the librdkafka default, needed by the topic check |
| `compression.type` | `lz4` | Reduces network and disk use |

`KafkaDownstream::new` returns an error when a client setting is invalid.

- **Partitions.** Each contract is written to one configured partition that never changes at runtime. Messages have no key, so the topic must not be compacted. An idempotent producer has at most 5 requests in flight per broker, so busy contracts should have their own group.
- **Deployment.** Use 3 replicas. Set `min.insync.replicas=2` on Kafka and turn write caching off on Redpanda.
- **Topic check.** `check_topic` verifies that the partitions exist and checks the replica count, `min.insync.replicas`, compaction, unclean leader election, write caching and message limits. librdkafka can combine several messages into one batch of up to `message.max.bytes`, so the topic limit must not be lower. The check does not run at startup, because a node must be able to restart during an MQ outage.
- **Transactions.** Not used. Consumers remove duplicates after a leadership change by `seq`.

On three-node clusters of Kafka 4.4.0 and Redpanda 26.2.2, killing or freezing brokers, rejecting messages and changing the Leader under full load caused no gaps. See the [results](./BENCHMARK.md#real-kafka-and-redpanda). The regular E2E tests use librdkafka's mock cluster, which does not check idempotent sequence numbers. A test against a real cluster covers a rejected message in the middle of several in flight.

### 1.6 Leadership changes

- At the start of its term, a new Leader processes `pending` once in log order without waiting for a new order. It executes batches it has not executed yet and resends the retained events of those it has.
- A demoted Leader does not roll back its book, because committed entries lead to the same result on every replica. Its `book_applied_index` can stay ahead of `confirmed_watermark` for a while. Wait until the two match before comparing state hashes.
- The time to resume delivery depends only on the unconfirmed batches. Snapshot age, WAL length and the availability of S3 or the Learner do not matter.
- Each message carries the sender's term. An old Relay stops sending when it sees a higher term, and watermark writes check the Leader's identity and term. A network partition or a lost MQ confirmation can still cause a resend.
- Replay at startup and snapshot installs never deliver events. Only an elected Leader resends.

### 1.7 Transport between nodes

Nodes talk over gRPC (`tonic`), defined in [raft_transport.proto](./crates/match-raft/proto/raft_transport.proto). Each call carries a group ID and a Raft message encoded as MessagePack. The encoding follows the Raft types, so all nodes of a cluster must run the same version.

Between each pair of nodes, replication, heartbeats and snapshots use one connection each, shared by all groups. The connect timeout is 1 second and a message can be up to 256 MiB.

| Case | Handling |
|---|---|
| Call times out or is cancelled | Only its stream is reset. Other requests on the connection continue. The peer may already have processed the request |
| Group is not registered | Returns `NOT_FOUND`. A snapshot is refused on its header and the sender stops uploading |
| Connection breaks | Unfinished requests return an error. Later ones reconnect |
| Network goes silent | A PING every second. After 3 seconds without an answer the connection is closed and replaced |

Snapshots use a client stream with a header, chunks of up to 1 MiB and a SHA-256. The receiver writes to a temporary file and installs only if length and digest match. One snapshot can be up to 8 GiB. A failed transfer restarts from the beginning and does not affect other requests on the connection. `install_snapshot_timeout_ms` defaults to 5,000 ms and covers connecting, transfer, decoding, rebuilding, saving and the reply.

Connections are plaintext and nodes are not authenticated, so deploy only on an isolated private network.

## 2. Storage and recovery

Each group stores its data in `node-<node_id>-market-<group_id>`, which belongs to that node alone.

| File | Contents |
|---|---|
| `group.meta` | Format marker, node, group, role and configuration digest. Checked before the WAL opens. Startup is refused if it is missing or different, or if the segment directory is missing |
| `wal/` | Segmented sequential log from `raft-log`. A background thread merges flushes, `flush_batch_wait` adds a delay, and purging frees whole segments |
| `snapshot.bin` | Latest usable snapshot. Written to a temporary file, synced, atomically renamed, then the directory is synced |

`snapshot.bin` is mapped read-only and existing readers keep the old file, so no tool may edit or truncate it in place. Shutdown stops the Raft core, then waits for all WAL reads and writes and any snapshot being saved. The directory can be reopened as soon as `shutdown()` returns. `StorageMode::Memory` keeps the log in memory and is meant only for comparison tests.

### 2.1 Snapshots

A snapshot covers the log up to S and contains a confirmed watermark W. It has three parts.

- All books executed up to W, with their rules, recent order IDs and next event sequence.
- The business batches in `(W, S]`, stored by index in `pending`.
- The Raft log ID and membership as of S.

**Triggers.** Only the Snapshot Learner builds snapshots automatically. Set `snapshot_schedule = None` to turn this off. By default it checks these conditions once a second.

| Condition | Action |
|---|---|
| 32 MiB of new WAL and 30 s since the last completed snapshot | Build |
| 128 MiB of new WAL | Request at once, ignoring the minimum interval |
| 5 min since the last completed snapshot, with new entries | Build. Memory groups use only this rule |
| Replay at startup went past the local snapshot | Request on the first check, without new writes |
| No new entries | Skip |

Writes made during a build count toward the next interval. OpenRaft may merge or drop trigger requests, and the scheduler retries. The thresholds assume about 130 MiB/s of replay, so 32 MiB takes about 0.25 s and 128 MiB about 1 s. Real recovery also includes loading the snapshot and the entries added while it was built and published. The thresholds alone do not guarantee a maximum pause.

**Format V3.** The plaintext header holds `MATCH-SM`, version byte 3, the group ID and the configuration digest. The body is one checksummed zstd level 1 stream. Rules and `pending` use MessagePack with field names, and recent order IDs use the native Roaring format. Orders are sorted by price level and FIFO position. Each block of 1,024 fixed 56-byte records is stored byte column by byte column. Decoding never allocates memory based on a declared length. The local file adds its own header, the Raft metadata and a trailing SHA-256.

**Validate, then publish.** The Learner holds the lock only while copying metadata, books and unconfirmed input. Encoding runs on the blocking pool. It then reads back the exact bytes it is about to save with the same decoder used for recovery and checks the following.

- The group ID, digest, contracts and rules match, and the builder is not a voter.
- `book_applied_index == W <= S`, and the indexes in `pending` increase strictly within `(W, S]`.
- Every order has a valid price, quantity, type, unique ID and per-user count, and the book is not crossed.
- The decoded result equals the frozen state field by field.

If any check fails, that group stops on the Learner. The existing file and the published snapshot stay unchanged, and voters keep their last recovery point and the WAL after it. These checks cannot prove that past trades were correct.

### 2.2 Publishing through S3

With `GroupOptions.s3_snapshots` set, snapshots are published and read through S3. Otherwise nodes on the same router exchange them through an in-process channel. Each cluster needs its own prefix, and a rebuilt cluster needs a new one.

1. The Learner saves the snapshot locally and a background task uploads it. Matching, delivery and elections never wait for S3.
2. The body goes to `<prefix>/market-<group_id>/<index>-<sha256>.bin` with `If-None-Match: *`.
3. Once the body is stored, `latest.json` is updated conditionally on its ETag. After losing a race the publisher rereads the manifest, so a late upload cannot replace a newer recovery point.
4. Failures are retried, and a retry may skip to the latest snapshot. A restarted Learner publishes its local snapshot again without waiting for new orders.

The manifest records the version, group, publisher, `learner_verified`, log ID, watermark, object key, size and SHA-256. Voters check every 5 seconds by default and reuse a snapshot only under these conditions.

- The manifest has version 3, the right group and `learner_verified` set, and the publisher is not a voter in the snapshot's membership.
- The snapshot is newer than the local recovery point, the node has applied up to S, and W is not above the local watermark.
- The object's size, digest, configuration digest, log ID and membership all match. If the bytes are intact but the membership or log differs, the node remembers the object and does not download it again.

Reuse only registers a recovery point. It does not touch the live book, the watermark or the downstream. OpenRaft may purge the log only after the snapshot is saved locally. While the Learner or S3 is offline, voters keep their recovery point and the WAL after it. Matching continues, but disk use keeps growing and needs monitoring.

The Learner needs read and write access. Other nodes only read. The manifest does not exist before the first publication. Without `s3:ListBucket`, S3 may answer 403 in that case, while the implementation treats only 404 as missing. Old objects are never deleted automatically. A lifecycle rule must keep the object that the current manifest points to.

### 2.3 Restart and install

| Local state | Action |
|---|---|
| Snapshot is intact and covers the purged log | Use it. S3 is not needed |
| No snapshot, WAL complete | Replay the WAL |
| Log purged, and the snapshot is lost, damaged or too old | Fetch the latest snapshot from S3. S must cover the purged position and not exceed the local committed position |
| Same, but S3 is unavailable or the snapshot does not match the WAL | Refuse to start. Resync from a healthy replica |

If a lagging node needs entries that were purged, the Leader forwards the snapshot it holds. The Learner need not be online. After the install the node continues with the entry after S.

## 3. Order book

### 3.1 Data structures

```rust
pub struct OrderBook {
    pub contract_id: ContractId,                    // u32
    pub next_seq: SeqId,                            // u64, increases within the contract
    pub pool: OrderPool,                            // preallocated 64-byte slots
    rules: ContractRules,
    recent: BTreeMap<u64, Arc<RoaringTreemap>>,     // minute → order IDs
    levels: [BTreeMap<Price, PriceLevel>; 2],       // indexed by Side
    order_index: FxHashMap<OrderId, SlotIdx>,
    open_orders: OpenOrders,
}
```

- Prices are `i64` and quantities `u64`. Level totals, depth and notional use `u128`.
- Orders at one price form a doubly linked list through 32-bit `prev` and `next` indexes. New orders join the tail and trades take the head. A cancel finds the slot by order ID and unlinks it in O(1).
- Snapshots share the minute buckets of `recent` read-only. Later writes copy the current minute through `Arc::make_mut`.
- Each user with open orders has a counter slot, and every order stores its slot number, so removing an order needs no lookup. Users whose count is zero are reclaimed one at a time by later placements, which keeps the number of slots at or below the peak number of users with open orders. Counts are not part of snapshots or the state hash and are rebuilt from the orders on recovery.

### 3.2 Commands

`RaftPayload` is either `Batch { contract_id, config_id, trace_batch_id, commands }` or `AdvanceWatermark { confirmed_log_index }`. `trace_batch_id` only links telemetry records. There are three commands.

| Command | Fields |
|---|---|
| `PlaceLimit` | `order_id, user_id, side, price, qty, tif, timestamp_ns`, where `tif` is GTC, IOC, FOK or PostOnly |
| `PlaceMarket` | `order_id, user_id, side, qty, slippage_bps, price_limit, timestamp_ns` |
| `CancelOrder` | `order_id, user_id` |

Each command returns a `RaftResponse` with `rejection`, `trades_executed` and `last_seq`. Business rejections also produce ordered events. `Busy`, `FutureTimestamp` and `QueueTimeout` happen before replication and produce none.

The OMS enforces reduce-only. Sending a cancel does not free any quantity. Recalculate what can be closed only after the cancel and trade events arrive in order.

### 3.3 Trading rules

`ContractRules` sets `tick_size`, `qty_step`, `min_qty`, `max_limit_qty`, `max_market_qty`, `min_notional` and `max_slippage_bps` per contract. The defaults are permissive to simplify testing, so set real values from the contract specification. There is no external mark price band.

Market orders run as IOC orders with a price guard. The reference is the best opposite price before execution, read once. A buy guard of `ask1 × (10000 + bps) / 10000` rounds down to the tick, and a sell guard of `bid1 × (10000 − bps) / 10000` rounds up. If `price_limit` is also given, the stricter price applies. An empty opposite side rejects the order, and any quantity beyond the guard is cancelled at once.

For example, the best bid is 3 with quantity 1 and the next is 2 with quantity 100. A market sell of 50 with 500 bps has a guard of 2.85, which rounds up to 3. It trades 1 and cancels 49.

### 3.4 Self-trade prevention and two limits

**Self-trades.** The policy is always `CancelMaker` and compares `user_id` within one contract. When a taker reaches its own order, the matcher cancels that order's entire remaining quantity, leaves the taker's quantity unchanged and moves on. The cancel reason is `SelfTradePrevention` and does not count as a trade. Removing the user's own best quote does not recompute a market order's guard.

**FOK preflight.** `max_fok_makers` defaults to 1,000. The check covers only the first N eligible orders by price and FIFO position. The user's own orders use up slots but add no liquidity. Filling exactly at order N succeeds. If N orders are not enough and more remain, the result is `MakerLimitExceeded`. If no more remain, it is `FokInsufficientLiquidity`. Other order types have no such limit, so a large taker can produce many events.

**Open orders per user.** `max_open_orders_per_user` defaults to 500 per contract, counting both sides. An order takes a slot when it rests, keeps it after a partial fill and frees it on a full fill or cancel. A user at the limit can still take liquidity.

| Remainder that cannot rest | Result |
|---|---|
| GTC without a fill, PostOnly | Rejected with `RejectReason::OpenOrderLimitExceeded` |
| GTC with a partial fill | Trades stand, remainder cancelled with `CancelReason::OpenOrderLimitExceeded` |
| PostOnly that would cross | Rejected with `PostOnlyWouldCross`, which takes precedence |
| IOC or market | Cancelled with `IocRemainder` |

### 3.5 Order time and deduplication

The OMS supplies a trusted Unix timestamp in nanoseconds and keeps `order_id` unique within a contract. A retry must keep the contract, order ID, timestamp and all other fields unchanged.

| Case | Result |
|---|---|
| Timestamp more than 5 s ahead of the receiving node | `FutureTimestamp`, before queueing |
| Unconfirmed events reach `order_reject_bytes` | `DownstreamLagging`, before queueing |
| New order queued longer than `max_queue_wait` | `QueueTimeout`, before the Raft write |
| Timestamp more than 10 minutes behind the contract's latest minute | `StaleOrder` |
| Order ID is on the book or was seen within the window | `DuplicateOrderId` |

- The first three do not register the order ID and do not apply to cancels. They run only at the entry point, so WAL replay and snapshot recovery never depend on the local clock.
- A round already handed to Raft is no longer checked for queueing time. While the writer waits for the previous round, callers receive `QueueTimeout` only after it resumes. The OMS still needs its own request timeout.
- The window advances per contract and covers the current minute and the 10 before it. An order from 12:00 expires at 12:11:00. IDs are registered before the other business checks, so a rejected order also uses up its ID.
- Order time moves the window. Two hours of downtime alone do not expire an old order. During a catch-up, one later order can expire earlier ones.

**When the outcome is unknown.** Duplicate, stale and entry rejections say only that this attempt did not execute. They say nothing about the original order.

1. Check the full event stream by `(contract_id, order_id)`, at least up to the `last_seq` in the reply. Look at both the maker and taker side of trades.
2. Retry unchanged only if the original order is still valid and may execute for the first time now.
3. An IOC without a fill can produce a single `OrderCanceled`. Not seeing an accept or trade does not mean the order was never processed.
4. Never replace the timestamp or order ID automatically. An order with a new ID may trade at once.

The size of the bitmaps depends on how IDs are distributed. For 1 million IOC orders, consecutive IDs added about 0.23 MB of private memory, blocks handed to 16 shards about 0.43 MB, snowflake IDs with milliseconds shifted by 22 bits about 43 MB and random 64-bit IDs about 254 MB. Use real IDs for capacity planning.

## 4. Performance and observability

**Memory.** `match-bench` uses jemalloc on Linux and mimalloc on macOS. The libraries do not choose an allocator. The order pool is preallocated, event buffers are reused across batches and counters shared between threads are aligned to cache lines. Release builds use `opt-level = 3`, thin LTO and one codegen unit.

**Metrics.** Histograms are always on. `--trace` also records every phase and exports JSONL. Phases overlap, so their P99 values cannot be added up.

| Field | Range |
|---|---|
| `submit_ok_ns`, `place_ok_ns` | Successful commands from submission to reply. The second covers placements only |
| `scheduled_reply_ns[contract]` | In fixed-rate mode, from the planned send time to the reply |
| `ingest_batch_wait_ns`, `batch_size`, `entries_per_batch` | Per round, the wait of the first command, number of commands and number of entries |
| `raft_intake_ns`, `raft_write_ns` | One `client_write_many` call until its replies are handled, overall and per group |
| `submit_to_first_rpc_ns` | From the write to the first replication request that carries the round |
| `replication_rpc_ns`, `repl_rpc_rtt_ns` | Round trip of replication requests that carry entries |
| `wal_flush_ns` | From append to the sync callback. With an in-memory log it covers only the append |
| `commit_to_apply_ns` | From `save_committed` to the start of execution on the Leader, one sample per business entry. Excludes control entries and replay |
| `e2e_commit_apply_ns` | From a finished batch to the end of matching, only with tracing |
| `snapshot_freeze_ns`, `snapshot_build_ns`, `snapshot_rpc_ns` | Copying state under the lock, the whole build and the install as seen by the sender |
| `write_errors`, `future_timestamp_rejected`, `queue_timeout_rejected`, `downstream_lagging_rejected` | Failures and entry rejections per group |
| `downstream_backlog_bytes`, `downstream_backlog_peak_bytes`, `downstream_session_failures` | Unconfirmed bytes, their peak and failed delivery sessions per group |

In production, monitor the queue length, unconfirmed bytes, the gap between `last_applied` and `confirmed_watermark`, WAL growth, recovery point positions and free disk space.

## 5. E2E tests

The repository has only E2E tests and no unit tests. They start real OpenRaft nodes through `MultiRaftNode`, submit commands at the entry point and receive events in an in-memory sink that can be made to fail. S3 tests use a built-in HTTP emulator that can inject 503 errors, failed manifest writes, races and corrupted downloads.

| Test | Coverage |
|---|---|
| `cluster/matching.rs` | Price-time priority, order types, market guards, contract rules, very large depth, the deduplication window, cancels racing trades |
| `cluster/stp.rs`, `maker_limit.rs`, `open_orders.rs` | Self-trade prevention, FOK preflight and the open order limit, including after WAL and snapshot recovery |
| `cluster/groups.rs` | Batching, replies, backpressure and deduplication in shared groups, two contracts across a snapshot install and leadership change, configuration conflicts, Learners that must not vote, gRPC replication of four groups |
| `cluster/partial_commit.rs` | A leadership change after only a prefix of a round was replicated. Retries neither repeat nor lose a trade |
| `cluster/relay.rs` | Resending from a failed head, at most 5 messages in flight, out-of-order confirmations that advance only a contiguous prefix, the byte limits, queue timeouts, timed watermark writes, slow downstreams that must not affect heartbeats, lost MQ confirmations |
| `cluster/retries.rs` | Future timestamps, retries after two hours, minute boundaries, WAL replay without clock checks |
| `cluster/election.rs` | Unconfirmed trades across two leadership changes, snapshot forwarding while S3 is down, a re-elected Leader, failover during a downstream stall |
| `cluster/snapshot.rs` | Scheduling, publishing, purging, seven kinds of damaged snapshot, unverified or late manifests, membership changes, shutdown and restart |
| `cluster/process.rs`, `learners.rs` | Killing a Learner in its own process, isolating market data nodes, a new Learner catching up |
| `grpc_transport.rs` | Late replies, broken and silent connections, missing or stalled groups, damaged snapshot streams, entries over 4 MiB |
| `snapshot_tcp_install.rs` | A snapshot of 1 million orders installed over gRPC, a disconnected voter catching up, equal hashes after a restart |
| `match-kafka/tests/kafka.rs` | Writes to a mock Kafka cluster and checks every consumed event. Merging and splitting, broker outages and freezes, permanently rejected messages, a new Leader resending after each of three isolated Leaders. One more test needs a real cluster and is skipped by default |
| `bench_report.rs` | Counts, tracing and fixed rates in the benchmark CLI, and the five-node demo |

## 6. Code layout

| Location | Responsibility |
|---|---|
| `match-core` | Order pool, matching, book snapshots and state hash |
| `match-raft/batcher.rs`, `relay.rs` | Entry batching, downstream delivery and watermark writes |
| `match-raft/multi_raft.rs`, `multi_raft/schedule.rs` | Group creation, membership checks, shutdown and snapshot scheduling |
| `match-raft/state_machine.rs`, `state_machine/` | Applying entries, replay after an election, V3 codec, snapshot publication and reuse |
| `match-raft/storage/` | The log (one `LogStore` for WAL and memory), local snapshot files and S3 |
| `match-raft/network/` | OpenRaft network adapter, in-memory router and gRPC |
| `match-raft/observer.rs`, `match-telemetry` | Per-group telemetry context, histograms, tracing, resource sampling and reports |
| `match-wire` | Protobuf definition and codec for events, shared by the Relay and Rust consumers |
| `match-kafka` | Kafka protocol adapter and its E2E tests |
| `match-bench` | `demo`, `bench`, `compare` and the other E2E tests |

The main dependencies are `openraft 0.10.2`, `raft-log 0.4.8`, `tokio`, `tonic`, `rdkafka`, `object_store`, `roaring`, `rustc-hash`, `zstd`, `memmap2`, `rmp-serde` and `hdrhistogram`. `raft-log` was chosen because it is built for Raft logs. It appends sequentially, frees whole segments and avoids the compaction cost of an LSM tree.
