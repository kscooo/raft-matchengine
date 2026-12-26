# Design

English | [简体中文](./DESIGN.zh-CN.md)

See the [README](./README.md) for how to run it and the [benchmarks](./BENCHMARK.md) for numbers.

## 1. Architecture

```mermaid
flowchart TB
    Client["External gateway"] -->|orders over gRPC, any node| F
    Client -->|orders over gRPC| L
    subgraph GROUP["One Raft group"]
        L["Leader"] -->|replicate the log| F["Voting Follower × 2"]
        F -->|forward orders| L
        L -.->|replicate, no quorum vote| S["Snapshot Learner"]
        L -.->|replicate, no quorum vote| M["Market Data Learner"]
    end
    L -->|one pipeline per contract| MQ[("Kafka / Redpanda")]
    M -->|market data over gRPC| MM["Internal market makers"]
    F -->|market data over gRPC| MD["Market data service"]
    S -->|publish snapshots| S3[("S3")]
    S3 -.->|download and verify| L
    S3 -.-> F
```

- **External gateway**　Issues `order_id` and owns authentication, funds, positions and `reduce_only`. The engine handles only orders, amends, cancels and delivery. gRPC ignores fields that are not in the protocol, so the gateway must not rely on them.
- **Replication**　The log records input commands only. Every replica matches them in the same order after commit and must reach the same result. The state machine therefore never reads the local clock, uses floating point, iterates over a hash map or depends on runtime configuration.
- **Raft group**　Carries one or more contracts. They share the queue, log, watermark and snapshots, but each has its own order book, numbering and order ID space. If the partition of one contract is down, the watermark of the whole group stops, so use separate groups for isolation.
- **Config digest**　Computed from the group ID and the initial contracts in `GroupOptions.contracts`, and carried by every log entry, every snapshot and `group.meta`. A mismatch stops the group. Any code change that alters matching results must raise `GROUP_CONFIG_VERSION`.
- **Membership checks**　`bootstrap_group`, `add_learners` and `change_membership` check the node ID, digest and voting eligibility of the peers, the underlying OpenRaft handle does not. Learners cannot become voters, and a node that already belongs to a cluster cannot be initialized again.

### Order entry

The gateway places, amends and cancels orders through the gRPC service `OrderEntry`, see [order_entry.proto](./crates/match-raft/proto/order_entry.proto). It only fills in `contract_id` and does not need to know the group or the leader. A node that leads the group handles the request, any other node forwards it to the leader.

`Submit` is a bidirectional stream. Requests for one contract on one stream run in the order they were sent. Every request gets exactly one reply, possibly out of order and matched by `request_id`, so do not reuse an ID that is still unanswered. A stream can have 8,192 unanswered requests. At the limit it is no longer read, which affects only that stream. During a failover only some of the requests already sent may run, and their order is no longer guaranteed.

| Reply | Executed | What the gateway does |
|---|---|---|
| `Executed` | Yes | A nonzero `reject_reason` means a business rule refused it |
| `OUTCOME_UNKNOWN`, or no reply when the stream breaks | **Not certain** | Follow [when the outcome is unknown](#order-time-and-deduplication) |
| `NO_LEADER`, `BUSY`, `QUEUE_TIMEOUT`, `DOWNSTREAM_LAGGING` | No | Send it again unchanged later |
| `CONTRACT_NOT_LISTED` | No | Not listed, delisted, or this node is a few milliseconds behind |
| `INVALID_REQUEST`, `FUTURE_TIMESTAMP` | No | Fix it first |

The engine never retries by itself, which would reorder the commands of a user. A node only knows the groups it hosts and also returns `CONTRACT_NOT_LISTED` for a contract elsewhere, so connect to a node that hosts the contract.

### Listing and delisting

`ListContract` and `DelistContract` belong to the same service and can also go to any node. Each is one Raft log entry that takes effect at the same position on every replica, without a restart. Both are safe to send again, and repeating them gives the same result.

- **Listing**　Carries the contract ID and the trading rules. Without `group_id` a known contract stays in its group and a new one goes to the lowest group on that node. Rules that differ from the current ones return `ALREADY_EXISTS`. To change them, delist and list again.
- **Delisting**　Stops new orders and cancels every resting order, with one cancel event of reason `ContractDelisted` each. `last_seq` in the reply is the number of the last event, so a consumer that has processed it knows the book is empty. Orders still in the queue are rejected with the reason of the same name.
- **Listing again**　`seq`, the market data numbers and the order IDs of the last 10 minutes continue, so consumers need no reset.
- **One group per contract**　Do not list a contract in two groups at the same time. Moving a contract to another group is not supported yet.

A delisting completes within one log entry, and the other contracts of the group wait for it. Canceling 100,000 orders takes about 3 ms, a million about 0.1 s.

### Batching

Each group has one bounded queue. Every round takes the queued commands, buckets them by contract and writes one log entry per contract. A round is not atomic across contracts, so after a failover only a prefix may survive.

| `BatcherConfig` | Default | Meaning |
|---|---:|---|
| `queue_capacity` | 8192 | Returns `Busy` when the queue is full |
| `max_batch_size` | 4096 | Most commands per round |
| `max_batch_wait` | 0 | Extra wait to fill a batch |
| `max_queue_wait` | 5 s | A new order or amend queued for longer returns `QueueTimeout`, cancels are exempt |

### Delivery

Delivery is **at least once**, and consumers deduplicate. Every replica keeps unconfirmed events, but only the leader sends them.

- **Merging**　A message holds events of one contract with increasing `seq`, up to `max_record_bytes`, 900,000 bytes by default. Each contract has at most 5 messages in flight per topic.
- **Watermark**　It reaches a log entry only after all events up to and including it are acknowledged on every topic. One `AdvanceWatermark` is written every 16 batches or 10 ms, and the replicas then release the events.
- **Resending**　Any failed message ends the whole session. Sending restarts from the first unconfirmed message of every contract on every topic, with a delay that doubles from 1 ms to 1 s.
- **First message alone**　A new session sends its first message alone and opens up to 5 after the ack. Otherwise the first could be rejected after later ones were written, which leaves a gap.
- **Backlog**　When a group reaches `order_reject_bytes` (1 GiB) of unconfirmed events, new orders and amends return `DownstreamLagging` and cancels still work. At `apply_stall_bytes` (2 GiB) it stops applying its log.

Other systems can implement `DownstreamSink` under three rules: `send` does not block; messages of one contract and one `route` are written in call order; after a failed message, no later message of the session is written. The format is in [events.proto](./crates/match-events/proto/events.proto).

#### Topics

By default everything goes to one topic, which the gateway and the candle service each consume. A sharded gateway is supported with several topics, configured in `Topics`:

| | One topic (default) | Sharded by gateway |
|---|---|---|
| `reports` | 1 topic with all events | N topics, number `user_id % N` holds only the events of that user |
| `trades` | Optional | Required, holds each trade once, without order IDs or `user_id` |
| Gateway | Reads all events | Each shard reads only its own topic |
| Candle service | Reads the same topic and keeps the trades | Reads `trades` |

- **Deduplication and accounting**　Decode with `match_events::EventBatch::decode` and check every event. Keep the largest `seq` per topic and contract, skip anything not larger, and never share it between topics. With shards a trade goes to the gateways of both maker and taker, and each books only the side of its own users.
- **Gaps**　With one report topic `seq` is contiguous, and a gap means lost messages, so stop consuming and raise an alert. In sharded topics and `trades` it is not contiguous.
- **Fixed shard count**　Changing N later breaks the order of events of one user, and `Topics` must be the same on all voters. Create some spare topics up front and only reassign them when scaling out.

**Kafka adapter**　Each group on each voter uses one producer. A contract writes to partition `contract_id % partitions` of every topic. `partitions` is configured, must be the same on all voters and cannot change later, or the events of a contract lose their order. Topics need 3 replicas, `min.insync.replicas=2`, no compaction, no unclean leader election, and write caching off on Redpanda. `check_topics` returns every problem it finds.

| Setting | Value | Reason |
|---|---|---|
| `enable.idempotence`, `acks` | `true`, `all`, forced | Client retries neither duplicate nor reorder |
| `message.timeout.ms` | `0`, forced | With a finite value an expired message is lost while later ones are written |
| `enable.gapless.guarantee` | `true`, forced | A permanently rejected message fails the whole producer, and the Relay resends |
| `linger.ms` | `0`, forced | The Relay already merges |
| `socket.timeout.ms` | `5000` by default | When a broker hangs, the new leader is only tried after this timeout |

### Market data

Book changes stay out of the MQ. Every node except the leader provides them over gRPC, and the leader answers all three calls with `UNAVAILABLE`. `serve_market_data` opens a separate port, see [market_data.proto](./crates/match-raft/proto/market_data.proto).

| Interface | Content |
|---|---|
| `Subscribe` pushes changes | Public trades, and the current total and order count of each changed price. A count of 0 removes the price. Each message has the time of its changes |
| `GetDepth` returns the full book | All prices, `seq`, the last market data number included, and the time of the latest command of the contract |
| `SubscribeFills` pushes fills | All fills of the contract with the match time and the order IDs and `user_id` of both sides, numbered with the `seq` of the MQ events. The receiver filters by user |

- **Market data numbers**　Each contract is numbered from 1 without gaps, independent of the event `seq`. All nodes use the same numbers, so they continue after a restart or on another node.
- **Alignment**　Subscribe first, then pull the full book and drop changes numbered up to `seq`. Pull again on a gap.
- **Time**　`timestamp_ns` has the same source as the [event time](#event-time). With synced clocks, the local clock minus it is the delay. It does not advance without new commands, so an old time does not always mean that a node lags.
- **Interruptions**　Changes are not resent. A subscription ends with `ABORTED` when the node installs a snapshot, becomes leader or shuts down, or when `subscriber_backlog` (65,536) changes are waiting for the client, which then aligns again. It stays open when the node loses the leader, so monitor the lag.
- **Missed fills**　`SubscribeFills` does not wait for the MQ. It first returns the starting number `last_seq` and then pushes every later fill. Fills missed while disconnected, after the last number received and up to the new `last_seq`, come from the MQ events.
- **Fills are private**　There is no authentication, and fills show who both sides are, so keep them internal and never forward them to retail users.

The deployment configuration assigns each use to a node, the engine does not elect one. A learner runs in its own process and can share a machine with a voter, so three machines are enough.

- **Internal market makers**　Use a dedicated Market Data Learner, which a failover does not interrupt, or any Follower.
- **Market data service**　Use any Follower and switch to the other when disconnected.
- **Snapshots**　Use one dedicated Snapshot Learner. Do not subscribe to it, each snapshot of a million orders pauses it for about 0.1 s.

### Failover

- Entries are matched as soon as they are committed, without waiting for the MQ, so an old leader never rolls back its books.
- A new leader resends the unconfirmed events without matching again. The time depends only on how many there are.
- An old Relay stops when it sees a higher term. A network partition or a lost ack can still cause resends.

### Transport between nodes

Nodes talk over gRPC with one connection each for replication, heartbeats, snapshots and forwarded orders, shared by all groups. A peer address is an IP or a DNS name, see [raft_transport.proto](./crates/match-raft/proto/raft_transport.proto). All ports are plaintext without authentication, so deploy only in an isolated network.

- A PING goes out every second. A connection without an answer for 3 s is replaced.
- Requests with log entries are split at about 65,536 commands and time out after a fixed 5 s, otherwise a lagging node would time out again and again and never catch up.
- The SHA-256 of a snapshot is checked before installation, and a failed transfer starts over. `install_snapshot_timeout_ms` is 5,000 ms by default, raise it for larger books.

### Performance trade-offs

The project is at an early stage. It uses gRPC to get features and recovery right first and does not aim for the extreme latency of Aeron yet. On one machine an order takes about 1.4 ms from submit to reply. The WAL sync takes about 0.8 ms of that and one gRPC hop only about 15 µs, so the disk path comes first, then Aeron UDP, shared memory and pinned threads. The transport lives only in `network.rs` and `market_data.rs`, and replacing it does not affect the rest.

## 2. Storage and recovery

Each group owns the directory `node-<node_id>-market-<group_id>` with `group.meta` (node, role and digest), `wal/` and `snapshot.bin`.

### Snapshots

A snapshot holds all order books executed up to log entry S and the unconfirmed events. A million orders hold the lock for more than 0.1 s, so only the **Snapshot Learner** builds snapshots and the leader is not affected. It builds one after 128 MiB of new WAL or 5 minutes, set by `SnapshotSchedule`.

1. The learner reads the bytes back with the recovery decoder and writes them to disk only if they equal the frozen state field by field. Otherwise it stops the group, and the published snapshot stays.
2. A background task uploads to `<prefix>/market-<group_id>.snapshot` in S3 and retries until it succeeds. Uploads are conditional on the ETag, so a late one cannot replace a newer snapshot.
3. Voters check every 5 seconds. They adopt a snapshot only if it is newer than the local one and its checksum, digest, log ID and membership all match. The WAL is purged only after it is on disk.

Each cluster uses its own S3 prefix, and nodes refuse snapshots from other clusters. Learners need read and write access to S3, other nodes read only. While S3 or the learner is down, matching continues but the WAL of the voters keeps growing. Without `s3:ListBucket`, S3 answers 403 instead of 404 before the first upload, which is retried as an error forever.

### Restart

| Local state | Behaviour |
|---|---|
| Snapshot intact and covers the purged log | Used directly, S3 is not needed |
| No snapshot, complete WAL | Replay the WAL |
| Log purged, snapshot missing, damaged or too old | Fetch the latest snapshot from S3, then replay the WAL |
| Same, but S3 is down or its snapshot does not match the WAL | Refuse to start. Resync from a healthy replica |

If a running node lags behind the purged log, the leader forwards its own snapshot. The learner does not have to be online.

## 3. Order book

Prices are `i64`, quantities `u64`, intermediate values `u128`. Orders at one price fill in FIFO order, and cancels take O(1).

- **Market orders**　Run as IOC with a protection price. For buys it is `ask1 × (10000 + bps) / 10000` rounded down to a tick, for sells `bid1 × (10000 − bps) / 10000` rounded up, and the stricter of it and `price_limit` applies. An empty opposite side is a rejection.
- **Self-trades**　The own resting order is cancelled and the taker continues, matched by `user_id`.
- **FOK**　Only the first `max_fok_makers` orders (1,000) within the limit price are checked. Own orders use up a place but do not count as liquidity. If these are not enough and more follow, the result is `MakerLimitExceeded`.
- **Open orders per user**　`max_open_orders_per_user` is 500 by default for both sides together, and `max_open_orders_by_user` sets it for single users such as market makers. Both are trading rules, so changing them means delisting and listing again. A user at the limit can still take but not rest, and a partly filled GTC order loses its remainder.
- **Other rules**　See `ContractRules`. The defaults are loose, so set them per contract.

### Amends

`AmendOrder` carries the order ID, the new price and the new total quantity, which includes what is already filled. The ID, side and type stay the same.

| Case | Result |
|---|---|
| Same price, total quantity not raised | Changed in place, keeps its place in the queue |
| New price or larger quantity | Goes to the back of the queue at its price. It trades at once if the price crosses, or returns `PostOnlyWouldCross` for a `PostOnly` order |
| New total not above the filled quantity | The rest is cancelled without checking price or quantity, reported as `OrderCanceled` |
| Order not in the book | `OrderNotFound` |

- **Rejections**　The original order stays unchanged and keeps its place. Price and quantity are checked against `ContractRules`, using the total quantity.
- **Events**　`OrderAmended` comes first, with `remaining` as it was before any trade, followed by the trades the new price causes.
- **Repeats**　The quantity is a total, so running the same amend twice adds no quantity, causes no extra trade and keeps the place. A late old amend does overwrite a newer one, so when the result is unknown, look it up in the event stream before sending it again.
- **Open orders**　An amend keeps the slot of the order, so a user at the limit can still amend.

### Order time and deduplication

The gateway supplies trusted Unix time in nanoseconds as `timestamp_ns` and keeps `order_id` unique within a contract. A retry must keep every parameter.

| Case | Result |
|---|---|
| Timestamp more than 5 s ahead of the receiving node | `FutureTimestamp` before queueing |
| Timestamp more than 10 minutes before the latest minute of the contract | `StaleOrder` |
| Order ID still in the book or seen in the last 10 minutes | `DuplicateOrderId`, rejected orders use up their ID too |

**When the result is unknown**, these rejections only say that this attempt did not run, nothing about the original order. First look up `(contract_id, order_id)` in the event stream, at least up to the `last_seq` of the response. Retry unchanged only if the order is still wanted and may run now for the first time, and never replace the timestamp or order ID.

The bitmap size depends on how IDs are spread. For a million IOC orders, sequential IDs take about 0.23 MB, snowflake IDs about 43 MB, and random 64-bit IDs about 254 MB.

### Event time

Every event has a `timestamp_ns`. For a trade it is the match time, which the public trade carries too, and candles are assigned by it. For an accepted, amended, cancelled or rejected order it is the time of that result, unrelated to the creation time the gateway puts on the order.

It is the clock of the leader when it writes the log entry, replicated with the log, so it is the same on all replicas and in resent messages. Events from one log entry share one time, and `seq` gives their order. Within a contract the time never goes back. If the clock of a new leader is behind, the last time is kept until the clock catches up, so keep the clocks of the voters in sync.

## 4. Observability

`group.metrics.snapshot()` returns the histograms and counters of a group, listed in [metrics.rs](./crates/match-raft/src/metrics.rs). Fields ending in `_ns` are nanoseconds. Phases overlap, so their P99 values cannot be added. In production, monitor unconfirmed bytes, watermark lag, WAL growth, the recovery point and free disk space.
