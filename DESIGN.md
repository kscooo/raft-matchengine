# Design

English | [简体中文](./DESIGN.zh-CN.md)

This document covers the architecture, the recovery and delivery semantics, the data structures and the defaults. See the [README](./README.md) for how to run it and the [benchmarks](./BENCHMARK.md) for numbers.

## 1. Architecture

```mermaid
flowchart TB
    Client["External gateway"] -->|submit by contract_id| L
    subgraph GROUP["One Raft group"]
        L["Leader"] -->|replicate the log| F["Voting Follower × 2"]
        L -.->|replicate, no quorum vote| S["Snapshot Learner"]
        L -.->|replicate, no quorum vote| M["Market Data Learner"]
    end
    L -->|Relay, one pipeline per contract| MQ[("Kafka / Redpanda")]
    MQ -.->|AdvanceWatermark after the ack| L
    M -->|market data over gRPC| MM["Internal market makers"]
    F -.->|a Follower can serve them too| MM
    F -->|market data over gRPC| MD["Market data service"]
    S -->|publish snapshots| S3[("S3")]
    S3 -.->|download and verify| L
    S3 -.-> F
```

The **external gateway** issues `order_id`, keeps the `client_order_id` mapping, checks `reduce_only`, and owns authentication, funds, positions and clearing. The **matching engine** handles orders, cancels and delivery and stores no positions. Commands with unknown fields fail to deserialize, so a stray `reduce_only` fails at once.

The Raft log records input commands only. Every replica executes them in the same order after commit and must produce the same books, events and sequences. The state machine therefore follows four rules.

1. Never read the local clock, only timestamps from the log.
2. No floating point. Prices and quantities are integers, intermediate values use `u128`.
3. Never iterate over a hash map.
4. Never depend on runtime configuration. Slippage is part of the command, trading rules are part of the group digest.

### Contracts and Raft groups

A group carries one or more contracts. They share the queue, log, watermark and snapshots, but each has its own order book, event and market data numbering, and order ID space.

The group digest is the SHA-256 of `(GROUP_CONFIG_VERSION, group_id, rules ordered by contract)`. Every business log entry, every snapshot and `group.meta` carry it, and a mismatch stops recovery or execution. Any change that could make the same commands produce a different result must raise `GROUP_CONFIG_VERSION`, currently 6. Changing rules or moving groups online needs a separate design.

Creating a group rejects duplicate groups or contracts, empty groups, invalid rules and voters without a sink. `bootstrap_group` and `change_membership` check the node ID, digest and voting eligibility of the peers. Neither kind of learner can become a voter. The underlying OpenRaft handle does not make these checks.

### Batching

Each group has a bounded queue and one writer task. Every round takes the queued commands, buckets them by contract and writes them with one `client_write_many`, one log entry per contract in contract ID order.

| `BatcherConfig` | Default | Meaning |
|---|---:|---|
| `queue_capacity` | 8192 | Returns `Busy` when the queue is full |
| `max_batch_size` | 4096 | Most commands per round |
| `max_batch_wait` | 0 | Extra wait to fill a batch |
| `max_queue_wait` | 5 s | A new order queued for longer returns `QueueTimeout`, cancels are exempt |

- A round is not atomic across contracts. After a failover only a prefix may survive.
- A caller that stops waiting only loses the reply. A queued command may still run.

### Delivery

Delivery is **at least once**. Consumers durably deduplicate by `(contract_id, seq)`. Every replica keeps unconfirmed events in `pending`, and only the leader sends them. The Relay runs one lane per contract.

- **Merge and split**　A message holds events of one contract with contiguous `seq`. Each contract has at most 5 messages in flight, the rest wait in memory and are merged. A payload stays within `max_record_bytes`, 900,000 bytes by default.
- **Ordered confirmation**　The watermark reaches a log entry only after all events up to and including it are acknowledged. One `AdvanceWatermark` is written every 16 batches or 10 ms, and the replicas then release `pending`.
- **Resend on failure**　Any failed message ends the whole session. Sending restarts from the first unconfirmed message of every contract, with a delay that doubles from 1 ms to 1 s.
- **First message alone**　In a new session each contract sends its first message alone and opens up to 5 after the ack. A broker without a record of a producer accepts any sequence. If the first message were rejected after later ones were written, consumers would see a gap.
- **Standby sessions**　Every voter opens its session at startup. A new idempotent producer needs about 0.5 s before its first ack.

An adapter must follow three rules: `send` does not block; within a session, messages of one contract are written in call order; after a failed message, no later message of the session is written. The payload is defined in [events.proto](./crates/match-events/proto/events.proto).

Unconfirmed events are limited in bytes per group.

| Unconfirmed bytes | Behaviour |
|---|---|
| `order_reject_bytes` reached, 1 GiB by default | New orders return `DownstreamLagging`, cancels still work. Recovers by itself |
| `apply_stall_bytes` reached, 2 GiB by default | The group stops applying its log, so cancels wait too |

**Kafka adapter**　Each group on each voter uses one producer. Each contract always writes to one partition, without keys.

| Setting | Value | Reason |
|---|---|---|
| `enable.idempotence`, `acks` | `true`, `all`, forced | Client retries neither duplicate nor reorder |
| `message.timeout.ms` | `0`, forced | With a finite value an expired message is lost while later ones are written |
| `enable.gapless.guarantee` | `true`, forced | A permanently rejected message fails the whole producer, and the Relay resends |
| `linger.ms` | `0`, forced | The Relay already merges |
| `socket.timeout.ms` | `5000` by default | When a broker hangs with an open connection, the new leader is only tried after this timeout |
| `reconnect.backoff.max.ms` | `1000` by default | Reconnect soon after a broker returns |
| `compression.type` | `lz4` by default | Less network and disk use |

`check_topic` does not run at startup, because nodes could then not restart during an MQ outage. Transactions are not used. Consumers remove the duplicates of a failover.

### Market data

The MQ receives four kinds of events only: `OrderAccepted`, `OrderRejected`, `TradeExecuted` and `OrderCanceled`. Book changes stay out of the MQ. Every node except the leader provides them over gRPC, see [market_data.proto](./crates/match-raft/proto/market_data.proto). `serve_market_data` uses its own port, separate from Raft.

| Way | Interface | Content |
|---|---|---|
| Push changes | `Subscribe` | Public trades, and the current total and order count of each changed price. A count of 0 removes the price |
| Pull the full book | `GetDepth` | All prices, and `seq`, the last market data number included |

- **Own numbering**　Market data of each contract is numbered from 1 without gaps, independent of the event `seq`. Every replica counts, and the counter is part of the snapshot and the state hash. A restarted node continues the numbers, and all nodes use the same ones, so a client can move between nodes.
- **Alignment**　A client subscribes first, then pulls the full book, drops changes numbered up to `seq` and continues from `seq + 1`. Numbers within one subscription have no gaps. If there is a gap after moving to another node, pull again.
- **Interruptions**　Changes are neither kept nor resent. When the node installs a snapshot, becomes leader or shuts down, the subscription ends with `ABORTED`, and the client subscribes and pulls again. When the node loses the leader the subscription stays open without new data, so monitor how far nodes lag.
- **Slow clients**　A subscription ends once `subscriber_backlog` changes are waiting, 65,536 by default. Matching and other subscriptions are not affected.
- **Not on the leader**　The leader answers both calls with `UNAVAILABLE`, and the client uses another node.
- **Limits**　Connections are plaintext without authentication, for internal services only. Beyond roughly 200,000 prices a client must raise its default receive limit of 4 MB. User subscriptions, merged pushes and depth limits belong to the market data service.

The deployment configuration assigns each use to a node. The engine does not elect one.

| Use | Node |
|---|---|
| Internal market makers | A dedicated Market Data Learner, or any Follower. A dedicated one is not interrupted by a failover and shares nothing with other market data clients |
| Market data service | Any Follower, switching to the other when disconnected |
| Snapshots | One dedicated Snapshot Learner. Voters never build snapshots |

A learner runs in its own process and can share a machine with a voter, so three machines are enough. Do not subscribe to market data on the Snapshot Learner, because every snapshot of a million orders pauses its pushes for about 0.1 s.

Code in the same process can also receive changes through the `MarketDataSink` callback, on a Market Data Learner only. It runs under the state machine lock, so it must not block or call `depth`.

### Failover

- Every voter matches as soon as an entry is committed, without waiting for the MQ. The MQ decides when events arrive, never what was matched.
- At the start of its term a new leader resends the events in `pending` without matching again. The time depends only on how many are unconfirmed.
- An old leader does not roll back its books, because it only executed committed entries.
- Messages carry the term of the sender, and an old Relay stops when it sees a higher term. A network partition or a lost ack can still cause resends.
- Replay at startup and snapshot installation deliver nothing. Resending starts after an election win.

### Transport between nodes

Nodes talk over gRPC, defined in [raft_transport.proto](./crates/match-raft/proto/raft_transport.proto). Payloads are Raft messages in MessagePack and change with the Raft types. Replication, heartbeats and snapshots use one connection each, shared by all groups.

| Case | Handling |
|---|---|
| A call times out or is cancelled | Only its stream is reset. The peer may have processed it |
| The connection breaks | Open requests fail, and the next one reconnects |
| The network goes silent | A PING every second, reconnect after 3 s without an answer |
| A snapshot is damaged or incomplete | The receiver checks the SHA-256 before installing, and the sender starts over |

A message is limited to 256 MiB and a snapshot to 8 GiB. Requests that carry log entries are split at about 65,536 commands and time out after a fixed 5 s instead of the heartbeat interval, otherwise a lagging node would time out again and again and never catch up. `install_snapshot_timeout_ms` is 5,000 ms by default and covers transfer, decoding, rebuilding and writing to disk, so raise it for larger books. Connections are plaintext and unauthenticated, so deploy only in an isolated network.

### Performance trade-offs

The project is at an early stage. It uses gRPC to get features and recovery right first and does not aim for the extreme latency of Aeron and similar libraries yet.

| Part | Now | Possible replacement |
|---|---|---|
| Between machines | gRPC over kernel TCP, every message is encoded and decoded | Aeron UDP with SBE, which needs no decoding step |
| Between processes on one machine | Also gRPC, over loopback | Aeron IPC, zero-copy through shared memory |
| Disk | Each batch is synced before it is acknowledged | Page cache only, relying on the replicas. This is the Aeron Cluster default and loses data if most nodes lose power together |
| Threads | tokio's multi-threaded scheduler | Pinned threads that busy-wait |

On one machine an order takes about 1.4 ms from submit to reply. One WAL sync takes about 0.8 ms of that, while one gRPC push takes only about 15 µs, so the disk path comes before the transport. The transport lives only in `network.rs` and `market_data.rs`. Replacing it does not affect the books, the log or recovery.

## 2. Storage and recovery

Each group owns the directory `node-<node_id>-market-<group_id>`.

| File | Content |
|---|---|
| `group.meta` | Node, group, role and digest. The node refuses to start if it is missing or does not match the WAL |
| `wal/` | Segmented append-only log of `raft-log`, purged by whole segments |
| `snapshot.bin` | The latest snapshot. Written to a temporary file, synced, atomically renamed, then the directory is synced |

`shutdown()` waits until all WAL reads and writes end. The directory can be reopened as soon as it returns.

### Snapshots

A snapshot covers the log up to S and has a confirmed watermark W. It holds all order books executed up to S, the unconfirmed events in `(W, S]`, and the log ID and membership at S.

Building a snapshot of a million orders holds the lock for more than 0.1 s, so only the **Snapshot Learner** builds them and the leader is not affected. It checks every second and builds when there are new entries and either condition holds.

| `SnapshotSchedule` | Default | Basis |
|---|---|---|
| `wal_bytes` | 128 MiB | About 1 s of replay |
| `max_interval` | 5 min | Bounds the replay of quiet groups |

It also builds once right after a restart that replayed beyond the local snapshot. `snapshot_schedule = None` turns automatic builds off.

**Format**　`MATCH-SNAPSHOT-5`, metadata, a zstd body and a final SHA-256. Disk, S3 and node transfers use the same bytes. Orders are sorted by price and FIFO, and every 1,024 fixed 56-byte rows are regrouped by byte column. This shrinks a million orders from 58 MB to 12 MB.

**Verify, then publish**　The learner reads the bytes back with the recovery decoder before writing them. It checks that the group and rules match, `W <= S`, the unconfirmed events have contiguous indices and sequences, every order is valid and the book is not crossed, and that the result equals the frozen state field by field. On any failure the group on this learner stops and the published snapshot stays.

### S3

Each group has one object, `<prefix>/market-<group_id>.snapshot`, whose metadata `log-index` records S. Each cluster uses its own prefix, and a rebuilt cluster needs a new one. `bootstrap_group` generates a random cluster ID and writes it to the membership and the WAL. Nodes use it to refuse snapshots from other clusters.

1. The learner writes to disk first. A background task then uploads and retries until it succeeds. After a restart it publishes the local snapshot again.
2. Uploads overwrite conditionally by ETag and skip with a warning if the object is already newer, so a late upload cannot replace a newer recovery point.
3. Voters check every 5 seconds. They adopt a snapshot only if it is newer than the local one, the node has applied up to S, and the checksum, digest, log ID and membership all match. The WAL is purged only after it is on disk.

Before the first upload the object does not exist. Without `s3:ListBucket` S3 answers 403 instead of 404, which is retried as an error forever.

### Restart and installation

| Local state | Behaviour |
|---|---|
| Snapshot intact and covers the purged log | Used directly, S3 is not needed |
| No snapshot, complete WAL | Replay the WAL |
| Log purged, snapshot missing, damaged or too old | Fetch the latest snapshot from S3, then replay the WAL |
| Same, but S3 is down, or its snapshot is from another cluster, does not match the WAL or is newer than the locally committed log | Refuse to start. Resync from a healthy replica |

If a lagging node needs log entries that were purged, the leader forwards its own snapshot. The learner does not have to be online.

## 3. Order book

`OrderBook` consists of preallocated 64-byte order slots, a `BTreeMap<Price, PriceLevel>` per side, an order ID index, recent order IDs and open-order counts per user.

- Prices are `i64`, quantities `u64`, level totals and notionals `u128`.
- Orders at one price form a doubly linked list of slot indices. New orders join the tail, fills take the head, cancels unlink in O(1).
- Recent order IDs are stored per minute in Roaring bitmaps. Snapshots share the read-only buckets.
- Open-order counts are not part of snapshots or the state hash. They are rebuilt from the resting orders.

Each command returns a `RaftResponse` with `rejection`, `trades_executed` and `last_seq`. Business rejections also produce ordered events. Rejections at the entry happen before replication and produce none.

### Trading rules

**Market orders** run as IOC with a protection price. For buys it is `ask1 × (10000 + bps) / 10000` rounded down to a tick, for sells `bid1 × (10000 − bps) / 10000` rounded up, and the stricter of it and `price_limit` applies. The reference price is computed once. An empty opposite side is a rejection.

**Self-trades** always cancel the own resting order, matched by `user_id`. The taker keeps its quantity and continues with the next order. The cancel reason is `SelfTradePrevention`.

**The FOK pre-check** looks only at the first `max_fok_makers` orders within the limit price, 1,000 by default. Own orders use up a place but do not count as liquidity. If N orders are not enough and more follow, the result is `MakerLimitExceeded`, otherwise `FokInsufficientLiquidity`.

**Open orders per user** are limited by `max_open_orders_per_user`, 500 by default for both sides together, and released on a full fill or cancel. A user at the limit can still take. An unfilled GTC or PostOnly order is rejected and a partly filled GTC order loses its remainder, both with `OpenOrderLimitExceeded`.

The other rules are `tick_size`, `qty_step`, `min_qty`, `max_limit_qty`, `max_market_qty`, `min_notional` and `max_slippage_bps`. The defaults are loose, so set them per contract.

### Order time and deduplication

The gateway supplies trusted timestamps and keeps `order_id` unique within a contract. A retry must keep every parameter.

| Case | Result |
|---|---|
| Timestamp more than 5 s ahead of the receiving node | `FutureTimestamp` before queueing, not checked in WAL replay |
| Timestamp more than 10 minutes before the latest minute of the contract | `StaleOrder` |
| Order ID still in the book or seen within the window | `DuplicateOrderId` |

The window is the current minute plus the 10 before it and moves with the order times of the contract. An order ID is registered before the other business checks, so rejected orders use up their ID too.

**When the result is unknown**, a duplicate, stale or entry rejection only says that this attempt did not run. It says nothing about the original order.

1. Look up `(contract_id, order_id)` in the event stream, at least up to the `last_seq` of the response. For trades check both the maker and the taker side.
2. Retry unchanged only if the original order is still wanted and may run now for the first time.
3. Never replace the timestamp or order ID automatically. An order with a new ID may fill at once.

The bitmap size depends on how IDs are spread. For a million IOC orders, sequential IDs take about 0.23 MB, snowflake IDs with milliseconds shifted by 22 bits about 43 MB, and random 64-bit IDs about 254 MB.

## 4. Observability

`node.telemetry.snapshot()` returns the histograms and counters of every group. Benchmark reports use the same data. Phases overlap, so their P99 values cannot be added.

| Field | Scope |
|---|---|
| `contract_submit_ns` | From submission to reply, per contract |
| `queue_wait_ns`, `raft_write_ns` | Queue time of the first command of a round, and from the write to the last reply |
| `replication_rpc_ns`, `wal_flush_ns` | Replication round trip and WAL flush |
| `commit_to_apply_ns`, `match_batch_ns` | From commit to the start of matching on the leader, and matching one batch |
| `relay_deliver_ns`, `watermark_rt_ns` | Delivery ack and watermark write |
| `snapshot_freeze_ns`, `snapshot_build_ns`, `snapshot_rpc_ns` | Copy under the lock, full build and installation |
| `downstream_backlog_bytes`, `downstream_session_failures`, `*_rejected`, `write_errors` | Backlog, failed sessions, entry rejections and failed writes |

In production, monitor unconfirmed bytes, watermark lag, WAL growth, the recovery point and free disk space.

## 5. Verification

The repository has only E2E tests and no unit tests. Every node runs real OpenRaft, gRPC and WAL. The downstream, S3 and Kafka are mocks with fault injection.

| Tests | Coverage |
|---|---|
| `cluster/books.rs` | A table of matching rules, with every event checked live, after a snapshot and after a restart |
| `cluster/groups.rs`, `retries.rs`, `partial_commit.rs` | Shared batches, backpressure, config conflicts, retries, failover after only a prefix was replicated |
| `cluster/relay.rs`, `election.rs` | Pipelining and resends, backlog limits, unconfirmed trades across two failovers, snapshots and Followers ahead of a stalled Leader |
| `cluster/chaos.rs` | Random partitions, failovers, restarts and MQ outages under concurrent load. Every event, reply and state hash is then checked against a single book |
| `cluster/snapshot.rs`, `large_snapshot.rs`, `learners.rs`, `process.rs` | Scheduling, publication, damaged snapshots, S3 outages, installing a million orders, killing the learner, catching up on missed market data with the full book |
| `cluster/market_data.rs` | Subscribing and pulling while orders arrive, equal numbers on every node, subscriptions ending on snapshot install, failover and shutdown, continuing on another node, slow clients |
| `cluster/transport.rs` | Late replies, broken and silent connections, damaged snapshot streams, a Follower behind a slow link catching up in steps |
| `match-kafka/tests/kafka.rs` | Broker outages and hangs, permanently rejected messages, isolated leaders. The mock does not check idempotent sequences, so there is also a test for real clusters, ignored by default |

## 6. Code layout

| Location | Responsibility |
|---|---|
| `match-core` | Order book, commands, events and state hash |
| `match-raft` | Batching, delivery, state machine, WAL, snapshots, S3, transport between nodes, the market data interface and metrics |
| `match-events`, `match-kafka` | Protobuf codec for events and the Kafka adapter |
| `match-bench` | `demo`, `bench` and the E2E tests |
