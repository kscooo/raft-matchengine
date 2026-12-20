use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use tokio::sync::{mpsc, oneshot};

use crate::{GatewayError, Key, MAX_COUNTER, NewOrder, OrderStatus, order_id};

const BLOCK: u64 = 4096;
const GROUP_SIZE: usize = 256;

pub(super) enum Action {
    Lookup(Key),
    Prepare(u16, Option<Key>, NewOrder),
    Finish(Key, OrderStatus),
}

type Answer = Result<Option<OrderStatus>, GatewayError>;

struct Job {
    action: Action,
    reply: oneshot::Sender<Answer>,
}

pub(super) struct Store(mpsc::Sender<Job>);

fn failure(e: impl std::fmt::Display) -> GatewayError {
    GatewayError::Storage(e.to_string())
}

impl Store {
    pub(super) fn open(path: &Path) -> Result<Self, GatewayError> {
        let mut db = Connection::open(path).map_err(failure)?;
        db.busy_timeout(Duration::from_secs(5)).map_err(failure)?;
        let mode: String = db
            .query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))
            .map_err(failure)?;
        if mode != "wal" {
            return Err(failure("order store requires a disk WAL"));
        }
        db.execute_batch("PRAGMA synchronous=FULL;")
            .map_err(failure)?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(failure)?;
        let version: u32 = tx
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .map_err(failure)?;
        match version {
            0 => tx
                .execute_batch(
                    "CREATE TABLE counters(
                        shard INTEGER PRIMARY KEY,
                        high INTEGER NOT NULL CHECK(high BETWEEN 1 AND 281474976710655)
                    );
                    CREATE TABLE orders(
                        contract INTEGER NOT NULL, account BLOB NOT NULL, client TEXT NOT NULL,
                        order_id BLOB NOT NULL UNIQUE, timestamp_ns INTEGER NOT NULL,
                        request BLOB NOT NULL, response BLOB,
                        PRIMARY KEY(contract, account, client)
                    ) WITHOUT ROWID;
                    PRAGMA user_version=1;",
                )
                .map_err(failure)?,
            1 => {}
            _ => return Err(failure("unsupported order store version")),
        }
        tx.commit().map_err(failure)?;
        let (tx, mut rx) = mpsc::channel::<Job>(8192);
        std::thread::Builder::new()
            .name("order-store".into())
            .spawn(move || {
                let mut counters = BTreeMap::new();
                let mut jobs = Vec::with_capacity(GROUP_SIZE);
                while let Some(first) = rx.blocking_recv() {
                    jobs.push(first);
                    while jobs.len() < GROUP_SIZE {
                        let Ok(job) = rx.try_recv() else { break };
                        jobs.push(job);
                    }
                    match commit(&mut db, &mut counters, &jobs) {
                        Ok(answers) => {
                            for (job, answer) in jobs.drain(..).zip(answers) {
                                let _ = job.reply.send(answer);
                            }
                        }
                        Err(err) => {
                            counters.clear();
                            for job in jobs.drain(..) {
                                let _ = job.reply.send(Err(failure(&err)));
                            }
                        }
                    }
                }
            })
            .map_err(failure)?;
        Ok(Self(tx))
    }

    pub(super) async fn run(&self, action: Action) -> Answer {
        let (reply, rx) = oneshot::channel();
        self.0
            .send(Job { action, reply })
            .await
            .map_err(|_| GatewayError::Closed)?;
        rx.await.map_err(|_| GatewayError::Closed)?
    }
}

#[derive(Default)]
struct Counter {
    issued: u64,
    high: u64,
}

impl Counter {
    fn next(&mut self, tx: &Transaction<'_>, shard: u16) -> Result<u64, GatewayError> {
        if self.issued == self.high {
            let old = u64::try_from(
                tx.query_row("SELECT high FROM counters WHERE shard=?1", [shard], |r| {
                    r.get::<_, i64>(0)
                })
                .optional()
                .map_err(failure)?
                .unwrap_or(0),
            )
            .map_err(failure)?;
            if old >= MAX_COUNTER {
                return Err(GatewayError::Exhausted(shard));
            }
            self.issued = old;
            self.high = (old + BLOCK).min(MAX_COUNTER);
            tx.execute(
                "INSERT INTO counters(shard,high) VALUES(?1,?2)
                 ON CONFLICT(shard) DO UPDATE SET high=excluded.high",
                params![shard, i64::try_from(self.high).map_err(failure)?],
            )
            .map_err(failure)?;
        }
        self.issued += 1;
        order_id(shard, self.issued)
    }
}

fn commit(
    db: &mut Connection,
    counters: &mut BTreeMap<u16, Counter>,
    jobs: &[Job],
) -> Result<Vec<Answer>, GatewayError> {
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(failure)?;
    let mut results = Vec::with_capacity(jobs.len());
    for job in jobs {
        match process(&tx, counters, &job.action) {
            Err(e @ GatewayError::Storage(_)) => return Err(e),
            other => results.push(other),
        }
    }
    tx.commit().map_err(failure)?;
    Ok(results)
}

fn lookup(tx: &Transaction<'_>, key: &Key, request: Option<&NewOrder>) -> Answer {
    let mut stmt = tx
        .prepare_cached(
            "SELECT order_id,timestamp_ns,request,response FROM orders
             WHERE contract=?1 AND account=?2 AND client=?3",
        )
        .map_err(failure)?;
    let mut rows = stmt
        .query(params![
            key.contract_id,
            key.user_id.to_be_bytes(),
            key.client_order_id
        ])
        .map_err(failure)?;
    let Some(row) = rows.next().map_err(failure)? else {
        return Ok(None);
    };
    if let Some(req) = request {
        let stored: Vec<u8> = row.get(2).map_err(failure)?;
        if stored != bincode::serialize(req).map_err(failure)? {
            return Err(GatewayError::Conflict);
        }
    }
    let data: Option<Vec<u8>> = row.get(3).map_err(failure)?;
    Ok(Some(OrderStatus {
        order_id: u64::from_be_bytes(row.get(0).map_err(failure)?),
        timestamp_ns: u64::try_from(row.get::<_, i64>(1).map_err(failure)?).map_err(failure)?,
        response: data
            .map(|v| bincode::deserialize(&v))
            .transpose()
            .map_err(failure)?,
    }))
}

fn process(tx: &Transaction<'_>, counters: &mut BTreeMap<u16, Counter>, action: &Action) -> Answer {
    match action {
        Action::Lookup(key) => lookup(tx, key, None),
        Action::Prepare(shard, key, request) => {
            if let Some(key) = key
                && let Some(saved) = lookup(tx, key, Some(request))?
            {
                return Ok(Some(saved));
            }
            let order_id = counters.entry(*shard).or_default().next(tx, *shard)?;
            let timestamp_ns = u64::try_from(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(failure)?
                    .as_nanos(),
            )
            .map_err(failure)?;
            if let Some(k) = key {
                tx.prepare_cached(
                    "INSERT INTO orders(contract,account,client,order_id,timestamp_ns,request)
                     VALUES(?1,?2,?3,?4,?5,?6)",
                )
                .map_err(failure)?
                .execute(params![
                    k.contract_id,
                    k.user_id.to_be_bytes(),
                    k.client_order_id,
                    order_id.to_be_bytes(),
                    i64::try_from(timestamp_ns).map_err(failure)?,
                    bincode::serialize(request).map_err(failure)?,
                ])
                .map_err(failure)?;
            }
            Ok(Some(OrderStatus {
                order_id,
                timestamp_ns,
                response: None,
            }))
        }
        Action::Finish(k, status) => {
            let receipt = status.response.ok_or_else(|| failure("missing receipt"))?;
            let changed = tx
                .prepare_cached(
                    "UPDATE orders SET response=?1
                 WHERE contract=?2 AND account=?3 AND client=?4 AND order_id=?5
                 AND response IS NULL",
                )
                .map_err(failure)?
                .execute(params![
                    bincode::serialize(&receipt).map_err(failure)?,
                    k.contract_id,
                    k.user_id.to_be_bytes(),
                    k.client_order_id,
                    status.order_id.to_be_bytes(),
                ])
                .map_err(failure)?;
            if changed != 1 {
                return Err(failure("invalid order completion"));
            }
            Ok(Some(status.clone()))
        }
    }
}
