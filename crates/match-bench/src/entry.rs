use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use anyhow::{Result, bail};
use futures::stream::poll_fn;
use match_core::{ContractId, MatchCommand, RaftResponse, RejectReason};
use match_events::Wire;
use match_raft::CommandBatcher;
use match_raft::order_entry::proto::order_entry_client::OrderEntryClient;
use match_raft::order_entry::proto::order_reply::Result as Outcome;
use match_raft::order_entry::proto::{Executed, Failure, OrderReply, OrderRequest};
use parking_lot::Mutex;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::sync::oneshot;

type Waiting = Mutex<HashMap<u64, oneshot::Sender<OrderReply>>>;

pub struct Desk {
    requests: UnboundedSender<OrderRequest>,
    waiting: Arc<Waiting>,
    sent: AtomicU64,
}

impl Desk {
    pub async fn open(addr: SocketAddr) -> Result<Self> {
        let (requests, mut queue) = unbounded_channel();
        let mut client = OrderEntryClient::connect(format!("http://{addr}")).await?;
        let opened = client.submit(poll_fn(move |cx| queue.poll_recv(cx)));
        let mut replies = opened.await?.into_inner();
        let waiting = Arc::new(Waiting::default());
        let answered = waiting.clone();
        tokio::spawn(async move {
            while let Ok(Some(reply)) = replies.message().await {
                if let Some(caller) = answered.lock().remove(&reply.request_id) {
                    let _ = caller.send(reply);
                }
            }
            answered.lock().clear();
        });
        Ok(Self {
            requests,
            waiting,
            sent: AtomicU64::new(0),
        })
    }

    async fn submit(&self, contract_id: ContractId, cmd: MatchCommand) -> Result<RaftResponse> {
        let request_id = self.sent.fetch_add(1, Relaxed);
        let (caller, reply) = oneshot::channel();
        self.waiting.lock().insert(request_id, caller);
        self.requests.send(OrderRequest {
            request_id,
            contract_id,
            command: Some(cmd.into()),
        })?;
        match reply.await?.result {
            Some(Outcome::Executed(Executed {
                log_index,
                last_seq,
                trades,
                reject_reason,
            })) => Ok(RaftResponse {
                applied_log_index: log_index,
                last_seq,
                trades_executed: trades,
                rejection: match reject_reason {
                    0 => None,
                    reason => Some(RejectReason::decode(reason)?),
                },
            }),
            Some(Outcome::Failed(failure)) => bail!("{:?}", Failure::try_from(failure)?),
            None => bail!("empty reply"),
        }
    }
}

#[derive(Clone)]
pub enum Target {
    Queue(CommandBatcher),
    Stream(Arc<Desk>),
}

impl Target {
    pub async fn submit(&self, contract: ContractId, cmd: MatchCommand) -> Result<RaftResponse> {
        match self {
            Self::Queue(batcher) => Ok(batcher.submit(contract, cmd).await?),
            Self::Stream(desk) => desk.submit(contract, cmd).await,
        }
    }
}
