use super::*;
use match_raft::config::Entry;
use match_raft::network::Rpc;
use match_raft::network::proto::raft_transport_client::RaftTransportClient;
use match_raft::network::proto::raft_transport_server::{RaftTransport, RaftTransportServer};
use match_raft::network::proto::{RaftReply, RaftRequest};
use openraft::EntryPayload;
use tokio::sync::Notify;
use tonic::transport::{Channel, Server, server::TcpIncoming};
use tonic::{Request, Response, Status, Streaming};

struct PrefixOnly {
    peer: RaftTransportClient<Channel>,
    armed: AtomicBool,
    cut: AtomicBool,
    copied: Notify,
}

struct Proxy(Arc<PrefixOnly>);

fn contract_of(entry: Option<&Entry>) -> Option<u32> {
    match &entry?.payload {
        EntryPayload::Normal(RaftPayload::Batch { contract_id, .. }) => Some(*contract_id),
        _ => None,
    }
}

#[tonic::async_trait]
impl RaftTransport for Proxy {
    async fn call(&self, request: Request<RaftRequest>) -> Result<Response<RaftReply>, Status> {
        let link = &self.0;
        let lost = || Status::unavailable("reply lost after prefix");
        if link.cut.load(SeqCst) {
            return Err(lost());
        }
        let mut request = request.into_inner();
        let mut truncated = false;
        if link.armed.load(SeqCst)
            && let Rpc::AppendEntries(mut rpc) = rmp_serde::from_slice(&request.payload).unwrap()
        {
            let first = |e: &Entry| contract_of(Some(e)) == Some(7);
            if let Some(at) = rpc.entries.iter().position(first) {
                assert_eq!(contract_of(rpc.entries.get(at + 1)), Some(8));
                rpc.entries.truncate(at + 1);
                let payload = rmp_serde::to_vec(&Rpc::AppendEntries(rpc)).unwrap();
                request.payload = payload.into();
                link.cut.store(true, SeqCst);
                truncated = true;
            }
        }
        let reply = link.peer.clone().call(request).await?;
        if truncated {
            link.copied.notify_one();
            return Err(lost());
        }
        Ok(reply)
    }

    async fn install_snapshot(
        &self,
        _: Request<Streaming<RaftRequest>>,
    ) -> Result<Response<RaftReply>, Status> {
        Err(Status::unimplemented("no snapshots here"))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_replicated_prefix_survives_election_and_retry_fills_missing_contract_once() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let configure = |opts: &mut GroupOptions| {
        opts.contracts = two_books();
        opts.batcher_config.max_batch_size = 2;
        opts.batcher_config.max_batch_wait = Duration::from_millis(50);
    };
    let nodes = net.start(VOTERS, configure, |_| mq.clone()).await;
    let all = groups(&nodes);
    let [from, to, spare] = ring(&all).await;
    let [old, next, other] = [from, to, spare].map(|i| all[i]);

    let addr = net.peers.lock()[&next.node_id].addr;
    let peer = tonic::transport::Endpoint::from_shared(format!("http://{addr}"));
    let link = Arc::new(PrefixOnly {
        peer: RaftTransportClient::new(peer.unwrap().connect_lazy()),
        armed: AtomicBool::new(false),
        cut: AtomicBool::new(false),
        copied: Notify::new(),
    });
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let service = RaftTransportServer::new(Proxy(link.clone()));
    let server = Server::builder().add_service(service);
    tokio::spawn(server.serve_with_incoming(incoming));
    nodes[from].router.add_peer(next.node_id, addr);

    let ask = gtc(1, Ask, 100, 20);
    let (a, b) = tokio::join!(biased; old.on(7, ask), old.on(8, ask));
    assert_eq!(a.applied_log_index + 1, b.applied_log_index);
    old.settle(&nodes).await;

    other.elect(false);
    old.elect(false);
    let dead = "127.0.0.1:1".parse().unwrap();
    nodes[from].router.add_peer(other.node_id, dead);
    link.armed.store(true, SeqCst);
    let buy = place(777, Bid, 100, 10, Ioc);
    let pending = async { tokio::join!(biased; old.try_on(7, buy), old.try_on(8, buy)) };
    let failover = async {
        timeout(WAIT, link.copied.notified()).await.unwrap();
        nodes[to].router.add_peer(old.node_id, dead);
        next.leads().await;
        wait_until!(next.depth(7).1 == [(100, 10)]);
        assert_eq!(next.depth(8).1, [(100, 20)]);
        let (a, b) = tokio::join!(biased;
            next.check_on(7, buy, Some(DuplicateOrderId), 0),
            next.check_on(8, buy, None, 1),
        );
        assert_eq!(a.applied_log_index + 1, b.applied_log_index);
        let addr = net.peers.lock()[&old.node_id].addr;
        nodes[to].router.add_peer(old.node_id, addr);
    };
    let (replies, ()) = tokio::join!(timeout(WAIT * 2, pending), failover);
    let (first, second) = replies.unwrap();
    if let Ok(r) = first {
        assert_eq!((r.rejection, r.trades_executed), (None, 1));
    }
    assert!(second.is_err());
    next.settle(&nodes).await;
    for contract in [7, 8] {
        assert_eq!(next.depth(contract).1, [(100, 10)]);
    }
    assert_eq!(only("trade 777", &mq).len(), 2);
    stop(nodes).await;
}
