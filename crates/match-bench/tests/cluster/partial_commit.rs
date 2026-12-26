use match_raft::TypeConfig;
use match_raft::network::Rpc;
use match_raft::network::proto::raft_transport_client::RaftTransportClient;
use match_raft::network::proto::raft_transport_server::{RaftTransport, RaftTransportServer};
use match_raft::network::proto::{RaftReply, RaftRequest};
use openraft::EntryPayload;
use openraft::alias::EntryOf;
use tokio::sync::Notify;
use tonic::transport::{Channel, Endpoint, Server, server::TcpIncoming};
use tonic::{Request, Response, Status, Streaming};

use super::*;

struct PrefixOnly {
    peer: RaftTransportClient<Channel>,
    armed: AtomicBool,
    cut: AtomicBool,
    copied: Notify,
}

struct Proxy(Arc<PrefixOnly>);

fn contract_of(entry: &EntryOf<TypeConfig>) -> Option<u32> {
    match entry.payload {
        EntryPayload::Normal(RaftPayload::Batch { contract_id, .. }) => Some(contract_id),
        _ => None,
    }
}

#[tonic::async_trait]
impl RaftTransport for Proxy {
    async fn call(&self, request: Request<RaftRequest>) -> Result<Response<RaftReply>, Status> {
        let link = &self.0;
        let mut request = request.into_inner();
        if link.armed.load(SeqCst)
            && let Rpc::AppendEntries(mut rpc) = rmp_serde::from_slice(&request.payload).unwrap()
            && let contracts = rpc.entries.iter().map(contract_of)
            && let Some(at) = contracts
                .collect::<Vec<_>>()
                .iter()
                .position(|&c| c == Some(7))
        {
            assert_eq!(contract_of(&rpc.entries[at + 1]), Some(8));
            rpc.entries.truncate(at + 1);
            request.payload = rmp_serde::to_vec(&Rpc::AppendEntries(rpc)).unwrap().into();
            if !link.cut.swap(true, SeqCst) {
                link.peer.clone().call(request).await?;
                link.copied.notify_one();
            }
            return Err(Status::unavailable("reply lost after prefix"));
        }
        if link.cut.load(SeqCst) {
            return Err(Status::unavailable("cut"));
        }
        link.peer.clone().call(request).await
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
    let (net, mq) = (Net::new().listing(two_books()), Mq::new());
    let paired = |opts: &mut GroupOptions| {
        opts.batcher_config.max_batch_size = 2;
        opts.batcher_config.max_batch_wait = Duration::from_millis(50);
    };
    let nodes = net.start(VOTERS, paired, |_| mq.clone()).await;
    let all = groups(&nodes);
    let [from, to, spare] = ring(&all).await;
    let [old, next, other] = [from, to, spare].map(|i| all[i]);

    let addr = net.peers.lock()[&next.node_id].addr;
    let peer = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    let link = Arc::new(PrefixOnly {
        peer: RaftTransportClient::new(peer.connect_lazy()),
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
    tokio::join!(biased; old.on(7, ask), old.on(8, ask));
    old.settle(&nodes).await;
    other.elect(false);
    old.elect(false);
    let dead = "127.0.0.1:1";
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
        next.check_on(7, buy, Some(DuplicateOrderId), 0).await;
        next.check_on(8, buy, None, 1).await;
        let addr = net.peers.lock()[&old.node_id].addr;
        nodes[to].router.add_peer(old.node_id, addr);
    };
    let ((first, second), ()) = tokio::join!(pending, failover);
    if let Ok(r) = first {
        assert_eq!((r.reject_reason, r.trades), (None, 1));
    }
    assert_eq!(second, Err(Failure::OutcomeUnknown));
    next.settle(&nodes).await;
    assert_eq!(mq.only("trade 777").len(), 2);
    stop(nodes).await;
}
