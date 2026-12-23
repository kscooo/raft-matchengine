use std::sync::atomic::AtomicUsize;
use std::time::Instant;

use match_raft::config::{Entry, LogId, TypeConfig, Vote};
use match_raft::network::proto::RaftRequest;
use match_raft::network::proto::raft_transport_client::RaftTransportClient;
use match_raft::network::{AppendReply, Lane, PeerInfo, Rpc};
use openraft::EntryPayload;
use openraft::entry::RaftEntry;
use openraft::raft::{AppendEntriesRequest, VoteRequest, VoteResponse};
use serde::de::DeserializeOwned;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};
use tonic::Code::{self, DataLoss, InvalidArgument};

use super::*;

const LIMIT: Duration = Duration::from_secs(4);
const PAUSE: Duration = Duration::from_millis(150);
const MIB: usize = 1 << 20;
const FILL: u8 = 42;

#[derive(Default)]
struct Link {
    accepted: AtomicUsize,
    uploaded: AtomicUsize,
    flip: AtomicBool,
    hold_uploads: watch::Sender<usize>,
    hold_replies: watch::Sender<usize>,
    cut: watch::Sender<usize>,
    pace: Duration,
}

impl Link {
    async fn open(self, addr: SocketAddr) -> (SocketAddr, Arc<Self>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (proxy, link) = (listener.local_addr().unwrap(), Arc::new(self));
        tokio::spawn(link.clone().serve(listener, addr));
        (proxy, link)
    }

    async fn copy(&self, id: usize, up: bool, mut from: OwnedReadHalf, mut to: OwnedWriteHalf) {
        let hold = if up {
            &self.hold_uploads
        } else {
            &self.hold_replies
        };
        let mut held = hold.subscribe();
        let mut buf = vec![0; 64 * 1024];
        while let Ok(n @ 1..) = from.read(&mut buf).await {
            held.wait_for(|&last| id > last).await.unwrap();
            if up {
                sleep(self.pace).await;
                self.uploaded.fetch_add(n, SeqCst);
                self.damage(&mut buf[..n]);
            }
            if to.write_all(&buf[..n]).await.is_err() {
                return;
            }
        }
    }

    fn damage(&self, data: &mut [u8]) {
        let mut body = data.windows(1024);
        if self.flip.load(SeqCst)
            && let Some(at) = body.position(|w| w.iter().all(|&b| b == FILL))
        {
            data[at + 512] ^= 1;
            self.flip.store(false, SeqCst);
        }
    }

    async fn serve(self: Arc<Self>, listener: TcpListener, addr: SocketAddr) {
        loop {
            let (client, _) = listener.accept().await.unwrap();
            let id = self.accepted.fetch_add(1, SeqCst) + 1;
            let link = self.clone();
            tokio::spawn(async move {
                let peer = TcpStream::connect(addr).await.unwrap();
                let (from_client, to_client) = client.into_split();
                let (from_peer, to_peer) = peer.into_split();
                let mut cut = link.cut.subscribe();
                tokio::select! {
                    _ = link.copy(id, true, from_client, to_peer) => {}
                    _ = link.copy(id, false, from_peer, to_client) => {}
                    _ = cut.wait_for(|&last| id <= last) => {}
                }
            });
        }
    }
}

fn sealed(len: usize) -> Vec<u8> {
    let header = (7u32, [0u8; 32], 0u64, SnapshotMeta::default());
    let mut data = b"MATCH-SNAPSHOT-5\n".to_vec();
    bincode::serialize_into(&mut data, &header).unwrap();
    data.resize(data.len() + len, FILL);
    let checksum = Sha256::digest(&data);
    data.extend(checksum);
    data
}

struct Remote {
    _dir: TempDir,
    node: MultiRaftNode,
    addr: SocketAddr,
    link: Arc<Link>,
    router: GrpcRouter,
}

impl Remote {
    async fn start(groups: &[u32]) -> Self {
        let dir = tempdir().unwrap();
        let mut node = node(2);
        for &id in groups {
            let contracts = [(id, ContractRules::default())].into();
            let opts = GroupOptions::new(id, contracts, Voter, dir.path());
            let added = node.add_contract_group(opts, Some(MemoryDownstream::new()), None);
            added.await.unwrap();
        }
        let served = node.serve("127.0.0.1:0".parse().unwrap()).await;
        let addr = served.unwrap().0;
        let (proxy, link) = Link::default().open(addr).await;
        let router = GrpcRouter::default();
        router.add_peer(2, proxy);
        Self {
            _dir: dir,
            node,
            addr,
            link,
            router,
        }
    }

    async fn call<T: DeserializeOwned>(
        &self,
        lane: Lane,
        group: u32,
        rpc: Rpc,
        ttl: Duration,
    ) -> Result<T, String> {
        let reply = self.router.call(2, lane, group, rpc, ttl).await;
        reply.map_err(|e| e.to_string())
    }

    async fn vote(&self, group: u32, term: u64, ttl: Duration) -> Result<Vote, String> {
        let rpc = Rpc::Vote(VoteRequest::new(Vote::new(term, 1), None));
        let reply = self.call(Lane::Replication, group, rpc, ttl).await;
        reply.map(|r: VoteResponse<TypeConfig>| r.vote)
    }

    async fn info(&self, group: u32) -> PeerInfo {
        let reply = self.call(Lane::Snapshot, group, Rpc::PeerInfo, LIMIT);
        reply.await.unwrap()
    }

    async fn stale_snapshot(&self, group: u32, len: usize) -> Result<Vote, String> {
        let (vote, data) = (Vote::new_committed(1, 1), sealed(len).into());
        let sent = self.router.install_snapshot(2, group, vote, data, LIMIT);
        Ok(sent.await.map_err(|e| e.to_string())?.vote)
    }

    async fn promise(&self, vote: Vote) {
        let raft = &self.node.group(7).unwrap().raft;
        raft.vote(VoteRequest::new(vote, None)).await.unwrap();
    }

    async fn cut_during<T>(&self, call: impl Future<Output = Result<T, String>>) {
        let cut = async {
            sleep(PAUSE).await;
            self.link.cut.send_replace(1);
        };
        let (reply, ()) = tokio::join!(timeout(LIMIT / 2, call), cut);
        let reply = reply.expect("the call outlived its connection");
        assert!(reply.is_err());
    }

    fn connections(&self) -> usize {
        self.link.accepted.load(SeqCst)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_replies_never_answer_a_newer_call() {
    for second in [7, 8] {
        let peer = Remote::start(&[7, 8]).await;
        assert_eq!(peer.vote(7, 10, LIMIT).await.unwrap(), Vote::new(10, 1));
        peer.link.hold_replies.send_replace(1);
        assert!(peer.vote(7, 11, PAUSE).await.is_err());
        let release = async {
            sleep(PAUSE).await;
            peer.link.hold_replies.send_replace(0);
        };
        let (reply, ()) = tokio::join!(peer.vote(second, 12, LIMIT), release);
        assert_eq!(reply.unwrap(), Vote::new(12, 1));
        assert_eq!(peer.connections(), 1);
        peer.node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_or_missing_group_does_not_disturb_the_shared_connection() {
    let peer = Remote::start(&[7, 8]).await;
    let vote = Vote::new(10, 1);
    peer.promise(vote).await;
    let (entered, ready) = oneshot::channel();
    let (release, proceed) = oneshot::channel();
    let stalled = &peer.node.group(7).unwrap().raft;
    let blocked = stalled.external_state_machine_request(move |_| {
        Box::pin(async move {
            let _ = entered.send(());
            let _ = proceed.await;
        })
    });
    blocked.await.unwrap();
    timeout(LIMIT, ready).await.unwrap().unwrap();

    let mut pending = Box::pin(peer.info(7));
    tokio::select! {
        r = &mut pending => panic!("unexpected early reply {r:?}"),
        r = peer.info(8) => assert_eq!(r.0, 2),
    }
    let before = peer.link.uploaded.load(SeqCst);
    let error = peer.stale_snapshot(9, 64 * MIB).await.unwrap_err();
    let sent = peer.link.uploaded.load(SeqCst) - before;
    assert!(error.contains("group 9 not found"), "{error}");
    assert!(sent < 48 * MIB, "sent {sent} bytes to a missing group");
    assert_eq!(peer.stale_snapshot(7, MIB + 13).await.unwrap(), vote);
    release.send(()).unwrap();
    assert_eq!(pending.as_mut().await.0, 2);
    drop(pending);
    assert_eq!(peer.connections(), 1);
    peer.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn damaged_snapshot_streams_are_rejected_until_an_intact_one_arrives() {
    let peer = Remote::start(&[7]).await;
    let vote = Vote::new(10, 1);
    peer.promise(vote).await;
    peer.link.flip.store(true, SeqCst);
    let error = peer.stale_snapshot(7, MIB + 13).await.unwrap_err();
    assert!(error.contains("checksum mismatch"), "{error}");
    assert!(!peer.link.flip.load(SeqCst));
    assert_eq!(peer.stale_snapshot(7, MIB + 13).await.unwrap(), vote);
    assert_eq!(peer.connections(), 1);

    peer.link.hold_uploads.send_replace(1);
    peer.cut_during(peer.stale_snapshot(7, 16 * MIB)).await;
    sleep(PAUSE).await;
    assert_eq!(peer.stale_snapshot(7, MIB + 13).await.unwrap(), vote);
    assert_eq!(peer.connections(), 2);

    let good = || rmp_serde::to_vec(&vote).unwrap();
    let short = sealed(13).split_off(1);
    let cut = sealed(13)[..60].to_vec();
    let cases: [(&str, Vec<Vec<u8>>, Code); 5] = [
        ("empty stream", vec![], InvalidArgument),
        ("no vote", vec![sealed(13)], InvalidArgument),
        ("no body", vec![good()], DataLoss),
        ("missing first byte", vec![good(), short], DataLoss),
        ("missing tail", vec![good(), cut], DataLoss),
    ];
    let url = format!("http://{}", peer.addr);
    let mut client = RaftTransportClient::connect(url).await.unwrap();
    for (case, parts, code) in cases {
        let parts = parts.into_iter().map(|part| RaftRequest {
            group_id: 7,
            payload: part.into(),
        });
        let reply = client.install_snapshot(futures::stream::iter(parts)).await;
        assert_eq!(reply.unwrap_err().code(), code, "{case}");
    }
    assert_eq!(peer.vote(7, 11, LIMIT).await.unwrap(), Vote::new(11, 1));
    peer.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_broken_connection_fails_pending_calls_and_the_next_call_reconnects() {
    let peer = Remote::start(&[7]).await;
    assert_eq!(peer.vote(7, 21, LIMIT).await.unwrap(), Vote::new(21, 1));
    peer.link.hold_replies.send_replace(1);
    peer.cut_during(peer.vote(7, 22, LIMIT)).await;
    let deadline = Instant::now() + Duration::from_secs(1);
    let vote = loop {
        match peer.vote(7, 23, LIMIT).await {
            Ok(vote) => break vote,
            Err(e) => assert!(Instant::now() < deadline, "{e}"),
        }
        sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(vote, Vote::new(23, 1));
    assert_eq!(peer.connections(), 2);
    peer.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_connection_is_replaced_without_waiting_for_tcp() {
    let peer = Remote::start(&[7]).await;
    assert_eq!(peer.vote(7, 31, LIMIT).await.unwrap(), Vote::new(31, 1));
    peer.link.hold_uploads.send_replace(1);
    peer.link.hold_replies.send_replace(1);
    let started = Instant::now();
    let mut term = 32;
    while peer.vote(7, term, PAUSE).await.is_err() {
        assert!(started.elapsed() < 2 * LIMIT, "still on the silent link");
        term += 1;
    }
    assert_eq!(peer.connections(), 2);
    peer.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_larger_than_the_grpc_default_limit_is_replicated() {
    let peer = Remote::start(&[7]).await;
    let vote = Vote::new_committed(5, 1);
    let batch = RaftPayload::Batch {
        contract_id: 7,
        config_id: [0; 32],
        batch_id: 1,
        commands: vec![cancel(u64::MAX, u64::MAX); 1 << 19],
    };
    let id = LogId::new(*vote.leader_id(), 0);
    let rpc = AppendEntriesRequest {
        vote,
        prev_log_id: None,
        entries: vec![Entry::new(id, EntryPayload::Normal(batch))],
        leader_commit: None,
    };
    let size = rmp_serde::to_vec(&rpc).unwrap().len();
    assert!(size > 8 * MIB, "only {size} bytes");
    let reply = peer.call(Lane::Replication, 7, Rpc::AppendEntries(rpc), LIMIT);
    let reply: AppendReply = reply.await.unwrap();
    assert_eq!(reply, Ok(Some(id)));
    assert_eq!(peer.connections(), 1);
    peer.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_behind_a_slow_link_catches_up_in_bounded_steps() {
    const ENTRIES: u64 = 12;
    let net = Net::new();
    let mut nodes = vec![];
    for id in 1..=3 {
        let n = open(id, net.opts(Voter), MemoryDownstream::new()).await;
        let served = n.serve("127.0.0.1:0".parse().unwrap()).await;
        let mut addr = served.unwrap().0;
        if id == 3 {
            let pace = Duration::from_millis(20);
            let link = Link {
                pace,
                ..Default::default()
            };
            addr = link.open(addr).await.0;
        }
        net.connect(&n, addr);
        nodes.push(n);
    }
    group(&nodes[2]).elect(false);
    bootstrap(&nodes, 1).await;
    let id = wait_for_leader(&group(&nodes[0]).raft, WAIT).await.unwrap();
    let (leader, slow) = (group(&nodes[id as usize - 1]), group(&nodes[2]));
    let held = leader.send(order(1, Ask)).await;
    wait_until!(slow.applied() >= held);
    net.isolate(3);
    let info = nodes[0]
        .router
        .call(2, Lane::Replication, 1, Rpc::PeerInfo, WAIT);
    let (_, _, config_id): PeerInfo = info.await.unwrap();
    for batch_id in 1..=ENTRIES {
        let batch = RaftPayload::Batch {
            contract_id: 1,
            config_id,
            batch_id,
            commands: vec![cancel(u64::MAX, u64::MAX); 1 << 14],
        };
        leader.raft.client_write(batch).await.unwrap();
    }
    let received = || {
        let metrics = slow.raft.metrics();
        metrics.borrow_watched().last_log_index.unwrap()
    };
    let before = received();
    net.heal(3);
    leader.reconnect(3).await;
    wait_until!(received() > before);
    assert!(received() <= before + ENTRIES / 2, "sent in one step");
    leader.settle(&nodes).await;
    stop(nodes).await;
}
