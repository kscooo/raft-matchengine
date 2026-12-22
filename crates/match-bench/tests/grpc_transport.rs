use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

use match_core::{MatchCommand, RaftPayload};
use match_raft::config::{Entry, LogId, Snapshot, SnapshotMeta, Vote};
use match_raft::network::grpc::proto::raft_transport_client::RaftTransportClient;
use match_raft::network::grpc::proto::{SnapshotHeader, SnapshotPart, snapshot_part::Part};
use match_raft::network::{GroupRouter, Lane, Rpc, RpcReply};
use match_raft::{
    GroupOptions, GrpcRouter, MemoryDownstream, MultiRaftNode, NodeRole, StorageMode,
    spawn_grpc_server,
};
use match_telemetry::{Telemetry, WriteTrace};
use openraft::EntryPayload;
use openraft::entry::RaftEntry;
use openraft::network::RPCOption;
use openraft::raft::{AppendEntriesRequest, AppendResult, VoteRequest};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{Duration, Instant, sleep, timeout};
use tonic::Code::{self, DataLoss, InvalidArgument};

const WAIT: Duration = Duration::from_secs(4);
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
}

impl Link {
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

struct Peer {
    node: MultiRaftNode<GrpcRouter>,
    addr: SocketAddr,
    link: Arc<Link>,
    router: GrpcRouter,
    tasks: [JoinHandle<()>; 2],
}

impl Peer {
    async fn start(groups: &[u32]) -> Self {
        let (telemetry, trace) = (Telemetry::new(), WriteTrace::disabled());
        let mut node = MultiRaftNode::new(2, GrpcRouter::default(), telemetry, trace);
        for &group in groups {
            let opts = GroupOptions::default_for(group, NodeRole::Voter, StorageMode::Memory);
            let added = node.add_contract_group(opts, Some(MemoryDownstream::new()), None);
            added.await.unwrap();
        }
        let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let served = spawn_grpc_server(any, node.dispatch_table.clone()).await;
        let (addr, server) = served.unwrap();
        let listener = TcpListener::bind(any).await.unwrap();
        let router = GrpcRouter::default();
        router.add_peer(2, listener.local_addr().unwrap());
        let link = Arc::new(Link::default());
        let proxy = tokio::spawn(link.clone().serve(listener, addr));
        Self {
            node,
            addr,
            link,
            router,
            tasks: [server, proxy],
        }
    }

    async fn call(&self, group: u32, rpc: Rpc, ttl: Duration) -> Result<RpcReply, String> {
        let lane = match rpc {
            Rpc::InstallSnapshot(..) => Lane::Snapshot,
            _ => Lane::Replication,
        };
        let router = self.router.lane(lane);
        let reply = router.call(1, 2, group, rpc, RPCOption::new(ttl)).await;
        reply.map_err(|e| e.to_string())
    }

    async fn vote(&self, group: u32, term: u64, ttl: Duration) -> Result<Vote, String> {
        let rpc = Rpc::Vote(VoteRequest::new(Vote::new(term, 1), None));
        match self.call(group, rpc, ttl).await? {
            RpcReply::Vote(reply) => Ok(reply.vote),
            other => panic!("unexpected reply {other:?}"),
        }
    }

    async fn stale_snapshot(&self, group: u32, len: usize) -> Result<Vote, String> {
        let snapshot = Snapshot {
            meta: SnapshotMeta::default(),
            snapshot: std::io::Cursor::new(vec![FILL; len].into()),
        };
        let rpc = Rpc::InstallSnapshot(Vote::new_committed(1, 1), snapshot);
        match self.call(group, rpc, WAIT).await? {
            RpcReply::InstallSnapshot(reply) => Ok(reply.vote),
            other => panic!("unexpected reply {other:?}"),
        }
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
        let (reply, ()) = tokio::join!(timeout(WAIT / 2, call), cut);
        let reply = reply.expect("the call outlived its connection");
        assert!(reply.is_err());
    }

    fn connections(&self) -> usize {
        self.link.accepted.load(SeqCst)
    }

    async fn stop(self) {
        self.tasks.iter().for_each(JoinHandle::abort);
        self.node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_replies_never_answer_a_newer_call() {
    for second in [7, 8] {
        let peer = Peer::start(&[7, 8]).await;
        assert_eq!(peer.vote(7, 10, WAIT).await.unwrap(), Vote::new(10, 1));
        peer.link.hold_replies.send_replace(1);
        assert!(peer.vote(7, 11, PAUSE).await.is_err());
        let release = async {
            sleep(PAUSE).await;
            peer.link.hold_replies.send_replace(0);
        };
        let (reply, ()) = tokio::join!(peer.vote(second, 12, WAIT), release);
        assert_eq!(reply.unwrap(), Vote::new(12, 1));
        assert_eq!(peer.connections(), 1);
        peer.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_or_missing_group_does_not_disturb_the_shared_connection() {
    let peer = Peer::start(&[7, 8]).await;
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
    timeout(WAIT, ready).await.unwrap().unwrap();

    let snapshots = peer.router.lane(Lane::Snapshot);
    let pending = snapshots.peer_info(1, 2, 7);
    tokio::pin!(pending);
    tokio::select! {
        r = &mut pending => panic!("unexpected early reply {r:?}"),
        r = snapshots.peer_info(1, 2, 8) => assert_eq!(r.unwrap().0, 2),
    }
    let before = peer.link.uploaded.load(SeqCst);
    let error = peer.stale_snapshot(9, 64 * MIB).await.unwrap_err();
    let sent = peer.link.uploaded.load(SeqCst) - before;
    assert!(error.contains("group 9 not found"), "{error}");
    assert!(sent < 48 * MIB, "sent {sent} bytes to a missing group");
    assert_eq!(peer.stale_snapshot(7, MIB + 13).await.unwrap(), vote);
    release.send(()).unwrap();
    assert_eq!(pending.await.unwrap().0, 2);
    assert_eq!(peer.connections(), 1);
    peer.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn damaged_snapshot_streams_are_rejected_until_an_intact_one_arrives() {
    let peer = Peer::start(&[7]).await;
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

    let payload = rmp_serde::to_vec(&(vote, SnapshotMeta::default())).unwrap();
    let header = |len| {
        Part::Header(SnapshotHeader {
            group_id: 7,
            len,
            payload: payload.clone().into(),
        })
    };
    let chunk = |len| Part::Chunk(vec![FILL; len].into());
    let sum = || Part::Sha256(vec![0; 32].into());
    let cases: [(&str, Vec<Part>, Code); 8] = [
        ("empty", vec![], InvalidArgument),
        ("no header", vec![chunk(13), sum()], InvalidArgument),
        ("zero size", vec![header(0), sum()], InvalidArgument),
        (
            "oversized",
            vec![header((8 << 30) + 1), chunk(13)],
            InvalidArgument,
        ),
        (
            "short body",
            vec![header(13), chunk(12), sum()],
            InvalidArgument,
        ),
        (
            "long body",
            vec![header(13), chunk(14), sum()],
            InvalidArgument,
        ),
        ("no digest", vec![header(13), chunk(13)], InvalidArgument),
        ("wrong digest", vec![header(13), chunk(13), sum()], DataLoss),
    ];
    let url = format!("http://{}", peer.addr);
    let mut client = RaftTransportClient::connect(url).await.unwrap();
    for (case, parts, code) in cases {
        let parts = parts.into_iter().map(|p| SnapshotPart { part: Some(p) });
        let reply = client.install_snapshot(futures::stream::iter(parts)).await;
        assert_eq!(reply.unwrap_err().code(), code, "{case}");
    }
    assert_eq!(peer.vote(7, 11, WAIT).await.unwrap(), Vote::new(11, 1));
    peer.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_broken_connection_fails_pending_calls_and_the_next_call_reconnects() {
    let peer = Peer::start(&[7]).await;
    assert_eq!(peer.vote(7, 21, WAIT).await.unwrap(), Vote::new(21, 1));
    peer.link.hold_replies.send_replace(1);
    peer.cut_during(peer.vote(7, 22, WAIT)).await;
    let deadline = Instant::now() + Duration::from_secs(1);
    let vote = loop {
        match peer.vote(7, 23, WAIT).await {
            Ok(vote) => break vote,
            Err(e) => assert!(Instant::now() < deadline, "{e}"),
        }
        sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(vote, Vote::new(23, 1));
    assert_eq!(peer.connections(), 2);
    peer.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_connection_is_replaced_without_waiting_for_tcp() {
    let peer = Peer::start(&[7]).await;
    assert_eq!(peer.vote(7, 31, WAIT).await.unwrap(), Vote::new(31, 1));
    peer.link.hold_uploads.send_replace(1);
    peer.link.hold_replies.send_replace(1);
    let started = Instant::now();
    let mut term = 32;
    while peer.vote(7, term, PAUSE).await.is_err() {
        assert!(started.elapsed() < 2 * WAIT, "still on the silent link");
        term += 1;
    }
    assert_eq!(peer.connections(), 2);
    peer.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_larger_than_the_grpc_default_limit_is_replicated() {
    let peer = Peer::start(&[7]).await;
    let vote = Vote::new_committed(5, 1);
    let cancel = MatchCommand::CancelOrder {
        order_id: u64::MAX,
        user_id: u64::MAX,
    };
    let batch = RaftPayload::Batch {
        contract_id: 7,
        config_id: [0; 32],
        trace_batch_id: 1,
        commands: vec![cancel; 1 << 19],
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
    match peer.call(7, Rpc::AppendEntries(rpc), WAIT).await.unwrap() {
        RpcReply::AppendEntries(reply) => {
            assert_eq!(AppendResult::from(reply).unwrap(), Some(id));
        }
        other => panic!("unexpected reply {other:?}"),
    }
    assert_eq!(peer.connections(), 1);
    peer.stop().await;
}
