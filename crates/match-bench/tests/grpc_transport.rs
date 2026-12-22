use std::{
    io::Cursor,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
};

use match_core::{MatchCommand, RaftPayload};
use match_raft::{
    GroupOptions, GrpcRouter, MultiRaftNode, NodeRole, StorageMode,
    config::{Entry, LogId, Snapshot, SnapshotMeta, Vote},
    network::{
        GroupRouter, Lane,
        grpc::proto::{
            SnapshotHeader, SnapshotPart, raft_transport_client::RaftTransportClient,
            snapshot_part::Part,
        },
    },
    spawn_grpc_server,
};
use match_telemetry::{Telemetry, WriteTrace};
use openraft::{
    EntryPayload,
    entry::RaftEntry,
    network::RPCOption,
    raft::{AppendEntriesRequest, VoteRequest},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        TcpListener, TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::{oneshot, watch},
    task::JoinHandle,
    time::{Duration, Instant, sleep, timeout},
};
use tonic::Code;

const WAIT: Duration = Duration::from_secs(4);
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
    async fn upload(&self, id: usize, mut from: OwnedReadHalf, mut to: OwnedWriteHalf) {
        let mut held = self.hold_uploads.subscribe();
        let mut buf = vec![0; 64 * 1024];
        while let Ok(n @ 1..) = from.read(&mut buf).await {
            held.wait_for(|&last| id > last).await.unwrap();
            self.uploaded.fetch_add(n, SeqCst);
            if self.flip.load(SeqCst)
                && let Some(at) = buf[..n]
                    .windows(1024)
                    .position(|w| w.iter().all(|&b| b == FILL))
            {
                buf[at + 512] ^= 1;
                self.flip.store(false, SeqCst);
            }
            if to.write_all(&buf[..n]).await.is_err() {
                return;
            }
        }
    }

    async fn reply(&self, id: usize, mut from: OwnedReadHalf, mut to: OwnedWriteHalf) {
        let mut held = self.hold_replies.subscribe();
        let mut buf = vec![0; 64 * 1024];
        while let Ok(n @ 1..) = from.read(&mut buf).await {
            held.wait_for(|&last| id > last).await.unwrap();
            if to.write_all(&buf[..n]).await.is_err() {
                return;
            }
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
                    _ = link.upload(id, from_client, to_peer) => {}
                    _ = link.reply(id, from_peer, to_client) => {}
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
    tasks: Vec<JoinHandle<()>>,
}

impl Peer {
    async fn start(groups: &[u32]) -> Self {
        let mut node = MultiRaftNode::new(
            2,
            GrpcRouter::new(Default::default(), Telemetry::new()),
            Telemetry::new(),
            WriteTrace::disabled(),
        );
        for &group in groups {
            node.add_contract_group(
                GroupOptions::default_for(group, NodeRole::Voter, StorageMode::Memory),
                Some(match_raft::MemoryDownstream::new()),
                None,
            )
            .await
            .unwrap();
        }
        let (addr, server) =
            spawn_grpc_server("127.0.0.1:0".parse().unwrap(), node.dispatch_table.clone())
                .await
                .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let router = GrpcRouter::new(
            [(2, listener.local_addr().unwrap())].into(),
            Telemetry::new(),
        );
        let link = Arc::new(Link::default());
        let proxy = tokio::spawn(link.clone().serve(listener, addr));
        Self {
            node,
            addr,
            link,
            router,
            tasks: vec![server, proxy],
        }
    }

    async fn vote(&self, group: u32, term: u64, ttl: Duration) -> Result<Vote, String> {
        let request = VoteRequest::new(Vote::new(term, 1), None);
        self.router
            .vote(1, 2, group, request, RPCOption::new(ttl))
            .await
            .map(|r| r.vote)
            .map_err(|e| e.to_string())
    }

    async fn stale_snapshot(&self, group: u32, len: usize) -> Result<Vote, String> {
        let snapshot = Snapshot {
            meta: Default::default(),
            snapshot: Cursor::new(vec![FILL; len].into()),
        };
        self.router
            .lane(Lane::Snapshot)
            .full_snapshot(
                1,
                2,
                group,
                Vote::new_committed(1, 1),
                snapshot,
                std::future::pending(),
                RPCOption::new(WAIT),
            )
            .await
            .map(|r| r.vote)
            .map_err(|e| e.to_string())
    }

    async fn vote_after_reconnect(&self, group: u32, term: u64) -> Vote {
        let deadline = Instant::now() + Duration::from_secs(1);
        loop {
            match self.vote(group, term, WAIT).await {
                Ok(vote) => return vote,
                Err(e) => assert!(Instant::now() < deadline, "{e}"),
            }
            sleep(Duration::from_millis(10)).await;
        }
    }

    fn connections(&self) -> usize {
        self.link.accepted.load(SeqCst)
    }

    async fn stop(self) {
        for task in self.tasks {
            task.abort();
        }
        self.node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_replies_never_answer_a_newer_call() {
    for second in [7, 8] {
        let peer = Peer::start(&[7, 8]).await;
        assert_eq!(peer.vote(7, 10, WAIT).await.unwrap(), Vote::new(10, 1));
        peer.link.hold_replies.send_replace(1);
        peer.vote(7, 11, Duration::from_millis(150))
            .await
            .unwrap_err();
        let newer = peer.vote(second, 12, WAIT);
        let release = async {
            sleep(Duration::from_millis(150)).await;
            peer.link.hold_replies.send_replace(0);
        };
        let (reply, ()) = tokio::join!(newer, release);
        assert_eq!(reply.unwrap(), Vote::new(12, 1));
        assert_eq!(peer.connections(), 1);
        peer.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_or_missing_group_does_not_disturb_the_shared_connection() {
    let peer = Peer::start(&[7, 8]).await;
    let vote = Vote::new(10, 1);
    let stalled = &peer.node.group(7).unwrap().raft;
    stalled.vote(VoteRequest::new(vote, None)).await.unwrap();
    let (entered, ready) = oneshot::channel();
    let (release, proceed) = oneshot::channel();
    stalled
        .external_state_machine_request(move |_| {
            Box::pin(async move {
                let _ = entered.send(());
                let _ = proceed.await;
            })
        })
        .await
        .unwrap();
    timeout(WAIT, ready).await.unwrap().unwrap();

    let snapshots = peer.router.lane(Lane::Snapshot);
    let pending = snapshots.peer_info(1, 2, 7);
    tokio::pin!(pending);
    tokio::select! {
        r = &mut pending => panic!("unexpected early reply {r:?}"),
        r = snapshots.peer_info(1, 2, 8) => assert_eq!(r.unwrap().0, 2),
    }
    let before = peer.link.uploaded.load(SeqCst);
    let started = Instant::now();
    let error = peer.stale_snapshot(9, 64 * MIB).await.unwrap_err();
    let sent = peer.link.uploaded.load(SeqCst) - before;
    println!(
        "missing group rejected after {sent} bytes in {:?}",
        started.elapsed()
    );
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
    let raft = &peer.node.group(7).unwrap().raft;
    raft.vote(VoteRequest::new(vote, None)).await.unwrap();

    peer.link.flip.store(true, SeqCst);
    let error = peer.stale_snapshot(7, MIB + 13).await.unwrap_err();
    assert!(error.contains("checksum mismatch"), "{error}");
    assert!(!peer.link.flip.load(SeqCst));
    assert_eq!(peer.stale_snapshot(7, MIB + 13).await.unwrap(), vote);
    assert_eq!(peer.connections(), 1);

    peer.link.hold_uploads.send_replace(1);
    let broken = peer.stale_snapshot(7, 16 * MIB);
    let cut = async {
        sleep(Duration::from_millis(100)).await;
        peer.link.cut.send_replace(1);
    };
    let (reply, ()) = tokio::join!(timeout(WAIT / 2, broken), cut);
    reply
        .expect("the call outlived its connection")
        .unwrap_err();
    sleep(Duration::from_millis(100)).await;
    assert_eq!(peer.stale_snapshot(7, MIB + 13).await.unwrap(), vote);
    assert_eq!(peer.connections(), 2);

    let payload: bytes::Bytes = rmp_serde::to_vec(&(vote, SnapshotMeta::default()))
        .unwrap()
        .into();
    let header = |len| {
        Part::Header(SnapshotHeader {
            group_id: 7,
            len,
            payload: payload.clone(),
        })
    };
    let chunk = |len| Part::Chunk(vec![FILL; len].into());
    let sum = || Part::Sha256(vec![0; 32].into());
    let mut client = RaftTransportClient::connect(format!("http://{}", peer.addr))
        .await
        .unwrap();
    for (case, parts, code) in [
        ("empty", vec![], Code::InvalidArgument),
        ("no header", vec![chunk(13), sum()], Code::InvalidArgument),
        ("zero size", vec![header(0), sum()], Code::InvalidArgument),
        (
            "over the limit",
            vec![header((8 << 30) + 1), chunk(13)],
            Code::InvalidArgument,
        ),
        (
            "short body",
            vec![header(13), chunk(12), sum()],
            Code::InvalidArgument,
        ),
        (
            "long body",
            vec![header(13), chunk(14), sum()],
            Code::InvalidArgument,
        ),
        (
            "no digest",
            vec![header(13), chunk(13)],
            Code::InvalidArgument,
        ),
        (
            "wrong digest",
            vec![header(13), chunk(13), sum()],
            Code::DataLoss,
        ),
    ] {
        let parts = parts.into_iter().map(|p| SnapshotPart { part: Some(p) });
        let status = client
            .install_snapshot(futures::stream::iter(parts.collect::<Vec<_>>()))
            .await
            .unwrap_err();
        assert_eq!(status.code(), code, "{case}: {status}");
    }
    assert_eq!(peer.vote(7, 11, WAIT).await.unwrap(), Vote::new(11, 1));
    peer.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_broken_connection_fails_pending_calls_and_the_next_call_reconnects() {
    let peer = Peer::start(&[7]).await;
    assert_eq!(peer.vote(7, 21, WAIT).await.unwrap(), Vote::new(21, 1));
    peer.link.hold_replies.send_replace(1);
    let cut = async {
        sleep(Duration::from_millis(100)).await;
        peer.link.cut.send_replace(1);
    };
    let (reply, ()) = tokio::join!(timeout(WAIT / 2, peer.vote(7, 22, WAIT)), cut);
    reply
        .expect("the call outlived its connection")
        .unwrap_err();
    assert_eq!(peer.vote_after_reconnect(7, 23).await, Vote::new(23, 1));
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
    while peer
        .vote(7, term, Duration::from_millis(200))
        .await
        .is_err()
    {
        assert!(started.elapsed() < 2 * WAIT, "still on the silent link");
        term += 1;
    }
    println!("replaced the silent connection in {:?}", started.elapsed());
    assert_eq!(peer.connections(), 2);
    peer.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_larger_than_the_grpc_default_limit_is_replicated() {
    let peer = Peer::start(&[7]).await;
    let vote = Vote::new_committed(5, 1);
    let batch = RaftPayload::Batch {
        contract_id: 7,
        config_id: [0; 32],
        trace_batch_id: 1,
        commands: vec![
            MatchCommand::CancelOrder {
                order_id: u64::MAX,
                user_id: u64::MAX,
            };
            1 << 19
        ],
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
    let reply = peer
        .router
        .append_entries(1, 2, 7, rpc, RPCOption::new(WAIT))
        .await
        .unwrap();
    assert_eq!(reply.unwrap(), Some(id));
    assert_eq!(peer.connections(), 1);
    peer.stop().await;
}
