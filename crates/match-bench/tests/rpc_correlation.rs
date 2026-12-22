use match_raft::{
    GroupOptions, MultiRaftNode, NodeRole, StorageMode, TcpRouter,
    config::{Snapshot, Vote},
    network::{GroupRouter, Lane},
    spawn_tcp_server,
};
use match_telemetry::{Telemetry, WriteTrace};
use openraft::{network::RPCOption, raft::VoteRequest};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{Duration, timeout},
};

const WAIT: Duration = Duration::from_secs(4);
const CHUNK: usize = 1 << 20;

async fn forward(source: &mut TcpStream, destination: &mut TcpStream) {
    let len = source.read_u32().await.unwrap();
    let mut frame = vec![0; len as usize];
    source.read_exact(&mut frame).await.unwrap();
    destination.write_u32(len).await.unwrap();
    destination.write_all(&frame).await.unwrap();
}

async fn stale_snapshot(router: &TcpRouter, group: u32) -> Result<Vote, String> {
    let mut data = b"MATCH-SM\x03".to_vec();
    data.resize(CHUNK + 13, 42);
    router
        .full_snapshot(
            1,
            2,
            group,
            Vote::new_committed(1, 1),
            Snapshot {
                meta: Default::default(),
                snapshot: std::io::Cursor::new(data.into()),
            },
            std::future::pending(),
            RPCOption::new(WAIT),
        )
        .await
        .map(|r| r.vote)
        .map_err(|e| e.to_string())
}

async fn scenario(second: u32, late: bool) {
    timeout(Duration::from_secs(9), run(second, late))
        .await
        .unwrap();
}

async fn run(second: u32, late: bool) {
    let tel = Telemetry::new();
    let mut b = MultiRaftNode::new(
        2,
        TcpRouter::new(Default::default(), tel.clone()),
        tel,
        WriteTrace::disabled(),
    );
    for group in 7..=second {
        b.add_contract_group(
            GroupOptions::default_for(group, NodeRole::Voter, StorageMode::Memory),
            Some(match_raft::MemoryDownstream::new()),
            None,
        )
        .await
        .unwrap();
    }
    let (addr, server) = spawn_tcp_server("127.0.0.1:0".parse().unwrap(), b.dispatch_table.clone())
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router = TcpRouter::new(
        [(2, listener.local_addr().unwrap())].into_iter().collect(),
        Telemetry::new(),
    );
    let proxy = tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.unwrap();
        let mut peer = TcpStream::connect(addr).await.unwrap();
        forward(&mut client, &mut peer).await;
        if late {
            forward(&mut client, &mut peer).await;
            forward(&mut peer, &mut client).await;
        } else {
            forward(&mut peer, &mut client).await;
            forward(&mut client, &mut peer).await;
        }
        forward(&mut peer, &mut client).await;
    });
    let vote = |g, t| {
        router.vote(
            1,
            2,
            g,
            VoteRequest::new(Vote::new(t, 1), None),
            RPCOption::new(WAIT),
        )
    };
    if late {
        assert!(
            timeout(Duration::from_millis(150), vote(7, 11))
                .await
                .is_err()
        );
    } else {
        assert_eq!(
            timeout(WAIT, vote(7, 11)).await.unwrap().unwrap().vote,
            Vote::new(11, 1)
        );
    }
    let second_reply = timeout(WAIT, vote(second, 12)).await.unwrap().unwrap();
    timeout(WAIT, proxy).await.unwrap().unwrap();
    println!(
        "7->{} late={} expected_term=12 result={:?} granted_for_12={}",
        second,
        late,
        second_reply.vote,
        second_reply.is_granted_to(&Vote::new(12, 1))
    );
    server.abort();
    b.shutdown().await;
    assert_eq!(second_reply.vote, Vote::new(12, 1));
    assert!(second_reply.is_granted_to(&Vote::new(12, 1)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_contract_in_order() {
    scenario(7, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn other_contract_in_order() {
    scenario(8, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_contract_after_timeout() {
    scenario(7, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn other_contract_after_timeout() {
    scenario(8, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_snapshot_group_does_not_break_the_shared_connection() {
    let mut node = MultiRaftNode::new(
        2,
        TcpRouter::new(Default::default(), Telemetry::new()),
        Telemetry::new(),
        WriteTrace::disabled(),
    );
    let group = node
        .add_contract_group(
            GroupOptions::default_for(7, NodeRole::Voter, StorageMode::Memory),
            Some(match_raft::MemoryDownstream::new()),
            None,
        )
        .await
        .unwrap();
    let vote = Vote::new(10, 1);
    group.raft.vote(VoteRequest::new(vote, None)).await.unwrap();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, proceed) = tokio::sync::oneshot::channel();
    group
        .raft
        .external_state_machine_request(move |_| {
            Box::pin(async move {
                let _ = entered.send(());
                let _ = proceed.await;
            })
        })
        .await
        .unwrap();
    timeout(WAIT, ready).await.unwrap().unwrap();

    let (addr, server) =
        spawn_tcp_server("127.0.0.1:0".parse().unwrap(), node.dispatch_table.clone())
            .await
            .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router = TcpRouter::new(
        [(2, listener.local_addr().unwrap())].into_iter().collect(),
        Telemetry::new(),
    )
    .lane(Lane::Snapshot);
    let (sent, first_frame) = tokio::sync::oneshot::channel();
    let proxy = tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.unwrap();
        drop(listener);
        let mut peer = TcpStream::connect(addr).await.unwrap();
        forward(&mut client, &mut peer).await;
        sent.send(()).unwrap();
        let _ = tokio::io::copy_bidirectional(&mut client, &mut peer).await;
    });
    let pending = router.peer_info(1, 2, 7);
    tokio::pin!(pending);
    tokio::select! {
        r = &mut pending => panic!("unexpected early reply {r:?}"),
        r = timeout(WAIT, first_frame) => r.unwrap().unwrap(),
    }
    let err = stale_snapshot(&router, 8).await.unwrap_err();
    assert!(err.contains("group 8 not found"), "{err}");
    assert_eq!(stale_snapshot(&router, 7).await.unwrap(), vote);
    release.send(()).unwrap();
    assert_eq!(pending.await.unwrap().0, 2);
    proxy.abort();
    server.abort();
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn damaged_snapshot_streams_are_rejected_until_an_intact_one_arrives() {
    let mut node = MultiRaftNode::new(
        2,
        TcpRouter::new(Default::default(), Telemetry::new()),
        Telemetry::new(),
        WriteTrace::disabled(),
    );
    let group = node
        .add_contract_group(
            GroupOptions::default_for(7, NodeRole::Voter, StorageMode::Memory),
            Some(match_raft::MemoryDownstream::new()),
            None,
        )
        .await
        .unwrap();
    let vote = Vote::new(10, 1);
    group.raft.vote(VoteRequest::new(vote, None)).await.unwrap();
    let (addr, server) =
        spawn_tcp_server("127.0.0.1:0".parse().unwrap(), node.dispatch_table.clone())
            .await
            .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router = TcpRouter::new(
        [(2, listener.local_addr().unwrap())].into_iter().collect(),
        Telemetry::new(),
    )
    .lane(Lane::Snapshot);
    let damage = [
        (CHUNK - 1, 0, CHUNK),
        (CHUNK, 1, CHUNK),
        (CHUNK, 0, CHUNK / 2),
    ];
    let proxy = tokio::spawn(async move {
        for (length, flip, sent) in damage.into_iter().chain([(CHUNK, 0, CHUNK)]) {
            let (mut client, _) = listener.accept().await.unwrap();
            let mut peer = TcpStream::connect(addr).await.unwrap();
            forward(&mut client, &mut peer).await;
            assert_eq!(client.read_u32().await.unwrap() as usize, CHUNK);
            let mut chunk = vec![0; CHUNK];
            client.read_exact(&mut chunk).await.unwrap();
            chunk[CHUNK / 3] ^= flip;
            peer.write_u32(length as u32).await.unwrap();
            let _ = peer.write_all(&chunk[..sent]).await;
            if sent == CHUNK {
                let _ = tokio::io::copy_bidirectional(&mut client, &mut peer).await;
            }
        }
    });
    for case in damage {
        let reply = timeout(WAIT / 2, stale_snapshot(&router, 7)).await;
        assert!(reply.expect("connection stayed open").is_err(), "{case:?}");
    }
    assert_eq!(stale_snapshot(&router, 7).await.unwrap(), vote);
    proxy.abort();
    server.abort();
    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_groups_share_a_socket_and_receive_reversed_replies() {
    let mut b = MultiRaftNode::new(
        2,
        TcpRouter::new(Default::default(), Telemetry::new()),
        Telemetry::new(),
        WriteTrace::disabled(),
    );
    for group in [7, 8] {
        b.add_contract_group(
            GroupOptions::default_for(group, NodeRole::Voter, StorageMode::Memory),
            Some(match_raft::MemoryDownstream::new()),
            None,
        )
        .await
        .unwrap();
    }
    let (addr, server) = spawn_tcp_server("127.0.0.1:0".parse().unwrap(), b.dispatch_table.clone())
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router = TcpRouter::new(
        [(2, listener.local_addr().unwrap())].into_iter().collect(),
        Telemetry::new(),
    );
    let proxy = tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.unwrap();
        let mut peer = TcpStream::connect(addr).await.unwrap();
        forward(&mut client, &mut peer).await;
        let len = peer.read_u32().await.unwrap();
        let mut first = vec![0; len as usize];
        peer.read_exact(&mut first).await.unwrap();
        forward(&mut client, &mut peer).await;
        forward(&mut peer, &mut client).await;
        client.write_u32(len).await.unwrap();
        client.write_all(&first).await.unwrap();
    });
    let vote = |group, term| {
        router.vote(
            1,
            2,
            group,
            VoteRequest::new(Vote::new(term, 1), None),
            RPCOption::new(WAIT),
        )
    };
    let (a, c) = tokio::join!(vote(7, 41), vote(8, 42));
    assert_eq!(a.unwrap().vote, Vote::new(41, 1));
    assert_eq!(c.unwrap().vote, Vote::new(42, 1));
    timeout(WAIT, proxy).await.unwrap().unwrap();
    server.abort();
    b.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_mid_frame_keeps_the_next_reply_aligned_then_reconnects() {
    let mut b = MultiRaftNode::new(
        2,
        TcpRouter::new(Default::default(), Telemetry::new()),
        Telemetry::new(),
        WriteTrace::disabled(),
    );
    b.add_contract_group(
        GroupOptions::default_for(7, NodeRole::Voter, StorageMode::Memory),
        Some(match_raft::MemoryDownstream::new()),
        None,
    )
    .await
    .unwrap();
    let (addr, server) = spawn_tcp_server("127.0.0.1:0".parse().unwrap(), b.dispatch_table.clone())
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let router = TcpRouter::new(
        [(2, listener.local_addr().unwrap())].into_iter().collect(),
        Telemetry::new(),
    );
    let (partial, rx) = tokio::sync::oneshot::channel();
    let proxy = tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.unwrap();
        let mut peer = TcpStream::connect(addr).await.unwrap();
        forward(&mut client, &mut peer).await;
        let len = peer.read_u32().await.unwrap();
        let mut first = vec![0; len as usize];
        peer.read_exact(&mut first).await.unwrap();
        client.write_u32(len).await.unwrap();
        client.write_all(&first[..1]).await.unwrap();
        partial.send(()).unwrap();
        forward(&mut client, &mut peer).await;
        client.write_all(&first[1..]).await.unwrap();
        forward(&mut peer, &mut client).await;
        forward(&mut client, &mut peer).await;
        drop(client);
        let (mut next, _) = listener.accept().await.unwrap();
        let mut peer = TcpStream::connect(addr).await.unwrap();
        forward(&mut next, &mut peer).await;
        forward(&mut peer, &mut next).await;
    });
    let vote = |term| {
        router.vote(
            1,
            2,
            7,
            VoteRequest::new(Vote::new(term, 1), None),
            RPCOption::new(WAIT),
        )
    };
    tokio::select! {
        _=vote(21)=>panic!("incomplete frame"),
        r=rx=>r.unwrap()
    }
    assert_eq!(vote(22).await.unwrap().vote, Vote::new(22, 1));
    assert!(vote(23).await.is_err());
    assert_eq!(vote(24).await.unwrap().vote, Vote::new(24, 1));
    timeout(WAIT, proxy).await.unwrap().unwrap();
    server.abort();
    b.shutdown().await;
}
