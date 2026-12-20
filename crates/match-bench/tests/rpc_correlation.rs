use match_raft::{
    GroupOptions, MultiRaftNode, NodeRole, StorageMode, TcpRouter, config::Vote,
    network::GroupRouter, spawn_tcp_server,
};
use match_telemetry::{Telemetry, WriteTrace};
use openraft::{network::RPCOption, raft::VoteRequest};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{Duration, timeout},
};

const WAIT: Duration = Duration::from_secs(4);

async fn forward(source: &mut TcpStream, destination: &mut TcpStream) {
    let len = source.read_u32().await.unwrap();
    let mut frame = vec![0; len as usize];
    source.read_exact(&mut frame).await.unwrap();
    destination.write_u32(len).await.unwrap();
    destination.write_all(&frame).await.unwrap();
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
