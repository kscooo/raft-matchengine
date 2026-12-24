use match_raft::network::{Lane, PeerInfo, Rpc};

use super::*;

const HOUR: u64 = 3_600_000_000_000;

fn pair(id: u64) -> Vec<MatchCommand> {
    vec![order(id, Ask), order(id + 1, Bid)]
}

async fn trade(g: Group<'_>, contract: u32, id: u64) {
    for cmd in pair(id) {
        g.on(contract, cmd).await;
    }
}

async fn trade_at(n: &MultiRaftNode, timestamp_ns: u64, id: u64) {
    let info = n.router.call(1, Lane::Replication, 1, Rpc::PeerInfo, WAIT);
    let (_, _, config_id): PeerInfo = info.await.unwrap();
    let batch = RaftPayload::Batch {
        contract_id: 7,
        config_id,
        timestamp_ns,
        commands: pair(id),
    };
    group(n).raft.client_write(batch).await.unwrap();
}

async fn times(g: Group<'_>, mq: &MemoryDownstream, contract: u32) -> Vec<u64> {
    wait_until!(g.pending() == 0);
    let times = mq.snapshot_events().into_iter().filter_map(|e| match e {
        MatchEvent::TradeExecuted {
            contract_id,
            timestamp_ns,
            ..
        } => (contract_id == contract).then_some(timestamp_ns),
        _ => None,
    });
    times.collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trade_time_is_the_leader_clock_and_never_goes_back() {
    let (endpoint, _service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let configure = |opts: &mut GroupOptions| {
        opts.contracts = two_books();
        opts.snapshot_schedule = None;
    };
    let nodes = net.start(PAIR, configure, |_| mq.clone()).await;
    let [g, learner] = groups(&nodes);
    let start = unix_ns();
    trade(g, 7, 1).await;
    let end = unix_ns();
    let first = times(g, &mq, 7).await[0];
    assert!((start..=end).contains(&first));

    let ahead = end + HOUR;
    trade_at(&nodes[0], ahead, 3).await;
    trade(g, 7, 5).await;
    trade(g, 8, 1).await;
    assert_eq!(times(g, &mq, 7).await, [first, ahead, ahead]);
    let other = times(g, &mq, 8).await[0];
    assert!((end..=unix_ns()).contains(&other));

    g.settle(&nodes).await;
    learner.publish_to(g, g.watermark()).await;
    stop(nodes).await;
    let mut opts = net.opts(Voter);
    configure(&mut opts);
    let voter = net.join(1, opts, mq.clone()).await;
    let g = group(&voter);
    g.leads().await;
    trade(g, 7, 7).await;
    trade_at(&voter, ahead + 1, 9).await;
    trade(g, 7, 11).await;
    let expected = [first, ahead, ahead, ahead, ahead + 1, ahead + 1];
    assert_eq!(times(g, &mq, 7).await, expected);
    finish([voter], &mq).await;
}
