use match_raft::network::{Lane, PeerInfo, Rpc};

use super::*;

const HOUR: u64 = 3_600_000_000_000;
const EVENTS: usize = 8;

fn every_kind(id: u64) -> Vec<MatchCommand> {
    vec![
        order(id, Ask),
        order(id + 1, Bid),
        by_user(id, order(id + 2, Ask)),
        by_user(id, place(id + 3, Bid, 100, 1, Ioc)),
        order(id + 4, Bid),
        cancel(id + 4, id + 4),
        cancel(id + 4, id + 4),
    ]
}

async fn submit(g: Group<'_>, contract: u32, id: u64) {
    for cmd in every_kind(id) {
        g.on(contract, cmd).await;
    }
}

async fn write_at(n: &MultiRaftNode, timestamp_ns: u64, id: u64) {
    let info = n.router.call(1, Lane::Replication, 1, Rpc::PeerInfo, WAIT);
    let (_, _, config_id): PeerInfo = info.await.unwrap();
    let batch = RaftPayload::Batch {
        contract_id: 7,
        config_id,
        timestamp_ns,
        commands: every_kind(id),
    };
    group(n).raft.client_write(batch).await.unwrap();
}

async fn times(g: Group<'_>, mq: &MemoryDownstream, contract: u32, ids: &[u64]) -> Vec<u64> {
    wait_until!(g.pending() == 0);
    let mut events = mq.snapshot_events();
    events.retain(|event| {
        let (MatchEvent::OrderAccepted { contract_id, .. }
        | MatchEvent::OrderRejected { contract_id, .. }
        | MatchEvent::TradeExecuted { contract_id, .. }
        | MatchEvent::OrderCanceled { contract_id, .. }) = event;
        *contract_id == contract
    });
    let commands: Vec<_> = ids.iter().flat_map(|&id| every_kind(id)).collect();
    assert_eq!(untimed(events.clone()), replay(contract, &commands));
    assert_eq!(events.len(), ids.len() * EVENTS);
    events.iter().map(MatchEvent::timestamp_ns).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn event_time_is_the_leader_clock_and_never_goes_back() {
    let (endpoint, _service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let configure = |opts: &mut GroupOptions| {
        opts.contracts = two_books();
        opts.snapshot_schedule = None;
    };
    let nodes = net.start(PAIR, configure, |_| mq.clone()).await;
    let [g, learner] = groups(&nodes);
    let start = unix_ns();
    submit(g, 7, 10).await;
    let end = unix_ns();
    let first = times(g, &mq, 7, &[10]).await;
    assert!(first.is_sorted() && first[0] < first[EVENTS - 1]);
    assert!(start <= first[0] && first[EVENTS - 1] <= end);

    let ahead = end + HOUR;
    write_at(&nodes[0], ahead, 20).await;
    submit(g, 7, 30).await;
    submit(g, 8, 10).await;
    let expected = [first, vec![ahead; 2 * EVENTS]].concat();
    assert_eq!(times(g, &mq, 7, &[10, 20, 30]).await, expected);
    let other = times(g, &mq, 8, &[10]).await;
    assert!(end <= other[0] && other[EVENTS - 1] <= unix_ns());

    g.settle(&nodes).await;
    learner.publish_to(g, g.watermark()).await;
    stop(nodes).await;
    let mut opts = net.opts(Voter);
    configure(&mut opts);
    let voter = net.join(1, opts, mq.clone()).await;
    let g = group(&voter);
    g.leads().await;
    submit(g, 7, 40).await;
    write_at(&voter, ahead + 1, 50).await;
    submit(g, 7, 60).await;
    let [same, later] = [(ahead, EVENTS), (ahead + 1, 2 * EVENTS)].map(|(t, n)| vec![t; n]);
    let ids = [10, 20, 30, 40, 50, 60];
    let expected = [expected, same, later].concat();
    assert_eq!(times(g, &mq, 7, &ids).await, expected);
    finish([voter], &mq).await;
}
