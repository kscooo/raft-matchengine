use super::*;
use match_raft::MarketDataSink;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learners_offload_snapshots_and_market_data_without_affecting_quorum() {
    let (endpoint, _service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let seen = Arc::new(Mutex::new(vec![]));
    let collected = seen.clone();
    let market_data: MarketDataSink = Arc::new(move |_, events| {
        collected.lock().extend_from_slice(events);
    });
    let public = || -> Vec<_> {
        let events = mq.snapshot_events();
        events.iter().filter_map(MatchEvent::to_public).collect()
    };
    let mut nodes = vec![];
    let roles = CLUSTER.into_iter().chain([MarketDataLearner]);
    for (id, role) in (1..).zip(roles) {
        let mut n = node(id);
        let mut opts = net.opts(role);
        opts.snapshot_schedule.as_mut().unwrap().wal_bytes = 1;
        let added = n.add_contract_group(opts, Some(mq.clone()), Some(market_data.clone()));
        added.await.unwrap();
        net.serve(&n).await;
        nodes.push(n);
    }
    bootstrap(&nodes, 1).await;
    let first = group(&nodes[0]);
    let leader = wait_for_leader(&first.raft, WAIT).await.unwrap();
    let g = group(&nodes[leader as usize - 1]);
    for id in 1..=40 {
        g.send(match id % 4 {
            0 => market(id, Bid, 5, 500, None),
            2 => gtc(id, Ask, 10_100 + id as i64, 10),
            _ => gtc(id, Bid, 9_900 - id as i64, 10),
        })
        .await;
    }
    g.settle(&nodes).await;
    assert_eq!(*seen.lock(), public());
    wait_until!(g.purged().is_some());

    net.isolate(5);
    for id in 41..=50 {
        g.send(gtc(id, Bid, 9_800, 10)).await;
    }
    let joiner = net.join(6, net.opts(SnapshotLearner), mq.clone()).await;
    let peer = BasicNode::default();
    g.raft.add_learner(6, peer, true).await.unwrap();
    net.heal(5);
    g.settle(&nodes).await;
    g.settle(std::slice::from_ref(&joiner)).await;
    assert!(group(&joiner).snapshot_index().is_some());
    let (all, seen) = (public(), seen.lock().clone());
    let mut rest = all.iter();
    assert!(seen.iter().all(|event| rest.any(|next| next == event)));
    finish(nodes.into_iter().chain([joiner]), &mq).await;
}
