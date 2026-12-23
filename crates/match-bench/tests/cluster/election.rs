use futures::future::join_all;
use tokio::task::JoinSet;

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 5)]
async fn s3_snapshot_survives_two_elections_with_unconfirmed_trades() {
    run_elections(s3::Endpoint::compatible().await, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 5)]
async fn cached_snapshot_serves_lagging_voter_and_failover_during_s3_outage() {
    let (endpoint, service) = s3::mock().await;
    run_elections(endpoint, Some(service)).await;
}

async fn run_elections(endpoint: s3::Endpoint, service: Option<Arc<Mutex<s3::Service>>>) {
    let net = Net::with(&endpoint);
    let mq = MemoryDownstream::new();
    let sinks = [(); 4].map(|_| Sink::new(mq.clone()));
    let nodes = net.start(CLUSTER, plain, |i| sinks[i].clone()).await;
    let all = groups(&nodes);
    let [old, target, other] = ring(&all).await;
    let (leader, lagging, follower, learner) = (all[old], all[target], all[other], all[3]);
    net.isolate(lagging.node_id);

    let mut cmds: Vec<_> = (1..=5).map(|id| order(id, Ask)).collect();
    let mut confirmed = 0;
    for &cmd in &cmds {
        confirmed = leader.send(cmd).await;
        leader.confirm(confirmed).await;
    }
    sinks[old].block(true);
    cmds.push(by_user(1, order(6, Bid)));
    let trade = leader.send(cmds[5]).await;
    sinks[old].stuck_on(trade).await;
    wait_until!(learner.applied() == trade);
    let live = leader.hash();

    learner.trigger_snapshot().await;
    for g in [leader, learner, follower] {
        wait_until!(g.snapshot_index() == Some(trade));
        assert_eq!(g.stored().await, learner.stored().await);
    }
    let seen = lagging.raft.metrics().borrow_watched().last_log_index;
    wait_until!(leader.purged() > seen);
    assert_eq!((builds(&nodes[old]), builds(&nodes[other])), (0, 0));
    assert!(lagging.stored().await.is_none());

    net.isolate(learner.node_id);
    if let Some(service) = &service {
        assert_eq!(service.lock().published, 1);
        service.lock().offline = true;
    }
    net.heal(lagging.node_id);
    leader.reconnect(lagging.node_id).await;
    wait_until!(lagging.snapshot_index() == Some(trade));
    for g in [leader, lagging, follower, learner] {
        wait_until!(g.applied() == trade);
        assert_eq!((g.watermark(), g.pending()), (confirmed, 1));
        assert_eq!(g.hash(), live);
    }
    assert_eq!(mq.snapshot_events(), expected(&cmds[..5]));

    follower.elect(false);
    net.isolate(leader.node_id);
    lagging.leads().await;
    lagging.confirm(trade).await;
    assert_eq!(*sinks[target].attempts.lock(), [trade]);
    assert_eq!(lagging.hash(), live);
    assert_eq!(mq.snapshot_events(), expected(&cmds));
    assert!(trail(&mq).ends_with(&[
        "cancel 1 1 SelfTradePrevention".into(),
        "trade 6x2 1@100 left 0".into(),
        "Ask 100 3/3".into()
    ]));
    cmds.push(order(7, Bid));
    let last = lagging.send(cmds[6]).await;
    net.heal(leader.node_id);
    net.heal(learner.node_id);
    lagging.settle(&nodes).await;
    assert_eq!(mq.snapshot_events(), expected(&cmds));

    leader.elect(false);
    follower.elect(true);
    sinks[target].block(true);
    cmds.push(order(8, Bid));
    let pending = lagging.send(cmds[7]).await;
    sinks[target].stuck_on(pending).await;
    wait_until!(follower.applied() == pending);
    assert_eq!((follower.watermark(), follower.pending()), (last, 1));
    let live = lagging.hash();
    net.isolate(lagging.node_id);
    follower.leads().await;
    follower.confirm(pending).await;
    assert_eq!(*sinks[other].attempts.lock(), [pending]);
    net.heal(lagging.node_id);
    follower.reconnect(lagging.node_id).await;
    follower.settle(&nodes).await;
    assert_eq!(follower.hash(), live);
    assert_eq!(mq.snapshot_events(), expected(&cmds));
    if let Some(service) = service {
        wait_until!(service.lock().failed_requests > 0);
    }
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn re_elected_leader_resends_retained_events_without_executing_twice() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let sinks = [(); 3].map(|_| Sink::new(mq.clone()));
    let single = |opts: &mut GroupOptions| opts.relay_config.max_record_bytes = 1;
    let nodes = net.start(VOTERS, single, |i| sinks[i].clone()).await;
    let [a, b, c] = groups(&nodes);
    c.elect(false);
    let block = |blocked| sinks.iter().for_each(|sink| sink.block(blocked));
    let transfer = async |from: Group<'_>, to: Group<'_>| {
        let trigger = from.raft.trigger();
        trigger.transfer_leader(to.node_id).await.unwrap();
        to.leads().await;
    };
    let sides = [Ask, Ask, Bid, Ask, Bid, Ask, Bid, Ask];
    let cmds: Vec<_> = (1..).zip(sides).map(|(id, side)| order(id, side)).collect();
    a.leads().await;
    let first = a.send(cmds[0]).await;
    a.settle(&nodes).await;

    block(true);
    let resting = a.send(cmds[1]).await;
    let trade = a.send(cmds[2]).await;
    sinks[0].stuck_on(resting).await;
    transfer(a, b).await;
    let third = b.send(cmds[3]).await;
    let fourth = b.send(cmds[4]).await;
    wait_until!(a.applied() == fourth);
    assert_eq!((a.watermark(), a.pending()), (first, 4));
    assert_eq!(a.hash(), b.hash());

    transfer(b, a).await;
    let fifth = a.send(cmds[5]).await;
    assert_eq!((a.watermark(), a.pending()), (first, 5));
    assert_eq!(mq.snapshot_events(), expected(&cmds[..1]));
    block(false);
    a.settle(&nodes).await;
    let mut attempts = sinks[0].attempts.lock().clone();
    attempts.dedup();
    assert_eq!(attempts, [first, resting, trade, third, fourth, fifth]);

    block(true);
    a.send(cmds[6]).await;
    transfer(a, b).await;
    block(false);
    b.send(cmds[7]).await;
    b.settle(&nodes).await;
    assert_eq!(mq.snapshot_events(), expected(&cmds));
    for n in &nodes {
        assert_eq!(stats(n).commands_executed, 8);
    }
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failover_during_a_downstream_stall_delivers_every_buffered_event_once() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let nodes = net.start(VOTERS, plain, |_| mq.clone()).await;
    let all = groups(&nodes);
    let [old, next, other] = ring(&all).await.map(|i| all[i]);
    for id in 1..=5 {
        old.send(gtc(id, Ask, 10_000 + id as i64 * 10, 10)).await;
    }
    old.settle(&nodes).await;
    let confirmed = old.watermark();
    mq.set_paused(true);
    for id in 6..=10 {
        old.send(gtc(id, Bid, 10_050, 5)).await;
    }
    for g in [next, other] {
        wait_until!(g.pending() == 5);
        assert_eq!((g.watermark(), g.hash()), (confirmed, old.hash()));
    }
    net.isolate(old.node_id);
    mq.set_paused(false);
    let mut leader = 0;
    wait_until!({
        let found = wait_for_leader(&next.raft, Duration::from_millis(300)).await;
        leader = found.unwrap_or(old.node_id);
        leader != old.node_id
    });
    let leader = all[leader as usize - 1];
    for id in 11..=13 {
        leader.send(gtc(id, Bid, 9_900, 7)).await;
    }
    net.heal(old.node_id);
    leader.settle(&nodes).await;
    assert_eq!(only("trade", &mq).len(), 5);
    mq.assert_contiguous_no_gaps().unwrap();
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_leader_adopts_a_newer_snapshot_only_after_catching_up() {
    run_stalled_leader(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_ahead_of_a_stalled_leader_takes_over_without_losing_events() {
    run_stalled_leader(true).await;
}

async fn run_stalled_leader(failover: bool) {
    let (endpoint, _service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let sinks = [(); 4].map(|_| Sink::new(mq.clone()));
    let configure = |opts: &mut GroupOptions| {
        opts.contracts = (1..=30).map(|id| (id, Default::default())).collect();
        opts.snapshot_schedule = None;
        opts.relay_config.order_reject_bytes = 1_500;
        opts.relay_config.apply_stall_bytes = 2_000;
        opts.batcher_config.max_batch_wait = Duration::from_millis(100);
    };
    let nodes = net.start(CLUSTER, configure, |i| sinks[i].clone()).await;
    let all = groups(&nodes);
    let [from, to, spare] = ring(&all).await;
    let [leader, next, other, learner] = [from, to, spare, 3].map(|i| all[i]);
    let block = |blocked| sinks.iter().for_each(|sink| sink.block(blocked));
    join_all((1..=30).map(|c| leader.on(c, order(c.into(), Ask)))).await;
    leader.settle(&nodes).await;

    block(true);
    let mut stuck = JoinSet::new();
    for c in 1..=30 {
        let batcher = leader.batcher.clone();
        stuck.spawn(async move { batcher.submit(c, cancel(c.into(), c.into())).await });
    }
    wait_until!([next, other, learner].iter().all(|g| g.active() == 0));
    let tip = learner.applied();
    learner.trigger_snapshot().await;
    wait_until!(
        [next, other]
            .iter()
            .all(|g| g.snapshot_index() == Some(tip))
    );
    sleep(Duration::from_millis(200)).await;
    assert!(leader.applied() < tip && leader.active() > 0);
    assert_eq!((leader.snapshot_index(), leader.purged()), (None, None));
    assert!(!net.file(leader.node_id, "snapshot.bin").exists());
    assert_eq!((next.pending(), mq.unique_event_count()), (30, 60));
    assert!(sinks[to].attempts.lock().is_empty());

    if failover {
        other.elect(false);
        net.isolate(leader.node_id);
        wait_until!(next.raft.metrics().borrow_watched().state.is_leader());
        block(false);
        next.leads().await;
        wait_until!(next.pending() == 0);
        net.heal(leader.node_id);
        next.settle(&nodes).await;
    } else {
        block(false);
        leader.settle(&nodes).await;
    }
    wait_until!(leader.snapshot_index() == Some(tip));
    let all = (1..=30).flat_map(|c| {
        let canceled = format!("cancel {c} 1 UserRequest");
        let accepted = format!("accept {c} 1");
        [
            accepted,
            "Ask 100 1/1".into(),
            canceled,
            "Ask 100 0/0".into(),
        ]
    });
    assert_eq!(trail(&mq), all.collect::<Vec<_>>());
    timeout(WAIT, stuck.join_all()).await.unwrap();
    stop(nodes).await;
}
