use tokio::task::JoinSet;

use super::*;

type Pair = [MatchCommand; 2];

fn expected_pairs(pairs: &[Pair]) -> Vec<MatchEvent> {
    let [seven, eight] = [0, 1].map(|i| pairs.iter().map(|pair| pair[i]).collect::<Vec<_>>());
    [replay(7, &seven), replay(8, &eight)].concat()
}

async fn both(g: Group<'_>, pair: Pair, rejections: [Option<RejectReason>; 2]) -> [u64; 2] {
    let (a, b) = tokio::join!(biased; g.on(7, pair[0]), g.on(8, pair[1]));
    assert_eq!([a.reject_reason, b.reject_reason], rejections, "{pair:?}");
    assert_eq!(b.log_index, a.log_index + 1);
    [a.log_index, b.log_index]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 5)]
async fn cached_snapshot_serves_lagging_voter_and_two_failovers_during_s3_outage() {
    let (endpoint, service) = s3::mock().await;
    let net = Net::with(&endpoint).listing(two_books());
    let mq = Mq::new();
    let sinks = mq.split::<4>();
    let paired = |opts: &mut GroupOptions| {
        opts.batcher_config.max_batch_size = 2;
        opts.batcher_config.max_batch_wait = Duration::from_millis(25);
    };
    let nodes = net.start(CLUSTER, paired, |i| sinks[i].clone()).await;
    let all = groups(&nodes);
    let [old, target, other] = ring(&all).await;
    let (leader, lagging, follower, learner) = (all[old], all[target], all[other], all[3]);
    let executed = |i: usize| stats(&nodes[i]).commands_executed as usize;
    net.isolate(lagging.node_id);

    let resting = |id| [gtc(id, Ask, 100, 3), gtc(id, Bid, 100, 3)];
    let mut pairs: Vec<Pair> = (1..=5).map(resting).collect();
    let mut confirmed = 0;
    for &pair in &pairs {
        [_, confirmed] = both(leader, pair, [None; 2]).await;
        leader.confirm(confirmed).await;
    }
    sinks[old].block(true);
    let crossing = [by_user(1, order(6, Bid)), place(6, Ask, 100, 4, Ioc)];
    pairs.push(crossing);
    let [first, last] = both(leader, crossing, [None; 2]).await;
    sinks[old].stuck_on(first).await;
    wait_until!(learner.applied() == last);
    let live = leader.hash();

    learner.trigger_snapshot().await;
    for g in [leader, learner, follower] {
        wait_until!(g.snapshot_index() == Some(last));
        assert_eq!(g.stored().await, learner.stored().await);
    }
    let seen = lagging.raft.metrics().borrow_watched().last_log_index;
    wait_until!(leader.purged() > seen);
    assert_eq!((builds(&nodes[old]), builds(&nodes[other])), (0, 0));
    net.isolate(learner.node_id);
    service.lock().offline = true;
    net.heal(lagging.node_id);
    leader.reconnect(lagging.node_id).await;
    wait_until!(lagging.snapshot_index() == Some(last));
    for g in all {
        wait_until!(g.applied() == last);
        assert_eq!((g.watermark(), g.pending()), (confirmed, 2));
        assert_eq!(g.hash(), live);
    }
    assert_eq!(lagging.depth(7), (vec![], vec![(100, 11)]));
    assert_eq!(mq.untimed(), expected_pairs(&pairs[..5]));

    follower.elect(false);
    net.isolate(leader.node_id);
    lagging.leads().await;
    lagging.confirm(last).await;
    assert_eq!((executed(target), lagging.hash()), (0, live));
    assert_eq!(mq.untimed(), expected_pairs(&pairs));
    pairs.push(crossing);
    both(lagging, crossing, [Some(DuplicateOrderId); 2]).await;
    pairs.push([gtc(7, Bid, 101, 1); 2]);
    let [_, last] = both(lagging, pairs[7], [None, Some(InvalidPrice)]).await;
    net.heal(leader.node_id);
    net.heal(learner.node_id);
    lagging.settle(&nodes).await;

    leader.elect(false);
    follower.elect(true);
    sinks[target].block(true);
    pairs.push([order(8, Bid), order(8, Ask)]);
    let pending = both(lagging, pairs[8], [None; 2]).await;
    sinks[target].stuck_on(pending[0]).await;
    wait_until!(follower.applied() == pending[1]);
    assert_eq!((follower.watermark(), follower.pending()), (last, 2));
    let live = lagging.hash();
    net.isolate(lagging.node_id);
    follower.leads().await;
    follower.confirm(pending[1]).await;
    net.heal(lagging.node_id);
    follower.reconnect(lagging.node_id).await;
    follower.settle(&nodes).await;
    assert_eq!(follower.hash(), live);
    assert_eq!(mq.untimed(), expected_pairs(&pairs));
    assert_eq!([old, target, other, 3].map(executed), [18, 6, 18, 18]);
    assert!(service.lock().failed_requests > 0);
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn re_elected_leader_resends_retained_events_without_executing_twice() {
    let (net, mq) = (Net::new(), Mq::new());
    let sinks = mq.split::<3>();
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
    let sides = [Ask, Bid, Ask, Bid, Ask, Bid, Ask, Bid];
    let mut cmds: Vec<_> = (1..).zip(sides).map(|(id, side)| order(id, side)).collect();
    cmds[1] = place(2, Bid, 100, 3, Ioc);
    a.leads().await;
    let first = a.send(cmds[0]).await;
    a.settle(&nodes).await;

    block(true);
    let mut sent = vec![first, a.send(cmds[1]).await, a.send(cmds[2]).await];
    sinks[0].stuck_on(sent[1]).await;
    transfer(a, b).await;
    sent.extend([b.send(cmds[3]).await, b.send(cmds[4]).await]);
    wait_until!(a.applied() == sent[4]);
    assert_eq!((a.watermark(), a.pending()), (first, 4));
    transfer(b, a).await;
    sent.push(a.send(cmds[5]).await);
    assert_eq!((a.watermark(), a.pending()), (first, 5));
    assert_eq!(mq.untimed(), expected(&cmds[..1]));
    block(false);
    a.settle(&nodes).await;
    let mut attempts = sinks[0].attempts.lock().clone();
    attempts.dedup();
    assert_eq!(attempts, sent);

    block(true);
    a.send(cmds[6]).await;
    transfer(a, b).await;
    block(false);
    b.send(cmds[7]).await;
    b.settle(&nodes).await;
    assert_eq!(mq.untimed(), expected(&cmds));
    assert!(nodes.iter().all(|n| stats(n).commands_executed == 8));
    finish(nodes, &mq).await;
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
    let contracts = (1..=30).map(|id| (id, Default::default()));
    let net = Net::with(&s3::mock().await.0).listing(contracts.collect());
    let mq = Mq::new();
    let sinks = mq.split::<4>();
    let configure = |opts: &mut GroupOptions| {
        manual(opts);
        opts.relay_config.order_reject_bytes = 700;
        opts.relay_config.apply_stall_bytes = 900;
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
    assert_eq!((next.pending(), mq.events().len()), (30, 30));

    let mut last = leader;
    if failover {
        other.elect(false);
        net.isolate(leader.node_id);
        wait_until!(next.raft.metrics().borrow_watched().state.is_leader());
        block(false);
        next.leads().await;
        wait_until!(next.pending() == 0);
        net.heal(leader.node_id);
        last = next;
    }
    block(false);
    last.settle(&nodes).await;
    wait_until!(leader.snapshot_index() == Some(tip));
    let all = (1..=30).flat_map(|c| [format!("accept {c} 1"), format!("cancel {c} 1 UserRequest")]);
    assert_eq!(mq.trail(), all.collect::<Vec<_>>());
    timeout(WAIT, stuck.join_all()).await.unwrap();
    stop(nodes).await;
}
