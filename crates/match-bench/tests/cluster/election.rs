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

type Pair = [MatchCommand; 2];

fn expected_pairs(pairs: &[Pair]) -> Vec<MatchEvent> {
    let books = [(7, 0), (8, 1)].map(|(contract, i)| {
        let commands: Vec<_> = pairs.iter().map(|pair| pair[i]).collect();
        replay(contract, &commands)
    });
    books.concat()
}

async fn both(g: Group<'_>, pair: Pair, rejections: [Option<RejectReason>; 2]) -> [u64; 2] {
    let (a, b) = tokio::join!(biased; g.on(7, pair[0]), g.on(8, pair[1]));
    assert_eq!([a.rejection, b.rejection], rejections, "{pair:?}");
    assert_eq!(b.applied_log_index, a.applied_log_index + 1);
    [a.applied_log_index, b.applied_log_index]
}

async fn run_elections(endpoint: s3::Endpoint, service: Option<Arc<Mutex<s3::Service>>>) {
    let net = Net::with(&endpoint);
    let mq = MemoryDownstream::new();
    let sinks = [(); 4].map(|_| Sink::new(mq.clone()));
    let configure = |opts: &mut GroupOptions| {
        opts.contracts = two_books();
        opts.batcher_config.max_batch_size = 2;
        opts.batcher_config.max_batch_wait = Duration::from_millis(25);
    };
    let nodes = net.start(CLUSTER, configure, |i| sinks[i].clone()).await;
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
    let entries = stats(&nodes[old]).entries_per_batch;
    assert_eq!((entries.count, entries.min, executed(old)), (6, 2, 12));
    sinks[old].stuck_on(first).await;
    assert!(!sinks[old].attempts.lock().contains(&last));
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
    assert!(lagging.stored().await.is_none());

    net.isolate(learner.node_id);
    if let Some(service) = &service {
        assert_eq!(service.lock().published, 1);
        service.lock().offline = true;
    }
    net.heal(lagging.node_id);
    leader.reconnect(lagging.node_id).await;
    wait_until!(lagging.snapshot_index() == Some(last));
    for g in [leader, lagging, follower, learner] {
        wait_until!(g.applied() == last);
        assert_eq!((g.watermark(), g.pending()), (confirmed, 2));
        assert_eq!(g.hash(), live);
    }
    assert_eq!(lagging.depth(7), (vec![], vec![(100, 11)]));
    assert_eq!(lagging.depth(8), (vec![(100, 11)], vec![]));
    assert_eq!(delivered(&mq), expected_pairs(&pairs[..5]));

    follower.elect(false);
    net.isolate(leader.node_id);
    lagging.leads().await;
    lagging.confirm(last).await;
    assert_eq!(*sinks[target].attempts.lock(), [first, last]);
    assert_eq!((executed(target), lagging.hash()), (0, live));
    assert_eq!(delivered(&mq), expected_pairs(&pairs));
    assert_eq!(only("cancel", &mq), ["cancel 1 3 SelfTradePrevention"]);
    let taken = ["trade 6x1 3@100 left 0", "trade 6x2 1@100 left 2"];
    assert_eq!(only("trade", &mq), [taken[1], taken[0], taken[1]]);
    pairs.push(crossing);
    both(lagging, crossing, [Some(DuplicateOrderId); 2]).await;
    pairs.push([gtc(7, Bid, 101, 1); 2]);
    let [_, last] = both(lagging, pairs[7], [None, Some(InvalidPrice)]).await;
    net.heal(leader.node_id);
    net.heal(learner.node_id);
    lagging.settle(&nodes).await;
    assert_eq!(delivered(&mq), expected_pairs(&pairs));
    assert!(only("trade", &mq).contains(&"trade 7x2 1@100 left 1".into()));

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
    assert_eq!(*sinks[other].attempts.lock(), pending);
    net.heal(lagging.node_id);
    follower.reconnect(lagging.node_id).await;
    follower.settle(&nodes).await;
    assert_eq!(follower.hash(), live);
    assert_eq!(delivered(&mq), expected_pairs(&pairs));
    assert_eq!([old, target, other, 3].map(executed), [18, 6, 18, 18]);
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
    assert_eq!(delivered(&mq), expected(&cmds[..1]));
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
    assert_eq!(delivered(&mq), expected(&cmds));
    for n in &nodes {
        assert_eq!(stats(n).commands_executed, 8);
    }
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
    let (endpoint, _service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let sinks = [(); 4].map(|_| Sink::new(mq.clone()));
    let configure = |opts: &mut GroupOptions| {
        opts.contracts = (1..=30).map(|id| (id, Default::default())).collect();
        opts.snapshot_schedule = None;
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
    assert_eq!((next.pending(), mq.unique_event_count()), (30, 30));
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
    let all = (1..=30).flat_map(|c| [format!("accept {c} 1"), format!("cancel {c} 1 UserRequest")]);
    assert_eq!(trail(&mq), all.collect::<Vec<_>>());
    timeout(WAIT, stuck.join_all()).await.unwrap();
    stop(nodes).await;
}
