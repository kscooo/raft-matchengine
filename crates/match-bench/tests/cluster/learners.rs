use super::*;
use match_raft::MarketDataSink;

pub fn quotes(commands: &[MatchCommand]) -> Vec<PublicMarketEvent> {
    let mut book = OrderBook::new(1, 64);
    book.public.events = Some(vec![]);
    for &cmd in commands {
        book.execute(cmd, &mut vec![]);
    }
    book.public.events.unwrap()
}

pub fn follow(full: Depth, events: &[PublicMarketEvent]) -> Depth {
    let mut seq = full.seq;
    let mut levels = [full.bids, full.asks].map(|side| {
        let levels = side
            .into_iter()
            .map(|(price, qty, orders)| (price, (qty, orders)));
        levels.collect::<BTreeMap<_, _>>()
    });
    for event in events.iter().filter(|event| event.seq() > full.seq) {
        seq += 1;
        assert_eq!(event.seq(), seq);
        if let PublicMarketEvent::BookLevelDelta {
            side,
            price,
            total_qty,
            order_count,
            ..
        } = *event
        {
            levels[side as usize].insert(price, (total_qty, order_count));
        }
    }
    let [bids, asks] = levels.map(|side| {
        let kept = side.into_iter().filter(|(_, (_, orders))| *orders > 0);
        kept.map(|(price, (qty, orders))| (price, qty, orders))
    });
    Depth {
        seq,
        bids: bids.rev().collect(),
        asks: asks.collect(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learners_offload_snapshots_and_market_data_without_affecting_quorum() {
    let (endpoint, _service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let seen = Arc::new(Mutex::new(vec![]));
    let collected = seen.clone();
    let market_data: MarketDataSink = Arc::new(move |_, events| {
        collected.lock().extend_from_slice(events);
    });
    let pull = |n: &MultiRaftNode| group(n).state_machine.depth(1).unwrap();
    let start = async |id, role| {
        let mut n = node(id);
        let mut opts = net.opts(role);
        opts.snapshot_schedule.as_mut().unwrap().wal_bytes = 1;
        let added = n.add_contract_group(opts, Some(mq.clone()), Some(market_data.clone()));
        added.await.unwrap();
        net.serve(&n).await;
        n
    };
    let mut nodes = vec![];
    for (id, role) in (1..).zip(CLUSTER.into_iter().chain([MarketDataLearner])) {
        nodes.push(start(id, role).await);
    }
    bootstrap(&nodes, 1).await;
    let first = group(&nodes[0]);
    let leader = wait_for_leader(&first.raft, WAIT).await.unwrap();
    let g = group(&nodes[leader as usize - 1]);
    let mut cmds: Vec<_> = (1..=40)
        .map(|id| match id % 4 {
            0 => market(id, Bid, 5, 500, None),
            2 => gtc(id, Ask, 10_100 + id as i64, 10),
            _ => gtc(id, Bid, 9_900 - id as i64, 10),
        })
        .collect();
    for &cmd in &cmds {
        g.send(cmd).await;
    }
    g.settle(&nodes).await;
    let live = seen.lock().clone();
    assert_eq!(live, quotes(&cmds));
    assert_eq!(follow(Depth::default(), &live), pull(&nodes[4]));
    let public = live.iter().filter_map(|event| match *event {
        PublicMarketEvent::Trade {
            taker_side,
            price,
            qty,
            ..
        } => Some((taker_side, price, qty)),
        _ => None,
    });
    let private = mq.snapshot_events().into_iter().filter_map(|e| match e {
        MatchEvent::TradeExecuted {
            taker_side,
            price,
            qty,
            ..
        } => Some((taker_side, price, qty)),
        _ => None,
    });
    assert!(public.eq(private));

    net.isolate(5);
    let behind = group(&nodes[4]).raft.metrics();
    let behind = behind.borrow_watched().last_log_index;
    for id in 41..=50 {
        cmds.push(gtc(id, Bid, 9_800, 10));
        g.send(cmds[id as usize - 1]).await;
    }
    wait_until!(g.purged() > behind);
    let joiner = net.join(6, net.opts(SnapshotLearner), mq.clone()).await;
    let peer = BasicNode::default();
    g.raft.add_learner(6, peer, true).await.unwrap();
    net.heal(5);
    g.settle(&nodes).await;
    let full = pull(&nodes[4]);
    cmds.push(order(51, Bid));
    g.send(cmds[50]).await;
    g.settle(&nodes).await;
    g.settle(std::slice::from_ref(&joiner)).await;
    assert!(group(&joiner).snapshot_index().is_some());
    let missed = quotes(&cmds).len() - seen.lock().len();
    assert!(missed > 0);
    assert_eq!(follow(full, &seen.lock()), pull(&nodes[4]));

    nodes.pop().unwrap().shutdown().await;
    nodes.push(start(5, MarketDataLearner).await);
    let g = group(&nodes[leader as usize - 1]);
    g.raft.write_blank().await.unwrap();
    wait_until!(group(&nodes[4]).applied() == g.applied());
    cmds.push(order(52, Bid));
    g.send(cmds[51]).await;
    g.settle(&nodes).await;
    let (all, got) = (quotes(&cmds), seen.lock().clone());
    assert_eq!((got.len() + missed, got.last()), (all.len(), all.last()));
    assert!(got.iter().all(|e| all[e.seq() as usize - 1] == *e));

    let orders = async {
        for id in 101..=250 {
            let side = if id % 2 == 0 { Bid } else { Ask };
            g.send(gtc(id, side, 10_000 + (id % 7) as i64, 1 + id % 3))
                .await;
        }
    };
    let pulls = async {
        let mut pulls = vec![];
        for _ in 0..100 {
            pulls.push(pull(&nodes[4]));
            sleep(Duration::from_millis(1)).await;
        }
        pulls
    };
    let ((), pulls) = tokio::join!(orders, pulls);
    g.settle(&nodes).await;
    let end = pull(&nodes[4]);
    assert!(
        pulls
            .iter()
            .any(|p| p.seq > all.len() as u64 && p.seq < end.seq)
    );
    for full in pulls {
        assert_eq!(follow(full, &seen.lock()), end);
    }
    finish(nodes.into_iter().chain([joiner]), &mq).await;
}
