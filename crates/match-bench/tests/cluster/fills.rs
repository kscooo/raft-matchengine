use std::ops::RangeBounds;

use match_raft::market_data::proto::{self, Fill, FillBatch, FillsRequest};
use tonic::{Code, Status, Streaming};

use super::market_data::{Client, dial};
use super::*;

pub(super) struct Fills {
    contract_id: u32,
    stream: Streaming<FillBatch>,
    start: u64,
    pub events: Vec<MatchEvent>,
}

impl Fills {
    pub async fn open(
        client: &Client,
        contract_id: u32,
        user: Option<u64>,
    ) -> Result<Self, Status> {
        let mut client = client.clone();
        let reply = client.subscribe_fills(FillsRequest {
            contract_id,
            user_id: user,
        });
        let mut stream = timeout(WAIT, reply).await.unwrap()?.into_inner();
        let first = timeout(WAIT, stream.message()).await.unwrap()?.unwrap();
        assert!(first.fills.is_empty());
        Ok(Self {
            contract_id,
            stream,
            start: first.last_seq,
            events: vec![],
        })
    }

    async fn next(&mut self) -> Result<(), Status> {
        let batch = timeout(WAIT, self.stream.message()).await;
        let FillBatch { last_seq, fills } = batch.expect("no fill")?.expect("no status");
        assert_eq!(fills.last().unwrap().seq, last_seq);
        let contract_id = self.contract_id;
        self.events.extend(fills.into_iter().map(|fill| {
            let taker_side = match fill.taker_side() {
                proto::Side::Bid => Bid,
                proto::Side::Ask => Ask,
                proto::Side::Unspecified => panic!("missing side"),
            };
            let Fill {
                seq,
                maker_order_id,
                maker_user_id,
                taker_order_id,
                taker_user_id,
                price,
                qty,
                maker_remaining,
                timestamp_ns,
                ..
            } = fill;
            MatchEvent::TradeExecuted {
                seq,
                contract_id,
                timestamp_ns,
                maker_order_id,
                maker_user_id,
                taker_order_id,
                taker_user_id,
                taker_side,
                price,
                qty,
                maker_remaining,
            }
        }));
        Ok(())
    }

    async fn until(&mut self, count: usize) {
        while self.events.len() < count {
            self.next().await.unwrap();
        }
        assert_eq!(self.events.len(), count);
    }

    pub async fn end(&mut self) -> Code {
        loop {
            if let Err(status) = self.next().await {
                return status.code();
            }
        }
    }
}

async fn refusal(client: &Client, contract: u32) -> Code {
    let opened = Fills::open(client, contract, None).await;
    opened.err().unwrap().code()
}

fn trades(events: &[MatchEvent], contract: u32, range: impl RangeBounds<u64>) -> Vec<MatchEvent> {
    let trades = events.iter().copied().filter(|event| {
        matches!(event, MatchEvent::TradeExecuted { seq, contract_id, .. }
            if *contract_id == contract && range.contains(seq))
    });
    trades.collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fills_do_not_wait_for_the_mq_and_can_be_limited_to_one_user() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let sink = Sink::new(mq.clone());
    let configure = |opts: &mut GroupOptions| opts.contracts = two_books();
    let roles = [Voter, MarketDataLearner];
    let nodes = net.start(roles, configure, |_| sink.clone()).await;
    let [g, learner] = groups(&nodes);
    let (leader, client) = (dial(&nodes[0]).await, dial(&nodes[1]).await);
    assert_eq!(refusal(&leader, 7).await, Code::Unavailable);
    assert_eq!(refusal(&client, 1).await, Code::NotFound);

    g.on(7, by_user(1, gtc(1, Ask, 100, 5))).await;
    let start = g.on(7, by_user(2, gtc(2, Bid, 100, 1))).await.last_seq;
    g.settle(&nodes).await;
    sink.block(true);
    let mut feeds = vec![];
    for user in [None, Some(1), Some(3), Some(77)] {
        let feed = Fills::open(&client, 7, user).await.unwrap();
        assert_eq!(feed.start, start);
        feeds.push(feed);
    }
    for (contract, user, cmd) in [
        (7, 2, gtc(3, Bid, 100, 2)),
        (8, 1, gtc(1, Ask, 100, 1)),
        (8, 3, gtc(2, Bid, 100, 1)),
        (7, 2, gtc(4, Ask, 101, 3)),
        (7, 3, gtc(5, Bid, 101, 1)),
        (7, 3, gtc(6, Bid, 101, 2)),
        (7, 1, gtc(7, Bid, 101, 1)),
        (7, 1, gtc(8, Ask, 102, 1)),
        (7, 1, gtc(9, Bid, 102, 2)),
        (7, 77, gtc(10, Ask, 102, 1)),
    ] {
        let reply = g.on(contract, by_user(user, cmd)).await;
        assert_eq!(reply.rejection, None);
    }
    let own = "trade 10x9 1@102 left 0";
    for (feed, expected) in feeds.iter_mut().zip([
        &[
            "trade 3x1 2@100 left 2",
            "trade 5x1 1@100 left 1",
            "trade 6x1 1@100 left 0",
            "trade 6x4 1@101 left 2",
            "trade 7x4 1@101 left 1",
            "trade 9x4 1@101 left 0",
            own,
        ][..],
        &[
            "trade 3x1 2@100 left 2",
            "trade 5x1 1@100 left 1",
            "trade 6x1 1@100 left 0",
            "trade 7x4 1@101 left 1",
            "trade 9x4 1@101 left 0",
            own,
        ],
        &[
            "trade 5x1 1@100 left 1",
            "trade 6x1 1@100 left 0",
            "trade 6x4 1@101 left 2",
        ],
        &[own],
    ]) {
        feed.until(expected.len()).await;
        let fills = feed.events.iter().copied().map(describe);
        assert_eq!(fills.collect::<Vec<_>>(), expected);
    }
    assert!(g.pending() > 0);
    assert!(mq.snapshot_events().iter().all(|e| e.seq() <= start));

    sink.block(false);
    g.settle(&nodes).await;
    assert_eq!(learner.active(), 0);
    let delivered = trades(&mq.snapshot_events(), 7, start + 1..);
    assert_eq!(feeds[0].events, delivered);
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fills_missed_between_two_subscriptions_are_found_in_the_mq() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let nodes = net.start(VOTERS, plain, |_| mq.clone()).await;
    let all = groups(&nodes);
    let [old, target, other] = ring(&all).await;
    let (first, second) = (dial(&nodes[target]).await, dial(&nodes[other]).await);
    let load = async |leader: usize, ids: std::ops::RangeInclusive<u64>| {
        for id in ids {
            let side = if id % 2 == 1 { Ask } else { Bid };
            all[leader].send(order(id, side)).await;
        }
    };
    let mut feed = Fills::open(&first, 1, None).await.unwrap();
    load(old, 1..=20).await;
    feed.until(10).await;
    all[old].settle(&nodes).await;

    all[other].elect(false);
    net.isolate(old as u64 + 1);
    all[target].leads().await;
    assert_eq!(feed.end().await, Code::Aborted);
    assert_eq!(refusal(&first, 1).await, Code::Unavailable);
    load(target, 21..=40).await;
    let joiners = async {
        let mut joined = vec![];
        for _ in 0..20 {
            joined.push(Fills::open(&second, 1, None).await.unwrap());
            sleep(Duration::from_millis(2)).await;
        }
        joined
    };
    let ((), mut joined) = tokio::join!(load(target, 41..=140), joiners);
    net.heal(old as u64 + 1);
    all[target].reconnect(old as u64 + 1).await;
    all[target].settle(&nodes).await;

    let events = mq.snapshot_events();
    let end = events.last().unwrap().seq();
    assert!((joined.iter()).any(|f| (joined[0].start + 1..end).contains(&f.start)));
    for f in &mut joined {
        let expected = trades(&events, 1, f.start + 1..);
        f.until(expected.len()).await;
        assert_eq!(f.events, expected);
    }
    let last = feed.events.last().unwrap().seq();
    let missed = trades(&events, 1, last + 1..=joined[0].start);
    assert!(missed.len() >= 9);
    let seen = [&feed.events[..], &missed, &joined[0].events].concat();
    assert_eq!(seen, trades(&events, 1, ..));
    finish(nodes, &mq).await;
}
