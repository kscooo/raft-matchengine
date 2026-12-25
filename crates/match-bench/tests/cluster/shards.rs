use std::fmt::Debug;

use match_events::EventBatch;
use match_events::proto::{self, Trade, TradeBatch};
use match_raft::{Route, Routing};
use prost::Message;

use super::relay::Manual;
use super::*;

fn owned(event: &MatchEvent, shards: u64, shard: u64) -> bool {
    let users = match *event {
        MatchEvent::OrderAccepted { user_id, .. }
        | MatchEvent::OrderRejected { user_id, .. }
        | MatchEvent::OrderCanceled { user_id, .. }
        | MatchEvent::OrderAmended { user_id, .. } => [user_id; 2],
        MatchEvent::TradeExecuted {
            maker_user_id,
            taker_user_id,
            ..
        } => [maker_user_id, taker_user_id],
    };
    users.iter().any(|user| user % shards == shard)
}

fn public(event: &MatchEvent) -> Option<Trade> {
    let MatchEvent::TradeExecuted {
        seq,
        timestamp_ns,
        taker_side,
        price,
        qty,
        ..
    } = *event
    else {
        return None;
    };
    let taker_side = match taker_side {
        Bid => proto::Side::Bid,
        Ask => proto::Side::Ask,
    };
    Some(Trade {
        seq,
        timestamp_ns,
        taker_side: taker_side.into(),
        price,
        qty,
    })
}

fn accept<T: PartialEq + Debug>(seen: &mut Vec<T>, items: Vec<T>, seq: fn(&T) -> u64) -> usize {
    let mut duplicates = 0;
    for item in items {
        if seen.last().is_none_or(|last| seq(last) < seq(&item)) {
            seen.push(item);
            continue;
        }
        let first = seen.binary_search_by_key(&seq(&item), seq);
        assert_eq!(seen[first.expect("overtaken by a later event")], item);
        duplicates += 1;
    }
    duplicates
}

pub(super) struct Consumers {
    shards: u64,
    reports: BTreeMap<(u64, u32), Vec<MatchEvent>>,
    trades: BTreeMap<u32, Vec<Trade>>,
    pub duplicates: usize,
}

impl Consumers {
    pub fn new(shards: u64) -> Self {
        Self {
            shards,
            reports: BTreeMap::new(),
            trades: BTreeMap::new(),
            duplicates: 0,
        }
    }

    pub fn routing(&self) -> Routing {
        Routing {
            report_shards: self.shards.try_into().unwrap(),
            trades: self.shards > 1,
        }
    }

    pub fn read(&mut self, route: Route, payload: &[u8]) {
        self.duplicates += match route {
            Route::Reports { shard } => {
                let batch = EventBatch::decode(payload).unwrap();
                let seen = self.reports.entry((shard, batch.contract_id)).or_default();
                accept(seen, batch.events, MatchEvent::seq)
            }
            Route::Trades => {
                let batch = TradeBatch::decode(payload).unwrap();
                let seen = self.trades.entry(batch.contract_id).or_default();
                accept(seen, batch.trades, |trade| trade.seq)
            }
        };
    }

    pub fn check(&self) -> Vec<MatchEvent> {
        let mut merged = BTreeMap::<u32, BTreeMap<u64, MatchEvent>>::new();
        for (&(_, contract), events) in &self.reports {
            let all = merged.entry(contract).or_default();
            for &event in events {
                let other = all.insert(event.seq(), event);
                assert!(other.is_none_or(|other| other == event));
            }
        }
        for (contract, all) in &merged {
            assert!(all.keys().copied().eq(1..=all.len() as u64));
            assert!(all.values().is_sorted_by_key(|e| e.timestamp_ns()));
            for shard in 0..self.shards {
                let own = all.values().filter(|e| owned(e, self.shards, shard));
                let seen = self.reports.get(&(shard, *contract));
                assert!(own.eq(seen.into_iter().flatten()), "shard {shard}");
            }
            if self.shards > 1 {
                let trades: Vec<_> = all.values().filter_map(public).collect();
                assert_eq!(self.trades.get(contract), Some(&trades));
            }
        }
        merged
            .into_values()
            .flat_map(BTreeMap::into_values)
            .collect()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_trade_is_confirmed_only_after_both_shards_and_the_trades_topic_have_it() {
    let mut consumers = Consumers::new(3);
    let mq = Manual::new(consumers.routing());
    let net = Net::new();
    let nodes = net.start([Voter], plain, |_| mq.clone()).await;
    let [g] = groups(&nodes);
    let [zero, one, two] = [0, 1, 2].map(|shard| Route::Reports { shard });
    let sent = async |count: usize| {
        wait_until!(mq.sent() == count);
        sleep(Duration::from_millis(50)).await;
        let routes: Vec<_> = mq.records().iter().map(|r| r.route).collect();
        assert_eq!(routes.len(), count);
        routes
    };

    let maker = g.send(order(3, Ask)).await;
    assert_eq!(sent(1).await, [zero]);
    mq.ack(0);
    g.confirm(maker).await;

    let trade = g.send(order(4, Bid)).await;
    assert_eq!(sent(4).await[1..], [zero, one, Route::Trades]);
    let later = g.send(order(5, Ask)).await;
    assert_eq!(sent(5).await[4], two);
    for i in [4, 3, 1] {
        mq.ack(i);
        sleep(Duration::from_millis(50)).await;
        assert_eq!((g.watermark(), g.pending()), (maker, 2));
    }
    mq.ack(2);
    g.confirm(later).await;
    assert!(trade < later);

    let same_shard = g.send(order(8, Bid)).await;
    assert_eq!(sent(7).await[5..], [two, Route::Trades]);
    mq.ack(5);
    mq.ack(6);
    g.confirm(same_shard).await;
    g.send(order(10, Ask)).await;
    let amended = g.send(amend(10, 10, 101, 2)).await;
    assert_eq!(sent(9).await[7..], [one, one]);
    mq.ack(7);
    mq.ack(8);
    g.confirm(amended).await;
    for record in mq.records() {
        consumers.read(record.route, &record.payload);
    }
    let orders = [(3, Ask), (4, Bid), (5, Ask), (8, Bid), (10, Ask)];
    let mut cmds = orders.map(|(id, side)| order(id, side)).to_vec();
    cmds.push(amend(10, 10, 101, 2));
    assert_eq!(untimed(consumers.check()), expected(&cmds));
    assert_eq!((g.pending(), consumers.duplicates), (0, 0));
    stop(nodes).await;
}
