use std::ops::RangeInclusive;

use futures::stream::{BoxStream, StreamExt, TryStreamExt, iter};
use match_api::Wire;
use match_api::proto::market_data_client::MarketDataClient;
use match_api::proto::{ContractRequest, FillBatch, UpdateBatch};
use match_core::{BookUpdate, UpdateKind::LevelChange};
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status};

use super::*;

const WINDOW: u32 = 65_535;
const MIXED: [NodeRole; 3] = [Voter, MarketDataLearner, MarketDataLearner];

pub(super) type Client = MarketDataClient<Channel>;

pub(super) async fn dial(n: &MultiRaftNode) -> Client {
    let bind = "127.0.0.1:0".parse().unwrap();
    let (addr, _) = n.serve_market_data(bind).await.unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    let endpoint = endpoint
        .initial_stream_window_size(WINDOW)
        .initial_connection_window_size(64 * WINDOW);
    Client::new(endpoint.connect().await.unwrap())
}

pub(super) async fn pull(client: &Client, contract_id: u32) -> Result<Depth, Status> {
    let mut client = client.clone();
    let depth = client.get_depth(ContractRequest { contract_id }).await?;
    Ok(Wire::decode(depth.into_inner()).unwrap())
}

pub(super) struct Feed<T> {
    stream: BoxStream<'static, Result<Vec<T>, Status>>,
    pub items: Vec<T>,
    largest: usize,
}

impl<T> Feed<T> {
    fn new(stream: BoxStream<'static, Result<Vec<T>, Status>>) -> Self {
        Self {
            stream,
            items: vec![],
            largest: 0,
        }
    }

    async fn next(&mut self) -> Result<(), Status> {
        let batch = timeout(WAIT, self.stream.next()).await;
        let batch = batch.expect("no update").expect("no status")?;
        self.largest = self.largest.max(batch.len());
        self.items.extend(batch);
        Ok(())
    }

    async fn count(&mut self, count: usize) {
        while self.items.len() < count {
            self.next().await.unwrap();
        }
        assert_eq!(self.items.len(), count);
    }

    async fn end(&mut self) -> Code {
        loop {
            if let Err(status) = self.next().await {
                return status.code();
            }
        }
    }
}

impl Feed<BookUpdate> {
    pub async fn until(&mut self, seq: u64) {
        while self.items.last().is_none_or(|u| u.seq < seq) {
            self.next().await.unwrap();
        }
        assert_eq!(self.items.last().unwrap().seq, seq);
    }
}

pub(super) async fn updates(client: &Client, contract_id: u32) -> Result<Feed<BookUpdate>, Status> {
    let mut client = client.clone();
    let opened = client.subscribe(ContractRequest { contract_id }).await?;
    let decode = |UpdateBatch {
                      first_seq,
                      timestamp_ns,
                      updates,
                  }| {
        let updates = (first_seq..).zip(updates).map(|(seq, u)| BookUpdate {
            seq,
            timestamp_ns,
            kind: Wire::decode(u.kind).unwrap(),
        });
        updates.collect()
    };
    Ok(Feed::new(opened.into_inner().map_ok(decode).boxed()))
}

async fn fills(client: &Client, contract_id: u32) -> Result<(u64, Feed<MatchEvent>), Status> {
    let mut client = client.clone();
    let request = ContractRequest { contract_id };
    let mut stream = client.subscribe_fills(request).await?.into_inner();
    let first = stream.message().await?.unwrap();
    assert!(first.fills.is_empty());
    let decode = |FillBatch { last_seq, fills }| {
        let fills: Vec<MatchEvent> = Wire::decode(fills).unwrap();
        assert_eq!(fills.last().unwrap().seq, last_seq);
        fills
    };
    Ok((first.last_seq, Feed::new(stream.map_ok(decode).boxed())))
}

async fn refusals(client: &Client, contract: u32) -> [Code; 3] {
    let refused = [
        pull(client, contract).await.err(),
        updates(client, contract).await.err(),
        fills(client, contract).await.err(),
    ];
    refused.map(|status| status.unwrap().code())
}

pub(super) fn follow(mut depth: Depth, updates: &[BookUpdate]) -> Depth {
    let start = depth.seq;
    for update in updates.iter().filter(|u| u.seq > start) {
        assert_eq!(update.seq, depth.seq + 1);
        assert!(update.timestamp_ns >= depth.timestamp_ns);
        (depth.seq, depth.timestamp_ns) = (update.seq, update.timestamp_ns);
        if let LevelChange {
            side,
            price,
            qty,
            order_count,
        } = update.kind
        {
            let (levels, sign) = match side {
                Bid => (&mut depth.bids, -1),
                Ask => (&mut depth.asks, 1),
            };
            levels.retain(|l| l.price != price);
            if order_count > 0 {
                levels.push(Level {
                    price,
                    qty,
                    order_count,
                });
            }
            levels.sort_by_key(|l| sign * l.price);
        }
    }
    depth
}

fn full(g: Group<'_>, contract: u32) -> Depth {
    g.state_machine.depth(contract).unwrap()
}

fn trades(mq: &Mq, contract: u32, range: RangeInclusive<u64>) -> Vec<MatchEvent> {
    let mut events = mq.of(contract);
    events.retain(|e| matches!(e.kind, TradeExecuted { .. }) && range.contains(&e.seq));
    events
}

async fn submit(g: Group<'_>, contract: u32, commands: impl IntoIterator<Item = MatchCommand>) {
    let sent = iter(commands).map(|cmd| g.on(contract, cmd));
    sent.buffered(64).for_each(|_| async {}).await;
}

async fn joiners<T>(join: impl AsyncFn() -> T) -> Vec<T> {
    let mut joined = vec![];
    for _ in 0..30 {
        joined.push(join().await);
        sleep(Duration::from_millis(1)).await;
    }
    joined
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn books_updates_and_fills_line_up_whenever_a_subscriber_joins() {
    let (net, mq) = (Net::new().listing(two_books()), Mq::new());
    let nodes = net.start(MIXED, plain, |_| mq.clone()).await;
    let g = group(&nodes[0]);
    let clients = join_all(nodes.iter().map(dial)).await;
    let [voter, left, right] = &clients[..] else {
        unreachable!()
    };
    assert_eq!(refusals(voter, 7).await, [Code::Unavailable; 3]);
    assert_eq!(refusals(left, 1).await, [Code::NotFound; 3]);
    assert_eq!(pull(left, 7).await.unwrap(), Depth::default());

    mq.block(true);
    let mut feeds = [
        updates(left, 7).await.unwrap(),
        updates(right, 7).await.unwrap(),
    ];
    let mut other = updates(left, 8).await.unwrap();
    let (_, mut filled) = fills(right, 7).await.unwrap();
    let cmds = (1..=600).map(|id| match id % 5 {
        0 => market(id, Bid, 5, 500, None),
        1 | 3 => gtc(id, Ask, 10_010 + (id % 37) as i64, 1 + id % 9),
        _ => gtc(id, Bid, 10_005 + (id % 11) as i64, 1 + id % 7),
    });
    let join = async || {
        let feed = updates(left, 7).await.unwrap();
        (pull(left, 7).await.unwrap(), feed)
    };
    let eight = g.on(8, gtc(1, Bid, 10, 3));
    let (_, joined, ()) = tokio::join!(eight, joiners(join), submit(g, 7, cmds));
    let end = full(g, 7);
    for (feed, client) in feeds.iter_mut().zip([left, right]) {
        feed.until(end.seq).await;
        assert_eq!(follow(Depth::default(), &feed.items), end);
        assert_eq!(pull(client, 7).await.unwrap(), end);
    }
    assert_eq!(feeds[0].items, feeds[1].items);
    assert!((joined.iter()).any(|(book, _)| (1..end.seq).contains(&book.seq)));
    for (book, mut feed) in joined {
        if book.seq < end.seq {
            feed.until(end.seq).await;
        }
        assert_eq!(follow(book, &feed.items), end);
    }
    other.count(1).await;
    assert_eq!(follow(Depth::default(), &other.items), full(g, 8));

    let all = feeds[0].items.iter();
    let traded = all.filter(|u| !matches!(u.kind, LevelChange { .. }));
    filled.count(traded.count()).await;
    assert!(g.pending() > 0 && mq.events().is_empty());
    mq.block(false);
    g.settle(&nodes).await;
    assert!(filled.items.len() > 100);
    assert_eq!(filled.items, trades(&mq, 7, 0..=u64::MAX));
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_updates_end_the_subscription_and_another_learner_continues_it() {
    let (net, mq) = (Net::with(&s3::mock().await.0), Mq::new());
    let roles = [Voter, SnapshotLearner, MarketDataLearner, MarketDataLearner];
    let nodes = net.start(roles, plain, |_| mq.clone()).await;
    let [g, builder, dedicated, _] = groups(&nodes);
    let (main, spare) = (dial(&nodes[2]).await, dial(&nodes[3]).await);
    let mut feed = updates(&main, 1).await.unwrap();
    let mut backup = updates(&spare, 1).await.unwrap();
    let (_, mut filled) = fills(&main, 1).await.unwrap();
    submit(g, 1, (1..=10).map(|id| gtc(id, Bid, 100 + id as i64, 1))).await;
    feed.until(10).await;
    let book = pull(&main, 1).await.unwrap();

    net.isolate(3);
    submit(g, 1, (11..=30).map(|id| gtc(id, Ask, 200 + id as i64, 1))).await;
    backup.until(30).await;
    let end = full(g, 1);
    wait_until!(g.pending() == 0);
    builder.publish_to(g, g.watermark()).await;
    assert_eq!(pull(&main, 1).await.unwrap(), book);
    assert_eq!(follow(book, &backup.items), end);

    net.heal(3);
    g.reconnect(3).await;
    assert_eq!([feed.end().await, filled.end().await], [Code::Aborted; 2]);
    assert_eq!(feed.items.len(), 10);
    wait_until!(dedicated.snapshot_index().is_some());
    let mut feed = updates(&main, 1).await.unwrap();
    assert_eq!(pull(&main, 1).await.unwrap(), end);
    g.send(order(31, Bid)).await;
    feed.until(31).await;
    assert_eq!(follow(end, &feed.items), full(g, 1));

    let [a, b, c, d] = nodes;
    c.shutdown().await;
    assert_eq!(feed.end().await, Code::Aborted);
    let g = group(&a);
    g.send(order(32, Bid)).await;
    let c = net.join(3, net.opts(MarketDataLearner), mq.clone()).await;
    g.reconnect(3).await;
    wait_until!(group(&c).applied() == g.applied());
    let main = dial(&c).await;
    let mut feed = updates(&main, 1).await.unwrap();
    assert_eq!(pull(&main, 1).await.unwrap(), full(g, 1));
    g.send(order(33, Bid)).await;
    feed.until(33).await;
    backup.until(33).await;
    assert_eq!(feed.items[..], backup.items[32..]);
    finish([a, b, c, d], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_subscriber_is_cut_off_without_delaying_the_others() {
    const LEVELS: u64 = 4_100;
    let (net, mq) = (Net::new(), Mq::new());
    let configure = |opts: &mut GroupOptions| opts.subscriber_backlog = 5_000;
    let [voter, learner] = net
        .start([Voter, MarketDataLearner], configure, |_| mq.clone())
        .await;
    let g = group(&voter);
    let client = dial(&learner).await;
    let mut slow = updates(&client, 1).await.unwrap();
    let mut fast = updates(&client, 1).await.unwrap();
    let (_, mut slow_fills) = fills(&client, 1).await.unwrap();
    let (_, mut fast_fills) = fills(&client, 1).await.unwrap();
    for round in 0..5 {
        let first = round * 10_000 + 1;
        let asks = (first..first + LEVELS).map(|id| gtc(id, Ask, 10_000 + id as i64, 1));
        let sweep = place(first + LEVELS, Bid, 1_000_000, LEVELS, Ioc);
        let end = (round + 1) * LEVELS;
        tokio::join!(
            submit(g, 1, asks.chain([sweep])),
            fast.until(3 * end),
            fast_fills.count(end as usize)
        );
    }
    assert_eq!((fast.largest, fast_fills.largest), (4_096, 4_096));
    let book = pull(&client, 1).await.unwrap();
    assert_eq!(book, follow(Depth::default(), &fast.items));
    assert_eq!(
        [slow.end().await, slow_fills.end().await],
        [Code::Aborted; 2]
    );
    let (seen, filled) = (slow.items.len(), slow_fills.items.len());
    assert!(seen < fast.items.len() && filled < fast_fills.items.len());
    assert_eq!(slow.items, fast.items[..seen]);
    g.settle(std::slice::from_ref(&learner)).await;
    assert_eq!(fast_fills.items, trades(&mq, 1, 0..=u64::MAX));
    finish([voter, learner], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn followers_serve_until_they_lead_and_the_mq_has_the_fills_missed_meanwhile() {
    let (net, mq) = (Net::new(), Mq::new());
    let nodes = net.start(VOTERS, plain, |_| mq.clone()).await;
    let all = groups(&nodes);
    let [old, target, other] = ring(&all).await;
    let clients = join_all(nodes.iter().map(dial)).await;
    let load = async |g: Group<'_>, ids: RangeInclusive<u64>| {
        for id in ids {
            let side = if id % 2 == 0 { Bid } else { Ask };
            g.send(gtc(id, side, 100, 1 + id % 3)).await;
        }
        full(g, 1)
    };
    assert_eq!(refusals(&clients[old], 1).await, [Code::Unavailable; 3]);
    let mut feed = updates(&clients[target], 1).await.unwrap();
    let mut backup = updates(&clients[other], 1).await.unwrap();
    let (_, mut filled) = fills(&clients[target], 1).await.unwrap();
    let book = load(all[old], 1..=30).await;
    feed.until(book.seq).await;
    assert_eq!(pull(&clients[target], 1).await.unwrap(), book);
    all[old].settle(&nodes).await;

    all[other].elect(false);
    net.isolate(old as u64 + 1);
    all[target].leads().await;
    assert_eq!([feed.end().await, filled.end().await], [Code::Aborted; 2]);
    assert_eq!(refusals(&clients[target], 1).await, [Code::Unavailable; 3]);
    load(all[target], 31..=60).await;
    let join = async || fills(&clients[other], 1).await.unwrap();
    let (end, mut joined) = tokio::join!(load(all[target], 61..=210), joiners(join));
    backup.until(end.seq).await;
    assert_eq!(follow(book, &backup.items), end);

    net.heal(old as u64 + 1);
    all[target].reconnect(old as u64 + 1).await;
    all[target].settle(&nodes).await;
    let mut feed = updates(&clients[old], 1).await.unwrap();
    assert_eq!(pull(&clients[old], 1).await.unwrap(), end);
    let next = load(all[target], 211..=230).await;
    feed.until(next.seq).await;
    assert_eq!(follow(end, &feed.items), next);
    all[target].settle(&nodes).await;

    let last = mq.events().last().unwrap().seq;
    let resumed = joined[0].0;
    assert!((joined.iter()).any(|&(start, _)| (resumed + 1..last).contains(&start)));
    for (start, feed) in &mut joined {
        let expected = trades(&mq, 1, *start + 1..=last);
        feed.count(expected.len()).await;
        assert_eq!(feed.items, expected);
    }
    let seen = filled.items.last().unwrap().seq;
    let missed = trades(&mq, 1, seen + 1..=resumed);
    assert!(missed.len() >= 10);
    let seen = [filled.items, missed, std::mem::take(&mut joined[0].1.items)];
    assert_eq!(seen.concat(), trades(&mq, 1, 0..=last));
    finish(nodes, &mq).await;
}
