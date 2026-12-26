use futures::future::join_all;
use futures::{StreamExt, stream};
use match_raft::market_data::proto::market_data_client::MarketDataClient;
use match_raft::market_data::proto::{self, ContractRequest, Level, UpdateBatch, update::Kind};
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status, Streaming};

use super::fills::{Fills, refusal, trades};
use super::*;

const WINDOW: u32 = 65_535;

pub(super) type Client = MarketDataClient<Channel>;

async fn quotes(
    g: Group<'_>,
    mq: &MemoryDownstream,
    contract: u32,
    commands: &[MatchCommand],
) -> Vec<PublicMarketEvent> {
    wait_until!(g.pending() == 0);
    let reported = reported(mq, contract);
    let mut book = OrderBook::new(contract, 64);
    book.public.events = Some(vec![]);
    let mut events = vec![];
    for &cmd in commands {
        book.timestamp_ns = reported[events.len()].timestamp_ns();
        book.execute(cmd, &mut events);
    }
    assert_eq!(events, reported);
    assert_eq!(book.depth(), full(g, contract));
    book.public.events.unwrap()
}

pub(super) fn follow(full: Depth, events: &[PublicMarketEvent]) -> Depth {
    let (mut seq, mut timestamp_ns) = (full.seq, full.timestamp_ns);
    let mut levels = [full.bids, full.asks].map(|side| {
        let levels = side
            .into_iter()
            .map(|(price, qty, orders)| (price, (qty, orders)));
        levels.collect::<BTreeMap<_, _>>()
    });
    for event in events.iter().filter(|event| event.seq() > full.seq) {
        seq += 1;
        assert_eq!(event.seq(), seq);
        assert!(event.timestamp_ns() >= timestamp_ns);
        timestamp_ns = event.timestamp_ns();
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
        timestamp_ns,
        bids: bids.rev().collect(),
        asks: asks.collect(),
    }
}

fn total(level: &Level) -> u128 {
    u128::from(level.qty_high) << 64 | u128::from(level.qty_low)
}

fn decode(batch: UpdateBatch) -> Vec<PublicMarketEvent> {
    let timestamp_ns = batch.timestamp_ns;
    let updates = (batch.first_seq..).zip(batch.updates);
    let events = updates.map(|(seq, update)| {
        let (side, level) = match update.kind.unwrap() {
            Kind::Bid(level) => (Bid, level),
            Kind::Ask(level) => (Ask, level),
            Kind::Trade(trade) => {
                return PublicMarketEvent::Trade {
                    seq,
                    taker_side: match trade.taker_side() {
                        proto::Side::Bid => Bid,
                        proto::Side::Ask => Ask,
                        proto::Side::Unspecified => panic!("missing side"),
                    },
                    timestamp_ns,
                    price: trade.price,
                    qty: trade.qty,
                };
            }
        };
        PublicMarketEvent::BookLevelDelta {
            seq,
            timestamp_ns,
            side,
            price: level.price,
            total_qty: total(&level),
            order_count: level.order_count,
        }
    });
    events.collect()
}

pub(super) async fn dial(n: &MultiRaftNode) -> Client {
    let bind = "127.0.0.1:0".parse().unwrap();
    let (addr, _) = n.serve_market_data(bind).await.unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    let endpoint = endpoint
        .initial_stream_window_size(WINDOW)
        .initial_connection_window_size(16 * WINDOW);
    Client::new(endpoint.connect().await.unwrap())
}

pub(super) async fn pull(client: &Client, contract_id: u32) -> Result<Depth, Status> {
    let mut client = client.clone();
    let reply = client.get_depth(ContractRequest { contract_id });
    let book = timeout(WAIT, reply).await.unwrap()?.into_inner();
    let [bids, asks] = [book.bids, book.asks].map(|side| {
        let levels = side.iter().map(|l| (l.price, total(l), l.order_count));
        levels.collect()
    });
    Ok(Depth {
        seq: book.seq,
        timestamp_ns: book.timestamp_ns,
        bids,
        asks,
    })
}

pub(super) struct Feed {
    stream: Streaming<UpdateBatch>,
    pub events: Vec<PublicMarketEvent>,
    largest: usize,
}

impl Feed {
    pub async fn open(client: &Client, contract_id: u32) -> Result<Self, Status> {
        let mut client = client.clone();
        let reply = client.subscribe(ContractRequest { contract_id });
        Ok(Self {
            stream: timeout(WAIT, reply).await.unwrap()?.into_inner(),
            events: vec![],
            largest: 0,
        })
    }

    async fn next(&mut self) -> Result<(), Status> {
        let batch = timeout(WAIT, self.stream.message()).await;
        let batch = batch.expect("no update")?.expect("no status");
        let events = decode(batch);
        assert!(self.last().is_none_or(|last| events[0].seq() == last + 1));
        self.largest = self.largest.max(events.len());
        self.events.extend(events);
        Ok(())
    }

    fn last(&self) -> Option<u64> {
        self.events.last().map(PublicMarketEvent::seq)
    }

    pub async fn until(&mut self, seq: u64) {
        while self.last() < Some(seq) {
            self.next().await.unwrap();
        }
        assert_eq!(self.last(), Some(seq));
    }

    async fn end(&mut self) -> Code {
        loop {
            if let Err(status) = self.next().await {
                return status.code();
            }
        }
    }
}

async fn refusals(client: &Client, contract: u32) -> [Code; 2] {
    let refused = [
        pull(client, contract).await.err(),
        Feed::open(client, contract).await.err(),
    ];
    refused.map(|status| status.unwrap().code())
}

fn full(g: Group<'_>, contract: u32) -> Depth {
    g.state_machine.depth(contract).unwrap()
}

async fn submit(g: Group<'_>, contract: u32, commands: &[MatchCommand]) {
    let sent = stream::iter(commands).map(|&cmd| g.on(contract, cmd));
    sent.buffered(64).for_each(|_| async {}).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_books_and_updates_align_and_match_on_every_learner() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let roles = [Voter, MarketDataLearner, MarketDataLearner];
    let configure = |opts: &mut GroupOptions| opts.contracts = two_books();
    let nodes = net.start(roles, configure, |_| mq.clone()).await;
    let g = group(&nodes[0]);
    let (voter, left, right) = (
        dial(&nodes[0]).await,
        dial(&nodes[1]).await,
        dial(&nodes[2]).await,
    );
    for (client, contract, code) in [(&voter, 7, Code::Unavailable), (&left, 1, Code::NotFound)] {
        assert_eq!(refusals(client, contract).await, [code; 2]);
    }
    assert_eq!(pull(&left, 7).await.unwrap(), Depth::default());

    let mut feeds = [
        Feed::open(&left, 7).await.unwrap(),
        Feed::open(&right, 7).await.unwrap(),
    ];
    let others = (0..300).map(|_| Feed::open(&left, 8));
    let others = join_all(others).await.into_iter().map(Result::unwrap);
    let mut others: Vec<_> = others.collect();
    let mut cmds = vec![
        gtc(1, Ask, 20_000, u64::MAX),
        gtc(2, Ask, 20_000, u64::MAX),
        gtc(3, Bid, 1, 5),
        cancel(3, 3),
    ];
    cmds.extend((10..=600).map(|id| match id % 5 {
        0 => market(id, Bid, 5, 500, None),
        1 | 3 => gtc(id, Ask, 10_010 + (id % 37) as i64, 1 + id % 9),
        _ => gtc(id, Bid, 10_005 + (id % 11) as i64, 1 + id % 7),
    }));
    let joiners = async {
        let mut joined = vec![];
        for client in [&left, &right].into_iter().cycle().take(40) {
            let feed = Feed::open(client, 7).await.unwrap();
            joined.push((pull(client, 7).await.unwrap(), feed));
            sleep(Duration::from_millis(1)).await;
        }
        joined
    };
    let (eight, joined, ()) =
        tokio::join!(g.on(8, gtc(1, Bid, 10, 3)), joiners, submit(g, 7, &cmds));
    assert_eq!(eight.rejection, None);
    g.settle(&nodes).await;

    let end = full(g, 7);
    let expected = quotes(g, &mq, 7, &cmds).await;
    assert!((end.asks.iter()).any(|&(_, qty, _)| qty > u128::from(u64::MAX)));
    for (feed, client) in feeds.iter_mut().zip([&left, &right]) {
        feed.until(end.seq).await;
        assert_eq!(feed.events, expected);
        assert_eq!(pull(client, 7).await.unwrap(), end);
    }
    assert!((joined.iter()).any(|(book, _)| (1..end.seq).contains(&book.seq)));
    for (book, mut feed) in joined {
        if book.seq < end.seq {
            feed.until(end.seq).await;
        }
        assert_eq!(follow(book, &feed.events), end);
    }
    for feed in &mut others {
        feed.until(1).await;
        assert_eq!(follow(Depth::default(), &feed.events), full(g, 8));
    }
    let before = unix_ns();
    g.on(7, cancel(1, 2)).await;
    g.settle(&nodes).await;
    let now = pull(&left, 7).await.unwrap();
    assert!((before..=unix_ns()).contains(&now.timestamp_ns));
    let timestamp_ns = end.timestamp_ns;
    assert_eq!(
        Depth {
            timestamp_ns,
            ..now
        },
        end
    );
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_updates_end_the_subscription_and_another_learner_continues_it() {
    let (endpoint, _service) = s3::mock().await;
    let (net, mq) = (Net::with(&endpoint), MemoryDownstream::new());
    let roles = [Voter, SnapshotLearner, MarketDataLearner, MarketDataLearner];
    let nodes = net.start(roles, plain, |_| mq.clone()).await;
    let [g, builder, dedicated, _] = groups(&nodes);
    let (main, spare) = (dial(&nodes[2]).await, dial(&nodes[3]).await);
    let mut feed = Feed::open(&main, 1).await.unwrap();
    let mut backup = Feed::open(&spare, 1).await.unwrap();
    let mut fills = Fills::open(&main, 1).await.unwrap();
    for id in 1..=10 {
        g.send(gtc(id, Bid, 100 + id as i64, 1)).await;
    }
    feed.until(10).await;
    let book = follow(Depth::default(), &feed.events);
    assert_eq!(book, full(g, 1));

    net.isolate(3);
    let mut last = 0;
    for id in 11..=30 {
        last = g.send(gtc(id, Ask, 200 + id as i64, 1)).await;
    }
    backup.until(30).await;
    let end = full(g, 1);
    builder.publish_to(g, last).await;
    assert_eq!(pull(&main, 1).await.unwrap(), book);
    assert_eq!(follow(book, &backup.events), end);

    net.heal(3);
    g.reconnect(3).await;
    assert_eq!([feed.end().await, fills.end().await], [Code::Aborted; 2]);
    assert_eq!(feed.last(), Some(10));
    wait_until!(dedicated.snapshot_index() >= Some(last));
    let mut feed = Feed::open(&main, 1).await.unwrap();
    let book = pull(&main, 1).await.unwrap();
    assert_eq!(book, end);
    g.send(order(31, Bid)).await;
    feed.until(31).await;
    assert_eq!(follow(book, &feed.events), full(g, 1));

    let [a, b, c, d] = nodes;
    c.shutdown().await;
    assert_eq!(feed.end().await, Code::Aborted);
    let g = group(&a);
    g.send(order(32, Bid)).await;
    backup.until(32).await;
    assert_eq!(follow(Depth::default(), &backup.events), full(g, 1));

    let c = net.join(3, net.opts(MarketDataLearner), mq.clone()).await;
    g.reconnect(3).await;
    wait_until!(group(&c).applied() == g.applied());
    let main = dial(&c).await;
    let mut feed = Feed::open(&main, 1).await.unwrap();
    assert_eq!(pull(&main, 1).await.unwrap(), full(g, 1));
    g.send(order(33, Bid)).await;
    feed.until(33).await;
    backup.until(33).await;
    assert_eq!(feed.events[..], backup.events[32..]);
    finish([a, b, c, d], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_subscriber_is_cut_off_without_delaying_the_others() {
    const LEVELS: u64 = 2_100;
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let configure = |opts: &mut GroupOptions| opts.subscriber_backlog = 3_000;
    let roles = [Voter, MarketDataLearner];
    let nodes = net.start(roles, configure, |_| mq.clone()).await;
    let [g, _] = groups(&nodes);
    let client = dial(&nodes[1]).await;
    let mut slow = Feed::open(&client, 1).await.unwrap();
    let mut fast = Feed::open(&client, 1).await.unwrap();
    let mut slow_fills = Fills::open(&client, 1).await.unwrap();
    let mut cmds = vec![];
    for round in 0..8 {
        let first = round * 10_000 + 1;
        let asks = (first..first + LEVELS).map(|id| gtc(id, Ask, 10_000 + id as i64, 1));
        let sweep = place(first + LEVELS, Bid, 1_000_000, LEVELS, Ioc);
        let batch: Vec<_> = asks.chain([sweep]).collect();
        let end = (round + 1) * 3 * LEVELS;
        tokio::join!(submit(g, 1, &batch), fast.until(end));
        cmds.extend(batch);
    }
    assert_eq!(fast.events, quotes(g, &mq, 1, &cmds).await);
    assert_eq!(fast.largest, 4_096);
    assert_eq!(slow.end().await, Code::Aborted);
    assert!(slow.last() < fast.last(), "{:?}", slow.last());
    assert_eq!(slow.events[..], fast.events[..slow.events.len()]);
    assert_eq!(slow_fills.end().await, Code::Aborted);
    assert!((1..8 * LEVELS as usize).contains(&slow_fills.events.len()));
    let book = pull(&client, 1).await.unwrap();
    assert_eq!(book, follow(Depth::default(), &fast.events));
    g.settle(&nodes).await;
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn followers_serve_until_they_lead_and_the_mq_has_the_fills_missed_meanwhile() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let nodes = net.start(VOTERS, plain, |_| mq.clone()).await;
    let all = groups(&nodes);
    let [old, target, other] = ring(&all).await;
    let mut clients = vec![];
    for n in &nodes {
        clients.push(dial(n).await);
    }
    let load = async |g: Group<'_>, ids: std::ops::RangeInclusive<u64>| {
        for id in ids {
            let cmd = match id % 3 {
                0 => gtc(id, Bid, 50 + (id % 40) as i64, 1),
                1 => order(id, Ask),
                _ => order(id, Bid),
            };
            g.send(cmd).await;
        }
        full(g, 1)
    };
    assert_eq!(refusals(&clients[old], 1).await, [Code::Unavailable; 2]);
    let mut feed = Feed::open(&clients[target], 1).await.unwrap();
    let mut backup = Feed::open(&clients[other], 1).await.unwrap();
    let mut fills = Fills::open(&clients[target], 1).await.unwrap();
    let end = load(all[old], 1..=30).await;
    feed.until(end.seq).await;
    fills.until(10).await;
    let book = pull(&clients[target], 1).await.unwrap();
    assert_eq!(book, end);
    all[old].settle(&nodes).await;

    all[other].elect(false);
    net.isolate(old as u64 + 1);
    all[target].leads().await;
    assert_eq!([feed.end().await, fills.end().await], [Code::Aborted; 2]);
    assert_eq!(refusals(&clients[target], 1).await, [Code::Unavailable; 2]);
    assert_eq!(refusal(&clients[target], 1).await, Code::Unavailable);
    let end = load(all[target], 31..=60).await;
    backup.until(end.seq).await;
    assert_eq!(follow(book, &backup.events), end);
    let joiners = async {
        let mut joined = vec![];
        for _ in 0..20 {
            joined.push(Fills::open(&clients[other], 1).await.unwrap());
            sleep(Duration::from_millis(2)).await;
        }
        joined
    };
    let (end, mut joined) = tokio::join!(load(all[target], 61..=210), joiners);

    net.heal(old as u64 + 1);
    all[target].reconnect(old as u64 + 1).await;
    all[target].settle(&nodes).await;
    let mut feed = Feed::open(&clients[old], 1).await.unwrap();
    let book = pull(&clients[old], 1).await.unwrap();
    assert_eq!(book, end);
    let end = load(all[target], 211..=212).await;
    feed.until(end.seq).await;
    assert_eq!(follow(book, &feed.events), end);
    all[target].settle(&nodes).await;

    let events = mq.snapshot_events();
    let last = events.last().unwrap().seq();
    assert!((joined.iter()).any(|f| (joined[0].start + 1..last).contains(&f.start)));
    for f in &mut joined {
        let expected = trades(&events, 1, f.start + 1..);
        f.until(expected.len()).await;
        assert_eq!(f.events, expected);
    }
    let seen = fills.events.last().unwrap().seq();
    let missed = trades(&events, 1, seen + 1..=joined[0].start);
    assert!(missed.len() >= 10);
    let seen = [&fills.events[..], &missed, &joined[0].events].concat();
    assert_eq!(seen, trades(&events, 1, ..));
    finish(nodes, &mq).await;
}
