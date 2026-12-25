use std::collections::{BTreeSet, HashSet};

use rand::{Rng, SeedableRng, rngs::StdRng, seq::SliceRandom};

use super::*;

const LIMIT: usize = 3;

struct Open {
    id: u64,
    user: u64,
    side: Side,
    price: i64,
    qty: u64,
    left: u64,
    post_only: bool,
}

#[derive(Default)]
struct Reference {
    open: Vec<Open>,
    seen: HashSet<u64>,
}

fn crosses(side: Side, limit: i64, price: i64) -> bool {
    if side == Bid {
        price <= limit
    } else {
        price >= limit
    }
}

impl Reference {
    fn best(&self, side: Side) -> Option<usize> {
        let sign = if side == Bid { -1 } else { 1 };
        let resting = (0..self.open.len()).filter(|&i| self.open[i].side == side);
        resting.min_by_key(|&i| sign * self.open[i].price)
    }

    fn maker(&self, side: Side, limit: i64) -> Option<usize> {
        let best = self.best(side.opposite());
        best.filter(|&i| crosses(side, limit, self.open[i].price))
    }

    fn sweep(&mut self, taker: &mut Open, events: &mut Vec<String>) {
        while taker.left > 0
            && let Some(i) = self.maker(taker.side, taker.price)
        {
            let maker = &mut self.open[i];
            if maker.user == taker.user {
                events.push(format!(
                    "cancel {} {} SelfTradePrevention",
                    maker.id, maker.left
                ));
                self.open.remove(i);
                continue;
            }
            let traded = taker.left.min(maker.left);
            taker.left -= traded;
            maker.left -= traded;
            events.push(format!(
                "trade {}x{} {traded}@{} left {}",
                taker.id, maker.id, maker.price, maker.left
            ));
            if maker.left == 0 {
                self.open.remove(i);
            }
        }
    }

    fn amend(&mut self, i: usize, price: i64, qty: u64) -> Vec<String> {
        let Open {
            id,
            side,
            left,
            post_only,
            ..
        } = self.open[i];
        let filled = self.open[i].qty - left;
        if qty <= filled {
            self.open.remove(i);
            return vec![format!("cancel {id} {left} UserRequest")];
        }
        if post_only && self.maker(side, price).is_some() {
            return vec![format!("reject {id} PostOnlyWouldCross")];
        }
        let left = qty - filled;
        let mut events = vec![format!("amend {id} {qty}@{price} left {left}")];
        let keeps_its_place = price == self.open[i].price && qty <= self.open[i].qty;
        let order = &mut self.open[i];
        (order.price, order.qty, order.left) = (price, qty, left);
        if !keeps_its_place {
            let mut order = self.open.remove(i);
            self.sweep(&mut order, &mut events);
            if order.left > 0 {
                self.open.push(order);
            }
        }
        events
    }

    fn execute(&mut self, cmd: MatchCommand) -> Vec<String> {
        let reject = |id: u64, reason: RejectReason| vec![format!("reject {id} {reason:?}")];
        let (id, user, side, qty, limit, tif) = match cmd {
            CancelOrder { order_id, user_id }
            | AmendOrder {
                order_id, user_id, ..
            } => {
                let found = self.open.iter().position(|o| o.id == order_id);
                return match found {
                    None => reject(order_id, OrderNotFound),
                    Some(i) if self.open[i].user != user_id => reject(order_id, Unauthorized),
                    Some(i) => match cmd {
                        AmendOrder { price, qty, .. } => self.amend(i, price, qty),
                        _ => self.amend(i, 0, 0),
                    },
                };
            }
            PlaceLimit {
                order_id,
                user_id,
                side,
                price,
                qty,
                tif,
                ..
            } => (order_id, user_id, side, qty, Some(price), tif),
            PlaceMarket {
                order_id,
                user_id,
                side,
                qty,
                slippage_bps,
                price_limit,
                ..
            } => {
                let bps = i64::from(slippage_bps);
                let limit =
                    self.best(side.opposite()).map(|i| {
                        let best = self.open[i].price;
                        match side {
                            Bid => (best * (10_000 + bps) / 10_000)
                                .min(price_limit.unwrap_or(best * 2)),
                            Ask => ((best * (10_000 - bps) + 9_999) / 10_000)
                                .max(price_limit.unwrap_or(1)),
                        }
                    });
                (order_id, user_id, side, qty, limit, Ioc)
            }
        };
        if !self.seen.insert(id) {
            return reject(id, DuplicateOrderId);
        }
        let Some(limit) = limit else {
            return reject(id, NoCounterpartyLiquidity);
        };
        if tif == PostOnly && self.maker(side, limit).is_some() {
            return reject(id, PostOnlyWouldCross);
        }
        let others = self
            .open
            .iter()
            .filter(|o| o.side != side && o.user != user && crosses(side, limit, o.price));
        if tif == Fok && others.map(|o| o.left).sum::<u64>() < qty {
            return reject(id, FokInsufficientLiquidity);
        }

        let mut order = Open {
            id,
            user,
            side,
            price: limit,
            qty,
            left: qty,
            post_only: tif == PostOnly,
        };
        let mut events = vec![];
        self.sweep(&mut order, &mut events);
        let left = order.left;
        if left == 0 {
            return events;
        }
        let resting = self.open.iter().filter(|o| o.user == user).count();
        events.push(match tif {
            Ioc | Fok => format!("cancel {id} {left} IocRemainder"),
            _ if resting < LIMIT => {
                self.open.push(order);
                format!("accept {id} {left}")
            }
            _ if left < qty => format!("cancel {id} {left} OpenOrderLimitExceeded"),
            _ => format!("reject {id} OpenOrderLimitExceeded"),
        });
        events
    }

    fn check(&self, g: Group<'_>) {
        let mut levels = [Bid, Ask].map(|side| {
            let mut levels = BTreeMap::<i64, (u128, u32)>::new();
            for o in self.open.iter().filter(|o| o.side == side) {
                let level = levels.entry(o.price).or_default();
                level.0 += u128::from(o.left);
                level.1 += 1;
            }
            let levels = levels.into_iter().map(|(price, (qty, n))| (price, qty, n));
            levels.collect::<Vec<_>>()
        });
        levels[0].reverse();
        let Depth { bids, asks, .. } = g.state_machine.depth(1).unwrap();
        if let (Some(bid), Some(ask)) = (bids.first(), asks.first()) {
            assert!(bid.0 < ask.0, "crossed book");
        }
        assert_eq!([bids, asks], levels);
        assert_eq!(g.active(), self.open.len());
    }
}

fn accounted(id: u64, events: &[MatchEvent]) -> u64 {
    let parts = events.iter().map(|event| match *event {
        MatchEvent::TradeExecuted { qty, .. } => qty,
        MatchEvent::OrderAccepted { resting_qty, .. } => resting_qty,
        MatchEvent::OrderCanceled {
            order_id,
            canceled_qty,
            ..
        } if order_id == id => canceled_qty,
        _ => 0,
    });
    parts.sum()
}

fn random(rng: &mut StdRng, placed: &mut Vec<MatchCommand>, open: &[Open]) -> MatchCommand {
    let recent = placed[placed.len().saturating_sub(60)..].choose(rng);
    match (rng.gen_range(0..100), recent, open.choose(rng)) {
        (
            0..22,
            Some(&PlaceLimit {
                order_id, user_id, ..
            }),
            _,
        ) => cancel(order_id, user_id + u64::from(rng.gen_ratio(1, 6))),
        (22..27, Some(&retry), _) => retry,
        (80.., _, Some(order)) => {
            let other = rng.gen_range(95..=105);
            let price = if rng.r#gen() { order.price } else { other };
            let user = order.user + u64::from(rng.gen_ratio(1, 10));
            amend(order.id, user, price, rng.gen_range(0..=20))
        }
        (dice, ..) => {
            let id = placed.len() as u64 + 1;
            let side = if rng.r#gen() { Bid } else { Ask };
            let (price, qty) = (rng.gen_range(95..=105), rng.gen_range(1..=20));
            let tif = *[Gtc, Gtc, Gtc, Ioc, Fok, PostOnly].choose(rng).unwrap();
            let cap = rng.r#gen::<bool>().then_some(price);
            let cmd = match dice {
                ..38 => market(id, side, qty, rng.gen_range(0..=400), cap),
                _ => place(id, side, price, qty, tif),
            };
            placed.push(by_user(rng.gen_range(1..=8), cmd));
            placed[placed.len() - 1]
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn random_orders_of_every_type_match_a_plain_reference_book() {
    let seed = std::env::var("MATCH_E2E_ORDERS_SEED").map(|s| s.parse().unwrap());
    let seed = seed.unwrap_or_else(|_| rand::random());
    println!("seed {seed}");
    let mut rng = StdRng::seed_from_u64(seed);
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let limit = |opts: &mut GroupOptions| {
        let rules = opts.contracts.get_mut(&1).unwrap();
        rules.max_open_orders_per_user = LIMIT as u32;
    };
    let nodes = net.start(PAIR, limit, |_| mq.clone()).await;
    let [g, _] = groups(&nodes);
    let (mut book, mut outcomes) = (Reference::default(), BTreeSet::new());
    let (mut orders, mut done) = (Placed::default(), 0);
    let mut run = async |book: &mut Reference, cmds: Vec<MatchCommand>| {
        let replies = futures::future::join_all(cmds.iter().map(|&cmd| g.on(1, cmd))).await;
        g.settle(&nodes).await;
        let all = mq.snapshot_events();
        for (cmd, reply) in cmds.into_iter().zip(replies) {
            let events = &all[done..reply.last_seq as usize];
            done += events.len();
            orders.check(cmd, events);
            let actual: Vec<_> = events.iter().copied().map(describe).collect();
            assert_eq!(actual, book.execute(cmd), "{cmd:?}");
            if let PlaceLimit { order_id, qty, .. } | PlaceMarket { order_id, qty, .. } = cmd
                && reply.rejection.is_none()
            {
                assert_eq!(accounted(order_id, events), qty, "{cmd:?}");
            }
            let amends = matches!(cmd, AmendOrder { .. });
            let words = actual.iter().flat_map(|e| e.split(' '));
            let words = words.filter(|word| word.chars().all(char::is_alphabetic));
            outcomes.extend(words.map(|word| (amends, word.to_owned())));
        }
        book.check(g);
    };
    let mut placed = vec![];
    for _ in 0..100 {
        let count = rng.gen_range(1..=64);
        let cmds = (0..count).map(|_| random(&mut rng, &mut placed, &book.open));
        let cmds = cmds.collect();
        run(&mut book, cmds).await;
    }
    for _ in 0..2 {
        for orders in placed.chunks(256) {
            let cancels = orders.iter().map(|cmd| match *cmd {
                PlaceLimit {
                    order_id, user_id, ..
                }
                | PlaceMarket {
                    order_id, user_id, ..
                }
                | CancelOrder { order_id, user_id }
                | AmendOrder {
                    order_id, user_id, ..
                } => cancel(order_id, user_id),
            });
            run(&mut book, cancels.collect()).await;
        }
        assert_eq!(g.active(), 0);
    }
    outcomes.remove(&(true, "SelfTradePrevention".to_owned()));
    assert_eq!(outcomes.len(), 24, "{outcomes:?}");
    finish(nodes, &mq).await;
}
