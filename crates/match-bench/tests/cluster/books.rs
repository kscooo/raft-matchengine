use std::collections::BTreeSet;

use match_core::CancelReason::{self, IocRemainder, SelfTradePrevention, UserRequest};
use match_core::UpdateKind::{self, LevelChange, Trade};
use rand::{Rng, SeedableRng, rngs::StdRng, seq::SliceRandom};

use super::market_data::{Client, dial, pull, updates};
use super::*;

const MARKETS: u32 = 24;
const MINUTE: u64 = 60_000_000_000;

#[derive(Clone, Copy)]
struct Open {
    id: u64,
    user: u64,
    side: Side,
    price: i64,
    qty: u64,
    left: u64,
    tif: TimeInForce,
}

fn deny(when: bool, reason: RejectReason) -> Result<(), RejectReason> {
    if when { Err(reason) } else { Ok(()) }
}

#[derive(Default)]
struct Reference {
    rules: ContractRules,
    open: Vec<Open>,
    seen: Vec<(u64, u64)>,
    events: Vec<EventKind>,
    updates: Vec<UpdateKind>,
}

impl Reference {
    fn levels(&self, side: Side) -> Vec<Level> {
        let mut levels = BTreeMap::new();
        for o in self.open.iter().filter(|o| o.side == side) {
            let (qty, orders) = levels.entry(o.price).or_insert((0, 0));
            (*qty, *orders) = (*qty + u128::from(o.left), *orders + 1);
        }
        let levels = levels.into_iter().map(|(price, (qty, order_count))| Level {
            price,
            qty,
            order_count,
        });
        match side {
            Bid => levels.rev().collect(),
            Ask => levels.collect(),
        }
    }

    fn publish(&mut self, side: Side, price: i64) {
        let level = self.levels(side).into_iter().find(|l| l.price == price);
        let (qty, order_count) = level.map_or((0, 0), |l| (l.qty, l.order_count));
        self.updates.push(LevelChange {
            side,
            price,
            qty,
            order_count,
        });
    }

    fn makers(&self, taker: &Open) -> Vec<Open> {
        let crosses = |o: &&Open| match taker.side {
            Bid => o.side == Ask && o.price <= taker.price,
            Ask => o.side == Bid && o.price >= taker.price,
        };
        let mut makers: Vec<_> = self.open.iter().filter(crosses).copied().collect();
        makers.sort_by_key(|o| if o.side == Ask { o.price } else { -o.price });
        makers
    }

    fn owned(&self, id: u64, user: u64) -> Result<usize, RejectReason> {
        let i = self.open.iter().position(|o| o.id == id);
        let i = i.ok_or(OrderNotFound)?;
        deny(self.open[i].user != user, Unauthorized)?;
        Ok(i)
    }

    fn cancel(&mut self, order: &Open, reason: CancelReason) {
        self.open.retain(|o| o.id != order.id);
        self.events.push(OrderCanceled {
            order_id: order.id,
            user_id: order.user,
            canceled_qty: order.left,
            reason,
        });
    }

    fn rest(&mut self, order: Open) {
        self.open.push(order);
        self.publish(order.side, order.price);
    }

    fn sweep(&mut self, taker: &mut Open) {
        let makers = self.makers(taker);
        for (n, maker) in makers.iter().enumerate() {
            if maker.user == taker.user {
                self.cancel(maker, SelfTradePrevention);
            } else {
                let (qty, price) = (taker.left.min(maker.left), maker.price);
                let taker_side = taker.side;
                taker.left -= qty;
                let i = self.open.iter().position(|o| o.id == maker.id).unwrap();
                self.open[i].left -= qty;
                self.events.push(TradeExecuted {
                    maker_order_id: maker.id,
                    maker_user_id: maker.user,
                    taker_order_id: taker.id,
                    taker_user_id: taker.user,
                    taker_side,
                    price,
                    qty,
                    maker_remaining: maker.left - qty,
                });
                self.updates.push(Trade {
                    taker_side,
                    price,
                    qty,
                });
                self.open.retain(|o| o.left > 0);
            }
            if taker.left == 0
                || makers
                    .get(n + 1)
                    .is_none_or(|next| next.price != maker.price)
            {
                self.publish(maker.side, maker.price);
            }
            if taker.left == 0 {
                return;
            }
        }
    }

    fn check_limit(&self, price: i64, qty: u64) -> Result<(), RejectReason> {
        let max = self.rules.max_limit_qty;
        deny(self.bad_price(price), InvalidPrice)?;
        deny(self.bad_qty(qty, max), InvalidQty)?;
        deny(self.too_small(price, qty), NotionalTooSmall)
    }

    fn bad_price(&self, price: i64) -> bool {
        price <= 0 || price % self.rules.tick_size != 0
    }

    fn bad_qty(&self, qty: u64, max: u64) -> bool {
        qty < self.rules.min_qty || qty > max || !qty.is_multiple_of(self.rules.qty_step)
    }

    fn too_small(&self, price: i64, qty: u64) -> bool {
        price as u128 * u128::from(qty) < self.rules.min_notional
    }

    fn amend(&mut self, i: usize, price: i64, qty: u64) -> Result<(), RejectReason> {
        let old = self.open[i];
        let filled = old.qty - old.left;
        if qty <= filled {
            self.cancel(&old, UserRequest);
            self.publish(old.side, old.price);
            return Ok(());
        }
        self.check_limit(price, qty)?;
        let left = qty - filled;
        let mut new = Open {
            price,
            qty,
            left,
            ..old
        };
        let crosses = !self.makers(&new).is_empty();
        deny(old.tif == PostOnly && crosses, PostOnlyWouldCross)?;
        self.events.push(OrderAmended {
            order_id: old.id,
            user_id: old.user,
            price,
            qty,
            remaining: left,
        });
        if price == old.price && qty <= old.qty {
            self.open[i] = new;
            if qty < old.qty {
                self.publish(old.side, price);
            }
            return Ok(());
        }
        self.open.remove(i);
        if price != old.price {
            self.publish(old.side, old.price);
        }
        self.sweep(&mut new);
        if new.left > 0 {
            self.rest(new);
        }
        Ok(())
    }

    fn record(&mut self, id: u64, timestamp_ns: u64) -> Result<(), RejectReason> {
        let minute = timestamp_ns / MINUTE;
        let newest = self.seen.iter().map(|s| s.0).fold(minute, u64::max);
        deny(minute + 10 < newest, StaleOrder)?;
        let known = self.seen.iter().any(|s| s.0 + 10 >= newest && s.1 == id);
        let open = self.open.iter().any(|o| o.id == id);
        deny(open || known, DuplicateOrderId)?;
        self.seen.push((newest, id));
        Ok(())
    }

    fn protect(
        &self,
        side: Side,
        bps: u32,
        cap: Option<i64>,
        qty: u64,
    ) -> Result<i64, RejectReason> {
        let r = &self.rules;
        deny(self.bad_qty(qty, r.max_market_qty), InvalidQty)?;
        deny(bps > r.max_slippage_bps, InvalidSlippage)?;
        deny(cap.is_some_and(|cap| self.bad_price(cap)), InvalidPrice)?;
        let best = self.levels(side.opposite()).first().map(|l| l.price);
        let best = best.ok_or(NoCounterpartyLiquidity)?;
        deny(self.too_small(best, qty), NotionalTooSmall)?;
        let (best, bps, tick) = (i128::from(best), i128::from(bps), i128::from(r.tick_size));
        let highest = i64::MAX / r.tick_size * r.tick_size;
        Ok(match side {
            Bid => {
                let price = best * (10_000 + bps) / 10_000 / tick * tick;
                price.min(cap.unwrap_or(highest).into()) as i64
            }
            Ask => {
                let slipped = best * (10_000 - bps);
                let price = (0..).map(|n| (slipped / 10_000 / tick + n) * tick);
                let price = price.into_iter().find(|p| p * 10_000 >= slipped).unwrap();
                price.max(cap.unwrap_or(1).into()) as i64
            }
        })
    }

    fn place(&mut self, mut order: Open) -> Result<(), RejectReason> {
        let makers = self.makers(&order);
        deny(
            order.tif == PostOnly && !makers.is_empty(),
            PostOnlyWouldCross,
        )?;
        if order.tif == Fok {
            let mut found = 0;
            for (n, maker) in makers.iter().enumerate() {
                if found < u128::from(order.qty) {
                    deny(n as u32 == self.rules.max_fok_makers, MakerLimitExceeded)?;
                    found += u128::from(maker.left) * u128::from(maker.user != order.user);
                }
            }
            deny(found < u128::from(order.qty), FokInsufficientLiquidity)?;
        }
        self.sweep(&mut order);
        if order.left == 0 {
            return Ok(());
        }
        if matches!(order.tif, Ioc | Fok) {
            self.cancel(&order, IocRemainder);
            return Ok(());
        }
        let resting = self.open.iter().filter(|o| o.user == order.user).count();
        let rules = &self.rules;
        let own = rules.max_open_orders_by_user.get(&order.user);
        if resting as u32 >= *own.unwrap_or(&rules.max_open_orders_per_user) {
            deny(order.left == order.qty, OpenOrderLimitExceeded)?;
            self.cancel(&order, CancelReason::OpenOrderLimitExceeded);
            return Ok(());
        }
        self.events.push(OrderAccepted {
            order_id: order.id,
            user_id: order.user,
            side: order.side,
            price: order.price,
            resting_qty: order.left,
        });
        self.rest(order);
        Ok(())
    }

    fn try_execute(&mut self, cmd: MatchCommand) -> Result<(), RejectReason> {
        match cmd {
            CancelOrder { order_id, user_id } => {
                let order = self.open[self.owned(order_id, user_id)?];
                self.cancel(&order, UserRequest);
                self.publish(order.side, order.price);
                Ok(())
            }
            AmendOrder {
                order_id,
                user_id,
                price,
                qty,
            } => self.amend(self.owned(order_id, user_id)?, price, qty),
            PlaceLimit {
                order_id: id,
                user_id: user,
                side,
                price,
                qty,
                tif,
                timestamp_ns,
            } => {
                self.record(id, timestamp_ns)?;
                self.check_limit(price, qty)?;
                let left = qty;
                self.place(Open {
                    id,
                    user,
                    side,
                    price,
                    qty,
                    left,
                    tif,
                })
            }
            PlaceMarket {
                order_id: id,
                user_id: user,
                side,
                qty,
                slippage_bps,
                price_limit,
                timestamp_ns,
            } => {
                self.record(id, timestamp_ns)?;
                let price = self.protect(side, slippage_bps, price_limit, qty)?;
                let (left, tif) = (qty, Ioc);
                self.place(Open {
                    id,
                    user,
                    side,
                    price,
                    qty,
                    left,
                    tif,
                })
            }
        }
    }

    fn execute(&mut self, cmd: MatchCommand) -> (Option<RejectReason>, u32, u64) {
        let before = self.events.len();
        let reason = self.try_execute(cmd).err();
        if let Some(reason) = reason {
            let (order_id, user_id) = ids(cmd);
            self.events.push(OrderRejected {
                order_id,
                user_id,
                reason,
            });
        }
        let new = self.events[before..].iter();
        let trades = new.filter(|e| matches!(e, TradeExecuted { .. })).count();
        (reason, trades as u32, self.events.len() as u64)
    }
}

struct Market {
    id: u32,
    book: Reference,
    rng: StdRng,
    base: i64,
    unit: u64,
    clock: u64,
    placed: Vec<MatchCommand>,
}

impl Market {
    fn new(id: u32, mut rng: StdRng) -> Self {
        let (tick, big) = (rng.gen_range(1..=3), rng.gen_ratio(1, 4));
        let (highest, unit) = (i64::MAX / tick * tick, u64::MAX / 21);
        let (base, unit) = if big {
            (highest - 5 * tick, unit)
        } else {
            (100 * tick, 1)
        };
        let qty_step = if rng.r#gen() { 1 } else { 2 * unit };
        let most = |rng: &mut StdRng| if rng.r#gen() { u64::MAX } else { 16 * unit };
        let rules = ContractRules {
            tick_size: tick,
            qty_step,
            min_qty: qty_step * rng.gen_range(1..=2),
            max_limit_qty: most(&mut rng),
            max_market_qty: most(&mut rng),
            min_notional: rng.gen_range(0..=6) * base as u128 * u128::from(unit),
            max_slippage_bps: rng.gen_range(200..=500),
            max_fok_makers: rng.gen_range(1..=6),
            max_open_orders_per_user: rng.gen_range(2..=5),
            max_open_orders_by_user: [(1, 8), (2, 1)].into(),
        };
        assert!(rules.valid());
        Self {
            id,
            book: Reference {
                rules,
                ..Default::default()
            },
            rng,
            base,
            unit,
            clock: 1_000 * MINUTE,
            placed: vec![],
        }
    }

    fn price(&mut self) -> i64 {
        let off = i64::from(self.rng.gen_ratio(1, 40));
        self.base + self.rng.gen_range(-5..=4) * self.book.rules.tick_size + off
    }

    fn qty(&mut self) -> u64 {
        let few = self.rng.gen_ratio(1, 40);
        self.unit * self.rng.gen_range(if few { 0..=20 } else { 1..=10 }) + u64::from(few)
    }

    fn command(&mut self) -> MatchCommand {
        let (price, qty) = (self.price(), self.qty());
        let rng = &mut self.rng;
        let stranger = u64::from(rng.gen_ratio(1, 10));
        let recent = self.placed[self.placed.len().saturating_sub(60)..].choose(rng);
        match (rng.gen_range(0..100), recent, self.book.open.choose(rng)) {
            (0..18, Some(&cmd), _) => cancel(ids(cmd).0, ids(cmd).1 + stranger),
            (18..24, Some(&cmd), _) => cmd,
            (24..27, _, Some(o)) => at(self.clock, by_user(o.user, gtc(o.id, o.side, price, qty))),
            (78.., _, Some(order)) => {
                let price = if rng.r#gen() { order.price } else { price };
                let qty = if rng.gen_ratio(1, 4) { order.qty } else { qty };
                amend(order.id, order.user + stranger, price, qty)
            }
            (dice, ..) => {
                self.clock += match rng.gen_range(0..60) {
                    0 => MINUTE * rng.gen_range(1..=11),
                    1 => MINUTE - self.clock % MINUTE - rng.gen_range(0..=1),
                    _ => rng.gen_range(0..1_000_000_000),
                };
                let late = if rng.gen_ratio(1, 20) {
                    rng.gen_range(9..=11)
                } else {
                    0
                };
                let id = self.placed.len() as u64 + 1;
                let side = if rng.r#gen() { Bid } else { Ask };
                let tif = [Gtc, Gtc, Gtc, Ioc, Fok, Fok, PostOnly];
                let tif = *tif.choose(rng).unwrap();
                let cap = rng.r#gen::<bool>().then_some(price);
                let bps = rng.gen_range(0..=self.book.rules.max_slippage_bps + 9);
                let cmd = match dice {
                    ..36 => market(id, side, qty, bps, cap),
                    _ => place(id, side, price, qty, tif),
                };
                let cmd = by_user(rng.gen_range(1..=8), cmd);
                self.placed.push(at(self.clock - late * MINUTE, cmd));
                self.placed[self.placed.len() - 1]
            }
        }
    }

    async fn trade(&mut self, g: Group<'_>, client: &Client, mq: &Mq) {
        let mut feed = updates(client, self.id).await.unwrap();
        let seen = self.book.updates.len();
        for _ in 0..40 {
            let count = self.rng.gen_range(1..=64);
            let cmds: Vec<_> = (0..count).map(|_| self.command()).collect();
            let replies = cmds.iter().map(|&cmd| g.on(self.id, cmd));
            for (r, &cmd) in join_all(replies).await.iter().zip(&cmds) {
                let reply = (r.reject_reason, r.trades, r.last_seq);
                assert_eq!(reply, self.book.execute(cmd), "{} {cmd:?}", self.id);
            }
        }
        let end = self.book.updates.len();
        feed.until(end as u64).await;
        let updates: Vec<_> = feed.items.iter().map(|u| u.kind).collect();
        assert_eq!(updates, self.book.updates[seen..], "{}", self.id);
        let depth = pull(client, self.id).await.unwrap();
        let sides = [&depth.bids, &depth.asks];
        assert_eq!(sides, [&self.book.levels(Bid), &self.book.levels(Ask)]);
        if let (Some(bid), Some(ask)) = (depth.bids.first(), depth.asks.first()) {
            assert!(bid.price < ask.price, "crossed book");
        }
        wait_until!(mq.of(self.id).len() == self.book.events.len());
        let events: Vec<_> = mq.of(self.id).iter().map(|e| e.kind).collect();
        assert_eq!(events, self.book.events, "{}", self.id);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn random_orders_match_a_plain_reference_book_before_and_after_a_restart() {
    let seed = std::env::var("MATCH_E2E_ORDERS_SEED").map(|s| s.parse().unwrap());
    let seed: u64 = seed.unwrap_or_else(|_| rand::random());
    println!("seed {seed}");
    let mut rng = StdRng::seed_from_u64(seed);
    let markets = (1..=MARKETS).map(|id| Market::new(id, StdRng::seed_from_u64(rng.r#gen())));
    let mut markets: Vec<_> = markets.collect();
    let rules = markets.iter().map(|m| (m.id, m.book.rules.clone()));
    let net = Net::with(&s3::mock().await.0).listing(rules.collect());
    let mq = Mq::new();
    let [voter, learner] = net.start(PAIR, manual, |_| mq.clone()).await;
    let (g, producer) = (group(&voter), group(&learner));
    let client = dial(&learner).await;
    for round in 0..2 {
        join_all(markets.iter_mut().map(|m| m.trade(g, &client, &mq))).await;
        g.settle(std::slice::from_ref(&learner)).await;
        if round == 0 {
            producer.publish_to(g, g.watermark()).await;
        }
    }
    let hash = g.hash();
    stop([voter, learner]).await;
    let voter = net.join(1, net.opts(Voter), mq.clone()).await;
    let learner = net.join(2, net.opts(SnapshotLearner), mq.clone()).await;
    let g = group(&voter);
    g.leads().await;
    assert_eq!((g.hash(), group(&learner).hash()), (hash, hash));
    let client = dial(&learner).await;
    join_all(markets.iter_mut().map(|m| m.trade(g, &client, &mq))).await;

    let events = markets.iter().flat_map(|m| &m.book.events);
    let reason = |e: &EventKind| match e {
        OrderRejected { reason, .. } => format!("{reason:?}"),
        OrderCanceled { reason, .. } => format!("cancel {reason:?}"),
        _ => String::new(),
    };
    let reasons: BTreeSet<_> = events.map(reason).collect();
    assert_eq!(reasons.len(), 18, "{reasons:?}");
    finish([voter, learner], &mq).await;
}

#[tokio::test]
async fn one_example_of_every_rule() {
    let (net, mq) = (Net::new(), Mq::new());
    let [n] = net.start([Voter], plain, |_| mq.clone()).await;
    let steps = [
        (gtc(1, Ask, 1100, 10), "accept 1 10"),
        (gtc(2, Ask, 1000, 5), "accept 2 5"),
        (gtc(3, Ask, 1000, 7), "accept 3 7"),
        (
            place(4, Bid, 1000, 5, PostOnly),
            "reject 4 PostOnlyWouldCross",
        ),
        (
            place(5, Bid, 1050, 15, Fok),
            "reject 5 FokInsufficientLiquidity",
        ),
        (
            gtc(6, Bid, 1100, 8),
            "trade 6x2 5@1000 left 0, trade 6x3 3@1000 left 4",
        ),
        (gtc(6, Bid, 1100, 8), "reject 6 DuplicateOrderId"),
        (cancel(3, 9), "reject 3 Unauthorized"),
        (cancel(3, 3), "cancel 3 4 UserRequest"),
        (cancel(3, 3), "reject 3 OrderNotFound"),
        (place(7, Bid, 1050, 1, Ioc), "cancel 7 1 IocRemainder"),
        (gtc(8, Ask, 1000, 10), "accept 8 10"),
        (
            market(9, Bid, 15, 999, None),
            "trade 9x8 10@1000 left 0, cancel 9 5 IocRemainder",
        ),
        (
            market(10, Bid, 1, 0, Some(1099)),
            "cancel 10 1 IocRemainder",
        ),
        (
            by_user(1, gtc(11, Bid, 1100, 2)),
            "cancel 1 10 SelfTradePrevention, accept 11 2",
        ),
        (gtc(12, Bid, 1100, 6), "accept 12 6"),
        (gtc(13, Bid, 1100, 3), "accept 13 3"),
        (amend(12, 12, 1100, 5), "amend 12 5@1100 left 5"),
        (
            gtc(14, Ask, 1100, 3),
            "trade 14x11 2@1100 left 0, trade 14x12 1@1100 left 4",
        ),
        (amend(12, 12, 1100, 6), "amend 12 6@1100 left 5"),
        (
            gtc(15, Ask, 1100, 4),
            "trade 15x13 3@1100 left 0, trade 15x12 1@1100 left 4",
        ),
        (amend(12, 12, 1100, 2), "cancel 12 4 UserRequest"),
        (gtc(16, Ask, 50, 1), "accept 16 1"),
        (gtc(17, Bid, 40, 2), "accept 17 2"),
        (
            amend(17, 17, 50, 2),
            "amend 17 2@50 left 2, trade 17x16 1@50 left 0",
        ),
        (
            market(18, Ask, 1, 10_000, None),
            "reject 18 InvalidSlippage",
        ),
    ];
    let mut done = 0;
    for (cmd, expected) in steps {
        let last = group(&n).on(1, cmd).await.last_seq as usize;
        wait_until!(mq.trail().len() == last);
        assert_eq!(mq.trail()[done..].join(", "), expected, "{cmd:?}");
        done = last;
    }
    finish([n], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_limits_allow_sweeps_of_more_than_a_thousand_makers() {
    let (net, mq) = (Net::new(), Mq::new());
    let [n] = net.start([Voter], plain, |_| mq.clone()).await;
    let g = group(&n);
    let asks = (0..1001).map(|i| g.check(by_user(i / 500, gtc(i, Ask, 1, 1)), None, 0));
    join_all(asks).await;
    let one_more = by_user(1, order(2000, Ask));
    g.check(one_more, Some(OpenOrderLimitExceeded), 0).await;
    let all = |id, tif| place(id, Bid, 1, 1001, tif);
    g.check(all(5001, Fok), Some(MakerLimitExceeded), 0).await;
    g.check(all(5002, Gtc), None, 1001).await;
    assert_eq!(g.active(), 0);
    finish([n], &mq).await;
}
