use super::*;

const MINUTE: u64 = 60_000_000_000;

type Case = (&'static str, ContractRules, Vec<(MatchCommand, String)>);

macro_rules! steps {
    ($($cmd:expr => $events:expr),* $(,)?) => {
        vec![$(($cmd, String::from($events))),*]
    };
}

fn rules(change: impl FnOnce(&mut ContractRules)) -> ContractRules {
    let mut rules = ContractRules::default();
    change(&mut rules);
    rules
}

fn cases() -> Vec<Case> {
    let any = ContractRules::default;
    let tick = rules(|r| r.tick_size = 5);
    let strict = ContractRules {
        tick_size: 5,
        qty_step: 2,
        min_qty: 4,
        max_limit_qty: 20,
        max_market_qty: 8,
        min_notional: 400,
        max_slippage_bps: 500,
        ..any()
    };
    let fok = |n| rules(|r| r.max_fok_makers = n);
    let open = |n| rules(|r| r.max_open_orders_per_user = n);
    let (top, big) = (i64::MAX, u64::MAX);
    let own = |id, side, qty| by_user(1, gtc(id, side, 100, qty));
    let buy = |id, qty, tif| by_user(1, place(id, Bid, 100, qty, tif));
    let retry = |id, minute| at(minute * MINUTE, by_user(99, place(id, Bid, 100, 10, Ioc)));
    let ask_at = |id, time| at(time, by_user(9, gtc(id, Ask, 99 + id as i64, 1)));
    let mut cases = vec![
        (
            "price-time priority and every order type",
            any(),
            steps![
                gtc(1, Ask, 1100, 10) => "accept 1 10, Ask 1100 10/1",
                gtc(2, Ask, 1000, 5) => "accept 2 5, Ask 1000 5/1",
                gtc(3, Ask, 1000, 7) => "accept 3 7, Ask 1000 12/2",
                place(4, Bid, 1000, 5, PostOnly) => "reject 4 PostOnlyWouldCross",
                place(5, Bid, 1050, 15, Fok) => "reject 5 FokInsufficientLiquidity",
                gtc(6, Bid, 1100, 8) => "trade 6x2 5@1000 left 0, trade 6x3 3@1000 left 4, Ask 1000 4/1",
                cancel(3, 3) => "cancel 3 4 UserRequest, Ask 1000 0/0",
                place(7, Bid, 1050, 1, Ioc) => "cancel 7 1 IocRemainder",
                gtc(8, Ask, 1000, 10) => "accept 8 10, Ask 1000 10/1",
                market(9, Bid, 15, 500, None) => "trade 9x8 10@1000 left 0, Ask 1000 0/0, cancel 9 5 IocRemainder",
            ],
        ),
        (
            "market sell rounds its protection price up",
            any(),
            steps![
                gtc(1, Bid, 3, 1) => "accept 1 1, Bid 3 1/1",
                gtc(2, Bid, 2, 100) => "accept 2 100, Bid 2 100/1",
                market(3, Ask, 50, 500, None) => "trade 3x1 1@3 left 0, Bid 3 0/0, cancel 3 49 IocRemainder",
            ],
        ),
        (
            "market protection on the tick and tighter absolute bounds",
            tick,
            steps![
                gtc(1, Ask, 100, 1) => "accept 1 1, Ask 100 1/1",
                gtc(2, Ask, 105, 1) => "accept 2 1, Ask 105 1/1",
                gtc(3, Ask, 110, 1) => "accept 3 1, Ask 110 1/1",
                gtc(4, Bid, 90, 1) => "accept 4 1, Bid 90 1/1",
                gtc(5, Bid, 85, 1) => "accept 5 1, Bid 85 1/1",
                gtc(6, Bid, 80, 1) => "accept 6 1, Bid 80 1/1",
                market(10, Bid, 4, 499, None) => "trade 10x1 1@100 left 0, Ask 100 0/0, cancel 10 3 IocRemainder",
                market(11, Ask, 4, 0, None) => "trade 11x4 1@90 left 0, Bid 90 0/0, cancel 11 3 IocRemainder",
                market(12, Bid, 4, 1000, Some(105)) => "trade 12x2 1@105 left 0, Ask 105 0/0, cancel 12 3 IocRemainder",
                market(13, Ask, 4, 1000, Some(85)) => "trade 13x5 1@85 left 0, Bid 85 0/0, cancel 13 3 IocRemainder",
                market(14, Bid, 4, 0, Some(105)) => "cancel 14 4 IocRemainder",
            ],
        ),
        (
            "a market sell reaches the next tick only at the exact slippage",
            rules(|r| r.tick_size = 5),
            steps![
                gtc(1, Bid, 100, 1) => "accept 1 1, Bid 100 1/1",
                gtc(2, Bid, 95, 2) => "accept 2 2, Bid 95 2/1",
                gtc(3, Bid, 90, 1) => "accept 3 1, Bid 90 1/1",
                market(4, Ask, 2, 499, Some(90)) => "trade 4x1 1@100 left 0, Bid 100 0/0, cancel 4 1 IocRemainder",
                gtc(5, Bid, 100, 1) => "accept 5 1, Bid 100 1/1",
                market(6, Ask, 4, 500, Some(90)) => "trade 6x5 1@100 left 0, Bid 100 0/0, trade 6x2 2@95 left 0, Bid 95 0/0, cancel 6 1 IocRemainder",
            ],
        ),
        (
            "one price level can exceed the FOK limit while its total is short",
            fok(2),
            steps![
                order(1, Ask) => "accept 1 1, Ask 100 1/1",
                order(2, Ask) => "accept 2 1, Ask 100 2/2",
                place(4, Bid, 100, 4, Fok) => "reject 4 FokInsufficientLiquidity",
                order(3, Ask) => "accept 3 1, Ask 100 3/3",
                place(5, Bid, 100, 4, Fok) => "reject 5 MakerLimitExceeded",
                by_user(2, place(6, Bid, 100, 2, Fok)) => "reject 6 MakerLimitExceeded",
                place(7, Bid, 100, 2, Fok) => "trade 7x1 1@100 left 0, trade 7x2 1@100 left 0, Ask 100 1/1",
                order(8, Bid) => "trade 8x3 1@100 left 0, Ask 100 0/0",
            ],
        ),
        (
            "returning to a price does not restore the earlier place",
            any(),
            steps![
                gtc(1, Ask, 100, 6) => "accept 1 6, Ask 100 6/1",
                gtc(2, Ask, 100, 2) => "accept 2 2, Ask 100 8/2",
                order(3, Bid) => "trade 3x1 1@100 left 5, Ask 100 7/2",
                amend(1, 1, 101, 5) => "amend 1 5@101 left 4, Ask 100 2/1, Ask 101 4/1",
                amend(1, 1, 100, 4) => "amend 1 4@100 left 3, Ask 101 0/0, Ask 100 5/2",
                order(4, Ask) => "accept 4 1, Ask 100 6/3",
                amend(1, 1, 100, 3) => "amend 1 3@100 left 2, Ask 100 5/3",
                gtc(5, Bid, 100, 5) => "trade 5x2 2@100 left 0, trade 5x1 2@100 left 0, trade 5x4 1@100 left 0, Ask 100 0/0",
            ],
        ),
        (
            "a post-only amend onto an own quote is refused and changes neither order",
            any(),
            steps![
                place(1, Bid, 99, 5, PostOnly) => "accept 1 5, Bid 99 5/1",
                gtc(2, Bid, 99, 2) => "accept 2 2, Bid 99 7/2",
                gtc(3, Ask, 99, 1) => "trade 3x1 1@99 left 4, Bid 99 6/2",
                own(4, Ask, 3) => "accept 4 3, Ask 100 3/1",
                amend(1, 1, 100, 4) => "reject 1 PostOnlyWouldCross",
                gtc(5, Ask, 99, 5) => "trade 5x1 4@99 left 0, trade 5x2 1@99 left 1, Bid 99 1/1",
                gtc(6, Bid, 100, 3) => "trade 6x4 3@100 left 0, Ask 100 0/0",
            ],
        ),
        (
            "contract filters",
            strict.clone(),
            steps![
                market(1, Bid, 4, 500, None) => "reject 1 NoCounterpartyLiquidity",
                gtc(2, Bid, 0, 4) => "reject 2 InvalidPrice",
                gtc(3, Bid, -5, 4) => "reject 3 InvalidPrice",
                gtc(4, Bid, 101, 4) => "reject 4 InvalidPrice",
                gtc(5, Bid, 100, 0) => "reject 5 InvalidQty",
                gtc(6, Bid, 100, 2) => "reject 6 InvalidQty",
                gtc(7, Bid, 100, 5) => "reject 7 InvalidQty",
                gtc(8, Bid, 100, 22) => "reject 8 InvalidQty",
                gtc(9, Bid, 95, 4) => "reject 9 NotionalTooSmall",
                market(10, Ask, 10, 500, None) => "reject 10 InvalidQty",
                market(11, Ask, 4, 501, None) => "reject 11 InvalidSlippage",
                market(12, Ask, 4, u32::MAX, None) => "reject 12 InvalidSlippage",
                market(13, Ask, 4, 500, Some(99)) => "reject 13 InvalidPrice",
                market(14, Bid, 4, 0, Some(-5)) => "reject 14 InvalidPrice",
                gtc(15, Bid, 100, 20) => "accept 15 20, Bid 100 20/1",
                market(16, Ask, 8, 500, None) => "trade 16x15 8@100 left 12, Bid 100 12/1",
            ],
        ),
        (
            "filters include their bounds and ignore what is left of an order",
            strict.clone(),
            steps![
                gtc(1, Bid, 100, 4) => "accept 1 4, Bid 100 4/1",
                market(2, Ask, 2, 0, None) => "reject 2 InvalidQty",
                market(3, Ask, 5, 0, None) => "reject 3 InvalidQty",
                market(4, Ask, 4, 0, None) => "trade 4x1 4@100 left 0, Bid 100 0/0",
                gtc(5, Bid, 100, 6) => "accept 5 6, Bid 100 6/1",
                market(6, Ask, 4, 0, None) => "trade 6x5 4@100 left 2, Bid 100 2/1",
                gtc(7, Ask, 100, 4) => "trade 7x5 2@100 left 0, Bid 100 0/0, accept 7 2, Ask 100 2/1",
                cancel(7, 7) => "cancel 7 2 UserRequest, Ask 100 0/0",
                gtc(8, Bid, 90, 6) => "accept 8 6, Bid 90 6/1",
                market(9, Ask, 4, 0, None) => "reject 9 NotionalTooSmall",
            ],
        ),
        (
            "level quantity above u64::MAX",
            any(),
            steps![
                gtc(1, Ask, top, big) => "accept 1 18446744073709551615, Ask 9223372036854775807 18446744073709551615/1",
                gtc(2, Ask, top, 10) => "accept 2 10, Ask 9223372036854775807 18446744073709551625/2",
                place(3, Bid, top, 50, Fok) => "trade 3x1 50@9223372036854775807 left 18446744073709551565, Ask 9223372036854775807 18446744073709551575/2",
                cancel(1, 1) => "cancel 1 18446744073709551565 UserRequest, Ask 9223372036854775807 10/1",
                market(4, Bid, 10, 9999, None) => "trade 4x2 10@9223372036854775807 left 0, Ask 9223372036854775807 0/0",
            ],
        ),
        (
            "cancel and fill in both orders",
            any(),
            steps![
                gtc(1, Ask, 100, 10) => "accept 1 10, Ask 100 10/1",
                cancel(1, 1) => "cancel 1 10 UserRequest, Ask 100 0/0",
                place(11, Bid, 100, 10, Ioc) => "cancel 11 10 IocRemainder",
                gtc(2, Ask, 100, 10) => "accept 2 10, Ask 100 10/1",
                place(12, Bid, 100, 10, Ioc) => "trade 12x2 10@100 left 0, Ask 100 0/0",
                cancel(2, 2) => "reject 2 OrderNotFound",
                gtc(3, Ask, 100, 10) => "accept 3 10, Ask 100 10/1",
                place(13, Bid, 100, 4, Ioc) => "trade 13x3 4@100 left 6, Ask 100 6/1",
                cancel(3, 3) => "cancel 3 6 UserRequest, Ask 100 0/0",
            ],
        ),
        (
            "retries are rejected until the replicated clock forgets them",
            any(),
            steps![
                gtc(1, Ask, 100, 40) => "accept 1 40, Ask 100 40/1",
                retry(777, 0) => "trade 777x1 10@100 left 30, Ask 100 30/1",
                order(2, Ask) => "accept 2 1, Ask 100 31/2",
                cancel(2, 7) => "reject 2 Unauthorized",
                cancel(2, 2) => "cancel 2 1 UserRequest, Ask 100 30/1",
                gtc(3, Bid, 0, 1) => "reject 3 InvalidPrice",
                retry(777, 0) => "reject 777 DuplicateOrderId",
                order(2, Ask) => "reject 2 DuplicateOrderId",
                order(3, Bid) => "reject 3 DuplicateOrderId",
                market(777, Bid, 10, 0, None) => "reject 777 DuplicateOrderId",
                retry(777, 10) => "reject 777 DuplicateOrderId",
                retry(1 << 40, 11) => "trade 1099511627776x1 10@100 left 20, Ask 100 20/1",
                retry(777, 0) => "reject 777 StaleOrder",
                retry(1, 11) => "reject 1 DuplicateOrderId",
                retry(777, 11) => "trade 777x1 10@100 left 10, Ask 100 10/1",
            ],
        ),
        (
            "old orders are accepted until the clock moves two hours",
            any(),
            steps![
                retry(7, 0) => "cancel 7 10 IocRemainder",
                ask_at(1, 0) => "accept 1 1, Ask 100 1/1",
                ask_at(1, 0) => "reject 1 DuplicateOrderId",
                ask_at(2, 0) => "accept 2 1, Ask 101 1/1",
                ask_at(3, 120 * MINUTE) => "accept 3 1, Ask 102 1/1",
                ask_at(1, 0) => "reject 1 StaleOrder",
                ask_at(2, 0) => "reject 2 StaleOrder",
                ask_at(4, 0) => "reject 4 StaleOrder",
                retry(7, 0) => "reject 7 StaleOrder",
                retry(5, 120) => "trade 5x1 1@100 left 0, Ask 100 0/0, cancel 5 9 IocRemainder",
            ],
        ),
        (
            "out-of-order timestamps expire at the eleventh minute",
            any(),
            steps![
                ask_at(1, 0) => "accept 1 1, Ask 100 1/1",
                ask_at(2, 11 * MINUTE - 1) => "accept 2 1, Ask 101 1/1",
                ask_at(1, 0) => "reject 1 DuplicateOrderId",
                ask_at(3, 1) => "accept 3 1, Ask 102 1/1",
                ask_at(4, 11 * MINUTE) => "accept 4 1, Ask 103 1/1",
                ask_at(1, 0) => "reject 1 StaleOrder",
                ask_at(5, 1) => "reject 5 StaleOrder",
            ],
        ),
        (
            "sweeps stop at the limit price and may pass the FOK limit",
            fok(2),
            steps![
                gtc(1, Bid, 100, 1) => "accept 1 1, Bid 100 1/1",
                gtc(2, Bid, 100, 1) => "accept 2 1, Bid 100 2/2",
                gtc(3, Bid, 99, 1) => "accept 3 1, Bid 99 1/1",
                place(4, Ask, 100, 4, Ioc) => "trade 4x1 1@100 left 0, trade 4x2 1@100 left 0, Bid 100 0/0, cancel 4 2 IocRemainder",
                gtc(5, Bid, 100, 1) => "accept 5 1, Bid 100 1/1",
                gtc(6, Bid, 100, 1) => "accept 6 1, Bid 100 2/2",
                gtc(7, Bid, 100, 1) => "accept 7 1, Bid 100 3/3",
                gtc(8, Ask, 100, 5) => "trade 8x5 1@100 left 0, trade 8x6 1@100 left 0, trade 8x7 1@100 left 0, Bid 100 0/0, accept 8 2, Ask 100 2/1",
            ],
        ),
        (
            "self-trade prevention ignores the FOK limit",
            fok(2),
            steps![
                own(1, Bid, 1) => "accept 1 1, Bid 100 1/1",
                own(2, Bid, 1) => "accept 2 1, Bid 100 2/2",
                own(3, Bid, 1) => "accept 3 1, Bid 100 3/3",
                own(4, Ask, 1) => "cancel 1 1 SelfTradePrevention, cancel 2 1 SelfTradePrevention, cancel 3 1 SelfTradePrevention, Bid 100 0/0, accept 4 1, Ask 100 1/1",
                order(5, Bid) => "trade 5x4 1@100 left 0, Ask 100 0/0",
            ],
        ),
        (
            "open orders of one user across sides and prices",
            open(2),
            steps![
                by_user(1, gtc(1, Bid, 99, 2)) => "accept 1 2, Bid 99 2/1",
                by_user(1, place(2, Ask, 101, 2, PostOnly)) => "accept 2 2, Ask 101 2/1",
                by_user(1, gtc(3, Bid, 99, 2)) => "reject 3 OpenOrderLimitExceeded",
                by_user(1, place(4, Ask, 101, 2, PostOnly)) => "reject 4 OpenOrderLimitExceeded",
                by_user(2, place(5, Ask, 101, 2, PostOnly)) => "accept 5 2, Ask 101 4/2",
                cancel(2, 2) => "reject 2 Unauthorized",
                by_user(1, place(6, Ask, 101, 2, PostOnly)) => "reject 6 OpenOrderLimitExceeded",
                cancel(2, 1) => "cancel 2 2 UserRequest, Ask 101 2/1",
                by_user(1, gtc(3, Bid, 99, 2)) => "reject 3 DuplicateOrderId",
                by_user(1, place(7, Ask, 101, 2, PostOnly)) => "accept 7 2, Ask 101 4/2",
            ],
        ),
        (
            "one user with a higher limit and one with a lower limit",
            rules(|r| {
                r.max_open_orders_per_user = 2;
                r.max_open_orders_by_user = [(1, 3), (2, 1)].into();
            }),
            steps![
                by_user(1, gtc(1, Bid, 99, 1)) => "accept 1 1, Bid 99 1/1",
                by_user(1, gtc(2, Bid, 98, 1)) => "accept 2 1, Bid 98 1/1",
                by_user(1, gtc(3, Ask, 101, 1)) => "accept 3 1, Ask 101 1/1",
                by_user(1, gtc(4, Ask, 101, 1)) => "reject 4 OpenOrderLimitExceeded",
                by_user(2, gtc(5, Bid, 99, 1)) => "accept 5 1, Bid 99 2/2",
                by_user(2, gtc(6, Ask, 101, 1)) => "reject 6 OpenOrderLimitExceeded",
                by_user(1, gtc(7, Ask, 101, 1)) => "reject 7 OpenOrderLimitExceeded",
                cancel(2, 1) => "cancel 2 1 UserRequest, Bid 98 0/0",
                by_user(1, gtc(8, Ask, 101, 1)) => "accept 8 1, Ask 101 2/2",
                by_user(2, gtc(9, Ask, 101, 1)) => "reject 9 OpenOrderLimitExceeded",
                by_user(3, gtc(10, Bid, 99, 1)) => "accept 10 1, Bid 99 3/3",
                by_user(3, gtc(11, Bid, 99, 1)) => "accept 11 1, Bid 99 4/4",
                by_user(3, gtc(12, Bid, 99, 1)) => "reject 12 OpenOrderLimitExceeded",
            ],
        ),
        (
            "a user at the limit may still take",
            open(1),
            steps![
                gtc(1, Bid, 90, 1) => "accept 1 1, Bid 90 1/1",
                gtc(2, Ask, 100, 5) => "accept 2 5, Ask 100 5/1",
                buy(3, 1, PostOnly) => "reject 3 PostOnlyWouldCross",
                buy(4, 6, Fok) => "reject 4 FokInsufficientLiquidity",
                buy(5, 1, Fok) => "trade 5x2 1@100 left 4, Ask 100 4/1",
                buy(6, 1, Ioc) => "trade 6x2 1@100 left 3, Ask 100 3/1",
                by_user(1, market(7, Bid, 1, 0, Some(100))) => "trade 7x2 1@100 left 2, Ask 100 2/1",
                buy(8, 1, Gtc) => "trade 8x2 1@100 left 1, Ask 100 1/1",
                buy(9, 3, Gtc) => "trade 9x2 1@100 left 0, Ask 100 0/0, cancel 9 2 OpenOrderLimitExceeded",
                buy(10, 1, Gtc) => "reject 10 OpenOrderLimitExceeded",
            ],
        ),
        (
            "fills and self-trade prevention release the limit",
            open(1),
            steps![
                own(1, Ask, 2) => "accept 1 2, Ask 100 2/1",
                order(2, Bid) => "trade 2x1 1@100 left 1, Ask 100 1/1",
                own(3, Ask, 2) => "reject 3 OpenOrderLimitExceeded",
                order(4, Bid) => "trade 4x1 1@100 left 0, Ask 100 0/0",
                own(5, Ask, 2) => "accept 5 2, Ask 100 2/1",
                own(6, Bid, 2) => "cancel 5 2 SelfTradePrevention, Ask 100 0/0, accept 6 2, Bid 100 2/1",
                own(7, Bid, 2) => "reject 7 OpenOrderLimitExceeded",
            ],
        ),
        (
            "post-only keeps the own maker and market orders do not reprice",
            any(),
            steps![
                gtc(1, Ask, 100, 5) => "accept 1 5, Ask 100 5/1",
                gtc(2, Ask, 101, 4) => "accept 2 4, Ask 101 4/1",
                gtc(3, Bid, 100, 2) => "trade 3x1 2@100 left 3, Ask 100 3/1",
                by_user(1, place(4, Bid, 100, 1, PostOnly)) => "reject 4 PostOnlyWouldCross",
                by_user(1, market(5, Bid, 1, 0, None)) => "cancel 1 3 SelfTradePrevention, Ask 100 0/0, cancel 5 1 IocRemainder",
                market(6, Bid, 1, 0, None) => "trade 6x2 1@101 left 3, Ask 101 3/1",
            ],
        ),
        (
            "self-trade prevention keeps the FIFO order of other users",
            any(),
            steps![
                own(1, Ask, 1) => "accept 1 1, Ask 100 1/1",
                own(2, Ask, 1) => "accept 2 1, Ask 100 2/2",
                by_user(3, order(3, Ask)) => "accept 3 1, Ask 100 3/3",
                own(4, Ask, 1) => "accept 4 1, Ask 100 4/4",
                own(5, Bid, 1) => "cancel 1 1 SelfTradePrevention, cancel 2 1 SelfTradePrevention, trade 5x3 1@100 left 0, Ask 100 1/1",
                order(1, Ask) => "reject 1 DuplicateOrderId",
                own(5, Bid, 1) => "reject 5 DuplicateOrderId",
                own(6, Bid, 1) => "cancel 4 1 SelfTradePrevention, Ask 100 0/0, accept 6 1, Bid 100 1/1",
                cancel(6, 1) => "cancel 6 1 UserRequest, Bid 100 0/0",
            ],
        ),
        (
            "own quotes at every price expire before the order rests",
            any(),
            steps![
                by_user(1, gtc(1, Bid, 12, 12)) => "accept 1 12, Bid 12 12/1",
                by_user(1, gtc(2, Bid, 11, 13)) => "accept 2 13, Bid 11 13/1",
                by_user(1, gtc(3, Bid, 10, 81)) => "accept 3 81, Bid 10 81/1",
                by_user(1, gtc(4, Ask, 10, 30)) => "cancel 1 12 SelfTradePrevention, Bid 12 0/0, cancel 2 13 SelfTradePrevention, Bid 11 0/0, cancel 3 81 SelfTradePrevention, Bid 10 0/0, accept 4 30, Ask 10 30/1",
                by_user(1, market(5, Bid, 10, 0, None)) => "cancel 4 30 SelfTradePrevention, Ask 10 0/0, cancel 5 10 IocRemainder",
            ],
        ),
        (
            "an order that is gone cannot be cancelled",
            any(),
            steps![
                cancel(9, 9) => "reject 9 OrderNotFound",
                order(1, Ask) => "accept 1 1, Ask 100 1/1",
                cancel(1, 1) => "cancel 1 1 UserRequest, Ask 100 0/0",
                cancel(1, 1) => "reject 1 OrderNotFound",
                order(2, Ask) => "accept 2 1, Ask 100 1/1",
                order(3, Bid) => "trade 3x2 1@100 left 0, Ask 100 0/0",
                cancel(2, 2) => "reject 2 OrderNotFound",
                cancel(3, 3) => "reject 3 OrderNotFound",
                place(4, Bid, 100, 1, Ioc) => "cancel 4 1 IocRemainder",
                cancel(4, 4) => "reject 4 OrderNotFound",
                own(5, Ask, 1) => "accept 5 1, Ask 100 1/1",
                own(6, Bid, 1) => "cancel 5 1 SelfTradePrevention, Ask 100 0/0, accept 6 1, Bid 100 1/1",
                cancel(5, 1) => "reject 5 OrderNotFound",
                place(7, Ask, 100, 1, PostOnly) => "reject 7 PostOnlyWouldCross",
                cancel(7, 7) => "reject 7 OrderNotFound",
                cancel(6, 1) => "cancel 6 1 UserRequest, Bid 100 0/0",
            ],
        ),
        (
            "a refused amend leaves the order and its place alone",
            strict,
            steps![
                gtc(1, Bid, 100, 10) => "accept 1 10, Bid 100 10/1",
                gtc(2, Bid, 100, 4) => "accept 2 4, Bid 100 14/2",
                amend(1, 2, 100, 8) => "reject 1 Unauthorized",
                amend(1, 1, 101, 10) => "reject 1 InvalidPrice",
                amend(1, 1, 0, 10) => "reject 1 InvalidPrice",
                amend(1, 1, 100, 7) => "reject 1 InvalidQty",
                amend(1, 1, 100, 2) => "reject 1 InvalidQty",
                amend(1, 1, 100, 22) => "reject 1 InvalidQty",
                amend(1, 1, 95, 4) => "reject 1 NotionalTooSmall",
                market(3, Ask, 8, 0, None) => "trade 3x1 8@100 left 2, Bid 100 6/2",
                amend(1, 1, 100, 9) => "reject 1 InvalidQty",
                amend(1, 1, 105, 10) => "amend 1 10@105 left 2, Bid 100 4/1, Bid 105 2/1",
                amend(1, 1, 101, 7) => "cancel 1 2 UserRequest, Bid 105 0/0",
                amend(1, 1, 105, 10) => "reject 1 OrderNotFound",
                amend(2, 2, 100, 0) => "cancel 2 4 UserRequest, Bid 100 0/0",
            ],
        ),
        (
            "an amend at the open-order limit keeps its slot",
            open(1),
            steps![
                own(1, Bid, 2) => "accept 1 2, Bid 100 2/1",
                amend(1, 1, 100, 5) => "amend 1 5@100 left 5, Bid 100 5/1",
                amend(1, 1, 99, 5) => "amend 1 5@99 left 5, Bid 100 0/0, Bid 99 5/1",
                own(2, Bid, 1) => "reject 2 OpenOrderLimitExceeded",
                gtc(3, Ask, 101, 2) => "accept 3 2, Ask 101 2/1",
                amend(1, 1, 101, 5) => "amend 1 5@101 left 5, Bid 99 0/0, trade 1x3 2@101 left 0, Ask 101 0/0, Bid 101 3/1",
                own(4, Bid, 1) => "reject 4 OpenOrderLimitExceeded",
                amend(1, 1, 101, 2) => "cancel 1 3 UserRequest, Bid 101 0/0",
                own(5, Bid, 1) => "accept 5 1, Bid 100 1/1",
            ],
        ),
    ];
    for (side, step) in [(Ask, 1), (Bid, -1)] {
        let other = side.opposite();
        let [p0, p1, p2] = [100, 100 + step, 100 + 2 * step];
        let probe = |id, price| place(id, other, price, 1, PostOnly);
        let steps = steps![
            gtc(1, side, p2, 1) => format!("accept 1 1, {side:?} {p2} 1/1"),
            probe(2, p2) => "reject 2 PostOnlyWouldCross",
            probe(3, p1) => format!("accept 3 1, {other:?} {p1} 1/1"),
            cancel(3, 3) => format!("cancel 3 1 UserRequest, {other:?} {p1} 0/0"),
            gtc(4, side, p0, 1) => format!("accept 4 1, {side:?} {p0} 1/1"),
            probe(5, p1) => "reject 5 PostOnlyWouldCross",
            cancel(4, 4) => format!("cancel 4 1 UserRequest, {side:?} {p0} 0/0"),
            probe(6, p1) => format!("accept 6 1, {other:?} {p1} 1/1"),
            cancel(6, 6) => format!("cancel 6 1 UserRequest, {other:?} {p1} 0/0"),
            gtc(7, side, p1, 1) => format!("accept 7 1, {side:?} {p1} 1/1"),
            probe(8, p1) => "reject 8 PostOnlyWouldCross",
            place(9, other, p1, 1, Ioc) => format!("trade 9x7 1@{p1} left 0, {side:?} {p1} 0/0"),
            probe(10, p1) => format!("accept 10 1, {other:?} {p1} 1/1"),
        ];
        cases.push(("post-only follows the best price", any(), steps));
        let rest = |id| gtc(id, side, 100, 3);
        let take = |id, qty| place(id, other, 100, qty, Ioc);
        let steps = steps![
            rest(1) => format!("accept 1 3, {side:?} 100 3/1"),
            rest(2) => format!("accept 2 3, {side:?} 100 6/2"),
            rest(3) => format!("accept 3 3, {side:?} 100 9/3"),
            rest(4) => format!("accept 4 3, {side:?} 100 12/4"),
            rest(5) => format!("accept 5 3, {side:?} 100 15/5"),
            rest(6) => format!("accept 6 3, {side:?} 100 18/6"),
            take(11, 1) => format!("trade 11x1 1@100 left 2, {side:?} 100 17/6"),
            cancel(3, 3) => format!("cancel 3 3 UserRequest, {side:?} 100 14/5"),
            cancel(6, 6) => format!("cancel 6 3 UserRequest, {side:?} 100 11/4"),
            rest(7) => format!("accept 7 3, {side:?} 100 14/5"),
            take(12, 1) => format!("trade 12x1 1@100 left 1, {side:?} 100 13/5"),
            cancel(1, 1) => format!("cancel 1 1 UserRequest, {side:?} 100 12/4"),
            take(13, 11) => format!("trade 13x2 3@100 left 0, trade 13x4 3@100 left 0, trade 13x5 3@100 left 0, trade 13x7 2@100 left 1, {side:?} 100 1/1"),
        ];
        cases.push(("cancels and partial fills keep priority", any(), steps));
        let steps = steps![
            rest(1) => format!("accept 1 3, {side:?} 100 3/1"),
            rest(2) => format!("accept 2 3, {side:?} 100 6/2"),
            rest(3) => format!("accept 3 3, {side:?} 100 9/3"),
            amend(1, 1, 100, 2) => format!("amend 1 2@100 left 2, {side:?} 100 8/3"),
            amend(1, 1, 100, 2) => "amend 1 2@100 left 2",
            take(11, 1) => format!("trade 11x1 1@100 left 1, {side:?} 100 7/3"),
            amend(1, 1, 100, 3) => format!("amend 1 3@100 left 2, {side:?} 100 8/3"),
            take(12, 4) => format!("trade 12x2 3@100 left 0, trade 12x3 1@100 left 2, {side:?} 100 4/2"),
            amend(3, 3, p1, 3) => format!("amend 3 3@{p1} left 2, {side:?} 100 2/1, {side:?} {p1} 2/1"),
            amend(3, 3, 100, 3) => format!("amend 3 3@100 left 2, {side:?} {p1} 0/0, {side:?} 100 4/2"),
            amend(1, 1, 100, 1) => format!("cancel 1 2 UserRequest, {side:?} 100 2/1"),
            rest(4) => format!("accept 4 3, {side:?} 100 5/2"),
            amend(4, 4, 100, 1) => format!("amend 4 1@100 left 1, {side:?} 100 3/2"),
            take(13, 3) => format!("trade 13x3 2@100 left 0, trade 13x4 1@100 left 0, {side:?} 100 0/0"),
            amend(3, 3, 100, 9) => "reject 3 OrderNotFound",
            rest(4) => "reject 4 DuplicateOrderId",
        ];
        cases.push(("only a smaller quantity keeps priority", any(), steps));
        let steps = steps![
            rest(1) => format!("accept 1 3, {side:?} 100 3/1"),
            by_user(9, gtc(2, side, 100, 3)) => format!("accept 2 3, {side:?} 100 6/2"),
            rest(3) => format!("accept 3 3, {side:?} 100 9/3"),
            by_user(9, place(4, other, p0 - step, 9, PostOnly)) => format!("accept 4 9, {other:?} {} 9/1", p0 - step),
            amend(4, 9, 100, 9) => "reject 4 PostOnlyWouldCross",
            amend(4, 9, p0 - 2 * step, 9) => format!("amend 4 9@{0} left 9, {other:?} {1} 0/0, {other:?} {0} 9/1", p0 - 2 * step, p0 - step),
            by_user(9, gtc(5, other, p0 - step, 9)) => format!("accept 5 9, {other:?} {} 9/1", p0 - step),
            amend(5, 9, p1, 7) => format!("amend 5 7@{p1} left 7, {other:?} {} 0/0, trade 5x1 3@100 left 0, cancel 2 3 SelfTradePrevention, trade 5x3 3@100 left 0, {side:?} 100 0/0, {other:?} {p1} 1/1", p0 - step),
            amend(5, 9, p1, 7) => format!("amend 5 7@{p1} left 1"),
            gtc(6, side, p2, 1) => format!("accept 6 1, {side:?} {p2} 1/1"),
            amend(5, 9, p2, 7) => format!("amend 5 7@{p2} left 1, {other:?} {p1} 0/0, trade 5x6 1@{p2} left 0, {side:?} {p2} 0/0"),
            cancel(5, 9) => "reject 5 OrderNotFound",
        ];
        cases.push(("a crossing amend trades unless post-only", any(), steps));
    }
    for taker in [
        place(4, Bid, 101, 4, Gtc),
        place(4, Bid, 101, 4, Ioc),
        market(4, Bid, 4, 200, Some(101)),
    ] {
        let steps = steps![
            gtc(1, Ask, 100, 2) => "accept 1 2, Ask 100 2/1",
            gtc(2, Ask, 101, 2) => "accept 2 2, Ask 101 2/1",
            gtc(3, Ask, 101, 2) => "accept 3 2, Ask 101 4/2",
            by_user(1, taker) => "cancel 1 2 SelfTradePrevention, Ask 100 0/0, trade 4x2 2@101 left 0, trade 4x3 2@101 left 0, Ask 101 0/0",
        ];
        cases.push(("only FOK is bound by the maker limit", fok(2), steps));
    }
    for (cap, last) in [
        (None, "trade 4x3 5@102 left 5, Ask 102 5/1"),
        (Some(101), "cancel 4 5 IocRemainder"),
    ] {
        let steps = steps![
            gtc(1, Ask, 100, 10) => "accept 1 10, Ask 100 10/1",
            gtc(2, Ask, 101, 10) => "accept 2 10, Ask 101 10/1",
            gtc(3, Ask, 102, 10) => "accept 3 10, Ask 102 10/1",
            by_user(1, market(4, Bid, 15, 200, cap)) => format!("cancel 1 10 SelfTradePrevention, Ask 100 0/0, trade 4x2 10@101 left 0, Ask 101 0/0, {last}"),
        ];
        cases.push(("own quotes do not use up a market order", any(), steps));
    }
    for (side, worse) in [(Ask, 101), (Bid, 99)] {
        let take =
            |id, user, price, qty| by_user(user, place(id, side.opposite(), price, qty, Fok));
        let steps = steps![
            gtc(1, side, 100, 8) => format!("accept 1 8, {side:?} 100 8/1"),
            gtc(2, side, 100, 1) => format!("accept 2 1, {side:?} 100 9/2"),
            gtc(3, side, worse, 3) => format!("accept 3 3, {side:?} {worse} 3/1"),
            gtc(4, side, worse, 9) => format!("accept 4 9, {side:?} {worse} 12/2"),
            take(5, 1, worse, 5) => "reject 5 MakerLimitExceeded",
            take(5, 1, worse, 5) => "reject 5 DuplicateOrderId",
            take(6, 1, 100, 2) => "reject 6 FokInsufficientLiquidity",
            take(7, 1, worse, 3) => format!("cancel 1 8 SelfTradePrevention, trade 7x2 1@100 left 0, {side:?} 100 0/0, trade 7x3 2@{worse} left 1, {side:?} {worse} 10/2"),
        ];
        cases.push(("own makers count towards the FOK limit", fok(3), steps));
        let steps = steps![
            gtc(1, side, 100, 2) => format!("accept 1 2, {side:?} 100 2/1"),
            gtc(2, side, 100, 9) => format!("accept 2 9, {side:?} 100 11/2"),
            gtc(3, side, 100, 3) => format!("accept 3 3, {side:?} 100 14/3"),
            gtc(4, side, worse, 1) => format!("accept 4 1, {side:?} {worse} 1/1"),
            take(5, 2, 100, 6) => "reject 5 FokInsufficientLiquidity",
            take(6, 2, worse, 6) => format!("trade 6x1 2@100 left 0, cancel 2 9 SelfTradePrevention, trade 6x3 3@100 left 0, {side:?} 100 0/0, trade 6x4 1@{worse} left 0, {side:?} {worse} 0/0"),
        ];
        cases.push(("FOK liquidity excludes own makers", any(), steps));
    }
    cases
}

fn quote(event: PublicMarketEvent) -> String {
    match event {
        PublicMarketEvent::Trade { price, qty, .. } => format!("{qty}@{price}"),
        PublicMarketEvent::BookLevelDelta {
            side,
            price,
            total_qty,
            order_count,
            ..
        } => format!("{side:?} {price} {total_qty}/{order_count}"),
    }
}

fn trade(event: &MatchEvent) -> Option<(Side, i64, u64)> {
    match *event {
        MatchEvent::TradeExecuted {
            taker_side,
            price,
            qty,
            ..
        } => Some((taker_side, price, qty)),
        _ => None,
    }
}

fn split(events: &str) -> (Vec<&str>, Vec<&str>) {
    let level = |e: &&str| e.starts_with("Ask") || e.starts_with("Bid");
    let public = events.split(", ").filter_map(|e| match e {
        e if level(&e) => Some(e),
        e => e.strip_prefix("trade")?.split(' ').nth(2),
    });
    let private = events.split(", ").filter(|e| !level(e));
    (private.collect(), public.collect())
}

struct Step {
    contract: u32,
    cmd: MatchCommand,
    events: Vec<MatchEvent>,
}

async fn submit(g: Group<'_>, steps: &[Step]) {
    let check = async |step: &Step| {
        let r = g.on(step.contract, step.cmd).await;
        let rejection = match step.events[0] {
            MatchEvent::OrderRejected { reason, .. } => Some(reason),
            _ => None,
        };
        let trades = step.events.iter().filter_map(trade).count() as u32;
        let last_seq = step.events.last().unwrap().seq();
        assert_eq!(
            (r.rejection, r.trades_executed, r.last_seq),
            (rejection, trades, last_seq),
            "contract {} {:?}",
            step.contract,
            step.cmd
        );
    };
    futures::future::join_all(steps.iter().map(check)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_rule_holds_live_after_a_snapshot_and_after_a_restart() {
    let (endpoint, _service) = s3::mock().await;
    let net = Net::with(&endpoint);
    let mq = MemoryDownstream::new();
    let cases = cases();
    let contracts: BTreeMap<_, _> = (1..).zip(cases.iter().map(|case| case.1.clone())).collect();
    let mut models: BTreeMap<_, _> = contracts
        .iter()
        .map(|(&id, rules)| {
            let book = OrderBook::with_rules(id, 64, rules.clone());
            (id, (book, Placed::default()))
        })
        .collect();
    let mut run = |contract: u32, cmd: MatchCommand| {
        let (model, orders) = models.get_mut(&contract).unwrap();
        let mut events = vec![];
        model.public.events = Some(vec![]);
        model.execute(cmd, &mut events);
        orders.check(cmd, &events);
        let public = model.public.events.take().unwrap();
        let trades = public.iter().filter_map(|event| match *event {
            PublicMarketEvent::Trade {
                taker_side,
                price,
                qty,
                ..
            } => Some((taker_side, price, qty)),
            _ => None,
        });
        assert!(trades.eq(events.iter().filter_map(trade)), "{cmd:?}");
        let public: Vec<_> = public.into_iter().map(quote).collect();
        let step = Step {
            contract,
            cmd,
            events,
        };
        (step, public)
    };
    let (mut before, mut after, mut again) = (vec![], vec![], vec![]);
    for (contract, (name, _, steps)) in (1..).zip(&cases) {
        for (i, (cmd, events)) in steps.iter().enumerate() {
            let (step, public) = run(contract, *cmd);
            let (events, quotes) = split(events);
            let actual: Vec<_> = step.events.iter().copied().map(describe).collect();
            assert_eq!(actual, events, "{name}: {cmd:?}");
            assert_eq!(public, quotes, "{name}: {cmd:?}");
            let half = if i < steps.len() / 2 {
                &mut before
            } else {
                &mut after
            };
            half.push(step);
        }
        again.extend(steps.iter().map(|(cmd, _)| run(contract, *cmd).0));
    }

    let configure = |opts: &mut GroupOptions| {
        opts.contracts = contracts.clone();
        opts.snapshot_schedule = None;
    };
    let nodes = net.start(PAIR, configure, |_| mq.clone()).await;
    let [g, learner] = groups(&nodes);
    submit(g, &before).await;
    g.settle(&nodes).await;
    learner.publish_to(g, g.watermark()).await;
    submit(g, &after).await;
    g.settle(&nodes).await;
    let hash = g.hash();
    let [voter, learner] = nodes;
    stop([voter, learner]).await;

    let mut opts = net.opts(Voter);
    configure(&mut opts);
    let voter = open(1, opts, mq.clone()).await;
    let g = group(&voter);
    g.leads().await;
    assert_eq!(g.hash(), hash);
    submit(g, &again).await;
    wait_until!(g.pending() == 0);
    let mut expected = BTreeMap::<u32, Vec<MatchEvent>>::new();
    for step in before.into_iter().chain(after).chain(again) {
        expected
            .entry(step.contract)
            .or_default()
            .extend(step.events);
    }
    let expected: Vec<_> = expected.into_values().flatten().collect();
    assert_eq!(delivered(&mq), expected);
    finish([voter], &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_limits_allow_sweeps_of_more_than_a_thousand_makers() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let nodes = net.start(PAIR, plain, |_| mq.clone()).await;
    let [g, f] = groups(&nodes);
    let rules = g.state_machine.rules(1).unwrap();
    assert_eq!(
        (rules.max_fok_makers, rules.max_open_orders_per_user),
        (1000, 500)
    );
    let fill = async |base: u64| {
        let asks = (1..=1001).map(|i| {
            let ask = by_user(1 + (i - 1) / 500, gtc(base + i, Ask, i as i64, 1));
            g.check(ask, None, 0)
        });
        futures::future::join_all(asks).await;
        let full = by_user(1, order(base + 1002, Ask));
        g.check(full, Some(OpenOrderLimitExceeded), 0).await;
    };
    let take = |id, price, qty, tif| place(id, Bid, price, qty, tif);
    fill(0).await;
    for (cmd, reason) in [
        (take(5001, 1000, 1001, Fok), FokInsufficientLiquidity),
        (take(5002, 1001, 1001, Fok), MakerLimitExceeded),
    ] {
        g.check(cmd, Some(reason), 0).await;
        assert_eq!(g.active(), 1001);
    }
    g.check(take(5003, 1001, 1000, Fok), None, 1000).await;
    g.check(take(5004, 1001, 1, Fok), None, 1).await;
    fill(2000).await;
    g.check(take(5005, 1001, 1001, Gtc), None, 1001).await;
    g.settle(&nodes).await;
    assert_eq!(f.active(), 0);
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recycled_counters_isolate_returning_and_new_users_after_a_sweep() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let limit = |opts: &mut GroupOptions| {
        opts.contracts = [(1, rules(|r| r.max_open_orders_per_user = 2))].into();
    };
    let nodes = net.start(PAIR, limit, |_| mq.clone()).await;
    let [g, f] = groups(&nodes);
    let full = Some(OpenOrderLimitExceeded);
    let ask = |id, user| by_user(user, order(id, Ask));
    let owner = |i: u64| i.wrapping_mul(u64::MAX);
    for i in 0..80 {
        g.check(ask(i + 1, owner(i % 64)), None, 0).await;
    }
    let sweep = by_user(7, place(81, Bid, 100, 64, Fok));
    g.check(sweep, None, 64).await;
    for i in 0..16 {
        let (kept, returning, fresh) = (owner(i), owner(16 + i), owner(64 + i));
        let id = 100 + i * 10;
        for (cmd, rejection) in [
            (ask(id, returning), None),
            (ask(id + 1, fresh), None),
            (ask(id + 2, kept), None),
            (ask(id + 3, kept), full),
            (ask(id + 4, returning), None),
            (ask(id + 5, returning), full),
            (cancel(id + 1, fresh), None),
            (ask(id + 6, fresh), None),
            (ask(id + 7, fresh), None),
            (ask(id + 8, fresh), full),
        ] {
            g.check(cmd, rejection, 0).await;
        }
    }
    let sweep = by_user(7, place(300, Bid, 100, 96, Ioc));
    g.check(sweep, None, 96).await;
    g.settle(&nodes).await;
    assert_eq!(f.active(), 0);
    finish(nodes, &mq).await;
}
