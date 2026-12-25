use super::*;

const SECOND: u64 = 1_000_000_000;

#[tokio::test]
async fn orders_too_far_ahead_are_refused_before_enqueue_but_replayed_from_the_wal() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let [n] = net.start([Voter], plain, |_| mq.clone()).await;
    let g = group(&n);
    let refuse = async |g: Group<'_>, cmd| {
        let reply = g.try_on(1, cmd).await;
        assert!(matches!(reply, Err(BatcherError::FutureTimestamp)));
    };
    let (hash, now) = (g.hash(), unix_ns());
    let early = at(now + 90 * SECOND, order(3, Ask));
    for cmd in [
        at(now + 7 * SECOND, order(1, Ask)),
        at(u64::MAX, market(2, Bid, 1, 0, None)),
        early,
    ] {
        refuse(g, cmd).await;
    }
    let seen = stats(&n);
    let counts = (seen.future_timestamp_rejected, seen.commands_submitted);
    assert_eq!((counts, seen.batch_size.count), ((3, 0), 0));
    assert_eq!((g.hash(), mq.unique_event_count()), (hash, 0));
    let now = unix_ns();
    g.send(at(now + 5 * SECOND, order(1, Ask))).await;
    g.send(at(now, order(2, Ask))).await;

    let replies = write_batch(&n, 1, unix_ns(), vec![early]).await;
    assert_eq!((replies.len(), replies[0].rejection), (1, None));
    g.confirm(replies[0].applied_log_index).await;
    let hash = g.hash();
    n.shutdown().await;

    let n = open(1, net.opts(Voter), mq.clone()).await;
    let g = group(&n);
    g.leads().await;
    refuse(g, early).await;
    assert_eq!(stats(&n).commands_submitted, 0);
    assert_eq!((g.hash(), g.depth(1).1), (hash, vec![(100, 3)]));
    assert_eq!(trail(&mq), ["accept 1 1", "accept 2 1", "accept 3 1"]);
    finish([n], &mq).await;
}
