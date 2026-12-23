use super::*;
use match_raft::network::{Lane, PeerInfo, Rpc};

const SECOND: u64 = 1_000_000_000;

fn too_early(reply: Result<RaftResponse, BatcherError>) -> bool {
    matches!(reply, Err(BatcherError::FutureTimestamp))
}

#[tokio::test]
async fn orders_too_far_in_the_future_are_rejected_before_enqueue() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let nodes = net.start([Voter], plain, |_| mq.clone()).await;
    let [g] = groups(&nodes);
    let (hash, now) = (g.hash(), unix_ns());
    for cmd in [
        at(now + 7 * SECOND, order(1, Ask)),
        at(now + 90 * SECOND, market(2, Bid, 1, 0, None)),
        at(u64::MAX, market(2, Bid, 1, 0, None)),
    ] {
        assert!(too_early(g.try_on(1, cmd).await));
    }
    let seen = stats(&nodes[0]);
    let counts = (seen.future_timestamp_rejected, seen.commands_submitted);
    assert_eq!((counts, seen.batch_size.count), ((3, 0), 0));
    assert_eq!((g.hash(), mq.unique_event_count()), (hash, 0));
    let now = unix_ns();
    g.send(at(now + 5 * SECOND, order(1, Ask))).await;
    let last = g.send(at(now, order(2, Ask))).await;
    g.confirm(last).await;
    assert_eq!(g.active(), 2);
    finish(nodes, &mq).await;
}

#[tokio::test]
async fn wal_replay_preserves_an_order_even_when_the_same_retry_is_too_far_ahead() {
    let (net, mq) = (Net::new(), MemoryDownstream::new());
    let [n] = net.start([Voter], plain, |_| mq.clone()).await;
    let g = group(&n);
    let early = at(unix_ns() + 90 * SECOND, order(1, Ask));
    assert!(too_early(g.try_on(1, early).await));
    let info = n.router.call(1, Lane::Replication, 1, Rpc::PeerInfo, WAIT);
    let (_, _, config_id): PeerInfo = info.await.unwrap();
    let batch = RaftPayload::Batch {
        contract_id: 1,
        config_id,
        batch_id: 0,
        commands: vec![early],
    };
    let committed = g.raft.client_write(batch).await.unwrap();
    assert_eq!(committed.response().len(), 1);
    assert_eq!(committed.response()[0].rejection, None);
    g.confirm(committed.log_id.index).await;
    let hash = g.hash();
    n.shutdown().await;

    let n = open(1, net.opts(Voter), mq.clone()).await;
    let g = group(&n);
    g.leads().await;
    assert!(too_early(g.try_on(1, early).await));
    assert_eq!(stats(&n).commands_submitted, 0);
    assert_eq!((g.hash(), g.depth(1).1), (hash, vec![(100, 1)]));
    assert_eq!(trail(&mq), ["accept 1 1", "Ask 100 1/1"]);
    finish([n], &mq).await;
}
