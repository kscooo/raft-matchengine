use tokio::sync::oneshot;

use super::*;

#[derive(Default)]
struct Manual(Mutex<Vec<(Bytes, Option<oneshot::Sender<()>>)>>);

impl Manual {
    fn ack(&self, i: usize) {
        self.0.lock()[i].1.take().unwrap().send(()).unwrap();
    }

    fn sent(&self) -> usize {
        self.0.lock().len()
    }
}

impl DownstreamSink for Manual {
    fn open(self: Arc<Self>) -> Result<Session> {
        Ok(Box::new(move |payload| {
            let (tx, rx) = oneshot::channel();
            self.0.lock().push((payload, Some(tx)));
            Ok(Box::pin(async move { Ok(rx.await?) }))
        }))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_head_blocks_later_batches_and_retries_without_new_input() {
    let (net, mq) = (Net::new(), Mq::new());
    let nodes = net.start([Voter], plain, |_| mq.clone()).await;
    let [g] = groups(&nodes);
    let sides = [Ask, Bid, Ask, Ask];
    let cmds: Vec<_> = (1..).zip(sides).map(|(id, side)| order(id, side)).collect();
    let first = g.send(cmds[0]).await;
    g.confirm(first).await;

    mq.block(true);
    let mut last = 0;
    for &cmd in &cmds[1..] {
        last = g.send(cmd).await;
    }
    wait_until!(mq.attempts.lock().len() >= 5);
    let attempts = mq.attempts.lock().clone();
    assert!(attempts[1..].iter().all(|&i| i == attempts[1]));
    assert_eq!(g.watermark(), first);
    assert_eq!(mq.untimed(), expected(&cmds[..1]));
    mq.block(false);
    g.confirm(last).await;
    assert!(mq.attempts.lock().is_sorted());
    assert_eq!(mq.untimed(), expected(&cmds));
    assert!(stats(&nodes[0]).downstream_session_failures >= 4);
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn records_are_pipelined_merged_resent_and_confirmed_only_as_a_contiguous_prefix() {
    let (net, mq) = (Net::new(), Arc::new(Manual::default()));
    let nodes = net.start([Voter], plain, |_| mq.clone()).await;
    let [g] = groups(&nodes);
    let cmds: Vec<_> = (1..=9).map(|id| order(id, Ask)).collect();
    let mut logs = vec![g.send(cmds[0]).await, g.send(cmds[1]).await];
    sleep(Duration::from_millis(100)).await;
    assert_eq!(mq.sent(), 1);
    mq.ack(0);
    g.confirm(logs[0]).await;
    for (&cmd, n) in cmds[2..].iter().zip(3..) {
        logs.push(g.send(cmd).await);
        wait_until!(mq.sent() == n.min(6));
    }
    mq.ack(3);
    mq.ack(2);
    sleep(Duration::from_millis(100)).await;
    assert_eq!((g.watermark(), mq.sent()), (logs[0], 6));
    mq.ack(1);
    g.confirm(logs[3]).await;
    wait_until!(mq.sent() == 7);
    let payloads = || Vec::from_iter(mq.0.lock().iter().map(|sent| sent.0.clone()));
    let sent = payloads();
    let batches = sent.iter().map(|sent| EventBatch::decode(sent).unwrap());
    let batches: Vec<_> = batches.collect();
    let merged = (batches[6].first_log_index, batches[6].last_log_index);
    assert_eq!(merged, (logs[6], logs[8]));
    let events = batches.into_iter().flat_map(|batch| batch.events);
    assert_eq!(untimed(events.collect()), expected(&cmds));
    (5..7).for_each(|i| mq.ack(i));
    mq.0.lock()[4].1 = None;
    wait_until!(mq.sent() == 8);
    sleep(Duration::from_millis(100)).await;
    assert_eq!((g.watermark(), mq.sent()), (logs[3], 8));
    mq.ack(7);
    wait_until!(mq.sent() == 10);
    assert_eq!(payloads()[7..], sent[4..]);
    (8..10).for_each(|i| mq.ack(i));
    g.confirm(logs[8]).await;
    assert_eq!(g.pending(), 0);
    stop(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mq_outage_rejects_new_orders_but_keeps_cancels_running_until_the_hard_limit() {
    const EVENT: u64 = size_of::<MatchEvent>() as u64;
    let (net, mq) = (Net::new(), Mq::new());
    let tight = |opts: &mut GroupOptions| {
        opts.relay_config.order_reject_bytes = 2 * EVENT;
        opts.relay_config.apply_stall_bytes = 10 * EVENT;
    };
    let nodes = net.start([Voter], tight, |_| mq.clone()).await;
    let [g] = groups(&nodes);
    let first = g.send(order(1, Ask)).await;
    g.confirm(first).await;
    mq.block(true);
    let mut cmds: Vec<_> = (1..=3).map(|id| order(id, Ask)).collect();
    g.send(cmds[1]).await;
    g.send(cmds[2]).await;
    for refused in [order(4, Bid), amend(1, 1, 100, 1)] {
        assert_eq!(g.try_on(1, refused).await, Err(Failure::DownstreamLagging));
    }
    g.send(cancel(1, 1)).await;
    assert_eq!((g.active(), g.watermark()), (2, first));

    let batcher = g.batcher.clone();
    let repeated = tokio::spawn(async move {
        for _ in 0..20 {
            batcher.submit(1, cancel(1, 1)).await.unwrap();
        }
    });
    let backlog = || stats(&nodes[0]).downstream_backlog_bytes;
    wait_until!(backlog() >= 10 * EVENT);
    sleep(Duration::from_millis(200)).await;
    assert!(!repeated.is_finished());
    mq.block(false);
    timeout(WAIT, repeated).await.unwrap().unwrap();
    wait_until!(backlog() == 0);
    cmds.extend([cancel(1, 1); 21]);
    cmds.push(order(4, Bid));
    let last = g.send(order(4, Bid)).await;
    g.confirm(last).await;
    assert_eq!(mq.untimed(), expected(&cmds));
    assert_eq!(failed(&nodes[0], Failure::DownstreamLagging), 2);
    finish(nodes, &mq).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_orders_expire_unexecuted_while_cancels_and_recent_orders_run() {
    let (net, mq) = (Net::new(), Mq::new());
    let hasty = |opts: &mut GroupOptions| {
        opts.batcher_config.max_queue_wait = Duration::from_secs(1);
    };
    let nodes = net.start([Voter; 2], hasty, |_| mq.clone()).await;
    let [g, follower] = groups(&nodes);
    follower.elect(false);
    g.leads().await;
    for id in 1..=3 {
        g.send(order(id, Ask)).await;
    }
    let written = stats(&nodes[0]).batch_size.count;
    net.isolate(2);
    let send = |cmd| {
        let batcher = g.batcher.clone();
        tokio::spawn(async move { batcher.submit(1, cmd).await })
    };
    let stalled = send(order(4, Ask));
    wait_until!(stats(&nodes[0]).batch_size.count == written + 1);
    let expired = [
        place(5, Bid, 100, 1, Ioc),
        market(6, Bid, 1, 0, None),
        amend(2, 2, 100, 5),
    ];
    let expired = expired.map(send);
    let canceled = send(cancel(1, 1));
    sleep(Duration::from_millis(1_200)).await;
    let recent = send(gtc(7, Ask, 200, 1));
    wait_until!(stats(&nodes[0]).commands_submitted == 9);
    net.heal(2);
    for reply in expired {
        assert_eq!(reply.await.unwrap(), Err(Failure::QueueTimeout));
    }
    for reply in [stalled, canceled, recent] {
        assert_eq!(reply.await.unwrap().unwrap().reject_reason, None);
    }
    assert_eq!(g.active(), 4);
    assert_eq!(failed(&nodes[0], Failure::QueueTimeout), 3);
    g.settle(&nodes).await;
    assert!(mq.only("trade").is_empty() && mq.only("reject").is_empty());
    finish(nodes, &mq).await;
}
