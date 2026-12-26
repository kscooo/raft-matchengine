use std::collections::BTreeSet;
use std::env::var_os;
use std::net::TcpListener;
use std::path::Path;
use std::time::Instant;

use rdkafka::mocking::MockCluster;
use tokio::process::{Child, Command};
use tonic::transport::Endpoint;

use super::kafka::consume;
use super::listing::{delist, list};
use super::orders::{Client, Desk, keep_trading, ran_once};
use super::*;

const TOPIC: &str = "events";

struct Servers {
    dir: TempDir,
    ports: Vec<[u16; 3]>,
    brokers: String,
    running: BTreeMap<usize, Child>,
}

impl Servers {
    fn new(count: usize, brokers: String) -> Self {
        let first = 20_000 + (std::process::id() % 10_000) as u16;
        let mut free = (first..).filter(|&port| TcpListener::bind(("127.0.0.1", port)).is_ok());
        Self {
            dir: tempdir().unwrap(),
            ports: (0..count)
                .map(|_| [(); 3].map(|_| free.next().unwrap()))
                .collect(),
            brokers,
            running: BTreeMap::new(),
        }
    }

    fn config(&self, id: usize) -> String {
        let [raft, orders, market_data] = self.ports[id - 1];
        let nodes = (1..)
            .zip(&self.ports)
            .map(|(id, [raft, ..])| format!("[[nodes]]\nid = {id}\naddr = \"localhost:{raft}\"\n"));
        format!(
            r#"
data_dir = "{}"
raft_addr = "127.0.0.1:{raft}"
order_addr = "127.0.0.1:{orders}"
market_data_addr = "127.0.0.1:{market_data}"

[kafka]
client = {{ "bootstrap.servers" = "{}" }}
reports = ["{TOPIC}"]
partitions = 2
check_topics = false

[[groups]]
id = 1
voters = [1, 2, 3]
market_data_learners = [4]

{}"#,
            self.dir.path().display(),
            self.brokers,
            nodes.collect::<String>()
        )
    }

    fn start(&mut self, id: usize) {
        let path = self.dir.path().join(format!("{id}.toml"));
        std::fs::write(&path, self.config(id)).unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "server::killed_servers_come_back", "--nocapture"])
            .env("MATCH_E2E_CONFIG", path)
            .env("MATCH_E2E_NODE", id.to_string())
            .kill_on_drop(true)
            .spawn();
        self.running.insert(id, child.unwrap());
    }

    async fn kill(&mut self, id: usize) {
        self.running.remove(&id).unwrap().kill().await.unwrap();
    }

    async fn dial(&self, id: usize) -> Client {
        let url = format!("http://127.0.0.1:{}", self.ports[id - 1][1]);
        let endpoint = Endpoint::from_shared(url).unwrap();
        let mut channel = None;
        wait_until!({
            channel = endpoint.connect().await.ok();
            channel.is_some()
        });
        Client::new(channel.unwrap())
    }
}

async fn serve(path: &Path) {
    let config = toml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let id = std::env::var("MATCH_E2E_NODE").unwrap().parse().unwrap();
    match_server::run(config, id).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killed_servers_come_back() {
    if let Some(path) = var_os("MATCH_E2E_CONFIG") {
        return serve(Path::new(&path)).await;
    }
    let broker = MockCluster::new(1).unwrap();
    broker.create_topic(TOPIC, 2, 1).unwrap();
    let mut servers = Servers::new(4, broker.bootstrap_servers());
    for id in [1, 4, 3, 2] {
        servers.start(id);
        sleep(Duration::from_millis(200)).await;
    }
    let client = servers.dial(4).await;
    for contract in [1, 2] {
        wait_until!(
            list(&client, contract, None, Default::default())
                .await
                .is_ok()
        );
    }
    let mut desk = Desk::open(&client).await;
    for contract in [1, 2] {
        wait_until!(desk.ask(contract, cancel(1, 1)).await.is_ok());
    }

    let mut done = BTreeSet::new();
    for id in [1, 2, 3] {
        let until = Instant::now() + Duration::from_millis(2_500);
        let faults = async {
            sleep(Duration::from_millis(500)).await;
            servers.kill(id).await;
            sleep(Duration::from_millis(1_000)).await;
            servers.start(id);
        };
        let (ran, ()) = tokio::join!(keep_trading(&client, 1, id as u64, until), faults);
        assert!(ran.len() > 200, "{}", ran.len());
        done.extend(ran);
        let mut desk = Desk::open(&servers.dial(id).await).await;
        wait_until!(desk.ask(2, cancel(1, 1)).await.is_ok());
    }
    let resting = order(1, Ask);
    assert!(matches!(desk.ask(2, resting).await, Ok((None, ..))));
    let mut ends = vec![];
    for contract in [1, 2] {
        wait_until!(delist(&client, contract).await.is_ok());
        ends.push(delist(&client, contract).await.unwrap().last_seq as usize);
    }
    let servers_url = broker.bootstrap_servers();
    let mut first = consume(&servers_url, TOPIC, 1, ends[0]).await.events;
    first.retain(|e| {
        let missing = Some(OrderNotFound);
        !matches!(e, MatchEvent::OrderRejected { reason, .. } if Some(*reason) == missing)
    });
    ran_once(first, &done);
    let second = consume(&servers_url, TOPIC, 2, ends[1]).await.events;
    let last = describe(*second.last().unwrap());
    assert_eq!(
        (second.len(), &*last),
        (ends[1], "cancel 1 1 ContractDelisted")
    );

    for (_, mut child) in std::mem::take(&mut servers.running) {
        let id = child.id().unwrap().to_string();
        let sent = Command::new("kill").arg(id).status().await.unwrap();
        assert!(sent.success());
        let status = timeout(WAIT, child.wait()).await.unwrap().unwrap();
        assert!(status.success(), "{status}");
    }
}
