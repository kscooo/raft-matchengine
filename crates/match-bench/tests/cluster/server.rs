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
    s3: u16,
    running: BTreeMap<usize, Child>,
}

impl Servers {
    fn config(&self, id: usize) -> String {
        let [raft, orders, market_data] = self.ports[id - 1];
        let nodes = (1..).zip(&self.ports);
        let nodes =
            nodes.map(|(id, [raft, ..])| format!("{{ id = {id}, addr = \"localhost:{raft}\" }}"));
        format!(
            r#"
data_dir = "{}"
raft_addr = "127.0.0.1:{raft}"
order_addr = "127.0.0.1:{orders}"
market_data_addr = "127.0.0.1:{market_data}"
nodes = [{}]

[kafka]
client = {{ "bootstrap.servers" = "{}" }}
topic = "{TOPIC}"
check_topic = false

[s3]
bucket = "matching-e2e"
prefix = "test-cluster"

[[groups]]
id = 1
contract_range = [1, 999]
voters = [1, 2, 3]
market_data_learners = [4]
snapshot_learners = [5]
"#,
            self.dir.path().display(),
            nodes.collect::<Vec<_>>().join(", "),
            self.brokers,
        )
    }

    fn start(&mut self, id: usize) {
        let path = self.dir.path().join(format!("{id}.toml"));
        std::fs::write(&path, self.config(id)).unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "server::killed_servers_come_back", "--nocapture"])
            .env("MATCH_E2E_CONFIG", path)
            .env("MATCH_E2E_NODE", id.to_string())
            .env("AWS_ENDPOINT", format!("http://127.0.0.1:{}", self.s3))
            .envs([("AWS_ALLOW_HTTP", "true"), ("AWS_REGION", "us-east-1")])
            .envs([
                ("AWS_ACCESS_KEY_ID", "test"),
                ("AWS_SECRET_ACCESS_KEY", "test"),
            ])
            .kill_on_drop(true)
            .spawn();
        self.running.insert(id, child.unwrap());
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
    broker.create_topic(TOPIC, 1, 1).unwrap();
    let (endpoint, service) = s3::mock().await;
    let first = 20_000 + (std::process::id() % 10_000) as u16;
    let mut free = (first..).filter(|&port| TcpListener::bind(("127.0.0.1", port)).is_ok());
    let mut servers = Servers {
        dir: tempdir().unwrap(),
        ports: vec![[0; 3]; 5],
        brokers: broker.bootstrap_servers(),
        s3: endpoint.port,
        running: BTreeMap::new(),
    };
    for ports in &mut servers.ports {
        *ports = ports.map(|_| free.next().unwrap());
    }
    for (id, range, refusal) in [
        (1, "[1000, 2000]", "duplicate group 1"),
        (2, "[999, 1000]", "groups 1 and 2 share contracts"),
        (2, "[0, 1000]", "groups 2 and 1 share contracts"),
        (2, "[2000, 1000]", "the contract range of group 2 is empty"),
    ] {
        let other = format!("[[groups]]\nid = {id}\ncontract_range = {range}\nvoters = [4]");
        let config = toml::from_str(&(servers.config(1) + &other)).unwrap();
        let error = match_server::run(config, 1).await.unwrap_err();
        assert_eq!(error.to_string(), refusal);
    }
    for id in [1, 5, 4, 3, 2] {
        servers.start(id);
        sleep(Duration::from_millis(200)).await;
    }
    let client = servers.dial(4).await;
    let mut desk = Desk::open(&client).await;
    for contract in [1, 2] {
        wait_until!(list(&client, contract, Default::default()).await.is_ok());
        wait_until!(desk.ask(contract, cancel(1, 1)).await.is_ok());
    }

    let mut done = BTreeSet::new();
    for id in [5, 1, 2, 3] {
        let until = Instant::now() + Duration::from_millis(2_500);
        let faults = async {
            sleep(Duration::from_millis(500)).await;
            servers.running.remove(&id).unwrap().kill().await.unwrap();
            sleep(Duration::from_millis(1_000)).await;
            servers.start(id);
        };
        let (ran, ()) = tokio::join!(keep_trading(&client, 1, id as u64, until), faults);
        assert!(ran.len() > 200, "{}", ran.len());
        done.extend(ran);
        let mut desk = Desk::open(&servers.dial(id).await).await;
        wait_until!(desk.ask(2, cancel(1, 1)).await.is_ok());
    }
    wait_until!(service.lock().published > 0 && service.lock().downloads >= 3);
    assert!(matches!(desk.ask(2, order(1, Ask)).await, Ok((None, ..))));
    let mut ends = [0; 2];
    for (contract, end) in (1..).zip(&mut ends) {
        wait_until!(delist(&client, contract).await.is_ok());
        *end = delist(&client, contract).await.unwrap().last_seq as usize;
    }
    let mut events = [vec![], vec![]];
    wait_until!({
        let seen = consume(&servers.brokers, TOPIC).await.mq;
        events = [1, 2].map(|contract| seen.of(contract));
        [0, 1].map(|i| events[i].len()) == ends
    });
    let [first, second] = events;
    ran_once(first, &done);
    assert_eq!(
        describe(second.last().unwrap()),
        "cancel 1 1 ContractDelisted"
    );

    for (_, mut child) in std::mem::take(&mut servers.running) {
        let id = child.id().unwrap().to_string();
        let sent = Command::new("kill").arg(id).status().await.unwrap();
        assert!(sent.success());
        let status = timeout(WAIT, child.wait()).await.unwrap().unwrap();
        assert!(status.success(), "{status}");
    }
}
