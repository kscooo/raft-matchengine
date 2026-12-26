use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use futures::future::{join_all, pending};
use match_kafka::{KafkaDownstream, Topics};
use match_raft::{
    DownstreamSink, GroupId, GroupOptions, GrpcRouter, MultiRaftNode, NodeId, NodeRole, S3Snapshots,
};
use rdkafka::ClientConfig;
use serde::Deserialize;
use tokio::signal::unix::{SignalKind, signal};
use tokio::time::sleep;

const RETRY: Duration = Duration::from_secs(1);

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub data_dir: PathBuf,
    pub raft_addr: SocketAddr,
    pub order_addr: SocketAddr,
    pub market_data_addr: SocketAddr,
    pub kafka: Kafka,
    pub s3: Option<S3>,
    pub nodes: Vec<Node>,
    pub groups: Vec<Group>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub id: NodeId,
    pub addr: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Kafka {
    pub client: BTreeMap<String, String>,
    pub reports: Vec<String>,
    pub trades: Option<String>,
    pub partitions: u32,
    #[serde(default = "enabled")]
    pub check_topics: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3 {
    pub bucket: String,
    pub prefix: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Group {
    pub id: GroupId,
    pub voters: BTreeSet<NodeId>,
    #[serde(default)]
    pub snapshot_learners: BTreeSet<NodeId>,
    #[serde(default)]
    pub market_data_learners: BTreeSet<NodeId>,
}

fn enabled() -> bool {
    true
}

impl Group {
    fn role(&self, node_id: NodeId) -> Option<NodeRole> {
        let roles = [
            (&self.voters, NodeRole::Voter),
            (&self.snapshot_learners, NodeRole::SnapshotLearner),
            (&self.market_data_learners, NodeRole::MarketDataLearner),
        ];
        let mut roles = roles.into_iter();
        roles.find_map(|(nodes, role)| nodes.contains(&node_id).then_some(role))
    }

    async fn form(&self, node: &MultiRaftNode) {
        while let Err(error) = self.try_form(node).await {
            let error = format!("{error:#}");
            tracing::info!(group_id = self.id, error, "group is not complete, retrying");
            sleep(RETRY).await;
        }
        tracing::info!(group_id = self.id, "group is complete");
    }

    async fn try_form(&self, node: &MultiRaftNode) -> Result<()> {
        let raft = &node
            .group(self.id)
            .context("group is not hosted here")?
            .raft;
        if self.voters.first() == Some(&node.node_id) && !raft.is_initialized().await? {
            let voters = self.voters.clone();
            node.bootstrap_group(self.id, voters, [].into()).await?;
        }
        let learners = &self.snapshot_learners | &self.market_data_learners;
        node.add_learners(self.id, learners).await
    }
}

impl Kafka {
    async fn connect(self, max_record_bytes: usize) -> Result<Arc<dyn DownstreamSink>> {
        let mut client = ClientConfig::new();
        for (key, value) in self.client {
            client.set(key, value);
        }
        let topics = Topics {
            reports: self.reports,
            trades: self.trades,
        };
        let kafka = KafkaDownstream::new(client, topics, self.partitions)?;
        if self.check_topics {
            kafka.check_topics(max_record_bytes).await?;
        }
        Ok(kafka)
    }
}

async fn terminated() -> Result<()> {
    let mut term = signal(SignalKind::terminate())?;
    tokio::select! {
        _ = term.recv() => Ok(()),
        interrupted = tokio::signal::ctrl_c() => Ok(interrupted?),
    }
}

pub async fn run(config: Config, node_id: NodeId) -> Result<()> {
    let known = config.nodes.iter().any(|node| node.id == node_id);
    ensure!(known, "node {node_id} is not in the config");
    let router = GrpcRouter::default();
    for node in config.nodes {
        router.add_peer(node.id, node.addr);
    }
    let s3 = config
        .s3
        .map(|s3| S3Snapshots::from_env(&s3.bucket, &s3.prefix));
    let s3 = s3.transpose()?;
    let mut hosted = config.groups;
    hosted.retain(|group| group.role(node_id).is_some());
    ensure!(!hosted.is_empty(), "node {node_id} hosts no group");

    let mut node = MultiRaftNode::new(node_id, router);
    let mut settings = Some(config.kafka);
    let mut kafka = None;
    for group in &hosted {
        let role = group.role(node_id).expect("hosted group");
        let mut opts = GroupOptions::new(group.id, BTreeMap::new(), role, &config.data_dir);
        opts.s3_snapshots = s3.clone();
        if role == NodeRole::Voter
            && let Some(settings) = settings.take()
        {
            let connected = settings.connect(opts.relay_config.max_record_bytes);
            kafka = Some(connected.await?);
        }
        node.add_contract_group(opts, kafka.clone()).await?;
    }
    let (raft, _) = node.serve(config.raft_addr).await?;
    let (orders, _) = node.serve_orders(config.order_addr).await?;
    let (market_data, _) = node.serve_market_data(config.market_data_addr).await?;
    tracing::info!(node_id, %raft, %orders, %market_data, "serving");
    let formed = async {
        let voting = hosted.iter().filter(|g| g.voters.contains(&node_id));
        join_all(voting.map(|group| group.form(&node))).await;
        pending().await
    };
    tokio::select! {
        result = terminated() => result?,
        () = formed => {}
    }
    tracing::info!(node_id, "stopping");
    node.shutdown().await;
    Ok(())
}
