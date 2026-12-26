mod kafka;

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use futures::future::{join_all, pending};
use match_raft::{
    DownstreamSink, GroupId, GroupOptions, GrpcRouter, MultiRaftNode, NodeId, NodeRole,
    RelayConfig, S3Snapshots,
};
use serde::Deserialize;
use tokio::signal::unix::{SignalKind, signal};
use tokio::time::sleep;

pub use kafka::{Kafka, KafkaDownstream};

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
pub struct S3 {
    pub bucket: String,
    pub prefix: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Group {
    pub id: GroupId,
    pub contract_range: [u32; 2],
    pub voters: BTreeSet<NodeId>,
    #[serde(default)]
    pub snapshot_learners: BTreeSet<NodeId>,
    #[serde(default)]
    pub market_data_learners: BTreeSet<NodeId>,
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

fn check_ranges(groups: &[Group]) -> Result<()> {
    let ranges = groups.iter().map(|group| (group.contract_range, group.id));
    let mut ranges: Vec<_> = ranges.collect();
    ranges.sort();
    for ([first, last], id) in &ranges {
        ensure!(first <= last, "the contract range of group {id} is empty");
    }
    for pair in ranges.windows(2) {
        let (([_, last], a), ([first, _], b)) = (pair[0], pair[1]);
        ensure!(last < first, "groups {a} and {b} share contracts");
    }
    Ok(())
}

async fn terminated() -> Result<()> {
    let mut term = signal(SignalKind::terminate())?;
    tokio::select! {
        _ = term.recv() => Ok(()),
        interrupted = tokio::signal::ctrl_c() => Ok(interrupted?),
    }
}

pub async fn run(config: Config, node_id: NodeId) -> Result<()> {
    check_ranges(&config.groups)?;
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
    let mut kafka: Option<Arc<dyn DownstreamSink>> = None;
    if hosted.iter().any(|group| group.voters.contains(&node_id)) {
        let limit = RelayConfig::default().max_record_bytes;
        kafka = Some(KafkaDownstream::connect(config.kafka, limit).await?);
    }
    for group in &hosted {
        let role = group.role(node_id).expect("hosted group");
        let mut opts = GroupOptions::new(group.id, role, &config.data_dir);
        let [first, last] = group.contract_range;
        opts.contract_range = first..=last;
        opts.s3_snapshots = s3.clone();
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
