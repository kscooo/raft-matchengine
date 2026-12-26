use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::ops::RangeInclusive;
use std::sync::Arc;

use match_api::Executed;
use match_core::{ContractId, ContractRules, MatchCommand};
use openraft::BasicNode;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use crate::batcher::CommandBatcher;
use crate::state_machine::MatchStateMachine;

pub type NodeId = u64;
pub type GroupId = u32;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RaftPayload {
    Batch {
        contract_id: ContractId,
        timestamp_ns: u64,
        commands: Vec<MatchCommand>,
    },
    AdvanceWatermark {
        confirmed_log_index: u64,
    },
    List {
        contract_id: ContractId,
        rules: ContractRules,
    },
    Delist {
        contract_id: ContractId,
        timestamp_ns: u64,
    },
}

impl fmt::Display for RaftPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Batch {
                contract_id,
                commands,
                ..
            } => write!(f, "batch of {} for {contract_id}", commands.len()),
            _ => write!(f, "{self:?}"),
        }
    }
}

openraft::declare_raft_types!(
    pub TypeConfig:
        D = RaftPayload,
        R = Vec<Executed>,
        NodeId = NodeId,
        Node = BasicNode,
);

pub type MatchRaft = openraft::Raft<TypeConfig, MatchStateMachine>;

pub type LogId = openraft::alias::LogIdOf<TypeConfig>;
pub type Vote = openraft::alias::VoteOf<TypeConfig>;
pub type Entry = openraft::alias::EntryOf<TypeConfig>;
pub type SnapshotData = bytes::Bytes;
pub type SnapshotMeta = openraft::alias::SnapshotMetaOf<TypeConfig>;
pub type Snapshot = openraft::alias::SnapshotOf<TypeConfig, SnapshotData>;
pub type StoredMembership = openraft::alias::StoredMembershipOf<TypeConfig>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeRole {
    Voter,
    SnapshotLearner,
    MarketDataLearner,
}

#[derive(Clone)]
pub(crate) struct ServedGroup {
    pub raft: MatchRaft,
    pub batcher: CommandBatcher,
    pub identity: (NodeId, NodeRole),
    pub contract_range: RangeInclusive<ContractId>,
}

#[derive(Clone)]
pub(crate) struct ServedContract {
    pub listed: bool,
    pub sm: MatchStateMachine,
}

pub(crate) type Contracts = Arc<RwLock<HashMap<ContractId, ServedContract>>>;

#[derive(Clone, Default)]
pub(crate) struct Directory {
    pub groups: Arc<RwLock<BTreeMap<GroupId, ServedGroup>>>,
    pub contracts: Contracts,
}

const CLUSTER: &str = "cluster-";

pub(crate) fn new_cluster_node() -> BasicNode {
    BasicNode::new(format!("{CLUSTER}{:032x}", rand::random::<u128>()))
}

pub(crate) fn cluster_id(members: &openraft::alias::MembershipOf<TypeConfig>) -> Option<String> {
    let mut names = members.nodes().map(|(_, node)| &node.addr);
    names.find(|name| name.starts_with(CLUSTER)).cloned()
}
