use match_core::{RaftPayload, RaftResponse};
use openraft::BasicNode;

pub type NodeId = u64;
pub type GroupId = u32;
pub type SnapshotData = bytes::Bytes;

openraft::declare_raft_types!(
    pub TypeConfig:
        D = RaftPayload,
        R = Vec<RaftResponse>,
        NodeId = NodeId,
        Node = BasicNode,
);

pub type MatchRaft = openraft::Raft<TypeConfig, crate::state_machine::MatchStateMachine>;

pub type LogId = openraft::alias::LogIdOf<TypeConfig>;
pub type Vote = openraft::alias::VoteOf<TypeConfig>;
pub type Entry = openraft::alias::EntryOf<TypeConfig>;
pub type SnapshotMeta = openraft::alias::SnapshotMetaOf<TypeConfig>;
pub type Snapshot = openraft::alias::SnapshotOf<TypeConfig, SnapshotData>;
pub type StoredMembership = openraft::alias::StoredMembershipOf<TypeConfig>;

const CLUSTER: &str = "cluster-";

pub(crate) fn new_cluster_node() -> BasicNode {
    BasicNode::new(format!("{CLUSTER}{:032x}", rand::random::<u128>()))
}

pub(crate) fn cluster_id(members: &openraft::alias::MembershipOf<TypeConfig>) -> Option<String> {
    let mut names = members.nodes().map(|(_, node)| &node.addr);
    names.find(|name| name.starts_with(CLUSTER)).cloned()
}
