use std::io::Cursor;

use match_core::{RaftPayload, RaftResponse};
use openraft::BasicNode;
use openraft::raft::{AppendError, AppendResult, ConflictHint};
use serde::{Deserialize, Serialize};

pub type NodeId = u64;
pub type GroupId = u32;
pub type SnapshotData = Cursor<bytes::Bytes>;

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

pub(crate) fn learners(membership: &StoredMembership) -> impl Iterator<Item = NodeId> + '_ {
    membership.membership().non_write_voter_ids()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AppendReply {
    Accepted(Option<LogId>),
    Conflict {
        log_id: LogId,
        hint: Option<Vec<LogId>>,
    },
    HigherVote(Vote),
}

impl From<AppendResult<TypeConfig>> for AppendReply {
    fn from(result: AppendResult<TypeConfig>) -> Self {
        match result {
            Ok(log_id) => Self::Accepted(log_id),
            Err(AppendError::Conflict { log_id, hint }) => {
                let hint = hint.map(|h| h.log_ids);
                Self::Conflict { log_id, hint }
            }
            Err(AppendError::HigherVote(vote)) => Self::HigherVote(vote),
        }
    }
}

impl From<AppendReply> for AppendResult<TypeConfig> {
    fn from(reply: AppendReply) -> Self {
        match reply {
            AppendReply::Accepted(log_id) => Ok(log_id),
            AppendReply::Conflict { log_id, hint } => {
                let hint = hint.map(ConflictHint::new);
                Err(AppendError::Conflict { log_id, hint })
            }
            AppendReply::HigherVote(vote) => Err(AppendError::HigherVote(vote)),
        }
    }
}
