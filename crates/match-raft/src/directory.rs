use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use match_core::ContractId;
use parking_lot::RwLock;

use crate::batcher::CommandBatcher;
use crate::config::{GroupId, MatchRaft};
use crate::state_machine::MatchStateMachine;

#[derive(Clone)]
pub(crate) struct ServedGroup {
    pub raft: MatchRaft,
    pub batcher: CommandBatcher,
    pub config_id: [u8; 32],
}

#[derive(Clone)]
pub(crate) struct ServedContract {
    pub group_id: GroupId,
    pub listed: bool,
    pub sm: MatchStateMachine,
}

pub(crate) type Contracts = Arc<RwLock<HashMap<ContractId, ServedContract>>>;

#[derive(Clone, Default)]
pub(crate) struct Directory {
    pub groups: Arc<RwLock<BTreeMap<GroupId, ServedGroup>>>,
    pub contracts: Contracts,
}
