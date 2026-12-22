use std::collections::{HashMap, HashSet};
use std::io;
use std::sync::Arc;

use openraft::error::Unreachable;
use openraft::network::RPCOption;
use parking_lot::RwLock;

use super::{GroupRouter, Rpc, RpcReply};
use crate::config::{GroupId, MatchRaft, NodeId, TypeConfig};
use crate::storage::SnapshotHub;

#[derive(Default)]
struct Links {
    groups: HashMap<(NodeId, GroupId), MatchRaft>,
    isolated: HashSet<NodeId>,
}

#[derive(Clone, Default)]
pub struct InMemoryRouter {
    links: Arc<RwLock<Links>>,
    snapshots: SnapshotHub,
}

impl InMemoryRouter {
    pub fn register(&self, node_id: NodeId, group_id: GroupId, raft: MatchRaft) {
        self.links.write().groups.insert((node_id, group_id), raft);
    }

    pub fn unregister_node(&self, node_id: NodeId) {
        let mut links = self.links.write();
        links.groups.retain(|&(id, _), _| id != node_id);
    }

    pub fn isolate_node(&self, node_id: NodeId) {
        self.links.write().isolated.insert(node_id);
    }

    pub fn heal_node(&self, node_id: NodeId) {
        self.links.write().isolated.remove(&node_id);
    }
}

impl GroupRouter for InMemoryRouter {
    async fn call(
        &self,
        from: NodeId,
        target: NodeId,
        group: GroupId,
        rpc: Rpc,
        _: RPCOption,
    ) -> Result<RpcReply, Unreachable<TypeConfig>> {
        let raft = {
            let links = self.links.read();
            if links.isolated.contains(&from) || links.isolated.contains(&target) {
                Err(format!("node isolated: from={from} target={target}"))
            } else {
                let raft = links.groups.get(&(target, group)).cloned();
                raft.ok_or_else(|| format!("target not registered: node={target} group={group}"))
            }
        };
        let reply = match raft {
            Ok(raft) => rpc.serve(&raft).await,
            Err(e) => Err(e),
        };
        reply.map_err(|e| Unreachable::new(&io::Error::other(e)))
    }

    fn snapshot_hub(&self) -> Option<&SnapshotHub> {
        Some(&self.snapshots)
    }
}
