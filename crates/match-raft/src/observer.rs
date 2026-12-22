use std::sync::Arc;

use match_telemetry::{GroupMetrics, Telemetry, TraceRecord, WriteTrace, monotonic_ns};
use parking_lot::Mutex;

use crate::config::{GroupId, NodeId};

pub(crate) struct GroupObserver {
    pub node_id: NodeId,
    pub group_id: GroupId,
    pub telemetry: Arc<Telemetry>,
    pub metrics: Arc<GroupMetrics>,
    pub trace: Arc<WriteTrace>,
    pub unsent_batch: Mutex<Option<(u64, u64)>>,
}

impl GroupObserver {
    pub fn span(&self, phase: &'static str, first: u64, last: u64, start_ns: u64) -> TraceRecord {
        TraceRecord {
            node_id: self.node_id,
            group_id: self.group_id,
            phase,
            first_index: first,
            last_index: last,
            start_ns,
            end_ns: monotonic_ns(),
            ..Default::default()
        }
    }
}
