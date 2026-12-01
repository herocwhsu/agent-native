use std::time::Duration;

use agent_core::AgentError;
use chrono::{DateTime, Utc};

use crate::error::StateError;
use crate::types::{
    NodeExecutionRecord, WorkflowCheckpoint, WorkflowRunId, WorkflowRunRecord, WorkflowStatus,
};

#[async_trait::async_trait]
pub trait StateStore: Send + Sync {
    async fn create_run(
        &self,
        run: WorkflowRunRecord,
        initial_nodes: Vec<NodeExecutionRecord>,
        initial_context: serde_json::Value,
    ) -> Result<(), StateError>;

    async fn get_run(&self, run_id: &WorkflowRunId) -> Result<WorkflowRunRecord, StateError>;

    async fn acquire_run_lease(
        &self,
        run_id: &WorkflowRunId,
        worker_id: &str,
        lease_ttl: Duration,
    ) -> Result<(), StateError>;

    async fn release_run_lease(
        &self,
        run_id: &WorkflowRunId,
        worker_id: &str,
    ) -> Result<(), StateError>;

    async fn update_run_status(
        &self,
        run_id: &WorkflowRunId,
        status: WorkflowStatus,
        error: Option<AgentError>,
    ) -> Result<(), StateError>;

    async fn upsert_node_execution(&self, record: NodeExecutionRecord) -> Result<(), StateError>;

    async fn list_node_executions(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<Vec<NodeExecutionRecord>, StateError>;

    async fn save_context_snapshot(
        &self,
        run_id: &WorkflowRunId,
        snapshot: serde_json::Value,
    ) -> Result<(), StateError>;

    async fn load_checkpoint(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<WorkflowCheckpoint, StateError>;

    async fn list_orphaned_running_nodes(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<Vec<NodeExecutionRecord>, StateError>;

    async fn list_stale_runs(
        &self,
        older_than: DateTime<Utc>,
    ) -> Result<Vec<WorkflowRunRecord>, StateError>;
}

pub(crate) fn validate_initial_nodes(
    run_id: &WorkflowRunId,
    initial_nodes: &[NodeExecutionRecord],
) -> Result<(), StateError> {
    let mut seen = std::collections::HashSet::with_capacity(initial_nodes.len());
    for node in initial_nodes {
        if &node.run_id != run_id {
            return Err(StateError::Conflict(format!(
                "node {} run_id {} does not match workflow run {}",
                node.node_id, node.run_id, run_id
            )));
        }
        if !seen.insert(&node.node_id) {
            return Err(StateError::AlreadyExists(format!(
                "duplicate initial node {} for workflow run {}",
                node.node_id, run_id
            )));
        }
    }
    Ok(())
}

pub(crate) fn is_fenced_out(
    existing: &NodeExecutionRecord,
    incoming: &NodeExecutionRecord,
) -> bool {
    existing.attempt > incoming.attempt
        || (existing.attempt == incoming.attempt
            && existing.attempt > 0
            && existing.execution_id != incoming.execution_id)
}
