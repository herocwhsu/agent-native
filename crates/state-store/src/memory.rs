use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

use agent_core::AgentError;
use chrono::{DateTime, Duration as ChronoDuration, Utc};

use crate::error::StateError;
use crate::store::{is_fenced_out, validate_initial_nodes, StateStore};
use crate::types::{
    NodeExecutionRecord, NodeId, NodeStatus, WorkflowCheckpoint, WorkflowRunId, WorkflowRunRecord,
    WorkflowStatus,
};

#[derive(Debug, Default)]
struct InMemoryState {
    runs: HashMap<WorkflowRunId, WorkflowRunRecord>,
    nodes: HashMap<WorkflowRunId, BTreeMap<NodeId, NodeExecutionRecord>>,
    contexts: HashMap<WorkflowRunId, serde_json::Value>,
}

#[derive(Clone, Debug, Default)]
pub struct InMemoryStateStore {
    inner: Arc<RwLock<InMemoryState>>,
}

impl InMemoryStateStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn read_state(&self) -> RwLockReadGuard<'_, InMemoryState> {
        self.inner.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write_state(&self) -> RwLockWriteGuard<'_, InMemoryState> {
        self.inner.write().unwrap_or_else(|e| e.into_inner())
    }
}

#[async_trait::async_trait]
impl StateStore for InMemoryStateStore {
    async fn create_run(
        &self,
        run: WorkflowRunRecord,
        initial_nodes: Vec<NodeExecutionRecord>,
        initial_context: serde_json::Value,
    ) -> Result<(), StateError> {
        validate_initial_nodes(&run.run_id, &initial_nodes)?;

        let mut state = self.write_state();
        if state.runs.contains_key(&run.run_id) {
            return Err(StateError::AlreadyExists(format!(
                "workflow run {} already exists",
                run.run_id
            )));
        }

        let run_id = run.run_id.clone();
        let node_map: BTreeMap<NodeId, NodeExecutionRecord> = initial_nodes
            .into_iter()
            .map(|n| (n.node_id.clone(), n))
            .collect();

        state.runs.insert(run_id.clone(), run);
        state.nodes.insert(run_id.clone(), node_map);
        state.contexts.insert(run_id, initial_context);
        Ok(())
    }

    async fn get_run(&self, run_id: &WorkflowRunId) -> Result<WorkflowRunRecord, StateError> {
        let state = self.read_state();
        state
            .runs
            .get(run_id)
            .cloned()
            .ok_or_else(|| StateError::NotFound(format!("workflow run {run_id} not found")))
    }

    async fn acquire_run_lease(
        &self,
        run_id: &WorkflowRunId,
        worker_id: &str,
        lease_ttl: Duration,
    ) -> Result<(), StateError> {
        let ttl = ChronoDuration::from_std(lease_ttl)
            .map_err(|e| StateError::Storage(format!("invalid lease_ttl: {e}")))?;
        let now = Utc::now();

        let mut state = self.write_state();
        let run = state
            .runs
            .get_mut(run_id)
            .ok_or_else(|| StateError::NotFound(format!("workflow run {run_id} not found")))?;

        let can_acquire = run.lease_owner.is_none()
            || run.lease_owner.as_deref() == Some(worker_id)
            || run.lease_expires_at.is_some_and(|exp| exp <= now);

        if !can_acquire {
            return Err(StateError::Conflict(format!(
                "workflow run {run_id} lease held by {}",
                run.lease_owner.as_deref().unwrap_or("unknown")
            )));
        }

        run.lease_owner = Some(worker_id.to_owned());
        run.lease_expires_at = Some(now + ttl);
        run.updated_at = now;
        Ok(())
    }

    async fn release_run_lease(
        &self,
        run_id: &WorkflowRunId,
        worker_id: &str,
    ) -> Result<(), StateError> {
        let mut state = self.write_state();
        let run = state
            .runs
            .get_mut(run_id)
            .ok_or_else(|| StateError::NotFound(format!("workflow run {run_id} not found")))?;

        if run.lease_owner.as_deref() == Some(worker_id) {
            run.lease_owner = None;
            run.lease_expires_at = None;
            run.updated_at = Utc::now();
        }
        Ok(())
    }

    async fn update_run_status(
        &self,
        run_id: &WorkflowRunId,
        status: WorkflowStatus,
        error: Option<AgentError>,
    ) -> Result<(), StateError> {
        let mut state = self.write_state();
        let run = state
            .runs
            .get_mut(run_id)
            .ok_or_else(|| StateError::NotFound(format!("workflow run {run_id} not found")))?;

        run.status = status;
        run.error = error;
        run.updated_at = Utc::now();
        Ok(())
    }

    async fn upsert_node_execution(&self, record: NodeExecutionRecord) -> Result<(), StateError> {
        let mut state = self.write_state();
        if !state.runs.contains_key(&record.run_id) {
            return Err(StateError::NotFound(format!(
                "workflow run {} not found",
                record.run_id
            )));
        }

        let node_map = state.nodes.entry(record.run_id.clone()).or_default();
        if let Some(existing) = node_map.get(&record.node_id) {
            if is_fenced_out(existing, &record) {
                return Err(StateError::Conflict(format!(
                    "stale update for node {} on run {}: existing attempt {} ({}), incoming attempt {} ({})",
                    record.node_id,
                    record.run_id,
                    existing.attempt,
                    existing.execution_id,
                    record.attempt,
                    record.execution_id
                )));
            }
        }

        node_map.insert(record.node_id.clone(), record);
        Ok(())
    }

    async fn list_node_executions(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<Vec<NodeExecutionRecord>, StateError> {
        let state = self.read_state();
        if !state.runs.contains_key(run_id) {
            return Err(StateError::NotFound(format!(
                "workflow run {run_id} not found"
            )));
        }

        Ok(state
            .nodes
            .get(run_id)
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default())
    }

    async fn save_context_snapshot(
        &self,
        run_id: &WorkflowRunId,
        snapshot: serde_json::Value,
    ) -> Result<(), StateError> {
        let mut state = self.write_state();
        if !state.runs.contains_key(run_id) {
            return Err(StateError::NotFound(format!(
                "workflow run {run_id} not found"
            )));
        }

        state.contexts.insert(run_id.clone(), snapshot);
        Ok(())
    }

    async fn load_checkpoint(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<WorkflowCheckpoint, StateError> {
        let state = self.read_state();
        let run = state
            .runs
            .get(run_id)
            .cloned()
            .ok_or_else(|| StateError::NotFound(format!("workflow run {run_id} not found")))?;
        let nodes = state.nodes.get(run_id).cloned().unwrap_or_default();
        let context_snapshot = state
            .contexts
            .get(run_id)
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}));

        Ok(WorkflowCheckpoint {
            run,
            nodes,
            context_snapshot,
        })
    }

    async fn list_orphaned_running_nodes(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<Vec<NodeExecutionRecord>, StateError> {
        let state = self.read_state();
        if !state.runs.contains_key(run_id) {
            return Err(StateError::NotFound(format!(
                "workflow run {run_id} not found"
            )));
        }

        Ok(state
            .nodes
            .get(run_id)
            .map(|m| {
                m.values()
                    .filter(|n| n.status == NodeStatus::Running)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn list_stale_runs(
        &self,
        older_than: DateTime<Utc>,
    ) -> Result<Vec<WorkflowRunRecord>, StateError> {
        let now = Utc::now();
        let state = self.read_state();
        let mut stale: Vec<WorkflowRunRecord> = state
            .runs
            .values()
            .filter(|run| {
                matches!(
                    run.status,
                    WorkflowStatus::Pending | WorkflowStatus::Running
                ) && run.updated_at < older_than
                    && run.lease_expires_at.is_none_or(|exp| exp <= now)
            })
            .cloned()
            .collect();
        stale.sort_by(|a, b| {
            a.updated_at
                .cmp(&b.updated_at)
                .then_with(|| a.run_id.cmp(&b.run_id))
        });
        Ok(stale)
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn recovers_from_poisoned_rwlock() {
        let store = InMemoryStateStore::new();
        let inner = Arc::clone(&store.inner);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = inner.write().unwrap();
            panic!("simulated panic while holding lock");
        }));

        let run_id = WorkflowRunId::new();
        let now = Utc::now();
        let run = WorkflowRunRecord {
            run_id: run_id.clone(),
            workflow_name: "poison-recovery".to_owned(),
            graph_json: json!({}),
            status: WorkflowStatus::Pending,
            lease_owner: None,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            error: None,
        };
        store
            .create_run(run.clone(), vec![], json!({}))
            .await
            .unwrap();
        assert_eq!(store.get_run(&run_id).await.unwrap(), run);
    }
}
