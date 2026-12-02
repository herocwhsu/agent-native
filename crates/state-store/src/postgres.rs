use std::collections::BTreeMap;
use std::str::FromStr;
use std::time::Duration;

use agent_core::{AgentError, AgentResponse, ExecutionId};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use sqlx::postgres::{PgPoolOptions, PgRow};
use sqlx::types::Json;
use sqlx::{PgPool, Row};

use crate::error::StateError;
use crate::store::{validate_initial_nodes, StateStore};
use crate::types::{
    AttemptSummary, NodeExecutionRecord, NodeId, NodeStatus, WorkflowCheckpoint, WorkflowRunId,
    WorkflowRunRecord, WorkflowStatus,
};

#[derive(Clone, Debug)]
pub struct PostgresStateStore {
    pool: PgPool,
}

impl PostgresStateStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn connect(database_url: &str) -> Result<Self, StateError> {
        let pool = PgPoolOptions::new()
            .connect(database_url)
            .await
            .map_err(map_sqlx_error)?;
        Ok(Self { pool })
    }

    pub async fn migrate(&self) -> Result<(), StateError> {
        sqlx::migrate!("./migrations")
            .run(&self.pool)
            .await
            .map_err(|e| StateError::Storage(format!("migration failed: {e}")))
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    async fn run_exists(&self, run_id: &WorkflowRunId) -> Result<bool, StateError> {
        let exists = sqlx::query_scalar::<_, i32>("SELECT 1 FROM workflow_runs WHERE run_id = $1")
            .bind(run_id.as_str())
            .fetch_optional(&self.pool)
            .await
            .map_err(map_sqlx_error)?;
        Ok(exists.is_some())
    }
}

#[async_trait::async_trait]
impl StateStore for PostgresStateStore {
    async fn create_run(
        &self,
        run: WorkflowRunRecord,
        initial_nodes: Vec<NodeExecutionRecord>,
        initial_context: serde_json::Value,
    ) -> Result<(), StateError> {
        validate_initial_nodes(&run.run_id, &initial_nodes)?;

        let mut tx = self.pool.begin().await.map_err(map_sqlx_error)?;

        let error_json = run.error.as_ref().map(Json);
        let inserted = sqlx::query(
            r#"
            INSERT INTO workflow_runs (
                run_id, workflow_name, graph_json, status,
                lease_owner, lease_expires_at, error_json, created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            ON CONFLICT (run_id) DO NOTHING
            "#,
        )
        .bind(run.run_id.as_str())
        .bind(&run.workflow_name)
        .bind(&run.graph_json)
        .bind(run.status.as_str())
        .bind(&run.lease_owner)
        .bind(run.lease_expires_at)
        .bind(error_json)
        .bind(run.created_at)
        .bind(run.updated_at)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_error)?;

        if inserted.rows_affected() == 0 {
            return Err(StateError::AlreadyExists(format!(
                "workflow run {} already exists",
                run.run_id
            )));
        }

        for node in initial_nodes {
            let attempt = i32::try_from(node.attempt).map_err(|e| {
                StateError::Serialization(format!("attempt out of range for i32: {e}"))
            })?;
            let attempt_history_dropped =
                i32::try_from(node.attempt_history_dropped).map_err(|e| {
                    StateError::Serialization(format!(
                        "attempt_history_dropped out of range for i32: {e}"
                    ))
                })?;
            sqlx::query(
                r#"
                INSERT INTO node_executions (
                    run_id, node_id, execution_id, attempt, status,
                    idempotency_key, output_json, error_json, started_at, finished_at,
                    rendered_prompt, attempt_history_json, attempt_history_dropped
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                "#,
            )
            .bind(node.run_id.as_str())
            .bind(node.node_id.as_str())
            .bind(node.execution_id.as_str())
            .bind(attempt)
            .bind(node.status.as_str())
            .bind(&node.idempotency_key)
            .bind(node.output.as_ref().map(Json))
            .bind(node.error.as_ref().map(Json))
            .bind(node.started_at)
            .bind(node.finished_at)
            .bind(&node.rendered_prompt)
            .bind(Json(&node.attempt_history))
            .bind(attempt_history_dropped)
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;
        }

        sqlx::query(
            r#"
            INSERT INTO workflow_contexts (run_id, context_json, updated_at)
            VALUES ($1, $2, $3)
            "#,
        )
        .bind(run.run_id.as_str())
        .bind(&initial_context)
        .bind(run.updated_at)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_error)?;

        tx.commit().await.map_err(map_sqlx_error)?;
        Ok(())
    }

    async fn get_run(&self, run_id: &WorkflowRunId) -> Result<WorkflowRunRecord, StateError> {
        let row = sqlx::query(
            r#"
            SELECT run_id, workflow_name, graph_json, status,
                   lease_owner, lease_expires_at, error_json, created_at, updated_at
            FROM workflow_runs
            WHERE run_id = $1
            "#,
        )
        .bind(run_id.as_str())
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_error)?
        .ok_or_else(|| StateError::NotFound(format!("workflow run {run_id} not found")))?;

        row_to_run(&row)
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
        let expires_at = now + ttl;

        let res = sqlx::query(
            r#"
            UPDATE workflow_runs
            SET lease_owner = $2, lease_expires_at = $3, updated_at = $4
            WHERE run_id = $1
              AND (lease_owner IS NULL OR lease_owner = $2 OR lease_expires_at <= $4)
            "#,
        )
        .bind(run_id.as_str())
        .bind(worker_id)
        .bind(expires_at)
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        if res.rows_affected() == 1 {
            return Ok(());
        }

        if !self.run_exists(run_id).await? {
            return Err(StateError::NotFound(format!(
                "workflow run {run_id} not found"
            )));
        }

        Err(StateError::Conflict(format!(
            "workflow run {run_id} lease held by another worker"
        )))
    }

    async fn release_run_lease(
        &self,
        run_id: &WorkflowRunId,
        worker_id: &str,
    ) -> Result<(), StateError> {
        let now = Utc::now();
        let res = sqlx::query(
            r#"
            UPDATE workflow_runs
            SET lease_owner = NULL, lease_expires_at = NULL, updated_at = $3
            WHERE run_id = $1 AND lease_owner = $2
            "#,
        )
        .bind(run_id.as_str())
        .bind(worker_id)
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        if res.rows_affected() == 0 && !self.run_exists(run_id).await? {
            return Err(StateError::NotFound(format!(
                "workflow run {run_id} not found"
            )));
        }

        Ok(())
    }

    async fn update_run_status(
        &self,
        run_id: &WorkflowRunId,
        status: WorkflowStatus,
        error: Option<AgentError>,
    ) -> Result<(), StateError> {
        let now = Utc::now();
        let res = sqlx::query(
            r#"
            UPDATE workflow_runs
            SET status = $2, error_json = $3, updated_at = $4
            WHERE run_id = $1
            "#,
        )
        .bind(run_id.as_str())
        .bind(status.as_str())
        .bind(error.as_ref().map(Json))
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        if res.rows_affected() == 0 {
            return Err(StateError::NotFound(format!(
                "workflow run {run_id} not found"
            )));
        }

        Ok(())
    }

    async fn upsert_node_execution(&self, record: NodeExecutionRecord) -> Result<(), StateError> {
        let attempt = i32::try_from(record.attempt)
            .map_err(|e| StateError::Serialization(format!("attempt out of range for i32: {e}")))?;
        let attempt_history_dropped =
            i32::try_from(record.attempt_history_dropped).map_err(|e| {
                StateError::Serialization(format!(
                    "attempt_history_dropped out of range for i32: {e}"
                ))
            })?;

        let res = sqlx::query(
            r#"
            INSERT INTO node_executions (
                run_id, node_id, execution_id, attempt, status,
                idempotency_key, output_json, error_json, started_at, finished_at,
                rendered_prompt, attempt_history_json, attempt_history_dropped
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
            ON CONFLICT (run_id, node_id) DO UPDATE
            SET execution_id = EXCLUDED.execution_id,
                attempt = EXCLUDED.attempt,
                status = EXCLUDED.status,
                idempotency_key = EXCLUDED.idempotency_key,
                output_json = EXCLUDED.output_json,
                error_json = EXCLUDED.error_json,
                started_at = EXCLUDED.started_at,
                finished_at = EXCLUDED.finished_at,
                rendered_prompt = EXCLUDED.rendered_prompt,
                attempt_history_json = EXCLUDED.attempt_history_json,
                attempt_history_dropped = EXCLUDED.attempt_history_dropped
            WHERE node_executions.attempt < EXCLUDED.attempt
               OR (
                   node_executions.attempt = EXCLUDED.attempt
                   AND (node_executions.attempt = 0 OR node_executions.execution_id = EXCLUDED.execution_id)
               )
            "#,
        )
        .bind(record.run_id.as_str())
        .bind(record.node_id.as_str())
        .bind(record.execution_id.as_str())
        .bind(attempt)
        .bind(record.status.as_str())
        .bind(&record.idempotency_key)
        .bind(record.output.as_ref().map(Json))
        .bind(record.error.as_ref().map(Json))
        .bind(record.started_at)
        .bind(record.finished_at)
        .bind(&record.rendered_prompt)
        .bind(Json(&record.attempt_history))
        .bind(attempt_history_dropped)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        if res.rows_affected() == 0 {
            if !self.run_exists(&record.run_id).await? {
                return Err(StateError::NotFound(format!(
                    "workflow run {} not found",
                    record.run_id
                )));
            }
            return Err(StateError::Conflict(format!(
                "stale update for node {} on run {} (attempt {}, execution {})",
                record.node_id, record.run_id, record.attempt, record.execution_id
            )));
        }

        Ok(())
    }

    async fn list_node_executions(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<Vec<NodeExecutionRecord>, StateError> {
        if !self.run_exists(run_id).await? {
            return Err(StateError::NotFound(format!(
                "workflow run {run_id} not found"
            )));
        }

        let rows = sqlx::query(
            r#"
            SELECT run_id, node_id, execution_id, attempt, status,
                   idempotency_key, output_json, error_json, started_at, finished_at,
                   rendered_prompt, attempt_history_json, attempt_history_dropped
            FROM node_executions
            WHERE run_id = $1
            ORDER BY node_id ASC
            "#,
        )
        .bind(run_id.as_str())
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        rows.iter().map(row_to_node).collect()
    }

    async fn save_context_snapshot(
        &self,
        run_id: &WorkflowRunId,
        snapshot: serde_json::Value,
    ) -> Result<(), StateError> {
        let now = Utc::now();
        sqlx::query(
            r#"
            INSERT INTO workflow_contexts (run_id, context_json, updated_at)
            VALUES ($1, $2, $3)
            ON CONFLICT (run_id) DO UPDATE
            SET context_json = EXCLUDED.context_json,
                updated_at = EXCLUDED.updated_at
            "#,
        )
        .bind(run_id.as_str())
        .bind(&snapshot)
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        Ok(())
    }

    async fn load_checkpoint(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<WorkflowCheckpoint, StateError> {
        let mut tx = self.pool.begin().await.map_err(map_sqlx_error)?;
        // Must execute before any query in the transaction so all three reads share one snapshot.
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;

        let run_row = sqlx::query(
            r#"
            SELECT run_id, workflow_name, graph_json, status,
                   lease_owner, lease_expires_at, error_json, created_at, updated_at
            FROM workflow_runs
            WHERE run_id = $1
            "#,
        )
        .bind(run_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_error)?
        .ok_or_else(|| StateError::NotFound(format!("workflow run {run_id} not found")))?;

        let run = row_to_run(&run_row)?;

        let node_rows = sqlx::query(
            r#"
            SELECT run_id, node_id, execution_id, attempt, status,
                   idempotency_key, output_json, error_json, started_at, finished_at,
                   rendered_prompt, attempt_history_json, attempt_history_dropped
            FROM node_executions
            WHERE run_id = $1
            ORDER BY node_id ASC
            "#,
        )
        .bind(run_id.as_str())
        .fetch_all(&mut *tx)
        .await
        .map_err(map_sqlx_error)?;

        let mut nodes = BTreeMap::new();
        for row in &node_rows {
            let rec = row_to_node(row)?;
            nodes.insert(rec.node_id.clone(), rec);
        }

        let context_snapshot = sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT context_json FROM workflow_contexts WHERE run_id = $1",
        )
        .bind(run_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_error)?
        .unwrap_or_else(|| serde_json::json!({}));

        tx.commit().await.map_err(map_sqlx_error)?;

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
        if !self.run_exists(run_id).await? {
            return Err(StateError::NotFound(format!(
                "workflow run {run_id} not found"
            )));
        }

        let rows = sqlx::query(
            r#"
            SELECT run_id, node_id, execution_id, attempt, status,
                   idempotency_key, output_json, error_json, started_at, finished_at,
                   rendered_prompt, attempt_history_json, attempt_history_dropped
            FROM node_executions
            WHERE run_id = $1 AND status = $2
            ORDER BY node_id ASC
            "#,
        )
        .bind(run_id.as_str())
        .bind(NodeStatus::Running.as_str())
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        rows.iter().map(row_to_node).collect()
    }

    async fn list_stale_runs(
        &self,
        older_than: DateTime<Utc>,
    ) -> Result<Vec<WorkflowRunRecord>, StateError> {
        let now = Utc::now();
        let rows = sqlx::query(
            r#"
            SELECT run_id, workflow_name, graph_json, status,
                   lease_owner, lease_expires_at, error_json, created_at, updated_at
            FROM workflow_runs
            WHERE status IN ('pending', 'running')
              AND updated_at < $1
              AND (lease_expires_at IS NULL OR lease_expires_at <= $2)
            ORDER BY updated_at ASC, run_id ASC
            "#,
        )
        .bind(older_than)
        .bind(now)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_error)?;

        rows.iter().map(row_to_run).collect()
    }
}

fn row_to_run(row: &PgRow) -> Result<WorkflowRunRecord, StateError> {
    let run_id: String = row.try_get("run_id").map_err(map_sqlx_error)?;
    let workflow_name: String = row.try_get("workflow_name").map_err(map_sqlx_error)?;
    let graph_json: serde_json::Value = row.try_get("graph_json").map_err(map_sqlx_error)?;
    let status_str: String = row.try_get("status").map_err(map_sqlx_error)?;
    let status = WorkflowStatus::from_str(&status_str)?;
    let lease_owner: Option<String> = row.try_get("lease_owner").map_err(map_sqlx_error)?;
    let lease_expires_at: Option<DateTime<Utc>> =
        row.try_get("lease_expires_at").map_err(map_sqlx_error)?;
    let error: Option<Json<AgentError>> = row.try_get("error_json").map_err(map_sqlx_error)?;
    let created_at: DateTime<Utc> = row.try_get("created_at").map_err(map_sqlx_error)?;
    let updated_at: DateTime<Utc> = row.try_get("updated_at").map_err(map_sqlx_error)?;

    Ok(WorkflowRunRecord {
        run_id: WorkflowRunId(run_id),
        workflow_name,
        graph_json,
        status,
        lease_owner,
        lease_expires_at,
        created_at,
        updated_at,
        error: error.map(|Json(e)| e),
    })
}

fn row_to_node(row: &PgRow) -> Result<NodeExecutionRecord, StateError> {
    let run_id: String = row.try_get("run_id").map_err(map_sqlx_error)?;
    let node_id: String = row.try_get("node_id").map_err(map_sqlx_error)?;
    let execution_id: String = row.try_get("execution_id").map_err(map_sqlx_error)?;
    let attempt_i32: i32 = row.try_get("attempt").map_err(map_sqlx_error)?;
    let attempt = u32::try_from(attempt_i32)
        .map_err(|e| StateError::Serialization(format!("negative attempt in database: {e}")))?;
    let status_str: String = row.try_get("status").map_err(map_sqlx_error)?;
    let status = NodeStatus::from_str(&status_str)?;
    let idempotency_key: String = row.try_get("idempotency_key").map_err(map_sqlx_error)?;
    let output: Option<Json<AgentResponse>> = row.try_get("output_json").map_err(map_sqlx_error)?;
    let error: Option<Json<AgentError>> = row.try_get("error_json").map_err(map_sqlx_error)?;
    let started_at: Option<DateTime<Utc>> = row.try_get("started_at").map_err(map_sqlx_error)?;
    let finished_at: Option<DateTime<Utc>> = row.try_get("finished_at").map_err(map_sqlx_error)?;
    let rendered_prompt: Option<String> = row.try_get("rendered_prompt").map_err(map_sqlx_error)?;
    let attempt_history: Json<Vec<AttemptSummary>> = row
        .try_get("attempt_history_json")
        .map_err(map_sqlx_error)?;
    let attempt_history_dropped_i32: i32 = row
        .try_get("attempt_history_dropped")
        .map_err(map_sqlx_error)?;
    let attempt_history_dropped = u32::try_from(attempt_history_dropped_i32).map_err(|e| {
        StateError::Serialization(format!("negative attempt_history_dropped in database: {e}"))
    })?;

    Ok(NodeExecutionRecord {
        run_id: WorkflowRunId(run_id),
        node_id: NodeId(node_id),
        execution_id: ExecutionId(execution_id),
        attempt,
        status,
        idempotency_key,
        output: output.map(|Json(o)| o),
        error: error.map(|Json(e)| e),
        started_at,
        finished_at,
        rendered_prompt,
        attempt_history: attempt_history.0,
        attempt_history_dropped,
    })
}

fn map_sqlx_error(err: sqlx::Error) -> StateError {
    match err {
        sqlx::Error::RowNotFound => StateError::NotFound("record not found".to_owned()),
        sqlx::Error::Database(db_err) => match db_err.code().as_deref() {
            Some("23503") => StateError::NotFound(db_err.message().to_owned()),
            Some("23505") => StateError::AlreadyExists(db_err.message().to_owned()),
            _ => StateError::Storage(db_err.to_string()),
        },
        sqlx::Error::Decode(e) => StateError::Serialization(e.to_string()),
        other => StateError::Storage(other.to_string()),
    }
}
