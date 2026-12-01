# Phase 2 Specification — Workflow Engine (Option B)

## 1. Purpose & Architectural Scope
This specification defines **Phase 2 — Workflow Engine** of the **Agent Native Platform** under **Option B** (Tokio + Apalis + Rig + custom Agent Adapters + PostgreSQL + Axum).

Phase 2 builds deterministic, durable DAG orchestration on top of Phase 1's `AgentRuntime`:
1. **`crates/state-store`** (`state-store`): `StateStore` trait, `InMemoryStateStore`, and `PostgresStateStore` (`sqlx` runtime queries + embedded migrations) persisting workflow runs, lease fencing, node execution checkpoints, context snapshots, stale runs, and orphaned `Running` node queries.
2. **`crates/context-manager`** (`context-manager`): atomic scoped key/value store, `AgentResponse` output & tool-call merging, single-pass JSON-safe `{{key}}` template rendering, byte-size caps, and JSON snapshot/restore.
3. **`crates/workflow-engine`** (`workflow-engine`): Petgraph DAG validation & topological wave execution, retry policy with exponential backoff & deterministic idempotency keys, fail-fast and fail-slow cascading skips, run lease & fenced checkpoints, crash-recovery `resume()` with Phase 1 `Reconciler` (`ReconcileReason::Orphaned`), and `apalis` / `apalis-postgres` durable job worker integration.

### Architectural Decision: Petgraph Dynamic DAG + Apalis Job Queue
`apalis-workflow` (`GraphFlow`) encodes DAG edges statically in Rust generic tuple types at compile time. Because Option B requires JSON-serializable, runtime-dynamic DAGs (and Phase 3 dynamic planning/replanning), `workflow-engine` uses `petgraph::stable_graph::StableDiGraph` + `WorkflowExecutor` for DAG execution and uses `apalis` / `apalis-postgres` as the durable job queue for dispatching and recovering workflow runs.

### Core Invariant
> **Workflow Engine Owns Scheduling, Persistence, Retries & Recovery**
> Phase 1 `AgentRuntime` executes single agent invocations; Phase 2 `WorkflowExecutor` schedules DAG dependencies, passes context between nodes, checkpoints every state transition with lease & attempt fencing, retries idempotently, and reconciles orphaned runs after worker crashes.

---

## 2. Crate Dependency Topology

```text
agent-core
  ├── state-store (depends on agent-core, sqlx, chrono, serde, serde_json, thiserror, async-trait)
  ├── context-manager (depends on agent-core, serde, serde_json, thiserror)
  └── agent-runtime
        └── workflow-engine (depends on agent-core, agent-runtime, state-store, context-manager, petgraph, apalis, apalis-core, apalis-postgres, chrono, futures, serde, serde_json, thiserror, tokio, tokio-util, tracing)
```

---

## 3. `crates/state-store` Contract

### 3.1 Identifiers, Status Enums & Records
All types derive `Clone, Debug, PartialEq, Serialize, Deserialize` (with `Eq, Hash` on IDs and `Copy, Eq` on status enums):

- `WorkflowRunId(pub String)` — `WorkflowRunId::new()` (UUID v4), `as_str(&self) -> &str`, `Display`, `From<String>`, `From<&str>`.
- `NodeId(pub String)` — `NodeId::new(id: impl Into<String>)`, `as_str(&self) -> &str`, `Display`, `From<String>`, `From<&str>`.
- `WorkflowStatus` (`#[serde(rename_all = "lowercase")]`): `Pending | Running | Completed | Failed | Cancelled`.
  - Implements `as_str(&self) -> &'static str`, `Display`, and `FromStr` using exact lowercase strings `"pending" | "running" | "completed" | "failed" | "cancelled"`.
- `NodeStatus` (`#[serde(rename_all = "lowercase")]`): `Pending | Running | Completed | Failed | Cancelled | Skipped`.
  - Implements `as_str(&self) -> &'static str`, `Display`, and `FromStr` using exact lowercase strings `"pending" | "running" | "completed" | "failed" | "cancelled" | "skipped"`.
- `WorkflowRunRecord`:
  ```rust
  #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
  pub struct WorkflowRunRecord {
      pub run_id: WorkflowRunId,
      pub workflow_name: String,
      pub graph_json: serde_json::Value,
      pub status: WorkflowStatus,
      pub lease_owner: Option<String>,
      pub lease_expires_at: Option<DateTime<Utc>>,
      pub created_at: DateTime<Utc>,
      pub updated_at: DateTime<Utc>,
      pub error: Option<AgentError>,
  }
  ```
- `NodeExecutionRecord`:
  ```rust
  #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
  pub struct NodeExecutionRecord {
      pub run_id: WorkflowRunId,
      pub node_id: NodeId,
      pub execution_id: ExecutionId,
      pub attempt: u32,
      pub status: NodeStatus,
      pub idempotency_key: String,
      pub output: Option<AgentResponse>,
      pub error: Option<AgentError>,
      pub started_at: Option<DateTime<Utc>>,
      pub finished_at: Option<DateTime<Utc>>,
  }
  ```
- `WorkflowCheckpoint`:
  ```rust
  #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
  pub struct WorkflowCheckpoint {
      pub run: WorkflowRunRecord,
      pub nodes: BTreeMap<NodeId, NodeExecutionRecord>,
      pub context_snapshot: serde_json::Value,
  }
  ```

### 3.2 Errors & `StateStore` Trait
- `StateError` (`thiserror::Error, Clone, Debug, PartialEq, Eq`):
  - `NotFound(String)`
  - `AlreadyExists(String)`
  - `Conflict(String)`
  - `Serialization(String)`
  - `Storage(String)`
- `#[async_trait::async_trait] pub trait StateStore: Send + Sync`:
  - `async fn create_run(&self, run: WorkflowRunRecord, initial_nodes: Vec<NodeExecutionRecord>, initial_context: serde_json::Value) -> Result<(), StateError>;`
  - `async fn get_run(&self, run_id: &WorkflowRunId) -> Result<WorkflowRunRecord, StateError>;`
  - `async fn acquire_run_lease(&self, run_id: &WorkflowRunId, worker_id: &str, lease_ttl: Duration) -> Result<(), StateError>;`
    - Succeeds (`Ok(())`) when `lease_owner` is `None`, matches `worker_id`, or `lease_expires_at <= now` (setting `lease_owner = Some(worker_id)`, `lease_expires_at = Some(now + lease_ttl)`, `updated_at = now`). Returns `StateError::NotFound` if missing, or `StateError::Conflict` if held by another worker with an unexpired lease.
  - `async fn release_run_lease(&self, run_id: &WorkflowRunId, worker_id: &str) -> Result<(), StateError>;`
    - Clears `lease_owner` and `lease_expires_at` only if `lease_owner.as_deref() == Some(worker_id)` (idempotent `Ok(())` if already released; `NotFound` if run missing).
  - `async fn update_run_status(&self, run_id: &WorkflowRunId, status: WorkflowStatus, error: Option<AgentError>) -> Result<(), StateError>;`
    - Unconditionally overwrites `status`, `error` (`None` clears prior error), and `updated_at`. Returns `NotFound` if missing.
  - `async fn upsert_node_execution(&self, record: NodeExecutionRecord) -> Result<(), StateError>;`
    - Validates `run_id` exists (`NotFound` if missing). Enforces attempt/execution fencing: if an existing record for `(run_id, node_id)` has `existing.attempt > record.attempt`, OR (`existing.attempt == record.attempt && existing.attempt > 0 && existing.execution_id != record.execution_id`), returns `Err(StateError::Conflict(...))` so a stale worker can never overwrite a newer attempt's state.
  - `async fn list_node_executions(&self, run_id: &WorkflowRunId) -> Result<Vec<NodeExecutionRecord>, StateError>;`
    - Returns `Err(StateError::NotFound)` if `run_id` does not exist.
  - `async fn save_context_snapshot(&self, run_id: &WorkflowRunId, snapshot: serde_json::Value) -> Result<(), StateError>;`
    - Returns `Err(StateError::NotFound)` if `run_id` does not exist.
  - `async fn load_checkpoint(&self, run_id: &WorkflowRunId) -> Result<WorkflowCheckpoint, StateError>;`
    - Returns `Err(StateError::NotFound)` if `run_id` does not exist.
  - `async fn list_orphaned_running_nodes(&self, run_id: &WorkflowRunId) -> Result<Vec<NodeExecutionRecord>, StateError>;`
    - Returns `Err(StateError::NotFound)` if `run_id` does not exist; otherwise returns all nodes with `status == NodeStatus::Running`.
  - `async fn list_stale_runs(&self, older_than: DateTime<Utc>) -> Result<Vec<WorkflowRunRecord>, StateError>;`
    - Returns runs in `Pending` or `Running` whose `updated_at < older_than` and whose lease is absent or expired (`lease_expires_at IS NULL OR lease_expires_at <= now`).

### 3.3 Implementations & PostgreSQL Schema
- `InMemoryStateStore`: backed by `Arc<std::sync::RwLock<InMemoryState>>` with `.unwrap_or_else(|e| e.into_inner())` poison recovery. All methods share the exact `NotFound` / `AlreadyExists` / `Conflict` semantics defined in §3.2.
- `PostgresStateStore`:
  - Wraps `sqlx::PgPool`.
  - Uses **runtime `sqlx::query` calls** (never compile-time `sqlx::query!` macros) so `./init.sh` builds offline.
  - Uses `crates/state-store/sqlx.toml` (`table-name = "_state_store_migrations"`) with `sqlx::migrate!("./migrations")` so its migration metadata is isolated from `apalis-postgres` (`apalis._sqlx_migrations`).
  - `create_run` runs in a single `PgPool` transaction (`BEGIN ... COMMIT`): inserts `workflow_runs` (`ON CONFLICT DO NOTHING` -> `AlreadyExists` if 0 rows affected), inserts all `initial_nodes`, and inserts `workflow_contexts`.
  - `load_checkpoint` executes inside `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` so `workflow_runs`, `node_executions`, and `workflow_contexts` are snapshot-consistent.
  - `upsert_node_execution` maps PostgreSQL FK violation (`23503`) to `StateError::NotFound`, converts `attempt` cleanly via `i32::try_from(record.attempt)` / `u32::try_from(db_attempt)`, and uses a conditional `INSERT ... ON CONFLICT (run_id, node_id) DO UPDATE ... WHERE node_executions.attempt < EXCLUDED.attempt OR (node_executions.attempt = EXCLUDED.attempt AND (node_executions.attempt = 0 OR node_executions.execution_id = EXCLUDED.execution_id))` checking `0` rows affected -> distinguishing `NotFound` vs `Conflict`.
  - `migrations/0001_init.sql`:
    - `workflow_runs (run_id TEXT PRIMARY KEY, workflow_name TEXT NOT NULL, graph_json JSONB NOT NULL, status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'failed', 'cancelled')), lease_owner TEXT, lease_expires_at TIMESTAMPTZ, error_json JSONB, created_at TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL)`
    - `node_executions (run_id TEXT NOT NULL REFERENCES workflow_runs(run_id) ON DELETE CASCADE, node_id TEXT NOT NULL, execution_id TEXT NOT NULL, attempt INTEGER NOT NULL CHECK (attempt >= 0), status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'failed', 'cancelled', 'skipped')), idempotency_key TEXT NOT NULL, output_json JSONB, error_json JSONB, started_at TIMESTAMPTZ, finished_at TIMESTAMPTZ, PRIMARY KEY (run_id, node_id))`
    - `workflow_contexts (run_id TEXT PRIMARY KEY REFERENCES workflow_runs(run_id) ON DELETE CASCADE, context_json JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL)`
    - Indexes on `node_executions (run_id, status)` and `workflow_runs (status, updated_at)`.

---

## 4. `crates/context-manager` Contract

### 4.1 Types, Errors & Caps
- `ContextConfig`:
  ```rust
  #[derive(Clone, Debug, PartialEq, Eq)]
  pub struct ContextConfig {
      pub max_entry_bytes: usize,
      pub max_total_bytes: usize,
  }
  ```
  - `Default`: `max_entry_bytes: 1024 * 1024` (1 MiB), `max_total_bytes: 16 * 1024 * 1024` (16 MiB).
- `ContextError` (`thiserror::Error, Clone, Debug, PartialEq, Eq`):
  - `InvalidKey(String)`
  - `MissingKey(String)`
  - `InvalidTemplate(String)`
  - `SizeLimitExceeded { key: String, actual_bytes: usize, limit_bytes: usize }`
  - `Serialization(String)`

### 4.2 `ContextManager` API
- `ContextManager` (`Clone, Debug`, backed by `Arc<std::sync::RwLock<ContextInner>>` with poison recovery).
- Key validation rule (`validate_key`): non-empty, ASCII/Unicode alphanumeric + `_`, `.`, `-` only (no whitespace, no `{` or `}`).
- Entry byte accounting: `entry_bytes(key, value) = key.len() + serde_json::to_vec(value)?.len()`.
- Constructors:
  - `ContextManager::new(config: ContextConfig) -> Self` (plus `Default`)
  - `ContextManager::from_initial(config: ContextConfig, initial: BTreeMap<String, serde_json::Value>) -> Result<Self, ContextError>` — validates every key and cumulative byte cap atomically.
- Methods:
  - `pub fn set(&self, key: impl Into<String>, value: serde_json::Value) -> Result<(), ContextError>` — validates key, enforces `max_entry_bytes` and `max_total_bytes` (subtracting any replaced key's previous size before adding the new entry size) under one write lock.
  - `pub fn get(&self, key: &str) -> Option<serde_json::Value>`
  - `pub fn merge_node_output(&self, node_id: &str, output_key: Option<&str>, response: &AgentResponse) -> Result<(), ContextError>`:
    - Rejects `output_key` starting with `"nodes."` (or equal to `format!("nodes.{node_id}")`) with `ContextError::InvalidKey`.
    - Validates `nodes.{node_id}`, optional `output_key`, and combined `max_entry_bytes` + `max_total_bytes` under ONE write lock BEFORE mutating either entry (fully atomic: either both entries succeed or neither is written!).
    - Stores structured node record under `format!("nodes.{node_id}")` (`{ output, finish_reason, usage, tool_calls, metadata }`) and `Value::String(response.output.clone())` under `output_key` if `Some`.
  - `pub fn resolve_inputs(&self, keys: &[String]) -> Result<BTreeMap<String, serde_json::Value>, ContextError>` — returns `Err(ContextError::MissingKey(k))` if any required key is missing.
  - `pub fn render_prompt(template: &str, inputs: &BTreeMap<String, serde_json::Value>) -> Result<String, ContextError>`:
    - **Single-pass JSON-safe parser:**
      - Supports `\{{` -> literal `{{` and `\}}` -> literal `}}` escapes.
      - Plain `{`, `}`, and `}}` outside a `{{...}}` placeholder (e.g., nested JSON `{"a":{"b":1}}`) are passed through verbatim.
      - Whenever unescaped `{{` is encountered, scans for the closing `}}`; rejects unclosed `{{`, empty `{{}}`, or placeholder names containing `{`, `}`, or whitespace with `ContextError::InvalidTemplate`.
      - Substitutes each placeholder key once (`Value::String(s)` -> `s`, `Value::Null` -> `""`, other JSON values -> compact `serde_json::to_string(v)`), never re-scanning substituted values (preventing template injection from upstream outputs). Returns `Err(ContextError::MissingKey(key))` if missing from `inputs`.
  - `pub fn extract_placeholders(template: &str) -> Result<Vec<String>, ContextError>` — validates template syntax and returns all referenced placeholder keys (used by `WorkflowGraph::validate()`).
  - `pub fn snapshot(&self) -> serde_json::Value` and `pub fn restore(&self, snapshot: serde_json::Value) -> Result<(), ContextError>` — rejects non-JSON-object snapshots (`Serialization`), validates every key and byte cap atomically before replacing existing entries.

---

## 5. `crates/workflow-engine` Contract

### 5.1 Errors & Retry Policy
- `WorkflowError` (`thiserror::Error, Clone, Debug, PartialEq, Eq`):
  - `InvalidGraph(String)`
  - `Agent(#[from] AgentError)`
  - `Context(#[from] ContextError)`
  - `State(#[from] StateError)`
  - `Cancelled`
  - `NodeFailed { node_id: NodeId, source: AgentError }`
- `WorkflowError::is_terminal(&self) -> bool`:
  - Returns `true` for `InvalidGraph(_)`, `Cancelled`, `NodeFailed { .. }`, `Context(_)`, `State(StateError::AlreadyExists(_) | StateError::Conflict(_) | StateError::NotFound(_) | StateError::Serialization(_))`, and non-retryable `Agent(e)` (`!e.is_retryable()`).
  - Returns `false` for transient infrastructure errors (`State(StateError::Storage(_))`, retryable `Agent(e)`).
- `RetryPolicy` (`Clone, Debug, PartialEq, Serialize, Deserialize`):
  ```rust
  #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
  pub struct RetryPolicy {
      pub max_attempts: u32,
      pub initial_backoff: Duration,
      pub max_backoff: Duration,
      pub backoff_multiplier: f64,
  }
  ```
  - `Default`: `max_attempts: 3`, `initial_backoff: 50ms`, `max_backoff: 2s`, `backoff_multiplier: 2.0`.
  - `validate(&self) -> Result<(), WorkflowError>`: rejects `max_attempts == 0` or `!backoff_multiplier.is_finite() || backoff_multiplier < 1.0`.
  - `backoff_for_attempt(&self, attempt: u32) -> Duration`: uses `attempt.saturating_sub(1)`, computes scaled seconds in `f64` clamped to `self.max_backoff.as_secs_f64()` (non-negative, finite) before `Duration::from_secs_f64` so large attempts never overflow or panic.
  - `should_retry(&self, attempt: u32, err: &AgentError, confirms_remote_cancel: bool) -> bool`:
    - Returns `false` if `attempt >= self.max_attempts`, `!err.is_retryable()`, OR (`matches!(err, AgentError::TimedOut(_)) && !confirms_remote_cancel`) (preventing duplicate remote side effects when remote cancellation is unconfirmed).

### 5.2 DAG Graph (`WorkflowGraph`)
- `WorkflowNodeSpec` (`Clone, Debug, PartialEq, Serialize, Deserialize`):
  - `pub node_id: NodeId`
  - `pub agent_id: AgentId`
  - `pub prompt_template: String`
  - `pub system_prompt: Option<String>` (passed verbatim to `AgentRequest.system_prompt`)
  - `pub input_keys: Vec<String>`
  - `pub output_key: Option<String>`
  - `pub retry_policy: Option<RetryPolicy>`
  - `pub timeout: Option<Duration>`
  - `pub metadata: BTreeMap<String, serde_json::Value>`
- `WorkflowEdge` (`Clone, Debug, PartialEq, Eq, Serialize, Deserialize`):
  - `pub from: NodeId`
  - `pub to: NodeId`
- `WorkflowGraph` (`Clone, Debug, PartialEq, Serialize, Deserialize`):
  - `pub name: String`
  - `pub nodes: Vec<WorkflowNodeSpec>`
  - `pub edges: Vec<WorkflowEdge>`
  - `validate(&self) -> Result<(), WorkflowError>`:
    - Rejects empty `nodes` (`InvalidGraph`).
    - Validates every `node_id` (non-empty, `[A-Za-z0-9_-]` only, no whitespace or `.`) and non-empty `agent_id`.
    - Rejects duplicate `node_id`s, invalid `retry_policy`, invalid `output_key` (empty, whitespace, braces, or starting with `"nodes."`), and duplicate `output_key` across nodes.
    - Validates `prompt_template` syntax via `ContextManager::extract_placeholders` and verifies every extracted placeholder key is listed in `node.input_keys`.
    - Rejects edges referencing unknown `from` or `to` `NodeId`, self-loops (`from == to`), or duplicate edges.
    - Builds `petgraph::stable_graph::StableDiGraph<&NodeId, ()>` and rejects cycles (`is_cyclic_directed` / `toposort`).
    - Verifies ancestor-safety for `input_keys`: if `key` in `node.input_keys` matches another node `producer`'s `output_key` or `nodes.<producer_id>`, `producer` MUST be a strict ancestor of `node` (eliminating non-deterministic sibling/descendant context races).
  - `topological_order(&self) -> Result<Vec<NodeId>, WorkflowError>`
  - `ready_nodes(&self, completed: &HashSet<NodeId>, in_flight: &HashSet<NodeId>, terminal_non_ok: &HashSet<NodeId>) -> Vec<NodeId>`
  - `descendants(&self, root: &NodeId) -> Vec<NodeId>` — returns all transitive downstream nodes via Petgraph BFS/DFS.

### 5.3 `WorkflowExecutor` & Crash Recovery
- `WorkflowExecutorConfig`:
  ```rust
  #[derive(Clone, Debug)]
  pub struct WorkflowExecutorConfig {
      pub worker_id: String,
      pub lease_ttl: Duration,
      pub max_parallel_nodes: usize,
      pub fail_fast: bool,
      pub retry_orphaned_without_reconciler: bool,
      pub default_retry_policy: RetryPolicy,
      pub context_config: ContextConfig,
  }
  ```
  - `Default`: `worker_id`: UUID/random string, `lease_ttl: 30s`, `max_parallel_nodes: 4`, `fail_fast: true`, `retry_orphaned_without_reconciler: false`, `default_retry_policy: RetryPolicy::default()`, `context_config: ContextConfig::default()`.
  - `WorkflowExecutor::new(...)` validates `max_parallel_nodes >= 1`, non-empty `worker_id`, `lease_ttl > Duration::ZERO`, and `default_retry_policy.validate()`.
- `WorkflowRunResult` (`Clone, Debug, PartialEq, Serialize, Deserialize`):
  - `pub run_id: WorkflowRunId`
  - `pub status: WorkflowStatus`
  - `pub node_outputs: BTreeMap<NodeId, AgentResponse>`
  - `pub context_snapshot: serde_json::Value`
- `WorkflowExecutor`:
  - Holds `runtime: Arc<AgentRuntime>`, `store: Arc<dyn StateStore>`, `reconciler: Option<Arc<dyn Reconciler>>`, `config: WorkflowExecutorConfig`.
  - `pub fn new(runtime: Arc<AgentRuntime>, store: Arc<dyn StateStore>, config: WorkflowExecutorConfig) -> Result<Self, WorkflowError>`
  - `pub fn with_reconciler(mut self, reconciler: Arc<dyn Reconciler>) -> Self`
  - `pub async fn start(&self, graph: WorkflowGraph, initial_context: BTreeMap<String, serde_json::Value>, parent_cancel: Option<CancellationToken>) -> Result<WorkflowRunResult, WorkflowError>`:
    1. Validates `graph.validate()?`, builds `ContextManager::from_initial(...)`, and checks all root-node / non-producer `input_keys` exist in `initial_context` (`MissingKey` before creating run).
    2. Generates `run_id = WorkflowRunId::new()`, persists `WorkflowRunRecord` (`status: Running`, `lease_owner: Some(worker_id)`, `lease_expires_at: Some(now + lease_ttl)`), initial `Pending` `NodeExecutionRecord`s (`attempt = 0`, `idempotency_key = format!("{run_id}:{node_id}")`), and initial context snapshot via `store.create_run(...)`.
    3. Executes the DAG coordinator loop and releases the lease on exit via an RAII/cleanup path.
  - `pub async fn resume(&self, run_id: &WorkflowRunId, parent_cancel: Option<CancellationToken>) -> Result<WorkflowRunResult, WorkflowError>`:
    1. Loads `WorkflowCheckpoint` from `store.load_checkpoint(run_id)` and deserializes `WorkflowGraph` (validating it).
    2. **Terminal run guard:**
       - `WorkflowStatus::Completed` -> returns `Ok(WorkflowRunResult)` immediately without executing nodes.
       - `WorkflowStatus::Failed` -> returns `Err(WorkflowError::NodeFailed { ... })` (or `WorkflowError::Agent(...)` from `run.error`) immediately without executing nodes.
       - `WorkflowStatus::Cancelled` -> returns `Err(WorkflowError::Cancelled)` immediately without executing nodes.
    3. Acquires run lease (`store.acquire_run_lease(run_id, &self.config.worker_id, self.config.lease_ttl).await?`); concurrent duplicate workers receive `StateError::Conflict` and abort without touching nodes.
    4. Restores `ContextManager` from `checkpoint.context_snapshot` (verifying `Completed` nodes are present).
    5. Queries `store.list_orphaned_running_nodes(run_id)`:
       - For each orphaned `Running` node:
         - If `self.reconciler` is `Some(r)`: calls `r.reconcile(ReconcileContext { execution_id: rec.execution_id, agent_id: node.agent_id, idempotency_key: Some(rec.idempotency_key), metadata: node.metadata, reason: ReconcileReason::Orphaned })`:
           - `Ok(ReconcileOutcome::ConfirmedStopped | ReconcileOutcome::Compensated(_))`: if `rec.attempt >= policy.max_attempts`, mark node `Failed` (`AgentError::Internal("max_attempts exhausted prior to crash recovery".into())`); otherwise reset node `status = Pending` keeping `attempt = rec.attempt` and `idempotency_key`.
           - `Ok(ReconcileOutcome::ManualInterventionRequired(msg))` or `Err(e)`: mark node `Failed` with `AgentError::Internal(...)` (or `e`), cascade skip/fail per `fail_fast`.
         - If `self.reconciler` is `None`:
           - If `config.retry_orphaned_without_reconciler == true` and `rec.attempt < policy.max_attempts`: reset to `Pending` keeping `attempt`.
           - Otherwise (`false` default or attempts exhausted): mark node `Failed` (`AgentError::Internal("orphaned running node cannot recover safely without Reconciler".into())`).
    6. Updates run status to `Running` (`error: None`), executes the DAG coordinator loop, and releases lease on exit.
  - **Single-Writer Coordinator & Worker Loop:**
    - Initializes `completed`, `failed_or_cancelled`, `skipped` sets from checkpoint; immediately marks any `Pending` descendants of pre-existing failed/cancelled/skipped nodes as `Skipped` (persisted via `upsert_node_execution`).
    - Creates `run_token = parent_cancel.map(|p| p.child_token()).unwrap_or_default()`.
    - **Worker tasks (in `JoinSet`) ONLY execute the agent and return results:**
      - Each spawned task receives immutable rendered prompt, `system_prompt`, `idempotency_key`, `prev_attempt`, `policy`, `confirms_remote_cancel`, `runtime`, `store`, `run_token`.
      - Checks `prev_attempt >= policy.max_attempts` (returning error immediately instead of empty range).
      - Loops `attempt = (prev_attempt + 1)..=policy.max_attempts`:
        - Generates fresh `ExecutionId::new()`.
        - Checkpoints `NodeStatus::Running` (`attempt`, `execution_id`, `started_at`) via `store.upsert_node_execution`.
        - Calls `runtime.execute_with_options(...)` with `parent_cancel_token: Some(run_token.clone())`.
        - On `Ok(resp)` -> returns `Ok((attempt, execution_id, resp))` to coordinator (worker NEVER mutates `ContextManager` or marks `Completed`!).
        - On `Err(err)` -> if `!run_token.is_cancelled() && policy.should_retry(attempt, &err, confirms_remote_cancel)`, sleeps `policy.backoff_for_attempt(attempt)` raced against `run_token.cancelled()`, else returns `Err((attempt, execution_id, err))`.
    - **Coordinator loop (sole writer of `ContextManager`, `Completed`/`Failed`/`Skipped` checkpoints, and context snapshots):**
      - Checks `run_token.is_cancelled()` on every iteration; when cancelled, stops spawning new nodes, drains in-flight `JoinSet` tasks (preserving any sibling that already completed `Ok(resp)` as `Completed`!), marks remaining `Pending` nodes `Cancelled`/`Skipped`, sets run status `WorkflowStatus::Cancelled`, releases lease, and returns `Err(WorkflowError::Cancelled)`.
      - Spawns ready nodes while `in_flight.len() < config.max_parallel_nodes` and `!aborting`.
      - Processes completed `JoinSet` item (mapping `JoinError` panic/abort to `AgentError::Internal`):
        - On `Ok((attempt, execution_id, resp))`: atomically runs `context.merge_node_output(&node_id, output_key, &resp)` — if merge fails (`ContextError`), checkpoints `NodeStatus::Failed` (never `Completed`!) and treats as node failure; otherwise checkpoints `NodeStatus::Completed` (`output: Some(resp)`, `finished_at`) and saves `store.save_context_snapshot(run_id, context.snapshot())`!
        - On `Err((attempt, execution_id, err))`: checkpoints `NodeStatus::Failed` (or `Cancelled` if `run_token.is_cancelled()` / `AgentError::Cancelled`), records first failure. If `config.fail_fast`, calls `run_token.cancel()` and drains remaining in-flight tasks; if `!config.fail_fast`, marks all transitive `graph.descendants(&node_id)` as `NodeStatus::Skipped` (persisted via `upsert_node_execution`) and continues running unaffected branches!
      - Termination condition: once `ready_nodes` is empty and `in_flight` is empty:
        - If `run_token.is_cancelled()` (due to `parent_cancel`): mark remaining `Pending` nodes `Cancelled`, update run `WorkflowStatus::Cancelled`, return `Err(WorkflowError::Cancelled)`.
        - Else if any node failed: mark remaining `Pending` nodes `Skipped`, update run `WorkflowStatus::Failed`, return `Err(WorkflowError::NodeFailed { node_id, source })`.
        - Else (all nodes `Completed`): update run `WorkflowStatus::Completed`, return `Ok(WorkflowRunResult)`.

### 5.4 Apalis Worker Integration (`apalis_worker`)
- `WorkflowJob` (`Clone, Debug, PartialEq, Eq, Serialize, Deserialize`):
  - `{ pub run_id: WorkflowRunId, pub kind: WorkflowJobKind }` where `WorkflowJobKind: Start | Resume`.
- Handler `pub async fn handle_workflow_job(job: WorkflowJob, executor: Data<Arc<WorkflowExecutor>>, wrk: WorkerContext) -> Result<(), BoxDynError>`:
  - Spawns a lightweight shutdown-bridge watcher polling `wrk.is_shutting_down()` (every 25ms) that cancels a `worker_cancel: CancellationToken` passed to `executor.resume(&job.run_id, Some(worker_cancel.clone()))` so stopping the worker cancels active runs cooperatively.
  - Calls `executor.resume(&job.run_id, Some(worker_cancel)).await`:
    - `Ok(_)` -> `Ok(())`.
    - `Err(err)` if `err.is_terminal()` -> wraps in `apalis_core::error::AbortError::new(err)` (so `apalis-postgres` marks `Killed` instead of retrying 25 times!).
    - `Err(err)` if transient (`!err.is_terminal()`) -> returns `Err(Box::new(err))` so Apalis retries cleanly up to `max_attempts`.
- Helpers:
  - `build_task(job: WorkflowJob, max_attempts: usize) -> Task<WorkflowJob>` (sets `idempotency_key` to `job.run_id.as_str()` and explicit `max_attempts`, e.g., default `3`).
  - `enqueue_memory(storage: &mut apalis::prelude::MemoryStorage<WorkflowJob>, job: WorkflowJob) -> Result<(), WorkflowError>`
  - `build_memory_worker(...)` (injects `executor: Arc<WorkflowExecutor>` via `.data(executor)`).
  - `setup_postgres_queue(pool: &sqlx::PgPool) -> Result<(), WorkflowError>` (`apalis_postgres::PostgresStorage::setup(pool)`).
  - `postgres_storage(pool: &sqlx::PgPool, queue_name: &str)` -> returns `PostgresStorage<WorkflowJob>` with `Config::default().queue(queue_name).poll_interval(...)` or `.with_pubsub()` helper.
  - `enqueue_postgres(...)` & `build_postgres_worker(...)` (attaches `.with_pubsub()` or bounded poll interval so workers wake promptly without 30s heartbeat stalls).
  - `submit_workflow(...)`: creates run (`WorkflowStatus::Pending`) in `StateStore` and pushes `WorkflowJob { run_id, kind: WorkflowJobKind::Start }` onto the Apalis sink (returning `WorkflowRunId`; documents that `StateStore::list_stale_runs` sweeps runs stranded if crash occurs between `create_run` and `push`).
