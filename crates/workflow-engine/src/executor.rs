use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_core::{
    AgentError, AgentId, AgentRequest, AgentResponse, ExecutionId, ReconcileContext,
    ReconcileOutcome, ReconcileReason, Reconciler,
};
use agent_runtime::{AgentRuntime, ExecutionOptions};
use chrono::{DateTime, TimeDelta, Utc};
use context_manager::{ContextConfig, ContextError, ContextManager};
use serde::{Deserialize, Serialize};
use state_store::{
    push_attempt_capped, AttemptSummary, NodeExecutionRecord, NodeId, NodeStatus, StateError,
    StateStore, WorkflowCheckpoint, WorkflowRunId, WorkflowRunRecord, WorkflowStatus,
};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::error::WorkflowError;
use crate::graph::{WorkflowGraph, WorkflowNodeSpec};
use crate::retry::RetryPolicy;

#[derive(Clone, Debug)]
pub struct WorkflowExecutorConfig {
    pub worker_id: String,
    pub lease_ttl: Duration,
    pub max_parallel_nodes: usize,
    pub fail_fast: bool,
    pub retry_orphaned_without_reconciler: bool,
    pub default_retry_policy: RetryPolicy,
    pub context_config: ContextConfig,
    pub max_rendered_prompt_bytes: usize,
}

impl Default for WorkflowExecutorConfig {
    fn default() -> Self {
        Self {
            worker_id: format!("worker-{}", WorkflowRunId::new()),
            lease_ttl: Duration::from_secs(30),
            max_parallel_nodes: 4,
            fail_fast: true,
            retry_orphaned_without_reconciler: false,
            default_retry_policy: RetryPolicy::default(),
            context_config: ContextConfig::default(),
            max_rendered_prompt_bytes: 1024 * 1024,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkflowRunResult {
    pub run_id: WorkflowRunId,
    pub status: WorkflowStatus,
    pub node_outputs: BTreeMap<NodeId, AgentResponse>,
    pub context_snapshot: serde_json::Value,
}

#[derive(Clone)]
pub struct WorkflowExecutor {
    runtime: Arc<AgentRuntime>,
    store: Arc<dyn StateStore>,
    reconciler: Option<Arc<dyn Reconciler>>,
    config: WorkflowExecutorConfig,
}

impl std::fmt::Debug for WorkflowExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkflowExecutor")
            .field("config", &self.config)
            .field("has_reconciler", &self.reconciler.is_some())
            .finish_non_exhaustive()
    }
}

struct NodeTaskParams {
    run_id: WorkflowRunId,
    node_id: NodeId,
    agent_id: AgentId,
    rendered_prompt: String,
    recorded_prompt: String,
    prev_history: Vec<AttemptSummary>,
    prev_dropped: u32,
    system_prompt: Option<String>,
    metadata: BTreeMap<String, serde_json::Value>,
    idempotency_key: String,
    prev_attempt: u32,
    prev_execution_id: ExecutionId,
    policy: RetryPolicy,
    node_timeout: Option<Duration>,
    confirms_remote_cancel: bool,
    runtime: Arc<AgentRuntime>,
    store: Arc<dyn StateStore>,
    run_token: CancellationToken,
    lease_lost_token: CancellationToken,
}

enum NodeExecutionResult {
    Completed {
        attempt: u32,
        execution_id: ExecutionId,
        response: AgentResponse,
    },
    AgentFailed {
        attempt: u32,
        execution_id: ExecutionId,
        error: AgentError,
    },
    StateFailed(StateError),
}

struct NodeTaskOutcome {
    node_id: NodeId,
    result: NodeExecutionResult,
    attempt_history: Vec<AttemptSummary>,
    attempt_history_dropped: u32,
    started_at: Option<DateTime<Utc>>,
}

struct WorkerOutcome {
    node_id: NodeId,
    result: NodeExecutionResult,
}

struct LeaseGuard {
    store: Arc<dyn StateStore>,
    run_id: WorkflowRunId,
    worker_id: String,
    lease_ttl: Duration,
    last_renewed: Arc<Mutex<tokio::time::Instant>>,
    armed: bool,
    heartbeat_handle: Option<tokio::task::JoinHandle<()>>,
    lease_lost_token: CancellationToken,
    lease_conflict: Arc<Mutex<Option<StateError>>>,
}

impl LeaseGuard {
    fn acquire_and_start_heartbeat(
        store: Arc<dyn StateStore>,
        run_id: WorkflowRunId,
        worker_id: String,
        lease_ttl: Duration,
        acquired_at: tokio::time::Instant,
    ) -> Self {
        let lease_lost_token = CancellationToken::new();
        let lease_conflict = Arc::new(Mutex::new(None));
        let last_renewed = Arc::new(Mutex::new(acquired_at));

        let hb_store = Arc::clone(&store);
        let hb_run_id = run_id.clone();
        let hb_worker_id = worker_id.clone();
        let hb_lost = lease_lost_token.clone();
        let hb_conflict = Arc::clone(&lease_conflict);
        let hb_last_renewed = Arc::clone(&last_renewed);
        let interval_dur = (lease_ttl / 3).max(Duration::from_millis(10));

        let heartbeat_handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval_dur);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            let mut last_ok = acquired_at;
            loop {
                let deadline = last_ok + lease_ttl;
                tokio::select! {
                    biased;
                    _ = tokio::time::sleep_until(deadline) => {
                        *hb_conflict.lock().unwrap_or_else(|e| e.into_inner()) = Some(
                            StateError::Conflict(format!(
                                "run lease renewal timed out past TTL for run {hb_run_id} (worker {hb_worker_id})"
                            )),
                        );
                        hb_lost.cancel();
                        break;
                    }
                    _ = ticker.tick() => {
                        let attempt_started = tokio::time::Instant::now();
                        let res = tokio::select! {
                            biased;
                            _ = tokio::time::sleep_until(deadline) => {
                                *hb_conflict.lock().unwrap_or_else(|e| e.into_inner()) = Some(
                                    StateError::Conflict(format!(
                                        "run lease renewal exceeded TTL for run {hb_run_id} (worker {hb_worker_id})"
                                    )),
                                );
                                hb_lost.cancel();
                                break;
                            }
                            res = hb_store.acquire_run_lease(&hb_run_id, &hb_worker_id, lease_ttl) => res,
                        };
                        match res {
                            Ok(()) => {
                                last_ok = attempt_started;
                                *hb_last_renewed.lock().unwrap_or_else(|e| e.into_inner()) = attempt_started;
                            }
                            Err(err @ StateError::Conflict(_)) => {
                                *hb_conflict.lock().unwrap_or_else(|e| e.into_inner()) = Some(err);
                                hb_lost.cancel();
                                break;
                            }
                            Err(err) => {
                                if tokio::time::Instant::now() >= deadline {
                                    *hb_conflict.lock().unwrap_or_else(|e| e.into_inner()) = Some(
                                        StateError::Conflict(format!(
                                            "run lease renewal failed past TTL for run {hb_run_id} (worker {hb_worker_id}): {err}"
                                        )),
                                    );
                                    hb_lost.cancel();
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        });

        Self {
            store,
            run_id,
            worker_id,
            lease_ttl,
            last_renewed,
            armed: true,
            heartbeat_handle: Some(heartbeat_handle),
            lease_lost_token,
            lease_conflict,
        }
    }

    fn take_conflict(&self) -> Option<StateError> {
        self.lease_conflict
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn check_active(&self) -> Result<(), WorkflowError> {
        if let Some(conflict) = self.take_conflict() {
            return Err(WorkflowError::State(conflict));
        }
        if self.lease_lost_token.is_cancelled() {
            return Err(WorkflowError::State(StateError::Conflict(format!(
                "run lease for {} lost by worker {}",
                self.run_id, self.worker_id
            ))));
        }
        let expired = {
            let last = *self.last_renewed.lock().unwrap_or_else(|e| e.into_inner());
            last.elapsed() >= self.lease_ttl
        };
        if expired {
            let err = StateError::Conflict(format!(
                "run lease for {} expired before renewal (worker {})",
                self.run_id, self.worker_id
            ));
            *self
                .lease_conflict
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(err.clone());
            self.lease_lost_token.cancel();
            return Err(WorkflowError::State(err));
        }
        Ok(())
    }

    async fn release(mut self) {
        self.armed = false;
        if let Some(handle) = self.heartbeat_handle.take() {
            handle.abort();
            let _ = handle.await;
        }
        let _ = self
            .store
            .release_run_lease(&self.run_id, &self.worker_id)
            .await;
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.heartbeat_handle.take() {
            handle.abort();
        }
        if self.armed {
            self.armed = false;
            let store = Arc::clone(&self.store);
            let run_id = self.run_id.clone();
            let worker_id = self.worker_id.clone();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = store.release_run_lease(&run_id, &worker_id).await;
                });
            }
        }
    }
}

fn get_record<'a>(
    records_map: &'a BTreeMap<NodeId, NodeExecutionRecord>,
    node_id: &NodeId,
) -> Result<&'a NodeExecutionRecord, WorkflowError> {
    records_map.get(node_id).ok_or_else(|| {
        WorkflowError::State(StateError::NotFound(format!(
            "node execution record '{node_id}'"
        )))
    })
}

fn get_spec<'a>(
    node_specs: &'a HashMap<NodeId, WorkflowNodeSpec>,
    node_id: &NodeId,
) -> Result<&'a WorkflowNodeSpec, WorkflowError> {
    node_specs.get(node_id).ok_or_else(|| {
        WorkflowError::InvalidGraph(format!("node spec '{node_id}' missing from graph"))
    })
}

async fn cancel_and_drain(join_set: &mut JoinSet<NodeTaskOutcome>, run_token: &CancellationToken) {
    run_token.cancel();
    while join_set.join_next().await.is_some() {}
}

async fn check_lease_or_drain(
    lease_guard: &LeaseGuard,
    join_set: &mut JoinSet<NodeTaskOutcome>,
    run_token: &CancellationToken,
) -> Result<(), WorkflowError> {
    if let Err(err) = lease_guard.check_active() {
        cancel_and_drain(join_set, run_token).await;
        return Err(err);
    }
    Ok(())
}

async fn handle_loop_error(
    err: WorkflowError,
    lease_guard: &LeaseGuard,
    pending_state_err: &mut Option<StateError>,
    aborting: &mut bool,
    run_token: &CancellationToken,
    join_set: &mut JoinSet<NodeTaskOutcome>,
) -> Result<(), WorkflowError> {
    check_lease_or_drain(lease_guard, join_set, run_token).await?;
    match err {
        WorkflowError::State(s) if !matches!(s, StateError::Conflict(_)) => {
            pending_state_err.get_or_insert(s);
            *aborting = true;
            Ok(())
        }
        other => {
            cancel_and_drain(join_set, run_token).await;
            Err(other)
        }
    }
}

pub(crate) fn validate_initial_inputs(
    graph: &WorkflowGraph,
    context: &ContextManager,
) -> Result<(), WorkflowError> {
    let mut producer_keys = HashSet::new();
    for node in &graph.nodes {
        producer_keys.insert(format!("nodes.{}", node.node_id));
        if let Some(out_key) = &node.output_key {
            producer_keys.insert(out_key.clone());
        }
    }

    for node in &graph.nodes {
        for key in &node.input_keys {
            if !producer_keys.contains(key) && context.get(key).is_none() {
                return Err(WorkflowError::Context(ContextError::MissingKey(
                    key.clone(),
                )));
            }
        }
    }
    Ok(())
}

pub(crate) fn initial_node_records(
    run_id: &WorkflowRunId,
    graph: &WorkflowGraph,
) -> Vec<NodeExecutionRecord> {
    graph
        .nodes
        .iter()
        .map(|node| NodeExecutionRecord {
            run_id: run_id.clone(),
            node_id: node.node_id.clone(),
            execution_id: ExecutionId::new(),
            attempt: 0,
            status: NodeStatus::Pending,
            idempotency_key: format!("{run_id}:{}", node.node_id),
            output: None,
            error: None,
            started_at: None,
            finished_at: None,
            rendered_prompt: None,
            attempt_history: Vec::new(),
            attempt_history_dropped: 0,
        })
        .collect()
}

fn lease_deadline(now: DateTime<Utc>, lease_ttl: Duration) -> DateTime<Utc> {
    let delta = TimeDelta::from_std(lease_ttl).unwrap_or(TimeDelta::MAX);
    now.checked_add_signed(delta).unwrap_or(now)
}

fn terminal_result_from_checkpoint(
    checkpoint: WorkflowCheckpoint,
) -> Result<WorkflowRunResult, WorkflowError> {
    match checkpoint.run.status {
        WorkflowStatus::Completed => {
            let node_outputs = checkpoint
                .nodes
                .into_iter()
                .filter_map(|(node_id, rec)| rec.output.map(|out| (node_id, out)))
                .collect();
            Ok(WorkflowRunResult {
                run_id: checkpoint.run.run_id,
                status: WorkflowStatus::Completed,
                node_outputs,
                context_snapshot: checkpoint.context_snapshot,
            })
        }
        WorkflowStatus::Failed => {
            if let Some((node_id, source)) = checkpoint
                .nodes
                .into_iter()
                .filter(|(_, rec)| rec.status == NodeStatus::Failed)
                .find_map(|(node_id, rec)| rec.error.map(|err| (node_id, err)))
            {
                return Err(WorkflowError::NodeFailed { node_id, source });
            }
            if let Some(err) = checkpoint.run.error {
                return Err(WorkflowError::Agent(err));
            }
            Err(WorkflowError::Agent(AgentError::Internal(
                "workflow run failed".into(),
            )))
        }
        WorkflowStatus::Cancelled => Err(WorkflowError::Cancelled),
        WorkflowStatus::Pending | WorkflowStatus::Running => Err(WorkflowError::Agent(
            AgentError::Internal("unexpected non-terminal workflow status".into()),
        )),
    }
}

fn record_crashed_attempt(orphan: &mut NodeExecutionRecord) {
    let summary = AttemptSummary {
        attempt: orphan.attempt,
        execution_id: orphan.execution_id.clone(),
        status: NodeStatus::Failed,
        error: Some(AgentError::Internal(
            "interrupted: orphaned running attempt recovered after crash".into(),
        )),
        started_at: orphan.started_at,
        finished_at: Some(Utc::now()),
        usage: None,
        metadata: BTreeMap::new(),
    };
    orphan.push_attempt(summary);
}

fn truncate_recorded_prompt(prompt: &str, max_bytes: usize) -> String {
    if prompt.len() <= max_bytes {
        return prompt.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !prompt.is_char_boundary(end) {
        end -= 1;
    }
    format!(
        "{}…[truncated {} bytes]",
        &prompt[..end],
        prompt.len() - end
    )
}

async fn run_node_worker(mut params: NodeTaskParams) -> NodeTaskOutcome {
    let mut history = std::mem::take(&mut params.prev_history);
    let mut dropped = params.prev_dropped;
    let mut started_at = None;
    let WorkerOutcome { node_id, result } =
        run_node_attempts(params, &mut history, &mut dropped, &mut started_at).await;
    NodeTaskOutcome {
        node_id,
        result,
        attempt_history: history,
        attempt_history_dropped: dropped,
        started_at,
    }
}

async fn run_node_attempts(
    params: NodeTaskParams,
    history: &mut Vec<AttemptSummary>,
    dropped: &mut u32,
    latest_started_at: &mut Option<DateTime<Utc>>,
) -> WorkerOutcome {
    let NodeTaskParams {
        run_id,
        node_id,
        agent_id,
        rendered_prompt,
        recorded_prompt,
        prev_history: _,
        prev_dropped: _,
        system_prompt,
        metadata,
        idempotency_key,
        prev_attempt,
        prev_execution_id,
        policy,
        node_timeout,
        confirms_remote_cancel,
        runtime,
        store,
        run_token,
        lease_lost_token,
    } = params;

    if prev_attempt >= policy.max_attempts {
        return WorkerOutcome {
            node_id,
            result: NodeExecutionResult::AgentFailed {
                attempt: prev_attempt,
                execution_id: prev_execution_id,
                error: AgentError::Internal("max_attempts exhausted".into()),
            },
        };
    }

    let mut latest_attempt = prev_attempt;
    let mut latest_execution_id = prev_execution_id;
    let mut failed_prev: Option<AttemptSummary> = None;

    for attempt in (prev_attempt + 1)..=policy.max_attempts {
        if lease_lost_token.is_cancelled() {
            let msg = format!("run lease lost before attempt {attempt} for node {node_id}");
            return WorkerOutcome {
                node_id,
                result: NodeExecutionResult::StateFailed(StateError::Conflict(msg)),
            };
        }
        if run_token.is_cancelled() {
            return WorkerOutcome {
                node_id,
                result: NodeExecutionResult::AgentFailed {
                    attempt: latest_attempt,
                    execution_id: latest_execution_id,
                    error: AgentError::Cancelled,
                },
            };
        }
        if let Some(summary) = failed_prev.take() {
            push_attempt_capped(history, dropped, summary);
        }

        let execution_id = ExecutionId::new();
        let attempt_started_at = Utc::now();
        *latest_started_at = Some(attempt_started_at);
        let running_rec = NodeExecutionRecord {
            run_id: run_id.clone(),
            node_id: node_id.clone(),
            execution_id: execution_id.clone(),
            attempt,
            status: NodeStatus::Running,
            idempotency_key: idempotency_key.clone(),
            output: None,
            error: None,
            started_at: Some(attempt_started_at),
            finished_at: None,
            rendered_prompt: Some(recorded_prompt.clone()),
            attempt_history: history.clone(),
            attempt_history_dropped: *dropped,
        };
        if let Err(err) = store.upsert_node_execution(running_rec).await {
            return WorkerOutcome {
                node_id,
                result: NodeExecutionResult::StateFailed(err),
            };
        }
        latest_attempt = attempt;
        latest_execution_id = execution_id.clone();

        let request = AgentRequest {
            execution_id: execution_id.clone(),
            idempotency_key: Some(idempotency_key.clone()),
            prompt: rendered_prompt.clone(),
            system_prompt: system_prompt.clone(),
            metadata: metadata.clone(),
        };
        let options = ExecutionOptions {
            timeout_override: node_timeout,
            parent_cancel_token: Some(run_token.clone()),
        };

        match runtime
            .execute_with_options(&agent_id, request, options)
            .await
        {
            Ok(resp) => {
                return WorkerOutcome {
                    node_id,
                    result: NodeExecutionResult::Completed {
                        attempt,
                        execution_id,
                        response: resp,
                    },
                };
            }
            Err(err) => {
                if !run_token.is_cancelled()
                    && policy.should_retry(attempt, &err, confirms_remote_cancel)
                {
                    failed_prev = Some(AttemptSummary {
                        attempt,
                        execution_id: execution_id.clone(),
                        status: NodeStatus::Failed,
                        error: Some(err.clone()),
                        started_at: Some(attempt_started_at),
                        finished_at: Some(Utc::now()),
                        usage: None,
                        metadata: BTreeMap::new(),
                    });
                    let backoff = policy.backoff_for_attempt(attempt);
                    if !backoff.is_zero() {
                        tokio::select! {
                            biased;
                            _ = run_token.cancelled() => {
                                return WorkerOutcome {
                                    node_id,
                                    result: NodeExecutionResult::AgentFailed {
                                        attempt,
                                        execution_id,
                                        error: AgentError::Cancelled,
                                    },
                                };
                            }
                            _ = tokio::time::sleep(backoff) => {}
                        }
                    } else if run_token.is_cancelled() {
                        return WorkerOutcome {
                            node_id,
                            result: NodeExecutionResult::AgentFailed {
                                attempt,
                                execution_id,
                                error: AgentError::Cancelled,
                            },
                        };
                    }
                    continue;
                }
                return WorkerOutcome {
                    node_id,
                    result: NodeExecutionResult::AgentFailed {
                        attempt,
                        execution_id,
                        error: err,
                    },
                };
            }
        }
    }

    WorkerOutcome {
        node_id,
        result: NodeExecutionResult::AgentFailed {
            attempt: latest_attempt,
            execution_id: latest_execution_id,
            error: AgentError::Internal("retry loop terminated unexpectedly".into()),
        },
    }
}

impl WorkflowExecutor {
    pub fn new(
        runtime: Arc<AgentRuntime>,
        store: Arc<dyn StateStore>,
        config: WorkflowExecutorConfig,
    ) -> Result<Self, WorkflowError> {
        if config.worker_id.trim().is_empty() {
            return Err(WorkflowError::Agent(AgentError::InvalidRequest(
                "worker_id must not be empty".into(),
            )));
        }
        if config.lease_ttl.is_zero() {
            return Err(WorkflowError::Agent(AgentError::InvalidRequest(
                "lease_ttl must be greater than zero".into(),
            )));
        }
        if config.max_parallel_nodes == 0 {
            return Err(WorkflowError::Agent(AgentError::InvalidRequest(
                "max_parallel_nodes must be >= 1".into(),
            )));
        }
        config.default_retry_policy.validate()?;

        Ok(Self {
            runtime,
            store,
            reconciler: None,
            config,
        })
    }

    pub fn with_reconciler(mut self, reconciler: Arc<dyn Reconciler>) -> Self {
        self.reconciler = Some(reconciler);
        self
    }

    pub async fn start(
        &self,
        graph: WorkflowGraph,
        initial_context: BTreeMap<String, serde_json::Value>,
        parent_cancel: Option<CancellationToken>,
    ) -> Result<WorkflowRunResult, WorkflowError> {
        graph.validate()?;
        let context =
            ContextManager::from_initial(self.config.context_config.clone(), initial_context)?;
        validate_initial_inputs(&graph, &context)?;

        let run_id = WorkflowRunId::new();
        let graph_json = serde_json::to_value(&graph)
            .map_err(|e| WorkflowError::State(StateError::Serialization(e.to_string())))?;
        let now = Utc::now();
        let run = WorkflowRunRecord {
            run_id: run_id.clone(),
            workflow_name: graph.name.clone(),
            graph_json,
            status: WorkflowStatus::Running,
            lease_owner: Some(self.config.worker_id.clone()),
            lease_expires_at: Some(lease_deadline(now, self.config.lease_ttl)),
            created_at: now,
            updated_at: now,
            error: None,
        };
        let initial_nodes = initial_node_records(&run_id, &graph);
        let records_map: BTreeMap<NodeId, NodeExecutionRecord> = initial_nodes
            .iter()
            .cloned()
            .map(|rec| (rec.node_id.clone(), rec))
            .collect();

        let acquired_at = tokio::time::Instant::now();
        self.store
            .create_run(run, initial_nodes, context.snapshot())
            .await?;

        let lease_guard = LeaseGuard::acquire_and_start_heartbeat(
            Arc::clone(&self.store),
            run_id.clone(),
            self.config.worker_id.clone(),
            self.config.lease_ttl,
            acquired_at,
        );
        let outcome = self
            .execute_coordinator(
                run_id.clone(),
                graph,
                context,
                records_map,
                parent_cancel,
                &lease_guard,
            )
            .await;
        lease_guard.release().await;
        outcome
    }

    pub async fn resume(
        &self,
        run_id: &WorkflowRunId,
        parent_cancel: Option<CancellationToken>,
    ) -> Result<WorkflowRunResult, WorkflowError> {
        let pre_checkpoint = self.store.load_checkpoint(run_id).await?;
        let pre_graph: WorkflowGraph =
            serde_json::from_value(pre_checkpoint.run.graph_json.clone())
                .map_err(|e| WorkflowError::State(StateError::Serialization(e.to_string())))?;
        pre_graph.validate()?;

        if matches!(
            pre_checkpoint.run.status,
            WorkflowStatus::Completed | WorkflowStatus::Failed | WorkflowStatus::Cancelled
        ) {
            return terminal_result_from_checkpoint(pre_checkpoint);
        }

        let acquired_at = tokio::time::Instant::now();
        self.store
            .acquire_run_lease(run_id, &self.config.worker_id, self.config.lease_ttl)
            .await?;

        let lease_guard = LeaseGuard::acquire_and_start_heartbeat(
            Arc::clone(&self.store),
            run_id.clone(),
            self.config.worker_id.clone(),
            self.config.lease_ttl,
            acquired_at,
        );
        let outcome = self
            .resume_with_lease(run_id, parent_cancel, &lease_guard)
            .await;
        lease_guard.release().await;
        outcome
    }

    async fn resume_with_lease(
        &self,
        run_id: &WorkflowRunId,
        parent_cancel: Option<CancellationToken>,
        lease_guard: &LeaseGuard,
    ) -> Result<WorkflowRunResult, WorkflowError> {
        let checkpoint = self.store.load_checkpoint(run_id).await?;
        let graph: WorkflowGraph = serde_json::from_value(checkpoint.run.graph_json.clone())
            .map_err(|e| WorkflowError::State(StateError::Serialization(e.to_string())))?;
        graph.validate()?;

        if matches!(
            checkpoint.run.status,
            WorkflowStatus::Completed | WorkflowStatus::Failed | WorkflowStatus::Cancelled
        ) {
            return terminal_result_from_checkpoint(checkpoint);
        }

        let context = ContextManager::new(self.config.context_config.clone());
        context.restore(checkpoint.context_snapshot.clone())?;

        let node_specs: HashMap<NodeId, WorkflowNodeSpec> = graph
            .nodes
            .iter()
            .cloned()
            .map(|n| (n.node_id.clone(), n))
            .collect();
        let mut records_map = checkpoint.nodes;

        let mut repaired_snapshot = false;
        for node_id in graph.topological_order()? {
            if let Some(rec) = records_map.get(&node_id) {
                if rec.status == NodeStatus::Completed {
                    let spec = get_spec(&node_specs, &node_id)?;
                    let has_node_entry = context.get(&format!("nodes.{node_id}")).is_some();
                    let has_output_key = spec
                        .output_key
                        .as_deref()
                        .is_none_or(|k| context.get(k).is_some());
                    if !has_node_entry || !has_output_key {
                        if let Some(resp) = &rec.output {
                            context.merge_node_output(
                                node_id.as_str(),
                                spec.output_key.as_deref(),
                                resp,
                            )?;
                            repaired_snapshot = true;
                        } else {
                            return Err(WorkflowError::Context(ContextError::MissingKey(format!(
                                "nodes.{node_id}"
                            ))));
                        }
                    }
                }
            }
        }
        if repaired_snapshot {
            lease_guard.check_active()?;
            self.store
                .save_context_snapshot(run_id, context.snapshot())
                .await?;
        }

        validate_initial_inputs(&graph, &context)?;

        let orphans = self.store.list_orphaned_running_nodes(run_id).await?;
        for mut orphan in orphans {
            let spec = node_specs.get(&orphan.node_id).ok_or_else(|| {
                WorkflowError::InvalidGraph(format!(
                    "orphaned node '{}' missing from graph",
                    orphan.node_id
                ))
            })?;
            let policy = spec
                .retry_policy
                .clone()
                .unwrap_or_else(|| self.config.default_retry_policy.clone());

            let next_record = match &self.reconciler {
                Some(reconciler) => {
                    let reconcile_res = reconciler
                        .reconcile(ReconcileContext {
                            execution_id: orphan.execution_id.clone(),
                            agent_id: spec.agent_id.clone(),
                            idempotency_key: Some(orphan.idempotency_key.clone()),
                            metadata: spec.metadata.clone(),
                            reason: ReconcileReason::Orphaned,
                        })
                        .await;
                    match reconcile_res {
                        Ok(
                            ReconcileOutcome::ConfirmedStopped | ReconcileOutcome::Compensated(_),
                        ) => {
                            if orphan.attempt >= policy.max_attempts {
                                orphan.status = NodeStatus::Failed;
                                orphan.error = Some(AgentError::Internal(
                                    "max_attempts exhausted prior to crash recovery".into(),
                                ));
                                orphan.finished_at = Some(Utc::now());
                            } else {
                                record_crashed_attempt(&mut orphan);
                                orphan.status = NodeStatus::Pending;
                                orphan.error = None;
                                orphan.finished_at = None;
                            }
                            orphan
                        }
                        Ok(ReconcileOutcome::ManualInterventionRequired(msg)) => {
                            orphan.status = NodeStatus::Failed;
                            orphan.error = Some(AgentError::Internal(format!(
                                "manual intervention required: {msg}"
                            )));
                            orphan.finished_at = Some(Utc::now());
                            orphan
                        }
                        Err(err) => {
                            orphan.status = NodeStatus::Failed;
                            orphan.error = Some(err);
                            orphan.finished_at = Some(Utc::now());
                            orphan
                        }
                    }
                }
                None => {
                    if self.config.retry_orphaned_without_reconciler
                        && orphan.attempt < policy.max_attempts
                    {
                        record_crashed_attempt(&mut orphan);
                        orphan.status = NodeStatus::Pending;
                        orphan.error = None;
                        orphan.finished_at = None;
                    } else {
                        let msg = if orphan.attempt >= policy.max_attempts {
                            "max_attempts exhausted prior to crash recovery"
                        } else {
                            "orphaned running node cannot recover safely without Reconciler"
                        };
                        orphan.status = NodeStatus::Failed;
                        orphan.error = Some(AgentError::Internal(msg.into()));
                        orphan.finished_at = Some(Utc::now());
                    }
                    orphan
                }
            };

            lease_guard.check_active()?;
            self.store
                .upsert_node_execution(next_record.clone())
                .await?;
            records_map.insert(next_record.node_id.clone(), next_record);
        }

        lease_guard.check_active()?;
        self.store
            .update_run_status(run_id, WorkflowStatus::Running, None)
            .await?;

        self.execute_coordinator(
            run_id.clone(),
            graph,
            context,
            records_map,
            parent_cancel,
            lease_guard,
        )
        .await
    }

    async fn execute_coordinator(
        &self,
        run_id: WorkflowRunId,
        graph: WorkflowGraph,
        context: ContextManager,
        mut records_map: BTreeMap<NodeId, NodeExecutionRecord>,
        parent_cancel: Option<CancellationToken>,
        lease_guard: &LeaseGuard,
    ) -> Result<WorkflowRunResult, WorkflowError> {
        let node_specs: HashMap<NodeId, WorkflowNodeSpec> = graph
            .nodes
            .iter()
            .cloned()
            .map(|n| (n.node_id.clone(), n))
            .collect();

        let mut completed = HashSet::new();
        let mut terminal_non_ok = HashSet::new();
        let mut node_outputs = BTreeMap::new();
        let mut first_failure: Option<(NodeId, AgentError)> = None;
        let mut had_cancelled_node = false;

        for node_id in graph.topological_order()? {
            if let Some(rec) = records_map.get(&node_id) {
                match rec.status {
                    NodeStatus::Completed => {
                        completed.insert(node_id.clone());
                        if let Some(out) = &rec.output {
                            node_outputs.insert(node_id, out.clone());
                        }
                    }
                    NodeStatus::Failed => {
                        terminal_non_ok.insert(node_id.clone());
                        if first_failure.is_none() {
                            let err = rec.error.clone().unwrap_or_else(|| {
                                AgentError::Internal("node failed prior to resume".into())
                            });
                            first_failure = Some((node_id, err));
                        }
                    }
                    NodeStatus::Cancelled => {
                        terminal_non_ok.insert(node_id);
                        had_cancelled_node = true;
                    }
                    NodeStatus::Skipped => {
                        terminal_non_ok.insert(node_id);
                    }
                    NodeStatus::Pending | NodeStatus::Running => {}
                }
            }
        }

        if let Some((failed_id, source)) = &first_failure {
            if self.config.fail_fast {
                lease_guard.check_active()?;
                self.mark_remaining_pending(&mut records_map, NodeStatus::Skipped, None)
                    .await?;
                lease_guard.check_active()?;
                self.store
                    .update_run_status(&run_id, WorkflowStatus::Failed, Some(source.clone()))
                    .await?;
                return Err(WorkflowError::NodeFailed {
                    node_id: failed_id.clone(),
                    source: source.clone(),
                });
            }
        } else if had_cancelled_node {
            lease_guard.check_active()?;
            self.mark_remaining_pending(
                &mut records_map,
                NodeStatus::Cancelled,
                Some(AgentError::Cancelled),
            )
            .await?;
            lease_guard.check_active()?;
            self.store
                .update_run_status(
                    &run_id,
                    WorkflowStatus::Cancelled,
                    Some(AgentError::Cancelled),
                )
                .await?;
            return Err(WorkflowError::Cancelled);
        }

        let existing_non_ok: Vec<NodeId> = terminal_non_ok.iter().cloned().collect();
        for non_ok_id in existing_non_ok {
            lease_guard.check_active()?;
            self.cascade_skip_descendants(
                &graph,
                &non_ok_id,
                &completed,
                &HashSet::new(),
                &mut terminal_non_ok,
                &mut records_map,
            )
            .await?;
        }

        let run_token = parent_cancel
            .as_ref()
            .map(CancellationToken::child_token)
            .unwrap_or_default();
        let mut in_flight: HashSet<NodeId> = HashSet::new();
        let mut join_set: JoinSet<NodeTaskOutcome> = JoinSet::new();
        let mut task_to_node: HashMap<tokio::task::Id, NodeId> = HashMap::new();
        let mut aborting = run_token.is_cancelled() || lease_guard.lease_lost_token.is_cancelled();
        let mut pending_state_err: Option<StateError> = None;

        loop {
            if lease_guard.lease_lost_token.is_cancelled() {
                run_token.cancel();
                aborting = true;
            }
            if run_token.is_cancelled() {
                aborting = true;
            }

            if !aborting {
                let ready = graph.ready_nodes(&completed, &in_flight, &terminal_non_ok);
                for node_id in ready {
                    if in_flight.len() >= self.config.max_parallel_nodes {
                        break;
                    }
                    let spec = match get_spec(&node_specs, &node_id) {
                        Ok(spec) => spec,
                        Err(err) => {
                            cancel_and_drain(&mut join_set, &run_token).await;
                            return Err(err);
                        }
                    };
                    let inputs = match context.resolve_inputs(&spec.input_keys) {
                        Ok(inputs) => inputs,
                        Err(err) => {
                            let agent_err = AgentError::Internal(err.to_string());
                            check_lease_or_drain(lease_guard, &mut join_set, &run_token).await?;
                            if let Err(err) = self
                                .record_coordinator_node_failure(
                                    &node_id,
                                    agent_err.clone(),
                                    &mut records_map,
                                    &mut terminal_non_ok,
                                    &mut first_failure,
                                )
                                .await
                            {
                                handle_loop_error(
                                    err,
                                    lease_guard,
                                    &mut pending_state_err,
                                    &mut aborting,
                                    &run_token,
                                    &mut join_set,
                                )
                                .await?;
                                break;
                            }
                            if self.config.fail_fast {
                                aborting = true;
                                run_token.cancel();
                                break;
                            } else {
                                check_lease_or_drain(lease_guard, &mut join_set, &run_token)
                                    .await?;
                                if let Err(err) = self
                                    .cascade_skip_descendants(
                                        &graph,
                                        &node_id,
                                        &completed,
                                        &in_flight,
                                        &mut terminal_non_ok,
                                        &mut records_map,
                                    )
                                    .await
                                {
                                    handle_loop_error(
                                        err,
                                        lease_guard,
                                        &mut pending_state_err,
                                        &mut aborting,
                                        &run_token,
                                        &mut join_set,
                                    )
                                    .await?;
                                    break;
                                }
                                continue;
                            }
                        }
                    };
                    let rendered_prompt =
                        match ContextManager::render_prompt(&spec.prompt_template, &inputs) {
                            Ok(p) => p,
                            Err(err) => {
                                let agent_err = AgentError::Internal(err.to_string());
                                check_lease_or_drain(lease_guard, &mut join_set, &run_token)
                                    .await?;
                                if let Err(err) = self
                                    .record_coordinator_node_failure(
                                        &node_id,
                                        agent_err,
                                        &mut records_map,
                                        &mut terminal_non_ok,
                                        &mut first_failure,
                                    )
                                    .await
                                {
                                    handle_loop_error(
                                        err,
                                        lease_guard,
                                        &mut pending_state_err,
                                        &mut aborting,
                                        &run_token,
                                        &mut join_set,
                                    )
                                    .await?;
                                    break;
                                }
                                if self.config.fail_fast {
                                    aborting = true;
                                    run_token.cancel();
                                    break;
                                } else {
                                    check_lease_or_drain(lease_guard, &mut join_set, &run_token)
                                        .await?;
                                    if let Err(err) = self
                                        .cascade_skip_descendants(
                                            &graph,
                                            &node_id,
                                            &completed,
                                            &in_flight,
                                            &mut terminal_non_ok,
                                            &mut records_map,
                                        )
                                        .await
                                    {
                                        handle_loop_error(
                                            err,
                                            lease_guard,
                                            &mut pending_state_err,
                                            &mut aborting,
                                            &run_token,
                                            &mut join_set,
                                        )
                                        .await?;
                                        break;
                                    }
                                    continue;
                                }
                            }
                        };

                    let rec = match get_record(&records_map, &node_id) {
                        Ok(rec) => rec,
                        Err(err) => {
                            cancel_and_drain(&mut join_set, &run_token).await;
                            return Err(err);
                        }
                    };
                    let policy = spec
                        .retry_policy
                        .clone()
                        .unwrap_or_else(|| self.config.default_retry_policy.clone());
                    let confirms_remote_cancel = self
                        .runtime
                        .registry()
                        .get(&spec.agent_id)
                        .map(|a| a.capabilities().confirms_remote_cancel)
                        .unwrap_or(false);

                    let recorded_prompt = truncate_recorded_prompt(
                        &rendered_prompt,
                        self.config.max_rendered_prompt_bytes,
                    );
                    let params = NodeTaskParams {
                        run_id: run_id.clone(),
                        node_id: node_id.clone(),
                        agent_id: spec.agent_id.clone(),
                        rendered_prompt,
                        recorded_prompt: recorded_prompt.clone(),
                        prev_history: rec.attempt_history.clone(),
                        prev_dropped: rec.attempt_history_dropped,
                        system_prompt: spec.system_prompt.clone(),
                        metadata: spec.metadata.clone(),
                        idempotency_key: rec.idempotency_key.clone(),
                        prev_attempt: rec.attempt,
                        prev_execution_id: rec.execution_id.clone(),
                        policy,
                        node_timeout: spec.timeout,
                        confirms_remote_cancel,
                        runtime: Arc::clone(&self.runtime),
                        store: Arc::clone(&self.store),
                        run_token: run_token.clone(),
                        lease_lost_token: lease_guard.lease_lost_token.clone(),
                    };

                    if let Some(entry) = records_map.get_mut(&node_id) {
                        entry.rendered_prompt = Some(recorded_prompt);
                    }
                    in_flight.insert(node_id.clone());
                    let abort_handle = join_set.spawn(run_node_worker(params));
                    task_to_node.insert(abort_handle.id(), node_id);
                }
            }

            if in_flight.is_empty() {
                break;
            }

            let joined = tokio::select! {
                biased;
                _ = lease_guard.lease_lost_token.cancelled(), if !run_token.is_cancelled() => {
                    aborting = true;
                    run_token.cancel();
                    continue;
                }
                _ = run_token.cancelled(), if !aborting => {
                    aborting = true;
                    continue;
                }
                item = join_set.join_next() => item,
            };

            let Some(joined) = joined else {
                break;
            };

            if lease_guard.lease_lost_token.is_cancelled() {
                run_token.cancel();
                aborting = true;
                if let Ok(outcome) = &joined {
                    in_flight.remove(&outcome.node_id);
                    task_to_node.retain(|_, nid| nid != &outcome.node_id);
                } else if let Err(join_err) = &joined {
                    if let Some(node_id) = task_to_node.remove(&join_err.id()) {
                        in_flight.remove(&node_id);
                    }
                }
                continue;
            }

            match joined {
                Ok(outcome) => {
                    let node_id = outcome.node_id;
                    let attempt_history = outcome.attempt_history;
                    let attempt_history_dropped = outcome.attempt_history_dropped;
                    let attempt_started_at = outcome.started_at;
                    in_flight.remove(&node_id);
                    task_to_node.retain(|_, nid| nid != &node_id);

                    match outcome.result {
                        NodeExecutionResult::Completed {
                            attempt,
                            execution_id,
                            response: resp,
                        } => {
                            let spec = match get_spec(&node_specs, &node_id) {
                                Ok(spec) => spec,
                                Err(err) => {
                                    cancel_and_drain(&mut join_set, &run_token).await;
                                    return Err(err);
                                }
                            };
                            let prev_rec = match get_record(&records_map, &node_id) {
                                Ok(rec) => rec.clone(),
                                Err(err) => {
                                    cancel_and_drain(&mut join_set, &run_token).await;
                                    return Err(err);
                                }
                            };
                            if let Err(ctx_err) = context.merge_node_output(
                                node_id.as_str(),
                                spec.output_key.as_deref(),
                                &resp,
                            ) {
                                let err = AgentError::Internal(ctx_err.to_string());
                                let failed_rec = NodeExecutionRecord {
                                    run_id: run_id.clone(),
                                    node_id: node_id.clone(),
                                    execution_id,
                                    attempt,
                                    status: NodeStatus::Failed,
                                    idempotency_key: prev_rec.idempotency_key.clone(),
                                    output: Some(resp.clone()),
                                    error: Some(err.clone()),
                                    started_at: attempt_started_at
                                        .or(prev_rec.started_at)
                                        .or_else(|| Some(Utc::now())),
                                    finished_at: Some(Utc::now()),
                                    rendered_prompt: prev_rec.rendered_prompt.clone(),
                                    attempt_history: attempt_history.clone(),
                                    attempt_history_dropped,
                                };
                                check_lease_or_drain(lease_guard, &mut join_set, &run_token)
                                    .await?;
                                if let Err(state_err) =
                                    self.store.upsert_node_execution(failed_rec.clone()).await
                                {
                                    handle_loop_error(
                                        WorkflowError::State(state_err),
                                        lease_guard,
                                        &mut pending_state_err,
                                        &mut aborting,
                                        &run_token,
                                        &mut join_set,
                                    )
                                    .await?;
                                    continue;
                                }
                                records_map.insert(node_id.clone(), failed_rec);
                                terminal_non_ok.insert(node_id.clone());
                                if first_failure.is_none() {
                                    first_failure = Some((node_id.clone(), err));
                                }
                                if self.config.fail_fast {
                                    aborting = true;
                                    run_token.cancel();
                                } else {
                                    check_lease_or_drain(lease_guard, &mut join_set, &run_token)
                                        .await?;
                                    if let Err(err) = self
                                        .cascade_skip_descendants(
                                            &graph,
                                            &node_id,
                                            &completed,
                                            &in_flight,
                                            &mut terminal_non_ok,
                                            &mut records_map,
                                        )
                                        .await
                                    {
                                        handle_loop_error(
                                            err,
                                            lease_guard,
                                            &mut pending_state_err,
                                            &mut aborting,
                                            &run_token,
                                            &mut join_set,
                                        )
                                        .await?;
                                    }
                                }
                                continue;
                            }

                            let completed_rec = NodeExecutionRecord {
                                run_id: run_id.clone(),
                                node_id: node_id.clone(),
                                execution_id,
                                attempt,
                                status: NodeStatus::Completed,
                                idempotency_key: prev_rec.idempotency_key.clone(),
                                output: Some(resp.clone()),
                                error: None,
                                started_at: attempt_started_at
                                    .or(prev_rec.started_at)
                                    .or_else(|| Some(Utc::now())),
                                finished_at: Some(Utc::now()),
                                rendered_prompt: prev_rec.rendered_prompt.clone(),
                                attempt_history: attempt_history.clone(),
                                attempt_history_dropped,
                            };
                            check_lease_or_drain(lease_guard, &mut join_set, &run_token).await?;
                            if let Err(state_err) = self
                                .store
                                .upsert_node_execution(completed_rec.clone())
                                .await
                            {
                                handle_loop_error(
                                    WorkflowError::State(state_err),
                                    lease_guard,
                                    &mut pending_state_err,
                                    &mut aborting,
                                    &run_token,
                                    &mut join_set,
                                )
                                .await?;
                                continue;
                            }
                            records_map.insert(node_id.clone(), completed_rec);
                            completed.insert(node_id.clone());
                            node_outputs.insert(node_id, resp);

                            check_lease_or_drain(lease_guard, &mut join_set, &run_token).await?;
                            if let Err(state_err) = self
                                .store
                                .save_context_snapshot(&run_id, context.snapshot())
                                .await
                            {
                                handle_loop_error(
                                    WorkflowError::State(state_err),
                                    lease_guard,
                                    &mut pending_state_err,
                                    &mut aborting,
                                    &run_token,
                                    &mut join_set,
                                )
                                .await?;
                            }
                        }
                        NodeExecutionResult::AgentFailed {
                            attempt,
                            execution_id,
                            error: err,
                        } => {
                            let prev_rec = match get_record(&records_map, &node_id) {
                                Ok(rec) => rec.clone(),
                                Err(err) => {
                                    cancel_and_drain(&mut join_set, &run_token).await;
                                    return Err(err);
                                }
                            };
                            let is_cancel =
                                matches!(err, AgentError::Cancelled) && run_token.is_cancelled();
                            let status = if is_cancel {
                                NodeStatus::Cancelled
                            } else {
                                NodeStatus::Failed
                            };
                            let term_rec = NodeExecutionRecord {
                                run_id: run_id.clone(),
                                node_id: node_id.clone(),
                                execution_id,
                                attempt,
                                status,
                                idempotency_key: prev_rec.idempotency_key.clone(),
                                output: None,
                                error: Some(err.clone()),
                                started_at: attempt_started_at
                                    .or(prev_rec.started_at)
                                    .or_else(|| Some(Utc::now())),
                                finished_at: Some(Utc::now()),
                                rendered_prompt: prev_rec.rendered_prompt.clone(),
                                attempt_history: attempt_history.clone(),
                                attempt_history_dropped,
                            };
                            check_lease_or_drain(lease_guard, &mut join_set, &run_token).await?;
                            if let Err(state_err) =
                                self.store.upsert_node_execution(term_rec.clone()).await
                            {
                                handle_loop_error(
                                    WorkflowError::State(state_err),
                                    lease_guard,
                                    &mut pending_state_err,
                                    &mut aborting,
                                    &run_token,
                                    &mut join_set,
                                )
                                .await?;
                                continue;
                            }
                            records_map.insert(node_id.clone(), term_rec);
                            terminal_non_ok.insert(node_id.clone());

                            if is_cancel {
                                had_cancelled_node = true;
                            } else {
                                if first_failure.is_none() {
                                    first_failure = Some((node_id.clone(), err));
                                }
                                if self.config.fail_fast {
                                    aborting = true;
                                    run_token.cancel();
                                } else {
                                    check_lease_or_drain(lease_guard, &mut join_set, &run_token)
                                        .await?;
                                    if let Err(err) = self
                                        .cascade_skip_descendants(
                                            &graph,
                                            &node_id,
                                            &completed,
                                            &in_flight,
                                            &mut terminal_non_ok,
                                            &mut records_map,
                                        )
                                        .await
                                    {
                                        handle_loop_error(
                                            err,
                                            lease_guard,
                                            &mut pending_state_err,
                                            &mut aborting,
                                            &run_token,
                                            &mut join_set,
                                        )
                                        .await?;
                                    }
                                }
                            }
                        }
                        NodeExecutionResult::StateFailed(state_err) => {
                            handle_loop_error(
                                WorkflowError::State(state_err),
                                lease_guard,
                                &mut pending_state_err,
                                &mut aborting,
                                &run_token,
                                &mut join_set,
                            )
                            .await?;
                        }
                    }
                }
                Err(join_err) => {
                    let task_id = join_err.id();
                    if let Some(node_id) = task_to_node.remove(&task_id) {
                        in_flight.remove(&node_id);
                        let err = AgentError::Internal(format!("worker task failed: {join_err}"));
                        check_lease_or_drain(lease_guard, &mut join_set, &run_token).await?;
                        // Refresh from store because the worker may have incremented `attempt` before panicking.
                        let latest = match self.store.list_node_executions(&run_id).await {
                            Ok(rows) => rows.into_iter().find(|r| r.node_id == node_id),
                            Err(state_err) => {
                                handle_loop_error(
                                    WorkflowError::State(state_err),
                                    lease_guard,
                                    &mut pending_state_err,
                                    &mut aborting,
                                    &run_token,
                                    &mut join_set,
                                )
                                .await?;
                                continue;
                            }
                        };
                        if let Some(latest_rec) = latest {
                            records_map.insert(node_id.clone(), latest_rec);
                        }
                        if let Err(err) = self
                            .record_coordinator_node_failure(
                                &node_id,
                                err,
                                &mut records_map,
                                &mut terminal_non_ok,
                                &mut first_failure,
                            )
                            .await
                        {
                            handle_loop_error(
                                err,
                                lease_guard,
                                &mut pending_state_err,
                                &mut aborting,
                                &run_token,
                                &mut join_set,
                            )
                            .await?;
                            continue;
                        }
                        if self.config.fail_fast {
                            aborting = true;
                            run_token.cancel();
                        } else {
                            check_lease_or_drain(lease_guard, &mut join_set, &run_token).await?;
                            if let Err(err) = self
                                .cascade_skip_descendants(
                                    &graph,
                                    &node_id,
                                    &completed,
                                    &in_flight,
                                    &mut terminal_non_ok,
                                    &mut records_map,
                                )
                                .await
                            {
                                handle_loop_error(
                                    err,
                                    lease_guard,
                                    &mut pending_state_err,
                                    &mut aborting,
                                    &run_token,
                                    &mut join_set,
                                )
                                .await?;
                            }
                        }
                    }
                }
            }
        }

        lease_guard.check_active()?;
        if let Some(state_err) = pending_state_err {
            return Err(WorkflowError::State(state_err));
        }

        let parent_cancelled = parent_cancel
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled);

        if parent_cancelled {
            self.mark_remaining_pending(
                &mut records_map,
                NodeStatus::Cancelled,
                Some(AgentError::Cancelled),
            )
            .await?;
            lease_guard.check_active()?;
            self.store
                .update_run_status(
                    &run_id,
                    WorkflowStatus::Cancelled,
                    Some(AgentError::Cancelled),
                )
                .await?;
            return Err(WorkflowError::Cancelled);
        }

        if let Some((node_id, source)) = first_failure {
            self.mark_remaining_pending(&mut records_map, NodeStatus::Skipped, None)
                .await?;
            lease_guard.check_active()?;
            self.store
                .update_run_status(&run_id, WorkflowStatus::Failed, Some(source.clone()))
                .await?;
            return Err(WorkflowError::NodeFailed { node_id, source });
        }

        if had_cancelled_node || run_token.is_cancelled() {
            self.mark_remaining_pending(
                &mut records_map,
                NodeStatus::Cancelled,
                Some(AgentError::Cancelled),
            )
            .await?;
            lease_guard.check_active()?;
            self.store
                .update_run_status(
                    &run_id,
                    WorkflowStatus::Cancelled,
                    Some(AgentError::Cancelled),
                )
                .await?;
            return Err(WorkflowError::Cancelled);
        }

        lease_guard.check_active()?;
        self.store
            .update_run_status(&run_id, WorkflowStatus::Completed, None)
            .await?;

        Ok(WorkflowRunResult {
            run_id,
            status: WorkflowStatus::Completed,
            node_outputs,
            context_snapshot: context.snapshot(),
        })
    }

    async fn record_coordinator_node_failure(
        &self,
        node_id: &NodeId,
        err: AgentError,
        records_map: &mut BTreeMap<NodeId, NodeExecutionRecord>,
        terminal_non_ok: &mut HashSet<NodeId>,
        first_failure: &mut Option<(NodeId, AgentError)>,
    ) -> Result<(), WorkflowError> {
        let prev = get_record(records_map, node_id)?.clone();
        let failed = NodeExecutionRecord {
            status: NodeStatus::Failed,
            output: None,
            error: Some(err.clone()),
            finished_at: Some(Utc::now()),
            ..prev
        };
        self.store.upsert_node_execution(failed.clone()).await?;
        records_map.insert(node_id.clone(), failed);
        terminal_non_ok.insert(node_id.clone());
        if first_failure.is_none() {
            *first_failure = Some((node_id.clone(), err));
        }
        Ok(())
    }

    async fn cascade_skip_descendants(
        &self,
        graph: &WorkflowGraph,
        root: &NodeId,
        completed: &HashSet<NodeId>,
        in_flight: &HashSet<NodeId>,
        terminal_non_ok: &mut HashSet<NodeId>,
        records_map: &mut BTreeMap<NodeId, NodeExecutionRecord>,
    ) -> Result<(), WorkflowError> {
        for desc in graph.descendants(root) {
            if completed.contains(&desc)
                || in_flight.contains(&desc)
                || terminal_non_ok.contains(&desc)
            {
                continue;
            }
            if let Some(prev) = records_map.get(&desc).cloned() {
                if prev.status == NodeStatus::Pending {
                    let skipped = NodeExecutionRecord {
                        status: NodeStatus::Skipped,
                        finished_at: Some(Utc::now()),
                        ..prev
                    };
                    self.store.upsert_node_execution(skipped.clone()).await?;
                    records_map.insert(desc.clone(), skipped);
                }
            }
            terminal_non_ok.insert(desc);
        }
        Ok(())
    }

    async fn mark_remaining_pending(
        &self,
        records_map: &mut BTreeMap<NodeId, NodeExecutionRecord>,
        target_status: NodeStatus,
        error: Option<AgentError>,
    ) -> Result<(), WorkflowError> {
        let pending_ids: Vec<NodeId> = records_map
            .iter()
            .filter(|(_, rec)| rec.status == NodeStatus::Pending)
            .map(|(id, _)| id.clone())
            .collect();

        for node_id in pending_ids {
            let prev = get_record(records_map, &node_id)?.clone();
            let updated = NodeExecutionRecord {
                status: target_status,
                error: error.clone(),
                finished_at: Some(Utc::now()),
                ..prev
            };
            self.store.upsert_node_execution(updated.clone()).await?;
            records_map.insert(node_id, updated);
        }
        Ok(())
    }
}
