use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use agent_adapter_a2a::{A2aAdapter, A2aAdapterConfig};
use agent_core::{AgentAdapter, AgentError};
use agent_native_worker::JobEnqueuer;
use agent_runtime::AgentRuntime;
use context_manager::ContextConfig;
use policy_engine::{AuditEvent, AuditSink, BudgetTracker, InteractiveApprovalGate, PolicyError};
use state_store::{StateStore, WorkflowRunId};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tool_gateway::ToolGateway;
use workflow_engine::{
    prepare_pending_run, WorkflowExecutor, WorkflowGraph, WorkflowJob, WorkflowJobKind,
};
use workflow_planner::GoalRunner;

use crate::{BearerAuth, Metrics, ServerConfig, ServerError};

#[async_trait::async_trait]
trait QueueEnqueuer: Send + Sync {
    async fn enqueue(&self, job: WorkflowJob, key: &str) -> Result<(), ServerError>;
}

#[async_trait::async_trait]
pub trait A2aConnector: Send + Sync {
    async fn connect(&self, config: A2aAdapterConfig) -> Result<Arc<dyn AgentAdapter>, AgentError>;
}

#[derive(Debug, Default)]
pub struct DefaultA2aConnector;

#[async_trait::async_trait]
impl A2aConnector for DefaultA2aConnector {
    async fn connect(&self, config: A2aAdapterConfig) -> Result<Arc<dyn AgentAdapter>, AgentError> {
        Ok(Arc::new(A2aAdapter::discover_and_connect(config).await?))
    }
}

#[async_trait::async_trait]
impl<T> QueueEnqueuer for T
where
    T: JobEnqueuer + Send + Sync,
{
    async fn enqueue(&self, job: WorkflowJob, key: &str) -> Result<(), ServerError> {
        self.enqueue_recovery(job, key)
            .await
            .map_err(|error| ServerError::Dispatch(error.to_string()))
    }
}

#[derive(Clone)]
pub struct WorkflowDispatcher {
    store: Arc<dyn StateStore>,
    context_config: ContextConfig,
    active_runs: Arc<ActiveRuns>,
    mode: DispatcherMode,
}

#[derive(Clone)]
enum DispatcherMode {
    Direct(Arc<WorkflowExecutor>),
    Queue(Arc<dyn QueueEnqueuer>),
}

impl std::fmt::Debug for WorkflowDispatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkflowDispatcher")
            .field(
                "mode",
                &match self.mode {
                    DispatcherMode::Direct(_) => "direct",
                    DispatcherMode::Queue(_) => "queue",
                },
            )
            .field("active_runs", &self.active_runs.len())
            .finish_non_exhaustive()
    }
}

impl WorkflowDispatcher {
    pub fn direct(
        executor: Arc<WorkflowExecutor>,
        store: Arc<dyn StateStore>,
        context_config: ContextConfig,
        capacity: usize,
    ) -> Self {
        Self {
            store,
            context_config,
            active_runs: ActiveRuns::new(capacity),
            mode: DispatcherMode::Direct(executor),
        }
    }

    pub fn queue<E>(
        enqueuer: E,
        store: Arc<dyn StateStore>,
        context_config: ContextConfig,
        capacity: usize,
    ) -> Self
    where
        E: JobEnqueuer + Send + Sync,
    {
        Self {
            store,
            context_config,
            active_runs: ActiveRuns::new(capacity),
            mode: DispatcherMode::Queue(Arc::new(enqueuer)),
        }
    }

    pub fn active_runs(&self) -> &Arc<ActiveRuns> {
        &self.active_runs
    }

    pub async fn submit(
        &self,
        graph: WorkflowGraph,
        initial_context: BTreeMap<String, serde_json::Value>,
    ) -> Result<WorkflowRunId, ServerError> {
        let mut slot = match self.mode {
            DispatcherMode::Direct(_) => self.active_runs.try_reserve(),
            DispatcherMode::Queue(_) => Some(
                self.active_runs
                    .try_reserve()
                    .ok_or(ServerError::Capacity)?,
            ),
        }
        .ok_or(ServerError::Capacity)?;
        let run_id = prepare_pending_run(
            self.store.as_ref(),
            &graph,
            initial_context,
            &self.context_config,
        )
        .await
        .map_err(ServerError::Workflow)?;
        match &self.mode {
            DispatcherMode::Direct(executor) => {
                let token = slot.activate(run_id.clone());
                let executor = Arc::clone(executor);
                let task_run_id = run_id.clone();
                tokio::spawn(async move {
                    let _slot = slot;
                    if let Err(error) = executor.resume(&task_run_id, Some(token)).await {
                        tracing::warn!(run_id = %task_run_id, error = %error, "direct workflow failed");
                    }
                });
            }
            DispatcherMode::Queue(enqueuer) => {
                let key = format!("server-submit-{run_id}");
                let result = enqueuer
                    .enqueue(
                        WorkflowJob {
                            run_id: run_id.clone(),
                            kind: WorkflowJobKind::Start,
                        },
                        &key,
                    )
                    .await;
                drop(slot);
                result?;
            }
        }
        Ok(run_id)
    }
}

pub struct ServerState {
    pub config: ServerConfig,
    pub auth: BearerAuth,
    pub runtime: Arc<AgentRuntime>,
    pub store: Arc<dyn StateStore>,
    pub dispatcher: WorkflowDispatcher,
    pub a2a_connector: Arc<dyn A2aConnector>,
    pub goal_runner: Option<Arc<GoalRunner>>,
    pub approval_gate: Option<Arc<InteractiveApprovalGate>>,
    pub budget: Option<Arc<BudgetTracker>>,
    pub audit_log: Option<Arc<ServerAuditLog>>,
    pub tool_gateway: Option<Arc<ToolGateway>>,
    pub metrics: Arc<Metrics>,
    pub sse_permits: Arc<Semaphore>,
    pub record_permits: Arc<Semaphore>,
    ready: AtomicBool,
}

impl std::fmt::Debug for ServerState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerState")
            .field("config", &self.config)
            .field("dispatcher", &self.dispatcher)
            .field("ready", &self.is_ready())
            .finish_non_exhaustive()
    }
}

impl ServerState {
    pub fn new(
        config: ServerConfig,
        runtime: Arc<AgentRuntime>,
        store: Arc<dyn StateStore>,
        dispatcher: WorkflowDispatcher,
    ) -> Result<Self, ServerError> {
        config.validate()?;
        let auth = BearerAuth::new(config.api_token.as_deref());
        Ok(Self {
            sse_permits: Arc::new(Semaphore::new(config.max_sse_subscribers)),
            record_permits: Arc::new(Semaphore::new(config.max_concurrent_record_builds)),
            config,
            auth,
            runtime,
            store,
            dispatcher,
            a2a_connector: Arc::new(DefaultA2aConnector),
            goal_runner: None,
            approval_gate: None,
            budget: None,
            audit_log: None,
            tool_gateway: None,
            metrics: Arc::new(Metrics::default()),
            ready: AtomicBool::new(true),
        })
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }

    pub fn with_goal_runner(mut self, runner: Arc<GoalRunner>) -> Self {
        self.goal_runner = Some(runner);
        self
    }

    pub fn with_a2a_connector(mut self, connector: Arc<dyn A2aConnector>) -> Self {
        self.a2a_connector = connector;
        self
    }

    pub fn with_governance(
        mut self,
        approval_gate: Arc<InteractiveApprovalGate>,
        budget: Arc<BudgetTracker>,
        audit_log: Arc<ServerAuditLog>,
    ) -> Self {
        self.approval_gate = Some(approval_gate);
        self.budget = Some(budget);
        self.audit_log = Some(audit_log);
        self
    }

    pub fn with_tool_gateway(mut self, gateway: Arc<ToolGateway>) -> Self {
        self.tool_gateway = Some(gateway);
        self
    }
}

#[derive(Debug)]
pub struct ActiveRuns {
    capacity: usize,
    inner: Mutex<ActiveRunsInner>,
}

#[derive(Debug, Default)]
struct ActiveRunsInner {
    reserved: usize,
    runs: HashMap<WorkflowRunId, CancellationToken>,
}

#[derive(Debug)]
pub struct RunSlot {
    owner: Arc<ActiveRuns>,
    run_id: Option<WorkflowRunId>,
}

impl ActiveRuns {
    pub fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            capacity,
            inner: Mutex::new(ActiveRunsInner::default()),
        })
    }

    pub fn try_reserve(self: &Arc<Self>) -> Option<RunSlot> {
        let mut inner = lock(&self.inner);
        if inner.reserved >= self.capacity {
            return None;
        }
        inner.reserved += 1;
        Some(RunSlot {
            owner: Arc::clone(self),
            run_id: None,
        })
    }

    pub fn cancel(&self, run_id: &WorkflowRunId) -> bool {
        match lock(&self.inner).runs.get(run_id) {
            Some(token) => {
                token.cancel();
                true
            }
            None => false,
        }
    }

    pub fn cancel_all(&self) {
        for token in lock(&self.inner).runs.values() {
            token.cancel();
        }
    }

    pub fn contains(&self, run_id: &WorkflowRunId) -> bool {
        lock(&self.inner).runs.contains_key(run_id)
    }

    pub fn len(&self) -> usize {
        lock(&self.inner).reserved
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl RunSlot {
    pub fn activate(&mut self, run_id: WorkflowRunId) -> CancellationToken {
        let token = CancellationToken::new();
        lock(&self.owner.inner)
            .runs
            .insert(run_id.clone(), token.clone());
        self.run_id = Some(run_id);
        token
    }
}

impl Drop for RunSlot {
    fn drop(&mut self) {
        let mut inner = lock(&self.owner.inner);
        inner.reserved = inner.reserved.saturating_sub(1);
        if let Some(run_id) = &self.run_id {
            inner.runs.remove(run_id);
        }
    }
}

pub struct ServerAuditLog {
    capacity: usize,
    downstream: Option<Arc<dyn AuditSink>>,
    state: Mutex<AuditRing>,
}

struct AuditRing {
    next_seq: u64,
    events: VecDeque<AuditEvent>,
}

impl std::fmt::Debug for ServerAuditLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerAuditLog")
            .field("capacity", &self.capacity)
            .field("has_downstream", &self.downstream.is_some())
            .finish_non_exhaustive()
    }
}

impl ServerAuditLog {
    pub fn try_new(
        capacity: usize,
        downstream: Option<Arc<dyn AuditSink>>,
    ) -> Result<Self, ServerError> {
        if capacity == 0 {
            return Err(ServerError::InvalidConfig(
                "audit log capacity must be at least 1".into(),
            ));
        }
        Ok(Self {
            capacity,
            downstream,
            state: Mutex::new(AuditRing {
                next_seq: 1,
                events: VecDeque::with_capacity(capacity.min(1024)),
            }),
        })
    }

    pub fn recent(&self, limit: usize) -> Vec<AuditEvent> {
        let state = lock(&self.state);
        let skip = state.events.len().saturating_sub(limit);
        state.events.iter().skip(skip).cloned().collect()
    }
}

#[async_trait::async_trait]
impl AuditSink for ServerAuditLog {
    async fn record(&self, mut event: AuditEvent) -> Result<(), PolicyError> {
        if let Some(downstream) = &self.downstream {
            downstream.record(event.clone()).await?;
        }
        let mut state = lock(&self.state);
        event.seq = state.next_seq;
        state.next_seq = state.next_seq.saturating_add(1);
        if state.events.len() >= self.capacity {
            state.events.pop_front();
        }
        state.events.push_back(event);
        Ok(())
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use agent_core::{AgentId, ExecutionId};
    use chrono::Utc;
    use policy_engine::{AuditCategory, AuditDecision, InMemoryAuditSink};

    use super::*;

    #[test]
    fn active_runs_rejects_over_capacity_without_evicting_live_runs() {
        let runs = ActiveRuns::new(2);
        let mut first = runs.try_reserve().expect("first slot");
        let first_token = first.activate(WorkflowRunId("run-1".into()));
        let _second = runs.try_reserve().expect("second slot");
        assert!(runs.try_reserve().is_none());
        assert_eq!(runs.len(), 2);
        assert!(!first_token.is_cancelled());
        assert!(runs.contains(&WorkflowRunId("run-1".into())));

        drop(first);
        assert!(!runs.contains(&WorkflowRunId("run-1".into())));
        assert_eq!(runs.len(), 1);
        assert!(runs.try_reserve().is_some());
    }

    #[test]
    fn active_runs_cancel_triggers_only_matching_token() {
        let runs = ActiveRuns::new(4);
        let mut a = runs.try_reserve().unwrap();
        let mut b = runs.try_reserve().unwrap();
        let token_a = a.activate(WorkflowRunId("a".into()));
        let token_b = b.activate(WorkflowRunId("b".into()));
        assert!(runs.cancel(&WorkflowRunId("a".into())));
        assert!(!runs.cancel(&WorkflowRunId("missing".into())));
        assert!(token_a.is_cancelled());
        assert!(!token_b.is_cancelled());
        runs.cancel_all();
        assert!(token_b.is_cancelled());
    }

    fn event(action: &str) -> AuditEvent {
        AuditEvent {
            seq: 0,
            timestamp: Utc::now(),
            actor_agent_id: AgentId::new("actor"),
            execution_id: ExecutionId::new(),
            category: AuditCategory::Approval,
            action: action.to_owned(),
            decision: AuditDecision::Approved,
            details: serde_json::Value::Null,
        }
    }

    #[test]
    fn audit_log_rejects_zero_capacity() {
        assert!(ServerAuditLog::try_new(0, None).is_err());
    }

    #[tokio::test]
    async fn audit_log_returns_newest_events_in_ascending_seq_and_forwards() {
        let downstream = Arc::new(InMemoryAuditSink::try_new(16).unwrap());
        let log = ServerAuditLog::try_new(3, Some(downstream.clone())).unwrap();
        for i in 1..=5 {
            log.record(event(&format!("a{i}"))).await.unwrap();
        }
        let seqs = |events: Vec<AuditEvent>| events.iter().map(|e| e.seq).collect::<Vec<_>>();
        assert_eq!(seqs(log.recent(2)), vec![4, 5]);
        assert_eq!(seqs(log.recent(10)), vec![3, 4, 5]);
        assert!(log.recent(0).is_empty());
        assert_eq!(log.recent(1)[0].action, "a5");
        assert_eq!(downstream.events().len(), 5);
    }
}
