use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_core::mock::MockAgentAdapter;
use agent_core::{
    AgentAdapter, AgentCapabilities, AgentError, AgentId, AgentRequest, AgentResponse,
    ExecutionContext, ExecutionId, FinishReason, ReconcileContext, ReconcileOutcome, Reconciler,
};
use agent_runtime::AgentRuntime;
use apalis::layers::retry::RetryPolicy as ApalisRetryPolicy;
use apalis::layers::WorkerBuilderExt;
use apalis::prelude::{MemoryStorage, WorkerBuilder, WorkerContext};
use chrono::Utc;
use context_manager::{ContextConfig, ContextError};
use state_store::{
    InMemoryStateStore, NodeExecutionRecord, NodeId, NodeStatus, StateError, StateStore,
    WorkflowCheckpoint, WorkflowRunId, WorkflowRunRecord, WorkflowStatus,
};
use tokio_util::sync::CancellationToken;
use workflow_engine::{
    build_memory_worker, build_task, enqueue_memory, handle_workflow_job, submit_workflow,
    RetryPolicy, WorkflowEdge, WorkflowError, WorkflowExecutor, WorkflowExecutorConfig,
    WorkflowGraph, WorkflowJob, WorkflowJobKind, WorkflowNodeSpec,
};

fn node(id: &str, agent: &str, prompt: &str) -> WorkflowNodeSpec {
    WorkflowNodeSpec {
        node_id: NodeId::new(id),
        agent_id: AgentId::new(agent),
        prompt_template: prompt.to_owned(),
        system_prompt: None,
        input_keys: Vec::new(),
        output_key: None,
        retry_policy: None,
        timeout: None,
        metadata: BTreeMap::new(),
    }
}

fn edge(from: &str, to: &str) -> WorkflowEdge {
    WorkflowEdge {
        from: NodeId::new(from),
        to: NodeId::new(to),
    }
}

fn setup_runtime(adapters: Vec<Arc<dyn AgentAdapter>>) -> Arc<AgentRuntime> {
    let runtime = Arc::new(AgentRuntime::default());
    for adapter in adapters {
        runtime.register_adapter(adapter).unwrap();
    }
    runtime
}

struct CountingFailingAdapter {
    id: AgentId,
    confirms_remote_cancel: bool,
    fail_until_attempt: usize,
    error_fn: Arc<dyn Fn() -> AgentError + Send + Sync>,
    calls: AtomicUsize,
    requests: Mutex<Vec<AgentRequest>>,
}

impl CountingFailingAdapter {
    fn new(
        id: &str,
        confirms_remote_cancel: bool,
        fail_until_attempt: usize,
        error_fn: impl Fn() -> AgentError + Send + Sync + 'static,
    ) -> Self {
        Self {
            id: AgentId::new(id),
            confirms_remote_cancel,
            fail_until_attempt,
            error_fn: Arc::new(error_fn),
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn requests(&self) -> Vec<AgentRequest> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl AgentAdapter for CountingFailingAdapter {
    fn capabilities(&self) -> AgentCapabilities {
        AgentCapabilities {
            agent_id: self.id.clone(),
            name: self.id.as_str().to_owned(),
            supports_streaming: false,
            supports_cancellation: true,
            confirms_remote_cancel: self.confirms_remote_cancel,
            supports_tools: false,
            tags: Vec::new(),
            max_concurrency: None,
        }
    }

    async fn execute(
        &self,
        request: AgentRequest,
        ctx: ExecutionContext,
    ) -> Result<AgentResponse, AgentError> {
        let attempt = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        self.requests.lock().unwrap().push(request.clone());
        if attempt <= self.fail_until_attempt {
            return Err((self.error_fn)());
        }
        Ok(AgentResponse {
            execution_id: ctx.execution_id,
            output: format!("ok-attempt-{attempt}:{}", request.prompt),
            finish_reason: FinishReason::Completed,
            usage: None,
            tool_calls: Vec::new(),
            metadata: BTreeMap::new(),
        })
    }

    async fn cancel(&self, _execution_id: &ExecutionId) -> Result<(), AgentError> {
        Ok(())
    }
}

struct PeakConcurrencyAdapter {
    id: AgentId,
    delay: Duration,
    current: AtomicUsize,
    peak: AtomicUsize,
}

impl PeakConcurrencyAdapter {
    fn new(id: &str, delay: Duration) -> Self {
        Self {
            id: AgentId::new(id),
            delay,
            current: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        }
    }

    fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl AgentAdapter for PeakConcurrencyAdapter {
    fn capabilities(&self) -> AgentCapabilities {
        AgentCapabilities {
            agent_id: self.id.clone(),
            name: self.id.as_str().to_owned(),
            supports_streaming: false,
            supports_cancellation: true,
            confirms_remote_cancel: true,
            supports_tools: false,
            tags: Vec::new(),
            max_concurrency: None,
        }
    }

    async fn execute(
        &self,
        request: AgentRequest,
        ctx: ExecutionContext,
    ) -> Result<AgentResponse, AgentError> {
        let now = self.current.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        tokio::select! {
            biased;
            _ = ctx.cancel_token.cancelled() => {
                self.current.fetch_sub(1, Ordering::SeqCst);
                Err(AgentError::Cancelled)
            }
            _ = tokio::time::sleep(self.delay) => {
                self.current.fetch_sub(1, Ordering::SeqCst);
                Ok(AgentResponse {
                    execution_id: ctx.execution_id,
                    output: format!("done:{}", request.prompt),
                    finish_reason: FinishReason::Completed,
                    usage: None,
                    tool_calls: Vec::new(),
                    metadata: BTreeMap::new(),
                })
            }
        }
    }

    async fn cancel(&self, _execution_id: &ExecutionId) -> Result<(), AgentError> {
        Ok(())
    }
}

struct MockReconciler {
    outcome: Result<ReconcileOutcome, AgentError>,
    seen: Mutex<Vec<ReconcileContext>>,
}

impl MockReconciler {
    fn ok(outcome: ReconcileOutcome) -> Self {
        Self {
            outcome: Ok(outcome),
            seen: Mutex::new(Vec::new()),
        }
    }

    fn seen(&self) -> Vec<ReconcileContext> {
        self.seen.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl Reconciler for MockReconciler {
    async fn reconcile(&self, ctx: ReconcileContext) -> Result<ReconcileOutcome, AgentError> {
        self.seen.lock().unwrap().push(ctx);
        self.outcome.clone()
    }
}

struct FlakyStorageStateStore {
    inner: InMemoryStateStore,
    remaining_storage_failures: AtomicUsize,
}

impl FlakyStorageStateStore {
    fn new(failures: usize) -> Self {
        Self {
            inner: InMemoryStateStore::new(),
            remaining_storage_failures: AtomicUsize::new(failures),
        }
    }
}

#[async_trait::async_trait]
impl StateStore for FlakyStorageStateStore {
    async fn create_run(
        &self,
        run: WorkflowRunRecord,
        initial_nodes: Vec<NodeExecutionRecord>,
        initial_context: serde_json::Value,
    ) -> Result<(), StateError> {
        self.inner
            .create_run(run, initial_nodes, initial_context)
            .await
    }

    async fn get_run(&self, run_id: &WorkflowRunId) -> Result<WorkflowRunRecord, StateError> {
        self.inner.get_run(run_id).await
    }

    async fn acquire_run_lease(
        &self,
        run_id: &WorkflowRunId,
        worker_id: &str,
        lease_ttl: Duration,
    ) -> Result<(), StateError> {
        self.inner
            .acquire_run_lease(run_id, worker_id, lease_ttl)
            .await
    }

    async fn release_run_lease(
        &self,
        run_id: &WorkflowRunId,
        worker_id: &str,
    ) -> Result<(), StateError> {
        self.inner.release_run_lease(run_id, worker_id).await
    }

    async fn update_run_status(
        &self,
        run_id: &WorkflowRunId,
        status: WorkflowStatus,
        error: Option<AgentError>,
    ) -> Result<(), StateError> {
        self.inner.update_run_status(run_id, status, error).await
    }

    async fn upsert_node_execution(&self, record: NodeExecutionRecord) -> Result<(), StateError> {
        self.inner.upsert_node_execution(record).await
    }

    async fn list_node_executions(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<Vec<NodeExecutionRecord>, StateError> {
        self.inner.list_node_executions(run_id).await
    }

    async fn save_context_snapshot(
        &self,
        run_id: &WorkflowRunId,
        snapshot: serde_json::Value,
    ) -> Result<(), StateError> {
        self.inner.save_context_snapshot(run_id, snapshot).await
    }

    async fn load_checkpoint(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<WorkflowCheckpoint, StateError> {
        let prev =
            self.remaining_storage_failures
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                    if v > 0 {
                        Some(v - 1)
                    } else {
                        None
                    }
                });
        if prev.is_ok() {
            return Err(StateError::Storage("transient db glitch".into()));
        }
        self.inner.load_checkpoint(run_id).await
    }

    async fn list_orphaned_running_nodes(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<Vec<NodeExecutionRecord>, StateError> {
        self.inner.list_orphaned_running_nodes(run_id).await
    }

    async fn list_stale_runs(
        &self,
        older_than: chrono::DateTime<Utc>,
    ) -> Result<Vec<WorkflowRunRecord>, StateError> {
        self.inner.list_stale_runs(older_than).await
    }
}

#[test]
fn graph_validation_rejects_invalid_structures_and_context_races() {
    // Empty graph
    let empty = WorkflowGraph {
        name: "empty".into(),
        nodes: vec![],
        edges: vec![],
    };
    assert!(matches!(
        empty.validate(),
        Err(WorkflowError::InvalidGraph(_))
    ));

    // Invalid node IDs
    for bad_id in ["", "a.b", "a b", "a/b"] {
        let g = WorkflowGraph {
            name: "bad-id".into(),
            nodes: vec![node(bad_id, "agent-1", "hi")],
            edges: vec![],
        };
        assert!(
            matches!(g.validate(), Err(WorkflowError::InvalidGraph(_))),
            "expected InvalidGraph for node_id={bad_id:?}"
        );
    }

    // Empty agent_id
    let empty_agent = WorkflowGraph {
        name: "empty-agent".into(),
        nodes: vec![node("a", "  ", "hi")],
        edges: vec![],
    };
    assert!(matches!(
        empty_agent.validate(),
        Err(WorkflowError::InvalidGraph(_))
    ));

    // Duplicate node_id
    let dup_node = WorkflowGraph {
        name: "dup-node".into(),
        nodes: vec![node("a", "ag", "1"), node("a", "ag", "2")],
        edges: vec![],
    };
    assert!(matches!(
        dup_node.validate(),
        Err(WorkflowError::InvalidGraph(_))
    ));

    // Invalid output_key
    for bad_out in ["", "bad key", "a{b}", "nodes.a", "nodes.other"] {
        let mut n = node("a", "ag", "hi");
        n.output_key = Some(bad_out.to_owned());
        let g = WorkflowGraph {
            name: "bad-out".into(),
            nodes: vec![n],
            edges: vec![],
        };
        assert!(
            matches!(g.validate(), Err(WorkflowError::InvalidGraph(_))),
            "expected InvalidGraph for output_key={bad_out:?}"
        );
    }

    // Duplicate output_key across nodes
    let mut n1 = node("a", "ag", "1");
    n1.output_key = Some("shared".into());
    let mut n2 = node("b", "ag", "2");
    n2.output_key = Some("shared".into());
    let dup_out = WorkflowGraph {
        name: "dup-out".into(),
        nodes: vec![n1, n2],
        edges: vec![edge("a", "b")],
    };
    assert!(matches!(
        dup_out.validate(),
        Err(WorkflowError::InvalidGraph(_))
    ));

    // Missing placeholder in input_keys
    let missing_placeholder = WorkflowGraph {
        name: "missing-ph".into(),
        nodes: vec![node("a", "ag", "hello {{topic}}")],
        edges: vec![],
    };
    assert!(matches!(
        missing_placeholder.validate(),
        Err(WorkflowError::InvalidGraph(_))
    ));

    // Invalid template syntax
    let bad_template = WorkflowGraph {
        name: "bad-tpl".into(),
        nodes: vec![node("a", "ag", "hello {{unclosed")],
        edges: vec![],
    };
    assert!(matches!(
        bad_template.validate(),
        Err(WorkflowError::Context(ContextError::InvalidTemplate(_)))
    ));

    // Unknown edge endpoints, self-loops, duplicate edges
    let unknown_edge = WorkflowGraph {
        name: "unknown-edge".into(),
        nodes: vec![node("a", "ag", "1")],
        edges: vec![edge("a", "missing")],
    };
    assert!(matches!(
        unknown_edge.validate(),
        Err(WorkflowError::InvalidGraph(_))
    ));

    let self_loop = WorkflowGraph {
        name: "self-loop".into(),
        nodes: vec![node("a", "ag", "1")],
        edges: vec![edge("a", "a")],
    };
    assert!(matches!(
        self_loop.validate(),
        Err(WorkflowError::InvalidGraph(_))
    ));

    let dup_edge = WorkflowGraph {
        name: "dup-edge".into(),
        nodes: vec![node("a", "ag", "1"), node("b", "ag", "2")],
        edges: vec![edge("a", "b"), edge("a", "b")],
    };
    assert!(matches!(
        dup_edge.validate(),
        Err(WorkflowError::InvalidGraph(_))
    ));

    // Cycle
    let cycle = WorkflowGraph {
        name: "cycle".into(),
        nodes: vec![
            node("a", "ag", "1"),
            node("b", "ag", "2"),
            node("c", "ag", "3"),
        ],
        edges: vec![edge("a", "b"), edge("b", "c"), edge("c", "a")],
    };
    assert!(matches!(
        cycle.validate(),
        Err(WorkflowError::InvalidGraph(_))
    ));

    // Sibling context race: B and C are both children of A, B tries to read C's output_key or nodes.c
    let mut b = node("b", "ag", "use {{c_out}}");
    b.input_keys = vec!["c_out".into()];
    let mut c = node("c", "ag", "produce");
    c.output_key = Some("c_out".into());
    let sibling_race = WorkflowGraph {
        name: "sibling-race".into(),
        nodes: vec![node("a", "ag", "root"), b, c],
        edges: vec![edge("a", "b"), edge("a", "c")],
    };
    assert!(matches!(
        sibling_race.validate(),
        Err(WorkflowError::InvalidGraph(_))
    ));

    let mut b_nodes = node("b", "ag", "use {{nodes.c}}");
    b_nodes.input_keys = vec!["nodes.c".into()];
    let sibling_nodes_race = WorkflowGraph {
        name: "sibling-nodes-race".into(),
        nodes: vec![node("a", "ag", "root"), b_nodes, node("c", "ag", "produce")],
        edges: vec![edge("a", "b"), edge("a", "c")],
    };
    assert!(matches!(
        sibling_nodes_race.validate(),
        Err(WorkflowError::InvalidGraph(_))
    ));

    // Self output_key in own input_keys
    let mut self_out = node("a", "ag", "use {{a_out}}");
    self_out.input_keys = vec!["a_out".into()];
    self_out.output_key = Some("a_out".into());
    let self_out_graph = WorkflowGraph {
        name: "self-out-in-inputs".into(),
        nodes: vec![self_out],
        edges: vec![],
    };
    assert!(matches!(
        self_out_graph.validate(),
        Err(WorkflowError::InvalidGraph(_))
    ));
}

#[test]
fn graph_topological_order_ready_nodes_and_descendants() {
    let g = WorkflowGraph {
        name: "diamond".into(),
        nodes: vec![
            node("a", "ag", "a"),
            node("b", "ag", "b"),
            node("c", "ag", "c"),
            node("d", "ag", "d"),
        ],
        edges: vec![
            edge("a", "b"),
            edge("a", "c"),
            edge("b", "d"),
            edge("c", "d"),
        ],
    };
    g.validate().unwrap();

    let order = g.topological_order().unwrap();
    assert_eq!(order[0], NodeId::new("a"));
    assert_eq!(order[3], NodeId::new("d"));

    let mut desc_a = g.descendants(&NodeId::new("a"));
    desc_a.sort();
    assert_eq!(
        desc_a,
        vec![NodeId::new("b"), NodeId::new("c"), NodeId::new("d")]
    );
    assert_eq!(g.descendants(&NodeId::new("d")), Vec::<NodeId>::new());

    let mut completed = HashSet::new();
    let in_flight = HashSet::new();
    let terminal_non_ok = HashSet::new();
    assert_eq!(
        g.ready_nodes(&completed, &in_flight, &terminal_non_ok),
        vec![NodeId::new("a")]
    );

    completed.insert(NodeId::new("a"));
    assert_eq!(
        g.ready_nodes(&completed, &in_flight, &terminal_non_ok),
        vec![NodeId::new("b"), NodeId::new("c")]
    );

    completed.insert(NodeId::new("b"));
    assert_eq!(
        g.ready_nodes(&completed, &in_flight, &terminal_non_ok),
        vec![NodeId::new("c")]
    );

    completed.insert(NodeId::new("c"));
    assert_eq!(
        g.ready_nodes(&completed, &in_flight, &terminal_non_ok),
        vec![NodeId::new("d")]
    );
}

#[test]
fn retry_policy_and_terminal_error_rules() {
    let invalid_attempts = RetryPolicy {
        max_attempts: 0,
        ..RetryPolicy::default()
    };
    assert!(invalid_attempts.validate().is_err());

    for bad_mult in [0.5, 0.0, -1.0, f64::NAN, f64::INFINITY] {
        let p = RetryPolicy {
            backoff_multiplier: bad_mult,
            ..RetryPolicy::default()
        };
        assert!(p.validate().is_err());
    }

    let policy = RetryPolicy {
        max_attempts: 4,
        initial_backoff: Duration::from_millis(25),
        max_backoff: Duration::from_millis(120),
        backoff_multiplier: 2.0,
    };
    policy.validate().unwrap();

    assert_eq!(policy.backoff_for_attempt(0), Duration::from_millis(25));
    assert_eq!(policy.backoff_for_attempt(1), Duration::from_millis(25));
    assert_eq!(policy.backoff_for_attempt(2), Duration::from_millis(50));
    assert_eq!(policy.backoff_for_attempt(3), Duration::from_millis(100));
    assert_eq!(policy.backoff_for_attempt(4), Duration::from_millis(120));
    assert_eq!(
        policy.backoff_for_attempt(u32::MAX),
        Duration::from_millis(120)
    );

    let max_dur_policy = RetryPolicy {
        max_attempts: 3,
        initial_backoff: Duration::from_secs(1),
        max_backoff: Duration::MAX,
        backoff_multiplier: 2.0,
    };
    assert_eq!(max_dur_policy.backoff_for_attempt(u32::MAX), Duration::MAX);

    let timed_out = AgentError::TimedOut(Duration::from_secs(1));
    assert!(!policy.should_retry(1, &timed_out, false));
    assert!(policy.should_retry(1, &timed_out, true));
    assert!(!policy.should_retry(4, &timed_out, true));

    let transport = AgentError::Transport("reset".into());
    assert!(policy.should_retry(1, &transport, false));
    assert!(!policy.should_retry(4, &transport, false));

    let non_retryable = AgentError::InvalidRequest("bad".into());
    assert!(!policy.should_retry(1, &non_retryable, true));

    assert!(WorkflowError::InvalidGraph("x".into()).is_terminal());
    assert!(WorkflowError::Cancelled.is_terminal());
    assert!(WorkflowError::NodeFailed {
        node_id: NodeId::new("a"),
        source: AgentError::Transport("t".into()),
    }
    .is_terminal());
    assert!(WorkflowError::Context(ContextError::MissingKey("k".into())).is_terminal());
    assert!(WorkflowError::State(StateError::Conflict("c".into())).is_terminal());
    assert!(WorkflowError::State(StateError::NotFound("n".into())).is_terminal());
    assert!(WorkflowError::State(StateError::AlreadyExists("a".into())).is_terminal());
    assert!(WorkflowError::State(StateError::Serialization("s".into())).is_terminal());
    assert!(!WorkflowError::State(StateError::Storage("db down".into())).is_terminal());
    assert!(!WorkflowError::Agent(AgentError::Transport("net".into())).is_terminal());
    assert!(WorkflowError::Agent(AgentError::InvalidRequest("bad".into())).is_terminal());
}

#[tokio::test]
async fn executor_config_and_initial_input_validation() {
    let runtime = setup_runtime(vec![Arc::new(MockAgentAdapter::new("ag"))]);
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());

    let bad_parallel = WorkflowExecutorConfig {
        max_parallel_nodes: 0,
        ..WorkflowExecutorConfig::default()
    };
    assert!(WorkflowExecutor::new(Arc::clone(&runtime), Arc::clone(&store), bad_parallel).is_err());

    let bad_worker = WorkflowExecutorConfig {
        worker_id: "   ".into(),
        ..WorkflowExecutorConfig::default()
    };
    assert!(WorkflowExecutor::new(Arc::clone(&runtime), Arc::clone(&store), bad_worker).is_err());

    let bad_lease = WorkflowExecutorConfig {
        lease_ttl: Duration::ZERO,
        ..WorkflowExecutorConfig::default()
    };
    assert!(WorkflowExecutor::new(Arc::clone(&runtime), Arc::clone(&store), bad_lease).is_err());

    let exec = WorkflowExecutor::new(
        runtime,
        Arc::clone(&store),
        WorkflowExecutorConfig::default(),
    )
    .unwrap();

    let mut root = node("a", "ag", "hello {{topic}}");
    root.input_keys = vec!["topic".into()];
    let graph = WorkflowGraph {
        name: "missing-input".into(),
        nodes: vec![root],
        edges: vec![],
    };
    let err = exec.start(graph, BTreeMap::new(), None).await.unwrap_err();
    assert_eq!(
        err,
        WorkflowError::Context(ContextError::MissingKey("topic".into()))
    );
    assert!(store
        .list_stale_runs(Utc::now() + chrono::Duration::hours(1))
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn parallel_diamond_enforces_max_parallel_nodes_and_passes_context() {
    let a = Arc::new(
        MockAgentAdapter::new("ag-a").with_response_fn(|req| format!("A({})", req.prompt)),
    );
    let b = Arc::new(PeakConcurrencyAdapter::new(
        "ag-b",
        Duration::from_millis(60),
    ));
    let c = Arc::new(PeakConcurrencyAdapter::new(
        "ag-c",
        Duration::from_millis(60),
    ));
    let d = Arc::new(MockAgentAdapter::new("ag-d").with_response_fn(|req| {
        format!(
            "D[sys={}]:{}",
            req.system_prompt.as_deref().unwrap_or(""),
            req.prompt
        )
    }));

    let runtime = setup_runtime(vec![a, Arc::clone(&b) as _, Arc::clone(&c) as _, d]);
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());

    // Combined concurrency probe using one shared adapter for B and C so peak is tracked across both.
    let shared_bc = Arc::new(PeakConcurrencyAdapter::new(
        "ag-bc",
        Duration::from_millis(60),
    ));
    runtime
        .register_adapter(Arc::clone(&shared_bc) as _)
        .unwrap();

    let mut na = node("a", "ag-a", "start {{seed}}");
    na.input_keys = vec!["seed".into()];
    na.output_key = Some("a_out".into());

    let mut nb = node("b", "ag-bc", "b:{{a_out}}");
    nb.input_keys = vec!["a_out".into()];
    nb.output_key = Some("b_out".into());

    let mut nc = node("c", "ag-bc", "c:{{nodes.a}}");
    nc.input_keys = vec!["nodes.a".into()];
    nc.output_key = Some("c_out".into());

    let mut nd = node("d", "ag-d", "{{b_out}}|{{c_out}}");
    nd.input_keys = vec!["b_out".into(), "c_out".into()];
    nd.system_prompt = Some("finalizer".into());
    nd.output_key = Some("final_out".into());

    let graph = WorkflowGraph {
        name: "diamond".into(),
        nodes: vec![na, nb, nc, nd],
        edges: vec![
            edge("a", "b"),
            edge("a", "c"),
            edge("b", "d"),
            edge("c", "d"),
        ],
    };

    // With max_parallel_nodes = 1, B and C must never run concurrently.
    let exec_seq = WorkflowExecutor::new(
        Arc::clone(&runtime),
        Arc::clone(&store),
        WorkflowExecutorConfig {
            worker_id: "seq-worker".into(),
            max_parallel_nodes: 1,
            ..WorkflowExecutorConfig::default()
        },
    )
    .unwrap();
    let mut init = BTreeMap::new();
    init.insert("seed".into(), serde_json::json!("42"));
    let res_seq = exec_seq
        .start(graph.clone(), init.clone(), None)
        .await
        .unwrap();
    assert_eq!(res_seq.status, WorkflowStatus::Completed);
    assert_eq!(shared_bc.peak(), 1);
    let d_out = &res_seq.node_outputs.get(&NodeId::new("d")).unwrap().output;
    assert!(d_out.starts_with("D[sys=finalizer]:done:b:A(start 42)|done:c:{"));
    assert!(d_out.contains("\"output\":\"A(start 42)\""));

    let cp = store.load_checkpoint(&res_seq.run_id).await.unwrap();
    assert_eq!(cp.run.status, WorkflowStatus::Completed);
    assert!(cp.run.lease_owner.is_none());

    // With max_parallel_nodes = 2, B and C run concurrently.
    let shared_bc2 = Arc::new(PeakConcurrencyAdapter::new(
        "ag-bc2",
        Duration::from_millis(80),
    ));
    runtime
        .register_adapter(Arc::clone(&shared_bc2) as _)
        .unwrap();
    let mut g2 = graph;
    g2.nodes[1].agent_id = AgentId::new("ag-bc2");
    g2.nodes[2].agent_id = AgentId::new("ag-bc2");

    let exec_par = WorkflowExecutor::new(
        runtime,
        store,
        WorkflowExecutorConfig {
            worker_id: "par-worker".into(),
            max_parallel_nodes: 2,
            ..WorkflowExecutorConfig::default()
        },
    )
    .unwrap();
    let res_par = exec_par.start(g2, init, None).await.unwrap();
    assert_eq!(res_par.status, WorkflowStatus::Completed);
    assert_eq!(shared_bc2.peak(), 2);
}

#[tokio::test]
async fn retry_behavior_and_timed_out_remote_cancel_guard() {
    // 1. confirms_remote_cancel = false blocks TimedOut retry
    let no_confirm = Arc::new(CountingFailingAdapter::new(
        "ag-no-confirm",
        false,
        5,
        || AgentError::TimedOut(Duration::from_millis(10)),
    ));
    // 2. confirms_remote_cancel = true allows TimedOut retry and succeeds on attempt 2
    let with_confirm = Arc::new(CountingFailingAdapter::new("ag-confirm", true, 1, || {
        AgentError::TimedOut(Duration::from_millis(10))
    }));
    let runtime = setup_runtime(vec![
        Arc::clone(&no_confirm) as _,
        Arc::clone(&with_confirm) as _,
    ]);
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let exec = WorkflowExecutor::new(
        runtime,
        Arc::clone(&store),
        WorkflowExecutorConfig {
            default_retry_policy: RetryPolicy {
                max_attempts: 3,
                initial_backoff: Duration::from_millis(5),
                max_backoff: Duration::from_millis(10),
                backoff_multiplier: 2.0,
            },
            ..WorkflowExecutorConfig::default()
        },
    )
    .unwrap();

    let g1 = WorkflowGraph {
        name: "no-confirm".into(),
        nodes: vec![node("a", "ag-no-confirm", "hi")],
        edges: vec![],
    };
    let err = exec.start(g1, BTreeMap::new(), None).await.unwrap_err();
    assert!(matches!(err, WorkflowError::NodeFailed { .. }));
    assert_eq!(no_confirm.call_count(), 1);

    let g2 = WorkflowGraph {
        name: "confirm".into(),
        nodes: vec![node("a", "ag-confirm", "hi")],
        edges: vec![],
    };
    let res = exec.start(g2, BTreeMap::new(), None).await.unwrap();
    assert_eq!(res.status, WorkflowStatus::Completed);
    assert_eq!(with_confirm.call_count(), 2);
    let reqs = with_confirm.requests();
    assert_eq!(reqs.len(), 2);
    assert_eq!(
        reqs[0].idempotency_key.as_deref(),
        Some(format!("{}:a", res.run_id).as_str())
    );
    assert_eq!(reqs[0].idempotency_key, reqs[1].idempotency_key);
    assert_ne!(reqs[0].execution_id, reqs[1].execution_id);
}

#[tokio::test]
async fn context_merge_failure_marks_node_failed_never_completed() {
    let adapter = Arc::new(MockAgentAdapter::new("ag").with_output("this-output-is-way-too-large"));
    let runtime = setup_runtime(vec![adapter]);
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let exec = WorkflowExecutor::new(
        runtime,
        Arc::clone(&store),
        WorkflowExecutorConfig {
            context_config: ContextConfig {
                max_entry_bytes: 32,
                max_total_bytes: 64,
            },
            ..WorkflowExecutorConfig::default()
        },
    )
    .unwrap();

    let graph = WorkflowGraph {
        name: "ctx-overflow".into(),
        nodes: vec![node("a", "ag", "go")],
        edges: vec![],
    };
    let err = exec.start(graph, BTreeMap::new(), None).await.unwrap_err();
    assert!(matches!(err, WorkflowError::NodeFailed { .. }));

    let stale = store
        .list_stale_runs(Utc::now() + chrono::Duration::hours(1))
        .await
        .unwrap();
    assert!(stale.is_empty());
}

#[tokio::test]
async fn fail_fast_cancels_slow_sibling_and_preserves_completed_sibling() {
    let a = Arc::new(MockAgentAdapter::new("ag-a").with_output("root"));
    let b_fail = Arc::new(
        MockAgentAdapter::new("ag-b")
            .with_delay(Duration::from_millis(30))
            .with_error(AgentError::InvalidRequest("boom".into())),
    );
    let c_fast = Arc::new(
        MockAgentAdapter::new("ag-c-fast")
            .with_delay(Duration::from_millis(5))
            .with_output("fast-ok"),
    );
    let d_slow = Arc::new(
        MockAgentAdapter::new("ag-d-slow")
            .with_delay(Duration::from_secs(5))
            .with_output("slow"),
    );

    let runtime = setup_runtime(vec![a, b_fail, c_fast, Arc::clone(&d_slow) as _]);
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let exec = WorkflowExecutor::new(
        runtime,
        Arc::clone(&store),
        WorkflowExecutorConfig {
            fail_fast: true,
            max_parallel_nodes: 4,
            ..WorkflowExecutorConfig::default()
        },
    )
    .unwrap();

    let graph = WorkflowGraph {
        name: "fail-fast".into(),
        nodes: vec![
            node("a", "ag-a", "a"),
            node("b", "ag-b", "b"),
            node("c", "ag-c-fast", "c"),
            node("d", "ag-d-slow", "d"),
            node("e", "ag-a", "e"),
        ],
        edges: vec![
            edge("a", "b"),
            edge("a", "c"),
            edge("a", "d"),
            edge("d", "e"),
        ],
    };

    let mut q = MemoryStorage::new();
    let run_id = submit_workflow(
        store.as_ref(),
        &mut q,
        graph,
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let err = exec.resume(&run_id, None).await.unwrap_err();
    match err {
        WorkflowError::NodeFailed { node_id, source } => {
            assert_eq!(node_id, NodeId::new("b"));
            assert_eq!(source, AgentError::InvalidRequest("boom".into()));
        }
        other => panic!("expected NodeFailed, got {other:?}"),
    }

    assert_eq!(d_slow.recorded_cancels().len(), 1);
    let cp = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp.run.status, WorkflowStatus::Failed);
    assert!(cp.run.lease_owner.is_none());
    assert_eq!(cp.nodes[&NodeId::new("a")].status, NodeStatus::Completed);
    assert_eq!(cp.nodes[&NodeId::new("b")].status, NodeStatus::Failed);
    assert_eq!(cp.nodes[&NodeId::new("c")].status, NodeStatus::Completed);
    assert_eq!(cp.nodes[&NodeId::new("d")].status, NodeStatus::Cancelled);
    assert_eq!(cp.nodes[&NodeId::new("e")].status, NodeStatus::Skipped);
}

#[tokio::test]
async fn fail_slow_cascades_skipped_and_completes_unrelated_branches() {
    let a = Arc::new(MockAgentAdapter::new("ag-a").with_output("ok"));
    let b_fail = Arc::new(
        MockAgentAdapter::new("ag-b").with_error(AgentError::InvalidRequest("b-failed".into())),
    );
    let runtime = setup_runtime(vec![a, b_fail]);
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());

    let graph = WorkflowGraph {
        name: "fail-slow".into(),
        nodes: vec![
            node("a", "ag-a", "a"),
            node("b", "ag-b", "b"),
            node("d", "ag-a", "d"),
            node("c", "ag-a", "c"),
            node("f", "ag-a", "f"),
        ],
        edges: vec![
            edge("a", "b"),
            edge("b", "d"),
            edge("a", "c"),
            edge("c", "f"),
        ],
    };

    let mut memory_queue = MemoryStorage::new();
    let run_id = submit_workflow(
        store.as_ref(),
        &mut memory_queue,
        graph,
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let exec = WorkflowExecutor::new(
        runtime,
        Arc::clone(&store),
        WorkflowExecutorConfig {
            fail_fast: false,
            ..WorkflowExecutorConfig::default()
        },
    )
    .unwrap();

    let err = exec.resume(&run_id, None).await.unwrap_err();
    assert!(matches!(
        err,
        WorkflowError::NodeFailed {
            ref node_id,
            ..
        } if node_id == &NodeId::new("b")
    ));

    let cp = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp.run.status, WorkflowStatus::Failed);
    assert!(cp.run.lease_owner.is_none());
    assert_eq!(cp.nodes[&NodeId::new("a")].status, NodeStatus::Completed);
    assert_eq!(cp.nodes[&NodeId::new("b")].status, NodeStatus::Failed);
    assert_eq!(cp.nodes[&NodeId::new("d")].status, NodeStatus::Skipped);
    assert_eq!(cp.nodes[&NodeId::new("c")].status, NodeStatus::Completed);
    assert_eq!(cp.nodes[&NodeId::new("f")].status, NodeStatus::Completed);
}

#[tokio::test]
async fn parent_cancel_and_terminal_resume_guards() {
    let fast = Arc::new(MockAgentAdapter::new("ag-fast").with_output("fast"));
    let slow = Arc::new(MockAgentAdapter::new("ag-slow").with_delay(Duration::from_secs(5)));
    let runtime = setup_runtime(vec![Arc::clone(&fast) as _, Arc::clone(&slow) as _]);
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());

    let exec = WorkflowExecutor::new(
        Arc::clone(&runtime),
        Arc::clone(&store),
        WorkflowExecutorConfig::default(),
    )
    .unwrap();

    let graph = WorkflowGraph {
        name: "cancel-test".into(),
        nodes: vec![
            node("a", "ag-fast", "a"),
            node("b", "ag-slow", "b"),
            node("c", "ag-fast", "c"),
        ],
        edges: vec![edge("a", "b"), edge("b", "c")],
    };

    let mut q = MemoryStorage::new();
    let run_id = submit_workflow(
        store.as_ref(),
        &mut q,
        graph.clone(),
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let parent_cancel = CancellationToken::new();
    let trigger = parent_cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        trigger.cancel();
    });

    let err = exec.resume(&run_id, Some(parent_cancel)).await.unwrap_err();
    assert_eq!(err, WorkflowError::Cancelled);

    let cp = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp.run.status, WorkflowStatus::Cancelled);
    assert_eq!(cp.nodes[&NodeId::new("a")].status, NodeStatus::Completed);
    assert_eq!(cp.nodes[&NodeId::new("b")].status, NodeStatus::Cancelled);
    assert_eq!(cp.nodes[&NodeId::new("c")].status, NodeStatus::Cancelled);
    assert!(cp.run.lease_owner.is_none());

    // Terminal resume guards must NOT execute any adapter
    let before_fast = fast.recorded_requests().len();
    let before_slow = slow.recorded_requests().len();
    assert_eq!(
        exec.resume(&run_id, None).await.unwrap_err(),
        WorkflowError::Cancelled
    );
    assert_eq!(fast.recorded_requests().len(), before_fast);
    assert_eq!(slow.recorded_requests().len(), before_slow);

    // Completed terminal guard
    let g_ok = WorkflowGraph {
        name: "ok".into(),
        nodes: vec![node("a", "ag-fast", "hi")],
        edges: vec![],
    };
    let done = exec.start(g_ok, BTreeMap::new(), None).await.unwrap();
    let after_start_calls = fast.recorded_requests().len();
    let resumed = exec.resume(&done.run_id, None).await.unwrap();
    assert_eq!(resumed.status, WorkflowStatus::Completed);
    assert_eq!(fast.recorded_requests().len(), after_start_calls);

    // Failed terminal guard
    let fail_adapter = Arc::new(
        MockAgentAdapter::new("ag-fail").with_error(AgentError::InvalidRequest("bad".into())),
    );
    runtime.register_adapter(fail_adapter).unwrap();
    let g_fail = WorkflowGraph {
        name: "fail".into(),
        nodes: vec![node("a", "ag-fail", "hi")],
        edges: vec![],
    };
    let mut q2 = MemoryStorage::new();
    let fail_id = submit_workflow(
        store.as_ref(),
        &mut q2,
        g_fail,
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();
    let err1 = exec.resume(&fail_id, None).await.unwrap_err();
    assert!(matches!(err1, WorkflowError::NodeFailed { .. }));
    let err2 = exec.resume(&fail_id, None).await.unwrap_err();
    assert_eq!(err1, err2);
}

#[tokio::test]
async fn crash_recovery_reconciler_exhaustion_and_lease_conflict() {
    let adapter = Arc::new(MockAgentAdapter::new("ag").with_output("recovered"));
    let runtime = setup_runtime(vec![Arc::clone(&adapter) as _]);

    let make_orphaned_run = |attempt: u32| {
        let mut a = node("a", "ag", "step-a");
        a.output_key = Some("a_out".into());
        let mut b = node("b", "ag", "step-b:{{a_out}}");
        b.input_keys = vec!["a_out".into()];
        let graph = WorkflowGraph {
            name: "crash-recovery".into(),
            nodes: vec![a, b],
            edges: vec![edge("a", "b")],
        };
        let run_id = WorkflowRunId::new();
        let now = Utc::now();
        let run = WorkflowRunRecord {
            run_id: run_id.clone(),
            workflow_name: graph.name.clone(),
            graph_json: serde_json::to_value(&graph).unwrap(),
            status: WorkflowStatus::Running,
            lease_owner: None,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            error: None,
        };
        let node_a = NodeExecutionRecord {
            run_id: run_id.clone(),
            node_id: NodeId::new("a"),
            execution_id: ExecutionId::from("exec-a"),
            attempt: 1,
            status: NodeStatus::Completed,
            idempotency_key: format!("{run_id}:a"),
            output: Some(AgentResponse {
                execution_id: ExecutionId::from("exec-a"),
                output: "from-a".into(),
                finish_reason: FinishReason::Completed,
                usage: None,
                tool_calls: Vec::new(),
                metadata: BTreeMap::new(),
            }),
            error: None,
            started_at: Some(now),
            finished_at: Some(now),
            rendered_prompt: None,
            attempt_history: Vec::new(),
            attempt_history_dropped: 0,
        };
        let node_b = NodeExecutionRecord {
            run_id: run_id.clone(),
            node_id: NodeId::new("b"),
            execution_id: ExecutionId::from("exec-b-orphan"),
            attempt,
            status: NodeStatus::Running,
            idempotency_key: format!("{run_id}:b"),
            output: None,
            error: None,
            started_at: Some(now),
            finished_at: None,
            rendered_prompt: None,
            attempt_history: Vec::new(),
            attempt_history_dropped: 0,
        };
        let ctx_snap = serde_json::json!({
            "a_out": "from-a",
            "nodes.a": {
                "output": "from-a",
                "finish_reason": "Completed",
                "usage": null,
                "tool_calls": [],
                "metadata": {}
            }
        });
        (run_id, run, vec![node_a, node_b], ctx_snap)
    };

    // 1. ConfirmedStopped reconciler resets Running -> Pending and finishes
    let store1: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let (id1, run1, nodes1, snap1) = make_orphaned_run(1);
    store1.create_run(run1, nodes1, snap1).await.unwrap();
    let reconciler1 = Arc::new(MockReconciler::ok(ReconcileOutcome::ConfirmedStopped));
    let exec1 = WorkflowExecutor::new(
        Arc::clone(&runtime),
        Arc::clone(&store1),
        WorkflowExecutorConfig::default(),
    )
    .unwrap()
    .with_reconciler(Arc::clone(&reconciler1) as _);

    let res1 = exec1.resume(&id1, None).await.unwrap();
    assert_eq!(res1.status, WorkflowStatus::Completed);
    assert_eq!(reconciler1.seen().len(), 1);
    let cp1 = store1.load_checkpoint(&id1).await.unwrap();
    assert_eq!(cp1.nodes[&NodeId::new("b")].attempt, 2);

    // 2. ManualInterventionRequired -> marks node Failed
    let store2: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let (id2, run2, nodes2, snap2) = make_orphaned_run(1);
    store2.create_run(run2, nodes2, snap2).await.unwrap();
    let reconciler2 = Arc::new(MockReconciler::ok(
        ReconcileOutcome::ManualInterventionRequired("check side effect".into()),
    ));
    let exec2 = WorkflowExecutor::new(
        Arc::clone(&runtime),
        Arc::clone(&store2),
        WorkflowExecutorConfig::default(),
    )
    .unwrap()
    .with_reconciler(reconciler2);
    let err2 = exec2.resume(&id2, None).await.unwrap_err();
    assert!(matches!(err2, WorkflowError::NodeFailed { .. }));

    // 3. No reconciler + retry_orphaned_without_reconciler = false -> Failed
    let store3: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let (id3, run3, nodes3, snap3) = make_orphaned_run(1);
    store3.create_run(run3, nodes3, snap3).await.unwrap();
    let exec3 = WorkflowExecutor::new(
        Arc::clone(&runtime),
        Arc::clone(&store3),
        WorkflowExecutorConfig {
            retry_orphaned_without_reconciler: false,
            ..WorkflowExecutorConfig::default()
        },
    )
    .unwrap();
    assert!(matches!(
        exec3.resume(&id3, None).await,
        Err(WorkflowError::NodeFailed { .. })
    ));

    // 4. No reconciler + retry_orphaned_without_reconciler = true -> recovers
    let store4: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let (id4, run4, nodes4, snap4) = make_orphaned_run(1);
    store4.create_run(run4, nodes4, snap4).await.unwrap();
    let exec4 = WorkflowExecutor::new(
        Arc::clone(&runtime),
        Arc::clone(&store4),
        WorkflowExecutorConfig {
            retry_orphaned_without_reconciler: true,
            ..WorkflowExecutorConfig::default()
        },
    )
    .unwrap();
    assert_eq!(
        exec4.resume(&id4, None).await.unwrap().status,
        WorkflowStatus::Completed
    );

    // 5. prev_attempt == max_attempts exhausted prior to crash
    let store5: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let (id5, run5, nodes5, snap5) = make_orphaned_run(3);
    store5.create_run(run5, nodes5, snap5).await.unwrap();
    let reconciler5 = Arc::new(MockReconciler::ok(ReconcileOutcome::ConfirmedStopped));
    let exec5 = WorkflowExecutor::new(
        Arc::clone(&runtime),
        Arc::clone(&store5),
        WorkflowExecutorConfig::default(),
    )
    .unwrap()
    .with_reconciler(reconciler5);
    assert!(matches!(
        exec5.resume(&id5, None).await,
        Err(WorkflowError::NodeFailed { .. })
    ));

    // 6. Concurrent worker lease Conflict
    let store6: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let (id6, run6, nodes6, snap6) = make_orphaned_run(1);
    store6.create_run(run6, nodes6, snap6).await.unwrap();
    store6
        .acquire_run_lease(&id6, "other-worker", Duration::from_secs(30))
        .await
        .unwrap();
    let exec6 = WorkflowExecutor::new(
        runtime,
        Arc::clone(&store6),
        WorkflowExecutorConfig {
            worker_id: "competing-worker".into(),
            ..WorkflowExecutorConfig::default()
        },
    )
    .unwrap();
    let err6 = exec6.resume(&id6, None).await.unwrap_err();
    assert!(matches!(
        err6,
        WorkflowError::State(StateError::Conflict(_))
    ));
}

#[tokio::test]
async fn apalis_memory_worker_executes_handles_abort_retries_and_shutdown() {
    // 1. Happy path via submit_workflow + build_memory_worker
    let adapter = Arc::new(MockAgentAdapter::new("ag").with_output("mem-ok"));
    let runtime = setup_runtime(vec![adapter]);
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let exec = Arc::new(
        WorkflowExecutor::new(
            Arc::clone(&runtime),
            Arc::clone(&store),
            WorkflowExecutorConfig::default(),
        )
        .unwrap(),
    );

    let mut storage = MemoryStorage::new();
    let graph = WorkflowGraph {
        name: "mem-worker".into(),
        nodes: vec![node("a", "ag", "hello")],
        edges: vec![],
    };
    let run_id = submit_workflow(
        store.as_ref(),
        &mut storage,
        graph,
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let worker = build_memory_worker("mem-w1", storage, Arc::clone(&exec));
    let store_poll = Arc::clone(&store);
    let poll_id = run_id.clone();
    worker
        .run_with_ctx(move |ctx| {
            let store_poll = Arc::clone(&store_poll);
            let poll_id = poll_id.clone();
            async move {
                for _ in 0..100 {
                    let run = store_poll.get_run(&poll_id).await.unwrap();
                    if run.status == WorkflowStatus::Completed {
                        ctx.stop()?;
                        return Ok(());
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                ctx.stop()?;
                Ok(())
            }
        })
        .await
        .unwrap();

    let cp = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp.run.status, WorkflowStatus::Completed);

    // 2. Terminal error wrapped in AbortError stops RetryPolicy retries (runs once)
    let mut retry_storage = MemoryStorage::new();
    let missing_id = WorkflowRunId::new();
    enqueue_memory(
        &mut retry_storage,
        WorkflowJob {
            run_id: missing_id,
            kind: WorkflowJobKind::Resume,
        },
    )
    .await
    .unwrap();

    let exec_abort = Arc::clone(&exec);
    let attempts_seen = Arc::new(AtomicUsize::new(0));
    let attempts_clone = Arc::clone(&attempts_seen);
    let abort_worker = WorkerBuilder::new("abort-check")
        .backend(retry_storage)
        .data(exec_abort)
        .retry(ApalisRetryPolicy::retries(3))
        .build(
            move |job: WorkflowJob,
                  data: apalis::prelude::Data<Arc<WorkflowExecutor>>,
                  wrk: WorkerContext| {
                let attempts_clone = Arc::clone(&attempts_clone);
                async move {
                    attempts_clone.fetch_add(1, Ordering::SeqCst);
                    let res = handle_workflow_job(job, data, wrk.clone()).await;
                    let _ = wrk.stop();
                    res
                }
            },
        );
    abort_worker.run().await.unwrap();
    assert_eq!(attempts_seen.load(Ordering::SeqCst), 1);

    // 3. Transient StateError::Storage is NOT AbortError and DOES retry
    let flaky_store: Arc<dyn StateStore> = Arc::new(FlakyStorageStateStore::new(1));
    let flaky_exec = Arc::new(
        WorkflowExecutor::new(
            Arc::clone(&runtime),
            Arc::clone(&flaky_store),
            WorkflowExecutorConfig::default(),
        )
        .unwrap(),
    );
    let mut flaky_q = MemoryStorage::new();
    let flaky_run_id = submit_workflow(
        flaky_store.as_ref(),
        &mut flaky_q,
        WorkflowGraph {
            name: "flaky-ok".into(),
            nodes: vec![node("a", "ag", "hi")],
            edges: vec![],
        },
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let retry_calls = Arc::new(AtomicUsize::new(0));
    let retry_calls_clone = Arc::clone(&retry_calls);
    let retry_worker = WorkerBuilder::new("retry-check")
        .backend(flaky_q)
        .data(flaky_exec)
        .retry(ApalisRetryPolicy::retries(2))
        .build(
            move |job: WorkflowJob,
                  data: apalis::prelude::Data<Arc<WorkflowExecutor>>,
                  wrk: WorkerContext| {
                let retry_calls_clone = Arc::clone(&retry_calls_clone);
                async move {
                    let count = retry_calls_clone.fetch_add(1, Ordering::SeqCst) + 1;
                    let res = handle_workflow_job(job, data, wrk.clone()).await;
                    if res.is_ok() || count >= 3 {
                        let _ = wrk.stop();
                    }
                    res
                }
            },
        );
    retry_worker.run().await.unwrap();
    assert_eq!(retry_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        flaky_store.get_run(&flaky_run_id).await.unwrap().status,
        WorkflowStatus::Completed
    );

    // 4. build_task sets idempotency_key and max_attempts
    let task = build_task(
        WorkflowJob {
            run_id: WorkflowRunId::from("run-123"),
            kind: WorkflowJobKind::Start,
        },
        5,
    );
    assert_eq!(task.idempotency_key(), Some("run-123"));
    assert_eq!(task.max_attempts(), Some(5));

    // 5. Worker shutdown bridge (wrk.is_shutting_down()) cancels active workflow
    let slow_adapter =
        Arc::new(MockAgentAdapter::new("ag-slow").with_delay(Duration::from_secs(5)));
    let slow_runtime = setup_runtime(vec![Arc::clone(&slow_adapter) as _]);
    let slow_store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let slow_exec = Arc::new(
        WorkflowExecutor::new(
            slow_runtime,
            Arc::clone(&slow_store),
            WorkflowExecutorConfig::default(),
        )
        .unwrap(),
    );
    let mut shut_q = MemoryStorage::new();
    let shut_id = submit_workflow(
        slow_store.as_ref(),
        &mut shut_q,
        WorkflowGraph {
            name: "shutdown-bridge".into(),
            nodes: vec![node("a", "ag-slow", "wait")],
            edges: vec![],
        },
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let shut_worker = build_memory_worker("shut-w", shut_q, slow_exec);
    let slow_store_watch = Arc::clone(&slow_store);
    let shut_id_watch = shut_id.clone();
    shut_worker
        .run_with_ctx(move |ctx| {
            let slow_store_watch = Arc::clone(&slow_store_watch);
            let shut_id_watch = shut_id_watch.clone();
            async move {
                for _ in 0..100 {
                    if slow_store_watch
                        .get_run(&shut_id_watch)
                        .await
                        .unwrap()
                        .status
                        == WorkflowStatus::Running
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                ctx.stop()?;
                Ok(())
            }
        })
        .await
        .unwrap();

    assert_eq!(
        slow_store.get_run(&shut_id).await.unwrap().status,
        WorkflowStatus::Cancelled
    );
}

struct PanickingAdapter {
    id: AgentId,
}

#[async_trait::async_trait]
impl AgentAdapter for PanickingAdapter {
    fn capabilities(&self) -> AgentCapabilities {
        AgentCapabilities {
            agent_id: self.id.clone(),
            name: "panicking".into(),
            supports_streaming: false,
            supports_cancellation: false,
            confirms_remote_cancel: false,
            supports_tools: false,
            tags: Vec::new(),
            max_concurrency: None,
        }
    }

    async fn execute(
        &self,
        _request: AgentRequest,
        _ctx: ExecutionContext,
    ) -> Result<AgentResponse, AgentError> {
        panic!("simulated adapter panic");
    }

    async fn cancel(&self, _execution_id: &ExecutionId) -> Result<(), AgentError> {
        Ok(())
    }
}

#[tokio::test]
async fn worker_task_panic_maps_join_error_to_internal_failure() {
    let runtime = setup_runtime(vec![Arc::new(PanickingAdapter {
        id: AgentId::new("ag-panic"),
    })]);
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let exec = WorkflowExecutor::new(
        runtime,
        Arc::clone(&store),
        WorkflowExecutorConfig::default(),
    )
    .unwrap();

    let mut q = MemoryStorage::new();
    let run_id = submit_workflow(
        store.as_ref(),
        &mut q,
        WorkflowGraph {
            name: "panic-test".into(),
            nodes: vec![node("a", "ag-panic", "boom")],
            edges: vec![],
        },
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let err = exec.resume(&run_id, None).await.unwrap_err();
    match err {
        WorkflowError::NodeFailed { node_id, source } => {
            assert_eq!(node_id, NodeId::new("a"));
            assert!(matches!(source, AgentError::Internal(_)));
        }
        other => panic!("expected NodeFailed, got {other:?}"),
    }

    let cp = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp.run.status, WorkflowStatus::Failed);
    assert!(cp.run.lease_owner.is_none());
    assert_eq!(cp.nodes[&NodeId::new("a")].status, NodeStatus::Failed);
    assert_eq!(cp.nodes[&NodeId::new("a")].attempt, 1);
}

#[tokio::test]
async fn resuming_checkpoint_with_cancelled_node_and_no_failed_node_stays_cancelled() {
    let adapter = Arc::new(MockAgentAdapter::new("ag").with_output("should-not-run"));
    let runtime = setup_runtime(vec![Arc::clone(&adapter) as _]);
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());

    let graph = WorkflowGraph {
        name: "cancelled-node-crash".into(),
        nodes: vec![node("a", "ag", "a"), node("b", "ag", "b")],
        edges: vec![edge("a", "b")],
    };
    let run_id = WorkflowRunId::new();
    let now = Utc::now();
    store
        .create_run(
            WorkflowRunRecord {
                run_id: run_id.clone(),
                workflow_name: graph.name.clone(),
                graph_json: serde_json::to_value(&graph).unwrap(),
                status: WorkflowStatus::Running,
                lease_owner: None,
                lease_expires_at: None,
                created_at: now,
                updated_at: now,
                error: None,
            },
            vec![
                NodeExecutionRecord {
                    run_id: run_id.clone(),
                    node_id: NodeId::new("a"),
                    execution_id: ExecutionId::from("exec-a"),
                    attempt: 1,
                    status: NodeStatus::Cancelled,
                    idempotency_key: format!("{run_id}:a"),
                    output: None,
                    error: Some(AgentError::Cancelled),
                    started_at: Some(now),
                    finished_at: Some(now),
                    rendered_prompt: None,
                    attempt_history: Vec::new(),
                    attempt_history_dropped: 0,
                },
                NodeExecutionRecord {
                    run_id: run_id.clone(),
                    node_id: NodeId::new("b"),
                    execution_id: ExecutionId::new(),
                    attempt: 0,
                    status: NodeStatus::Pending,
                    idempotency_key: format!("{run_id}:b"),
                    output: None,
                    error: None,
                    started_at: None,
                    finished_at: None,
                    rendered_prompt: None,
                    attempt_history: Vec::new(),
                    attempt_history_dropped: 0,
                },
            ],
            serde_json::json!({}),
        )
        .await
        .unwrap();

    let exec = WorkflowExecutor::new(
        runtime,
        Arc::clone(&store),
        WorkflowExecutorConfig::default(),
    )
    .unwrap();

    let err = exec.resume(&run_id, None).await.unwrap_err();
    assert_eq!(err, WorkflowError::Cancelled);
    assert_eq!(adapter.recorded_requests().len(), 0);

    let cp = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp.run.status, WorkflowStatus::Cancelled);
    assert_eq!(cp.nodes[&NodeId::new("a")].status, NodeStatus::Cancelled);
    assert_eq!(cp.nodes[&NodeId::new("b")].status, NodeStatus::Cancelled);
    assert!(cp.run.lease_owner.is_none());
}

#[tokio::test]
async fn long_running_workflow_renews_lease_until_completion() {
    let adapter = Arc::new(
        MockAgentAdapter::new("ag-slow")
            .with_delay(Duration::from_millis(250))
            .with_output("slow-done"),
    );
    let runtime = setup_runtime(vec![adapter]);
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());

    let mut q = MemoryStorage::new();
    let run_id = submit_workflow(
        store.as_ref(),
        &mut q,
        WorkflowGraph {
            name: "lease-renew".into(),
            nodes: vec![node("a", "ag-slow", "work")],
            edges: vec![],
        },
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let exec = Arc::new(
        WorkflowExecutor::new(
            runtime,
            Arc::clone(&store),
            WorkflowExecutorConfig {
                worker_id: "worker-1".into(),
                lease_ttl: Duration::from_millis(80),
                ..WorkflowExecutorConfig::default()
            },
        )
        .unwrap(),
    );

    let exec_task = Arc::clone(&exec);
    let run_id_task = run_id.clone();
    let handle = tokio::spawn(async move { exec_task.resume(&run_id_task, None).await });

    // Wait beyond the initial 80ms TTL: worker-2 must still receive Conflict because heartbeat renewed the lease.
    tokio::time::sleep(Duration::from_millis(140)).await;
    let steal_err = store
        .acquire_run_lease(&run_id, "worker-2", Duration::from_secs(10))
        .await
        .unwrap_err();
    assert!(matches!(steal_err, StateError::Conflict(_)));

    let res = handle.await.unwrap().unwrap();
    assert_eq!(res.status, WorkflowStatus::Completed);
    assert!(store.get_run(&run_id).await.unwrap().lease_owner.is_none());
}

struct LeaseStealingStore {
    inner: InMemoryStateStore,
    steal_on_renew_call: AtomicUsize,
}

impl LeaseStealingStore {
    fn new(steal_on_call: usize) -> Self {
        Self {
            inner: InMemoryStateStore::new(),
            steal_on_renew_call: AtomicUsize::new(steal_on_call),
        }
    }
}

#[async_trait::async_trait]
impl StateStore for LeaseStealingStore {
    async fn create_run(
        &self,
        run: WorkflowRunRecord,
        initial_nodes: Vec<NodeExecutionRecord>,
        initial_context: serde_json::Value,
    ) -> Result<(), StateError> {
        self.inner
            .create_run(run, initial_nodes, initial_context)
            .await
    }

    async fn get_run(&self, run_id: &WorkflowRunId) -> Result<WorkflowRunRecord, StateError> {
        self.inner.get_run(run_id).await
    }

    async fn acquire_run_lease(
        &self,
        run_id: &WorkflowRunId,
        worker_id: &str,
        lease_ttl: Duration,
    ) -> Result<(), StateError> {
        let count = self.steal_on_renew_call.fetch_sub(1, Ordering::SeqCst);
        if count == 0 {
            return Err(StateError::Conflict("lease stolen by worker-2".into()));
        }
        self.inner
            .acquire_run_lease(run_id, worker_id, lease_ttl)
            .await
    }

    async fn release_run_lease(
        &self,
        run_id: &WorkflowRunId,
        worker_id: &str,
    ) -> Result<(), StateError> {
        self.inner.release_run_lease(run_id, worker_id).await
    }

    async fn update_run_status(
        &self,
        run_id: &WorkflowRunId,
        status: WorkflowStatus,
        error: Option<AgentError>,
    ) -> Result<(), StateError> {
        self.inner.update_run_status(run_id, status, error).await
    }

    async fn upsert_node_execution(&self, record: NodeExecutionRecord) -> Result<(), StateError> {
        self.inner.upsert_node_execution(record).await
    }

    async fn list_node_executions(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<Vec<NodeExecutionRecord>, StateError> {
        self.inner.list_node_executions(run_id).await
    }

    async fn save_context_snapshot(
        &self,
        run_id: &WorkflowRunId,
        snapshot: serde_json::Value,
    ) -> Result<(), StateError> {
        self.inner.save_context_snapshot(run_id, snapshot).await
    }

    async fn load_checkpoint(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<WorkflowCheckpoint, StateError> {
        self.inner.load_checkpoint(run_id).await
    }

    async fn list_orphaned_running_nodes(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<Vec<NodeExecutionRecord>, StateError> {
        self.inner.list_orphaned_running_nodes(run_id).await
    }

    async fn list_stale_runs(
        &self,
        older_than: chrono::DateTime<Utc>,
    ) -> Result<Vec<WorkflowRunRecord>, StateError> {
        self.inner.list_stale_runs(older_than).await
    }
}

#[tokio::test]
async fn stolen_lease_aborts_executor_with_conflict() {
    let adapter = Arc::new(
        MockAgentAdapter::new("ag-slow")
            .with_delay(Duration::from_secs(5))
            .with_output("done"),
    );
    let runtime = setup_runtime(vec![adapter]);
    let store: Arc<dyn StateStore> = Arc::new(LeaseStealingStore::new(1));

    let mut q = MemoryStorage::new();
    let run_id = submit_workflow(
        store.as_ref(),
        &mut q,
        WorkflowGraph {
            name: "lease-stolen".into(),
            nodes: vec![node("a", "ag-slow", "wait")],
            edges: vec![],
        },
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let exec = WorkflowExecutor::new(
        runtime,
        Arc::clone(&store),
        WorkflowExecutorConfig {
            worker_id: "worker-1".into(),
            lease_ttl: Duration::from_millis(60),
            ..WorkflowExecutorConfig::default()
        },
    )
    .unwrap();

    let err = exec.resume(&run_id, None).await.unwrap_err();
    assert!(matches!(err, WorkflowError::State(StateError::Conflict(_))));
    assert_eq!(
        store.get_run(&run_id).await.unwrap().status,
        WorkflowStatus::Running
    );
}

#[tokio::test]
async fn dropping_in_flight_workflow_future_releases_lease_promptly() {
    let adapter = Arc::new(
        MockAgentAdapter::new("ag-slow")
            .with_delay(Duration::from_secs(5))
            .with_output("done"),
    );
    let runtime = setup_runtime(vec![adapter]);
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());

    let mut q = MemoryStorage::new();
    let run_id = submit_workflow(
        store.as_ref(),
        &mut q,
        WorkflowGraph {
            name: "drop-lease".into(),
            nodes: vec![node("a", "ag-slow", "wait")],
            edges: vec![],
        },
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let exec1 = WorkflowExecutor::new(
        Arc::clone(&runtime),
        Arc::clone(&store),
        WorkflowExecutorConfig {
            worker_id: "worker-drop".into(),
            lease_ttl: Duration::from_secs(30),
            ..WorkflowExecutorConfig::default()
        },
    )
    .unwrap();

    // Start resume() and drop it via a short timeout while node `a` is running.
    let res = tokio::time::timeout(Duration::from_millis(40), exec1.resume(&run_id, None)).await;
    assert!(res.is_err(), "expected timeout while node is sleeping");

    // Yield briefly so the Drop-spawned lease release executes.
    for _ in 0..20 {
        if store.get_run(&run_id).await.unwrap().lease_owner.is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    assert!(
        store.get_run(&run_id).await.unwrap().lease_owner.is_none(),
        "dropping resume() future must release lease promptly"
    );
    store
        .acquire_run_lease(&run_id, "worker-2", Duration::from_secs(10))
        .await
        .unwrap();
}

struct FailOnRunningUpsertStore {
    inner: InMemoryStateStore,
    remaining_running_upsert_failures: AtomicUsize,
}

impl FailOnRunningUpsertStore {
    fn new(failures: usize) -> Self {
        Self {
            inner: InMemoryStateStore::new(),
            remaining_running_upsert_failures: AtomicUsize::new(failures),
        }
    }
}

#[async_trait::async_trait]
impl StateStore for FailOnRunningUpsertStore {
    async fn create_run(
        &self,
        run: WorkflowRunRecord,
        initial_nodes: Vec<NodeExecutionRecord>,
        initial_context: serde_json::Value,
    ) -> Result<(), StateError> {
        self.inner
            .create_run(run, initial_nodes, initial_context)
            .await
    }

    async fn get_run(&self, run_id: &WorkflowRunId) -> Result<WorkflowRunRecord, StateError> {
        self.inner.get_run(run_id).await
    }

    async fn acquire_run_lease(
        &self,
        run_id: &WorkflowRunId,
        worker_id: &str,
        lease_ttl: Duration,
    ) -> Result<(), StateError> {
        self.inner
            .acquire_run_lease(run_id, worker_id, lease_ttl)
            .await
    }

    async fn release_run_lease(
        &self,
        run_id: &WorkflowRunId,
        worker_id: &str,
    ) -> Result<(), StateError> {
        self.inner.release_run_lease(run_id, worker_id).await
    }

    async fn update_run_status(
        &self,
        run_id: &WorkflowRunId,
        status: WorkflowStatus,
        error: Option<AgentError>,
    ) -> Result<(), StateError> {
        self.inner.update_run_status(run_id, status, error).await
    }

    async fn upsert_node_execution(&self, record: NodeExecutionRecord) -> Result<(), StateError> {
        if record.status == NodeStatus::Running
            && self
                .remaining_running_upsert_failures
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                    if v > 0 {
                        Some(v - 1)
                    } else {
                        None
                    }
                })
                .is_ok()
        {
            return Err(StateError::Storage("transient upsert failure".into()));
        }
        self.inner.upsert_node_execution(record).await
    }

    async fn list_node_executions(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<Vec<NodeExecutionRecord>, StateError> {
        self.inner.list_node_executions(run_id).await
    }

    async fn save_context_snapshot(
        &self,
        run_id: &WorkflowRunId,
        snapshot: serde_json::Value,
    ) -> Result<(), StateError> {
        self.inner.save_context_snapshot(run_id, snapshot).await
    }

    async fn load_checkpoint(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<WorkflowCheckpoint, StateError> {
        self.inner.load_checkpoint(run_id).await
    }

    async fn list_orphaned_running_nodes(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<Vec<NodeExecutionRecord>, StateError> {
        self.inner.list_orphaned_running_nodes(run_id).await
    }

    async fn list_stale_runs(
        &self,
        older_than: chrono::DateTime<Utc>,
    ) -> Result<Vec<WorkflowRunRecord>, StateError> {
        self.inner.list_stale_runs(older_than).await
    }
}

#[tokio::test]
async fn transient_state_error_during_node_running_checkpoint_propagates_non_terminal_state_error()
{
    let adapter = Arc::new(MockAgentAdapter::new("ag").with_output("ok"));
    let runtime = setup_runtime(vec![adapter]);
    let store: Arc<dyn StateStore> = Arc::new(FailOnRunningUpsertStore::new(1));

    let exec = WorkflowExecutor::new(
        runtime,
        Arc::clone(&store),
        WorkflowExecutorConfig::default(),
    )
    .unwrap();

    let mut q = MemoryStorage::new();
    let run_id = submit_workflow(
        store.as_ref(),
        &mut q,
        WorkflowGraph {
            name: "upsert-storage-err".into(),
            nodes: vec![node("a", "ag", "go")],
            edges: vec![],
        },
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let err = exec.resume(&run_id, None).await.unwrap_err();
    assert!(matches!(err, WorkflowError::State(StateError::Storage(_))));
    assert!(!err.is_terminal());

    // Run and node remain non-terminal and recoverable on retry
    let cp = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp.run.status, WorkflowStatus::Running);
    assert_eq!(cp.nodes[&NodeId::new("a")].status, NodeStatus::Pending);
    assert!(cp.run.lease_owner.is_none());

    let recovered = exec.resume(&run_id, None).await.unwrap();
    assert_eq!(recovered.status, WorkflowStatus::Completed);
}

#[tokio::test]
async fn cancel_between_retry_attempts_persists_cancelled_without_attempt_conflict() {
    let adapter = Arc::new(CountingFailingAdapter::new("ag", true, 3, || {
        AgentError::Transport("transient network error".into())
    }));
    let runtime = setup_runtime(vec![adapter]);
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());

    let exec = Arc::new(
        WorkflowExecutor::new(
            runtime,
            Arc::clone(&store),
            WorkflowExecutorConfig {
                default_retry_policy: RetryPolicy {
                    max_attempts: 3,
                    initial_backoff: Duration::from_millis(80),
                    max_backoff: Duration::from_millis(80),
                    backoff_multiplier: 1.0,
                },
                ..WorkflowExecutorConfig::default()
            },
        )
        .unwrap(),
    );

    let mut q = MemoryStorage::new();
    let run_id = submit_workflow(
        store.as_ref(),
        &mut q,
        WorkflowGraph {
            name: "cancel-between-retries".into(),
            nodes: vec![node("a", "ag", "go")],
            edges: vec![],
        },
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let cancel = CancellationToken::new();
    let cancel_trigger = cancel.clone();
    let store_watch = Arc::clone(&store);
    let run_id_watch = run_id.clone();

    let stopper = tokio::spawn(async move {
        for _ in 0..100 {
            if let Ok(nodes) = store_watch.list_node_executions(&run_id_watch).await {
                if nodes.iter().any(|n| n.attempt == 1) {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                    cancel_trigger.cancel();
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });

    let err = exec.resume(&run_id, Some(cancel)).await.unwrap_err();
    stopper.await.unwrap();
    assert!(matches!(err, WorkflowError::Cancelled));

    let cp = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp.run.status, WorkflowStatus::Cancelled);
    let node_a = &cp.nodes[&NodeId::new("a")];
    assert_eq!(node_a.status, NodeStatus::Cancelled);
    assert_eq!(node_a.attempt, 1);
}

struct NodeSpecificRunningFailureStore {
    inner: InMemoryStateStore,
    target_node: NodeId,
    remaining_failures: AtomicUsize,
}

impl NodeSpecificRunningFailureStore {
    fn new(target_node: &str, failures: usize) -> Self {
        Self {
            inner: InMemoryStateStore::new(),
            target_node: NodeId::new(target_node),
            remaining_failures: AtomicUsize::new(failures),
        }
    }
}

#[async_trait::async_trait]
impl StateStore for NodeSpecificRunningFailureStore {
    async fn create_run(
        &self,
        run: WorkflowRunRecord,
        initial_nodes: Vec<NodeExecutionRecord>,
        initial_context: serde_json::Value,
    ) -> Result<(), StateError> {
        self.inner
            .create_run(run, initial_nodes, initial_context)
            .await
    }

    async fn get_run(&self, run_id: &WorkflowRunId) -> Result<WorkflowRunRecord, StateError> {
        self.inner.get_run(run_id).await
    }

    async fn acquire_run_lease(
        &self,
        run_id: &WorkflowRunId,
        worker_id: &str,
        lease_ttl: Duration,
    ) -> Result<(), StateError> {
        self.inner
            .acquire_run_lease(run_id, worker_id, lease_ttl)
            .await
    }

    async fn release_run_lease(
        &self,
        run_id: &WorkflowRunId,
        worker_id: &str,
    ) -> Result<(), StateError> {
        self.inner.release_run_lease(run_id, worker_id).await
    }

    async fn update_run_status(
        &self,
        run_id: &WorkflowRunId,
        status: WorkflowStatus,
        error: Option<AgentError>,
    ) -> Result<(), StateError> {
        self.inner.update_run_status(run_id, status, error).await
    }

    async fn upsert_node_execution(&self, record: NodeExecutionRecord) -> Result<(), StateError> {
        if record.node_id == self.target_node
            && record.status == NodeStatus::Running
            && self
                .remaining_failures
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                    if v > 0 {
                        Some(v - 1)
                    } else {
                        None
                    }
                })
                .is_ok()
        {
            return Err(StateError::Storage(
                "transient sibling upsert failure".into(),
            ));
        }
        self.inner.upsert_node_execution(record).await
    }

    async fn list_node_executions(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<Vec<NodeExecutionRecord>, StateError> {
        self.inner.list_node_executions(run_id).await
    }

    async fn save_context_snapshot(
        &self,
        run_id: &WorkflowRunId,
        snapshot: serde_json::Value,
    ) -> Result<(), StateError> {
        self.inner.save_context_snapshot(run_id, snapshot).await
    }

    async fn load_checkpoint(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<WorkflowCheckpoint, StateError> {
        self.inner.load_checkpoint(run_id).await
    }

    async fn list_orphaned_running_nodes(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<Vec<NodeExecutionRecord>, StateError> {
        self.inner.list_orphaned_running_nodes(run_id).await
    }

    async fn list_stale_runs(
        &self,
        older_than: chrono::DateTime<Utc>,
    ) -> Result<Vec<WorkflowRunRecord>, StateError> {
        self.inner.list_stale_runs(older_than).await
    }
}

#[tokio::test]
async fn transient_state_error_preserves_parallel_sibling_completion_and_recovers() {
    let adapter_a = Arc::new(MockAgentAdapter::new("ag-a").with_output("a-ok"));
    let adapter_b = Arc::new(
        MockAgentAdapter::new("ag-b")
            .with_output("b-ok")
            .with_delay(Duration::from_millis(50)),
    );
    let runtime = setup_runtime(vec![adapter_a, Arc::clone(&adapter_b) as _]);
    let store: Arc<dyn StateStore> = Arc::new(NodeSpecificRunningFailureStore::new("a", 1));

    let exec = WorkflowExecutor::new(
        runtime,
        Arc::clone(&store),
        WorkflowExecutorConfig::default(),
    )
    .unwrap();

    let mut q = MemoryStorage::new();
    let run_id = submit_workflow(
        store.as_ref(),
        &mut q,
        WorkflowGraph {
            name: "parallel-sibling-preserve".into(),
            nodes: vec![node("a", "ag-a", "do-a"), node("b", "ag-b", "do-b")],
            edges: vec![],
        },
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let err = exec.resume(&run_id, None).await.unwrap_err();
    assert!(matches!(err, WorkflowError::State(StateError::Storage(_))));

    let cp = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp.run.status, WorkflowStatus::Running);
    assert_eq!(cp.nodes[&NodeId::new("a")].status, NodeStatus::Pending);
    assert_eq!(cp.nodes[&NodeId::new("b")].status, NodeStatus::Completed);
    assert!(cp.context_snapshot["nodes.b"].is_object());

    let recovered = exec.resume(&run_id, None).await.unwrap();
    assert_eq!(recovered.status, WorkflowStatus::Completed);
    assert_eq!(adapter_b.recorded_requests().len(), 1);
}

struct FailHeartbeatLeaseStore {
    inner: InMemoryStateStore,
    lease_calls: AtomicUsize,
    blocked_worker: Option<&'static str>,
}

impl FailHeartbeatLeaseStore {
    fn new() -> Self {
        Self {
            inner: InMemoryStateStore::new(),
            lease_calls: AtomicUsize::new(0),
            blocked_worker: None,
        }
    }

    fn for_worker(worker: &'static str) -> Self {
        Self {
            inner: InMemoryStateStore::new(),
            lease_calls: AtomicUsize::new(0),
            blocked_worker: Some(worker),
        }
    }
}

#[async_trait::async_trait]
impl StateStore for FailHeartbeatLeaseStore {
    async fn create_run(
        &self,
        run: WorkflowRunRecord,
        initial_nodes: Vec<NodeExecutionRecord>,
        initial_context: serde_json::Value,
    ) -> Result<(), StateError> {
        self.inner
            .create_run(run, initial_nodes, initial_context)
            .await
    }

    async fn get_run(&self, run_id: &WorkflowRunId) -> Result<WorkflowRunRecord, StateError> {
        self.inner.get_run(run_id).await
    }

    async fn acquire_run_lease(
        &self,
        run_id: &WorkflowRunId,
        worker_id: &str,
        lease_ttl: Duration,
    ) -> Result<(), StateError> {
        let should_intercept = self.blocked_worker.is_none_or(|w| w == worker_id);
        if should_intercept {
            let call = self.lease_calls.fetch_add(1, Ordering::SeqCst);
            if call >= 1 {
                return Err(StateError::Storage("heartbeat renewal error".into()));
            }
        }
        self.inner
            .acquire_run_lease(run_id, worker_id, lease_ttl)
            .await
    }

    async fn release_run_lease(
        &self,
        run_id: &WorkflowRunId,
        worker_id: &str,
    ) -> Result<(), StateError> {
        self.inner.release_run_lease(run_id, worker_id).await
    }

    async fn update_run_status(
        &self,
        run_id: &WorkflowRunId,
        status: WorkflowStatus,
        error: Option<AgentError>,
    ) -> Result<(), StateError> {
        self.inner.update_run_status(run_id, status, error).await
    }

    async fn upsert_node_execution(&self, record: NodeExecutionRecord) -> Result<(), StateError> {
        self.inner.upsert_node_execution(record).await
    }

    async fn list_node_executions(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<Vec<NodeExecutionRecord>, StateError> {
        self.inner.list_node_executions(run_id).await
    }

    async fn save_context_snapshot(
        &self,
        run_id: &WorkflowRunId,
        snapshot: serde_json::Value,
    ) -> Result<(), StateError> {
        self.inner.save_context_snapshot(run_id, snapshot).await
    }

    async fn load_checkpoint(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<WorkflowCheckpoint, StateError> {
        self.inner.load_checkpoint(run_id).await
    }

    async fn list_orphaned_running_nodes(
        &self,
        run_id: &WorkflowRunId,
    ) -> Result<Vec<NodeExecutionRecord>, StateError> {
        self.inner.list_orphaned_running_nodes(run_id).await
    }

    async fn list_stale_runs(
        &self,
        older_than: chrono::DateTime<Utc>,
    ) -> Result<Vec<WorkflowRunRecord>, StateError> {
        self.inner.list_stale_runs(older_than).await
    }
}

#[tokio::test]
async fn lease_heartbeat_storage_failure_past_ttl_cancels_worker_and_blocks_stale_writes() {
    let adapter = Arc::new(
        MockAgentAdapter::new("ag-slow")
            .with_output("done")
            .with_delay(Duration::from_millis(350)),
    );
    let runtime = setup_runtime(vec![adapter]);
    let store: Arc<dyn StateStore> = Arc::new(FailHeartbeatLeaseStore::new());

    let exec = WorkflowExecutor::new(
        runtime,
        Arc::clone(&store),
        WorkflowExecutorConfig {
            worker_id: "worker-a".into(),
            lease_ttl: Duration::from_millis(80),
            ..WorkflowExecutorConfig::default()
        },
    )
    .unwrap();

    let mut q = MemoryStorage::new();
    let run_id = submit_workflow(
        store.as_ref(),
        &mut q,
        WorkflowGraph {
            name: "heartbeat-storage-loss".into(),
            nodes: vec![node("a", "ag-slow", "wait")],
            edges: vec![],
        },
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let err = exec.resume(&run_id, None).await.unwrap_err();
    assert!(matches!(err, WorkflowError::State(StateError::Conflict(_))));

    let cp = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp.run.status, WorkflowStatus::Running);
    assert_ne!(cp.nodes[&NodeId::new("a")].status, NodeStatus::Completed);
}

struct SlowReconciler {
    delay: Duration,
    started: Arc<tokio::sync::Notify>,
}

#[async_trait::async_trait]
impl Reconciler for SlowReconciler {
    async fn reconcile(&self, _ctx: ReconcileContext) -> Result<ReconcileOutcome, AgentError> {
        self.started.notify_one();
        tokio::time::sleep(self.delay).await;
        Ok(ReconcileOutcome::ConfirmedStopped)
    }
}

#[tokio::test]
async fn reconcile_stall_past_lease_ttl_prevents_stale_status_overwrite() {
    let store: Arc<dyn StateStore> = Arc::new(FailHeartbeatLeaseStore::for_worker("worker-a"));
    let adapter = Arc::new(MockAgentAdapter::new("ag").with_output("worker-b-ok"));
    let runtime = setup_runtime(vec![adapter]);

    let run_id = WorkflowRunId::new();
    let graph = WorkflowGraph {
        name: "reconcile-stall".into(),
        nodes: vec![node("a", "ag", "go")],
        edges: vec![],
    };
    let now = Utc::now();
    store
        .create_run(
            WorkflowRunRecord {
                run_id: run_id.clone(),
                workflow_name: graph.name.clone(),
                graph_json: serde_json::to_value(&graph).unwrap(),
                status: WorkflowStatus::Running,
                error: None,
                lease_owner: None,
                lease_expires_at: None,
                created_at: now,
                updated_at: now,
            },
            vec![NodeExecutionRecord {
                run_id: run_id.clone(),
                node_id: NodeId::new("a"),
                execution_id: ExecutionId::new(),
                attempt: 1,
                status: NodeStatus::Running,
                idempotency_key: format!("{run_id}:a"),
                output: None,
                error: None,
                started_at: Some(now),
                finished_at: None,
                rendered_prompt: None,
                attempt_history: Vec::new(),
                attempt_history_dropped: 0,
            }],
            serde_json::json!({}),
        )
        .await
        .unwrap();

    let started = Arc::new(tokio::sync::Notify::new());
    let exec_a = WorkflowExecutor::new(
        Arc::clone(&runtime),
        Arc::clone(&store),
        WorkflowExecutorConfig {
            worker_id: "worker-a".into(),
            lease_ttl: Duration::from_millis(80),
            ..WorkflowExecutorConfig::default()
        },
    )
    .unwrap()
    .with_reconciler(Arc::new(SlowReconciler {
        delay: Duration::from_millis(240),
        started: Arc::clone(&started),
    }));

    let exec_b = WorkflowExecutor::new(
        runtime,
        Arc::clone(&store),
        WorkflowExecutorConfig {
            worker_id: "worker-b".into(),
            lease_ttl: Duration::from_secs(5),
            ..WorkflowExecutorConfig::default()
        },
    )
    .unwrap()
    .with_reconciler(Arc::new(MockReconciler::ok(
        ReconcileOutcome::ConfirmedStopped,
    )));

    let run_id_b = run_id.clone();
    let worker_b_task = tokio::spawn(async move {
        started.notified().await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let cancel_b = CancellationToken::new();
        cancel_b.cancel();
        exec_b.resume(&run_id_b, Some(cancel_b)).await
    });

    let err_a = exec_a.resume(&run_id, None).await.unwrap_err();
    let res_b = worker_b_task.await.unwrap();
    assert!(matches!(res_b, Err(WorkflowError::Cancelled)));
    assert!(matches!(
        err_a,
        WorkflowError::State(StateError::Conflict(_))
    ));

    let cp = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp.run.status, WorkflowStatus::Cancelled);
    assert_eq!(cp.nodes[&NodeId::new("a")].status, NodeStatus::Cancelled);
}

#[tokio::test]
async fn prepare_pending_run_persists_pending_run_without_enqueueing() {
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let mut na = node("a", "ag", "hi {{topic}}");
    na.input_keys = vec!["topic".into()];
    let graph = WorkflowGraph {
        name: "prepared".into(),
        nodes: vec![na, node("b", "ag", "b")],
        edges: vec![edge("a", "b")],
    };
    let mut init = BTreeMap::new();
    init.insert("topic".into(), serde_json::json!("x"));

    let run_id = workflow_engine::prepare_pending_run(
        store.as_ref(),
        &graph,
        init,
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let cp = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp.run.status, WorkflowStatus::Pending);
    assert_eq!(cp.run.workflow_name, "prepared");
    assert!(cp.run.lease_owner.is_none());
    assert_eq!(cp.nodes.len(), 2);
    assert!(cp.nodes.values().all(|n| n.status == NodeStatus::Pending));
    assert_eq!(cp.context_snapshot["topic"], serde_json::json!("x"));

    let missing = workflow_engine::prepare_pending_run(
        store.as_ref(),
        &graph,
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await;
    assert!(matches!(missing, Err(WorkflowError::Context(_))));
}
