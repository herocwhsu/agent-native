use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_core::mock::MockAgentAdapter;
use agent_core::{
    AgentAdapter, AgentCapabilities, AgentError, AgentId, AgentRequest, AgentResponse,
    ExecutionContext, FinishReason,
};
use agent_runtime::AgentRuntime;
use chrono::Utc;
use context_manager::ContextConfig;
use state_store::{
    AttemptSummary, InMemoryStateStore, NodeExecutionRecord, NodeId, NodeStatus, StateStore,
    WorkflowCheckpoint, WorkflowRunId, WorkflowRunRecord, WorkflowStatus,
};
use tokio_util::sync::CancellationToken;
use workflow_engine::{
    prepare_pending_run, RetryPolicy, WorkflowEdge, WorkflowError, WorkflowExecutor,
    WorkflowExecutorConfig, WorkflowGraph, WorkflowNodeSpec,
};

fn node(id: &str, agent: &str, prompt: &str, inputs: &[&str]) -> WorkflowNodeSpec {
    WorkflowNodeSpec {
        node_id: NodeId::new(id),
        agent_id: AgentId::new(agent),
        prompt_template: prompt.to_owned(),
        system_prompt: None,
        input_keys: inputs.iter().map(|s| (*s).to_owned()).collect(),
        output_key: None,
        retry_policy: None,
        timeout: None,
        metadata: BTreeMap::new(),
    }
}

struct ProbeAdapter {
    id: AgentId,
    fail_first: usize,
    hang: bool,
    calls: AtomicUsize,
    prompts: Mutex<Vec<String>>,
}

impl ProbeAdapter {
    fn new(id: &str, fail_first: usize, hang: bool) -> Self {
        Self {
            id: AgentId::new(id),
            fail_first,
            hang,
            calls: AtomicUsize::new(0),
            prompts: Mutex::new(Vec::new()),
        }
    }

    fn prompts(&self) -> Vec<String> {
        self.prompts.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl AgentAdapter for ProbeAdapter {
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
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        self.prompts.lock().unwrap().push(request.prompt.clone());
        if self.hang {
            ctx.cancel_token.cancelled().await;
            return Err(AgentError::Cancelled);
        }
        if call < self.fail_first {
            return Err(AgentError::TimedOut(Duration::from_millis(10)));
        }
        Ok(AgentResponse {
            execution_id: ctx.execution_id,
            output: "probe-ok".into(),
            finish_reason: FinishReason::Completed,
            usage: None,
            tool_calls: Vec::new(),
            metadata: BTreeMap::new(),
        })
    }

    async fn cancel(&self, _execution_id: &agent_core::ExecutionId) -> Result<(), AgentError> {
        Ok(())
    }
}

fn executor(
    adapters: Vec<Arc<dyn AgentAdapter>>,
    store: &Arc<dyn StateStore>,
    config: WorkflowExecutorConfig,
) -> WorkflowExecutor {
    let runtime = Arc::new(AgentRuntime::default());
    for adapter in adapters {
        runtime.register_adapter(adapter).unwrap();
    }
    WorkflowExecutor::new(runtime, Arc::clone(store), config).unwrap()
}

fn retry_config(max_attempts: u32) -> WorkflowExecutorConfig {
    WorkflowExecutorConfig {
        default_retry_policy: RetryPolicy {
            max_attempts,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(2),
            backoff_multiplier: 2.0,
        },
        ..WorkflowExecutorConfig::default()
    }
}

async fn prepare(
    store: &Arc<dyn StateStore>,
    graph: &WorkflowGraph,
    init: BTreeMap<String, serde_json::Value>,
    ctx: &ContextConfig,
) -> WorkflowRunId {
    prepare_pending_run(store.as_ref(), graph, init, ctx)
        .await
        .unwrap()
}

async fn checkpoint(store: &Arc<dyn StateStore>, run_id: &WorkflowRunId) -> WorkflowCheckpoint {
    store.load_checkpoint(run_id).await.unwrap()
}

fn single(name: &str, agent: &str, prompt: &str, inputs: &[&str]) -> WorkflowGraph {
    WorkflowGraph {
        name: name.into(),
        nodes: vec![node("a", agent, prompt, inputs)],
        edges: vec![],
    }
}

#[tokio::test]
async fn completed_nodes_record_the_exact_rendered_prompt() {
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let mut a = node("a", "ag", "hello {{name}}", &["name"]);
    a.output_key = Some("out".into());
    let b = node("b", "ag", "got {{out}}", &["out"]);
    let graph = WorkflowGraph {
        name: "chain".into(),
        nodes: vec![a, b],
        edges: vec![WorkflowEdge {
            from: NodeId::new("a"),
            to: NodeId::new("b"),
        }],
    };
    let mut init = BTreeMap::new();
    init.insert("name".into(), serde_json::json!("world"));
    let exec = executor(
        vec![Arc::new(MockAgentAdapter::new("ag").with_output("A-OUT"))],
        &store,
        WorkflowExecutorConfig::default(),
    );
    let run_id = prepare(&store, &graph, init, &ContextConfig::default()).await;

    exec.resume(&run_id, None).await.unwrap();

    let cp = checkpoint(&store, &run_id).await;
    assert_eq!(
        cp.nodes[&NodeId::new("a")].rendered_prompt.as_deref(),
        Some("hello world")
    );
    assert_eq!(
        cp.nodes[&NodeId::new("b")].rendered_prompt.as_deref(),
        Some("got A-OUT")
    );
}

#[tokio::test]
async fn retried_attempt_is_kept_in_history_with_its_error_and_timing() {
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let probe = Arc::new(ProbeAdapter::new("ag", 1, false));
    let exec = executor(vec![Arc::clone(&probe) as _], &store, retry_config(3));
    let graph = single("retry", "ag", "go", &[]);
    let run_id = prepare(&store, &graph, BTreeMap::new(), &ContextConfig::default()).await;

    exec.resume(&run_id, None).await.unwrap();

    let rec = checkpoint(&store, &run_id).await.nodes[&NodeId::new("a")].clone();
    assert_eq!(rec.status, NodeStatus::Completed);
    assert_eq!(rec.attempt, 2);
    assert_eq!(rec.rendered_prompt.as_deref(), Some("go"));
    assert_eq!(rec.attempt_history.len(), 1);
    let first = &rec.attempt_history[0];
    assert_eq!(first.attempt, 1);
    assert_eq!(first.status, NodeStatus::Failed);
    assert!(matches!(first.error, Some(AgentError::TimedOut(_))));
    assert!(first.started_at.is_some() && first.finished_at.is_some());
    assert_eq!(probe.prompts(), vec!["go".to_owned(), "go".to_owned()]);
}

#[tokio::test]
async fn exhausted_retries_keep_prompt_and_earlier_attempts_on_the_failed_record() {
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let exec = executor(
        vec![Arc::new(ProbeAdapter::new("ag", 99, false))],
        &store,
        retry_config(2),
    );
    let graph = single("exhaust", "ag", "go", &[]);
    let run_id = prepare(&store, &graph, BTreeMap::new(), &ContextConfig::default()).await;

    let err = exec.resume(&run_id, None).await.unwrap_err();
    assert!(matches!(err, WorkflowError::NodeFailed { .. }));

    let rec = checkpoint(&store, &run_id).await.nodes[&NodeId::new("a")].clone();
    assert_eq!(rec.status, NodeStatus::Failed);
    assert_eq!(rec.attempt, 2);
    assert_eq!(rec.rendered_prompt.as_deref(), Some("go"));
    assert_eq!(rec.attempt_history.len(), 1);
    assert_eq!(rec.attempt_history[0].attempt, 1);
}

#[tokio::test]
async fn context_merge_failure_keeps_the_agent_output_and_prompt() {
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let ctx = ContextConfig {
        max_entry_bytes: 32,
        max_total_bytes: 64,
    };
    let exec = executor(
        vec![Arc::new(
            MockAgentAdapter::new("ag").with_output("this-output-is-way-too-large"),
        )],
        &store,
        WorkflowExecutorConfig {
            context_config: ctx.clone(),
            ..WorkflowExecutorConfig::default()
        },
    );
    let graph = single("overflow", "ag", "go", &[]);
    let run_id = prepare(&store, &graph, BTreeMap::new(), &ctx).await;

    let err = exec.resume(&run_id, None).await.unwrap_err();
    assert!(matches!(err, WorkflowError::NodeFailed { .. }));

    let rec = checkpoint(&store, &run_id).await.nodes[&NodeId::new("a")].clone();
    assert_eq!(rec.status, NodeStatus::Failed);
    assert_eq!(
        rec.output.as_ref().map(|o| o.output.as_str()),
        Some("this-output-is-way-too-large")
    );
    assert_eq!(rec.rendered_prompt.as_deref(), Some("go"));
}

#[tokio::test]
async fn cancelled_node_keeps_its_prompt() {
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let exec = executor(
        vec![Arc::new(ProbeAdapter::new("ag", 0, true))],
        &store,
        WorkflowExecutorConfig::default(),
    );
    let graph = single("cancel", "ag", "go", &[]);
    let run_id = prepare(&store, &graph, BTreeMap::new(), &ContextConfig::default()).await;
    let token = CancellationToken::new();
    let canceller = token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        canceller.cancel();
    });

    let err = exec.resume(&run_id, Some(token)).await.unwrap_err();
    assert!(matches!(err, WorkflowError::Cancelled));

    let rec = checkpoint(&store, &run_id).await.nodes[&NodeId::new("a")].clone();
    assert_eq!(rec.status, NodeStatus::Cancelled);
    assert_eq!(rec.rendered_prompt.as_deref(), Some("go"));
}

#[tokio::test]
async fn stored_prompt_is_capped_but_the_agent_receives_the_full_prompt() {
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let probe = Arc::new(ProbeAdapter::new("ag", 0, false));
    let exec = executor(
        vec![Arc::clone(&probe) as _],
        &store,
        WorkflowExecutorConfig {
            max_rendered_prompt_bytes: 64,
            ..WorkflowExecutorConfig::default()
        },
    );
    let graph = single("cap", "ag", "{{big}}", &["big"]);
    let mut init = BTreeMap::new();
    init.insert("big".into(), serde_json::json!("é".repeat(200)));
    let run_id = prepare(&store, &graph, init, &ContextConfig::default()).await;

    exec.resume(&run_id, None).await.unwrap();

    assert_eq!(probe.prompts()[0], "é".repeat(200));
    let stored = checkpoint(&store, &run_id).await.nodes[&NodeId::new("a")]
        .rendered_prompt
        .clone()
        .unwrap();
    assert!(stored.starts_with("éé"));
    assert!(stored.contains("…[truncated "));
    let head_len = stored.find('…').unwrap();
    assert!(head_len <= 64, "kept prefix {head_len} exceeds the cap");
    assert!(stored.len() < 200 * 2);
}

#[tokio::test]
async fn existing_attempt_history_is_carried_through_to_the_final_record() {
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let exec = executor(
        vec![Arc::new(ProbeAdapter::new("ag", 0, false))],
        &store,
        WorkflowExecutorConfig::default(),
    );
    let graph = single("resume", "ag", "go", &[]);
    let run_id = prepare(&store, &graph, BTreeMap::new(), &ContextConfig::default()).await;
    let mut seeded = checkpoint(&store, &run_id).await.nodes[&NodeId::new("a")].clone();
    seeded.attempt_history.push(AttemptSummary {
        attempt: 7,
        execution_id: agent_core::ExecutionId::new(),
        status: NodeStatus::Failed,
        error: Some(AgentError::Internal("earlier".into())),
        started_at: Some(Utc::now()),
        finished_at: Some(Utc::now()),
        usage: None,
        metadata: BTreeMap::new(),
    });
    seeded.attempt_history_dropped = 3;
    store.upsert_node_execution(seeded).await.unwrap();

    exec.resume(&run_id, None).await.unwrap();

    let rec = checkpoint(&store, &run_id).await.nodes[&NodeId::new("a")].clone();
    assert_eq!(rec.status, NodeStatus::Completed);
    assert_eq!(rec.attempt_history.len(), 1);
    assert_eq!(rec.attempt_history[0].attempt, 7);
    assert_eq!(rec.attempt_history_dropped, 3);
}

#[tokio::test]
async fn cancel_during_retry_backoff_records_the_attempt_once() {
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let exec = executor(
        vec![Arc::new(ProbeAdapter::new("ag", 99, false))],
        &store,
        WorkflowExecutorConfig {
            default_retry_policy: RetryPolicy {
                max_attempts: 3,
                initial_backoff: Duration::from_secs(30),
                max_backoff: Duration::from_secs(30),
                backoff_multiplier: 1.0,
            },
            ..WorkflowExecutorConfig::default()
        },
    );
    let graph = single("backoff-cancel", "ag", "go", &[]);
    let run_id = prepare(&store, &graph, BTreeMap::new(), &ContextConfig::default()).await;
    let token = CancellationToken::new();
    let canceller = token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        canceller.cancel();
    });

    let err = exec.resume(&run_id, Some(token)).await.unwrap_err();
    assert!(matches!(err, WorkflowError::Cancelled));

    let rec = checkpoint(&store, &run_id).await.nodes[&NodeId::new("a")].clone();
    assert_eq!(rec.status, NodeStatus::Cancelled);
    assert_eq!(rec.attempt, 1);
    assert!(rec.attempt_history.is_empty());
}

#[tokio::test]
async fn crashed_attempt_is_recorded_in_history_when_the_node_is_retried_on_resume() {
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let graph = single("crash", "ag", "go", &[]);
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
    let orphan = NodeExecutionRecord {
        run_id: run_id.clone(),
        node_id: NodeId::new("a"),
        execution_id: agent_core::ExecutionId::from("exec-crashed"),
        attempt: 1,
        status: NodeStatus::Running,
        idempotency_key: format!("{run_id}:a"),
        output: None,
        error: None,
        started_at: Some(now),
        finished_at: None,
        rendered_prompt: Some("go".into()),
        attempt_history: Vec::new(),
        attempt_history_dropped: 0,
    };
    store
        .create_run(run, vec![orphan], serde_json::json!({}))
        .await
        .unwrap();
    let exec = executor(
        vec![Arc::new(ProbeAdapter::new("ag", 0, false))],
        &store,
        WorkflowExecutorConfig {
            retry_orphaned_without_reconciler: true,
            ..WorkflowExecutorConfig::default()
        },
    );

    exec.resume(&run_id, None).await.unwrap();

    let rec = checkpoint(&store, &run_id).await.nodes[&NodeId::new("a")].clone();
    assert_eq!(rec.status, NodeStatus::Completed);
    assert_eq!(rec.attempt, 2);
    assert_eq!(rec.attempt_history.len(), 1);
    let crashed = &rec.attempt_history[0];
    assert_eq!(crashed.attempt, 1);
    assert_eq!(
        crashed.execution_id,
        agent_core::ExecutionId::from("exec-crashed")
    );
    assert_eq!(crashed.status, NodeStatus::Failed);
    assert!(crashed.started_at.is_some() && crashed.finished_at.is_some());
    assert!(matches!(&crashed.error, Some(AgentError::Internal(m)) if m.contains("orphan")));
}

#[tokio::test]
async fn terminal_record_keeps_the_real_attempt_start_time() {
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let exec = executor(
        vec![Arc::new(
            MockAgentAdapter::new("ag")
                .with_output("slow")
                .with_delay(Duration::from_millis(300)),
        )],
        &store,
        WorkflowExecutorConfig::default(),
    );
    let graph = single("latency", "ag", "go", &[]);
    let run_id = prepare(&store, &graph, BTreeMap::new(), &ContextConfig::default()).await;

    exec.resume(&run_id, None).await.unwrap();

    let rec = checkpoint(&store, &run_id).await.nodes[&NodeId::new("a")].clone();
    let elapsed = rec.finished_at.unwrap() - rec.started_at.unwrap();
    assert!(
        elapsed >= chrono::Duration::milliseconds(250),
        "started_at must be when the attempt began, got {elapsed}"
    );
}

#[tokio::test]
async fn node_timeout_overrides_the_supervisor_default() {
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let exec = executor(
        vec![Arc::new(ProbeAdapter::new("ag", 0, true))],
        &store,
        retry_config(1),
    );
    let mut n = node("a", "ag", "go", &[]);
    n.timeout = Some(Duration::from_millis(150));
    let graph = WorkflowGraph {
        name: "node-timeout".into(),
        nodes: vec![n],
        edges: vec![],
    };
    let run_id = prepare(&store, &graph, BTreeMap::new(), &ContextConfig::default()).await;

    let started = std::time::Instant::now();
    let _ = exec.resume(&run_id, None).await;
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "node timeout of 150ms must apply, not the 300s default"
    );
    let rec = checkpoint(&store, &run_id).await.nodes[&NodeId::new("a")].clone();
    assert_eq!(rec.status, NodeStatus::Failed);
    assert!(matches!(rec.error, Some(AgentError::TimedOut(_))));
}

#[test]
fn example_workflow_gives_every_agent_node_a_1200_second_timeout() {
    let graph: WorkflowGraph = serde_json::from_str(include_str!(
        "../../../examples/repo-crud/crud-workflow.json"
    ))
    .unwrap();
    assert!(!graph.nodes.is_empty());
    for n in &graph.nodes {
        assert_eq!(
            n.timeout,
            Some(Duration::from_secs(1200)),
            "node {} must set timeout 1200s",
            n.node_id.as_str()
        );
    }
}
