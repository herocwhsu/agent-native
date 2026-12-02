use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_adapter_a2a::A2aAdapterConfig;
use agent_core::mock::MockAgentAdapter;
use agent_core::{
    AgentAdapter, AgentError, AgentId, AgentResponse, ExecutionId, FinishReason, TokenUsage,
};
use agent_native_server::{
    build_router, A2aConnector, ServerConfig, ServerState, WorkflowDispatcher,
};
use agent_native_worker::{JobEnqueuer, WorkerError};
use agent_runtime::AgentRuntime;
use async_trait::async_trait;
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use futures::StreamExt;
use policy_engine::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AuditCategory, AuditDecision, AuditEvent,
    AuditSink, BudgetTracker, InteractiveApprovalGate, PolicyAction,
};
use serde_json::{json, Value};
use state_store::{
    AttemptSummary, InMemoryStateStore, NodeExecutionRecord, NodeId, NodeStatus, StateStore,
    WorkflowRunId, WorkflowRunRecord, WorkflowStatus,
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;
use workflow_engine::{WorkflowExecutor, WorkflowExecutorConfig, WorkflowJob, WorkflowJobKind};
use workflow_evaluator::{CriteriaEvaluator, Criterion};
use workflow_planner::{
    DraftNodeSpec, DraftWorkflowPlan, GoalRunner, GoalRunnerConfig, PlanRequest, PlannerError,
    WorkflowPlanner,
};

fn test_state_value(mut config: ServerConfig) -> ServerState {
    config.max_workflow_wait_timeout = Duration::from_secs(2);
    let runtime = Arc::new(AgentRuntime::default());
    runtime
        .register_adapter(Arc::new(MockAgentAdapter::new("echo").with_output("done")))
        .unwrap();
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let executor_config = WorkflowExecutorConfig::default();
    let executor = Arc::new(
        WorkflowExecutor::new(
            Arc::clone(&runtime),
            Arc::clone(&store),
            executor_config.clone(),
        )
        .unwrap(),
    );
    let dispatcher = WorkflowDispatcher::direct(
        executor,
        Arc::clone(&store),
        executor_config.context_config,
        config.max_tracked_workflows,
    );
    ServerState::new(config, runtime, store, dispatcher).unwrap()
}

fn test_state(config: ServerConfig) -> Arc<ServerState> {
    Arc::new(test_state_value(config))
}

fn graph(nodes: usize) -> Value {
    let nodes = (0..nodes)
        .map(|index| {
            json!({
                "node_id": format!("node-{index}"),
                "agent_id": "echo",
                "prompt_template": "run",
                "input_keys": []
            })
        })
        .collect::<Vec<_>>();
    json!({"name": "test", "nodes": nodes, "edges": []})
}

async fn call(state: Arc<ServerState>, request: Request<Body>) -> (StatusCode, Value) {
    let response = build_router(state).oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 2_000_000).await.unwrap();
    let body = serde_json::from_slice(&bytes)
        .unwrap_or(Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, body)
}

#[tokio::test]
async fn api_requires_exact_bearer_token() {
    let state = test_state(ServerConfig {
        api_token: Some("secret".into()),
        ..ServerConfig::default()
    });
    for authorization in [None, Some("Bearer short"), Some("Bearer secret-long")] {
        let mut request = Request::builder().uri("/api/v1/agents");
        if let Some(value) = authorization {
            request = request.header("authorization", value);
        }
        let (status, body) = call(Arc::clone(&state), request.body(Body::empty()).unwrap()).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    }
    let (status, _) = call(
        state,
        Request::builder()
            .uri("/api/v1/agents")
            .header("authorization", "Bearer secret")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn workflow_rejects_graph_bounds_before_validation() {
    let state = test_state(ServerConfig {
        max_graph_nodes: 1,
        ..ServerConfig::default()
    });
    let body = json!({"graph": graph(2), "initial_context": {}});
    let (status, response) = call(
        state,
        Request::post("/api/v1/workflows")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{response}");
    assert!(response["error"]
        .as_str()
        .unwrap()
        .contains("max_graph_nodes"));

    let edge_state = test_state(ServerConfig {
        max_graph_edges: 1,
        ..ServerConfig::default()
    });
    let edge_body = json!({
        "graph": {
            "name": "edges",
            "nodes": [],
            "edges": [
                {"from": "a", "to": "b"},
                {"from": "b", "to": "c"}
            ]
        },
        "initial_context": {}
    });
    let (status, response) = call(
        edge_state,
        Request::post("/api/v1/workflows")
            .header("content-type", "application/json")
            .body(Body::from(edge_body.to_string()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{response}");
    assert!(response["error"]
        .as_str()
        .unwrap()
        .contains("max_graph_edges"));
}

#[tokio::test]
async fn direct_workflow_waits_and_status_is_queryable() {
    let state = test_state(ServerConfig::default());
    let body = json!({
        "graph": graph(1),
        "initial_context": BTreeMap::<String, Value>::new(),
        "wait": true
    });
    let (status, response) = call(
        Arc::clone(&state),
        Request::post("/api/v1/workflows")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(response["status"], "completed");
    let run_id = response["run_id"].as_str().unwrap();
    let (get_status, run) = call(
        state,
        Request::get(format!("/api/v1/workflows/{run_id}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(get_status, StatusCode::OK);
    assert_eq!(run["status"], "completed");
}

#[tokio::test]
async fn body_limit_returns_payload_too_large() {
    let state = test_state(ServerConfig {
        max_request_body_bytes: 32,
        ..ServerConfig::default()
    });
    let (status, _) = call(
        state,
        Request::post("/api/v1/workflows")
            .header("content-type", "application/json")
            .body(Body::from("x".repeat(64)))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn health_readiness_metrics_and_dashboard_are_hardened() {
    let state = test_state(ServerConfig {
        api_token: Some("metrics-secret".into()),
        protect_metrics: true,
        ..ServerConfig::default()
    });
    let response = build_router(Arc::clone(&state))
        .oneshot(Request::get("/healthz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    state.set_ready(false);
    let response = build_router(Arc::clone(&state))
        .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let (status, _) = call(
        Arc::clone(&state),
        Request::get("/metrics").body(Body::empty()).unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let response = build_router(Arc::clone(&state))
        .oneshot(
            Request::get("/metrics")
                .header("authorization", "Bearer metrics-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "text/plain; version=0.0.4; charset=utf-8"
    );
    let response = build_router(state)
        .oneshot(Request::get("/dashboard").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers().contains_key("content-security-policy"));
    assert_eq!(response.headers()["x-content-type-options"], "nosniff");
    let html = String::from_utf8(
        to_bytes(response.into_body(), 1_000_000)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    for forbidden in [
        "innerHTML",
        "outerHTML",
        "insertAdjacentHTML",
        "localStorage",
        "<script src=",
    ] {
        assert!(!html.contains(forbidden), "dashboard contains {forbidden}");
    }
    assert!(html.contains("textContent"));
    assert!(
        html.contains("/api/v1/events/stream"),
        "dashboard must stream SSE"
    );
    assert!(html.contains("AbortController"));
    assert!(html.contains("getReader()"));
    assert!(html.contains("document.createElement('li')"));
}

#[tokio::test]
async fn agents_list_delete_and_a2a_validation_map_statuses() {
    let state = test_state(ServerConfig::default());
    let (status, agents) = call(
        Arc::clone(&state),
        Request::get("/api/v1/agents").body(Body::empty()).unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(agents.as_array().unwrap().len(), 1);
    let bad_poll = json!({
        "agent_id": "remote", "name": "Remote", "base_url": "https://example.com",
        "poll_interval_ms": 49, "max_polls": 1
    });
    let (status, _) = call(
        Arc::clone(&state),
        Request::post("/api/v1/agents/a2a")
            .header("content-type", "application/json")
            .body(Body::from(bad_poll.to_string()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let ssrf = json!({
        "agent_id": "remote", "name": "Remote", "base_url": "http://127.0.0.1:1"
    });
    let (status, _) = call(
        Arc::clone(&state),
        Request::post("/api/v1/agents/a2a")
            .header("content-type", "application/json")
            .body(Body::from(ssrf.to_string()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let duplicate = json!({
        "agent_id": "echo", "name": "Echo", "base_url": "https://example.com"
    });
    let (status, _) = call(
        Arc::clone(&state),
        Request::post("/api/v1/agents/a2a")
            .header("content-type", "application/json")
            .body(Body::from(duplicate.to_string()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = call(
        Arc::clone(&state),
        Request::delete("/api/v1/agents/echo")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = call(
        state,
        Request::delete("/api/v1/agents/echo")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[derive(Debug)]
struct FakeA2aConnector {
    fail: bool,
}

#[async_trait]
impl A2aConnector for FakeA2aConnector {
    async fn connect(&self, config: A2aAdapterConfig) -> Result<Arc<dyn AgentAdapter>, AgentError> {
        if self.fail {
            return Err(AgentError::Transport("discovery failed".into()));
        }
        Ok(Arc::new(
            MockAgentAdapter::new(config.agent_id).with_name(config.name),
        ))
    }
}

#[tokio::test]
async fn a2a_discovery_success_is_created_and_failure_is_bad_gateway() {
    let state = Arc::new(
        test_state_value(ServerConfig::default())
            .with_a2a_connector(Arc::new(FakeA2aConnector { fail: false })),
    );
    let body = json!({
        "agent_id": "remote", "name": "Remote", "base_url": "https://example.com"
    });
    let (status, response) = call(
        Arc::clone(&state),
        Request::post("/api/v1/agents/a2a")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{response}");
    assert_eq!(response["agent_id"], "remote");

    let state = Arc::new(
        test_state_value(ServerConfig::default())
            .with_a2a_connector(Arc::new(FakeA2aConnector { fail: true })),
    );
    let body = json!({
        "agent_id": "broken", "name": "Broken", "base_url": "https://example.com"
    });
    let (status, _) = call(
        state,
        Request::post("/api/v1/agents/a2a")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
}

#[derive(Clone, Default)]
struct RecordingEnqueuer(Arc<Mutex<Vec<WorkflowJob>>>);

#[async_trait]
impl JobEnqueuer for RecordingEnqueuer {
    async fn enqueue_recovery(
        &self,
        job: WorkflowJob,
        _recovery_key: &str,
    ) -> Result<(), WorkerError> {
        self.0.lock().unwrap().push(job);
        Ok(())
    }
}

#[tokio::test]
async fn queue_submission_persists_pending_and_cancel_marks_it_cancelled() {
    let config = ServerConfig::default();
    let runtime = Arc::new(AgentRuntime::default());
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let enqueuer = RecordingEnqueuer::default();
    let dispatcher = WorkflowDispatcher::queue(
        enqueuer.clone(),
        Arc::clone(&store),
        WorkflowExecutorConfig::default().context_config,
        4,
    );
    let state = Arc::new(ServerState::new(config, runtime, store, dispatcher).unwrap());
    let body = json!({"graph": graph(1), "initial_context": {}});
    let (status, response) = call(
        Arc::clone(&state),
        Request::post("/api/v1/workflows")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{response}");
    let run_id = response["run_id"].as_str().unwrap();
    let jobs = enqueuer.0.lock().unwrap().clone();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].kind, WorkflowJobKind::Start);
    let (status, response) = call(
        Arc::clone(&state),
        Request::post(format!("/api/v1/workflows/{run_id}/cancel"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{response}");
    assert_eq!(response["status"], "cancelled");

    let (status, response) = call(
        Arc::clone(&state),
        Request::post("/api/v1/workflows")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{response}");
    let remote_run_id = response["run_id"].as_str().unwrap().to_owned();
    state
        .store
        .acquire_run_lease(
            &state_store::WorkflowRunId(remote_run_id.clone()),
            "remote-worker",
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    let (status, response) = call(
        state,
        Request::post(format!("/api/v1/workflows/{remote_run_id}/cancel"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{response}");
}

#[tokio::test]
async fn terminal_and_missing_cancellation_are_conflict_and_not_found() {
    let state = test_state(ServerConfig::default());
    let body = json!({"graph": graph(1), "initial_context": {}, "wait": true});
    let (_, response) = call(
        Arc::clone(&state),
        Request::post("/api/v1/workflows")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await;
    let run_id = response["run_id"].as_str().unwrap();
    let (status, _) = call(
        Arc::clone(&state),
        Request::post(format!("/api/v1/workflows/{run_id}/cancel"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = call(
        state,
        Request::post("/api/v1/workflows/missing/cancel")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = call(
        test_state(ServerConfig::default()),
        Request::get("/api/v1/workflows/missing")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn direct_capacity_and_wait_timeout_are_enforced() {
    let config = ServerConfig {
        max_tracked_workflows: 1,
        max_workflow_wait_timeout: Duration::from_millis(1),
        ..ServerConfig::default()
    };
    let runtime = Arc::new(AgentRuntime::default());
    runtime
        .register_adapter(Arc::new(
            MockAgentAdapter::new("slow")
                .with_delay(Duration::from_millis(100))
                .with_output("done"),
        ))
        .unwrap();
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let executor_config = WorkflowExecutorConfig::default();
    let executor = Arc::new(
        WorkflowExecutor::new(
            Arc::clone(&runtime),
            Arc::clone(&store),
            executor_config.clone(),
        )
        .unwrap(),
    );
    let dispatcher = WorkflowDispatcher::direct(
        executor,
        Arc::clone(&store),
        executor_config.context_config,
        1,
    );
    config.validate().unwrap();
    let state = Arc::new(ServerState::new(config, runtime, store, dispatcher).unwrap());
    let slow_graph = json!({
        "name": "slow",
        "nodes": [{"node_id": "slow", "agent_id": "slow", "prompt_template": "run", "input_keys": []}],
        "edges": []
    });
    let (status, response) = call(
        Arc::clone(&state),
        Request::post("/api/v1/workflows")
            .header("content-type", "application/json")
            .body(Body::from(json!({"graph": slow_graph}).to_string()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{response}");
    let (status, _) = call(
        Arc::clone(&state),
        Request::post("/api/v1/workflows")
            .header("content-type", "application/json")
            .body(Body::from(json!({"graph": graph(1)}).to_string()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    let run_id = response["run_id"].as_str().unwrap();
    let (status, _) = call(
        Arc::clone(&state),
        Request::post(format!("/api/v1/workflows/{run_id}/cancel"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(20)).await;

    let slow_graph = json!({
        "name": "slow-wait",
        "nodes": [{"node_id": "slow", "agent_id": "slow", "prompt_template": "run", "input_keys": []}],
        "edges": []
    });
    let (status, _) = call(
        state,
        Request::post("/api/v1/workflows")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"graph": slow_graph, "wait": true}).to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
}

#[derive(Clone)]
struct RecordingPlanner {
    seen: Arc<Mutex<Option<BTreeMap<String, Value>>>>,
    delay: Duration,
}

type SeenGoalContext = Arc<Mutex<Option<BTreeMap<String, Value>>>>;

#[async_trait]
impl WorkflowPlanner for RecordingPlanner {
    async fn plan(
        &self,
        request: &PlanRequest,
        _cancel: Option<CancellationToken>,
    ) -> Result<DraftWorkflowPlan, PlannerError> {
        *self.seen.lock().unwrap() = Some(request.goal.initial_context.clone());
        tokio::time::sleep(self.delay).await;
        Ok(DraftWorkflowPlan {
            name: "goal".into(),
            nodes: vec![DraftNodeSpec {
                node_id: NodeId::new("step"),
                agent_id: Some(AgentId::new("echo")),
                agent_requirement: None,
                prompt_template: "run".into(),
                system_prompt: None,
                input_keys: vec![],
                output_key: Some("answer".into()),
                retry_policy: None,
                timeout_ms: None,
                metadata: BTreeMap::new(),
            }],
            edges: vec![],
        })
    }
}

fn state_with_goal_runner(
    timeout: Duration,
    planner_delay: Duration,
) -> (Arc<ServerState>, SeenGoalContext) {
    let config = ServerConfig {
        max_goal_timeout: timeout,
        ..ServerConfig::default()
    };
    let state = test_state_value(config);
    let seen = Arc::new(Mutex::new(None));
    let planner = Arc::new(RecordingPlanner {
        seen: Arc::clone(&seen),
        delay: planner_delay,
    });
    let evaluator =
        Arc::new(CriteriaEvaluator::try_new(vec![Criterion::RequireAllNodesCompleted]).unwrap());
    let runner = GoalRunner::try_new(
        Arc::clone(&state.runtime),
        Arc::clone(&state.store),
        WorkflowExecutorConfig::default(),
        None,
        planner,
        evaluator,
        GoalRunnerConfig::default(),
    )
    .unwrap();
    (Arc::new(state.with_goal_runner(Arc::new(runner))), seen)
}

#[tokio::test]
async fn goals_merge_overrides_report_unconfigured_and_timeout() {
    let (status, _) = call(
        test_state(ServerConfig::default()),
        Request::post("/api/v1/goals")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"goal": {"goal_id": "g", "objective": "do"}}).to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
    let (state, seen) = state_with_goal_runner(Duration::from_secs(2), Duration::ZERO);
    let body = json!({
        "goal": {"goal_id": "g", "objective": "do", "initial_context": {"key": "old"}},
        "context_overrides": {"key": "new", "extra": 1}
    });
    let (status, response) = call(
        state,
        Request::post("/api/v1/goals")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{response}");
    let observed = seen.lock().unwrap().clone().unwrap();
    assert_eq!(observed["key"], "new");
    assert_eq!(observed["extra"], 1);
    let (state, _) = state_with_goal_runner(Duration::from_millis(1), Duration::from_millis(50));
    let (status, _) = call(
        state,
        Request::post("/api/v1/goals")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"goal": {"goal_id": "g", "objective": "do"}}).to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
}

#[tokio::test]
async fn approvals_budget_and_audit_routes_enforce_contracts() {
    let gate = Arc::new(InteractiveApprovalGate::try_new(4).unwrap());
    let budget = Arc::new(BudgetTracker::default());
    let audit = Arc::new(agent_native_server::ServerAuditLog::try_new(3, None).unwrap());
    for index in 1..=5 {
        audit
            .record(AuditEvent {
                seq: 0,
                timestamp: chrono::Utc::now(),
                actor_agent_id: AgentId::new("actor"),
                execution_id: ExecutionId::new(),
                category: AuditCategory::Approval,
                action: format!("a{index}"),
                decision: AuditDecision::Approved,
                details: Value::Null,
            })
            .await
            .unwrap();
    }
    let state = Arc::new(test_state_value(ServerConfig::default()).with_governance(
        Arc::clone(&gate),
        budget,
        Arc::clone(&audit),
    ));
    let request = ApprovalRequest {
        request_id: "approval-1".into(),
        idempotency_key: None,
        actor_agent_id: AgentId::new("actor"),
        execution_id: ExecutionId::new(),
        action: PolicyAction::AgentExecute {
            agent_id: AgentId::new("echo"),
            tags: vec![],
            prompt_bytes: 3,
            metadata_keys: vec![],
        },
        reason: "needs review".into(),
        created_at: chrono::Utc::now(),
    };
    let gate_task = Arc::clone(&gate);
    let pending = tokio::spawn(async move {
        gate_task
            .request_approval(request, Duration::from_secs(2), None)
            .await
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    let (status, approvals) = call(
        Arc::clone(&state),
        Request::get("/api/v1/approvals")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(approvals.as_array().unwrap().len(), 1);
    let (status, _) = call(
        Arc::clone(&state),
        Request::post("/api/v1/approvals/approval-1/decision")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"approved": false, "approver": "reviewer"}).to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = call(
        Arc::clone(&state),
        Request::post("/api/v1/approvals/approval-1/decision")
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"approved": true, "approver": "reviewer"}).to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(matches!(
        pending.await.unwrap().unwrap(),
        ApprovalDecision::Approved { .. }
    ));
    let (status, budget) = call(
        Arc::clone(&state),
        Request::get("/api/v1/budget?agent_id=echo")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(budget["agent"]["agent_id"], "echo");
    let (status, events) = call(
        state,
        Request::get("/api/v1/audit?limit=2")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let seqs: Vec<u64> = events
        .as_array()
        .unwrap()
        .iter()
        .map(|event| event["seq"].as_u64().unwrap())
        .collect();
    assert_eq!(seqs, vec![5, 6]);
}

#[tokio::test]
async fn sse_subscriber_limit_returns_service_unavailable() {
    let state = test_state(ServerConfig {
        max_sse_subscribers: 1,
        ..ServerConfig::default()
    });
    let first = build_router(Arc::clone(&state))
        .oneshot(
            Request::get("/api/v1/events/stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let second = build_router(state)
        .oneshot(
            Request::get("/api/v1/events/stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(second.status(), StatusCode::SERVICE_UNAVAILABLE);
    drop(first);
}

#[tokio::test]
async fn sse_stream_forwards_agent_events_and_lagged_warning() {
    let config = ServerConfig {
        sse_buffer_capacity: 1,
        ..ServerConfig::default()
    };
    let runtime = Arc::new(AgentRuntime::new(agent_runtime::AgentRuntimeConfig {
        event_bus_capacity: 1,
        ..agent_runtime::AgentRuntimeConfig::default()
    }));
    runtime
        .register_adapter(Arc::new(
            MockAgentAdapter::new("events").with_chunks(["one", "two"]),
        ))
        .unwrap();
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let executor_config = WorkflowExecutorConfig::default();
    let executor = Arc::new(
        WorkflowExecutor::new(
            Arc::clone(&runtime),
            Arc::clone(&store),
            executor_config.clone(),
        )
        .unwrap(),
    );
    let dispatcher = WorkflowDispatcher::direct(
        executor,
        store,
        executor_config.context_config,
        config.max_tracked_workflows,
    );
    let state = Arc::new(
        ServerState::new(
            config,
            Arc::clone(&runtime),
            Arc::new(InMemoryStateStore::new()),
            dispatcher,
        )
        .unwrap(),
    );
    let response = build_router(state)
        .oneshot(
            Request::get("/api/v1/events/stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let mut stream = response.into_body().into_data_stream();
    for _ in 0..6 {
        runtime
            .execute(
                &AgentId::new("events"),
                agent_core::AgentRequest::new("run"),
                None,
            )
            .await
            .unwrap();
    }
    let mut received = String::new();
    for _ in 0..12 {
        let chunk = tokio::time::timeout(Duration::from_secs(1), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        received.push_str(&String::from_utf8_lossy(&chunk));
        if received.contains("event: lagged") && received.contains("event: agent_event") {
            break;
        }
    }
    assert!(received.contains("event: agent_event"), "{received}");
    assert!(received.contains("event: lagged"), "{received}");
}

#[derive(Clone)]
struct FailingPlanner(fn() -> PlannerError);

#[async_trait]
impl WorkflowPlanner for FailingPlanner {
    async fn plan(
        &self,
        _request: &PlanRequest,
        _cancel: Option<CancellationToken>,
    ) -> Result<DraftWorkflowPlan, PlannerError> {
        Err((self.0)())
    }
}

async fn goal_status_for(error: fn() -> PlannerError, goal: Value) -> StatusCode {
    let state = test_state_value(ServerConfig::default());
    let evaluator =
        Arc::new(CriteriaEvaluator::try_new(vec![Criterion::RequireAllNodesCompleted]).unwrap());
    let runner = GoalRunner::try_new(
        Arc::clone(&state.runtime),
        Arc::clone(&state.store),
        WorkflowExecutorConfig::default(),
        None,
        Arc::new(FailingPlanner(error)),
        evaluator,
        GoalRunnerConfig::default(),
    )
    .unwrap();
    let state = Arc::new(state.with_goal_runner(Arc::new(runner)));
    let (status, _) = call(
        state,
        Request::post("/api/v1/goals")
            .header("content-type", "application/json")
            .body(Body::from(json!({ "goal": goal }).to_string()))
            .unwrap(),
    )
    .await;
    status
}

#[tokio::test]
async fn goal_errors_map_to_client_upstream_and_cancel_statuses() {
    let goal = json!({"goal_id": "g", "objective": "do", "constraints": {"max_iterations": 1}});
    assert_eq!(
        goal_status_for(
            || PlannerError::Agent(AgentError::Transport("down".into())),
            goal.clone()
        )
        .await,
        StatusCode::BAD_GATEWAY
    );
    assert_eq!(
        goal_status_for(
            || PlannerError::Evaluator(workflow_planner::EvaluatorError::ParseError("x".into())),
            goal.clone()
        )
        .await,
        StatusCode::BAD_GATEWAY
    );
    assert_eq!(
        goal_status_for(|| PlannerError::Cancelled, goal.clone()).await,
        StatusCode::REQUEST_TIMEOUT
    );
    assert_eq!(
        goal_status_for(
            || PlannerError::Cancelled,
            json!({"goal_id": "", "objective": "do"})
        )
        .await,
        StatusCode::BAD_REQUEST,
        "invalid goal fields are a client error"
    );
}

#[test]
fn planner_error_status_mapping_covers_every_variant() {
    use agent_native_server::routes::planner_error_status;
    use std::time::Duration;
    let cases = [
        (
            PlannerError::InvalidPlan("x".into()),
            StatusCode::BAD_REQUEST,
        ),
        (
            PlannerError::InvalidConfig("x".into()),
            StatusCode::BAD_REQUEST,
        ),
        (
            PlannerError::NoMatchingAgent("x".into()),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (PlannerError::Cancelled, StatusCode::REQUEST_TIMEOUT),
        (
            PlannerError::TimedOut(Duration::from_secs(1)),
            StatusCode::GATEWAY_TIMEOUT,
        ),
        (
            PlannerError::Agent(AgentError::Transport("x".into())),
            StatusCode::BAD_GATEWAY,
        ),
        (
            PlannerError::Workflow(workflow_engine::WorkflowError::Cancelled),
            StatusCode::BAD_GATEWAY,
        ),
    ];
    for (error, expected) in cases {
        assert_eq!(planner_error_status(&error), expected, "{error}");
    }
}

#[derive(Debug)]
struct SsrfBlockingConnector;

#[async_trait]
impl A2aConnector for SsrfBlockingConnector {
    async fn connect(
        &self,
        _config: A2aAdapterConfig,
    ) -> Result<Arc<dyn AgentAdapter>, AgentError> {
        Err(AgentError::InvalidRequest(
            "blocked by SSRF policy: all resolved addresses are private".into(),
        ))
    }
}

#[tokio::test]
async fn a2a_dns_ssrf_block_during_discovery_is_unprocessable_not_bad_gateway() {
    let state = Arc::new(
        test_state_value(ServerConfig::default())
            .with_a2a_connector(Arc::new(SsrfBlockingConnector)),
    );
    let body = json!({
        "agent_id": "rebind", "name": "Rebind", "base_url": "https://rebind.example"
    });
    let (status, _) = call(
        state,
        Request::post("/api/v1/agents/a2a")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

fn authed_get(uri: &str, token: &str) -> Request<Body> {
    Request::get(uri)
        .header("authorization", format!("Bearer {token}"))
        .body(Body::empty())
        .unwrap()
}

async fn insert_completed_run_with_nodes(store: &dyn StateStore, run_id: &str) {
    let now = chrono::Utc::now();
    let run_id = WorkflowRunId(run_id.into());
    let run = WorkflowRunRecord {
        run_id: run_id.clone(),
        workflow_name: "record-test".into(),
        graph_json: graph(2),
        status: WorkflowStatus::Completed,
        lease_owner: None,
        lease_expires_at: None,
        created_at: now,
        updated_at: now,
        error: None,
    };
    let exec_b = ExecutionId::new();
    let node_b = NodeExecutionRecord {
        run_id: run_id.clone(),
        node_id: NodeId::new("b-second"),
        execution_id: exec_b.clone(),
        attempt: 2,
        status: NodeStatus::Completed,
        idempotency_key: "key-b".into(),
        output: Some(AgentResponse {
            execution_id: exec_b,
            output: "b-out".into(),
            finish_reason: FinishReason::Completed,
            usage: Some(TokenUsage {
                input_tokens: 10,
                output_tokens: 5,
            }),
            tool_calls: Vec::new(),
            metadata: BTreeMap::new(),
        }),
        error: None,
        started_at: Some(now),
        finished_at: Some(now),
        rendered_prompt: Some("prompt for b".into()),
        attempt_history: vec![AttemptSummary {
            attempt: 1,
            execution_id: ExecutionId::new(),
            status: NodeStatus::Failed,
            error: Some(AgentError::Transport("transient".into())),
            started_at: Some(now),
            finished_at: Some(now),
            usage: None,
            metadata: BTreeMap::new(),
        }],
        attempt_history_dropped: 0,
    };
    let exec_a = ExecutionId::new();
    let node_a = NodeExecutionRecord {
        run_id: run_id.clone(),
        node_id: NodeId::new("a-first"),
        execution_id: exec_a.clone(),
        attempt: 1,
        status: NodeStatus::Completed,
        idempotency_key: "key-a".into(),
        output: Some(AgentResponse {
            execution_id: exec_a,
            output: "a-out".into(),
            finish_reason: FinishReason::Completed,
            usage: None,
            tool_calls: Vec::new(),
            metadata: BTreeMap::new(),
        }),
        error: None,
        started_at: Some(now),
        finished_at: Some(now),
        rendered_prompt: Some("prompt for a".into()),
        attempt_history: Vec::new(),
        attempt_history_dropped: 0,
    };
    store
        .create_run(run, vec![node_b, node_a], json!({"secret_input": "val"}))
        .await
        .unwrap();
}

#[tokio::test]
async fn workflow_record_returns_snapshot_ordered_by_node_id_and_keeps_status_unchanged() {
    let state = test_state(ServerConfig {
        api_token: Some("secret".into()),
        ..ServerConfig::default()
    });
    insert_completed_run_with_nodes(state.store.as_ref(), "run-rec-1").await;

    let (status, record) = call(
        Arc::clone(&state),
        authed_get("/api/v1/workflows/run-rec-1/record", "secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{record}");
    assert_eq!(record["schema_version"], 1);
    assert_eq!(record["run"]["run_id"], "run-rec-1");
    assert_eq!(record["run"]["status"], "completed");
    assert_eq!(record["context_snapshot"]["secret_input"], "val");
    let nodes = record["nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), 2);
    assert_eq!(nodes[0]["node_id"], "a-first");
    assert_eq!(nodes[0]["rendered_prompt"], "prompt for a");
    assert_eq!(nodes[1]["node_id"], "b-second");
    assert_eq!(nodes[1]["rendered_prompt"], "prompt for b");
    assert_eq!(nodes[1]["attempt_history"].as_array().unwrap().len(), 1);
    assert_eq!(nodes[1]["attempt_history"][0]["attempt"], 1);

    let (status_code, summary) =
        call(state, authed_get("/api/v1/workflows/run-rec-1", "secret")).await;
    assert_eq!(status_code, StatusCode::OK);
    assert_eq!(summary["run_id"], "run-rec-1");
    assert!(summary.get("nodes").is_none());
    assert!(summary.get("context_snapshot").is_none());
}

#[tokio::test]
async fn workflow_record_enforces_auth_not_found_size_limit_and_concurrency_cap() {
    let no_token_state = test_state(ServerConfig::default());
    insert_completed_run_with_nodes(no_token_state.store.as_ref(), "run-no-token").await;
    let (status, body) = call(
        no_token_state,
        Request::get("/api/v1/workflows/run-no-token/record")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

    let state = test_state(ServerConfig {
        api_token: Some("secret".into()),
        max_concurrent_record_builds: 1,
        ..ServerConfig::default()
    });
    insert_completed_run_with_nodes(state.store.as_ref(), "run-1").await;

    let (status, _) = call(
        Arc::clone(&state),
        authed_get("/api/v1/workflows/run-1/record", "wrong"),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, _) = call(
        Arc::clone(&state),
        authed_get("/api/v1/workflows/missing-run/record", "secret"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let permit = state.record_permits.try_acquire().unwrap();
    let (status, body) = call(
        Arc::clone(&state),
        authed_get("/api/v1/workflows/run-1/record", "secret"),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    drop(permit);

    let tiny_state = test_state(ServerConfig {
        api_token: Some("secret".into()),
        max_record_bytes: 32,
        ..ServerConfig::default()
    });
    insert_completed_run_with_nodes(tiny_state.store.as_ref(), "run-tiny").await;
    let (status, body) = call(
        tiny_state,
        authed_get("/api/v1/workflows/run-tiny/record", "secret"),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
}

#[tokio::test]
async fn workflow_record_returns_partial_record_for_running_run() {
    let state = test_state(ServerConfig {
        api_token: Some("secret".into()),
        ..ServerConfig::default()
    });
    let now = chrono::Utc::now();
    let run_id = WorkflowRunId("run-running".into());
    state
        .store
        .create_run(
            WorkflowRunRecord {
                run_id: run_id.clone(),
                workflow_name: "running".into(),
                graph_json: graph(1),
                status: WorkflowStatus::Running,
                lease_owner: Some("worker-1".into()),
                lease_expires_at: Some(now),
                created_at: now,
                updated_at: now,
                error: None,
            },
            vec![NodeExecutionRecord {
                run_id,
                node_id: NodeId::new("step-1"),
                execution_id: ExecutionId::new(),
                attempt: 1,
                status: NodeStatus::Running,
                idempotency_key: "key-1".into(),
                output: None,
                error: None,
                started_at: Some(now),
                finished_at: None,
                rendered_prompt: Some("in-flight prompt".into()),
                attempt_history: Vec::new(),
                attempt_history_dropped: 0,
            }],
            json!({}),
        )
        .await
        .unwrap();

    let (status, record) = call(
        state,
        authed_get("/api/v1/workflows/run-running/record", "secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{record}");
    assert_eq!(record["run"]["status"], "running");
    assert_eq!(record["nodes"][0]["status"], "running");
    assert!(record["nodes"][0]["output"].is_null());
    assert_eq!(record["nodes"][0]["rendered_prompt"], "in-flight prompt");
}
