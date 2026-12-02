use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use agent_core::mock::MockAgentAdapter;
use agent_core::{AgentId, AgentRequest};
use agent_native_cli::{
    decode_http_error, execute, read_goal_request, read_workflow_request, render_output, CliArgs,
    CliError, Command, OutputFormat,
};
use agent_native_server::{
    build_router, ServerAuditLog, ServerConfig, ServerState, WorkflowDispatcher,
};
use agent_runtime::AgentRuntime;
use axum::routing::get;
use axum::{Json, Router};
use clap::Parser;
use policy_engine::{
    BudgetTracker, GovernanceConfig, GovernedAgentAdapter, InteractiveApprovalGate, PolicyEffect,
    PolicyEngine, PolicyEngineConfig,
};
use reqwest::StatusCode;
use serde_json::json;
use state_store::{InMemoryStateStore, NodeId, StateStore};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use workflow_engine::{WorkflowExecutor, WorkflowExecutorConfig};
use workflow_evaluator::{CriteriaEvaluator, Criterion};
use workflow_planner::{
    DraftNodeSpec, DraftWorkflowPlan, GoalRunner, GoalRunnerConfig, StaticWorkflowPlanner,
};

struct TestServer {
    url: String,
    runtime: Arc<AgentRuntime>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn spawn_server() -> TestServer {
    let gate = Arc::new(InteractiveApprovalGate::try_new(8).unwrap());
    let budget = Arc::new(BudgetTracker::default());
    let audit = Arc::new(ServerAuditLog::try_new(64, None).unwrap());
    let runtime = Arc::new(AgentRuntime::default());
    runtime
        .register_adapter(Arc::new(MockAgentAdapter::new("echo").with_output("done")))
        .unwrap();
    runtime
        .register_adapter(Arc::new(
            MockAgentAdapter::new("slow")
                .with_output("late")
                .with_delay(Duration::from_secs(5)),
        ))
        .unwrap();
    let policy = Arc::new(
        PolicyEngine::try_new(PolicyEngineConfig {
            default_effect: PolicyEffect::RequireApproval,
            rules: Vec::new(),
        })
        .unwrap(),
    );
    let governed = GovernedAgentAdapter::new(
        Arc::new(MockAgentAdapter::new("governed").with_output("approved")),
        policy,
        gate.clone(),
        budget.clone(),
        audit.clone(),
        GovernanceConfig {
            approval_timeout: Duration::from_secs(5),
            ..GovernanceConfig::default()
        },
    );
    runtime.register_adapter(Arc::new(governed)).unwrap();

    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let executor_config = WorkflowExecutorConfig::default();
    let executor = Arc::new(
        WorkflowExecutor::new(runtime.clone(), store.clone(), executor_config.clone()).unwrap(),
    );
    let dispatcher = WorkflowDispatcher::direct(
        executor,
        store.clone(),
        executor_config.context_config.clone(),
        64,
    );
    let planner = Arc::new(
        StaticWorkflowPlanner::try_new(vec![DraftWorkflowPlan {
            name: "goal".into(),
            nodes: vec![DraftNodeSpec {
                node_id: NodeId::new("goal-step"),
                agent_id: Some(AgentId::new("echo")),
                agent_requirement: None,
                prompt_template: "run".into(),
                system_prompt: None,
                input_keys: Vec::new(),
                output_key: Some("answer".into()),
                retry_policy: None,
                timeout_ms: None,
                metadata: BTreeMap::new(),
            }],
            edges: Vec::new(),
        }])
        .unwrap(),
    );
    let evaluator =
        Arc::new(CriteriaEvaluator::try_new(vec![Criterion::RequireAllNodesCompleted]).unwrap());
    let runner = Arc::new(
        GoalRunner::try_new(
            runtime.clone(),
            store.clone(),
            WorkflowExecutorConfig::default(),
            None,
            planner,
            evaluator,
            GoalRunnerConfig::default(),
        )
        .unwrap(),
    );
    let mut config = ServerConfig {
        api_token: Some("test-token".into()),
        max_goal_timeout: Duration::from_secs(5),
        ..ServerConfig::default()
    };
    config.ssrf_policy = Default::default();
    let state = Arc::new(
        ServerState::new(config, runtime.clone(), store, dispatcher)
            .unwrap()
            .with_goal_runner(runner)
            .with_governance(gate.clone(), budget, audit),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, build_router(state)).await.unwrap();
    });
    TestServer {
        url: format!("http://{address}"),
        runtime,
        task,
    }
}

async fn run_cli(server: &TestServer, arguments: &[&str]) -> Result<serde_json::Value, CliError> {
    let mut argv = vec![
        "agent-native".to_owned(),
        "--server".to_owned(),
        server.url.clone(),
        "--token".to_owned(),
        "test-token".to_owned(),
        "--output".to_owned(),
        "json".to_owned(),
        "--timeout-secs".to_owned(),
        "5".to_owned(),
    ];
    argv.extend(arguments.iter().map(|value| (*value).to_owned()));
    let args = CliArgs::try_parse_from(argv).unwrap();
    let output = execute(args, CancellationToken::new()).await?;
    Ok(serde_json::from_str(&output).unwrap())
}

fn write_graph(directory: &tempfile::TempDir, agent_id: &str) -> std::path::PathBuf {
    let path = directory.path().join(format!("{agent_id}.json"));
    std::fs::write(
        &path,
        json!({
            "name": format!("{agent_id}-workflow"),
            "nodes": [{
                "node_id": "step",
                "agent_id": agent_id,
                "prompt_template": "run"
            }]
        })
        .to_string(),
    )
    .unwrap();
    path
}

async fn wait_for_approval(server: &TestServer) -> String {
    for _ in 0..100 {
        let approvals = run_cli(server, &["approvals", "list"]).await.unwrap();
        if let Some(request_id) = approvals
            .as_array()
            .and_then(|items| items.first())
            .and_then(|item| item["request_id"].as_str())
        {
            return request_id.to_owned();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("approval request was not published");
}

#[test]
fn parses_global_flags_and_nested_commands() {
    let args = CliArgs::try_parse_from([
        "agent-native",
        "--server",
        "http://localhost:9000",
        "--token",
        "secret",
        "-o",
        "json",
        "--timeout-secs",
        "7",
        "workflow",
        "run",
        "--file",
        "workflow.json",
        "--wait",
        "--poll-interval-ms",
        "1",
    ])
    .unwrap();

    assert_eq!(args.server.as_str(), "http://localhost:9000/");
    assert_eq!(args.output, OutputFormat::Json);
    assert_eq!(args.timeout_secs, 7);
    assert_eq!(args.poll_interval_ms(), Some(50));
    assert!(matches!(args.command, Command::Workflow(_)));
    let debug = format!("{args:?}");
    assert!(!debug.contains("secret"));
    assert!(debug.contains("[REDACTED]"));
}

#[test]
fn reads_server_and_token_from_environment() {
    std::env::set_var("AGENT_NATIVE_SERVER", "http://localhost:9100");
    std::env::set_var("AGENT_NATIVE_TOKEN", "environment-secret");
    let args = CliArgs::try_parse_from(["agent-native", "health"]).unwrap();
    std::env::remove_var("AGENT_NATIVE_SERVER");
    std::env::remove_var("AGENT_NATIVE_TOKEN");

    assert_eq!(args.server.as_str(), "http://localhost:9100/");
    let debug = format!("{args:?}");
    assert!(!debug.contains("environment-secret"));
    assert!(debug.contains("[REDACTED]"));
}

#[test]
fn parses_every_required_command_shape() {
    let commands = [
        vec!["health"],
        vec!["ready"],
        vec!["agents", "list"],
        vec![
            "agents",
            "register-a2a",
            "--id",
            "a",
            "--name",
            "A",
            "--url",
            "http://localhost:9999",
            "--tag",
            "one",
        ],
        vec!["agents", "remove", "a"],
        vec!["workflow", "run", "--file", "workflow.json"],
        vec!["workflow", "status", "run-1"],
        vec!["workflow", "cancel", "run-1"],
        vec!["goal", "run", "--file", "goal.json"],
        vec!["approvals", "list"],
        vec![
            "approvals",
            "approve",
            "request-1",
            "--approver",
            "alice",
            "--comment",
            "ok",
        ],
        vec![
            "approvals",
            "reject",
            "request-1",
            "--approver",
            "alice",
            "--reason",
            "no",
        ],
        vec!["budget", "--agent-id", "a"],
        vec!["audit", "--limit", "10"],
        vec!["events", "--limit", "1"],
    ];
    for command in commands {
        let mut argv = vec!["agent-native"];
        argv.extend(command);
        CliArgs::try_parse_from(argv).unwrap();
    }
}

#[test]
fn maps_non_success_http_statuses_to_human_readable_errors() {
    for (status, expected) in [
        (StatusCode::UNAUTHORIZED, "unauthorized"),
        (StatusCode::NOT_FOUND, "missing"),
        (StatusCode::CONFLICT, "already registered"),
        (StatusCode::BAD_REQUEST, "invalid input"),
    ] {
        let error = decode_http_error(status, format!(r#"{{"error":"{expected}"}}"#).as_bytes());
        assert!(matches!(
            error,
            CliError::Http { status: actual, ref message }
                if actual == status && message == expected
        ));
        assert_eq!(error.to_string(), format!("HTTP {status}: {expected}"));
        assert_eq!(error.exit_code(), 1);
    }
}

#[test]
fn renders_pretty_json_and_readable_tables() {
    let value = json!([
        {"agent_id": "alpha", "name": "Alpha"},
        {"agent_id": "beta", "name": "Beta"}
    ]);

    let json_output = render_output(&value, OutputFormat::Json).unwrap();
    assert!(json_output.contains("\n  {"));
    let table = render_output(&value, OutputFormat::Table).unwrap();
    assert!(table.contains("agent_id"));
    assert!(table.contains("alpha"));
    assert!(table.contains("Beta"));
}

#[test]
fn file_requests_apply_context_and_never_ask_server_to_wait() {
    let directory = tempfile::tempdir().unwrap();
    let graph_path = directory.path().join("graph.json");
    let goal_path = directory.path().join("goal.json");
    let context_path = directory.path().join("context.json");
    std::fs::write(
        &graph_path,
        r#"{"name":"demo","nodes":[{"node_id":"one","agent_id":"echo","prompt_template":"run"}]}"#,
    )
    .unwrap();
    std::fs::write(&goal_path, r#"{"goal_id":"g1","objective":"finish"}"#).unwrap();
    std::fs::write(&context_path, r#"{"tenant":"acme"}"#).unwrap();

    let workflow = read_workflow_request(&graph_path, Some(&context_path)).unwrap();
    assert_eq!(workflow["graph"]["name"], "demo");
    assert_eq!(workflow["initial_context"]["tenant"], "acme");
    assert_eq!(workflow["wait"], false);
    let goal = read_goal_request(&goal_path, Some(&context_path)).unwrap();
    assert_eq!(goal["goal"]["goal_id"], "g1");
    assert_eq!(goal["context_overrides"]["tenant"], "acme");
}

#[tokio::test]
async fn events_honors_cancellation_before_connecting() {
    let args = CliArgs::try_parse_from([
        "agent-native",
        "--server",
        "http://127.0.0.1:9",
        "--output",
        "json",
        "events",
    ])
    .unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();

    assert_eq!(execute(args, cancel).await.unwrap(), "[]");
}

#[tokio::test]
async fn prefixed_server_url_reaches_prefixed_health_and_api_paths() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let health_seen = Arc::clone(&seen);
    let agents_seen = Arc::clone(&seen);
    let app = Router::new()
        .route(
            "/agent-native/healthz",
            get(move |request: axum::extract::Request| {
                let seen = Arc::clone(&health_seen);
                async move {
                    seen.lock().unwrap().push(request.uri().path().to_owned());
                    Json(json!({"status": "ok"}))
                }
            }),
        )
        .route(
            "/agent-native/api/v1/agents",
            get(move |request: axum::extract::Request| {
                let seen = Arc::clone(&agents_seen);
                async move {
                    seen.lock().unwrap().push(request.uri().path().to_owned());
                    Json(json!([]))
                }
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let base = format!("http://{address}/agent-native");

    for command in [["health"].as_slice(), ["agents", "list"].as_slice()] {
        let mut argv = vec!["agent-native", "--server", &base, "--output", "json"];
        argv.extend_from_slice(command);
        execute(
            CliArgs::try_parse_from(argv).unwrap(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    }

    assert_eq!(
        *seen.lock().unwrap(),
        [
            "/agent-native/healthz".to_owned(),
            "/agent-native/api/v1/agents".to_owned()
        ]
    );
    task.abort();
}

#[test]
fn client_preserves_server_path_prefix_for_unary_and_segment_requests() {
    let client = agent_native_cli::CliClient::new(
        "http://example.com/agent-native".parse().unwrap(),
        None,
        Duration::from_secs(1),
    )
    .unwrap();

    let health = client
        .request(reqwest::Method::GET, "healthz")
        .unwrap()
        .build()
        .unwrap();
    let workflow = client
        .request_segments(
            reqwest::Method::GET,
            &["api", "v1", "workflows", "run-1"],
            &[],
        )
        .unwrap()
        .build()
        .unwrap();

    assert_eq!(health.url().path(), "/agent-native/healthz");
    assert_eq!(
        workflow.url().path(),
        "/agent-native/api/v1/workflows/run-1"
    );
}

#[tokio::test]
async fn e2e_health_ready_and_agent_lifecycle() {
    let card_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let card_address = card_listener.local_addr().unwrap();
    let card_url = format!("http://{card_address}");
    let card = json!({
        "name": "Remote",
        "description": "remote test agent",
        "url": card_url,
        "version": "1.0.0",
        "capabilities": {
            "streaming": false,
            "pushNotifications": false,
            "stateTransitionHistory": false
        },
        "skills": [{"id": "echo", "name": "Echo", "tags": ["remote"]}],
        "defaultInputModes": ["text"],
        "defaultOutputModes": ["text"]
    });
    let card_task = tokio::spawn(async move {
        axum::serve(
            card_listener,
            Router::new().route(
                "/.well-known/agent.json",
                get(move || async move { Json(card) }),
            ),
        )
        .await
        .unwrap();
    });
    let server = spawn_server().await;
    let unauthorized_args = CliArgs::try_parse_from([
        "agent-native",
        "--server",
        &server.url,
        "--token",
        "wrong-token",
        "agents",
        "list",
    ])
    .unwrap();
    let unauthorized = execute(unauthorized_args, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(
        unauthorized,
        CliError::Http {
            status: StatusCode::UNAUTHORIZED,
            ..
        }
    ));

    assert_eq!(run_cli(&server, &["health"]).await.unwrap()["status"], "ok");
    assert_eq!(run_cli(&server, &["ready"]).await.unwrap()["status"], "ok");
    let agents = run_cli(&server, &["agents", "list"]).await.unwrap();
    assert!(agents.as_array().unwrap().len() >= 3);
    let registered = run_cli(
        &server,
        &[
            "agents",
            "register-a2a",
            "--id",
            "remote",
            "--name",
            "Remote",
            "--url",
            &card_url,
            "--tag",
            "cli",
        ],
    )
    .await
    .unwrap();
    assert_eq!(registered["agent_id"], "remote");
    let duplicate = run_cli(
        &server,
        &[
            "agents",
            "register-a2a",
            "--id",
            "remote",
            "--name",
            "Remote",
            "--url",
            &card_url,
        ],
    )
    .await
    .unwrap_err();
    assert!(matches!(
        duplicate,
        CliError::Http {
            status: StatusCode::CONFLICT,
            ..
        }
    ));
    let removed = run_cli(&server, &["agents", "remove", "remote"])
        .await
        .unwrap();
    assert_eq!(removed["agent_id"], "remote");
    let missing = run_cli(&server, &["agents", "remove", "remote"])
        .await
        .unwrap_err();
    assert!(matches!(
        missing,
        CliError::Http {
            status: StatusCode::NOT_FOUND,
            ..
        }
    ));

    card_task.abort();
}

#[tokio::test]
async fn e2e_governed_workflow_approval_rejection_goal_budget_and_audit() {
    let server = spawn_server().await;
    let directory = tempfile::tempdir().unwrap();
    let graph_path = write_graph(&directory, "governed");
    let graph = graph_path.to_string_lossy().into_owned();

    let run_args = [
        "workflow",
        "run",
        "--file",
        &graph,
        "--wait",
        "--poll-interval-ms",
        "1",
    ];
    let run = run_cli(&server, &run_args);
    let approve = async {
        let request_id = wait_for_approval(&server).await;
        run_cli(
            &server,
            &[
                "approvals",
                "approve",
                &request_id,
                "--approver",
                "reviewer",
                "--comment",
                "ship it",
            ],
        )
        .await
        .unwrap()
    };
    let (completed, decision) = tokio::join!(run, approve);
    let completed = completed.unwrap();
    assert_eq!(decision["status"], "decided");
    assert_eq!(completed["status"], "completed");
    let run_id = completed["run_id"].as_str().unwrap();
    let status = run_cli(&server, &["workflow", "status", run_id])
        .await
        .unwrap();
    assert_eq!(status["status"], "completed");

    let rejected_args = ["workflow", "run", "--file", &graph, "--wait"];
    let rejected_run = run_cli(&server, &rejected_args);
    let reject = async {
        let request_id = wait_for_approval(&server).await;
        run_cli(
            &server,
            &[
                "approvals",
                "reject",
                &request_id,
                "--approver",
                "reviewer",
                "--reason",
                "unsafe",
            ],
        )
        .await
        .unwrap()
    };
    let (rejected, rejection) = tokio::join!(rejected_run, reject);
    assert_eq!(rejection["status"], "decided");
    assert_eq!(rejected.unwrap()["status"], "failed");

    let goal_path = directory.path().join("goal.json");
    std::fs::write(
        &goal_path,
        r#"{"goal_id":"goal-1","objective":"complete the goal"}"#,
    )
    .unwrap();
    let goal = goal_path.to_string_lossy().into_owned();
    let result = run_cli(&server, &["goal", "run", "--file", &goal])
        .await
        .unwrap();
    assert_eq!(result["status"], "satisfied");
    let budget = run_cli(&server, &["budget", "--agent-id", "governed"])
        .await
        .unwrap();
    assert_eq!(budget["agent"]["agent_id"], "governed");
    let audit = run_cli(&server, &["audit", "--limit", "2"]).await.unwrap();
    assert_eq!(audit.as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn e2e_workflow_cancel_and_events_limit() {
    let server = spawn_server().await;
    let directory = tempfile::tempdir().unwrap();
    let graph_path = write_graph(&directory, "slow");
    let graph = graph_path.to_string_lossy().into_owned();
    let submitted = run_cli(&server, &["workflow", "run", "--file", &graph])
        .await
        .unwrap();
    let run_id = submitted["run_id"].as_str().unwrap();
    let cancelled = run_cli(&server, &["workflow", "cancel", run_id])
        .await
        .unwrap();
    assert_eq!(cancelled["status"], "cancel_requested");
    let invalid_path = directory.path().join("invalid.json");
    std::fs::write(&invalid_path, r#"{"name":"invalid","nodes":[]}"#).unwrap();
    let invalid = invalid_path.to_string_lossy().into_owned();
    let bad_request = run_cli(&server, &["workflow", "run", "--file", &invalid])
        .await
        .unwrap_err();
    assert!(matches!(
        bad_request,
        CliError::Http {
            status: StatusCode::BAD_REQUEST,
            ..
        }
    ));

    let events = run_cli(&server, &["events", "--limit", "1"]);
    let produce = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = server
            .runtime
            .execute(&AgentId::new("echo"), AgentRequest::new("event"), None)
            .await
            .unwrap();
    };
    let (events, ()) = tokio::join!(events, produce);
    let events = events.unwrap();
    assert_eq!(events.as_array().unwrap().len(), 1);
    assert_eq!(events[0]["event"], "agent_event");

    let cancel = CancellationToken::new();
    let cancel_signal = cancel.clone();
    let args = CliArgs::try_parse_from([
        "agent-native",
        "--server",
        &server.url,
        "--token",
        "test-token",
        "--output",
        "json",
        "events",
    ])
    .unwrap();
    let cancelled_events = execute(args, cancel);
    let trigger = async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancel_signal.cancel();
    };
    let (cancelled_events, ()) = tokio::join!(cancelled_events, trigger);
    assert_eq!(cancelled_events.unwrap(), "[]");
}

#[tokio::test]
async fn unlimited_events_returns_collected_events_when_cancelled() {
    let server = spawn_server().await;
    let cancel = CancellationToken::new();
    let signal = cancel.clone();
    let args = CliArgs::try_parse_from([
        "agent-native",
        "--server",
        &server.url,
        "--token",
        "test-token",
        "--output",
        "json",
        "--timeout-secs",
        "1",
        "events",
    ])
    .unwrap();

    let events = execute(args, cancel);
    let produce = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        server
            .runtime
            .execute(&AgentId::new("echo"), AgentRequest::new("event"), None)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(1_100)).await;
        signal.cancel();
    };
    let (events, ()) = tokio::join!(events, produce);
    let events: serde_json::Value = serde_json::from_str(&events.unwrap()).unwrap();
    assert!(!events.as_array().unwrap().is_empty());
    assert_eq!(events[0]["event"], "agent_event");
}

#[tokio::test]
async fn workflow_wait_returns_cancelled_error_before_terminal_status() {
    let server = spawn_server().await;
    let directory = tempfile::tempdir().unwrap();
    let graph_path = write_graph(&directory, "slow");
    let graph = graph_path.to_string_lossy().into_owned();
    let cancel = CancellationToken::new();
    let signal = cancel.clone();
    let args = CliArgs::try_parse_from([
        "agent-native",
        "--server",
        &server.url,
        "--token",
        "test-token",
        "--output",
        "json",
        "workflow",
        "run",
        "--file",
        &graph,
        "--wait",
    ])
    .unwrap();

    let result = execute(args, cancel);
    let trigger = async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        signal.cancel();
    };
    let (result, ()) = tokio::join!(result, trigger);
    assert!(matches!(result, Err(CliError::Cancelled)));
}

#[tokio::test]
async fn workflow_record_stdout_and_out_file_permissions_and_symlink_refusal() {
    let server = spawn_server().await;
    let directory = tempfile::tempdir().unwrap();
    let graph_path = write_graph(&directory, "echo");
    let graph = graph_path.to_string_lossy().into_owned();
    let run = run_cli(&server, &["workflow", "run", "--file", &graph, "--wait"])
        .await
        .unwrap();
    let run_id = run["run_id"].as_str().unwrap();

    let args = CliArgs::try_parse_from([
        "agent-native",
        "--server",
        &server.url,
        "--token",
        "test-token",
        "workflow",
        "record",
        run_id,
    ])
    .unwrap();
    let stdout = execute(args, CancellationToken::new()).await.unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(parsed["schema_version"], 1);
    assert_eq!(parsed["run"]["run_id"], run_id);

    let out_path = directory.path().join("record.json");
    let out_str = out_path.to_string_lossy().into_owned();
    run_cli(&server, &["workflow", "record", run_id, "--out", &out_str])
        .await
        .unwrap();
    let written: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&out_path).unwrap()).unwrap();
    assert_eq!(written["run"]["run_id"], run_id);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&out_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    let existing_path = directory.path().join("existing.json");
    std::fs::write(&existing_path, b"keep-me").unwrap();
    let existing_str = existing_path.to_string_lossy().into_owned();
    let err = run_cli(
        &server,
        &["workflow", "record", run_id, "--out", &existing_str],
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, CliError::Io { .. }),
        "unexpected error: {err}"
    );
    assert_eq!(std::fs::read(&existing_path).unwrap(), b"keep-me");

    #[cfg(unix)]
    {
        let link_path = directory.path().join("link.json");
        std::os::unix::fs::symlink(&existing_path, &link_path).unwrap();
        let link_str = link_path.to_string_lossy().into_owned();
        let err = run_cli(&server, &["workflow", "record", run_id, "--out", &link_str])
            .await
            .unwrap_err();
        assert!(
            matches!(err, CliError::Io { .. }),
            "unexpected error: {err}"
        );
        assert_eq!(std::fs::read(&existing_path).unwrap(), b"keep-me");

        let dangling_link = directory.path().join("dangling.json");
        let missing_target = directory.path().join("never-created.json");
        std::os::unix::fs::symlink(&missing_target, &dangling_link).unwrap();
        let dangling_str = dangling_link.to_string_lossy().into_owned();
        let err = run_cli(
            &server,
            &["workflow", "record", run_id, "--out", &dangling_str],
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, CliError::Io { .. }),
            "unexpected error: {err}"
        );
        assert!(!missing_target.exists());
    }
}
