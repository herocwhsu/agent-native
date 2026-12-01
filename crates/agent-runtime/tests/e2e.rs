use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agent_adapter_http::{HttpAdapter, HttpAdapterConfig};
use agent_adapter_rig::{RigAdapter, RigAdapterConfig};
use agent_adapter_subprocess::{
    CommandOutput, CommandRunner, CommandSpec, LocalCommandRunner, SubprocessAdapter,
    SubprocessConfig,
};
use agent_core::mock::{MockAgentAdapter, MockCancelMode};
use agent_core::{
    AgentAdapter, AgentCapabilities, AgentError, AgentEvent, AgentId, AgentRequest, AgentResponse,
    CancelLevel, ExecutionContext, ExecutionId, FinishReason, OutputStream, ReconcileContext,
    ReconcileOutcome, ReconcileReason, Reconciler, RecordedToolCall, TokenUsage,
};
use agent_runtime::{
    AgentRuntime, AgentRuntimeConfig, ExecutionOptions, SupervisorConfig, EXECUTION_EVENT_BUFFER,
};
use axum::extract::State;
use axum::response::sse::{Event, Sse};
use axum::response::Json;
use axum::routing::post;
use axum::Router;
use futures::stream;
use nix::errno::Errno;
use nix::sys::signal::kill;
use nix::unistd::Pid;
use rig_core::completion::Usage;
use rig_core::test_utils::{MockCompletionModel, MockStreamEvent};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, Notify};
use tokio_util::sync::CancellationToken;

async fn spawn_router(router: Router) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    addr
}

fn drain_events(rx: &mut broadcast::Receiver<AgentEvent>) -> Vec<AgentEvent> {
    let mut events = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        events.push(ev);
    }
    events
}

fn event_execution_id(event: &AgentEvent) -> &ExecutionId {
    match event {
        AgentEvent::Started { execution_id, .. }
        | AgentEvent::OutputChunk { execution_id, .. }
        | AgentEvent::ToolCall { execution_id, .. }
        | AgentEvent::Cancelling { execution_id, .. }
        | AgentEvent::Reconciled { execution_id, .. }
        | AgentEvent::Completed { execution_id, .. }
        | AgentEvent::Failed { execution_id, .. } => execution_id,
    }
}

async fn recv_matching_event<F>(
    rx: &mut broadcast::Receiver<AgentEvent>,
    timeout: Duration,
    mut pred: F,
) -> AgentEvent
where
    F: FnMut(&AgentEvent) -> bool,
{
    let deadline = tokio::time::sleep(timeout);
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => panic!("timed out waiting for matching event"),
            res = rx.recv() => {
                let ev = res.expect("event bus closed or lagged");
                if pred(&ev) {
                    return ev;
                }
            }
        }
    }
}

struct CountingRunner {
    inner: LocalCommandRunner,
    in_flight: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    started: Arc<Notify>,
}

#[async_trait::async_trait]
impl CommandRunner for CountingRunner {
    async fn run(
        &self,
        spec: CommandSpec,
        ctx: ExecutionContext,
        grace_period: Duration,
    ) -> Result<CommandOutput, AgentError> {
        let current = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(current, Ordering::SeqCst);
        self.started.notify_waiters();
        let result = self.inner.run(spec, ctx, grace_period).await;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        result
    }
}

struct RecordingReconciler {
    recorded: Arc<Mutex<Vec<ReconcileContext>>>,
    outcome: ReconcileOutcome,
}

#[async_trait::async_trait]
impl Reconciler for RecordingReconciler {
    async fn reconcile(&self, ctx: ReconcileContext) -> Result<ReconcileOutcome, AgentError> {
        self.recorded.lock().unwrap().push(ctx);
        Ok(self.outcome.clone())
    }
}

struct FlushOnCancelAdapter {
    agent_id: AgentId,
    delay_on_cancel: Duration,
}

#[async_trait::async_trait]
impl AgentAdapter for FlushOnCancelAdapter {
    fn capabilities(&self) -> AgentCapabilities {
        AgentCapabilities {
            agent_id: self.agent_id.clone(),
            name: "flush-on-cancel".to_owned(),
            supports_streaming: true,
            supports_cancellation: true,
            confirms_remote_cancel: true,
            supports_tools: false,
            tags: Vec::new(),
            max_concurrency: None,
        }
    }

    async fn execute(
        &self,
        _request: AgentRequest,
        ctx: ExecutionContext,
    ) -> Result<AgentResponse, AgentError> {
        ctx.cancel_token.cancelled().await;
        tokio::time::sleep(self.delay_on_cancel).await;
        ctx.emit(AgentEvent::OutputChunk {
            execution_id: ctx.execution_id.clone(),
            stream: OutputStream::Assistant,
            chunk: "flushed-before-exit".to_owned(),
        })
        .await;
        Err(AgentError::Cancelled)
    }

    async fn cancel(&self, _execution_id: &ExecutionId) -> Result<(), AgentError> {
        Ok(())
    }
}

#[test]
fn runtime_constants_defaults_and_config_validation() {
    assert_eq!(EXECUTION_EVENT_BUFFER, 256);

    let cfg = AgentRuntimeConfig::default();
    assert_eq!(cfg.event_bus_capacity, 1024);
    assert_eq!(cfg.supervisor.max_concurrency, 8);

    let invalid = AgentRuntimeConfig {
        supervisor: SupervisorConfig {
            max_concurrency: 0,
            ..SupervisorConfig::default()
        },
        ..AgentRuntimeConfig::default()
    };
    let err = AgentRuntime::try_new(invalid).unwrap_err();
    assert!(matches!(err, AgentError::InvalidRequest(_)));
}

#[tokio::test]
async fn unified_execution_across_all_four_adapters_and_registry_errors() {
    let app = Router::new().route(
        "/execute",
        post(|Json(body): Json<Value>| async move {
            let prompt = body["prompt"].as_str().unwrap_or_default();
            Json(json!({
                "output": format!("http:{prompt}"),
                "finish_reason": "Completed",
                "usage": { "input_tokens": 3, "output_tokens": 4 },
                "metadata": { "transport": "axum" }
            }))
        }),
    );
    let addr = spawn_router(app).await;

    let runtime = AgentRuntime::new(AgentRuntimeConfig::default());
    assert_eq!(runtime.active_count(), 0);

    let mock = Arc::new(
        MockAgentAdapter::new("mock-agent")
            .with_response_fn(|req| format!("mock:{}", req.prompt))
            .with_usage(TokenUsage {
                input_tokens: 1,
                output_tokens: 2,
            }),
    );

    let mut sub_cfg = SubprocessConfig::new("sub-agent", "cat");
    sub_cfg.pass_prompt_via_stdin = true;
    let subprocess = Arc::new(SubprocessAdapter::new(sub_cfg));

    let http_cfg =
        HttpAdapterConfig::new("http-agent", "HTTP Agent", format!("http://{addr}/execute"));
    let http = Arc::new(HttpAdapter::new(http_cfg));

    let rig_cfg = RigAdapterConfig::new("rig-agent", "Rig Agent");
    let rig = Arc::new(RigAdapter::new(
        rig_cfg,
        MockCompletionModel::text("rig:ok"),
    ));

    runtime.register_adapter(mock.clone()).unwrap();
    runtime.register_adapter(subprocess).unwrap();
    runtime.register_adapter(http).unwrap();
    runtime.register_adapter(rig).unwrap();

    let dup_err = runtime.register_adapter(mock).unwrap_err();
    assert!(matches!(dup_err, AgentError::InvalidRequest(_)));
    assert_eq!(runtime.registry().list_capabilities().len(), 4);

    let missing = runtime
        .execute(&AgentId::new("missing"), AgentRequest::new("hi"), None)
        .await
        .unwrap_err();
    assert!(matches!(missing, AgentError::NotFound(_)));

    let mock_resp = runtime
        .execute(
            &AgentId::new("mock-agent"),
            AgentRequest::new("hello"),
            None,
        )
        .await
        .unwrap();
    assert_eq!(mock_resp.output, "mock:hello");
    assert_eq!(mock_resp.finish_reason, FinishReason::Completed);
    assert_eq!(
        mock_resp.usage,
        Some(TokenUsage {
            input_tokens: 1,
            output_tokens: 2,
        })
    );

    let sub_resp = runtime
        .execute(
            &AgentId::new("sub-agent"),
            AgentRequest::new("sub-ping"),
            None,
        )
        .await
        .unwrap();
    assert_eq!(sub_resp.output, "sub-ping");
    assert_eq!(sub_resp.finish_reason, FinishReason::Completed);

    let http_resp = runtime
        .execute(
            &AgentId::new("http-agent"),
            AgentRequest::new("http-ping"),
            None,
        )
        .await
        .unwrap();
    assert_eq!(http_resp.output, "http:http-ping");
    assert_eq!(http_resp.metadata.get("transport"), Some(&json!("axum")));

    let rig_resp = runtime
        .execute(
            &AgentId::new("rig-agent"),
            AgentRequest::new("rig-ping"),
            None,
        )
        .await
        .unwrap();
    assert_eq!(rig_resp.output, "rig:ok");
    assert_eq!(rig_resp.finish_reason, FinishReason::Completed);
    assert_eq!(runtime.active_count(), 0);
}

#[tokio::test]
async fn realtime_event_streaming_and_guaranteed_terminal_events_before_execute_returns() {
    let chunk_sent = Arc::new(Notify::new());
    let release_tail = Arc::new(Notify::new());

    let app = Router::new().route(
        "/sse",
        post({
            let chunk_sent = Arc::clone(&chunk_sent);
            let release_tail = Arc::clone(&release_tail);
            move || {
                let chunk_sent = Arc::clone(&chunk_sent);
                let release_tail = Arc::clone(&release_tail);
                async move {
                    let s = stream::unfold(0u8, move |stage| {
                        let chunk_sent = Arc::clone(&chunk_sent);
                        let release_tail = Arc::clone(&release_tail);
                        async move {
                            match stage {
                                0 => {
                                    chunk_sent.notify_one();
                                    Some((
                                        Ok::<Event, Infallible>(
                                            Event::default().data(r#"{"delta":"live-"}"#),
                                        ),
                                        1,
                                    ))
                                }
                                1 => {
                                    release_tail.notified().await;
                                    Some((
                                        Ok::<Event, Infallible>(
                                            Event::default().data(r#"{"delta":"tail"}"#),
                                        ),
                                        2,
                                    ))
                                }
                                2 => Some((
                                    Ok::<Event, Infallible>(Event::default().data("[DONE]")),
                                    3,
                                )),
                                _ => None,
                            }
                        }
                    });
                    Sse::new(s)
                }
            }
        }),
    );
    let addr = spawn_router(app).await;

    let runtime = Arc::new(AgentRuntime::new(AgentRuntimeConfig::default()));

    let mut http_cfg =
        HttpAdapterConfig::new("sse-agent", "SSE Agent", format!("http://{addr}/sse"));
    http_cfg.streaming = true;
    runtime
        .register_adapter(Arc::new(HttpAdapter::new(http_cfg)))
        .unwrap();

    let model = MockCompletionModel::from_stream_turns([vec![
        MockStreamEvent::text("alpha "),
        MockStreamEvent::tool_call("tc-1", "lookup", json!({"id": 7})),
        MockStreamEvent::text("omega"),
        MockStreamEvent::final_response(Usage::new().input_tokens(5).output_tokens(3)),
    ]]);
    let mut rig_cfg = RigAdapterConfig::new("rig-stream", "Rig Stream");
    rig_cfg.streaming = true;
    rig_cfg.supports_tools = true;
    runtime
        .register_adapter(Arc::new(RigAdapter::new(rig_cfg, model)))
        .unwrap();

    let failing_mock = Arc::new(
        MockAgentAdapter::new("fail-agent")
            .with_chunks(["before-fail"])
            .with_error(AgentError::Adapter {
                message: "boom".into(),
                retryable: false,
            }),
    );
    runtime.register_adapter(failing_mock).unwrap();

    let mut rx = runtime.subscribe();

    let sse_req = AgentRequest::new("stream-me");
    let sse_id = sse_req.execution_id.clone();
    let rt_task = Arc::clone(&runtime);
    let exec_task = tokio::spawn(async move {
        rt_task
            .execute(&AgentId::new("sse-agent"), sse_req, None)
            .await
    });

    chunk_sent.notified().await;
    let first_chunk = recv_matching_event(&mut rx, Duration::from_secs(2), |ev| {
        matches!(
            ev,
            AgentEvent::OutputChunk { execution_id, chunk, .. }
            if execution_id == &sse_id && chunk == "live-"
        )
    })
    .await;
    assert_eq!(event_execution_id(&first_chunk), &sse_id);
    assert!(!exec_task.is_finished());

    release_tail.notify_one();
    let sse_resp = exec_task.await.unwrap().unwrap();
    assert_eq!(sse_resp.output, "live-tail");

    let sse_tail = drain_events(&mut rx);
    assert!(sse_tail.iter().any(|ev| matches!(
        ev,
        AgentEvent::OutputChunk { execution_id, stream: OutputStream::Assistant, chunk }
        if execution_id == &sse_id && chunk == "tail"
    )));
    let sse_terminals: Vec<_> = sse_tail
        .iter()
        .filter(|ev| matches!(ev, AgentEvent::Completed { .. } | AgentEvent::Failed { .. }))
        .collect();
    assert_eq!(
        sse_terminals,
        vec![&AgentEvent::Completed {
            execution_id: sse_id.clone(),
            finish_reason: FinishReason::Completed,
        }]
    );

    let rig_req = AgentRequest::new("tool-stream");
    let rig_id = rig_req.execution_id.clone();
    let rig_resp = runtime
        .execute(&AgentId::new("rig-stream"), rig_req, None)
        .await
        .unwrap();
    assert_eq!(rig_resp.output, "alpha omega");
    assert_eq!(
        rig_resp.tool_calls,
        vec![RecordedToolCall {
            name: "lookup".to_owned(),
            arguments: json!({"id": 7}),
        }]
    );

    let rig_events = drain_events(&mut rx);
    assert_eq!(
        rig_events,
        vec![
            AgentEvent::Started {
                execution_id: rig_id.clone(),
                agent_id: AgentId::new("rig-stream"),
            },
            AgentEvent::OutputChunk {
                execution_id: rig_id.clone(),
                stream: OutputStream::Assistant,
                chunk: "alpha ".to_owned(),
            },
            AgentEvent::ToolCall {
                execution_id: rig_id.clone(),
                name: "lookup".to_owned(),
                arguments: json!({"id": 7}),
            },
            AgentEvent::OutputChunk {
                execution_id: rig_id.clone(),
                stream: OutputStream::Assistant,
                chunk: "omega".to_owned(),
            },
            AgentEvent::Completed {
                execution_id: rig_id,
                finish_reason: FinishReason::Completed,
            },
        ]
    );

    let fail_req = AgentRequest::new("fail");
    let fail_id = fail_req.execution_id.clone();
    let fail_err = runtime
        .execute(&AgentId::new("fail-agent"), fail_req, None)
        .await
        .unwrap_err();
    assert_eq!(
        fail_err,
        AgentError::Adapter {
            message: "boom".into(),
            retryable: false,
        }
    );

    let fail_events = drain_events(&mut rx);
    assert_eq!(
        fail_events,
        vec![
            AgentEvent::Started {
                execution_id: fail_id.clone(),
                agent_id: AgentId::new("fail-agent"),
            },
            AgentEvent::OutputChunk {
                execution_id: fail_id.clone(),
                stream: OutputStream::Assistant,
                chunk: "before-fail".to_owned(),
            },
            AgentEvent::Failed {
                execution_id: fail_id,
                error: AgentError::Adapter {
                    message: "boom".into(),
                    retryable: false,
                },
            },
        ]
    );
}

#[tokio::test]
async fn concurrency_cap_enforced_across_heterogeneous_adapters() {
    #[derive(Clone)]
    struct HttpConcState {
        in_flight: Arc<AtomicUsize>,
        peak: Arc<AtomicUsize>,
        entered: Arc<AtomicBool>,
    }

    let http_state = HttpConcState {
        in_flight: Arc::new(AtomicUsize::new(0)),
        peak: Arc::new(AtomicUsize::new(0)),
        entered: Arc::new(AtomicBool::new(false)),
    };

    let app = Router::new()
        .route(
            "/slow",
            post(|State(state): State<HttpConcState>| async move {
                state.entered.store(true, Ordering::SeqCst);
                let cur = state.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                state.peak.fetch_max(cur, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(80)).await;
                state.in_flight.fetch_sub(1, Ordering::SeqCst);
                Json(json!({ "output": "http-done" }))
            }),
        )
        .with_state(http_state.clone());
    let addr = spawn_router(app).await;

    let runtime = AgentRuntime::new(AgentRuntimeConfig {
        supervisor: SupervisorConfig {
            max_concurrency: 2,
            ..SupervisorConfig::default()
        },
        ..AgentRuntimeConfig::default()
    });

    let mock = Arc::new(
        MockAgentAdapter::new("mock-slow")
            .with_output("mock-done")
            .with_delay(Duration::from_millis(200)),
    );

    let sub_in_flight = Arc::new(AtomicUsize::new(0));
    let sub_peak = Arc::new(AtomicUsize::new(0));
    let sub_started = Arc::new(Notify::new());
    let mut sub_cfg = SubprocessConfig::new("sub-slow", "sh");
    sub_cfg.base_args = vec!["-c".into(), "sleep 0.2; printf sub-done".into()];
    sub_cfg.pass_prompt_via_stdin = true;
    let sub = Arc::new(SubprocessAdapter::with_runner(
        sub_cfg,
        Arc::new(CountingRunner {
            inner: LocalCommandRunner::default(),
            in_flight: Arc::clone(&sub_in_flight),
            peak: Arc::clone(&sub_peak),
            started: Arc::clone(&sub_started),
        }),
    ));

    let http = Arc::new(HttpAdapter::new(HttpAdapterConfig::new(
        "http-slow",
        "HTTP Slow",
        format!("http://{addr}/slow"),
    )));

    runtime.register_adapter(mock.clone()).unwrap();
    runtime.register_adapter(sub).unwrap();
    runtime.register_adapter(http.clone()).unwrap();

    let h_mock = runtime
        .spawn(&AgentId::new("mock-slow"), AgentRequest::new("1"), None)
        .unwrap();
    let h_sub = runtime
        .spawn(&AgentId::new("sub-slow"), AgentRequest::new("2"), None)
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    while (mock.active_count() == 0 || sub_in_flight.load(Ordering::SeqCst) == 0)
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(mock.active_count(), 1);
    assert_eq!(sub_in_flight.load(Ordering::SeqCst), 1);

    let h_http_1 = runtime
        .spawn(&AgentId::new("http-slow"), AgentRequest::new("3"), None)
        .unwrap();
    let h_http_2 = runtime
        .spawn(&AgentId::new("http-slow"), AgentRequest::new("4"), None)
        .unwrap();

    assert_eq!(runtime.active_count(), 4);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!http_state.entered.load(Ordering::SeqCst));
    assert_eq!(http.active_count(), 0);

    let r_mock = h_mock.wait().await.unwrap();
    let r_sub = h_sub.wait().await.unwrap();
    let r_http_1 = h_http_1.wait().await.unwrap();
    let r_http_2 = h_http_2.wait().await.unwrap();

    assert_eq!(r_mock.output, "mock-done");
    assert_eq!(r_sub.output, "sub-done");
    assert_eq!(r_http_1.output, "http-done");
    assert_eq!(r_http_2.output, "http-done");
    assert!(http_state.peak.load(Ordering::SeqCst) <= 2);
    assert!(sub_peak.load(Ordering::SeqCst) <= 2);
    assert_eq!(runtime.active_count(), 0);
}

#[tokio::test]
async fn cancel_kills_subprocess_grandchild_and_calls_remote_http_cancel() {
    #[derive(Clone)]
    struct HttpCancelState {
        started: Arc<Notify>,
        cancel_called: Arc<Notify>,
        cancelled_ids: Arc<Mutex<Vec<String>>>,
    }

    let state = HttpCancelState {
        started: Arc::new(Notify::new()),
        cancel_called: Arc::new(Notify::new()),
        cancelled_ids: Arc::new(Mutex::new(Vec::new())),
    };

    let app = Router::new()
        .route(
            "/execute",
            post(|State(st): State<HttpCancelState>| async move {
                st.started.notify_one();
                tokio::time::sleep(Duration::from_secs(30)).await;
                Json(json!({ "output": "never" }))
            }),
        )
        .route(
            "/cancel",
            post(
                |State(st): State<HttpCancelState>, Json(body): Json<Value>| async move {
                    if let Some(id) = body["execution_id"].as_str() {
                        st.cancelled_ids.lock().unwrap().push(id.to_owned());
                    }
                    st.cancel_called.notify_one();
                    Json(json!({ "cancelled": true }))
                },
            ),
        )
        .with_state(state.clone());
    let addr = spawn_router(app).await;

    let runtime = AgentRuntime::new(AgentRuntimeConfig::default());

    let mut sub_cfg = SubprocessConfig::new("sub-grandchild", "sh");
    sub_cfg.base_args = vec!["-c".into(), "sleep 30 & echo $!; wait".into()];
    sub_cfg.pass_prompt_via_stdin = true;
    runtime
        .register_adapter(Arc::new(SubprocessAdapter::new(sub_cfg)))
        .unwrap();

    let mut http_cfg = HttpAdapterConfig::new(
        "http-cancel",
        "HTTP Cancel",
        format!("http://{addr}/execute"),
    );
    http_cfg.cancel_path = Some("/cancel".to_owned());
    runtime
        .register_adapter(Arc::new(HttpAdapter::new(http_cfg)))
        .unwrap();

    let mut rx = runtime.subscribe();

    let sub_req = AgentRequest::new("");
    let sub_exec_id = sub_req.execution_id.clone();
    let sub_handle = runtime
        .spawn(&AgentId::new("sub-grandchild"), sub_req, None)
        .unwrap();

    let mut stdout_buf = String::new();
    let grandchild_pid = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let ev = rx.recv().await.unwrap();
            if let AgentEvent::OutputChunk {
                execution_id,
                stream: OutputStream::Stdout,
                chunk,
            } = ev
            {
                if execution_id == sub_exec_id {
                    stdout_buf.push_str(&chunk);
                    if stdout_buf.contains('\n') {
                        return stdout_buf.trim().parse::<i32>().unwrap();
                    }
                }
            }
        }
    })
    .await
    .expect("timed out waiting for grandchild PID");

    assert!(kill(Pid::from_raw(grandchild_pid), None).is_ok());

    runtime
        .cancel(&sub_exec_id, "stop subprocess tree")
        .await
        .unwrap();
    let sub_err = sub_handle.wait().await.unwrap_err();
    assert_eq!(sub_err, AgentError::Cancelled);

    let kill_deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match kill(Pid::from_raw(grandchild_pid), None) {
            Err(Errno::ESRCH) => break,
            Ok(()) if Instant::now() < kill_deadline => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            other => panic!("grandchild {grandchild_pid} still alive: {other:?}"),
        }
    }

    let http_req = AgentRequest::new("long-http");
    let http_exec_id = http_req.execution_id.clone();
    let http_handle = runtime
        .spawn(&AgentId::new("http-cancel"), http_req, None)
        .unwrap();

    state.started.notified().await;
    runtime
        .cancel(&http_exec_id, "stop remote http")
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(2), state.cancel_called.notified())
        .await
        .expect("remote /cancel was not invoked");
    let http_err = http_handle.wait().await.unwrap_err();
    assert_eq!(http_err, AgentError::Cancelled);
    assert_eq!(
        state.cancelled_ids.lock().unwrap().as_slice(),
        &[http_exec_id.as_str()]
    );

    let mut seen_sub_cancel = false;
    let mut seen_sub_completed = false;
    let mut seen_http_cancel = false;
    let mut seen_http_completed = false;
    let collect_deadline = Instant::now() + Duration::from_secs(2);
    while !(seen_sub_cancel && seen_sub_completed && seen_http_cancel && seen_http_completed) {
        let remaining = collect_deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for cancel/completed events (sub=({seen_sub_cancel},{seen_sub_completed}), http=({seen_http_cancel},{seen_http_completed}))"
        );
        if let Ok(Ok(ev)) = tokio::time::timeout(remaining, rx.recv()).await {
            match &ev {
                AgentEvent::Cancelling {
                    execution_id,
                    level: CancelLevel::Cooperative,
                    reason,
                } if execution_id == &sub_exec_id && reason == "stop subprocess tree" => {
                    seen_sub_cancel = true;
                }
                AgentEvent::Completed {
                    execution_id,
                    finish_reason: FinishReason::Cancelled,
                } if execution_id == &sub_exec_id => {
                    seen_sub_completed = true;
                }
                AgentEvent::Cancelling {
                    execution_id,
                    level: CancelLevel::Cooperative,
                    reason,
                } if execution_id == &http_exec_id && reason == "stop remote http" => {
                    seen_http_cancel = true;
                }
                AgentEvent::Completed {
                    execution_id,
                    finish_reason: FinishReason::Cancelled,
                } if execution_id == &http_exec_id => {
                    seen_http_completed = true;
                }
                _ => {}
            }
        }
    }

    let unknown_err = runtime
        .cancel(&ExecutionId::from("does-not-exist"), "nope")
        .await
        .unwrap_err();
    assert!(matches!(unknown_err, AgentError::NotFound(_)));
    assert_eq!(runtime.active_count(), 0);
}

#[tokio::test]
async fn timeout_triggers_four_level_escalation_and_reconciler() {
    let recorded = Arc::new(Mutex::new(Vec::<ReconcileContext>::new()));
    let reconciler = Arc::new(RecordingReconciler {
        recorded: Arc::clone(&recorded),
        outcome: ReconcileOutcome::Compensated("reverted side effects".to_owned()),
    });

    let runtime = AgentRuntime::new(AgentRuntimeConfig {
        supervisor: SupervisorConfig {
            default_timeout: Duration::from_secs(5),
            grace_period: Duration::from_millis(30),
            reconcile_timeout: Duration::from_secs(1),
            abort_drain_timeout: Duration::from_millis(50),
            ..SupervisorConfig::default()
        },
        ..AgentRuntimeConfig::default()
    })
    .with_reconciler(reconciler);

    let stuck_mock = Arc::new(
        MockAgentAdapter::new("stuck-agent")
            .with_delay(Duration::from_secs(30))
            .with_cancel_mode(MockCancelMode::IgnoreCancel)
            .with_confirms_remote_cancel(false),
    );
    runtime.register_adapter(stuck_mock).unwrap();

    let mut rx = runtime.subscribe();

    let mut metadata = BTreeMap::new();
    metadata.insert("step".to_owned(), json!("charge-card"));
    let mut req = AgentRequest::new("timeout-me");
    req.idempotency_key = Some("idem-key-42".to_owned());
    req.metadata = metadata.clone();
    let exec_id = req.execution_id.clone();

    let timeout = Duration::from_millis(40);
    let err = runtime
        .execute(&AgentId::new("stuck-agent"), req, Some(timeout))
        .await
        .unwrap_err();
    assert_eq!(err, AgentError::TimedOut(timeout));

    let events = drain_events(&mut rx);
    assert_eq!(events.len(), 7, "events: {events:?}");
    assert_eq!(
        events[0],
        AgentEvent::Started {
            execution_id: exec_id.clone(),
            agent_id: AgentId::new("stuck-agent"),
        }
    );
    assert!(matches!(
        &events[1],
        AgentEvent::Cancelling { execution_id, level: CancelLevel::Cooperative, .. }
        if execution_id == &exec_id
    ));
    assert!(matches!(
        &events[2],
        AgentEvent::Cancelling { execution_id, level: CancelLevel::GracePeriod, .. }
        if execution_id == &exec_id
    ));
    assert!(matches!(
        &events[3],
        AgentEvent::Cancelling { execution_id, level: CancelLevel::ForceTerminate, .. }
        if execution_id == &exec_id
    ));
    assert!(matches!(
        &events[4],
        AgentEvent::Cancelling { execution_id, level: CancelLevel::Reconcile, .. }
        if execution_id == &exec_id
    ));
    assert_eq!(
        events[5],
        AgentEvent::Reconciled {
            execution_id: exec_id.clone(),
            reason: ReconcileReason::TimedOut,
            outcome: ReconcileOutcome::Compensated("reverted side effects".to_owned()),
        }
    );
    assert_eq!(
        events[6],
        AgentEvent::Completed {
            execution_id: exec_id.clone(),
            finish_reason: FinishReason::TimedOut,
        }
    );

    let recs = recorded.lock().unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].execution_id, exec_id);
    assert_eq!(recs[0].agent_id, AgentId::new("stuck-agent"));
    assert_eq!(recs[0].idempotency_key.as_deref(), Some("idem-key-42"));
    assert_eq!(recs[0].metadata, metadata);
    assert_eq!(recs[0].reason, ReconcileReason::TimedOut);
    assert_eq!(runtime.active_count(), 0);
}

#[tokio::test]
async fn parent_cancel_token_drop_cancel_and_graceful_shutdown_drain_bridges() {
    let runtime = Arc::new(AgentRuntime::new(AgentRuntimeConfig::default()));
    let cooperative = Arc::new(
        MockAgentAdapter::new("coop-agent")
            .with_delay(Duration::from_secs(30))
            .with_cancel_mode(MockCancelMode::Cooperative),
    );
    runtime.register_adapter(cooperative).unwrap();
    runtime
        .register_adapter(Arc::new(FlushOnCancelAdapter {
            agent_id: AgentId::new("flush-agent"),
            delay_on_cancel: Duration::from_millis(25),
        }))
        .unwrap();

    let mut rx = runtime.subscribe();

    let parent_token = CancellationToken::new();
    let req_spawn = AgentRequest::new("parent-spawn");
    let id_spawn = req_spawn.execution_id.clone();
    let handle_spawn = runtime
        .spawn_with_options(
            &AgentId::new("coop-agent"),
            req_spawn,
            ExecutionOptions {
                timeout_override: None,
                parent_cancel_token: Some(parent_token.child_token()),
            },
        )
        .unwrap();

    let req_exec = AgentRequest::new("parent-exec");
    let id_exec = req_exec.execution_id.clone();
    let rt_exec = Arc::clone(&runtime);
    let tok_exec = parent_token.child_token();
    let exec_join = tokio::spawn(async move {
        rt_exec
            .execute_with_options(
                &AgentId::new("coop-agent"),
                req_exec,
                ExecutionOptions {
                    timeout_override: None,
                    parent_cancel_token: Some(tok_exec),
                },
            )
            .await
    });

    recv_matching_event(
        &mut rx,
        Duration::from_secs(2),
        |ev| matches!(ev, AgentEvent::Started { execution_id, .. } if execution_id == &id_spawn),
    )
    .await;
    recv_matching_event(
        &mut rx,
        Duration::from_secs(2),
        |ev| matches!(ev, AgentEvent::Started { execution_id, .. } if execution_id == &id_exec),
    )
    .await;

    parent_token.cancel();
    assert_eq!(
        handle_spawn.wait().await.unwrap_err(),
        AgentError::Cancelled
    );
    assert_eq!(exec_join.await.unwrap().unwrap_err(), AgentError::Cancelled);

    let req_drop = AgentRequest::new("drop-me");
    let id_drop = req_drop.execution_id.clone();
    let coop_id = AgentId::new("coop-agent");
    {
        let fut = runtime.execute_with_options(&coop_id, req_drop, ExecutionOptions::default());
        tokio::pin!(fut);
        tokio::select! {
            _ = &mut fut => panic!("expected future to stay pending until Started"),
            _ = recv_matching_event(&mut rx, Duration::from_secs(2), |ev| {
                matches!(ev, AgentEvent::Started { execution_id, .. } if execution_id == &id_drop)
            }) => {}
        }
    }

    recv_matching_event(&mut rx, Duration::from_secs(2), |ev| {
        matches!(
            ev,
            AgentEvent::Completed { execution_id, finish_reason: FinishReason::Cancelled }
            if execution_id == &id_drop
        )
    })
    .await;

    let _ = drain_events(&mut rx);

    let req_shutdown = AgentRequest::new("shutdown-flush");
    let id_shutdown = req_shutdown.execution_id.clone();
    let handle_shutdown = runtime
        .spawn(&AgentId::new("flush-agent"), req_shutdown, None)
        .unwrap();

    recv_matching_event(
        &mut rx,
        Duration::from_secs(2),
        |ev| matches!(ev, AgentEvent::Started { execution_id, .. } if execution_id == &id_shutdown),
    )
    .await;

    runtime
        .shutdown(Duration::from_secs(2))
        .await
        .expect("graceful shutdown should drain task and event bridge");

    assert_eq!(
        handle_shutdown.wait().await.unwrap_err(),
        AgentError::Cancelled
    );

    let post_shutdown_events = drain_events(&mut rx);
    assert!(post_shutdown_events.iter().any(|ev| matches!(
        ev,
        AgentEvent::OutputChunk { execution_id, chunk, .. }
        if execution_id == &id_shutdown && chunk == "flushed-before-exit"
    )));
    assert!(post_shutdown_events.iter().any(|ev| matches!(
        ev,
        AgentEvent::Completed { execution_id, finish_reason: FinishReason::Cancelled }
        if execution_id == &id_shutdown
    )));

    let post_err = runtime
        .execute(
            &AgentId::new("coop-agent"),
            AgentRequest::new("after"),
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(post_err, AgentError::Cancelled);
    assert_eq!(runtime.active_count(), 0);
}

#[tokio::test]
async fn shutdown_timeout_still_drains_reconcile_and_terminal_events() {
    let recorded = Arc::new(Mutex::new(Vec::<ReconcileContext>::new()));
    let reconciler = Arc::new(RecordingReconciler {
        recorded: Arc::clone(&recorded),
        outcome: ReconcileOutcome::ConfirmedStopped,
    });

    let runtime = AgentRuntime::new(AgentRuntimeConfig {
        supervisor: SupervisorConfig {
            grace_period: Duration::from_millis(200),
            abort_drain_timeout: Duration::from_millis(20),
            reconcile_timeout: Duration::from_secs(1),
            ..SupervisorConfig::default()
        },
        ..AgentRuntimeConfig::default()
    })
    .with_reconciler(reconciler);

    let uncoop = Arc::new(
        MockAgentAdapter::new("uncoop-agent")
            .with_delay(Duration::from_secs(30))
            .with_cancel_mode(MockCancelMode::IgnoreCancel),
    );
    runtime.register_adapter(uncoop).unwrap();

    let mut rx = runtime.subscribe();
    let req = AgentRequest::new("hang-during-shutdown");
    let exec_id = req.execution_id.clone();
    let handle = runtime
        .spawn(&AgentId::new("uncoop-agent"), req, None)
        .unwrap();

    recv_matching_event(
        &mut rx,
        Duration::from_secs(2),
        |ev| matches!(ev, AgentEvent::Started { execution_id, .. } if execution_id == &exec_id),
    )
    .await;

    let drain_timeout = Duration::from_millis(30);
    let err = runtime.shutdown(drain_timeout).await.unwrap_err();
    assert_eq!(err, AgentError::TimedOut(drain_timeout));
    assert_eq!(handle.wait().await.unwrap_err(), AgentError::Cancelled);

    let events = drain_events(&mut rx);
    assert!(events.iter().any(|ev| matches!(
        ev,
        AgentEvent::Reconciled {
            execution_id,
            reason: ReconcileReason::Shutdown,
            outcome: ReconcileOutcome::ConfirmedStopped,
        } if execution_id == &exec_id
    )));
    assert!(events.iter().any(|ev| matches!(
        ev,
        AgentEvent::Completed {
            execution_id,
            finish_reason: FinishReason::Cancelled,
        } if execution_id == &exec_id
    )));

    let recs = recorded.lock().unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].reason, ReconcileReason::Shutdown);
    assert_eq!(runtime.active_count(), 0);
}

struct DetachedCtxAdapter {
    agent_id: AgentId,
    hold: CancellationToken,
}

#[async_trait::async_trait]
impl AgentAdapter for DetachedCtxAdapter {
    fn capabilities(&self) -> AgentCapabilities {
        AgentCapabilities {
            agent_id: self.agent_id.clone(),
            name: "Detached Ctx Adapter".into(),
            supports_streaming: false,
            supports_cancellation: true,
            confirms_remote_cancel: true,
            supports_tools: false,
            tags: vec![],
            max_concurrency: None,
        }
    }

    async fn execute(
        &self,
        request: AgentRequest,
        ctx: ExecutionContext,
    ) -> Result<AgentResponse, AgentError> {
        let hold = self.hold.clone();
        tokio::spawn(async move {
            let _held_ctx = ctx;
            hold.cancelled().await;
        });
        Ok(AgentResponse {
            execution_id: request.execution_id,
            output: "ok".into(),
            finish_reason: FinishReason::Completed,
            usage: None,
            tool_calls: vec![],
            metadata: BTreeMap::new(),
        })
    }

    async fn cancel(&self, _execution_id: &ExecutionId) -> Result<(), AgentError> {
        Ok(())
    }
}

#[tokio::test]
async fn execute_does_not_hang_when_detached_task_retains_ctx() {
    let runtime = AgentRuntime::new(AgentRuntimeConfig::default());
    let hold = CancellationToken::new();
    let agent_id = AgentId::new("detached-ctx");
    runtime
        .register_adapter(Arc::new(DetachedCtxAdapter {
            agent_id: agent_id.clone(),
            hold: hold.clone(),
        }))
        .unwrap();

    let started = Instant::now();
    let resp = tokio::time::timeout(
        Duration::from_secs(1),
        runtime.execute(&agent_id, AgentRequest::new("go"), None),
    )
    .await
    .expect("runtime.execute should not hang waiting for detached ctx sender")
    .unwrap();
    assert_eq!(resp.output, "ok");
    assert!(started.elapsed() < Duration::from_secs(1));

    hold.cancel();
}
