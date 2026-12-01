use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use agent_adapter_http::{HttpAdapter, HttpAdapterConfig};
use agent_core::{
    AgentAdapter, AgentError, AgentEvent, AgentId, AgentRequest, ExecutionContext, ExecutionId,
    FinishReason, OutputStream, TokenUsage,
};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Json, Response};
use axum::routing::post;
use axum::Router;
use futures::stream;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, Mutex, Notify};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
struct CapturedRequest {
    headers: BTreeMap<String, String>,
    body: Value,
}

async fn spawn_router(router: Router) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    addr
}

fn header_map_to_btree(headers: &HeaderMap) -> BTreeMap<String, String> {
    headers
        .iter()
        .filter_map(|(k, v)| {
            v.to_str()
                .ok()
                .map(|val| (k.as_str().to_ascii_lowercase(), val.to_owned()))
        })
        .collect()
}

fn base_config(endpoint: impl Into<String>) -> HttpAdapterConfig {
    HttpAdapterConfig::new(AgentId::new("http-test"), "http-test-agent", endpoint)
}

#[test]
fn config_debug_redacts_headers_and_capabilities_reflect_config() {
    let mut cfg = base_config("http://127.0.0.1:9999/execute");
    cfg.cancel_path = Some("/cancel".to_owned());
    cfg.streaming = true;
    cfg.tags = vec!["remote".to_owned(), "http".to_owned()];
    cfg.headers.insert(
        "Authorization".to_owned(),
        "Bearer super-secret-token".to_owned(),
    );
    cfg.headers
        .insert("X-Api-Key".to_owned(), "my-private-key".to_owned());

    let debug_str = format!("{cfg:?}");
    assert!(
        debug_str.contains("[REDACTED]"),
        "debug output: {debug_str}"
    );
    assert!(debug_str.contains("Authorization"));
    assert!(debug_str.contains("X-Api-Key"));
    assert!(!debug_str.contains("super-secret-token"));
    assert!(!debug_str.contains("my-private-key"));

    let adapter = HttpAdapter::new(cfg.clone());
    let adapter_debug = format!("{adapter:?}");
    assert!(!adapter_debug.contains("super-secret-token"));
    assert!(!adapter_debug.contains("my-private-key"));

    let caps = adapter.capabilities();
    assert_eq!(caps.agent_id, AgentId::new("http-test"));
    assert_eq!(caps.name, "http-test-agent");
    assert!(caps.supports_streaming);
    assert!(caps.supports_cancellation);
    assert!(caps.confirms_remote_cancel);
    assert_eq!(caps.tags, vec!["remote", "http"]);

    let mut cfg2 = base_config("http://127.0.0.1:9999/execute");
    cfg2.streaming = false;
    cfg2.cancel_path = None;
    let adapter2 = HttpAdapter::new(cfg2);
    let caps2 = adapter2.capabilities();
    assert!(!caps2.supports_streaming);
    assert!(caps2.supports_cancellation);
    assert!(!caps2.confirms_remote_cancel);
}

#[tokio::test]
async fn non_streaming_json_plain_text_and_html_rejection() {
    let captured = Arc::new(Mutex::new(Vec::<CapturedRequest>::new()));

    let app = Router::new()
        .route(
            "/json-full",
            post({
                let captured = Arc::clone(&captured);
                move |headers: HeaderMap, Json(body): Json<Value>| {
                    let captured = Arc::clone(&captured);
                    async move {
                        captured.lock().await.push(CapturedRequest {
                            headers: header_map_to_btree(&headers),
                            body,
                        });
                        Json(json!({
                            "output": "json reply",
                            "finish_reason": "Completed",
                            "usage": { "input_tokens": 12, "output_tokens": 34 },
                            "metadata": { "model": "test-1" }
                        }))
                    }
                }
            }),
        )
        .route(
            "/json-minimal",
            post(|| async { Json(json!({ "output": "minimal reply" })) }),
        )
        .route("/text", post(|| async { "plain text reply" }))
        .route(
            "/html",
            post(|| async { Html("<html><body>502 Bad Gateway</body></html>") }),
        );

    let addr = spawn_router(app).await;

    let adapter = HttpAdapter::new(base_config(format!("http://{addr}/json-full")));
    let mut req = AgentRequest::new("hello world");
    req.system_prompt = Some("be concise".to_owned());
    req.metadata.insert("trace".to_owned(), json!("t-1"));
    let exec_id = req.execution_id.clone();

    let resp = adapter
        .execute(req, ExecutionContext::new(exec_id.clone()))
        .await
        .unwrap();
    assert_eq!(resp.execution_id, exec_id);
    assert_eq!(resp.output, "json reply");
    assert_eq!(resp.finish_reason, FinishReason::Completed);
    assert_eq!(
        resp.usage,
        Some(TokenUsage {
            input_tokens: 12,
            output_tokens: 34,
        })
    );
    assert_eq!(resp.metadata.get("model"), Some(&json!("test-1")));

    let sent = captured.lock().await;
    assert_eq!(sent.len(), 1);
    assert_eq!(
        sent[0].headers.get("x-execution-id").map(String::as_str),
        Some(exec_id.as_str())
    );
    assert_eq!(sent[0].body["execution_id"], json!(exec_id.as_str()));
    assert_eq!(sent[0].body["prompt"], json!("hello world"));
    assert_eq!(sent[0].body["system_prompt"], json!("be concise"));
    assert_eq!(sent[0].body["metadata"], json!({ "trace": "t-1" }));

    let adapter_min = HttpAdapter::new(base_config(format!("http://{addr}/json-minimal")));
    let req_min = AgentRequest::new("hi");
    let ctx_min = ExecutionContext::new(req_min.execution_id.clone());
    let resp_min = adapter_min.execute(req_min, ctx_min).await.unwrap();
    assert_eq!(resp_min.output, "minimal reply");
    assert_eq!(resp_min.finish_reason, FinishReason::Completed);
    assert_eq!(resp_min.usage, None);

    let adapter_txt = HttpAdapter::new(base_config(format!("http://{addr}/text")));
    let req_txt = AgentRequest::new("hi");
    let ctx_txt = ExecutionContext::new(req_txt.execution_id.clone());
    let resp_txt = adapter_txt.execute(req_txt, ctx_txt).await.unwrap();
    assert_eq!(resp_txt.output, "plain text reply");
    assert_eq!(resp_txt.finish_reason, FinishReason::Completed);

    let adapter_html = HttpAdapter::new(base_config(format!("http://{addr}/html")));
    let req_html = AgentRequest::new("hi");
    let ctx_html = ExecutionContext::new(req_html.execution_id.clone());
    let err = adapter_html.execute(req_html, ctx_html).await.unwrap_err();
    match err {
        AgentError::Adapter { retryable, .. } => assert!(retryable),
        other => panic!("expected retryable Adapter error, got {other:?}"),
    }
}

#[tokio::test]
async fn sse_multi_chunk_streaming_and_completion_markers() {
    let app = Router::new()
        .route(
            "/sse-done-marker",
            post(|| async {
                let events = vec![
                    Ok::<Event, Infallible>(Event::default().data(r#"{"delta":"Hello "}"#)),
                    Ok(Event::default().data(r#"{"output":"world"}"#)),
                    Ok(Event::default().data("!")),
                    Ok(Event::default().data("[DONE]")),
                ];
                Sse::new(stream::iter(events)).keep_alive(KeepAlive::default())
            }),
        )
        .route(
            "/sse-event-done",
            post(|| async {
                let events = vec![
                    Ok::<Event, Infallible>(Event::default().data(r#"{"delta":"part1-"}"#)),
                    Ok(Event::default().data(r#"{"delta":"part2"}"#)),
                    Ok(Event::default()
                        .event("done")
                        .data(r#"{"usage":{"input_tokens":3,"output_tokens":7}}"#)),
                ];
                Sse::new(stream::iter(events))
            }),
        );

    let addr = spawn_router(app).await;

    let mut cfg = base_config(format!("http://{addr}/sse-done-marker"));
    cfg.streaming = true;
    let adapter = HttpAdapter::new(cfg);

    let req = AgentRequest::new("stream please");
    let exec_id = req.execution_id.clone();
    let (tx, mut rx) = mpsc::channel(16);
    let ctx = ExecutionContext::new(exec_id.clone()).with_event_tx(tx);

    let resp = adapter.execute(req, ctx).await.unwrap();
    assert_eq!(resp.output, "Hello world!");
    assert_eq!(resp.finish_reason, FinishReason::Completed);

    let mut chunks = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        if let AgentEvent::OutputChunk {
            execution_id,
            stream,
            chunk,
        } = ev
        {
            assert_eq!(execution_id, exec_id);
            assert_eq!(stream, OutputStream::Assistant);
            chunks.push(chunk);
        }
    }
    assert_eq!(chunks, vec!["Hello ", "world", "!"]);

    let mut cfg2 = base_config(format!("http://{addr}/sse-event-done"));
    cfg2.streaming = true;
    let adapter2 = HttpAdapter::new(cfg2);
    let req2 = AgentRequest::new("stream 2");
    let ctx2 = ExecutionContext::new(req2.execution_id.clone());
    let resp2 = adapter2.execute(req2, ctx2).await.unwrap();
    assert_eq!(resp2.output, "part1-part2");
    assert_eq!(resp2.finish_reason, FinishReason::Completed);
    assert_eq!(
        resp2.usage,
        Some(TokenUsage {
            input_tokens: 3,
            output_tokens: 7,
        })
    );
}

#[tokio::test]
async fn sse_truncated_stream_and_error_event() {
    let app = Router::new()
        .route(
            "/sse-truncated",
            post(|| async {
                let events = vec![Ok::<Event, Infallible>(
                    Event::default().data(r#"{"delta":"partial"}"#),
                )];
                Sse::new(stream::iter(events))
            }),
        )
        .route(
            "/sse-empty",
            post(|| async { Sse::new(stream::iter(Vec::<Result<Event, Infallible>>::new())) }),
        )
        .route(
            "/sse-error",
            post(|| async {
                let events = vec![
                    Ok::<Event, Infallible>(Event::default().data(r#"{"delta":"before"}"#)),
                    Ok(Event::default().event("error").data("upstream overloaded")),
                ];
                Sse::new(stream::iter(events))
            }),
        );

    let addr = spawn_router(app).await;

    for path in ["/sse-truncated", "/sse-empty"] {
        let mut cfg = base_config(format!("http://{addr}{path}"));
        cfg.streaming = true;
        let adapter = HttpAdapter::new(cfg);
        let req = AgentRequest::new("hi");
        let ctx = ExecutionContext::new(req.execution_id.clone());
        let err = adapter.execute(req, ctx).await.unwrap_err();
        assert!(
            matches!(
                err,
                AgentError::Transport(_)
                    | AgentError::Adapter {
                        retryable: true,
                        ..
                    }
            ),
            "expected retryable transport/adapter error for {path}, got {err:?}"
        );
        assert!(err.is_retryable());
    }

    let mut cfg_err = base_config(format!("http://{addr}/sse-error"));
    cfg_err.streaming = true;
    let adapter_err = HttpAdapter::new(cfg_err);
    let req_err = AgentRequest::new("hi");
    let ctx_err = ExecutionContext::new(req_err.execution_id.clone());
    let err = adapter_err.execute(req_err, ctx_err).await.unwrap_err();
    match err {
        AgentError::Adapter { message, retryable } => {
            assert!(retryable);
            assert!(message.contains("upstream overloaded"));
        }
        other => panic!("expected retryable Adapter error, got {other:?}"),
    }
}

#[tokio::test]
async fn headers_execution_id_and_idempotency_key_on_execute_and_cancel() {
    #[derive(Clone)]
    struct TestState {
        exec_headers: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
        cancel_headers: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
        started: Arc<Notify>,
    }

    let state = TestState {
        exec_headers: Arc::new(Mutex::new(Vec::new())),
        cancel_headers: Arc::new(Mutex::new(Vec::new())),
        started: Arc::new(Notify::new()),
    };

    let app = Router::new()
        .route(
            "/v1/execute",
            post(
                |State(st): State<TestState>, headers: HeaderMap| async move {
                    st.exec_headers
                        .lock()
                        .await
                        .push(header_map_to_btree(&headers));
                    st.started.notify_one();
                    let s = stream::pending::<Result<Event, Infallible>>();
                    Sse::new(s)
                },
            ),
        )
        .route(
            "/v1/cancel",
            post(
                |State(st): State<TestState>, headers: HeaderMap| async move {
                    st.cancel_headers
                        .lock()
                        .await
                        .push(header_map_to_btree(&headers));
                    StatusCode::OK
                },
            ),
        )
        .with_state(state.clone());

    let addr = spawn_router(app).await;

    let mut cfg = base_config(format!("http://{addr}/v1/execute"));
    cfg.cancel_path = Some("/v1/cancel".to_owned());
    cfg.streaming = true;
    cfg.headers
        .insert("Authorization".to_owned(), "Bearer tok-1".to_owned());
    cfg.headers
        .insert("X-Custom-Header".to_owned(), "custom-val".to_owned());
    let adapter = Arc::new(HttpAdapter::new(cfg));

    // Case 1: explicit idempotency_key
    let mut req1 = AgentRequest::new("run 1");
    req1.idempotency_key = Some("idem-explicit-1".to_owned());
    let exec_id1 = req1.execution_id.clone();
    let ctx1 = ExecutionContext::new(exec_id1.clone());

    let handle1 = tokio::spawn({
        let adapter = Arc::clone(&adapter);
        async move { adapter.execute(req1, ctx1).await }
    });
    state.started.notified().await;
    adapter.cancel(&exec_id1).await.unwrap();
    let res1 = handle1.await.unwrap();
    assert_eq!(res1.unwrap_err(), AgentError::Cancelled);

    // Case 2: fallback idempotency_key -> ctx.execution_id
    let req2 = AgentRequest::new("run 2");
    let exec_id2 = req2.execution_id.clone();
    let ctx2 = ExecutionContext::new(exec_id2.clone());

    let handle2 = tokio::spawn({
        let adapter = Arc::clone(&adapter);
        async move { adapter.execute(req2, ctx2).await }
    });
    state.started.notified().await;
    adapter.cancel(&exec_id2).await.unwrap();
    let res2 = handle2.await.unwrap();
    assert_eq!(res2.unwrap_err(), AgentError::Cancelled);

    let exec_h = state.exec_headers.lock().await;
    let cancel_h = state.cancel_headers.lock().await;
    assert_eq!(exec_h.len(), 2);
    assert_eq!(cancel_h.len(), 2);

    for (hdrs, expected_id, expected_idem) in [
        (&exec_h[0], exec_id1.as_str(), "idem-explicit-1"),
        (&cancel_h[0], exec_id1.as_str(), "idem-explicit-1"),
        (&exec_h[1], exec_id2.as_str(), exec_id2.as_str()),
        (&cancel_h[1], exec_id2.as_str(), exec_id2.as_str()),
    ] {
        assert_eq!(
            hdrs.get("x-execution-id").map(String::as_str),
            Some(expected_id)
        );
        assert_eq!(
            hdrs.get("idempotency-key").map(String::as_str),
            Some(expected_idem)
        );
        assert_eq!(
            hdrs.get("authorization").map(String::as_str),
            Some("Bearer tok-1")
        );
        assert_eq!(
            hdrs.get("x-custom-header").map(String::as_str),
            Some("custom-val")
        );
    }
}

#[tokio::test]
async fn cancel_aborts_local_stream_resolves_paths_is_idempotent_and_reports_transport_errors() {
    #[derive(Clone)]
    struct CancelState {
        started: Arc<Notify>,
        cancel_bodies: Arc<Mutex<Vec<Value>>>,
        cancel_status: Arc<Mutex<StatusCode>>,
    }

    let state = CancelState {
        started: Arc::new(Notify::new()),
        cancel_bodies: Arc::new(Mutex::new(Vec::new())),
        cancel_status: Arc::new(Mutex::new(StatusCode::OK)),
    };

    let app = Router::new()
        .route(
            "/agent/run",
            post(|State(st): State<CancelState>| async move {
                st.started.notify_one();
                Sse::new(stream::pending::<Result<Event, Infallible>>())
            }),
        )
        .route(
            "/agent/fast",
            post(|| async { Json(json!({ "output": "done" })) }),
        )
        .route(
            "/agent/cancel",
            post(
                |State(st): State<CancelState>, Json(body): Json<Value>| async move {
                    st.cancel_bodies.lock().await.push(body);
                    *st.cancel_status.lock().await
                },
            ),
        )
        .with_state(state.clone());

    let addr = spawn_router(app).await;

    // 1. Relative cancel_path via Url::join + child_token isolation
    let mut cfg = base_config(format!("http://{addr}/agent/run"));
    cfg.cancel_path = Some("cancel".to_owned());
    cfg.streaming = true;
    let adapter = Arc::new(HttpAdapter::new(cfg));

    let caller_token = CancellationToken::new();
    let req = AgentRequest::new("long stream");
    let exec_id = req.execution_id.clone();
    let ctx = ExecutionContext::new(exec_id.clone()).with_cancel_token(caller_token.clone());

    let task = tokio::spawn({
        let adapter = Arc::clone(&adapter);
        async move { adapter.execute(req, ctx).await }
    });
    state.started.notified().await;

    adapter.cancel(&exec_id).await.unwrap();
    let err = task.await.unwrap().unwrap_err();
    assert_eq!(err, AgentError::Cancelled);
    assert!(!caller_token.is_cancelled());
    assert_eq!(
        *state.cancel_bodies.lock().await,
        vec![json!({ "execution_id": exec_id.as_str() })]
    );

    // 2. Idempotent cancel on unknown and finished IDs
    adapter
        .cancel(&ExecutionId::from("never-existed"))
        .await
        .unwrap();

    let fast_cfg = {
        let mut c = base_config(format!("http://{addr}/agent/fast"));
        c.cancel_path = Some("/agent/cancel".to_owned());
        c
    };
    let fast_adapter = HttpAdapter::new(fast_cfg);
    let fast_req = AgentRequest::new("quick");
    let fast_id = fast_req.execution_id.clone();
    fast_adapter
        .execute(fast_req, ExecutionContext::new(fast_id.clone()))
        .await
        .unwrap();
    fast_adapter.cancel(&fast_id).await.unwrap();
    assert_eq!(state.cancel_bodies.lock().await.len(), 1);

    // 3. Absolute cancel_path to another server
    let abs_bodies = Arc::new(Mutex::new(Vec::<Value>::new()));
    let abs_app = Router::new().route(
        "/remote-abort",
        post({
            let abs_bodies = Arc::clone(&abs_bodies);
            move |Json(body): Json<Value>| {
                let abs_bodies = Arc::clone(&abs_bodies);
                async move {
                    abs_bodies.lock().await.push(body);
                    StatusCode::NO_CONTENT
                }
            }
        }),
    );
    let abs_addr = spawn_router(abs_app).await;

    let mut abs_cfg = base_config(format!("http://{addr}/agent/run"));
    abs_cfg.cancel_path = Some(format!("http://{abs_addr}/remote-abort"));
    abs_cfg.streaming = true;
    let abs_adapter = Arc::new(HttpAdapter::new(abs_cfg));
    let abs_req = AgentRequest::new("abs cancel");
    let abs_id = abs_req.execution_id.clone();
    let abs_task = tokio::spawn({
        let abs_adapter = Arc::clone(&abs_adapter);
        let abs_id = abs_id.clone();
        async move {
            abs_adapter
                .execute(abs_req, ExecutionContext::new(abs_id))
                .await
        }
    });
    state.started.notified().await;
    abs_adapter.cancel(&abs_id).await.unwrap();
    assert_eq!(abs_task.await.unwrap().unwrap_err(), AgentError::Cancelled);
    assert_eq!(
        *abs_bodies.lock().await,
        vec![json!({ "execution_id": abs_id.as_str() })]
    );

    // 4. Remote cancel 5xx -> Err(AgentError::Transport)
    *state.cancel_status.lock().await = StatusCode::INTERNAL_SERVER_ERROR;
    let req_500 = AgentRequest::new("500 cancel");
    let id_500 = req_500.execution_id.clone();
    let task_500 = tokio::spawn({
        let adapter = Arc::clone(&adapter);
        let id_500 = id_500.clone();
        async move {
            adapter
                .execute(req_500, ExecutionContext::new(id_500))
                .await
        }
    });
    state.started.notified().await;
    let cancel_err = adapter.cancel(&id_500).await.unwrap_err();
    assert!(
        matches!(cancel_err, AgentError::Transport(_)),
        "expected Transport on 5xx cancel, got {cancel_err:?}"
    );
    assert_eq!(task_500.await.unwrap().unwrap_err(), AgentError::Cancelled);

    // 5. Remote cancel transport error (closed/unused port) -> Err(AgentError::Transport)
    let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead_listener.local_addr().unwrap();
    drop(dead_listener);

    let mut dead_cfg = base_config(format!("http://{addr}/agent/run"));
    dead_cfg.cancel_path = Some(format!("http://{dead_addr}/cancel"));
    dead_cfg.streaming = true;
    let dead_adapter = Arc::new(HttpAdapter::new(dead_cfg));
    let req_dead = AgentRequest::new("dead cancel");
    let id_dead = req_dead.execution_id.clone();
    let task_dead = tokio::spawn({
        let dead_adapter = Arc::clone(&dead_adapter);
        let id_dead = id_dead.clone();
        async move {
            dead_adapter
                .execute(req_dead, ExecutionContext::new(id_dead))
                .await
        }
    });
    state.started.notified().await;
    let transport_err = dead_adapter.cancel(&id_dead).await.unwrap_err();
    assert!(
        matches!(transport_err, AgentError::Transport(_)),
        "expected Transport on unreachable cancel endpoint, got {transport_err:?}"
    );
    assert_eq!(task_dead.await.unwrap().unwrap_err(), AgentError::Cancelled);
}

#[tokio::test]
async fn duplicate_active_id_raii_drop_status_mapping_and_sse_idle_timeout() {
    let started = Arc::new(Notify::new());
    let release = CancellationToken::new();

    let app = Router::new()
        .route(
            "/hold",
            post({
                let started = Arc::clone(&started);
                let release = release.clone();
                move || {
                    let started = Arc::clone(&started);
                    let release = release.clone();
                    async move {
                        started.notify_one();
                        release.cancelled().await;
                        Json(json!({ "output": "released" }))
                    }
                }
            }),
        )
        .route(
            "/status",
            post(|Json(body): Json<Value>| async move {
                let code = body["prompt"].as_str().unwrap().parse::<u16>().unwrap();
                let status = StatusCode::from_u16(code).unwrap();
                let large_body = "x".repeat(2048);
                Response::builder()
                    .status(status)
                    .body(axum::body::Body::from(large_body))
                    .unwrap()
                    .into_response()
            }),
        )
        .route(
            "/sse-healthy-slow",
            post(|| async {
                let s = async_stream_chunks(vec![
                    (Duration::from_millis(35), r#"{"delta":"a"}"#),
                    (Duration::from_millis(35), r#"{"delta":"b"}"#),
                    (Duration::from_millis(35), r#"{"delta":"c"}"#),
                    (Duration::from_millis(35), "[DONE]"),
                ]);
                Sse::new(s)
            }),
        )
        .route(
            "/sse-idle-stall",
            post(|| async {
                let s = async_stream_chunks(vec![
                    (Duration::from_millis(10), r#"{"delta":"first"}"#),
                    (Duration::from_millis(250), "[DONE]"),
                ]);
                Sse::new(s)
            }),
        );

    let addr = spawn_router(app).await;

    // 1. Duplicate active execution_id + RAII drop cleanup
    let hold_adapter = Arc::new(HttpAdapter::new(base_config(format!("http://{addr}/hold"))));
    let dup_id = ExecutionId::from("dup-exec-1");

    let task = tokio::spawn({
        let hold_adapter = Arc::clone(&hold_adapter);
        let dup_id = dup_id.clone();
        async move {
            let mut req = AgentRequest::new("first");
            req.execution_id = dup_id.clone();
            hold_adapter
                .execute(req, ExecutionContext::new(dup_id))
                .await
        }
    });
    started.notified().await;
    assert_eq!(hold_adapter.active_count(), 1);

    let mut dup_req = AgentRequest::new("second");
    dup_req.execution_id = dup_id.clone();
    let dup_err = hold_adapter
        .execute(dup_req, ExecutionContext::new(dup_id.clone()))
        .await
        .unwrap_err();
    assert!(matches!(dup_err, AgentError::InvalidRequest(_)));

    // Abort task -> RAII Drop guard cleans active map
    task.abort();
    let _ = task.await;
    assert_eq!(hold_adapter.active_count(), 0);

    // Reusing same execution_id now succeeds once released
    release.cancel();
    let mut reuse_req = AgentRequest::new("reused");
    reuse_req.execution_id = dup_id.clone();
    let reuse_resp = hold_adapter
        .execute(reuse_req, ExecutionContext::new(dup_id))
        .await
        .unwrap();
    assert_eq!(reuse_resp.output, "released");

    // 2. Status mapping + large body truncation
    let status_adapter = HttpAdapter::new(base_config(format!("http://{addr}/status")));
    for (code, expected_retryable) in [
        (408, true),
        (429, true),
        (500, true),
        (502, true),
        (503, true),
        (400, false),
        (401, false),
        (403, false),
        (404, false),
        (422, false),
    ] {
        let req = AgentRequest::new(code.to_string());
        let ctx = ExecutionContext::new(req.execution_id.clone());
        let err = status_adapter.execute(req, ctx).await.unwrap_err();
        match err {
            AgentError::Adapter { message, retryable } => {
                assert_eq!(retryable, expected_retryable, "status {code}: {message}");
                assert!(
                    message.len() < 512,
                    "large body should be bounded: {}",
                    message.len()
                );
            }
            other => panic!("expected Adapter error for {code}, got {other:?}"),
        }
    }

    // 3. Per-chunk SSE idle timeout vs total stream duration
    let mut healthy_cfg = base_config(format!("http://{addr}/sse-healthy-slow"));
    healthy_cfg.streaming = true;
    healthy_cfg.request_timeout = Some(Duration::from_millis(90));
    let healthy_adapter = HttpAdapter::new(healthy_cfg);
    let req_healthy = AgentRequest::new("slow healthy");
    let resp_healthy = healthy_adapter
        .execute(
            req_healthy.clone(),
            ExecutionContext::new(req_healthy.execution_id),
        )
        .await
        .unwrap();
    assert_eq!(resp_healthy.output, "abc");

    let mut stall_cfg = base_config(format!("http://{addr}/sse-idle-stall"));
    stall_cfg.streaming = true;
    stall_cfg.request_timeout = Some(Duration::from_millis(80));
    let stall_adapter = HttpAdapter::new(stall_cfg);
    let req_stall = AgentRequest::new("idle stall");
    let stall_err = stall_adapter
        .execute(
            req_stall.clone(),
            ExecutionContext::new(req_stall.execution_id),
        )
        .await
        .unwrap_err();
    assert_eq!(stall_err, AgentError::TimedOut(Duration::from_millis(80)));
}

fn async_stream_chunks(
    items: Vec<(Duration, &'static str)>,
) -> impl futures::Stream<Item = Result<Event, Infallible>> {
    stream::unfold(items.into_iter(), |mut iter| async move {
        let (delay, data) = iter.next()?;
        tokio::time::sleep(delay).await;
        Some((Ok(Event::default().data(data)), iter))
    })
}

#[tokio::test]
async fn cancel_after_token_cancellation_still_sends_remote_cancel_once() {
    #[derive(Clone)]
    struct SupCancelState {
        started: Arc<Notify>,
        cancel_requests: Arc<Mutex<Vec<CapturedRequest>>>,
    }

    let state = SupCancelState {
        started: Arc::new(Notify::new()),
        cancel_requests: Arc::new(Mutex::new(Vec::new())),
    };

    let app =
        Router::new()
            .route(
                "/run",
                post(|State(st): State<SupCancelState>| async move {
                    st.started.notify_one();
                    Sse::new(stream::pending::<Result<Event, Infallible>>())
                }),
            )
            .route(
                "/ok",
                post(|| async { Json(json!({ "output": "finished" })) }),
            )
            .route(
                "/cancel",
                post(
                    |State(st): State<SupCancelState>,
                     headers: HeaderMap,
                     Json(body): Json<Value>| async move {
                        st.cancel_requests.lock().await.push(CapturedRequest {
                            headers: header_map_to_btree(&headers),
                            body,
                        });
                        StatusCode::OK
                    },
                ),
            )
            .with_state(state.clone());

    let addr = spawn_router(app).await;

    let mut cfg = base_config(format!("http://{addr}/run"));
    cfg.cancel_path = Some("/cancel".to_owned());
    cfg.streaming = true;
    let adapter = Arc::new(HttpAdapter::new(cfg));

    let caller_token = CancellationToken::new();
    let mut req = AgentRequest::new("supervised task");
    req.idempotency_key = Some("idem-sup-1".to_owned());
    let exec_id = req.execution_id.clone();
    let ctx = ExecutionContext::new(exec_id.clone()).with_cancel_token(caller_token.clone());

    let task = tokio::spawn({
        let adapter = Arc::clone(&adapter);
        async move { adapter.execute(req, ctx).await }
    });
    state.started.notified().await;

    // Simulate AgentSupervisor cancelling ctx.cancel_token before calling adapter.cancel(&id).
    caller_token.cancel();
    let exec_err = task.await.unwrap().unwrap_err();
    assert_eq!(exec_err, AgentError::Cancelled);
    assert_eq!(adapter.active_count(), 0);

    // First adapter.cancel(&id) must still send POST /cancel with preserved headers.
    adapter.cancel(&exec_id).await.unwrap();
    {
        let sent = state.cancel_requests.lock().await;
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].body, json!({ "execution_id": exec_id.as_str() }));
        assert_eq!(
            sent[0].headers.get("x-execution-id").map(String::as_str),
            Some(exec_id.as_str())
        );
        assert_eq!(
            sent[0].headers.get("idempotency-key").map(String::as_str),
            Some("idem-sup-1")
        );
    }

    // Second adapter.cancel(&id) must be a no-op.
    adapter.cancel(&exec_id).await.unwrap();
    assert_eq!(state.cancel_requests.lock().await.len(), 1);

    // Normal completion followed by cancel must NOT send POST /cancel.
    let mut ok_cfg = base_config(format!("http://{addr}/ok"));
    ok_cfg.cancel_path = Some("/cancel".to_owned());
    let ok_adapter = HttpAdapter::new(ok_cfg);
    let ok_req = AgentRequest::new("quick");
    let ok_id = ok_req.execution_id.clone();
    ok_adapter
        .execute(ok_req, ExecutionContext::new(ok_id.clone()))
        .await
        .unwrap();
    ok_adapter.cancel(&ok_id).await.unwrap();
    assert_eq!(state.cancel_requests.lock().await.len(), 1);
}

#[tokio::test]
async fn cancel_error_body_read_is_bounded_by_request_timeout() {
    let started = Arc::new(Notify::new());

    let app = Router::new()
        .route(
            "/run",
            post({
                let started = Arc::clone(&started);
                move || {
                    let started = Arc::clone(&started);
                    async move {
                        started.notify_one();
                        Sse::new(stream::pending::<Result<Event, Infallible>>())
                    }
                }
            }),
        )
        .route(
            "/slow-503-cancel",
            post(|| async {
                let body_stream = stream::unfold(0u8, |step| async move {
                    match step {
                        0 => Some((Ok::<_, Infallible>(axum::body::Bytes::from("service ")), 1)),
                        1 => {
                            tokio::time::sleep(Duration::from_millis(350)).await;
                            Some((Ok(axum::body::Bytes::from("unavailable")), 2))
                        }
                        _ => None,
                    }
                });
                Response::builder()
                    .status(StatusCode::SERVICE_UNAVAILABLE)
                    .body(axum::body::Body::from_stream(body_stream))
                    .unwrap()
            }),
        );

    let addr = spawn_router(app).await;

    let mut cfg = base_config(format!("http://{addr}/run"));
    cfg.cancel_path = Some("/slow-503-cancel".to_owned());
    cfg.streaming = true;
    cfg.request_timeout = Some(Duration::from_millis(60));
    let adapter = Arc::new(HttpAdapter::new(cfg));

    let req = AgentRequest::new("slow cancel error body");
    let exec_id = req.execution_id.clone();
    let task = tokio::spawn({
        let adapter = Arc::clone(&adapter);
        let exec_id = exec_id.clone();
        async move { adapter.execute(req, ExecutionContext::new(exec_id)).await }
    });
    started.notified().await;

    let start = tokio::time::Instant::now();
    let err = adapter.cancel(&exec_id).await.unwrap_err();
    let elapsed = start.elapsed();

    assert!(
        elapsed < Duration::from_millis(250),
        "cancel took {elapsed:?}, expected bounded by 60ms request_timeout"
    );
    assert!(matches!(err, AgentError::Transport(_)));
    assert_eq!(task.await.unwrap().unwrap_err(), AgentError::Cancelled);
}

#[tokio::test]
async fn sse_ignores_json_control_events_and_handles_json_error_payload() {
    let app = Router::new()
        .route(
            "/sse-control",
            post(|| async {
                let events = vec![
                    Ok::<Event, Infallible>(Event::default().data(r#"{"type":"ping"}"#)),
                    Ok(Event::default().data(r#"{"delta":"hi"}"#)),
                    Ok(Event::default().data(r#"{"type":"heartbeat","seq":2}"#)),
                    Ok(Event::default().data("!")),
                    Ok(Event::default().data("[DONE]")),
                ];
                Sse::new(stream::iter(events))
            }),
        )
        .route(
            "/sse-json-error",
            post(|| async {
                let events = vec![
                    Ok::<Event, Infallible>(Event::default().data(r#"{"delta":"start"}"#)),
                    Ok(Event::default().data(r#"{"error":{"message":"quota exceeded"}}"#)),
                ];
                Sse::new(stream::iter(events))
            }),
        );

    let addr = spawn_router(app).await;

    let mut cfg = base_config(format!("http://{addr}/sse-control"));
    cfg.streaming = true;
    let adapter = HttpAdapter::new(cfg);

    let req = AgentRequest::new("control ping");
    let exec_id = req.execution_id.clone();
    let (tx, mut rx) = mpsc::channel(16);
    let resp = adapter
        .execute(req, ExecutionContext::new(exec_id).with_event_tx(tx))
        .await
        .unwrap();
    assert_eq!(resp.output, "hi!");

    let mut chunks = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        if let AgentEvent::OutputChunk { chunk, .. } = ev {
            chunks.push(chunk);
        }
    }
    assert_eq!(chunks, vec!["hi", "!"]);

    let mut err_cfg = base_config(format!("http://{addr}/sse-json-error"));
    err_cfg.streaming = true;
    let err_adapter = HttpAdapter::new(err_cfg);
    let err_req = AgentRequest::new("json error");
    let err = err_adapter
        .execute(err_req.clone(), ExecutionContext::new(err_req.execution_id))
        .await
        .unwrap_err();
    match err {
        AgentError::Adapter { message, retryable } => {
            assert!(retryable);
            assert!(message.contains("quota exceeded"), "message: {message}");
        }
        other => panic!("expected retryable Adapter error, got {other:?}"),
    }
}

#[tokio::test]
async fn pre_cancelled_execute_does_not_record_pending_remote_cancel() {
    let exec_calls = Arc::new(Mutex::new(0usize));
    let cancel_calls = Arc::new(Mutex::new(0usize));

    let app = Router::new()
        .route(
            "/execute",
            post({
                let exec_calls = Arc::clone(&exec_calls);
                move || {
                    let exec_calls = Arc::clone(&exec_calls);
                    async move {
                        *exec_calls.lock().await += 1;
                        Json(json!({ "output": "should not run" }))
                    }
                }
            }),
        )
        .route(
            "/cancel",
            post({
                let cancel_calls = Arc::clone(&cancel_calls);
                move || {
                    let cancel_calls = Arc::clone(&cancel_calls);
                    async move {
                        *cancel_calls.lock().await += 1;
                        StatusCode::OK
                    }
                }
            }),
        );

    let addr = spawn_router(app).await;

    let mut cfg = base_config(format!("http://{addr}/execute"));
    cfg.cancel_path = Some("/cancel".to_owned());
    let adapter = HttpAdapter::new(cfg);

    let token = CancellationToken::new();
    token.cancel();

    let req = AgentRequest::new("pre-cancelled");
    let exec_id = req.execution_id.clone();
    let ctx = ExecutionContext::new(exec_id.clone()).with_cancel_token(token);

    let err = adapter.execute(req, ctx).await.unwrap_err();
    assert_eq!(err, AgentError::Cancelled);
    assert_eq!(adapter.active_count(), 0);
    assert_eq!(*exec_calls.lock().await, 0);

    adapter.cancel(&exec_id).await.unwrap();
    assert_eq!(
        *cancel_calls.lock().await,
        0,
        "POST /cancel must not be called for a pre-cancelled request that was never dispatched"
    );
}

#[tokio::test]
async fn remote_cancel_returns_ok_on_404_410_400_and_transport_on_408_429() {
    #[derive(Clone)]
    struct StatusState {
        started: Arc<Notify>,
        cancel_status: Arc<Mutex<StatusCode>>,
        cancel_calls: Arc<Mutex<usize>>,
    }

    let state = StatusState {
        started: Arc::new(Notify::new()),
        cancel_status: Arc::new(Mutex::new(StatusCode::NOT_FOUND)),
        cancel_calls: Arc::new(Mutex::new(0)),
    };

    let app = Router::new()
        .route(
            "/run",
            post(|State(st): State<StatusState>| async move {
                st.started.notify_one();
                Sse::new(stream::pending::<Result<Event, Infallible>>())
            }),
        )
        .route(
            "/cancel",
            post(|State(st): State<StatusState>| async move {
                *st.cancel_calls.lock().await += 1;
                *st.cancel_status.lock().await
            }),
        )
        .with_state(state.clone());

    let addr = spawn_router(app).await;

    let mut cfg = base_config(format!("http://{addr}/run"));
    cfg.cancel_path = Some("/cancel".to_owned());
    cfg.streaming = true;
    let adapter = Arc::new(HttpAdapter::new(cfg));

    for ok_status in [
        StatusCode::NOT_FOUND,
        StatusCode::GONE,
        StatusCode::BAD_REQUEST,
    ] {
        *state.cancel_status.lock().await = ok_status;
        let req = AgentRequest::new("non-retryable 4xx cancel");
        let exec_id = req.execution_id.clone();
        let task = tokio::spawn({
            let adapter = Arc::clone(&adapter);
            let exec_id = exec_id.clone();
            async move { adapter.execute(req, ExecutionContext::new(exec_id)).await }
        });
        state.started.notified().await;

        adapter
            .cancel(&exec_id)
            .await
            .unwrap_or_else(|e| panic!("expected Ok(()) for {ok_status}, got {e:?}"));
        assert_eq!(task.await.unwrap().unwrap_err(), AgentError::Cancelled);
    }

    for retry_status in [StatusCode::REQUEST_TIMEOUT, StatusCode::TOO_MANY_REQUESTS] {
        *state.cancel_status.lock().await = retry_status;
        let req = AgentRequest::new("retryable 4xx cancel");
        let exec_id = req.execution_id.clone();
        let task = tokio::spawn({
            let adapter = Arc::clone(&adapter);
            let exec_id = exec_id.clone();
            async move { adapter.execute(req, ExecutionContext::new(exec_id)).await }
        });
        state.started.notified().await;

        let err = adapter.cancel(&exec_id).await.unwrap_err();
        assert!(
            matches!(err, AgentError::Transport(_)),
            "expected Transport for {retry_status}, got {err:?}"
        );
        assert_eq!(task.await.unwrap().unwrap_err(), AgentError::Cancelled);
    }
}

#[tokio::test]
async fn remote_cancel_retries_after_503_until_200_then_becomes_noop() {
    #[derive(Clone)]
    struct RetryState {
        started: Arc<Notify>,
        cancel_statuses: Arc<Mutex<Vec<StatusCode>>>,
        cancel_calls: Arc<Mutex<usize>>,
    }

    let state = RetryState {
        started: Arc::new(Notify::new()),
        cancel_statuses: Arc::new(Mutex::new(vec![
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::OK,
        ])),
        cancel_calls: Arc::new(Mutex::new(0)),
    };

    let app = Router::new()
        .route(
            "/run",
            post(|State(st): State<RetryState>| async move {
                st.started.notify_one();
                Sse::new(stream::pending::<Result<Event, Infallible>>())
            }),
        )
        .route(
            "/cancel",
            post(|State(st): State<RetryState>| async move {
                *st.cancel_calls.lock().await += 1;
                let mut statuses = st.cancel_statuses.lock().await;
                if statuses.is_empty() {
                    StatusCode::OK
                } else {
                    statuses.remove(0)
                }
            }),
        )
        .with_state(state.clone());

    let addr = spawn_router(app).await;

    let mut cfg = base_config(format!("http://{addr}/run"));
    cfg.cancel_path = Some("/cancel".to_owned());
    cfg.streaming = true;
    let adapter = Arc::new(HttpAdapter::new(cfg));

    // Case 1: Active execution cancelled, 503 on first POST /cancel, task finishes dropping,
    // second cancel retries POST /cancel -> 200 Ok, third cancel is a no-op.
    let req1 = AgentRequest::new("retry cancel 1");
    let id1 = req1.execution_id.clone();
    let task1 = tokio::spawn({
        let adapter = Arc::clone(&adapter);
        let id1 = id1.clone();
        async move { adapter.execute(req1, ExecutionContext::new(id1)).await }
    });
    state.started.notified().await;

    let err1 = adapter.cancel(&id1).await.unwrap_err();
    assert!(
        matches!(err1, AgentError::Transport(_)),
        "first cancel should fail with Transport on 503, got {err1:?}"
    );
    assert_eq!(task1.await.unwrap().unwrap_err(), AgentError::Cancelled);
    assert_eq!(*state.cancel_calls.lock().await, 1);

    adapter.cancel(&id1).await.unwrap();
    assert_eq!(*state.cancel_calls.lock().await, 2);

    adapter.cancel(&id1).await.unwrap();
    assert_eq!(*state.cancel_calls.lock().await, 2);

    // Case 2: Token cancelled first (pending_remote_cancels path), 503 then 200 then no-op.
    *state.cancel_statuses.lock().await = vec![StatusCode::SERVICE_UNAVAILABLE, StatusCode::OK];
    *state.cancel_calls.lock().await = 0;

    let caller_token = CancellationToken::new();
    let req2 = AgentRequest::new("retry cancel 2");
    let id2 = req2.execution_id.clone();
    let ctx2 = ExecutionContext::new(id2.clone()).with_cancel_token(caller_token.clone());
    let task2 = tokio::spawn({
        let adapter = Arc::clone(&adapter);
        async move { adapter.execute(req2, ctx2).await }
    });
    state.started.notified().await;

    caller_token.cancel();
    assert_eq!(task2.await.unwrap().unwrap_err(), AgentError::Cancelled);

    let err2 = adapter.cancel(&id2).await.unwrap_err();
    assert!(matches!(err2, AgentError::Transport(_)));
    assert_eq!(*state.cancel_calls.lock().await, 1);

    adapter.cancel(&id2).await.unwrap();
    assert_eq!(*state.cancel_calls.lock().await, 2);

    adapter.cancel(&id2).await.unwrap();
    assert_eq!(*state.cancel_calls.lock().await, 2);
}

#[tokio::test]
async fn sse_ignores_named_control_events_and_truncates_error_bodies() {
    let app = Router::new()
        .route(
            "/sse-named-control",
            post(|| async {
                let events = vec![
                    Ok::<Event, Infallible>(Event::default().event("ping").data("keepalive")),
                    Ok(Event::default().event("heartbeat").data(r#"{"seq":1}"#)),
                    Ok(Event::default().event("keepalive").data("alive")),
                    Ok(Event::default().data(r#"{"delta":"hello "}"#)),
                    Ok(Event::default().event("ping").data("keepalive")),
                    Ok(Event::default().data(r#"{"delta":"world"}"#)),
                    Ok(Event::default().data("[DONE]")),
                ];
                Sse::new(stream::iter(events))
            }),
        )
        .route(
            "/sse-long-error",
            post(|| async {
                let long_err = "e".repeat(512);
                let events = vec![Ok::<Event, Infallible>(
                    Event::default().event("error").data(long_err),
                )];
                Sse::new(stream::iter(events))
            }),
        )
        .route(
            "/sse-long-json-error",
            post(|| async {
                let long_err = "j".repeat(512);
                let payload = json!({ "error": { "message": long_err } }).to_string();
                let events = vec![Ok::<Event, Infallible>(Event::default().data(payload))];
                Sse::new(stream::iter(events))
            }),
        );

    let addr = spawn_router(app).await;

    let mut cfg = base_config(format!("http://{addr}/sse-named-control"));
    cfg.streaming = true;
    let adapter = HttpAdapter::new(cfg);

    let req = AgentRequest::new("named control");
    let exec_id = req.execution_id.clone();
    let (tx, mut rx) = mpsc::channel(16);
    let resp = adapter
        .execute(req, ExecutionContext::new(exec_id).with_event_tx(tx))
        .await
        .unwrap();
    assert_eq!(resp.output, "hello world");

    let mut chunks = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        if let AgentEvent::OutputChunk { chunk, .. } = ev {
            chunks.push(chunk);
        }
    }
    assert_eq!(chunks, vec!["hello ", "world"]);

    for path in ["/sse-long-error", "/sse-long-json-error"] {
        let mut err_cfg = base_config(format!("http://{addr}{path}"));
        err_cfg.streaming = true;
        let err_adapter = HttpAdapter::new(err_cfg);
        let err_req = AgentRequest::new("long error");
        let err = err_adapter
            .execute(err_req.clone(), ExecutionContext::new(err_req.execution_id))
            .await
            .unwrap_err();
        match err {
            AgentError::Adapter { message, retryable } => {
                assert!(retryable);
                assert!(
                    message.len() < 300 && message.ends_with("...[truncated]"),
                    "expected truncated error for {path}, got len={} msg={message}",
                    message.len()
                );
            }
            other => panic!("expected retryable Adapter error for {path}, got {other:?}"),
        }
    }
}
