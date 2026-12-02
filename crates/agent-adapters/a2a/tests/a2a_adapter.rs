use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_adapter_a2a::{
    A2aAdapter, A2aAdapterConfig, A2aPart, A2aTaskState, MAX_AGENT_CARD_BYTES,
    MAX_ERROR_BODY_BYTES, MAX_PENDING_REMOTE_CANCELS, MAX_RPC_RESPONSE_BYTES, MAX_SSE_EVENT_BYTES,
};
use agent_core::{
    AgentAdapter, AgentError, AgentEvent, AgentRequest, ExecutionContext, ExecutionId,
    FinishReason, OutputStream,
};
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{get, post};
use axum::Router;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
struct Recorded {
    method: String,
    headers: HeaderMap,
    body: Value,
}

type Handler = Arc<dyn Fn(&str, &Value, usize) -> Response + Send + Sync>;

#[derive(Clone)]
struct Mock {
    card: Arc<Mutex<Value>>,
    handler: Handler,
    log: Arc<Mutex<Vec<Recorded>>>,
}

impl Mock {
    fn records(&self) -> Vec<Recorded> {
        self.log.lock().unwrap().clone()
    }

    fn method_count(&self, method: &str) -> usize {
        self.records().iter().filter(|r| r.method == method).count()
    }
}

async fn card_handler(State(mock): State<Mock>, headers: HeaderMap) -> Response {
    mock.log.lock().unwrap().push(Recorded {
        method: "GET".into(),
        headers,
        body: Value::Null,
    });
    let card = mock.card.lock().unwrap().clone();
    Json(card).into_response()
}

async fn rpc_handler(State(mock): State<Mock>, headers: HeaderMap, body: Bytes) -> Response {
    let body: Value = serde_json::from_slice(&body).unwrap();
    let method = body["method"].as_str().unwrap_or_default().to_owned();
    let count = {
        let mut log = mock.log.lock().unwrap();
        log.push(Recorded {
            method: method.clone(),
            headers,
            body: body.clone(),
        });
        log.iter().filter(|r| r.method == method).count()
    };
    (mock.handler)(&method, &body, count)
}

async fn spawn(router: Router) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    addr
}

async fn spawn_mock<F>(handler: F) -> (Mock, String)
where
    F: Fn(&str, &Value, usize) -> Response + Send + Sync + 'static,
{
    let mock = Mock {
        card: Arc::new(Mutex::new(Value::Null)),
        handler: Arc::new(handler),
        log: Arc::new(Mutex::new(Vec::new())),
    };
    let router = Router::new()
        .route("/.well-known/agent.json", get(card_handler))
        .route("/", post(rpc_handler))
        .with_state(mock.clone());
    let addr = spawn(router).await;
    let base = format!("http://{addr}");
    *mock.card.lock().unwrap() = card_json(&base, false);
    (mock, base)
}

fn card_json(url: &str, streaming: bool) -> Value {
    json!({
        "name": "remote-agent",
        "description": "test agent",
        "url": url,
        "version": "1.0.0",
        "capabilities": {"streaming": streaming, "pushNotifications": false, "stateTransitionHistory": false},
        "skills": [
            {"id": "summarize", "name": "Summarize", "tags": ["summarize", "text"]},
            {"id": "translate", "name": "Translate", "tags": ["translate", "text"]}
        ],
        "defaultInputModes": ["text"],
        "defaultOutputModes": ["text"]
    })
}

fn rpc_result(req: &Value, result: Value) -> Response {
    Json(json!({"jsonrpc": "2.0", "id": req["id"], "result": result})).into_response()
}

fn task(req: &Value, state: &str, artifacts: Option<Value>, message: Option<&str>) -> Value {
    let id = req["params"]["id"].clone();
    let mut status = json!({"state": state});
    if let Some(text) = message {
        status["message"] = json!({"role": "agent", "parts": [{"type": "text", "text": text}]});
    }
    let mut t = json!({"id": id, "status": status});
    if let Some(a) = artifacts {
        t["artifacts"] = a;
    }
    t
}

fn sse(events: Vec<String>) -> Response {
    let body: String = events
        .into_iter()
        .map(|e| format!("data: {e}\n\n"))
        .collect();
    Response::builder()
        .header(header::CONTENT_TYPE, "text/event-stream")
        .body(Body::from(body))
        .unwrap()
}

fn cfg(base: &str) -> A2aAdapterConfig {
    A2aAdapterConfig::new("a2a-test", "a2a-test-agent", base)
}

fn request(id: &ExecutionId, prompt: &str) -> AgentRequest {
    let mut r = AgentRequest::new(prompt);
    r.execution_id = id.clone();
    r
}

async fn run(adapter: &A2aAdapter, prompt: &str) -> Result<agent_core::AgentResponse, AgentError> {
    let id = ExecutionId::new();
    adapter
        .execute(request(&id, prompt), ExecutionContext::new(id.clone()))
        .await
}

#[test]
fn task_state_uses_kebab_case_and_unknown_fallback() {
    for (raw, state) in [
        ("submitted", A2aTaskState::Submitted),
        ("working", A2aTaskState::Working),
        ("input-required", A2aTaskState::InputRequired),
        ("completed", A2aTaskState::Completed),
        ("canceled", A2aTaskState::Canceled),
        ("failed", A2aTaskState::Failed),
        ("unknown", A2aTaskState::Unknown),
    ] {
        let parsed: A2aTaskState = serde_json::from_value(json!(raw)).unwrap();
        assert_eq!(parsed, state);
        assert_eq!(serde_json::to_value(state).unwrap(), json!(raw));
    }
    let parsed: A2aTaskState = serde_json::from_value(json!("rejected-by-future-spec")).unwrap();
    assert_eq!(parsed, A2aTaskState::Unknown);

    let part: A2aPart = serde_json::from_value(json!({"type": "text", "text": "hi"})).unwrap();
    assert_eq!(part, A2aPart::Text { text: "hi".into() });
    let part: A2aPart = serde_json::from_value(json!({"type": "data", "data": {"k": 1}})).unwrap();
    assert_eq!(
        part,
        A2aPart::Data {
            data: json!({"k": 1})
        }
    );
}

#[tokio::test]
async fn discover_and_connect_reads_card_merges_tags_and_gates_streaming() {
    let (mock, base) = spawn_mock(|_, req, _| rpc_result(req, json!({}))).await;
    *mock.card.lock().unwrap() = card_json(&base, false);

    let mut c = cfg(&base);
    c.tags = vec!["remote".into(), "text".into()];
    c.streaming = true;
    c.headers
        .insert("Authorization".into(), "Bearer t0k".into());
    let adapter = A2aAdapter::discover_and_connect(c.clone()).await.unwrap();

    let caps = adapter.capabilities();
    assert!(!caps.supports_streaming, "card says streaming=false");
    assert_eq!(caps.tags, vec!["remote", "text", "summarize", "translate"]);
    let card = adapter.agent_card().expect("card cached");
    assert_eq!(card.name, "remote-agent");
    assert_eq!(card.skills.len(), 2);
    assert_eq!(card.default_input_modes, vec!["text"]);

    let card_req = &mock.records()[0];
    assert_eq!(card_req.method, "GET");
    assert_eq!(card_req.headers["authorization"], "Bearer t0k");

    *mock.card.lock().unwrap() = card_json(&base, true);
    let adapter = A2aAdapter::discover_and_connect(c).await.unwrap();
    assert!(adapter.capabilities().supports_streaming);
}

#[tokio::test]
async fn discovery_rejects_cross_origin_card_url_by_default() {
    let (mock, base) = spawn_mock(|_, req, _| rpc_result(req, json!({}))).await;
    *mock.card.lock().unwrap() = card_json("http://127.0.0.1:1/", false);
    let err = A2aAdapter::discover_and_connect(cfg(&base))
        .await
        .unwrap_err();
    assert!(matches!(err, AgentError::InvalidRequest(_)), "{err:?}");

    *mock.card.lock().unwrap() = card_json("ftp://127.0.0.1/", false);
    let mut c = cfg(&base);
    c.ssrf_policy.allow_cross_origin_card_url = true;
    let err = A2aAdapter::discover_and_connect(c).await.unwrap_err();
    assert!(matches!(err, AgentError::InvalidRequest(_)), "{err:?}");
}

#[tokio::test]
async fn cross_origin_card_url_strips_custom_headers_on_rpc_and_cancel() {
    let (rpc_mock, rpc_base) = spawn_mock(|method, req, _| match method {
        "tasks/send" | "tasks/get" => rpc_result(req, task(req, "working", None, None)),
        _ => rpc_result(req, task(req, "canceled", None, None)),
    })
    .await;
    let (card_mock, card_base) = spawn_mock(|_, req, _| rpc_result(req, json!({}))).await;
    *card_mock.card.lock().unwrap() = card_json(&format!("{rpc_base}/"), false);

    let mut c = cfg(&card_base);
    c.ssrf_policy.allow_cross_origin_card_url = true;
    c.max_polls = 1;
    c.poll_interval = Duration::from_millis(50);
    c.headers
        .insert("Authorization".into(), "Bearer secret".into());
    let adapter = A2aAdapter::discover_and_connect(c).await.unwrap();
    assert_eq!(
        card_mock.records()[0].headers["authorization"],
        "Bearer secret"
    );

    let err = run(&adapter, "hi").await.unwrap_err();
    assert!(matches!(err, AgentError::TimedOut(_)), "{err:?}");

    let records = rpc_mock.records();
    let methods: Vec<_> = records.iter().map(|r| r.method.as_str()).collect();
    assert_eq!(methods, vec!["tasks/send", "tasks/get", "tasks/cancel"]);
    for rec in &records {
        assert!(rec.headers.get("authorization").is_none(), "{}", rec.method);
    }
    assert!(records[0].headers.get("idempotency-key").is_some());
    assert!(records[2].headers.get("idempotency-key").is_some());
    assert_eq!(card_mock.method_count("tasks/send"), 0);
}

#[tokio::test]
async fn tasks_send_completed_uses_artifacts_then_message_fallback_and_sends_headers() {
    let (mock, base) = spawn_mock(|_, req, _| {
        let prompt = req["params"]["message"]["parts"][0]["text"].as_str().unwrap();
        if prompt == "artifacts" {
            rpc_result(
                req,
                task(
                    req,
                    "completed",
                    Some(json!([
                        {"name": "a", "parts": [{"type": "text", "text": "Hello, "}, {"type": "data", "data": {}}]},
                        {"name": "b", "parts": [{"type": "text", "text": "world"}]}
                    ])),
                    Some("ignored"),
                ),
            )
        } else {
            rpc_result(req, task(req, "completed", None, Some("from message")))
        }
    })
    .await;

    let mut c = cfg(&base);
    c.headers.insert("X-Api-Key".into(), "k".into());
    let adapter = A2aAdapter::try_new(c).unwrap();

    let id = ExecutionId::from("exec-1");
    let mut req = request(&id, "artifacts");
    req.idempotency_key = Some("idem-1".into());
    let resp = adapter
        .execute(req, ExecutionContext::new(id.clone()))
        .await
        .unwrap();
    assert_eq!(resp.output, "Hello, world");
    assert_eq!(resp.finish_reason, FinishReason::Completed);
    assert_eq!(resp.execution_id, id);

    let resp = run(&adapter, "message").await.unwrap();
    assert_eq!(resp.output, "from message");

    let rec = &mock.records()[0];
    assert_eq!(rec.method, "tasks/send");
    assert_eq!(rec.body["jsonrpc"], "2.0");
    assert_eq!(rec.body["params"]["id"], "exec-1");
    assert_eq!(rec.body["params"]["message"]["role"], "user");
    assert_eq!(rec.headers["idempotency-key"], "idem-1");
    assert_eq!(rec.headers["x-api-key"], "k");
}

#[tokio::test]
async fn tasks_send_maps_terminal_states_and_jsonrpc_errors() {
    let (_mock, base) = spawn_mock(|_, req, _| {
        let prompt = req["params"]["message"]["parts"][0]["text"]
            .as_str()
            .unwrap();
        match prompt {
            "canceled" => rpc_result(req, task(req, "canceled", None, None)),
            "failed" => rpc_result(req, task(req, "failed", None, Some("model exploded"))),
            "input" => rpc_result(req, task(req, "input-required", None, Some("need more"))),
            "unknown" => rpc_result(req, task(req, "mystery", None, None)),
            "working" => rpc_result(req, task(req, "working", None, None)),
            "submitted" => rpc_result(req, task(req, "submitted", None, None)),
            "rpc-error" => Json(json!({
                "jsonrpc": "2.0", "id": req["id"],
                "error": {"code": -32602, "message": "bad params"}
            }))
            .into_response(),
            _ => (StatusCode::SERVICE_UNAVAILABLE, "x".repeat(10_000)).into_response(),
        }
    })
    .await;
    let adapter = A2aAdapter::try_new(cfg(&base)).unwrap();

    assert_eq!(run(&adapter, "canceled").await, Err(AgentError::Cancelled));
    for (prompt, needle) in [
        ("failed", "model exploded"),
        ("input", "need more"),
        ("unknown", "unknown"),
        ("rpc-error", "bad params"),
    ] {
        match run(&adapter, prompt).await {
            Err(AgentError::Adapter { message, retryable }) => {
                assert!(!retryable, "{prompt}");
                assert!(message.contains(needle), "{prompt}: {message}");
            }
            other => panic!("{prompt}: {other:?}"),
        }
    }
    for prompt in ["working", "submitted"] {
        assert!(
            matches!(
                run(&adapter, prompt).await,
                Err(AgentError::Adapter {
                    retryable: true,
                    ..
                })
            ),
            "{prompt} with max_polls == 0 must be retryable"
        );
    }
    match run(&adapter, "http-503").await {
        Err(AgentError::Adapter { message, retryable }) => {
            assert!(retryable);
            assert!(message.contains("503"), "{message}");
            assert!(
                message.len() < MAX_ERROR_BODY_BYTES + 64,
                "{}",
                message.len()
            );
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn tasks_get_polls_working_until_completed() {
    let (mock, base) = spawn_mock(|method, req, count| match method {
        "tasks/send" => rpc_result(req, task(req, "submitted", None, None)),
        "tasks/get" if count < 2 => rpc_result(req, task(req, "working", None, None)),
        "tasks/get" => rpc_result(
            req,
            task(
                req,
                "completed",
                Some(json!([{"parts": [{"type": "text", "text": "polled"}]}])),
                None,
            ),
        ),
        _ => panic!("unexpected {method}"),
    })
    .await;
    let mut c = cfg(&base);
    c.max_polls = 5;
    c.poll_interval = Duration::from_millis(50);
    let adapter = A2aAdapter::try_new(c).unwrap();

    let resp = run(&adapter, "poll").await.unwrap();
    assert_eq!(resp.output, "polled");
    assert_eq!(mock.method_count("tasks/get"), 2);
    assert_eq!(mock.method_count("tasks/cancel"), 0);
    let get = mock
        .records()
        .into_iter()
        .find(|r| r.method == "tasks/get")
        .unwrap();
    assert_eq!(
        get.body["params"]["id"],
        mock.records()[0].body["params"]["id"]
    );
}

#[tokio::test]
async fn max_polls_exhaustion_sends_tasks_cancel_and_times_out() {
    let (mock, base) = spawn_mock(|method, req, _| match method {
        "tasks/cancel" => rpc_result(req, task(req, "canceled", None, None)),
        _ => rpc_result(req, task(req, "working", None, None)),
    })
    .await;
    let mut c = cfg(&base);
    c.max_polls = 2;
    c.poll_interval = Duration::from_millis(50);
    let adapter = A2aAdapter::try_new(c).unwrap();

    let id = ExecutionId::from("poll-timeout");
    let err = adapter
        .execute(request(&id, "slow"), ExecutionContext::new(id.clone()))
        .await
        .unwrap_err();
    assert!(
        matches!(err, AgentError::TimedOut(d) if d >= Duration::from_millis(100)),
        "{err:?}"
    );
    assert_eq!(mock.method_count("tasks/get"), 2);
    assert_eq!(mock.method_count("tasks/cancel"), 1);
    let cancel = mock
        .records()
        .into_iter()
        .find(|r| r.method == "tasks/cancel")
        .unwrap();
    assert_eq!(cancel.body["params"]["id"], "poll-timeout");
    assert!(cancel.headers.get("idempotency-key").is_some());

    adapter.cancel(&id).await.unwrap();
    assert_eq!(mock.method_count("tasks/cancel"), 1, "no duplicate cancel");
}

#[tokio::test]
async fn early_cancel_before_execute_skips_tasks_send_once() {
    let (mock, base) =
        spawn_mock(|_, req, _| rpc_result(req, task(req, "completed", None, Some("ran")))).await;
    let adapter = A2aAdapter::try_new(cfg(&base)).unwrap();
    let id = ExecutionId::from("early");

    adapter.cancel(&id).await.unwrap();
    let err = adapter
        .execute(request(&id, "x"), ExecutionContext::new(id.clone()))
        .await
        .unwrap_err();
    assert_eq!(err, AgentError::Cancelled);
    assert!(mock.records().is_empty(), "no RPC may be issued");

    let resp = adapter
        .execute(request(&id, "x"), ExecutionContext::new(id.clone()))
        .await
        .unwrap();
    assert_eq!(resp.output, "ran");
}

#[tokio::test]
async fn cancel_during_active_execution_cancels_locally_and_remotely() {
    let (mock, base) = spawn_mock(|method, req, _| match method {
        "tasks/cancel" => rpc_result(req, task(req, "canceled", None, None)),
        _ => rpc_result(req, task(req, "working", None, None)),
    })
    .await;
    let mut c = cfg(&base);
    c.max_polls = 100;
    c.poll_interval = Duration::from_millis(50);
    c.headers
        .insert("Authorization".into(), "Bearer same-origin".into());
    let adapter = Arc::new(A2aAdapter::try_new(c).unwrap());
    let id = ExecutionId::from("active-cancel");

    let task_handle = {
        let adapter = Arc::clone(&adapter);
        let id = id.clone();
        tokio::spawn(async move {
            adapter
                .execute(request(&id, "x"), ExecutionContext::new(id.clone()))
                .await
        })
    };
    while mock.method_count("tasks/get") == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    adapter.cancel(&id).await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(2), task_handle)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result, Err(AgentError::Cancelled));

    let cancels: Vec<_> = mock
        .records()
        .into_iter()
        .filter(|r| r.method == "tasks/cancel")
        .collect();
    assert_eq!(cancels.len(), 1);
    assert_eq!(cancels[0].body["params"]["id"], "active-cancel");
    assert_eq!(cancels[0].headers["authorization"], "Bearer same-origin");
    let send_key = mock.records()[0].headers["idempotency-key"].clone();
    assert_ne!(cancels[0].headers["idempotency-key"], send_key);

    adapter.cancel(&id).await.unwrap();
    let err = adapter
        .execute(request(&id, "x"), ExecutionContext::new(id.clone()))
        .await;
    assert_eq!(
        err,
        Err(AgentError::Cancelled),
        "second cancel became an early marker"
    );
}

#[tokio::test]
async fn token_cancellation_then_adapter_cancel_reaches_remote_without_poisoning_reexecution() {
    let (mock, base) = spawn_mock(|method, req, count| match method {
        "tasks/cancel" => rpc_result(req, task(req, "canceled", None, None)),
        "tasks/send" if count > 1 => rpc_result(req, task(req, "completed", None, Some("ok"))),
        _ => rpc_result(req, task(req, "working", None, None)),
    })
    .await;
    let mut c = cfg(&base);
    c.max_polls = 100;
    c.poll_interval = Duration::from_millis(50);
    let adapter = Arc::new(A2aAdapter::try_new(c).unwrap());
    let id = ExecutionId::from("token-cancel");
    let token = CancellationToken::new();

    let handle = {
        let adapter = Arc::clone(&adapter);
        let id = id.clone();
        let token = token.clone();
        tokio::spawn(async move {
            adapter
                .execute(
                    request(&id, "x"),
                    ExecutionContext::new(id.clone()).with_cancel_token(token),
                )
                .await
        })
    };
    while mock.method_count("tasks/send") == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    token.cancel();
    assert_eq!(handle.await.unwrap(), Err(AgentError::Cancelled));
    assert_eq!(mock.method_count("tasks/cancel"), 0);

    adapter.cancel(&id).await.unwrap();
    assert_eq!(mock.method_count("tasks/cancel"), 1);

    let resp = adapter
        .execute(request(&id, "x"), ExecutionContext::new(id.clone()))
        .await
        .unwrap();
    assert_eq!(resp.output, "ok");
}

#[tokio::test]
async fn streaming_forwards_output_chunks_without_lifecycle_events() {
    let (mock, base) = spawn_mock(|_, req, _| {
        let id = req["params"]["id"].clone();
        let rid = req["id"].clone();
        let ev = |result: Value| json!({"jsonrpc": "2.0", "id": rid, "result": result}).to_string();
        sse(vec![
            ev(json!({"id": id, "status": {"state": "working"}, "final": false})),
            ev(json!({"id": id, "artifact": {"parts": [{"type": "text", "text": "Hel"}], "index": 0}})),
            ev(json!({"id": id, "artifact": {"parts": [{"type": "text", "text": "lo"}], "index": 0, "lastChunk": true}})),
            ev(json!({"id": id, "status": {"state": "completed"}, "final": true})),
        ])
    })
    .await;
    let mut c = cfg(&base);
    c.streaming = true;
    let adapter = A2aAdapter::try_new(c).unwrap();
    let (tx, mut rx) = mpsc::channel(16);
    let id = ExecutionId::from("stream-1");

    let resp = adapter
        .execute(
            request(&id, "go"),
            ExecutionContext::new(id.clone()).with_event_tx(tx),
        )
        .await
        .unwrap();
    assert_eq!(resp.output, "Hello");
    assert_eq!(resp.finish_reason, FinishReason::Completed);

    let mut events = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        events.push(ev);
    }
    assert_eq!(
        events,
        vec![
            AgentEvent::OutputChunk {
                execution_id: id.clone(),
                stream: OutputStream::Assistant,
                chunk: "Hel".into()
            },
            AgentEvent::OutputChunk {
                execution_id: id.clone(),
                stream: OutputStream::Assistant,
                chunk: "lo".into()
            },
        ]
    );

    let rec = &mock.records()[0];
    assert_eq!(rec.method, "tasks/sendSubscribe");
    assert_eq!(rec.headers["accept"], "text/event-stream");
    assert!(rec.headers.get("idempotency-key").is_some());
}

#[tokio::test]
async fn streaming_maps_failed_state_and_truncated_stream() {
    let (_mock, base) = spawn_mock(|_, req, _| {
        let id = req["params"]["id"].clone();
        let prompt = req["params"]["message"]["parts"][0]["text"].as_str().unwrap();
        let ev = |result: Value| json!({"jsonrpc": "2.0", "id": 1, "result": result}).to_string();
        match prompt {
            "fail" => sse(vec![ev(json!({
                "id": id,
                "status": {"state": "failed", "message": {"role": "agent", "parts": [{"type": "text", "text": "boom"}]}},
                "final": true
            }))]),
            "cancel" => sse(vec![ev(json!({"id": id, "status": {"state": "canceled"}, "final": true}))]),
            _ => sse(vec![ev(json!({"id": id, "status": {"state": "working"}, "final": false}))]),
        }
    })
    .await;
    let mut c = cfg(&base);
    c.streaming = true;
    let adapter = A2aAdapter::try_new(c).unwrap();

    match run(&adapter, "fail").await {
        Err(AgentError::Adapter { message, retryable }) => {
            assert!(!retryable);
            assert!(message.contains("boom"), "{message}");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(run(&adapter, "cancel").await, Err(AgentError::Cancelled));
    assert!(matches!(
        run(&adapter, "truncated").await,
        Err(AgentError::Transport(_))
    ));
}

#[tokio::test]
async fn oversized_sse_event_fails_closed() {
    let (_mock, base) = spawn_mock(|_, _, _| {
        let huge = "x".repeat(MAX_SSE_EVENT_BYTES + 1);
        let chunks = huge
            .into_bytes()
            .chunks(64 * 1024)
            .map(|c| Ok::<_, std::io::Error>(Bytes::copy_from_slice(c)))
            .collect::<Vec<_>>();
        let stream =
            futures::stream::iter(std::iter::once(Ok(Bytes::from_static(b"data: "))).chain(chunks));
        Response::builder()
            .header(header::CONTENT_TYPE, "text/event-stream")
            .body(Body::from_stream(stream))
            .unwrap()
    })
    .await;
    let mut c = cfg(&base);
    c.streaming = true;
    let adapter = A2aAdapter::try_new(c).unwrap();
    match run(&adapter, "big").await {
        Err(AgentError::Adapter { retryable, message }) => {
            assert!(!retryable);
            assert!(message.contains("SSE"), "{message}");
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn request_timeout_applies_to_unary_rpc_but_not_sse_stream() {
    let (_mock, base) = spawn_mock(|_, req, _| {
        let id = req["params"]["id"].clone();
        let prompt = req["params"]["message"]["parts"][0]["text"]
            .as_str()
            .unwrap()
            .to_owned();
        let rid = req["id"].clone();
        let stream = async_stream(move |tx| async move {
            if prompt == "slow-unary" {
                tokio::time::sleep(Duration::from_millis(600)).await;
                let _ = tx.send(Bytes::from("{}")).await;
                return;
            }
            for (i, piece) in ["a", "b", "c"].iter().enumerate() {
                tokio::time::sleep(Duration::from_millis(150)).await;
                let ev = json!({"jsonrpc": "2.0", "id": rid, "result": {
                    "id": id, "artifact": {"parts": [{"type": "text", "text": piece}], "index": i}
                }});
                let _ = tx.send(Bytes::from(format!("data: {ev}\n\n"))).await;
            }
            let ev = json!({"jsonrpc": "2.0", "id": rid, "result": {
                "id": id, "status": {"state": "completed"}, "final": true
            }});
            let _ = tx.send(Bytes::from(format!("data: {ev}\n\n"))).await;
        });
        Response::builder()
            .header(header::CONTENT_TYPE, "text/event-stream")
            .body(Body::from_stream(stream))
            .unwrap()
    })
    .await;

    let mut c = cfg(&base);
    c.request_timeout = Some(Duration::from_millis(200));
    c.streaming = true;
    let streaming = A2aAdapter::try_new(c.clone()).unwrap();
    let resp = run(&streaming, "stream").await.unwrap();
    assert_eq!(resp.output, "abc");

    c.streaming = false;
    let unary = A2aAdapter::try_new(c).unwrap();
    let err = run(&unary, "slow-unary").await.unwrap_err();
    assert_eq!(err, AgentError::TimedOut(Duration::from_millis(200)));
}

fn async_stream<F, Fut>(f: F) -> impl futures::Stream<Item = Result<Bytes, std::io::Error>>
where
    F: FnOnce(mpsc::Sender<Bytes>) -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let (tx, rx) = mpsc::channel(8);
    tokio::spawn(f(tx));
    futures::stream::unfold(
        rx,
        |mut rx| async move { rx.recv().await.map(|b| (Ok(b), rx)) },
    )
}

#[tokio::test]
async fn agent_card_and_rpc_responses_are_size_bounded() {
    let (mock, base) = spawn_mock(|_, _, _| {
        let chunk = Bytes::from(vec![b' '; 64 * 1024]);
        let n = MAX_RPC_RESPONSE_BYTES / chunk.len() + 2;
        let stream =
            futures::stream::iter((0..n).map(move |_| Ok::<_, std::io::Error>(chunk.clone())));
        Response::builder()
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from_stream(stream))
            .unwrap()
    })
    .await;
    let mut card = card_json(&base, false);
    card["description"] = json!("d".repeat(MAX_AGENT_CARD_BYTES));
    *mock.card.lock().unwrap() = card;

    let err = A2aAdapter::discover_and_connect(cfg(&base))
        .await
        .unwrap_err();
    match err {
        AgentError::Adapter { message, retryable } => {
            assert!(!retryable);
            assert!(message.contains("exceeded"), "{message}");
        }
        other => panic!("{other:?}"),
    }

    let adapter = A2aAdapter::try_new(cfg(&base)).unwrap();
    match run(&adapter, "big").await {
        Err(AgentError::Adapter { message, retryable }) => {
            assert!(!retryable);
            assert!(message.contains("exceeded"), "{message}");
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn redirects_are_not_followed() {
    let hits = Arc::new(Mutex::new(0usize));
    let target_hits = Arc::clone(&hits);
    let router = Router::new()
        .route(
            "/.well-known/agent.json",
            get(|| async {
                (StatusCode::FOUND, [(header::LOCATION, "/elsewhere")]).into_response()
            }),
        )
        .route(
            "/",
            post(|| async {
                (
                    StatusCode::TEMPORARY_REDIRECT,
                    [(header::LOCATION, "/elsewhere")],
                )
                    .into_response()
            }),
        )
        .route(
            "/elsewhere",
            get(move || {
                let hits = Arc::clone(&target_hits);
                async move {
                    *hits.lock().unwrap() += 1;
                    "{}"
                }
            }),
        );
    let base = format!("http://{}", spawn(router).await);

    assert!(A2aAdapter::discover_and_connect(cfg(&base)).await.is_err());
    let adapter = A2aAdapter::try_new(cfg(&base)).unwrap();
    match run(&adapter, "x").await {
        Err(AgentError::Adapter { message, .. }) => assert!(message.contains("307"), "{message}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(*hits.lock().unwrap(), 0);
}

struct FixedResolver(SocketAddr);

impl Resolve for FixedResolver {
    fn resolve(&self, _name: Name) -> Resolving {
        let addr = self.0;
        Box::pin(async move { Ok(Box::new(std::iter::once(addr)) as Addrs) })
    }
}

#[tokio::test]
async fn dns_rebinding_to_loopback_is_blocked_at_connect_time() {
    let (mock, base) =
        spawn_mock(|_, req, _| rpc_result(req, task(req, "completed", None, Some("reached"))))
            .await;
    let addr = SocketAddr::from_str(base.trim_start_matches("http://")).unwrap();
    let hostname_url = format!("http://rebind.example:{}", addr.port());

    let mut open = cfg(&hostname_url);
    open.ssrf_policy.block_private_ips = false;
    let control = A2aAdapter::with_dns_resolver(open, Arc::new(FixedResolver(addr))).unwrap();
    assert_eq!(run(&control, "x").await.unwrap().output, "reached");
    assert_eq!(mock.method_count("tasks/send"), 1);

    let mut guarded = cfg(&hostname_url);
    guarded.ssrf_policy.block_private_ips = true;
    let adapter = A2aAdapter::with_dns_resolver(guarded, Arc::new(FixedResolver(addr))).unwrap();
    let err = run(&adapter, "x").await.unwrap_err();
    assert!(matches!(err, AgentError::InvalidRequest(_)), "{err:?}");
    assert_eq!(adapter.pending_cancel_counts().0, 0);
    assert_eq!(
        mock.method_count("tasks/send"),
        1,
        "blocked request must not reach server"
    );
}

async fn run_batch(adapter: &Arc<A2aAdapter>, prefix: &str, total: usize) {
    for chunk in (0..total).collect::<Vec<_>>().chunks(32) {
        let handles: Vec<_> = chunk
            .iter()
            .map(|i| {
                let adapter = Arc::clone(adapter);
                let id = ExecutionId::from(format!("{prefix}-{i}"));
                tokio::spawn(async move {
                    adapter
                        .execute(request(&id, "x"), ExecutionContext::new(id.clone()))
                        .await
                })
            })
            .collect();
        for handle in handles {
            assert!(handle.await.unwrap().is_err());
        }
    }
}

#[tokio::test]
async fn connect_failures_never_record_pending_remote_cancels() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let adapter = Arc::new(A2aAdapter::try_new(cfg(&format!("http://{addr}"))).unwrap());

    run_batch(&adapter, "refused", 64).await;

    assert_eq!(adapter.pending_cancel_counts(), (0, 0, 0));
}

#[tokio::test]
async fn timeouts_and_poll_exhaustion_keep_cancel_bookkeeping_bounded() {
    let (_mock, base) = spawn_mock(|method, req, _| match method {
        "tasks/send" if req["params"]["id"].as_str().unwrap().starts_with("slow") => {
            Response::builder()
                .body(Body::from_stream(async_stream(|tx| async move {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    let _ = tx.send(Bytes::from("{}")).await;
                })))
                .unwrap()
        }
        _ => rpc_result(req, task(req, "working", None, None)),
    })
    .await;
    let total = MAX_PENDING_REMOTE_CANCELS + 40;

    let mut c = cfg(&base);
    c.request_timeout = Some(Duration::from_millis(20));
    let timing_out = Arc::new(A2aAdapter::try_new(c).unwrap());
    run_batch(&timing_out, "slow", total).await;
    let (pending, internal, _) = timing_out.pending_cancel_counts();
    assert_eq!(pending, MAX_PENDING_REMOTE_CANCELS);
    assert_eq!(internal, 0);

    let mut c = cfg(&base);
    c.max_polls = 1;
    c.poll_interval = Duration::from_millis(50);
    let exhausting = Arc::new(A2aAdapter::try_new(c).unwrap());
    run_batch(&exhausting, "poll", total).await;
    let (pending, internal, _) = exhausting.pending_cancel_counts();
    assert_eq!(pending, 0);
    assert_eq!(internal, MAX_PENDING_REMOTE_CANCELS);

    for i in 0..total {
        exhausting
            .cancel(&ExecutionId::from(format!("never-run-{i}")))
            .await
            .unwrap();
    }
    assert_eq!(
        exhausting.pending_cancel_counts().2,
        MAX_PENDING_REMOTE_CANCELS
    );
}

#[tokio::test]
async fn followed_redirects_are_revalidated_against_ssrf_policy() {
    let hits = Arc::new(Mutex::new(0usize));
    let target_hits = Arc::clone(&hits);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Router::new()
        .route(
            "/",
            post(move || async move {
                (
                    StatusCode::TEMPORARY_REDIRECT,
                    [(header::LOCATION, format!("http://user:pw@{addr}/elsewhere"))],
                )
                    .into_response()
            }),
        )
        .route(
            "/elsewhere",
            post(move || {
                let hits = Arc::clone(&target_hits);
                async move {
                    *hits.lock().unwrap() += 1;
                    "{}"
                }
            }),
        );
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let mut c = cfg(&format!("http://{addr}"));
    c.ssrf_policy.allow_redirects = true;
    let adapter = A2aAdapter::try_new(c).unwrap();
    let err = run(&adapter, "x").await.unwrap_err();
    assert!(matches!(err, AgentError::InvalidRequest(_)), "{err:?}");
    assert_eq!(*hits.lock().unwrap(), 0);
}

#[tokio::test]
async fn post_200_body_reset_on_unary_send_keeps_remote_cancel() {
    let (mock, base) = spawn_mock(|method, req, _| match method {
        "tasks/send" => {
            let stream = futures::stream::unfold(0u8, |step| async move {
                match step {
                    0 => Some((Ok(Bytes::from_static(b"{\"jsonrpc\":\"2.0\",")), 1)),
                    1 => {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        Some((Err(std::io::Error::other("reset")), 2))
                    }
                    _ => None,
                }
            });
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from_stream(stream))
                .unwrap()
        }
        _ => rpc_result(req, task(req, "canceled", None, None)),
    })
    .await;
    let adapter = A2aAdapter::try_new(cfg(&base)).unwrap();
    let id = ExecutionId::new();

    let err = adapter
        .execute(request(&id, "reset"), ExecutionContext::new(id.clone()))
        .await
        .unwrap_err();
    assert!(matches!(err, AgentError::Transport(_)), "{err:?}");

    adapter.cancel(&id).await.unwrap();
    assert_eq!(mock.method_count("tasks/send"), 1);
    assert_eq!(mock.method_count("tasks/cancel"), 1);
}
