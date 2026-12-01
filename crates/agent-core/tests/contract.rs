use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use agent_core::mock::{MockAgentAdapter, MockCancelMode};
use agent_core::{
    AgentAdapter, AgentCapabilities, AgentError, AgentEvent, AgentId, AgentRequest, AgentResponse,
    CancelLevel, ExecutionContext, ExecutionId, FinishReason, OutputStream, ReconcileContext,
    ReconcileOutcome, ReconcileReason, Reconciler, RecordedToolCall, TokenUsage,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[test]
fn execution_id_and_agent_id_basics_and_serde() {
    let mut ids = HashSet::new();
    for _ in 0..16 {
        let id = ExecutionId::new();
        assert!(!id.as_str().is_empty());
        assert_eq!(id.to_string(), id.as_str());
        assert!(ids.insert(id));
    }

    let exec_from_str = ExecutionId::from("exec-123");
    let exec_from_string = ExecutionId::from(String::from("exec-123"));
    assert_eq!(exec_from_str, exec_from_string);
    assert_eq!(exec_from_str.as_str(), "exec-123");
    assert_eq!(format!("{exec_from_str}"), "exec-123");

    let exec_json = serde_json::to_string(&exec_from_str).unwrap();
    let exec_roundtrip: ExecutionId = serde_json::from_str(&exec_json).unwrap();
    assert_eq!(exec_roundtrip, exec_from_str);

    let agent_new = AgentId::new("claude-code");
    let agent_from_str = AgentId::from("claude-code");
    let agent_from_string = AgentId::from(String::from("claude-code"));
    assert_eq!(agent_new, agent_from_str);
    assert_eq!(agent_new, agent_from_string);
    assert_eq!(agent_new.as_str(), "claude-code");
    assert_eq!(format!("{agent_new}"), "claude-code");

    let agent_json = serde_json::to_string(&agent_new).unwrap();
    let agent_roundtrip: AgentId = serde_json::from_str(&agent_json).unwrap();
    assert_eq!(agent_roundtrip, agent_new);
}

#[test]
fn request_response_capabilities_events_and_reconcile_types() {
    let req = AgentRequest::new("hello world");
    assert!(!req.execution_id.as_str().is_empty());
    assert_eq!(req.prompt, "hello world");
    assert_eq!(req.idempotency_key, None);
    assert_eq!(req.system_prompt, None);
    assert!(req.metadata.is_empty());

    let req_json = serde_json::to_string(&req).unwrap();
    let req_roundtrip: AgentRequest = serde_json::from_str(&req_json).unwrap();
    assert_eq!(req_roundtrip, req);

    let raw_response = r#"{
        "execution_id": "exec-1",
        "output": "done",
        "finish_reason": "Completed",
        "usage": { "input_tokens": 10, "output_tokens": 20 }
    }"#;
    let parsed_response: AgentResponse = serde_json::from_str(raw_response).unwrap();
    assert_eq!(parsed_response.execution_id, ExecutionId::from("exec-1"));
    assert_eq!(parsed_response.output, "done");
    assert_eq!(parsed_response.finish_reason, FinishReason::Completed);
    assert_eq!(
        parsed_response.usage,
        Some(TokenUsage {
            input_tokens: 10,
            output_tokens: 20
        })
    );
    assert!(parsed_response.tool_calls.is_empty());
    assert!(parsed_response.metadata.is_empty());

    let resp_with_tools = AgentResponse {
        execution_id: ExecutionId::from("exec-2"),
        output: "ok".into(),
        finish_reason: FinishReason::Completed,
        usage: Some(TokenUsage::default()),
        tool_calls: vec![RecordedToolCall {
            name: "read_file".into(),
            arguments: serde_json::json!({ "path": "Cargo.toml" }),
        }],
        metadata: BTreeMap::from([(String::from("trace"), serde_json::json!("abc"))]),
    };
    let resp_json = serde_json::to_string(&resp_with_tools).unwrap();
    let resp_roundtrip: AgentResponse = serde_json::from_str(&resp_json).unwrap();
    assert_eq!(resp_roundtrip, resp_with_tools);

    let caps = AgentCapabilities {
        agent_id: AgentId::new("http-agent"),
        name: "HTTP Agent".into(),
        supports_streaming: true,
        supports_cancellation: true,
        confirms_remote_cancel: false,
        supports_tools: false,
        tags: vec!["remote".into()],
        max_concurrency: Some(4),
    };
    let caps_json = serde_json::to_string(&caps).unwrap();
    let caps_roundtrip: AgentCapabilities = serde_json::from_str(&caps_json).unwrap();
    assert_eq!(caps_roundtrip, caps);
    assert!(!caps_roundtrip.confirms_remote_cancel);

    let reasons = vec![
        ReconcileReason::TimedOut,
        ReconcileReason::ForceTerminated,
        ReconcileReason::CancelFailed("503".into()),
        ReconcileReason::Shutdown,
        ReconcileReason::Orphaned,
    ];
    for reason in &reasons {
        let ctx = ReconcileContext {
            execution_id: ExecutionId::from("exec-r"),
            agent_id: AgentId::new("a1"),
            idempotency_key: Some("idem-1".into()),
            metadata: BTreeMap::from([(String::from("k"), serde_json::json!(42))]),
            reason: reason.clone(),
        };
        let json = serde_json::to_string(&ctx).unwrap();
        let rt: ReconcileContext = serde_json::from_str(&json).unwrap();
        assert_eq!(rt, ctx);
    }

    let events = vec![
        AgentEvent::Started {
            execution_id: ExecutionId::from("e1"),
            agent_id: AgentId::new("a1"),
        },
        AgentEvent::OutputChunk {
            execution_id: ExecutionId::from("e1"),
            stream: OutputStream::Assistant,
            chunk: "hi".into(),
        },
        AgentEvent::ToolCall {
            execution_id: ExecutionId::from("e1"),
            name: "search".into(),
            arguments: serde_json::json!({"q": "rust"}),
        },
        AgentEvent::Cancelling {
            execution_id: ExecutionId::from("e1"),
            level: CancelLevel::GracePeriod,
            reason: "user request".into(),
        },
        AgentEvent::Reconciled {
            execution_id: ExecutionId::from("e1"),
            reason: ReconcileReason::ForceTerminated,
            outcome: ReconcileOutcome::ConfirmedStopped,
        },
        AgentEvent::Completed {
            execution_id: ExecutionId::from("e1"),
            finish_reason: FinishReason::Completed,
        },
        AgentEvent::Failed {
            execution_id: ExecutionId::from("e1"),
            error: AgentError::Adapter {
                message: "rate limited".into(),
                retryable: true,
            },
        },
    ];
    for ev in events {
        let json = serde_json::to_string(&ev).unwrap();
        let rt: AgentEvent = serde_json::from_str(&json).unwrap();
        assert_eq!(rt, ev);
    }
}

#[test]
fn agent_error_serde_display_and_retryability() {
    let cases = vec![
        (
            AgentError::TimedOut(Duration::from_secs(30)),
            true,
            "execution timed out after 30s",
        ),
        (
            AgentError::Transport("connection reset".into()),
            true,
            "transport error: connection reset",
        ),
        (
            AgentError::Adapter {
                message: "429".into(),
                retryable: true,
            },
            true,
            "adapter error (retryable=true): 429",
        ),
        (
            AgentError::Adapter {
                message: "400".into(),
                retryable: false,
            },
            false,
            "adapter error (retryable=false): 400",
        ),
        (AgentError::Cancelled, false, "execution cancelled"),
        (
            AgentError::NotFound("exec-9".into()),
            false,
            "not found: exec-9",
        ),
        (
            AgentError::InvalidRequest("bad field".into()),
            false,
            "invalid request: bad field",
        ),
        (
            AgentError::Process("exit 1".into()),
            false,
            "process error: exit 1",
        ),
        (
            AgentError::Internal("panic".into()),
            false,
            "internal error: panic",
        ),
    ];

    for (err, expected_retryable, expected_display) in cases {
        assert_eq!(
            err.is_retryable(),
            expected_retryable,
            "retryability mismatch for {err:?}"
        );
        assert_eq!(err.to_string(), expected_display);
        let json = serde_json::to_string(&err).unwrap();
        let rt: AgentError = serde_json::from_str(&json).unwrap();
        assert_eq!(rt, err);
    }
}

#[tokio::test]
async fn execution_context_emit_handles_some_none_and_dropped_rx() {
    let exec_id = ExecutionId::new();
    let event = AgentEvent::Started {
        execution_id: exec_id.clone(),
        agent_id: AgentId::new("a1"),
    };

    let ctx_none = ExecutionContext::new(exec_id.clone()).with_timeout(Duration::from_secs(5));
    assert_eq!(ctx_none.timeout, Some(Duration::from_secs(5)));
    assert!(!ctx_none.cancel_token.is_cancelled());
    ctx_none.emit(event.clone()).await;

    let (tx, mut rx) = mpsc::channel(4);
    let ctx_some = ExecutionContext::new(exec_id.clone()).with_event_tx(tx);
    ctx_some.emit(event.clone()).await;
    assert_eq!(rx.recv().await, Some(event.clone()));

    drop(rx);
    ctx_some.emit(event).await;
}

#[tokio::test]
async fn mock_adapter_capability_flags() {
    let adapter = MockAgentAdapter::new("flags")
        .with_supports_streaming(false)
        .with_supports_cancellation(false)
        .with_confirms_remote_cancel(false)
        .with_supports_tools(true)
        .with_tags(["fast", "test"])
        .with_max_concurrency(Some(3));

    let caps = adapter.capabilities();
    assert!(!caps.supports_streaming);
    assert!(!caps.supports_cancellation);
    assert!(!caps.confirms_remote_cancel);
    assert!(caps.supports_tools);
    assert_eq!(caps.tags, vec!["fast", "test"]);
    assert_eq!(caps.max_concurrency, Some(3));
}

#[tokio::test]
async fn mock_adapter_streams_chunks_tool_calls_and_usage() {
    let adapter = MockAgentAdapter::new("mock-1")
        .with_name("Mock One")
        .with_chunks(["hello ", "world"])
        .with_delay(Duration::from_millis(5))
        .with_usage(TokenUsage {
            input_tokens: 12,
            output_tokens: 34,
        })
        .with_tool_calls(vec![RecordedToolCall {
            name: "lookup".into(),
            arguments: serde_json::json!({"id": 7}),
        }]);

    let caps = adapter.capabilities();
    assert_eq!(caps.agent_id, AgentId::new("mock-1"));
    assert_eq!(caps.name, "Mock One");
    assert!(caps.supports_streaming);
    assert!(caps.supports_cancellation);
    assert!(caps.confirms_remote_cancel);
    assert!(caps.supports_tools);

    let req = AgentRequest::new("run");
    let exec_id = req.execution_id.clone();
    let (tx, mut rx) = mpsc::channel(16);
    let ctx = ExecutionContext::new(exec_id.clone()).with_event_tx(tx);

    let resp = adapter.execute(req.clone(), ctx).await.unwrap();
    assert_eq!(resp.execution_id, exec_id);
    assert_eq!(resp.output, "hello world");
    assert_eq!(resp.finish_reason, FinishReason::Completed);
    assert_eq!(
        resp.usage,
        Some(TokenUsage {
            input_tokens: 12,
            output_tokens: 34,
        })
    );
    assert_eq!(resp.tool_calls.len(), 1);
    assert_eq!(resp.tool_calls[0].name, "lookup");

    let mut events = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        events.push(ev);
    }
    assert_eq!(
        events,
        vec![
            AgentEvent::OutputChunk {
                execution_id: exec_id.clone(),
                stream: OutputStream::Assistant,
                chunk: "hello ".into(),
            },
            AgentEvent::OutputChunk {
                execution_id: exec_id.clone(),
                stream: OutputStream::Assistant,
                chunk: "world".into(),
            },
            AgentEvent::ToolCall {
                execution_id: exec_id,
                name: "lookup".into(),
                arguments: serde_json::json!({"id": 7}),
            },
        ]
    );

    assert_eq!(adapter.recorded_requests(), vec![req]);
    assert_eq!(adapter.active_count(), 0);
}

#[tokio::test]
async fn mock_adapter_dynamic_response_fn() {
    let adapter =
        MockAgentAdapter::new("dyn").with_response_fn(|req| format!("echo: {}", req.prompt));
    let req = AgentRequest::new("ping");
    let ctx = ExecutionContext::new(req.execution_id.clone());
    let resp = adapter.execute(req, ctx).await.unwrap();
    assert_eq!(resp.output, "echo: ping");
}

#[tokio::test]
async fn mock_adapter_cooperative_cancel_via_token_and_adapter_cancel() {
    let adapter = Arc::new(
        MockAgentAdapter::new("coop-1")
            .with_chunks(["a", "b", "c"])
            .with_delay(Duration::from_millis(50)),
    );
    let req = AgentRequest::new("slow");
    let token = CancellationToken::new();
    let ctx = ExecutionContext::new(req.execution_id.clone()).with_cancel_token(token.clone());

    let adapter_clone = Arc::clone(&adapter);
    let handle = tokio::spawn(async move { adapter_clone.execute(req, ctx).await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    token.cancel();
    let res = handle.await.unwrap();
    assert_eq!(res, Err(AgentError::Cancelled));
    assert_eq!(adapter.active_count(), 0);

    let req2 = AgentRequest::new("slow-2");
    let exec_id2 = req2.execution_id.clone();
    let caller_token = CancellationToken::new();
    let ctx2 = ExecutionContext::new(exec_id2.clone()).with_cancel_token(caller_token.clone());

    let adapter_clone2 = Arc::clone(&adapter);
    let handle2 = tokio::spawn(async move { adapter_clone2.execute(req2, ctx2).await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(adapter.cancel(&exec_id2).await, Ok(()));
    let res2 = handle2.await.unwrap();
    assert_eq!(res2, Err(AgentError::Cancelled));
    assert!(!caller_token.is_cancelled());
    assert_eq!(adapter.recorded_cancels(), vec![exec_id2]);
    assert_eq!(adapter.active_count(), 0);
}

#[tokio::test]
async fn mock_adapter_ignore_cancel_and_raii_drop_cleanup() {
    let adapter = Arc::new(
        MockAgentAdapter::new("stubborn")
            .with_cancel_mode(MockCancelMode::IgnoreCancel)
            .with_delay(Duration::from_secs(10))
            .with_output("finished"),
    );
    let req = AgentRequest::new("hang");
    let exec_id = req.execution_id.clone();
    let token = CancellationToken::new();
    let ctx = ExecutionContext::new(exec_id.clone()).with_cancel_token(token.clone());

    let adapter_clone = Arc::clone(&adapter);
    let handle = tokio::spawn(async move { adapter_clone.execute(req, ctx).await });

    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(adapter.active_count(), 1);
    token.cancel();
    assert_eq!(adapter.cancel(&exec_id).await, Ok(()));
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(!handle.is_finished(), "IgnoreCancel should keep running");

    // Simulate Supervisor Level 3 task abort to verify RAII Drop guard cleans up active map.
    handle.abort();
    let _ = handle.await;
    assert_eq!(adapter.active_count(), 0);

    let adapter_fast = MockAgentAdapter::new("stubborn").with_output("ok");
    let req_reuse = AgentRequest {
        execution_id: exec_id.clone(),
        ..AgentRequest::new("retry")
    };
    let res = adapter_fast
        .execute(req_reuse, ExecutionContext::new(exec_id))
        .await;
    assert!(res.is_ok());
}

#[tokio::test]
async fn mock_adapter_rejects_duplicate_active_execution_id_and_idempotent_unknown_cancel() {
    let adapter = Arc::new(
        MockAgentAdapter::new("dup-check")
            .with_delay(Duration::from_millis(100))
            .with_output("done"),
    );

    let unknown = ExecutionId::from("never-seen");
    assert_eq!(adapter.cancel(&unknown).await, Ok(()));
    assert_eq!(adapter.recorded_cancels(), vec![unknown]);

    let exec_id = ExecutionId::from("shared-exec");
    let req1 = AgentRequest {
        execution_id: exec_id.clone(),
        ..AgentRequest::new("first")
    };
    let req2 = AgentRequest {
        execution_id: exec_id.clone(),
        ..AgentRequest::new("second")
    };
    let ctx1 = ExecutionContext::new(exec_id.clone());
    let ctx2 = ExecutionContext::new(exec_id.clone());

    let adapter_clone = Arc::clone(&adapter);
    let h1 = tokio::spawn(async move { adapter_clone.execute(req1, ctx1).await });
    tokio::time::sleep(Duration::from_millis(15)).await;

    let dup_res = adapter.execute(req2, ctx2).await;
    assert!(matches!(dup_res, Err(AgentError::InvalidRequest(_))));

    let first_res = h1.await.unwrap();
    assert!(first_res.is_ok());
    assert_eq!(adapter.active_count(), 0);

    assert_eq!(adapter.cancel(&exec_id).await, Ok(()));
}

#[tokio::test]
async fn mock_adapter_error_injection() {
    let injected = AgentError::Adapter {
        message: "upstream 503".into(),
        retryable: true,
    };
    let adapter = MockAgentAdapter::new("err-mock").with_error(injected.clone());
    let req = AgentRequest::new("boom");
    let ctx = ExecutionContext::new(req.execution_id.clone());

    let res = adapter.execute(req.clone(), ctx).await;
    assert_eq!(res, Err(injected));
    assert_eq!(adapter.recorded_requests(), vec![req]);
    assert_eq!(adapter.active_count(), 0);
}

#[tokio::test]
async fn reconciler_trait_is_object_safe_and_async() {
    struct StubReconciler;

    #[async_trait::async_trait]
    impl Reconciler for StubReconciler {
        async fn reconcile(&self, ctx: ReconcileContext) -> Result<ReconcileOutcome, AgentError> {
            Ok(ReconcileOutcome::Compensated(format!(
                "compensated {}",
                ctx.execution_id
            )))
        }
    }

    let reconciler: Arc<dyn Reconciler> = Arc::new(StubReconciler);
    let outcome = reconciler
        .reconcile(ReconcileContext {
            execution_id: ExecutionId::from("exec-rec"),
            agent_id: AgentId::new("a1"),
            idempotency_key: None,
            metadata: BTreeMap::new(),
            reason: ReconcileReason::Orphaned,
        })
        .await
        .unwrap();
    assert_eq!(
        outcome,
        ReconcileOutcome::Compensated("compensated exec-rec".into())
    );
}
