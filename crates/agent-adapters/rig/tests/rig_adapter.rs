use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use agent_adapter_rig::{RigAdapter, RigAdapterConfig};
use agent_core::{
    AgentAdapter, AgentError, AgentEvent, AgentId, AgentRequest, ExecutionContext, ExecutionId,
    FinishReason, OutputStream, RecordedToolCall, TokenUsage,
};
use futures::stream::{self, Stream, StreamExt};
use rig_core::completion::{AssistantContent, CompletionResponse, Usage};
use rig_core::driver::{Exchange, Model, Opened, Opening, Transport};
use rig_core::message::{Message, Origin, ToolCall, ToolFunction, ToolName};
use rig_core::test_utils::{
    mock_final_with_total_tokens, MockCompletionModel, MockError, MockFrame, MockScript,
    MockStreamEvent, MockTurn, MOCK_API, MOCK_PROVIDER,
};
use rig_core::wire::Mode;
use rig_core::{ProviderError, ProviderResponseError};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

struct DropTrackedStream<S> {
    inner: S,
    dropped: Arc<AtomicBool>,
}

impl<S: Stream + Unpin> Stream for DropTrackedStream<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

impl<S> Drop for DropTrackedStream<S> {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

#[derive(Clone)]
struct GatedTransport {
    started: CancellationToken,
    release: CancellationToken,
    polled_after_release: Arc<AtomicBool>,
    stream_dropped: Arc<AtomicBool>,
}

impl GatedTransport {
    fn new() -> Self {
        Self {
            started: CancellationToken::new(),
            release: CancellationToken::new(),
            polled_after_release: Arc::new(AtomicBool::new(false)),
            stream_dropped: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl Transport<MockScript> for GatedTransport {
    fn send(
        &self,
        _request: rig_core::completion::CompletionRequest,
        exchange: Exchange,
    ) -> Opening<MockFrame> {
        let started = self.started.clone();
        let release = self.release.clone();
        let polled_after_release = Arc::clone(&self.polled_after_release);
        let stream_dropped = Arc::clone(&self.stream_dropped);

        match exchange.mode {
            Mode::Unary => Opening::new(async move {
                started.cancel();
                release.cancelled().await;
                let response = CompletionResponse::new(
                    vec![AssistantContent::text("released unary")],
                    Usage::new().input_tokens(3).output_tokens(2),
                    Origin::new(MOCK_API, MOCK_PROVIDER, "mock-model"),
                    serde_json::json!({}),
                );
                Ok(
                    Opened::new(stream::iter([Ok(MockFrame::Response(Box::new(response)))]))
                        .with_document(serde_json::json!({})),
                )
            }),
            Mode::Streaming => {
                let first = stream::once(async move {
                    started.cancel();
                    Ok(MockFrame::Event(MockStreamEvent::text("partial ")))
                });
                let gated_tail = stream::once(async move {
                    release.cancelled().await;
                    polled_after_release.store(true, Ordering::SeqCst);
                    Ok(MockFrame::Event(MockStreamEvent::FinalResponse(
                        mock_final_with_total_tokens(1),
                    )))
                });
                let tracked = DropTrackedStream {
                    inner: Box::pin(first.chain(gated_tail)),
                    dropped: stream_dropped,
                };
                Opening::ready(Opened::new(tracked))
            }
        }
    }
}

#[derive(Clone)]
struct FailingTransport(ProviderError);

impl Transport<MockScript> for FailingTransport {
    fn send(
        &self,
        _request: rig_core::completion::CompletionRequest,
        _exchange: Exchange,
    ) -> Opening<MockFrame> {
        Opening::failed(self.0.clone())
    }
}

fn base_config(streaming: bool) -> RigAdapterConfig {
    RigAdapterConfig {
        agent_id: AgentId::new("rig-test"),
        name: "Rig Test Agent".to_owned(),
        default_preamble: None,
        streaming,
        supports_tools: false,
        tags: Vec::new(),
    }
}

#[test]
fn config_and_capabilities_reflect_flags_and_confirm_remote_cancel() {
    let default_cfg = RigAdapterConfig::new("rig-default", "Default Rig");
    assert_eq!(default_cfg.agent_id, AgentId::new("rig-default"));
    assert_eq!(default_cfg.name, "Default Rig");
    assert_eq!(default_cfg.default_preamble, None);
    assert!(!default_cfg.streaming);
    assert!(!default_cfg.supports_tools);
    assert!(default_cfg.tags.is_empty());

    let config = RigAdapterConfig {
        agent_id: AgentId::new("rig-1"),
        name: "Rig Agent".to_owned(),
        default_preamble: Some("Be concise.".to_owned()),
        streaming: true,
        supports_tools: true,
        tags: vec!["llm".to_owned(), "rig".to_owned()],
    };

    let adapter = RigAdapter::new(config.clone(), MockCompletionModel::text("ok"));
    assert_eq!(adapter.config(), &config);
    assert!(!format!("{adapter:?}").is_empty());

    let caps = adapter.capabilities();
    assert_eq!(caps.agent_id, AgentId::new("rig-1"));
    assert_eq!(caps.name, "Rig Agent");
    assert!(caps.supports_streaming);
    assert!(caps.supports_cancellation);
    assert!(caps.confirms_remote_cancel);
    assert!(caps.supports_tools);
    assert_eq!(caps.tags, vec!["llm".to_owned(), "rig".to_owned()]);
    assert_eq!(caps.max_concurrency, None);
}

#[tokio::test]
async fn non_streaming_preamble_selection_text_tool_calls_and_usage() {
    let tool_call = ToolCall::from_wire(
        "call-1",
        ToolFunction::new(
            ToolName::new("lookup").expect("non-empty tool name"),
            serde_json::json!({"key": "value"}),
        ),
    );
    let turn1 = MockTurn::from_contents([
        AssistantContent::text("Hello "),
        AssistantContent::ToolCall(tool_call),
        AssistantContent::text("world"),
    ])
    .with_usage(Usage::new().input_tokens(12).output_tokens(5));
    let turn2 = MockTurn::text("override reply");
    let turn3 = MockTurn::text("no preamble reply");

    let model = MockCompletionModel::from_turns([turn1, turn2, turn3]);

    let mut cfg = base_config(false);
    cfg.default_preamble = Some("default sys".to_owned());
    cfg.supports_tools = true;
    let adapter = RigAdapter::new(cfg, model.clone());

    let (tx, mut rx) = mpsc::channel(16);
    let req1 = AgentRequest::new("prompt one");
    let ctx1 = ExecutionContext::new(req1.execution_id.clone()).with_event_tx(tx);
    let resp1 = adapter
        .execute(req1, ctx1.clone())
        .await
        .expect("execute 1");

    assert_eq!(resp1.execution_id, ctx1.execution_id);
    assert_eq!(resp1.output, "Hello world");
    assert_eq!(resp1.finish_reason, FinishReason::Completed);
    assert_eq!(
        resp1.usage,
        Some(TokenUsage {
            input_tokens: 12,
            output_tokens: 5,
        })
    );
    assert_eq!(
        resp1.tool_calls,
        vec![RecordedToolCall {
            name: "lookup".to_owned(),
            arguments: serde_json::json!({"key": "value"}),
        }]
    );

    let mut events = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        events.push(ev);
    }
    assert_eq!(
        events,
        vec![AgentEvent::ToolCall {
            execution_id: ctx1.execution_id.clone(),
            name: "lookup".to_owned(),
            arguments: serde_json::json!({"key": "value"}),
        }]
    );

    let mut req2 = AgentRequest::new("prompt two");
    req2.system_prompt = Some("override sys".to_owned());
    let ctx2 = ExecutionContext::new(req2.execution_id.clone());
    let resp2 = adapter.execute(req2, ctx2).await.expect("execute 2");
    assert_eq!(
        resp2.usage,
        Some(TokenUsage {
            input_tokens: 0,
            output_tokens: 0,
        })
    );

    let adapter_no_default = RigAdapter::new(base_config(false), model.clone());
    let req3 = AgentRequest::new("prompt three");
    let ctx3 = ExecutionContext::new(req3.execution_id.clone());
    adapter_no_default
        .execute(req3, ctx3)
        .await
        .expect("execute 3");

    let recorded = model.requests();
    assert_eq!(recorded.len(), 3);
    assert_eq!(
        recorded[0]
            .chat_history
            .iter()
            .map(|m| m.as_ref().clone())
            .collect::<Vec<_>>(),
        vec![Message::system("default sys"), Message::user("prompt one")]
    );
    assert_eq!(
        recorded[1]
            .chat_history
            .iter()
            .map(|m| m.as_ref().clone())
            .collect::<Vec<_>>(),
        vec![Message::system("override sys"), Message::user("prompt two")]
    );
    assert_eq!(
        recorded[2]
            .chat_history
            .iter()
            .map(|m| m.as_ref().clone())
            .collect::<Vec<_>>(),
        vec![Message::user("prompt three")]
    );
}

#[tokio::test]
async fn streaming_emits_chunks_tool_calls_ignores_unknown_and_folds_finish() {
    let model = MockCompletionModel::from_stream_turns([vec![
        MockStreamEvent::text("hello "),
        MockStreamEvent::unknown(serde_json::json!({"vendor_meta": 42})),
        MockStreamEvent::tool_call("call-2", "search", serde_json::json!({"q": "rig"})),
        MockStreamEvent::text("done"),
        MockStreamEvent::final_response(Usage::new().input_tokens(20).output_tokens(9)),
    ]]);

    let mut cfg = base_config(true);
    cfg.supports_tools = true;
    let adapter = RigAdapter::new(cfg, model);

    let (tx, mut rx) = mpsc::channel(16);
    let req = AgentRequest::new("stream prompt");
    let ctx = ExecutionContext::new(req.execution_id.clone()).with_event_tx(tx);
    let resp = adapter
        .execute(req, ctx.clone())
        .await
        .expect("streaming ok");

    assert_eq!(resp.execution_id, ctx.execution_id);
    assert_eq!(resp.output, "hello done");
    assert_eq!(resp.finish_reason, FinishReason::Completed);
    assert_eq!(
        resp.usage,
        Some(TokenUsage {
            input_tokens: 20,
            output_tokens: 9,
        })
    );
    assert_eq!(
        resp.tool_calls,
        vec![RecordedToolCall {
            name: "search".to_owned(),
            arguments: serde_json::json!({"q": "rig"}),
        }]
    );

    let mut events = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        events.push(ev);
    }
    assert_eq!(
        events,
        vec![
            AgentEvent::OutputChunk {
                execution_id: ctx.execution_id.clone(),
                stream: OutputStream::Assistant,
                chunk: "hello ".to_owned(),
            },
            AgentEvent::ToolCall {
                execution_id: ctx.execution_id.clone(),
                name: "search".to_owned(),
                arguments: serde_json::json!({"q": "rig"}),
            },
            AgentEvent::OutputChunk {
                execution_id: ctx.execution_id.clone(),
                stream: OutputStream::Assistant,
                chunk: "done".to_owned(),
            },
        ]
    );
}

#[tokio::test]
async fn cancel_via_ctx_token_drops_stream_without_calling_finish() {
    let transport = GatedTransport::new();
    let model = Model::new(MockScript::default(), transport.clone());
    let adapter = Arc::new(RigAdapter::new(base_config(true), model));

    let req = AgentRequest::new("hang stream");
    let caller_token = CancellationToken::new();
    let ctx =
        ExecutionContext::new(req.execution_id.clone()).with_cancel_token(caller_token.clone());

    let adapter_task = Arc::clone(&adapter);
    let handle = tokio::spawn(async move { adapter_task.execute(req, ctx).await });

    tokio::time::timeout(Duration::from_secs(2), transport.started.cancelled())
        .await
        .expect("stream started");

    caller_token.cancel();

    let res = tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("execute returned promptly")
        .expect("join ok");
    assert_eq!(res, Err(AgentError::Cancelled));
    assert!(transport.stream_dropped.load(Ordering::SeqCst));
    assert!(!transport.polled_after_release.load(Ordering::SeqCst));

    transport.release.cancel();
}

#[tokio::test]
async fn cancel_via_adapter_isolates_caller_token_and_is_idempotent() {
    let transport = GatedTransport::new();
    let model = Model::new(MockScript::default(), transport.clone());
    let adapter = Arc::new(RigAdapter::new(base_config(true), model));

    let req = AgentRequest::new("hang stream");
    let exec_id = req.execution_id.clone();
    let caller_token = CancellationToken::new();
    let ctx = ExecutionContext::new(exec_id.clone()).with_cancel_token(caller_token.clone());

    let adapter_task = Arc::clone(&adapter);
    let handle = tokio::spawn(async move { adapter_task.execute(req, ctx).await });

    tokio::time::timeout(Duration::from_secs(2), transport.started.cancelled())
        .await
        .expect("stream started");

    adapter.cancel(&exec_id).await.expect("adapter cancel ok");

    let res = tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("execute returned promptly")
        .expect("join ok");
    assert_eq!(res, Err(AgentError::Cancelled));
    assert!(!caller_token.is_cancelled());
    assert!(transport.stream_dropped.load(Ordering::SeqCst));
    assert!(!transport.polled_after_release.load(Ordering::SeqCst));

    adapter
        .cancel(&exec_id)
        .await
        .expect("repeat cancel on finished id is ok");
    adapter
        .cancel(&ExecutionId::from("never-seen"))
        .await
        .expect("cancel on unknown id is ok");

    transport.release.cancel();
}

#[tokio::test]
async fn cancel_non_streaming_via_adapter_isolates_caller_token() {
    let transport = GatedTransport::new();
    let model = Model::new(MockScript::default(), transport.clone());
    let adapter = Arc::new(RigAdapter::new(base_config(false), model));

    let req = AgentRequest::new("hang unary");
    let exec_id = req.execution_id.clone();
    let caller_token = CancellationToken::new();
    let ctx = ExecutionContext::new(exec_id.clone()).with_cancel_token(caller_token.clone());

    let adapter_task = Arc::clone(&adapter);
    let handle = tokio::spawn(async move { adapter_task.execute(req, ctx).await });

    tokio::time::timeout(Duration::from_secs(2), transport.started.cancelled())
        .await
        .expect("unary started");

    adapter.cancel(&exec_id).await.expect("adapter cancel ok");

    let res = tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("execute returned promptly")
        .expect("join ok");
    assert_eq!(res, Err(AgentError::Cancelled));
    assert!(!caller_token.is_cancelled());

    transport.release.cancel();
}

#[tokio::test]
async fn duplicate_active_execution_id_rejected_and_abort_frees_entry() {
    let transport = GatedTransport::new();
    let model = Model::new(MockScript::default(), transport.clone());
    let adapter = Arc::new(RigAdapter::new(base_config(false), model));

    let exec_id = ExecutionId::from("exec-dup-1");
    let req1 = AgentRequest::new("first");
    let ctx1 = ExecutionContext::new(exec_id.clone());

    let adapter_task = Arc::clone(&adapter);
    let handle = tokio::spawn(async move { adapter_task.execute(req1, ctx1).await });

    tokio::time::timeout(Duration::from_secs(2), transport.started.cancelled())
        .await
        .expect("first execution started");
    assert_eq!(adapter.active_count(), 1);

    let dup_err = adapter
        .execute(
            AgentRequest::new("duplicate"),
            ExecutionContext::new(exec_id.clone()),
        )
        .await
        .expect_err("duplicate active execution_id must be rejected");
    assert!(matches!(dup_err, AgentError::InvalidRequest(_)));

    handle.abort();
    let join_err = handle.await.expect_err("aborted task returns JoinError");
    assert!(join_err.is_cancelled());
    assert_eq!(adapter.active_count(), 0);

    transport.release.cancel();

    let reused_resp = adapter
        .execute(
            AgentRequest::new("reused after abort"),
            ExecutionContext::new(exec_id.clone()),
        )
        .await
        .expect("execution_id freed by RAII drop guard on abort");
    assert_eq!(reused_resp.execution_id, exec_id);
    assert_eq!(reused_resp.output, "released unary");
    assert_eq!(adapter.active_count(), 0);
}

#[tokio::test]
async fn maps_provider_errors_to_invalid_request_and_adapter_errors() {
    let unary_model = MockCompletionModel::from_turns([
        MockTurn::request_error("bad prompt"),
        MockTurn::error("model failure"),
    ]);
    let unary_adapter = RigAdapter::new(base_config(false), unary_model);

    let err1 = unary_adapter
        .execute(
            AgentRequest::new("p1"),
            ExecutionContext::new(ExecutionId::new()),
        )
        .await
        .expect_err("request error");
    assert!(matches!(err1, AgentError::InvalidRequest(_)));
    assert!(!err1.is_retryable());

    let err2 = unary_adapter
        .execute(
            AgentRequest::new("p2"),
            ExecutionContext::new(ExecutionId::new()),
        )
        .await
        .expect_err("provider error");
    assert!(matches!(
        err2,
        AgentError::Adapter {
            retryable: false,
            ..
        }
    ));
    assert!(!err2.is_retryable());

    let retryable_unary_model = Model::new(
        MockScript::default(),
        FailingTransport(ProviderError::ProviderResponse(
            ProviderResponseError::without_status("rate limited").with_transient(Some(true)),
        )),
    );
    let retryable_unary_adapter = RigAdapter::new(base_config(false), retryable_unary_model);
    let err3 = retryable_unary_adapter
        .execute(
            AgentRequest::new("p3"),
            ExecutionContext::new(ExecutionId::new()),
        )
        .await
        .expect_err("retryable unary provider response error");
    assert!(matches!(
        err3,
        AgentError::Adapter {
            retryable: true,
            ..
        }
    ));
    assert!(err3.is_retryable());

    let stream_model = MockCompletionModel::from_stream_turns([
        vec![MockStreamEvent::Error(MockError::request("bad stream req"))],
        vec![MockStreamEvent::Error(MockError::Stalled(
            Duration::from_secs(5),
        ))],
        vec![MockStreamEvent::Error(MockError::ProviderResponse(
            ProviderResponseError::without_status("overloaded").with_transient(Some(true)),
        ))],
    ]);
    let stream_adapter = RigAdapter::new(base_config(true), stream_model);

    let s_err1 = stream_adapter
        .execute(
            AgentRequest::new("s1"),
            ExecutionContext::new(ExecutionId::new()),
        )
        .await
        .expect_err("stream request error");
    assert!(matches!(s_err1, AgentError::InvalidRequest(_)));

    let s_err2 = stream_adapter
        .execute(
            AgentRequest::new("s2"),
            ExecutionContext::new(ExecutionId::new()),
        )
        .await
        .expect_err("stream stalled error");
    assert!(matches!(
        s_err2,
        AgentError::Adapter {
            retryable: true,
            ..
        }
    ));
    assert!(s_err2.is_retryable());

    let s_err3 = stream_adapter
        .execute(
            AgentRequest::new("s3"),
            ExecutionContext::new(ExecutionId::new()),
        )
        .await
        .expect_err("stream transient provider response error");
    assert!(matches!(
        s_err3,
        AgentError::Adapter {
            retryable: true,
            ..
        }
    ));
    assert!(s_err3.is_retryable());
}

#[tokio::test]
async fn pre_cancelled_token_returns_cancelled_without_calling_model() {
    let model = MockCompletionModel::from_turns([]);
    let adapter = RigAdapter::new(base_config(false), model.clone());

    let cancelled = CancellationToken::new();
    cancelled.cancel();
    let req = AgentRequest::new("never sent");
    let ctx = ExecutionContext::new(req.execution_id.clone()).with_cancel_token(cancelled);

    let err = adapter
        .execute(req, ctx)
        .await
        .expect_err("pre-cancelled execution");
    assert_eq!(err, AgentError::Cancelled);
    assert_eq!(model.request_count(), 0);
    assert_eq!(adapter.active_count(), 0);
}

#[tokio::test]
async fn truncated_stream_maps_to_retryable_adapter_error() {
    let model = MockCompletionModel::from_stream_turns([vec![MockStreamEvent::text("partial")]]);
    let adapter = RigAdapter::new(base_config(true), model);

    let err = adapter
        .execute(
            AgentRequest::new("truncated"),
            ExecutionContext::new(ExecutionId::new()),
        )
        .await
        .expect_err("truncated stream must fail");
    assert!(matches!(
        err,
        AgentError::Adapter {
            retryable: true,
            ..
        }
    ));
    assert!(err.is_retryable());
}
