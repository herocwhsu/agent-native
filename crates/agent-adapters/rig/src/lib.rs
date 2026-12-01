use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use agent_core::{
    AgentAdapter, AgentCapabilities, AgentError, AgentEvent, AgentId, AgentRequest, AgentResponse,
    ExecutionContext, ExecutionId, FinishReason, OutputStream, RecordedToolCall, TokenUsage,
};
use futures::StreamExt;
use rig_core::completion::{AssistantContent, CompletionRequest, CompletionResponse};
use rig_core::operation::Completion;
use rig_core::streaming::{Item, StreamEvent};
use rig_core::{DynModel, ProviderError};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RigAdapterConfig {
    pub agent_id: AgentId,
    pub name: String,
    pub default_preamble: Option<String>,
    pub streaming: bool,
    pub supports_tools: bool,
    pub tags: Vec<String>,
}

impl RigAdapterConfig {
    pub fn new(agent_id: impl Into<AgentId>, name: impl Into<String>) -> Self {
        Self {
            agent_id: agent_id.into(),
            name: name.into(),
            default_preamble: None,
            streaming: false,
            supports_tools: false,
            tags: Vec::new(),
        }
    }
}

struct ActiveExecutionGuard {
    active: Arc<Mutex<HashMap<ExecutionId, CancellationToken>>>,
    execution_id: ExecutionId,
}

impl Drop for ActiveExecutionGuard {
    fn drop(&mut self) {
        let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        active.remove(&self.execution_id);
    }
}

pub struct RigAdapter {
    config: RigAdapterConfig,
    model: DynModel<Completion>,
    active: Arc<Mutex<HashMap<ExecutionId, CancellationToken>>>,
}

impl fmt::Debug for RigAdapter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RigAdapter")
            .field("config", &self.config)
            .field("model", &self.model)
            .finish_non_exhaustive()
    }
}

impl RigAdapter {
    pub fn new(config: RigAdapterConfig, model: impl Into<DynModel<Completion>>) -> Self {
        Self {
            config,
            model: model.into(),
            active: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn config(&self) -> &RigAdapterConfig {
        &self.config
    }

    pub fn active_count(&self) -> usize {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    fn build_completion_request(&self, request: AgentRequest) -> CompletionRequest {
        let mut req = CompletionRequest::new(request.prompt);
        if let Some(sys) = request
            .system_prompt
            .as_deref()
            .or(self.config.default_preamble.as_deref())
        {
            req = req.preamble(sys);
        }
        req
    }
}

#[async_trait::async_trait]
impl AgentAdapter for RigAdapter {
    fn capabilities(&self) -> AgentCapabilities {
        AgentCapabilities {
            agent_id: self.config.agent_id.clone(),
            name: self.config.name.clone(),
            supports_streaming: self.config.streaming,
            supports_cancellation: true,
            confirms_remote_cancel: true,
            supports_tools: self.config.supports_tools,
            tags: self.config.tags.clone(),
            max_concurrency: None,
        }
    }

    async fn execute(
        &self,
        request: AgentRequest,
        ctx: ExecutionContext,
    ) -> Result<AgentResponse, AgentError> {
        let child_token = ctx.cancel_token.child_token();
        {
            let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
            if active.contains_key(&ctx.execution_id) {
                return Err(AgentError::InvalidRequest(
                    "duplicate active execution_id".into(),
                ));
            }
            active.insert(ctx.execution_id.clone(), child_token.clone());
        }
        let _guard = ActiveExecutionGuard {
            active: Arc::clone(&self.active),
            execution_id: ctx.execution_id.clone(),
        };

        if child_token.is_cancelled() {
            return Err(AgentError::Cancelled);
        }

        let req = self.build_completion_request(request);

        if !self.config.streaming {
            let call_fut = self.model.call(req);
            let completion = tokio::select! {
                biased;
                _ = child_token.cancelled() => return Err(AgentError::Cancelled),
                res = call_fut => res.map_err(map_provider_error)?,
            };

            let response = response_from_completion(ctx.execution_id.clone(), completion);
            for tc in &response.tool_calls {
                ctx.emit(AgentEvent::ToolCall {
                    execution_id: ctx.execution_id.clone(),
                    name: tc.name.clone(),
                    arguments: tc.arguments.clone(),
                })
                .await;
            }
            return Ok(response);
        }

        let mut stream = self.model.stream(req).map_err(map_provider_error)?;
        loop {
            let next_item = tokio::select! {
                biased;
                _ = child_token.cancelled() => {
                    drop(stream);
                    return Err(AgentError::Cancelled);
                }
                item = stream.next() => item,
            };

            match next_item {
                Some(Ok(Item::Event(StreamEvent::Text { text, .. }))) => {
                    ctx.emit(AgentEvent::OutputChunk {
                        execution_id: ctx.execution_id.clone(),
                        stream: OutputStream::Assistant,
                        chunk: text,
                    })
                    .await;
                }
                Some(Ok(Item::Event(StreamEvent::End {
                    content: AssistantContent::ToolCall(tc),
                    ..
                }))) => {
                    ctx.emit(AgentEvent::ToolCall {
                        execution_id: ctx.execution_id.clone(),
                        name: tc.function.name.to_string(),
                        arguments: tc.function.arguments_value(),
                    })
                    .await;
                }
                Some(Ok(Item::Event(_) | Item::Unknown(_))) => {}
                Some(Err(err)) => {
                    drop(stream);
                    return Err(map_provider_error(err));
                }
                None => break,
            }
        }

        if child_token.is_cancelled() {
            drop(stream);
            return Err(AgentError::Cancelled);
        }

        // Only fold the response after natural EOF; cancelled streams are dropped above.
        let completion = stream.finish().await.map_err(map_provider_error)?;
        Ok(response_from_completion(ctx.execution_id, completion))
    }

    async fn cancel(&self, execution_id: &ExecutionId) -> Result<(), AgentError> {
        let token = {
            let active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
            active.get(execution_id).cloned()
        };
        if let Some(token) = token {
            token.cancel();
        }
        Ok(())
    }
}

fn response_from_completion(
    execution_id: ExecutionId,
    completion: CompletionResponse,
) -> AgentResponse {
    let mut output = String::new();
    let mut tool_calls = Vec::new();
    for content in completion.choice {
        match content {
            AssistantContent::Text(text) => output.push_str(&text.text),
            AssistantContent::ToolCall(tc) => {
                tool_calls.push(RecordedToolCall {
                    name: tc.function.name.to_string(),
                    arguments: tc.function.arguments_value(),
                });
            }
            _ => {}
        }
    }

    let usage = Some(TokenUsage {
        input_tokens: completion.usage.input_tokens.unwrap_or(0),
        output_tokens: completion.usage.output_tokens.unwrap_or(0),
    });

    AgentResponse {
        execution_id,
        output,
        finish_reason: FinishReason::Completed,
        usage,
        tool_calls,
        metadata: BTreeMap::new(),
    }
}

fn map_provider_error(err: ProviderError) -> AgentError {
    match err {
        ProviderError::Request(inner) => AgentError::InvalidRequest(inner.to_string()),
        other => AgentError::Adapter {
            message: other.to_string(),
            retryable: other.is_retryable(),
        },
    }
}
