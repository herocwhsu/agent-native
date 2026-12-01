use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::error::AgentError;
use crate::traits::AgentAdapter;
use crate::types::{
    AgentCapabilities, AgentEvent, AgentId, AgentRequest, AgentResponse, ExecutionContext,
    ExecutionId, FinishReason, OutputStream, RecordedToolCall, TokenUsage,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum MockCancelMode {
    #[default]
    Cooperative,
    IgnoreCancel,
}

type ResponseFn = Arc<dyn Fn(&AgentRequest) -> String + Send + Sync>;

pub struct MockAgentAdapter {
    agent_id: AgentId,
    name: String,
    static_output: Option<String>,
    response_fn: Option<ResponseFn>,
    chunks: Vec<String>,
    delay: Duration,
    usage: Option<TokenUsage>,
    tool_calls: Vec<RecordedToolCall>,
    cancel_mode: MockCancelMode,
    supports_streaming: bool,
    supports_cancellation: bool,
    confirms_remote_cancel: bool,
    supports_tools: bool,
    tags: Vec<String>,
    max_concurrency: Option<usize>,
    injected_error: RwLock<Option<AgentError>>,
    recorded_requests: RwLock<Vec<AgentRequest>>,
    recorded_cancels: RwLock<Vec<ExecutionId>>,
    active: Arc<Mutex<HashMap<ExecutionId, CancellationToken>>>,
}

impl fmt::Debug for MockAgentAdapter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MockAgentAdapter")
            .field("agent_id", &self.agent_id)
            .field("name", &self.name)
            .field("cancel_mode", &self.cancel_mode)
            .field("supports_streaming", &self.supports_streaming)
            .field("supports_cancellation", &self.supports_cancellation)
            .field("confirms_remote_cancel", &self.confirms_remote_cancel)
            .field("supports_tools", &self.supports_tools)
            .field("max_concurrency", &self.max_concurrency)
            .finish_non_exhaustive()
    }
}

struct ActiveExecutionGuard {
    active: Arc<Mutex<HashMap<ExecutionId, CancellationToken>>>,
    execution_id: ExecutionId,
}

impl Drop for ActiveExecutionGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.active.lock() {
            guard.remove(&self.execution_id);
        }
    }
}

impl MockAgentAdapter {
    pub fn new(agent_id: impl Into<AgentId>) -> Self {
        let agent_id = agent_id.into();
        let name = format!("mock-{}", agent_id.as_str());
        Self {
            agent_id,
            name,
            static_output: None,
            response_fn: None,
            chunks: Vec::new(),
            delay: Duration::ZERO,
            usage: None,
            tool_calls: Vec::new(),
            cancel_mode: MockCancelMode::Cooperative,
            supports_streaming: true,
            supports_cancellation: true,
            confirms_remote_cancel: true,
            supports_tools: false,
            tags: Vec::new(),
            max_concurrency: None,
            injected_error: RwLock::new(None),
            recorded_requests: RwLock::new(Vec::new()),
            recorded_cancels: RwLock::new(Vec::new()),
            active: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    pub fn with_output(mut self, output: impl Into<String>) -> Self {
        self.static_output = Some(output.into());
        self
    }

    pub fn with_response_fn<F>(mut self, f: F) -> Self
    where
        F: Fn(&AgentRequest) -> String + Send + Sync + 'static,
    {
        self.response_fn = Some(Arc::new(f));
        self
    }

    pub fn with_chunks<I, S>(mut self, chunks: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.chunks = chunks.into_iter().map(Into::into).collect();
        self
    }

    pub fn with_delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    pub fn with_usage(mut self, usage: TokenUsage) -> Self {
        self.usage = Some(usage);
        self
    }

    pub fn with_tool_calls(mut self, tool_calls: Vec<RecordedToolCall>) -> Self {
        self.tool_calls = tool_calls;
        self
    }

    pub fn with_cancel_mode(mut self, mode: MockCancelMode) -> Self {
        self.cancel_mode = mode;
        self
    }

    pub fn with_supports_streaming(mut self, supports: bool) -> Self {
        self.supports_streaming = supports;
        self
    }

    pub fn with_supports_cancellation(mut self, supports: bool) -> Self {
        self.supports_cancellation = supports;
        self
    }

    pub fn with_confirms_remote_cancel(mut self, confirms: bool) -> Self {
        self.confirms_remote_cancel = confirms;
        self
    }

    pub fn with_supports_tools(mut self, supports: bool) -> Self {
        self.supports_tools = supports;
        self
    }

    pub fn with_tags<I, S>(mut self, tags: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.tags = tags.into_iter().map(Into::into).collect();
        self
    }

    pub fn with_max_concurrency(mut self, max: Option<usize>) -> Self {
        self.max_concurrency = max;
        self
    }

    pub fn with_error(self, error: AgentError) -> Self {
        *self.injected_error.write().unwrap() = Some(error);
        self
    }

    pub fn set_error(&self, error: Option<AgentError>) {
        *self.injected_error.write().unwrap() = error;
    }

    pub fn recorded_requests(&self) -> Vec<AgentRequest> {
        self.recorded_requests.read().unwrap().clone()
    }

    pub fn recorded_cancels(&self) -> Vec<ExecutionId> {
        self.recorded_cancels.read().unwrap().clone()
    }

    pub fn active_count(&self) -> usize {
        self.active.lock().unwrap().len()
    }

    async fn sleep_respecting_cancel(
        delay: Duration,
        cancel_mode: MockCancelMode,
        child_token: &CancellationToken,
    ) -> Result<(), AgentError> {
        if cancel_mode == MockCancelMode::Cooperative && child_token.is_cancelled() {
            return Err(AgentError::Cancelled);
        }
        if delay.is_zero() {
            return Ok(());
        }
        match cancel_mode {
            MockCancelMode::Cooperative => {
                tokio::select! {
                    biased;
                    _ = child_token.cancelled() => Err(AgentError::Cancelled),
                    _ = tokio::time::sleep(delay) => Ok(()),
                }
            }
            MockCancelMode::IgnoreCancel => {
                tokio::time::sleep(delay).await;
                Ok(())
            }
        }
    }
}

#[async_trait::async_trait]
impl AgentAdapter for MockAgentAdapter {
    fn capabilities(&self) -> AgentCapabilities {
        AgentCapabilities {
            agent_id: self.agent_id.clone(),
            name: self.name.clone(),
            supports_streaming: self.supports_streaming,
            supports_cancellation: self.supports_cancellation,
            confirms_remote_cancel: self.confirms_remote_cancel,
            supports_tools: self.supports_tools || !self.tool_calls.is_empty(),
            tags: self.tags.clone(),
            max_concurrency: self.max_concurrency,
        }
    }

    async fn execute(
        &self,
        request: AgentRequest,
        ctx: ExecutionContext,
    ) -> Result<AgentResponse, AgentError> {
        let child_token = ctx.cancel_token.child_token();
        {
            let mut active = self.active.lock().unwrap();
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

        self.recorded_requests
            .write()
            .unwrap()
            .push(request.clone());

        if self.chunks.is_empty() {
            Self::sleep_respecting_cancel(self.delay, self.cancel_mode, &child_token).await?;
        } else {
            for chunk in &self.chunks {
                Self::sleep_respecting_cancel(self.delay, self.cancel_mode, &child_token).await?;
                ctx.emit(AgentEvent::OutputChunk {
                    execution_id: ctx.execution_id.clone(),
                    stream: OutputStream::Assistant,
                    chunk: chunk.clone(),
                })
                .await;
            }
        }

        if let Some(err) = self.injected_error.read().unwrap().clone() {
            return Err(err);
        }

        for tc in &self.tool_calls {
            if self.cancel_mode == MockCancelMode::Cooperative && child_token.is_cancelled() {
                return Err(AgentError::Cancelled);
            }
            ctx.emit(AgentEvent::ToolCall {
                execution_id: ctx.execution_id.clone(),
                name: tc.name.clone(),
                arguments: tc.arguments.clone(),
            })
            .await;
        }

        let output = if let Some(f) = &self.response_fn {
            f(&request)
        } else if let Some(s) = &self.static_output {
            s.clone()
        } else if !self.chunks.is_empty() {
            self.chunks.concat()
        } else {
            String::new()
        };

        Ok(AgentResponse {
            execution_id: ctx.execution_id,
            output,
            finish_reason: FinishReason::Completed,
            usage: self.usage,
            tool_calls: self.tool_calls.clone(),
            metadata: BTreeMap::new(),
        })
    }

    async fn cancel(&self, execution_id: &ExecutionId) -> Result<(), AgentError> {
        self.recorded_cancels
            .write()
            .unwrap()
            .push(execution_id.clone());

        if self.cancel_mode == MockCancelMode::Cooperative {
            let token = self.active.lock().unwrap().get(execution_id).cloned();
            if let Some(token) = token {
                token.cancel();
            }
        }
        Ok(())
    }
}
