use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::error::AgentError;
use crate::traits::{ReconcileOutcome, ReconcileReason};

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ExecutionId(pub String);

impl ExecutionId {
    pub fn new() -> Self {
        Self(uuid::Uuid::new_v4().to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for ExecutionId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for ExecutionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<String> for ExecutionId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for ExecutionId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AgentId(pub String);

impl AgentId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for AgentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<String> for AgentId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for AgentId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentCapabilities {
    pub agent_id: AgentId,
    pub name: String,
    pub supports_streaming: bool,
    pub supports_cancellation: bool,
    pub confirms_remote_cancel: bool,
    pub supports_tools: bool,
    pub tags: Vec<String>,
    pub max_concurrency: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AgentRequest {
    pub execution_id: ExecutionId,
    pub idempotency_key: Option<String>,
    pub prompt: String,
    pub system_prompt: Option<String>,
    pub metadata: BTreeMap<String, serde_json::Value>,
}

impl AgentRequest {
    pub fn new(prompt: impl Into<String>) -> Self {
        Self {
            execution_id: ExecutionId::new(),
            idempotency_key: None,
            prompt: prompt.into(),
            system_prompt: None,
            metadata: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FinishReason {
    Completed,
    Cancelled,
    TimedOut,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct TokenUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RecordedToolCall {
    pub name: String,
    pub arguments: serde_json::Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AgentResponse {
    pub execution_id: ExecutionId,
    pub output: String,
    pub finish_reason: FinishReason,
    pub usage: Option<TokenUsage>,
    #[serde(default)]
    pub tool_calls: Vec<RecordedToolCall>,
    #[serde(default)]
    pub metadata: BTreeMap<String, serde_json::Value>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OutputStream {
    Stdout,
    Stderr,
    Assistant,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CancelLevel {
    Cooperative,
    GracePeriod,
    ForceTerminate,
    Reconcile,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum AgentEvent {
    Started {
        execution_id: ExecutionId,
        agent_id: AgentId,
    },
    OutputChunk {
        execution_id: ExecutionId,
        stream: OutputStream,
        chunk: String,
    },
    ToolCall {
        execution_id: ExecutionId,
        name: String,
        arguments: serde_json::Value,
    },
    Cancelling {
        execution_id: ExecutionId,
        level: CancelLevel,
        reason: String,
    },
    Reconciled {
        execution_id: ExecutionId,
        reason: ReconcileReason,
        outcome: ReconcileOutcome,
    },
    Completed {
        execution_id: ExecutionId,
        finish_reason: FinishReason,
    },
    Failed {
        execution_id: ExecutionId,
        error: AgentError,
    },
}

#[derive(Clone, Debug)]
pub struct ExecutionContext {
    pub execution_id: ExecutionId,
    pub cancel_token: CancellationToken,
    pub timeout: Option<Duration>,
    pub event_tx: Option<mpsc::Sender<AgentEvent>>,
}

impl ExecutionContext {
    pub fn new(execution_id: ExecutionId) -> Self {
        Self {
            execution_id,
            cancel_token: CancellationToken::new(),
            timeout: None,
            event_tx: None,
        }
    }

    pub fn with_cancel_token(mut self, token: CancellationToken) -> Self {
        self.cancel_token = token;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub fn with_event_tx(mut self, tx: mpsc::Sender<AgentEvent>) -> Self {
        self.event_tx = Some(tx);
        self
    }

    pub async fn emit(&self, event: AgentEvent) {
        if let Some(tx) = &self.event_tx {
            let _ = tx.send(event).await;
        }
    }
}
