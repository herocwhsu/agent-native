use agent_core::AgentError;
use context_manager::ContextError;
use state_store::{NodeId, StateError};
use thiserror::Error;

#[derive(Error, Clone, Debug, PartialEq, Eq)]
pub enum WorkflowError {
    #[error("invalid workflow graph: {0}")]
    InvalidGraph(String),
    #[error("agent error: {0}")]
    Agent(#[from] AgentError),
    #[error("context error: {0}")]
    Context(#[from] ContextError),
    #[error("state error: {0}")]
    State(#[from] StateError),
    #[error("workflow execution cancelled")]
    Cancelled,
    #[error("workflow node '{node_id}' failed: {source}")]
    NodeFailed {
        node_id: NodeId,
        #[source]
        source: AgentError,
    },
}

impl WorkflowError {
    pub fn is_terminal(&self) -> bool {
        match self {
            Self::InvalidGraph(_)
            | Self::Cancelled
            | Self::NodeFailed { .. }
            | Self::Context(_) => true,
            Self::Agent(err) => !err.is_retryable(),
            Self::State(err) => !matches!(err, StateError::Storage(_)),
        }
    }
}
