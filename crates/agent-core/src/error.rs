use std::time::Duration;

use serde::{Deserialize, Serialize};

#[derive(thiserror::Error, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AgentError {
    #[error("execution cancelled")]
    Cancelled,
    #[error("execution timed out after {0:?}")]
    TimedOut(Duration),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("adapter error (retryable={retryable}): {message}")]
    Adapter { message: String, retryable: bool },
    #[error("transport error: {0}")]
    Transport(String),
    #[error("process error: {0}")]
    Process(String),
    #[error("internal error: {0}")]
    Internal(String),
}

impl AgentError {
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::TimedOut(_) | Self::Transport(_) => true,
            Self::Adapter { retryable, .. } => *retryable,
            Self::Cancelled
            | Self::NotFound(_)
            | Self::InvalidRequest(_)
            | Self::Process(_)
            | Self::Internal(_) => false,
        }
    }
}
