use std::time::Duration;

use policy_engine::PolicyError;

#[derive(thiserror::Error, Clone, Debug, PartialEq, Eq)]
pub enum ToolError {
    #[error("tool not found: {0}")]
    NotFound(String),
    #[error("policy error: {0}")]
    Policy(#[from] PolicyError),
    #[error("tool execution failed: {0}")]
    ExecutionFailed(String),
    #[error("tool execution timed out after {0:?}")]
    TimedOut(Duration),
    #[error("invalid config: {0}")]
    InvalidConfig(String),
    #[error("tool execution cancelled")]
    Cancelled,
}
