use agent_core::AgentError;

#[derive(thiserror::Error, Clone, Debug, PartialEq, Eq)]
pub enum EvaluatorError {
    #[error("agent error: {0}")]
    Agent(#[from] AgentError),
    #[error("parse error: {0}")]
    ParseError(String),
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    #[error("evaluation cancelled")]
    Cancelled,
}
