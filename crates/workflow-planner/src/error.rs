use std::time::Duration;

use agent_core::AgentError;
use workflow_engine::WorkflowError;
use workflow_evaluator::EvaluatorError;

#[derive(thiserror::Error, Clone, Debug, PartialEq, Eq)]
pub enum PlannerError {
    #[error("agent error: {0}")]
    Agent(#[from] AgentError),
    #[error("evaluator error: {0}")]
    Evaluator(#[from] EvaluatorError),
    #[error("workflow error: {0}")]
    Workflow(#[from] WorkflowError),
    #[error("no matching agent: {0}")]
    NoMatchingAgent(String),
    #[error("invalid plan: {0}")]
    InvalidPlan(String),
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    #[error("planning timed out after {0:?}")]
    TimedOut(Duration),
    #[error("planning cancelled")]
    Cancelled,
}
