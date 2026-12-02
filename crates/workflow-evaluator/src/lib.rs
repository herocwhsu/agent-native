//! Goal evaluation contracts and deterministic/agent/composite evaluators.

pub mod error;
pub mod evaluators;
pub mod json_extract;
pub mod types;

pub use error::EvaluatorError;
pub use evaluators::{
    AgentGoalEvaluator, AgentGoalEvaluatorConfig, CompositeEvaluator, CompositeMode,
    CriteriaEvaluator, Criterion,
};
pub use json_extract::{
    escape_prompt_delimiters, extract_json, to_prompt_safe_json, truncate_utf8,
    DEFAULT_MAX_PAYLOAD_BYTES,
};
pub use types::{
    EvaluationContext, EvaluationStatus, EvaluationVerdict, GoalEvaluator, GoalSpec,
    PlanConstraints,
};
