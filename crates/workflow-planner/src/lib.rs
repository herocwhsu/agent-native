//! Dynamic workflow planning, capability discovery, and bounded replanning orchestrator.

pub mod discovery;
pub mod error;
pub mod planner;
pub mod runner;

pub use discovery::{
    AgentMatcher, AgentRequirement, DraftNodeSpec, DraftRetryPolicy, DraftWorkflowPlan,
};
pub use error::PlannerError;
pub use planner::{
    AgentWorkflowPlanner, AgentWorkflowPlannerConfig, PlanRequest, StaticWorkflowPlanner,
    WorkflowPlanner,
};
pub use runner::{GoalIterationRecord, GoalRunResult, GoalRunStatus, GoalRunner, GoalRunnerConfig};
pub use workflow_evaluator::{
    EvaluationContext, EvaluationStatus, EvaluationVerdict, EvaluatorError, GoalEvaluator,
    GoalSpec, PlanConstraints,
};
