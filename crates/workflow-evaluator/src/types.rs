use std::collections::BTreeMap;

use agent_core::AgentId;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
use workflow_engine::{WorkflowGraph, WorkflowRunResult};

use crate::error::EvaluatorError;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PlanConstraints {
    pub max_nodes: usize,
    pub max_iterations: u32,
    pub max_node_attempts: u32,
    pub max_node_backoff_ms: u64,
    pub default_node_timeout_ms: Option<u64>,
    pub max_node_timeout_ms: Option<u64>,
    pub max_total_timeout_ms: Option<u64>,
    pub allowed_agent_ids: Option<Vec<AgentId>>,
    pub allowed_context_keys: Option<Vec<String>>,
    pub allow_custom_system_prompt: bool,
    pub allow_custom_metadata: bool,
}

impl Default for PlanConstraints {
    fn default() -> Self {
        Self {
            max_nodes: 16,
            max_iterations: 3,
            max_node_attempts: 3,
            max_node_backoff_ms: 30_000,
            default_node_timeout_ms: None,
            max_node_timeout_ms: Some(300_000),
            max_total_timeout_ms: None,
            allowed_agent_ids: None,
            allowed_context_keys: None,
            allow_custom_system_prompt: false,
            allow_custom_metadata: false,
        }
    }
}

impl PlanConstraints {
    pub fn validate(&self) -> Result<(), EvaluatorError> {
        if self.max_nodes == 0 {
            return Err(EvaluatorError::InvalidConfig(
                "constraints.max_nodes must be >= 1".to_owned(),
            ));
        }
        if self.max_iterations == 0 {
            return Err(EvaluatorError::InvalidConfig(
                "constraints.max_iterations must be >= 1".to_owned(),
            ));
        }
        if self.max_node_attempts == 0 {
            return Err(EvaluatorError::InvalidConfig(
                "constraints.max_node_attempts must be >= 1".to_owned(),
            ));
        }
        if matches!(&self.allowed_agent_ids, Some(ids) if ids.is_empty()) {
            return Err(EvaluatorError::InvalidConfig(
                "constraints.allowed_agent_ids cannot be empty when specified".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GoalSpec {
    pub goal_id: String,
    pub objective: String,
    #[serde(default)]
    pub success_criteria: Vec<String>,
    #[serde(default)]
    pub initial_context: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    pub constraints: PlanConstraints,
}

impl GoalSpec {
    pub fn new(objective: impl Into<String>) -> Self {
        Self {
            goal_id: uuid::Uuid::new_v4().to_string(),
            objective: objective.into(),
            success_criteria: Vec::new(),
            initial_context: BTreeMap::new(),
            constraints: PlanConstraints::default(),
        }
    }

    pub fn validate(&self) -> Result<(), EvaluatorError> {
        if self.goal_id.trim().is_empty() {
            return Err(EvaluatorError::InvalidConfig(
                "goal_id must not be empty".to_owned(),
            ));
        }
        if self.objective.trim().is_empty() {
            return Err(EvaluatorError::InvalidConfig(
                "objective must not be empty".to_owned(),
            ));
        }
        self.constraints.validate()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EvaluationContext {
    pub goal: GoalSpec,
    pub iteration: u32,
    pub graph: WorkflowGraph,
    pub run_result: Option<WorkflowRunResult>,
    pub failure_reason: Option<String>,
    pub context_snapshot: serde_json::Value,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvaluationStatus {
    Satisfied,
    NeedsReplan,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvaluationVerdict {
    pub status: EvaluationStatus,
    pub score: f64,
    pub reason: String,
    #[serde(default)]
    pub missing_criteria: Vec<String>,
    #[serde(default)]
    pub suggested_adjustments: Vec<String>,
    #[serde(default)]
    pub details: serde_json::Value,
}

impl EvaluationVerdict {
    pub fn validate(&self) -> Result<(), EvaluatorError> {
        if !self.score.is_finite() || !(0.0..=1.0).contains(&self.score) {
            return Err(EvaluatorError::ParseError(format!(
                "evaluation score must be finite and within 0.0..=1.0, got {}",
                self.score
            )));
        }
        if self.status == EvaluationStatus::Satisfied && !self.missing_criteria.is_empty() {
            return Err(EvaluatorError::ParseError(
                "satisfied verdict cannot include missing_criteria".to_owned(),
            ));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
pub trait GoalEvaluator: Send + Sync {
    async fn evaluate(
        &self,
        ctx: &EvaluationContext,
        cancel: Option<CancellationToken>,
    ) -> Result<EvaluationVerdict, EvaluatorError>;

    fn excluded_agent_ids(&self) -> Vec<AgentId> {
        Vec::new()
    }
}
