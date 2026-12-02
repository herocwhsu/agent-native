use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use agent_core::{AgentError, AgentId, Reconciler};
use agent_runtime::AgentRuntime;
use context_manager::{ContextConfig, ContextManager};
use serde::{Deserialize, Serialize};
use state_store::StateStore;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use workflow_engine::{
    RetryPolicy, WorkflowError, WorkflowExecutor, WorkflowExecutorConfig, WorkflowGraph,
    WorkflowRunResult,
};
use workflow_evaluator::{
    EvaluationContext, EvaluationStatus, EvaluationVerdict, EvaluatorError, GoalEvaluator, GoalSpec,
};

use crate::discovery::AgentMatcher;
use crate::error::PlannerError;
use crate::planner::{PlanRequest, WorkflowPlanner};

#[derive(Clone, Debug)]
pub struct GoalRunnerConfig {
    pub carry_forward_context: bool,
    pub allow_satisfied_on_run_failure: bool,
    pub min_satisfied_score: f64,
    pub exclude_planner_and_evaluator_from_workers: bool,
}

impl Default for GoalRunnerConfig {
    fn default() -> Self {
        Self {
            carry_forward_context: true,
            allow_satisfied_on_run_failure: false,
            min_satisfied_score: 0.5,
            exclude_planner_and_evaluator_from_workers: true,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GoalRunStatus {
    Satisfied,
    Exhausted,
    Failed,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GoalIterationRecord {
    pub iteration: u32,
    pub graph: Option<WorkflowGraph>,
    pub plan_error: Option<String>,
    pub run_result: Option<WorkflowRunResult>,
    pub execution_error: Option<String>,
    pub verdict: Option<EvaluationVerdict>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GoalRunResult {
    pub goal_id: String,
    pub status: GoalRunStatus,
    pub iterations: Vec<GoalIterationRecord>,
    pub final_run_result: Option<WorkflowRunResult>,
    pub final_verdict: Option<EvaluationVerdict>,
}

const CANCEL_DRAIN_GRACE: Duration = Duration::from_secs(2);

pub struct GoalRunner {
    runtime: Arc<AgentRuntime>,
    executor: WorkflowExecutor,
    context_config: ContextConfig,
    default_retry_policy: RetryPolicy,
    planner: Arc<dyn WorkflowPlanner>,
    evaluator: Arc<dyn GoalEvaluator>,
    config: GoalRunnerConfig,
    excluded_workers: Vec<AgentId>,
}

impl fmt::Debug for GoalRunner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GoalRunner")
            .field("config", &self.config)
            .field("excluded_workers", &self.excluded_workers)
            .finish_non_exhaustive()
    }
}

impl GoalRunner {
    pub fn try_new(
        runtime: Arc<AgentRuntime>,
        store: Arc<dyn StateStore>,
        executor_config: WorkflowExecutorConfig,
        reconciler: Option<Arc<dyn Reconciler>>,
        planner: Arc<dyn WorkflowPlanner>,
        evaluator: Arc<dyn GoalEvaluator>,
        config: GoalRunnerConfig,
    ) -> Result<Self, PlannerError> {
        if !config.min_satisfied_score.is_finite()
            || !(0.0..=1.0).contains(&config.min_satisfied_score)
        {
            return Err(PlannerError::InvalidConfig(format!(
                "min_satisfied_score must be finite and within 0.0..=1.0, got {}",
                config.min_satisfied_score
            )));
        }

        let context_config = executor_config.context_config.clone();
        let default_retry_policy = executor_config.default_retry_policy.clone();
        let mut executor = WorkflowExecutor::new(Arc::clone(&runtime), store, executor_config)?;
        if let Some(reconciler) = reconciler {
            executor = executor.with_reconciler(reconciler);
        }

        let mut excluded_workers = Vec::new();
        if config.exclude_planner_and_evaluator_from_workers {
            for id in planner
                .excluded_agent_ids()
                .into_iter()
                .chain(evaluator.excluded_agent_ids())
            {
                if !excluded_workers.contains(&id) {
                    excluded_workers.push(id);
                }
            }
        }

        Ok(Self {
            runtime,
            executor,
            context_config,
            default_retry_policy,
            planner,
            evaluator,
            config,
            excluded_workers,
        })
    }

    fn check_status(
        parent_cancel: Option<&CancellationToken>,
        goal_token: &CancellationToken,
        deadline: Option<(Instant, Duration)>,
    ) -> Result<(), PlannerError> {
        if parent_cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(PlannerError::Cancelled);
        }
        if let Some((at, total_dur)) = deadline {
            if Instant::now() >= at {
                goal_token.cancel();
                return Err(PlannerError::TimedOut(total_dur));
            }
        }
        if goal_token.is_cancelled() {
            return Err(PlannerError::Cancelled);
        }
        Ok(())
    }

    async fn drain_cancelled_future<T, F>(mut fut: std::pin::Pin<&mut F>)
    where
        F: Future<Output = T>,
    {
        let _ = tokio::time::timeout(CANCEL_DRAIN_GRACE, fut.as_mut()).await;
    }

    async fn run_bounded<T, F>(
        fut: F,
        parent_cancel: Option<&CancellationToken>,
        goal_token: &CancellationToken,
        deadline: Option<(Instant, Duration)>,
    ) -> Result<T, PlannerError>
    where
        F: Future<Output = T>,
    {
        Self::check_status(parent_cancel, goal_token, deadline)?;
        tokio::pin!(fut);

        let res = match deadline {
            Some((at, total_dur)) => match parent_cancel {
                Some(parent) => {
                    tokio::select! {
                        biased;
                        _ = parent.cancelled() => {
                            goal_token.cancel();
                            Self::drain_cancelled_future(fut.as_mut()).await;
                            return Err(PlannerError::Cancelled);
                        }
                        _ = tokio::time::sleep_until(at) => {
                            goal_token.cancel();
                            Self::drain_cancelled_future(fut.as_mut()).await;
                            return Err(PlannerError::TimedOut(total_dur));
                        }
                        out = &mut fut => out,
                    }
                }
                None => {
                    tokio::select! {
                        biased;
                        _ = tokio::time::sleep_until(at) => {
                            goal_token.cancel();
                            Self::drain_cancelled_future(fut.as_mut()).await;
                            return Err(PlannerError::TimedOut(total_dur));
                        }
                        out = &mut fut => out,
                    }
                }
            },
            None => match parent_cancel {
                Some(parent) => {
                    tokio::select! {
                        biased;
                        _ = parent.cancelled() => {
                            goal_token.cancel();
                            Self::drain_cancelled_future(fut.as_mut()).await;
                            return Err(PlannerError::Cancelled);
                        }
                        out = &mut fut => out,
                    }
                }
                None => fut.await,
            },
        };

        Self::check_status(parent_cancel, goal_token, deadline)?;
        Ok(res)
    }

    fn build_iteration_context(
        &self,
        initial: &BTreeMap<String, serde_json::Value>,
        carried_prior: Option<&serde_json::Value>,
    ) -> BTreeMap<String, serde_json::Value> {
        let mut ctx = initial.clone();
        if self.config.carry_forward_context {
            if let Some(prior) = carried_prior {
                let mut candidate = ctx.clone();
                candidate.insert("prior_iteration".to_owned(), prior.clone());
                if ContextManager::from_initial(self.context_config.clone(), candidate.clone())
                    .is_ok()
                {
                    ctx = candidate;
                }
            }
        }
        ctx
    }

    fn extract_carried_prior(
        initial: &BTreeMap<String, serde_json::Value>,
        snapshot: &serde_json::Value,
    ) -> Option<serde_json::Value> {
        let obj = snapshot.as_object()?;
        let mut carried = serde_json::Map::new();
        for (k, v) in obj {
            if k.starts_with("nodes.") || k == "prior_iteration" {
                continue;
            }
            if initial.get(k) == Some(v) {
                continue;
            }
            carried.insert(k.clone(), v.clone());
        }
        if carried.is_empty() {
            None
        } else {
            Some(serde_json::Value::Object(carried))
        }
    }

    pub async fn run(
        &self,
        goal: GoalSpec,
        parent_cancel: Option<CancellationToken>,
    ) -> Result<GoalRunResult, PlannerError> {
        goal.validate()
            .map_err(|err| PlannerError::InvalidConfig(err.to_string()))?;

        if goal.constraints.max_total_timeout_ms == Some(0) {
            return Err(PlannerError::InvalidConfig(
                "constraints.max_total_timeout_ms must be > 0".to_owned(),
            ));
        }

        ContextManager::from_initial(self.context_config.clone(), goal.initial_context.clone())
            .map_err(WorkflowError::Context)?;

        let goal_token = match &parent_cancel {
            Some(parent) => parent.child_token(),
            None => CancellationToken::new(),
        };
        let deadline = goal.constraints.max_total_timeout_ms.map(|ms| {
            let dur = Duration::from_millis(ms);
            (Instant::now() + dur, dur)
        });

        Self::check_status(parent_cancel.as_ref(), &goal_token, deadline)?;

        let mut iterations = Vec::new();
        let mut previous_plan: Option<WorkflowGraph> = None;
        let mut previous_error: Option<String> = None;
        let mut evaluation_feedback: Option<EvaluationVerdict> = None;
        let mut carried_prior: Option<serde_json::Value> = None;

        for iteration in 1..=goal.constraints.max_iterations {
            Self::check_status(parent_cancel.as_ref(), &goal_token, deadline)?;

            let all_caps = self.runtime.registry().list_capabilities();
            let mut available_agents = AgentMatcher::eligible_agents(
                &all_caps,
                goal.constraints.allowed_agent_ids.as_deref(),
                &self.excluded_workers,
            );
            available_agents.sort_by(|a, b| a.agent_id.as_str().cmp(b.agent_id.as_str()));
            if available_agents.is_empty() {
                return Err(PlannerError::NoMatchingAgent(
                    "no eligible worker agents available".to_owned(),
                ));
            }

            let iteration_context =
                self.build_iteration_context(&goal.initial_context, carried_prior.as_ref());
            let available_context_keys: Vec<String> = iteration_context
                .keys()
                .filter(|k| {
                    goal.constraints
                        .allowed_context_keys
                        .as_ref()
                        .is_none_or(|allow| allow.iter().any(|a| a == *k))
                })
                .cloned()
                .collect();

            let req = PlanRequest {
                goal: goal.clone(),
                available_agents,
                iteration,
                previous_plan: previous_plan.clone(),
                previous_error: previous_error.clone(),
                evaluation_feedback: evaluation_feedback.clone(),
                available_context_keys,
            };

            let draft = match Self::run_bounded(
                self.planner.plan(&req, Some(goal_token.clone())),
                parent_cancel.as_ref(),
                &goal_token,
                deadline,
            )
            .await?
            {
                Ok(draft) => draft,
                Err(PlannerError::InvalidPlan(msg)) => {
                    iterations.push(GoalIterationRecord {
                        iteration,
                        graph: None,
                        plan_error: Some(msg.clone()),
                        run_result: None,
                        execution_error: None,
                        verdict: None,
                    });
                    previous_plan = None;
                    previous_error = Some(msg);
                    Self::check_status(parent_cancel.as_ref(), &goal_token, deadline)?;
                    continue;
                }
                Err(PlannerError::Cancelled) => {
                    Self::check_status(parent_cancel.as_ref(), &goal_token, deadline)?;
                    return Err(PlannerError::Cancelled);
                }
                Err(other) => return Err(other),
            };

            let graph = match AgentMatcher::resolve_plan_with_defaults(
                &draft,
                self.runtime.registry(),
                &goal.constraints,
                &iteration_context,
                &self.excluded_workers,
                &self.default_retry_policy,
            ) {
                Ok(graph) => graph,
                Err(PlannerError::InvalidPlan(msg) | PlannerError::NoMatchingAgent(msg)) => {
                    iterations.push(GoalIterationRecord {
                        iteration,
                        graph: None,
                        plan_error: Some(msg.clone()),
                        run_result: None,
                        execution_error: None,
                        verdict: None,
                    });
                    previous_plan = None;
                    previous_error = Some(msg);
                    Self::check_status(parent_cancel.as_ref(), &goal_token, deadline)?;
                    continue;
                }
                Err(other) => return Err(other),
            };

            let exec_res = Self::run_bounded(
                self.executor.start(
                    graph.clone(),
                    iteration_context.clone(),
                    Some(goal_token.clone()),
                ),
                parent_cancel.as_ref(),
                &goal_token,
                deadline,
            )
            .await?;

            let (run_result, execution_error, failure_reason, context_snapshot) = match exec_res {
                Ok(res) => {
                    let snapshot = res.context_snapshot.clone();
                    (Some(res), None, None, snapshot)
                }
                Err(WorkflowError::Cancelled)
                | Err(WorkflowError::Agent(AgentError::Cancelled)) => {
                    Self::check_status(parent_cancel.as_ref(), &goal_token, deadline)?;
                    return Err(PlannerError::Cancelled);
                }
                Err(WorkflowError::NodeFailed { node_id, source }) => {
                    Self::check_status(parent_cancel.as_ref(), &goal_token, deadline)?;
                    let msg = format!("node '{node_id}' failed: {source}");
                    let snapshot = serde_json::to_value(&iteration_context)
                        .unwrap_or_else(|_| serde_json::Value::Object(serde_json::Map::new()));
                    (None, Some(msg.clone()), Some(msg), snapshot)
                }
                Err(other) => return Err(PlannerError::Workflow(other)),
            };

            let eval_ctx = EvaluationContext {
                goal: goal.clone(),
                iteration,
                graph: graph.clone(),
                run_result: run_result.clone(),
                failure_reason,
                context_snapshot,
            };

            let eval_res = Self::run_bounded(
                self.evaluator.evaluate(&eval_ctx, Some(goal_token.clone())),
                parent_cancel.as_ref(),
                &goal_token,
                deadline,
            )
            .await?;

            let mut verdict = match eval_res {
                Ok(v) => v,
                Err(EvaluatorError::Cancelled) => {
                    Self::check_status(parent_cancel.as_ref(), &goal_token, deadline)?;
                    return Err(PlannerError::Cancelled);
                }
                Err(err) => return Err(PlannerError::Evaluator(err)),
            };

            verdict.validate()?;

            if verdict.status == EvaluationStatus::Satisfied {
                if run_result.is_none() && !self.config.allow_satisfied_on_run_failure {
                    verdict.status = EvaluationStatus::NeedsReplan;
                    verdict.reason = format!(
                        "{}; downgraded: workflow run did not complete",
                        verdict.reason
                    );
                    verdict
                        .missing_criteria
                        .push("workflow execution did not succeed".to_owned());
                } else if verdict.score < self.config.min_satisfied_score {
                    verdict.status = EvaluationStatus::NeedsReplan;
                    verdict.reason = format!(
                        "{}; downgraded: score {} < min_satisfied_score {}",
                        verdict.reason, verdict.score, self.config.min_satisfied_score
                    );
                    verdict.missing_criteria.push(format!(
                        "evaluation score {} below required threshold {}",
                        verdict.score, self.config.min_satisfied_score
                    ));
                }
            }

            iterations.push(GoalIterationRecord {
                iteration,
                graph: Some(graph.clone()),
                plan_error: None,
                run_result: run_result.clone(),
                execution_error: execution_error.clone(),
                verdict: Some(verdict.clone()),
            });

            match verdict.status {
                EvaluationStatus::Satisfied => {
                    Self::check_status(parent_cancel.as_ref(), &goal_token, deadline)?;
                    return Ok(GoalRunResult {
                        goal_id: goal.goal_id,
                        status: GoalRunStatus::Satisfied,
                        iterations,
                        final_run_result: run_result,
                        final_verdict: Some(verdict),
                    });
                }
                EvaluationStatus::Failed => {
                    Self::check_status(parent_cancel.as_ref(), &goal_token, deadline)?;
                    return Ok(GoalRunResult {
                        goal_id: goal.goal_id,
                        status: GoalRunStatus::Failed,
                        iterations,
                        final_run_result: run_result,
                        final_verdict: Some(verdict),
                    });
                }
                EvaluationStatus::NeedsReplan => {
                    if self.config.carry_forward_context {
                        carried_prior = run_result.as_ref().and_then(|res| {
                            Self::extract_carried_prior(
                                &goal.initial_context,
                                &res.context_snapshot,
                            )
                        });
                    }
                    previous_plan = Some(graph);
                    previous_error = execution_error;
                    evaluation_feedback = Some(verdict);
                    Self::check_status(parent_cancel.as_ref(), &goal_token, deadline)?;
                }
            }
        }

        Self::check_status(parent_cancel.as_ref(), &goal_token, deadline)?;

        let final_run_result = iterations.last().and_then(|r| r.run_result.clone());
        let final_verdict = iterations.last().and_then(|r| r.verdict.clone());
        Ok(GoalRunResult {
            goal_id: goal.goal_id,
            status: GoalRunStatus::Exhausted,
            iterations,
            final_run_result,
            final_verdict,
        })
    }
}
