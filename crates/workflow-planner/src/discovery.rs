use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use agent_core::{AgentCapabilities, AgentId};
use agent_registry::AgentRegistry;
use context_manager::ContextManager;
use serde::{Deserialize, Serialize};
use state_store::NodeId;
use workflow_engine::{RetryPolicy, WorkflowEdge, WorkflowGraph, WorkflowNodeSpec};
use workflow_evaluator::PlanConstraints;

use crate::error::PlannerError;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentRequirement {
    #[serde(default)]
    pub preferred_agent_id: Option<AgentId>,
    #[serde(default)]
    pub required_tags: Vec<String>,
    #[serde(default)]
    pub requires_streaming: bool,
    #[serde(default)]
    pub requires_cancellation: bool,
    #[serde(default)]
    pub requires_tools: bool,
    #[serde(default)]
    pub requires_remote_cancel_confirm: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DraftRetryPolicy {
    pub max_attempts: u32,
    pub initial_backoff_ms: u64,
    pub max_backoff_ms: u64,
    pub backoff_multiplier: f64,
}

fn clamp_retry_policy(
    max_attempts: u32,
    initial_backoff_ms: u64,
    max_backoff_ms: u64,
    backoff_multiplier: f64,
    constraints: &PlanConstraints,
) -> Result<RetryPolicy, PlannerError> {
    if max_attempts == 0 {
        return Err(PlannerError::InvalidPlan(
            "retry_policy.max_attempts must be >= 1".to_owned(),
        ));
    }
    if !backoff_multiplier.is_finite() || backoff_multiplier < 1.0 {
        return Err(PlannerError::InvalidPlan(
            "retry_policy.backoff_multiplier must be finite and >= 1.0".to_owned(),
        ));
    }

    let clamped_attempts = max_attempts.min(constraints.max_node_attempts).max(1);
    let initial_ms = initial_backoff_ms.min(constraints.max_node_backoff_ms);
    let max_ms = max_backoff_ms
        .min(constraints.max_node_backoff_ms)
        .max(initial_ms);

    let policy = RetryPolicy {
        max_attempts: clamped_attempts,
        initial_backoff: Duration::from_millis(initial_ms),
        max_backoff: Duration::from_millis(max_ms),
        backoff_multiplier,
    };
    policy
        .validate()
        .map_err(|err| PlannerError::InvalidPlan(err.to_string()))?;
    Ok(policy)
}

impl DraftRetryPolicy {
    pub fn to_retry_policy(
        &self,
        constraints: &PlanConstraints,
    ) -> Result<RetryPolicy, PlannerError> {
        clamp_retry_policy(
            self.max_attempts,
            self.initial_backoff_ms,
            self.max_backoff_ms,
            self.backoff_multiplier,
            constraints,
        )
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DraftNodeSpec {
    pub node_id: NodeId,
    #[serde(default)]
    pub agent_id: Option<AgentId>,
    #[serde(default)]
    pub agent_requirement: Option<AgentRequirement>,
    pub prompt_template: String,
    #[serde(default)]
    pub system_prompt: Option<String>,
    #[serde(default)]
    pub input_keys: Vec<String>,
    #[serde(default)]
    pub output_key: Option<String>,
    #[serde(default)]
    pub retry_policy: Option<DraftRetryPolicy>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub metadata: BTreeMap<String, serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DraftWorkflowPlan {
    pub name: String,
    pub nodes: Vec<DraftNodeSpec>,
    #[serde(default)]
    pub edges: Vec<WorkflowEdge>,
}

pub struct AgentMatcher;

impl AgentMatcher {
    pub fn eligible_agents(
        capabilities: &[AgentCapabilities],
        allowed_agent_ids: Option<&[AgentId]>,
        excluded_agent_ids: &[AgentId],
    ) -> Vec<AgentCapabilities> {
        capabilities
            .iter()
            .filter(|caps| {
                if caps.max_concurrency == Some(0) || excluded_agent_ids.contains(&caps.agent_id) {
                    return false;
                }
                match allowed_agent_ids {
                    Some(allowed) => allowed.contains(&caps.agent_id),
                    None => true,
                }
            })
            .cloned()
            .collect()
    }

    fn matches_requirement(caps: &AgentCapabilities, req: &AgentRequirement) -> bool {
        if req.requires_streaming && !caps.supports_streaming {
            return false;
        }
        if req.requires_cancellation && !caps.supports_cancellation {
            return false;
        }
        if req.requires_tools && !caps.supports_tools {
            return false;
        }
        if req.requires_remote_cancel_confirm && !caps.confirms_remote_cancel {
            return false;
        }
        req.required_tags
            .iter()
            .all(|tag| caps.tags.iter().any(|t| t == tag))
    }

    pub fn select_agent(
        req: &AgentRequirement,
        eligible: &[AgentCapabilities],
        assignment_counts: &HashMap<String, usize>,
    ) -> Result<AgentId, PlannerError> {
        if let Some(preferred) = &req.preferred_agent_id {
            let caps = eligible
                .iter()
                .find(|c| &c.agent_id == preferred)
                .ok_or_else(|| {
                    PlannerError::NoMatchingAgent(format!(
                        "preferred agent '{preferred}' is not eligible"
                    ))
                })?;
            if !Self::matches_requirement(caps, req) {
                return Err(PlannerError::NoMatchingAgent(format!(
                    "preferred agent '{preferred}' does not satisfy requirement"
                )));
            }
            return Ok(caps.agent_id.clone());
        }

        let best = eligible
            .iter()
            .filter(|caps| Self::matches_requirement(caps, req))
            .min_by_key(|caps| {
                let assigned = assignment_counts
                    .get(caps.agent_id.as_str())
                    .copied()
                    .unwrap_or(0);
                let saturated = caps.max_concurrency.is_some_and(|max| assigned >= max);
                (saturated, assigned, caps.agent_id.as_str())
            })
            .ok_or_else(|| {
                PlannerError::NoMatchingAgent(
                    "no eligible agent satisfies capability requirement".to_owned(),
                )
            })?;

        Ok(best.agent_id.clone())
    }

    pub fn resolve_plan(
        draft: &DraftWorkflowPlan,
        registry: &AgentRegistry,
        constraints: &PlanConstraints,
        available_context: &BTreeMap<String, serde_json::Value>,
        excluded_agent_ids: &[AgentId],
    ) -> Result<WorkflowGraph, PlannerError> {
        Self::resolve_plan_with_defaults(
            draft,
            registry,
            constraints,
            available_context,
            excluded_agent_ids,
            &RetryPolicy::default(),
        )
    }

    pub fn resolve_plan_with_defaults(
        draft: &DraftWorkflowPlan,
        registry: &AgentRegistry,
        constraints: &PlanConstraints,
        available_context: &BTreeMap<String, serde_json::Value>,
        excluded_agent_ids: &[AgentId],
        default_retry_policy: &RetryPolicy,
    ) -> Result<WorkflowGraph, PlannerError> {
        constraints
            .validate()
            .map_err(|err| PlannerError::InvalidConfig(err.to_string()))?;

        if draft.nodes.is_empty() || draft.nodes.len() > constraints.max_nodes {
            return Err(PlannerError::InvalidPlan(format!(
                "plan node count {} must be within 1..={}",
                draft.nodes.len(),
                constraints.max_nodes
            )));
        }

        let all_capabilities = registry.list_capabilities();
        let eligible = Self::eligible_agents(
            &all_capabilities,
            constraints.allowed_agent_ids.as_deref(),
            excluded_agent_ids,
        );

        let mut assignment_counts: HashMap<String, usize> = HashMap::new();
        let mut resolved_nodes = Vec::with_capacity(draft.nodes.len());

        for node in &draft.nodes {
            let requirement = match (&node.agent_id, &node.agent_requirement) {
                (None, None) => {
                    return Err(PlannerError::InvalidPlan(format!(
                        "node '{}' must specify agent_id or agent_requirement",
                        node.node_id
                    )));
                }
                (Some(agent_id), Some(req)) => {
                    if let Some(preferred) = &req.preferred_agent_id {
                        if preferred != agent_id {
                            return Err(PlannerError::InvalidPlan(format!(
                                "node '{}' has conflicting agent_id '{}' and preferred_agent_id '{}'",
                                node.node_id, agent_id, preferred
                            )));
                        }
                    }
                    let mut effective = req.clone();
                    effective.preferred_agent_id = Some(agent_id.clone());
                    effective
                }
                (Some(agent_id), None) => AgentRequirement {
                    preferred_agent_id: Some(agent_id.clone()),
                    ..Default::default()
                },
                (None, Some(req)) => req.clone(),
            };

            let system_prompt = match &node.system_prompt {
                Some(sp) if !sp.is_empty() => {
                    if !constraints.allow_custom_system_prompt {
                        return Err(PlannerError::InvalidPlan(format!(
                            "node '{}' custom system_prompt is not allowed by constraints",
                            node.node_id
                        )));
                    }
                    Some(sp.clone())
                }
                _ if !constraints.allow_custom_system_prompt => None,
                other => other.clone(),
            };

            if !constraints.allow_custom_metadata && !node.metadata.is_empty() {
                return Err(PlannerError::InvalidPlan(format!(
                    "node '{}' custom metadata is not allowed by constraints",
                    node.node_id
                )));
            }

            let effective_timeout = match (
                node.timeout_ms.or(constraints.default_node_timeout_ms),
                constraints.max_node_timeout_ms,
            ) {
                (Some(t), Some(max)) => Some(Duration::from_millis(t.min(max))),
                (Some(t), None) => Some(Duration::from_millis(t)),
                (None, Some(max)) => Some(Duration::from_millis(max)),
                (None, None) => None,
            };
            if effective_timeout == Some(Duration::ZERO) {
                return Err(PlannerError::InvalidPlan(format!(
                    "node '{}' effective timeout must be > 0",
                    node.node_id
                )));
            }

            let retry_policy = Some(match &node.retry_policy {
                Some(policy) => policy.to_retry_policy(constraints)?,
                None => clamp_retry_policy(
                    default_retry_policy.max_attempts,
                    u64::try_from(default_retry_policy.initial_backoff.as_millis())
                        .unwrap_or(u64::MAX),
                    u64::try_from(default_retry_policy.max_backoff.as_millis()).unwrap_or(u64::MAX),
                    default_retry_policy.backoff_multiplier,
                    constraints,
                )?,
            });

            let selected_agent = Self::select_agent(&requirement, &eligible, &assignment_counts)?;
            *assignment_counts
                .entry(selected_agent.as_str().to_owned())
                .or_insert(0) += 1;

            resolved_nodes.push(WorkflowNodeSpec {
                node_id: node.node_id.clone(),
                agent_id: selected_agent,
                prompt_template: node.prompt_template.clone(),
                system_prompt,
                input_keys: node.input_keys.clone(),
                output_key: node.output_key.clone(),
                retry_policy,
                timeout: effective_timeout,
                metadata: node.metadata.clone(),
            });
        }

        let graph = WorkflowGraph {
            name: draft.name.clone(),
            nodes: resolved_nodes,
            edges: draft.edges.clone(),
        };
        graph
            .validate()
            .map_err(|err| PlannerError::InvalidPlan(err.to_string()))?;

        let mut producer_keys = HashSet::with_capacity(graph.nodes.len() * 2);
        for node in &graph.nodes {
            producer_keys.insert(format!("nodes.{}", node.node_id));
            if let Some(out_key) = &node.output_key {
                producer_keys.insert(out_key.clone());
            }
        }

        for node in &graph.nodes {
            let placeholders = ContextManager::extract_placeholders(&node.prompt_template)
                .map_err(|err| PlannerError::InvalidPlan(err.to_string()))?;

            for key in node.input_keys.iter().chain(placeholders.iter()) {
                if producer_keys.contains(key) {
                    continue;
                }
                if let Some(allowed) = &constraints.allowed_context_keys {
                    if !allowed.iter().any(|k| k == key) {
                        return Err(PlannerError::InvalidPlan(format!(
                            "node '{}' attempts to read restricted context key '{}'",
                            node.node_id, key
                        )));
                    }
                }
                if !available_context.contains_key(key) {
                    return Err(PlannerError::InvalidPlan(format!(
                        "node '{}' references missing context key '{}'",
                        node.node_id, key
                    )));
                }
            }
        }

        Ok(graph)
    }
}
