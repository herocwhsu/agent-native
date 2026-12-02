use std::collections::HashSet;

use agent_core::AgentId;
use serde::{Deserialize, Serialize};

use crate::error::PolicyError;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum RiskLevel {
    ReadOnly,
    Mutating,
    Destructive,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PolicyEffect {
    Allow,
    Deny,
    RequireApproval,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PolicyActionKind {
    AgentExecute,
    ToolInvoke,
    WorkflowPlan,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PolicyAction {
    AgentExecute {
        agent_id: AgentId,
        tags: Vec<String>,
        prompt_bytes: usize,
        metadata_keys: Vec<String>,
    },
    ToolInvoke {
        agent_id: AgentId,
        tool_name: String,
        risk_level: RiskLevel,
    },
    WorkflowPlan {
        goal_id: String,
        node_count: usize,
        agent_ids: Vec<AgentId>,
    },
}

impl PolicyAction {
    pub fn kind(&self) -> PolicyActionKind {
        match self {
            Self::AgentExecute { .. } => PolicyActionKind::AgentExecute,
            Self::ToolInvoke { .. } => PolicyActionKind::ToolInvoke,
            Self::WorkflowPlan { .. } => PolicyActionKind::WorkflowPlan,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyRule {
    pub rule_id: String,
    pub action_kind: PolicyActionKind,
    pub agent_id: Option<AgentId>,
    pub required_tag: Option<String>,
    pub tool_prefix: Option<String>,
    pub min_risk_level: Option<RiskLevel>,
    pub effect: PolicyEffect,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyEngineConfig {
    pub default_effect: PolicyEffect,
    pub rules: Vec<PolicyRule>,
}

impl Default for PolicyEngineConfig {
    fn default() -> Self {
        Self {
            default_effect: PolicyEffect::Deny,
            rules: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyDecision {
    pub effect: PolicyEffect,
    pub matched_rule_id: Option<String>,
    pub reason: String,
}

#[derive(Clone, Debug, Default)]
pub struct PolicyEngine {
    config: PolicyEngineConfig,
}

impl PolicyEngine {
    pub fn try_new(config: PolicyEngineConfig) -> Result<Self, PolicyError> {
        let mut seen_ids = HashSet::with_capacity(config.rules.len());
        for rule in &config.rules {
            let trimmed_id = rule.rule_id.trim();
            if trimmed_id.is_empty() {
                return Err(PolicyError::InvalidConfig(
                    "policy rule_id must not be empty".into(),
                ));
            }
            if !seen_ids.insert(trimmed_id.to_owned()) {
                return Err(PolicyError::InvalidConfig(format!(
                    "duplicate policy rule_id: {trimmed_id}"
                )));
            }
            if let Some(agent_id) = &rule.agent_id {
                if agent_id.as_str().trim().is_empty() {
                    return Err(PolicyError::InvalidConfig(format!(
                        "policy rule {trimmed_id} has empty agent_id"
                    )));
                }
            }
            if let Some(tag) = &rule.required_tag {
                if rule.action_kind != PolicyActionKind::AgentExecute {
                    return Err(PolicyError::InvalidConfig(format!(
                        "policy rule {trimmed_id}: required_tag is only valid for AgentExecute"
                    )));
                }
                if tag.trim().is_empty() {
                    return Err(PolicyError::InvalidConfig(format!(
                        "policy rule {trimmed_id} has empty required_tag"
                    )));
                }
            }
            if let Some(prefix) = &rule.tool_prefix {
                if rule.action_kind != PolicyActionKind::ToolInvoke {
                    return Err(PolicyError::InvalidConfig(format!(
                        "policy rule {trimmed_id}: tool_prefix is only valid for ToolInvoke"
                    )));
                }
                if prefix.trim().is_empty() {
                    return Err(PolicyError::InvalidConfig(format!(
                        "policy rule {trimmed_id} has empty tool_prefix"
                    )));
                }
            }
            if rule.min_risk_level.is_some() && rule.action_kind != PolicyActionKind::ToolInvoke {
                return Err(PolicyError::InvalidConfig(format!(
                    "policy rule {trimmed_id}: min_risk_level is only valid for ToolInvoke"
                )));
            }
        }
        Ok(Self { config })
    }

    pub fn config(&self) -> &PolicyEngineConfig {
        &self.config
    }

    pub fn evaluate(&self, action: &PolicyAction) -> PolicyDecision {
        let mut first_deny: Option<&PolicyRule> = None;
        let mut first_approval: Option<&PolicyRule> = None;
        let mut first_allow: Option<&PolicyRule> = None;

        for rule in &self.config.rules {
            if !rule_matches(rule, action) {
                continue;
            }
            match rule.effect {
                PolicyEffect::Deny => {
                    first_deny.get_or_insert(rule);
                    break;
                }
                PolicyEffect::RequireApproval => {
                    first_approval.get_or_insert(rule);
                }
                PolicyEffect::Allow => {
                    first_allow.get_or_insert(rule);
                }
            }
        }

        if let Some(rule) = first_deny.or(first_approval).or(first_allow) {
            return PolicyDecision {
                effect: rule.effect,
                matched_rule_id: Some(rule.rule_id.clone()),
                reason: rule.reason.clone(),
            };
        }

        PolicyDecision {
            effect: self.config.default_effect,
            matched_rule_id: None,
            reason: "no matching rule; applied default policy effect".to_owned(),
        }
    }
}

fn rule_matches(rule: &PolicyRule, action: &PolicyAction) -> bool {
    if rule.action_kind != action.kind() {
        return false;
    }
    match action {
        PolicyAction::AgentExecute { agent_id, tags, .. } => {
            if let Some(target) = &rule.agent_id {
                if agent_id != target {
                    return false;
                }
            }
            if let Some(required_tag) = &rule.required_tag {
                if !tags.iter().any(|t| t == required_tag) {
                    return false;
                }
            }
            true
        }
        PolicyAction::ToolInvoke {
            agent_id,
            tool_name,
            risk_level,
        } => {
            if let Some(target) = &rule.agent_id {
                if agent_id != target {
                    return false;
                }
            }
            if let Some(prefix) = &rule.tool_prefix {
                if !tool_name.starts_with(prefix) {
                    return false;
                }
            }
            if let Some(min_risk) = rule.min_risk_level {
                if *risk_level < min_risk {
                    return false;
                }
            }
            true
        }
        PolicyAction::WorkflowPlan { agent_ids, .. } => {
            if let Some(target) = &rule.agent_id {
                if !agent_ids.iter().any(|id| id == target) {
                    return false;
                }
            }
            true
        }
    }
}
