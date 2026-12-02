use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

use agent_core::{AgentId, ExecutionId, TokenUsage};
use chrono::Utc;
use policy_engine::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AuditCategory, AuditDecision, AuditEvent,
    AuditSink, BudgetReservation, BudgetTracker, PolicyAction, PolicyEffect, PolicyEngine,
    PolicyError, RiskLevel,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::Semaphore;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::error::ToolError;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub risk_level: RiskLevel,
    pub timeout: Duration,
    pub max_output_bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolInvocation {
    pub tool_name: String,
    pub arguments: serde_json::Value,
    pub metadata: BTreeMap<String, serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolRequest {
    pub execution_id: ExecutionId,
    pub agent_id: AgentId,
    pub tool_name: String,
    pub arguments: serde_json::Value,
    pub metadata: BTreeMap<String, serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolResponse {
    pub output: serde_json::Value,
    pub truncated: bool,
}

#[async_trait::async_trait]
pub trait ToolHandler: Send + Sync {
    fn spec(&self) -> &ToolSpec;
    async fn call(
        &self,
        req: ToolRequest,
        cancel: CancellationToken,
    ) -> Result<serde_json::Value, ToolError>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolGatewayConfig {
    pub max_concurrent_calls: usize,
    pub approval_timeout: Duration,
    pub fail_closed_on_audit_error: bool,
    pub audit_raw_arguments: bool,
    pub agent_allowed_tools: HashMap<AgentId, Vec<String>>,
    pub agent_denied_tools: HashMap<AgentId, Vec<String>>,
    pub tool_token_cost: u64,
}

impl Default for ToolGatewayConfig {
    fn default() -> Self {
        Self {
            max_concurrent_calls: 16,
            approval_timeout: Duration::from_secs(60),
            fail_closed_on_audit_error: true,
            audit_raw_arguments: false,
            agent_allowed_tools: HashMap::new(),
            agent_denied_tools: HashMap::new(),
            tool_token_cost: 1,
        }
    }
}

struct ToolCompletionAuditGuard {
    audit_sink: Arc<dyn AuditSink>,
    agent_id: AgentId,
    execution_id: ExecutionId,
    tool_name: String,
    armed: bool,
}

impl ToolCompletionAuditGuard {
    fn new(
        audit_sink: Arc<dyn AuditSink>,
        agent_id: AgentId,
        execution_id: ExecutionId,
        tool_name: String,
    ) -> Self {
        Self {
            audit_sink,
            agent_id,
            execution_id,
            tool_name,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ToolCompletionAuditGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let sink = Arc::clone(&self.audit_sink);
        let event = AuditEvent {
            seq: 0,
            timestamp: Utc::now(),
            actor_agent_id: self.agent_id.clone(),
            execution_id: self.execution_id.clone(),
            category: AuditCategory::Tool,
            action: format!("tool.{}", self.tool_name),
            decision: AuditDecision::Cancelled,
            details: json!({
                "tool_name": self.tool_name,
                "aborted": true,
            }),
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                if let Err(err) = sink.record(event).await {
                    tracing::error!(error = %err, "failed to record aborted tool completion audit");
                }
            });
        }
    }
}

pub struct ToolGateway {
    policy: Arc<PolicyEngine>,
    approval_gate: Arc<dyn ApprovalGate>,
    budget: Option<Arc<BudgetTracker>>,
    audit_sink: Arc<dyn AuditSink>,
    config: ToolGatewayConfig,
    semaphore: Semaphore,
    tools: RwLock<HashMap<String, Arc<dyn ToolHandler>>>,
}

impl fmt::Debug for ToolGateway {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let tool_count = read_lock(&self.tools).len();
        f.debug_struct("ToolGateway")
            .field("config", &self.config)
            .field("tool_count", &tool_count)
            .finish_non_exhaustive()
    }
}

impl ToolGateway {
    pub fn try_new(
        policy: Arc<PolicyEngine>,
        approval_gate: Arc<dyn ApprovalGate>,
        budget: Option<Arc<BudgetTracker>>,
        audit_sink: Arc<dyn AuditSink>,
        config: ToolGatewayConfig,
    ) -> Result<Self, ToolError> {
        if config.max_concurrent_calls == 0 {
            return Err(ToolError::InvalidConfig(
                "max_concurrent_calls must be >= 1".into(),
            ));
        }
        Ok(Self {
            policy,
            approval_gate,
            budget,
            audit_sink,
            semaphore: Semaphore::new(config.max_concurrent_calls),
            config,
            tools: RwLock::new(HashMap::new()),
        })
    }

    pub fn register(&self, handler: Arc<dyn ToolHandler>) -> Result<(), ToolError> {
        let spec = handler.spec();
        let name = spec.name.trim();
        if name.is_empty() || name != spec.name {
            return Err(ToolError::InvalidConfig(
                "tool name must be non-empty without leading/trailing whitespace".into(),
            ));
        }
        if spec.timeout.is_zero() {
            return Err(ToolError::InvalidConfig(format!(
                "tool '{}' timeout must be > 0",
                spec.name
            )));
        }
        if spec.max_output_bytes == 0 {
            return Err(ToolError::InvalidConfig(format!(
                "tool '{}' max_output_bytes must be > 0",
                spec.name
            )));
        }

        let mut guard = write_lock(&self.tools);
        match guard.entry(spec.name.clone()) {
            Entry::Occupied(_) => Err(ToolError::InvalidConfig(format!(
                "duplicate tool registration: '{}'",
                spec.name
            ))),
            Entry::Vacant(entry) => {
                entry.insert(handler);
                Ok(())
            }
        }
    }

    pub fn list_tools(&self) -> Vec<ToolSpec> {
        let handlers: Vec<Arc<dyn ToolHandler>> =
            read_lock(&self.tools).values().cloned().collect();
        handlers.into_iter().map(|h| h.spec().clone()).collect()
    }

    pub async fn invoke(
        &self,
        caller_agent_id: &AgentId,
        execution_id: &ExecutionId,
        invocation: ToolInvocation,
        cancel: Option<CancellationToken>,
    ) -> Result<ToolResponse, ToolError> {
        if is_cancelled(&cancel) {
            return Err(ToolError::Cancelled);
        }

        let action_name = format!("tool.{}", invocation.tool_name);
        let arg_details = redact_arguments(&invocation.arguments, self.config.audit_raw_arguments);

        let Some(handler) = read_lock(&self.tools).get(&invocation.tool_name).cloned() else {
            let _ = self
                .emit_audit(
                    caller_agent_id,
                    execution_id,
                    AuditCategory::Tool,
                    &action_name,
                    AuditDecision::Failed,
                    json!({
                        "tool_name": invocation.tool_name,
                        "reason": "not_found",
                        "arguments": arg_details,
                    }),
                )
                .await;
            return Err(ToolError::NotFound(invocation.tool_name));
        };

        let spec = handler.spec().clone();

        if let Some(denied) = self.config.agent_denied_tools.get(caller_agent_id) {
            if denied.iter().any(|t| t == &invocation.tool_name) {
                let reason = format!(
                    "tool '{}' is denied for agent '{}'",
                    invocation.tool_name, caller_agent_id
                );
                let _ = self
                    .emit_audit(
                        caller_agent_id,
                        execution_id,
                        AuditCategory::Policy,
                        &action_name,
                        AuditDecision::Denied,
                        json!({
                            "tool_name": invocation.tool_name,
                            "reason": reason,
                            "source": "agent_denied_tools",
                            "arguments": arg_details,
                        }),
                    )
                    .await;
                return Err(ToolError::Policy(PolicyError::Denied(reason)));
            }
        }

        if let Some(allowed) = self.config.agent_allowed_tools.get(caller_agent_id) {
            if !allowed.iter().any(|t| t == &invocation.tool_name) {
                let reason = format!(
                    "tool '{}' is not in allowlist for agent '{}'",
                    invocation.tool_name, caller_agent_id
                );
                let _ = self
                    .emit_audit(
                        caller_agent_id,
                        execution_id,
                        AuditCategory::Policy,
                        &action_name,
                        AuditDecision::Denied,
                        json!({
                            "tool_name": invocation.tool_name,
                            "reason": reason,
                            "source": "agent_allowed_tools",
                            "arguments": arg_details,
                        }),
                    )
                    .await;
                return Err(ToolError::Policy(PolicyError::Denied(reason)));
            }
        }

        let policy_action = PolicyAction::ToolInvoke {
            agent_id: caller_agent_id.clone(),
            tool_name: invocation.tool_name.clone(),
            risk_level: spec.risk_level,
        };
        let policy_decision = self.policy.evaluate(&policy_action);
        let policy_audit_decision = match policy_decision.effect {
            PolicyEffect::Allow => AuditDecision::Allowed,
            PolicyEffect::Deny => AuditDecision::Denied,
            PolicyEffect::RequireApproval => AuditDecision::RequireApproval,
        };

        self.emit_pre_dispatch_audit(
            caller_agent_id,
            execution_id,
            AuditCategory::Policy,
            &action_name,
            policy_audit_decision,
            json!({
                "tool_name": invocation.tool_name,
                "risk_level": spec.risk_level,
                "matched_rule_id": policy_decision.matched_rule_id,
                "reason": policy_decision.reason,
                "arguments": arg_details,
            }),
        )
        .await?;

        match policy_decision.effect {
            PolicyEffect::Deny => {
                return Err(ToolError::Policy(PolicyError::Denied(
                    policy_decision.reason,
                )));
            }
            PolicyEffect::RequireApproval => {
                self.enforce_approval(
                    caller_agent_id,
                    execution_id,
                    &action_name,
                    policy_action,
                    &policy_decision.reason,
                    &cancel,
                )
                .await?;
            }
            PolicyEffect::Allow => {}
        }

        let mut reservation = match &self.budget {
            Some(budget) => {
                match budget.try_reserve_tool(caller_agent_id, self.config.tool_token_cost) {
                    Ok(res) => Some(res),
                    Err(err) => {
                        let _ = self
                            .emit_audit(
                                caller_agent_id,
                                execution_id,
                                AuditCategory::Budget,
                                &action_name,
                                AuditDecision::Denied,
                                json!({
                                    "tool_name": invocation.tool_name,
                                    "error": err.to_string(),
                                }),
                            )
                            .await;
                        return Err(ToolError::Policy(err));
                    }
                }
            }
            None => None,
        };

        if let Err(err) = self
            .emit_audit(
                caller_agent_id,
                execution_id,
                AuditCategory::Tool,
                &action_name,
                AuditDecision::Allowed,
                json!({
                    "tool_name": invocation.tool_name,
                    "tool_token_cost": self.config.tool_token_cost,
                    "arguments": arg_details,
                }),
            )
            .await
        {
            if self.config.fail_closed_on_audit_error {
                rollback_reservation(reservation.take());
                return Err(ToolError::Policy(err));
            }
            tracing::warn!(error = %err, "pre-dispatch tool audit failed with fail_closed_on_audit_error=false");
        }

        if is_cancelled(&cancel) {
            rollback_reservation(reservation.take());
            let _ = self
                .emit_audit(
                    caller_agent_id,
                    execution_id,
                    AuditCategory::Tool,
                    &action_name,
                    AuditDecision::Cancelled,
                    json!({ "tool_name": invocation.tool_name, "phase": "pre_permit" }),
                )
                .await;
            return Err(ToolError::Cancelled);
        }

        let deadline = Instant::now() + spec.timeout;
        let _permit = tokio::select! {
            biased;
            _ = wait_cancel(&cancel) => {
                rollback_reservation(reservation.take());
                let _ = self
                    .emit_audit(
                        caller_agent_id,
                        execution_id,
                        AuditCategory::Tool,
                        &action_name,
                        AuditDecision::Cancelled,
                        json!({ "tool_name": invocation.tool_name, "phase": "semaphore_wait" }),
                    )
                    .await;
                return Err(ToolError::Cancelled);
            }
            _ = tokio::time::sleep_until(deadline) => {
                rollback_reservation(reservation.take());
                let _ = self
                    .emit_audit(
                        caller_agent_id,
                        execution_id,
                        AuditCategory::Tool,
                        &action_name,
                        AuditDecision::TimedOut,
                        json!({ "tool_name": invocation.tool_name, "phase": "semaphore_wait" }),
                    )
                    .await;
                return Err(ToolError::TimedOut(spec.timeout));
            }
            permit_res = self.semaphore.acquire() => {
                match permit_res {
                    Ok(permit) => permit,
                    Err(_) => {
                        rollback_reservation(reservation.take());
                        return Err(ToolError::ExecutionFailed("tool gateway semaphore closed".into()));
                    }
                }
            }
        };

        if is_cancelled(&cancel) {
            rollback_reservation(reservation.take());
            let _ = self
                .emit_audit(
                    caller_agent_id,
                    execution_id,
                    AuditCategory::Tool,
                    &action_name,
                    AuditDecision::Cancelled,
                    json!({ "tool_name": invocation.tool_name, "phase": "post_permit" }),
                )
                .await;
            return Err(ToolError::Cancelled);
        }

        if Instant::now() >= deadline {
            rollback_reservation(reservation.take());
            let _ = self
                .emit_audit(
                    caller_agent_id,
                    execution_id,
                    AuditCategory::Tool,
                    &action_name,
                    AuditDecision::TimedOut,
                    json!({ "tool_name": invocation.tool_name, "phase": "post_permit" }),
                )
                .await;
            return Err(ToolError::TimedOut(spec.timeout));
        }

        if let Some(res) = reservation.as_mut() {
            res.mark_dispatched();
        }
        let mut completion_guard = ToolCompletionAuditGuard::new(
            Arc::clone(&self.audit_sink),
            caller_agent_id.clone(),
            execution_id.clone(),
            invocation.tool_name.clone(),
        );

        let child_token = match &cancel {
            Some(parent) => parent.child_token(),
            None => CancellationToken::new(),
        };

        let req = ToolRequest {
            execution_id: execution_id.clone(),
            agent_id: caller_agent_id.clone(),
            tool_name: invocation.tool_name.clone(),
            arguments: invocation.arguments,
            metadata: invocation.metadata,
        };

        let call_fut = handler.call(req, child_token.clone());
        tokio::pin!(call_fut);

        let outcome: Result<serde_json::Value, ToolError> = tokio::select! {
            biased;
            _ = wait_cancel(&cancel) => {
                // Allow cooperative handlers awaiting child_token.cancelled() a brief chance to observe cancellation.
                let _ = tokio::time::timeout(Duration::from_millis(5), &mut call_fut).await;
                Err(ToolError::Cancelled)
            }
            _ = tokio::time::sleep_until(deadline) => {
                child_token.cancel();
                let _ = tokio::time::timeout(Duration::from_millis(5), &mut call_fut).await;
                Err(ToolError::TimedOut(spec.timeout))
            }
            res = &mut call_fut => res,
        };

        completion_guard.disarm();

        match outcome {
            Ok(raw_output) => {
                let response = truncate_output(raw_output, spec.max_output_bytes)?;
                if let Some(res) = reservation.take() {
                    res.commit(Some(TokenUsage {
                        input_tokens: self.config.tool_token_cost,
                        output_tokens: 0,
                    }));
                }
                if let Err(err) = self
                    .emit_audit(
                        caller_agent_id,
                        execution_id,
                        AuditCategory::Tool,
                        &action_name,
                        AuditDecision::Succeeded,
                        json!({
                            "tool_name": invocation.tool_name,
                            "truncated": response.truncated,
                        }),
                    )
                    .await
                {
                    tracing::error!(error = %err, "post-execution tool audit failed");
                }
                Ok(response)
            }
            Err(err) => {
                if let Some(res) = reservation.take() {
                    res.commit(None);
                }
                let decision = match &err {
                    ToolError::Cancelled => AuditDecision::Cancelled,
                    ToolError::TimedOut(_) => AuditDecision::TimedOut,
                    _ => AuditDecision::Failed,
                };
                if let Err(audit_err) = self
                    .emit_audit(
                        caller_agent_id,
                        execution_id,
                        AuditCategory::Tool,
                        &action_name,
                        decision,
                        json!({
                            "tool_name": invocation.tool_name,
                            "error": err.to_string(),
                        }),
                    )
                    .await
                {
                    tracing::error!(error = %audit_err, "post-execution tool failure audit failed");
                }
                Err(err)
            }
        }
    }

    async fn enforce_approval(
        &self,
        caller_agent_id: &AgentId,
        execution_id: &ExecutionId,
        action_name: &str,
        action: PolicyAction,
        reason: &str,
        cancel: &Option<CancellationToken>,
    ) -> Result<(), ToolError> {
        let approval_req = ApprovalRequest {
            request_id: format!("{execution_id}:{}", uuid::Uuid::new_v4()),
            idempotency_key: None,
            actor_agent_id: caller_agent_id.clone(),
            execution_id: execution_id.clone(),
            action,
            reason: reason.to_owned(),
            created_at: Utc::now(),
        };

        let approval_res = self
            .approval_gate
            .request_approval(approval_req, self.config.approval_timeout, cancel.clone())
            .await;

        match approval_res {
            Err(PolicyError::Cancelled) => {
                let _ = self
                    .emit_audit(
                        caller_agent_id,
                        execution_id,
                        AuditCategory::Approval,
                        action_name,
                        AuditDecision::Cancelled,
                        json!({}),
                    )
                    .await;
                Err(ToolError::Cancelled)
            }
            Err(PolicyError::ApprovalTimedOut) | Ok(ApprovalDecision::TimedOut) => {
                let _ = self
                    .emit_audit(
                        caller_agent_id,
                        execution_id,
                        AuditCategory::Approval,
                        action_name,
                        AuditDecision::TimedOut,
                        json!({ "timeout_ms": self.config.approval_timeout.as_millis() }),
                    )
                    .await;
                Err(ToolError::Policy(PolicyError::ApprovalTimedOut))
            }
            Err(PolicyError::ApprovalRejected(r)) => {
                let _ = self
                    .emit_audit(
                        caller_agent_id,
                        execution_id,
                        AuditCategory::Approval,
                        action_name,
                        AuditDecision::Rejected,
                        json!({ "reason": r }),
                    )
                    .await;
                Err(ToolError::Policy(PolicyError::ApprovalRejected(r)))
            }
            Err(err) => {
                let _ = self
                    .emit_audit(
                        caller_agent_id,
                        execution_id,
                        AuditCategory::Approval,
                        action_name,
                        AuditDecision::Denied,
                        json!({ "error": err.to_string() }),
                    )
                    .await;
                Err(ToolError::Policy(err))
            }
            Ok(ApprovalDecision::Rejected {
                approver,
                reason,
                decided_at,
            }) => {
                let _ = self
                    .emit_audit(
                        caller_agent_id,
                        execution_id,
                        AuditCategory::Approval,
                        action_name,
                        AuditDecision::Rejected,
                        json!({
                            "approver": approver,
                            "reason": reason,
                            "decided_at": decided_at,
                        }),
                    )
                    .await;
                Err(ToolError::Policy(PolicyError::ApprovalRejected(format!(
                    "rejected by {approver}: {reason}"
                ))))
            }
            Ok(ApprovalDecision::Approved {
                approver,
                comment,
                decided_at,
            }) => {
                self.emit_pre_dispatch_audit(
                    caller_agent_id,
                    execution_id,
                    AuditCategory::Approval,
                    action_name,
                    AuditDecision::Approved,
                    json!({
                        "approver": approver,
                        "comment": comment,
                        "decided_at": decided_at,
                    }),
                )
                .await
            }
        }
    }

    async fn emit_audit(
        &self,
        agent_id: &AgentId,
        execution_id: &ExecutionId,
        category: AuditCategory,
        action: &str,
        decision: AuditDecision,
        details: serde_json::Value,
    ) -> Result<(), PolicyError> {
        let event = AuditEvent {
            seq: 0,
            timestamp: Utc::now(),
            actor_agent_id: agent_id.clone(),
            execution_id: execution_id.clone(),
            category,
            action: action.to_owned(),
            decision,
            details,
        };
        self.audit_sink.record(event).await
    }

    async fn emit_pre_dispatch_audit(
        &self,
        agent_id: &AgentId,
        execution_id: &ExecutionId,
        category: AuditCategory,
        action: &str,
        decision: AuditDecision,
        details: serde_json::Value,
    ) -> Result<(), ToolError> {
        if let Err(err) = self
            .emit_audit(agent_id, execution_id, category, action, decision, details)
            .await
        {
            if self.config.fail_closed_on_audit_error {
                return Err(ToolError::Policy(err));
            }
            tracing::warn!(error = %err, "pre-dispatch tool audit failed with fail_closed_on_audit_error=false");
        }
        Ok(())
    }
}

fn truncate_output(
    output: serde_json::Value,
    max_output_bytes: usize,
) -> Result<ToolResponse, ToolError> {
    let encoded_len = serde_json::to_vec(&output)
        .map_err(|e| ToolError::ExecutionFailed(format!("failed to serialize tool output: {e}")))?
        .len();
    if encoded_len <= max_output_bytes {
        return Ok(ToolResponse {
            output,
            truncated: false,
        });
    }

    // Minimum JSON string literal ("") is 2 bytes; cap=1 falls back to 0 so serialized length <= 1.
    if max_output_bytes < 2 {
        return Ok(ToolResponse {
            output: json!(0),
            truncated: true,
        });
    }

    let raw = match output {
        serde_json::Value::String(s) => s,
        other => serde_json::to_string(&other).map_err(|e| {
            ToolError::ExecutionFailed(format!("failed to serialize tool output: {e}"))
        })?,
    };

    let boundaries: Vec<usize> = raw
        .char_indices()
        .map(|(idx, _)| idx)
        .chain(std::iter::once(raw.len()))
        .collect();

    let mut lo = 0usize;
    let mut hi = boundaries.len() - 1;
    let mut best = 0usize;
    while lo <= hi {
        let mid = lo + (hi - lo) / 2;
        let candidate = serde_json::Value::String(raw[..boundaries[mid]].to_owned());
        let len = serde_json::to_vec(&candidate)
            .map_err(|e| {
                ToolError::ExecutionFailed(format!("failed to serialize tool output: {e}"))
            })?
            .len();
        if len <= max_output_bytes {
            best = boundaries[mid];
            lo = mid + 1;
        } else if mid == 0 {
            break;
        } else {
            hi = mid - 1;
        }
    }

    Ok(ToolResponse {
        output: serde_json::Value::String(raw[..best].to_owned()),
        truncated: true,
    })
}

fn redact_arguments(args: &serde_json::Value, raw: bool) -> serde_json::Value {
    if raw {
        return args.clone();
    }
    let arg_bytes = serde_json::to_vec(args).map(|b| b.len()).unwrap_or(0);
    let top_keys: Vec<&str> = match args.as_object() {
        Some(obj) => obj.keys().map(String::as_str).collect(),
        None => Vec::new(),
    };
    json!({
        "arg_bytes": arg_bytes,
        "top_keys": top_keys,
    })
}

fn rollback_reservation(reservation: Option<BudgetReservation>) {
    if let Some(res) = reservation {
        res.rollback();
    }
}

fn is_cancelled(cancel: &Option<CancellationToken>) -> bool {
    cancel.as_ref().is_some_and(CancellationToken::is_cancelled)
}

async fn wait_cancel(cancel: &Option<CancellationToken>) {
    match cancel {
        Some(token) => token.cancelled().await,
        None => std::future::pending::<()>().await,
    }
}

fn read_lock<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|e| e.into_inner())
}

fn write_lock<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(|e| e.into_inner())
}
