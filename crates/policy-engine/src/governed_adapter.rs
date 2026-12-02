use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use agent_core::{
    AgentAdapter, AgentCapabilities, AgentError, AgentId, AgentRequest, AgentResponse,
    ExecutionContext, ExecutionId, FinishReason,
};
use chrono::Utc;
use serde_json::json;
use tokio_util::sync::CancellationToken;

use crate::approval::{ApprovalDecision, ApprovalGate, ApprovalRequest};
use crate::audit::{AuditCategory, AuditDecision, AuditEvent, AuditSink};
use crate::budget::BudgetTracker;
use crate::error::PolicyError;
use crate::policy::{PolicyAction, PolicyEffect, PolicyEngine};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GovernanceConfig {
    pub approval_timeout: Duration,
    pub estimated_input_tokens: u64,
    pub estimated_output_tokens: u64,
    pub fail_closed_on_audit_error: bool,
    pub cache_approved_idempotency_keys: bool,
    pub approval_cache_max_entries: usize,
    pub approval_cache_ttl: Duration,
}

impl Default for GovernanceConfig {
    fn default() -> Self {
        Self {
            approval_timeout: Duration::from_secs(60),
            estimated_input_tokens: 0,
            estimated_output_tokens: 0,
            fail_closed_on_audit_error: true,
            cache_approved_idempotency_keys: true,
            approval_cache_max_entries: 1024,
            approval_cache_ttl: Duration::from_secs(3600),
        }
    }
}

type ApprovalCacheKey = (AgentId, String, String);

#[derive(Default)]
struct ApprovalCache {
    entries: HashMap<ApprovalCacheKey, (Instant, ApprovalDecision)>,
    order: VecDeque<(ApprovalCacheKey, Instant)>,
}

impl ApprovalCache {
    fn prune_expired(&mut self, now: Instant, ttl: Duration) {
        while let Some((key, inserted_at)) = self.order.front() {
            if now.duration_since(*inserted_at) < ttl {
                break;
            }
            if self
                .entries
                .get(key)
                .is_some_and(|(entry_at, _)| entry_at == inserted_at)
            {
                self.entries.remove(key);
            }
            self.order.pop_front();
        }
    }

    fn get(&mut self, key: &ApprovalCacheKey, ttl: Duration) -> Option<ApprovalDecision> {
        self.prune_expired(Instant::now(), ttl);
        self.entries.get(key).map(|(_, decision)| decision.clone())
    }

    fn insert(
        &mut self,
        key: ApprovalCacheKey,
        decision: ApprovalDecision,
        ttl: Duration,
        max_entries: usize,
    ) {
        let now = Instant::now();
        self.prune_expired(now, ttl);
        if self.entries.remove(&key).is_some() {
            self.order.retain(|(k, _)| k != &key);
        }
        while self.entries.len() >= max_entries {
            let Some((oldest, inserted_at)) = self.order.pop_front() else {
                break;
            };
            if self
                .entries
                .get(&oldest)
                .is_some_and(|(entry_at, _)| *entry_at == inserted_at)
            {
                self.entries.remove(&oldest);
            }
        }
        self.order.push_back((key.clone(), now));
        self.entries.insert(key, (now, decision));
    }
}

fn canonical_request_payload(request: &AgentRequest) -> Option<String> {
    serde_json::to_string(&(&request.prompt, &request.system_prompt, &request.metadata)).ok()
}

pub struct GovernedAgentAdapter {
    inner: Arc<dyn AgentAdapter>,
    policy: Arc<PolicyEngine>,
    approval_gate: Arc<dyn ApprovalGate>,
    budget: Arc<BudgetTracker>,
    audit_sink: Arc<dyn AuditSink>,
    config: GovernanceConfig,
    active_cancels: Arc<Mutex<HashMap<ExecutionId, CancellationToken>>>,
    approved_idempotency_keys: Arc<Mutex<ApprovalCache>>,
}

impl std::fmt::Debug for GovernedAgentAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GovernedAgentAdapter")
            .field("capabilities", &self.inner.capabilities())
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

struct ActiveCancelGuard {
    active: Arc<Mutex<HashMap<ExecutionId, CancellationToken>>>,
    execution_id: ExecutionId,
}

impl Drop for ActiveCancelGuard {
    fn drop(&mut self) {
        lock_mutex(&self.active).remove(&self.execution_id);
    }
}

struct CompletionAuditGuard {
    audit_sink: Arc<dyn AuditSink>,
    agent_id: AgentId,
    execution_id: ExecutionId,
    armed: bool,
}

impl CompletionAuditGuard {
    fn new(audit_sink: Arc<dyn AuditSink>, agent_id: AgentId, execution_id: ExecutionId) -> Self {
        Self {
            audit_sink,
            agent_id,
            execution_id,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CompletionAuditGuard {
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
            category: AuditCategory::Execution,
            action: "agent.execute".to_owned(),
            decision: AuditDecision::Cancelled,
            details: json!({ "aborted": true }),
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                if let Err(err) = sink.record(event).await {
                    tracing::error!(error = %err, "failed to record abort completion audit");
                }
            });
        }
    }
}

impl GovernedAgentAdapter {
    pub fn new(
        inner: Arc<dyn AgentAdapter>,
        policy: Arc<PolicyEngine>,
        approval_gate: Arc<dyn ApprovalGate>,
        budget: Arc<BudgetTracker>,
        audit_sink: Arc<dyn AuditSink>,
        config: GovernanceConfig,
    ) -> Self {
        Self {
            inner,
            policy,
            approval_gate,
            budget,
            audit_sink,
            config,
            active_cancels: Arc::new(Mutex::new(HashMap::new())),
            approved_idempotency_keys: Arc::new(Mutex::new(ApprovalCache::default())),
        }
    }

    fn approval_cache_enabled(&self) -> bool {
        self.config.cache_approved_idempotency_keys
            && self.config.approval_cache_max_entries > 0
            && !self.config.approval_cache_ttl.is_zero()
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
    ) -> Result<(), AgentError> {
        if let Err(err) = self
            .emit_audit(agent_id, execution_id, category, action, decision, details)
            .await
        {
            if self.config.fail_closed_on_audit_error {
                return Err(AgentError::InvalidRequest(format!("audit failed: {err}")));
            }
            tracing::warn!(error = %err, "audit record failed with fail_closed_on_audit_error=false");
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl AgentAdapter for GovernedAgentAdapter {
    fn capabilities(&self) -> AgentCapabilities {
        self.inner.capabilities()
    }

    async fn execute(
        &self,
        request: AgentRequest,
        ctx: ExecutionContext,
    ) -> Result<AgentResponse, AgentError> {
        let execution_id = ctx.execution_id.clone();
        let exec_cancel_token = ctx.cancel_token.child_token();

        {
            let mut active = lock_mutex(&self.active_cancels);
            if active.contains_key(&execution_id) {
                return Err(AgentError::InvalidRequest(
                    "duplicate active execution_id".into(),
                ));
            }
            active.insert(execution_id.clone(), exec_cancel_token.clone());
        }
        let _active_guard = ActiveCancelGuard {
            active: Arc::clone(&self.active_cancels),
            execution_id: execution_id.clone(),
        };

        if exec_cancel_token.is_cancelled() {
            return Err(AgentError::Cancelled);
        }

        let caps = self.inner.capabilities();
        let agent_id = caps.agent_id;
        let action = PolicyAction::AgentExecute {
            agent_id: agent_id.clone(),
            tags: caps.tags,
            prompt_bytes: request.prompt.len(),
            metadata_keys: request.metadata.keys().cloned().collect(),
        };

        let policy_decision = self.policy.evaluate(&action);
        let policy_audit_decision = match policy_decision.effect {
            PolicyEffect::Allow => AuditDecision::Allowed,
            PolicyEffect::Deny => AuditDecision::Denied,
            PolicyEffect::RequireApproval => AuditDecision::RequireApproval,
        };
        self.emit_pre_dispatch_audit(
            &agent_id,
            &execution_id,
            AuditCategory::Policy,
            "agent.execute",
            policy_audit_decision,
            json!({
                "matched_rule_id": policy_decision.matched_rule_id,
                "reason": policy_decision.reason,
                "prompt_bytes": request.prompt.len(),
            }),
        )
        .await?;

        if policy_decision.effect == PolicyEffect::Deny {
            return Err(AgentError::InvalidRequest(format!(
                "policy denied: {}",
                policy_decision.reason
            )));
        }

        if policy_decision.effect == PolicyEffect::RequireApproval {
            let cache_key = if self.approval_cache_enabled() {
                request.idempotency_key.as_ref().and_then(|key| {
                    canonical_request_payload(&request)
                        .map(|payload| (agent_id.clone(), key.clone(), payload))
                })
            } else {
                None
            };
            let cached_approval = cache_key.as_ref().and_then(|key| {
                lock_mutex(&self.approved_idempotency_keys).get(key, self.config.approval_cache_ttl)
            });

            if let Some(cached) = cached_approval {
                self.emit_pre_dispatch_audit(
                    &agent_id,
                    &execution_id,
                    AuditCategory::Approval,
                    "agent.execute",
                    AuditDecision::Approved,
                    json!({
                        "cached": true,
                        "idempotency_key": request.idempotency_key,
                        "decision": cached,
                    }),
                )
                .await?;
            } else {
                let wait_timeout = match ctx.timeout {
                    Some(t) => self.config.approval_timeout.min(
                        t.saturating_sub(Duration::from_millis(50))
                            .max(Duration::from_millis(1)),
                    ),
                    None => self.config.approval_timeout,
                };
                let approval_req = ApprovalRequest {
                    request_id: format!("{execution_id}:{}", uuid::Uuid::new_v4()),
                    idempotency_key: request.idempotency_key.clone(),
                    actor_agent_id: agent_id.clone(),
                    execution_id: execution_id.clone(),
                    action,
                    reason: policy_decision.reason.clone(),
                    created_at: Utc::now(),
                };

                let approval_result = self
                    .approval_gate
                    .request_approval(approval_req, wait_timeout, Some(exec_cancel_token.clone()))
                    .await;

                match approval_result {
                    Err(PolicyError::Cancelled) => {
                        let _ = self
                            .emit_audit(
                                &agent_id,
                                &execution_id,
                                AuditCategory::Approval,
                                "agent.execute",
                                AuditDecision::Cancelled,
                                json!({}),
                            )
                            .await;
                        return Err(AgentError::Cancelled);
                    }
                    Err(PolicyError::ApprovalTimedOut) | Ok(ApprovalDecision::TimedOut) => {
                        let _ = self
                            .emit_audit(
                                &agent_id,
                                &execution_id,
                                AuditCategory::Approval,
                                "agent.execute",
                                AuditDecision::TimedOut,
                                json!({ "wait_timeout_ms": wait_timeout.as_millis() }),
                            )
                            .await;
                        return Err(AgentError::InvalidRequest("approval timed out".into()));
                    }
                    Err(PolicyError::ApprovalRejected(reason)) => {
                        let _ = self
                            .emit_audit(
                                &agent_id,
                                &execution_id,
                                AuditCategory::Approval,
                                "agent.execute",
                                AuditDecision::Rejected,
                                json!({ "reason": reason }),
                            )
                            .await;
                        return Err(AgentError::InvalidRequest(format!(
                            "approval rejected: {reason}"
                        )));
                    }
                    Err(err) => {
                        let _ = self
                            .emit_audit(
                                &agent_id,
                                &execution_id,
                                AuditCategory::Approval,
                                "agent.execute",
                                AuditDecision::Denied,
                                json!({ "error": err.to_string() }),
                            )
                            .await;
                        return Err(AgentError::InvalidRequest(format!(
                            "approval failed: {err}"
                        )));
                    }
                    Ok(ApprovalDecision::Rejected {
                        approver,
                        reason,
                        decided_at,
                    }) => {
                        let _ = self
                            .emit_audit(
                                &agent_id,
                                &execution_id,
                                AuditCategory::Approval,
                                "agent.execute",
                                AuditDecision::Rejected,
                                json!({
                                    "approver": approver,
                                    "reason": reason,
                                    "decided_at": decided_at,
                                }),
                            )
                            .await;
                        return Err(AgentError::InvalidRequest(format!(
                            "approval rejected by {approver}: {reason}"
                        )));
                    }
                    Ok(
                        ref decision @ ApprovalDecision::Approved {
                            ref approver,
                            ref comment,
                            decided_at,
                        },
                    ) => {
                        self.emit_pre_dispatch_audit(
                            &agent_id,
                            &execution_id,
                            AuditCategory::Approval,
                            "agent.execute",
                            AuditDecision::Approved,
                            json!({
                                "cached": false,
                                "approver": approver,
                                "comment": comment,
                                "decided_at": decided_at,
                            }),
                        )
                        .await?;
                        if let Some(key) = cache_key {
                            lock_mutex(&self.approved_idempotency_keys).insert(
                                key,
                                decision.clone(),
                                self.config.approval_cache_ttl,
                                self.config.approval_cache_max_entries,
                            );
                        }
                    }
                }
            }
        }

        let mut reservation = match self.budget.try_reserve_agent(
            &agent_id,
            self.config.estimated_input_tokens,
            self.config.estimated_output_tokens,
        ) {
            Ok(res) => res,
            Err(err) => {
                let _ = self
                    .emit_audit(
                        &agent_id,
                        &execution_id,
                        AuditCategory::Budget,
                        "agent.execute",
                        AuditDecision::Denied,
                        json!({ "error": err.to_string() }),
                    )
                    .await;
                return Err(AgentError::InvalidRequest(err.to_string()));
            }
        };

        if let Err(err) = self
            .emit_audit(
                &agent_id,
                &execution_id,
                AuditCategory::Execution,
                "agent.execute",
                AuditDecision::Allowed,
                json!({
                    "estimated_input_tokens": self.config.estimated_input_tokens,
                    "estimated_output_tokens": self.config.estimated_output_tokens,
                }),
            )
            .await
        {
            if self.config.fail_closed_on_audit_error {
                reservation.rollback();
                return Err(AgentError::InvalidRequest(format!(
                    "pre-dispatch audit failed: {err}"
                )));
            }
            tracing::warn!(error = %err, "pre-dispatch audit failed with fail_closed_on_audit_error=false");
        }

        if exec_cancel_token.is_cancelled() {
            reservation.rollback();
            let _ = self
                .emit_audit(
                    &agent_id,
                    &execution_id,
                    AuditCategory::Execution,
                    "agent.execute",
                    AuditDecision::Cancelled,
                    json!({ "phase": "pre_dispatch" }),
                )
                .await;
            return Err(AgentError::Cancelled);
        }

        reservation.mark_dispatched();
        let mut completion_guard = CompletionAuditGuard::new(
            Arc::clone(&self.audit_sink),
            agent_id.clone(),
            execution_id.clone(),
        );

        let inner_ctx = ExecutionContext {
            execution_id: ctx.execution_id,
            cancel_token: exec_cancel_token,
            timeout: ctx.timeout,
            event_tx: ctx.event_tx,
        };

        let result = self.inner.execute(request, inner_ctx).await;
        completion_guard.disarm();

        match result {
            Ok(resp) => {
                reservation.commit(resp.usage);
                let audit_decision = match resp.finish_reason {
                    FinishReason::Completed => AuditDecision::Succeeded,
                    FinishReason::Cancelled => AuditDecision::Cancelled,
                    FinishReason::TimedOut => AuditDecision::TimedOut,
                    FinishReason::Failed => AuditDecision::Failed,
                };
                if let Err(err) = self
                    .emit_audit(
                        &agent_id,
                        &execution_id,
                        AuditCategory::Execution,
                        "agent.execute",
                        audit_decision,
                        json!({ "usage": resp.usage }),
                    )
                    .await
                {
                    tracing::error!(error = %err, "post-execution audit failed");
                }
                Ok(resp)
            }
            Err(err) => {
                reservation.commit(None);
                let audit_decision = match &err {
                    AgentError::Cancelled => AuditDecision::Cancelled,
                    AgentError::TimedOut(_) => AuditDecision::TimedOut,
                    _ => AuditDecision::Failed,
                };
                if let Err(audit_err) = self
                    .emit_audit(
                        &agent_id,
                        &execution_id,
                        AuditCategory::Execution,
                        "agent.execute",
                        audit_decision,
                        json!({ "error": err.to_string() }),
                    )
                    .await
                {
                    tracing::error!(error = %audit_err, "post-execution failure audit failed");
                }
                Err(err)
            }
        }
    }

    async fn cancel(&self, execution_id: &ExecutionId) -> Result<(), AgentError> {
        let token = lock_mutex(&self.active_cancels).get(execution_id).cloned();
        let cancelled_locally = if let Some(token) = token {
            token.cancel();
            true
        } else {
            false
        };

        match self.inner.cancel(execution_id).await {
            Ok(()) => Ok(()),
            Err(AgentError::NotFound(_)) if cancelled_locally => Ok(()),
            Err(err) => Err(err),
        }
    }
}

fn lock_mutex<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
