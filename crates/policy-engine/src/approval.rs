use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use agent_core::{AgentId, ExecutionId};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::error::PolicyError;
use crate::policy::PolicyAction;

const DEFAULT_MAX_PENDING: usize = 1024;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ApprovalRequest {
    pub request_id: String,
    pub idempotency_key: Option<String>,
    pub actor_agent_id: AgentId,
    pub execution_id: ExecutionId,
    pub action: PolicyAction,
    pub reason: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ApprovalDecision {
    Approved {
        approver: String,
        comment: Option<String>,
        decided_at: DateTime<Utc>,
    },
    Rejected {
        approver: String,
        reason: String,
        decided_at: DateTime<Utc>,
    },
    TimedOut,
}

#[async_trait::async_trait]
pub trait ApprovalGate: Send + Sync {
    async fn request_approval(
        &self,
        req: ApprovalRequest,
        timeout: Duration,
        cancel: Option<CancellationToken>,
    ) -> Result<ApprovalDecision, PolicyError>;
}

#[derive(Clone, Debug)]
enum StaticDecisionMode {
    Approve { approver: String },
    Reject { approver: String, reason: String },
}

#[derive(Clone, Debug)]
pub struct StaticApprovalGate {
    mode: StaticDecisionMode,
}

impl StaticApprovalGate {
    pub fn always_approve(approver: impl Into<String>) -> Self {
        Self {
            mode: StaticDecisionMode::Approve {
                approver: approver.into(),
            },
        }
    }

    pub fn always_reject(approver: impl Into<String>, reason: impl Into<String>) -> Self {
        Self {
            mode: StaticDecisionMode::Reject {
                approver: approver.into(),
                reason: reason.into(),
            },
        }
    }
}

#[async_trait::async_trait]
impl ApprovalGate for StaticApprovalGate {
    async fn request_approval(
        &self,
        _req: ApprovalRequest,
        _timeout: Duration,
        cancel: Option<CancellationToken>,
    ) -> Result<ApprovalDecision, PolicyError> {
        if cancel.as_ref().is_some_and(CancellationToken::is_cancelled) {
            return Err(PolicyError::Cancelled);
        }
        Ok(match &self.mode {
            StaticDecisionMode::Approve { approver } => ApprovalDecision::Approved {
                approver: approver.clone(),
                comment: None,
                decided_at: Utc::now(),
            },
            StaticDecisionMode::Reject { approver, reason } => ApprovalDecision::Rejected {
                approver: approver.clone(),
                reason: reason.clone(),
                decided_at: Utc::now(),
            },
        })
    }
}

struct PendingEntry {
    token: u64,
    request: ApprovalRequest,
    tx: oneshot::Sender<ApprovalDecision>,
}

struct PendingState {
    next_token: u64,
    entries: HashMap<String, PendingEntry>,
}

struct PendingEntryGuard {
    state: Arc<Mutex<PendingState>>,
    request_id: String,
    token: u64,
}

impl Drop for PendingEntryGuard {
    fn drop(&mut self) {
        let mut state = lock_mutex(&self.state);
        if state
            .entries
            .get(&self.request_id)
            .is_some_and(|entry| entry.token == self.token)
        {
            state.entries.remove(&self.request_id);
        }
    }
}

#[derive(Clone)]
pub struct InteractiveApprovalGate {
    max_pending: usize,
    state: Arc<Mutex<PendingState>>,
}

impl std::fmt::Debug for InteractiveApprovalGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let pending_count = lock_mutex(&self.state).entries.len();
        f.debug_struct("InteractiveApprovalGate")
            .field("max_pending", &self.max_pending)
            .field("pending_count", &pending_count)
            .finish()
    }
}

impl Default for InteractiveApprovalGate {
    fn default() -> Self {
        Self::try_new(DEFAULT_MAX_PENDING).expect("default max_pending is non-zero")
    }
}

impl InteractiveApprovalGate {
    pub fn try_new(max_pending: usize) -> Result<Self, PolicyError> {
        if max_pending == 0 {
            return Err(PolicyError::InvalidConfig(
                "interactive approval gate max_pending must be >= 1".into(),
            ));
        }
        Ok(Self {
            max_pending,
            state: Arc::new(Mutex::new(PendingState {
                next_token: 1,
                entries: HashMap::new(),
            })),
        })
    }

    pub fn list_pending(&self) -> Vec<ApprovalRequest> {
        let state = lock_mutex(&self.state);
        let mut items: Vec<(u64, ApprovalRequest)> = state
            .entries
            .values()
            .map(|entry| (entry.token, entry.request.clone()))
            .collect();
        items.sort_by_key(|(token, _)| *token);
        items.into_iter().map(|(_, req)| req).collect()
    }

    pub fn decide(&self, request_id: &str, decision: ApprovalDecision) -> Result<(), PolicyError> {
        match &decision {
            ApprovalDecision::Approved { approver, .. }
            | ApprovalDecision::Rejected { approver, .. } => {
                if approver.trim().is_empty() {
                    return Err(PolicyError::InvalidConfig(
                        "approval decision approver must not be empty".into(),
                    ));
                }
            }
            ApprovalDecision::TimedOut => {
                return Err(PolicyError::InvalidConfig(
                    "decide() cannot submit TimedOut decision".into(),
                ));
            }
        }

        let entry = {
            let mut state = lock_mutex(&self.state);
            state.entries.remove(request_id).ok_or_else(|| {
                PolicyError::InvalidConfig(format!(
                    "approval request '{request_id}' not found or already closed"
                ))
            })?
        };

        entry.tx.send(decision).map_err(|_| {
            PolicyError::InvalidConfig(format!(
                "approval request '{request_id}' waiter dropped before decision"
            ))
        })
    }
}

#[async_trait::async_trait]
impl ApprovalGate for InteractiveApprovalGate {
    async fn request_approval(
        &self,
        req: ApprovalRequest,
        timeout: Duration,
        cancel: Option<CancellationToken>,
    ) -> Result<ApprovalDecision, PolicyError> {
        if cancel.as_ref().is_some_and(CancellationToken::is_cancelled) {
            return Err(PolicyError::Cancelled);
        }
        if req.request_id.trim().is_empty() {
            return Err(PolicyError::InvalidConfig(
                "approval request_id must not be empty".into(),
            ));
        }

        let (tx, rx) = oneshot::channel();
        let request_id = req.request_id.clone();
        let token = {
            let mut state = lock_mutex(&self.state);
            if state.entries.contains_key(&request_id) {
                return Err(PolicyError::InvalidConfig(format!(
                    "duplicate pending approval request_id: {request_id}"
                )));
            }
            if state.entries.len() >= self.max_pending {
                return Err(PolicyError::Denied("approval queue is full".into()));
            }
            let token = state.next_token;
            state.next_token = state.next_token.wrapping_add(1);
            state.entries.insert(
                request_id.clone(),
                PendingEntry {
                    token,
                    request: req,
                    tx,
                },
            );
            token
        };

        let _guard = PendingEntryGuard {
            state: Arc::clone(&self.state),
            request_id,
            token,
        };

        if timeout.is_zero() {
            if cancel.as_ref().is_some_and(CancellationToken::is_cancelled) {
                return Err(PolicyError::Cancelled);
            }
            return Ok(ApprovalDecision::TimedOut);
        }

        let outcome = tokio::select! {
            biased;
            _ = wait_cancel(&cancel) => Err(PolicyError::Cancelled),
            _ = tokio::time::sleep(timeout) => Ok(ApprovalDecision::TimedOut),
            res = rx => match res {
                Ok(decision) => Ok(decision),
                Err(_) => Err(PolicyError::InvalidConfig(
                    "approval gate dropped while waiting".into(),
                )),
            },
        };

        if cancel.as_ref().is_some_and(CancellationToken::is_cancelled) {
            return Err(PolicyError::Cancelled);
        }

        outcome
    }
}

async fn wait_cancel(cancel: &Option<CancellationToken>) {
    match cancel {
        Some(token) => token.cancelled().await,
        None => std::future::pending::<()>().await,
    }
}

fn lock_mutex<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
