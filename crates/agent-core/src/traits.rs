use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::error::AgentError;
use crate::types::{
    AgentCapabilities, AgentId, AgentRequest, AgentResponse, ExecutionContext, ExecutionId,
};

#[async_trait::async_trait]
pub trait AgentAdapter: Send + Sync {
    fn capabilities(&self) -> AgentCapabilities;

    async fn execute(
        &self,
        request: AgentRequest,
        ctx: ExecutionContext,
    ) -> Result<AgentResponse, AgentError>;

    async fn cancel(&self, execution_id: &ExecutionId) -> Result<(), AgentError>;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReconcileReason {
    TimedOut,
    ForceTerminated,
    CancelFailed(String),
    Shutdown,
    Orphaned,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReconcileOutcome {
    ConfirmedStopped,
    Compensated(String),
    ManualInterventionRequired(String),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReconcileContext {
    pub execution_id: ExecutionId,
    pub agent_id: AgentId,
    pub idempotency_key: Option<String>,
    pub metadata: BTreeMap<String, serde_json::Value>,
    pub reason: ReconcileReason,
}

#[async_trait::async_trait]
pub trait Reconciler: Send + Sync {
    async fn reconcile(&self, ctx: ReconcileContext) -> Result<ReconcileOutcome, AgentError>;
}
