//! Policy evaluation, human approval gates, token/cost budget control, and audit logging.

pub mod approval;
pub mod audit;
pub mod budget;
pub mod error;
pub mod governed_adapter;
pub mod policy;

pub use approval::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, InteractiveApprovalGate, StaticApprovalGate,
};
pub use audit::{
    AuditCategory, AuditDecision, AuditEvent, AuditSink, InMemoryAuditSink, JsonlAuditSink,
};
pub use budget::{
    BudgetConfig, BudgetLimits, BudgetReservation, BudgetTracker, BudgetUsage, CostModel,
};
pub use error::PolicyError;
pub use governed_adapter::{GovernanceConfig, GovernedAgentAdapter};
pub use policy::{
    PolicyAction, PolicyActionKind, PolicyDecision, PolicyEffect, PolicyEngine, PolicyEngineConfig,
    PolicyRule, RiskLevel,
};
