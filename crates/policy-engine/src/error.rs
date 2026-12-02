#[derive(thiserror::Error, Clone, Debug, PartialEq, Eq)]
pub enum PolicyError {
    #[error("policy denied: {0}")]
    Denied(String),
    #[error("approval rejected: {0}")]
    ApprovalRejected(String),
    #[error("approval timed out")]
    ApprovalTimedOut,
    #[error("budget exceeded: {0}")]
    BudgetExceeded(String),
    #[error("audit failed: {0}")]
    AuditFailed(String),
    #[error("invalid config: {0}")]
    InvalidConfig(String),
    #[error("cancelled")]
    Cancelled,
}
