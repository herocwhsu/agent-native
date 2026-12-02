//! Axum HTTP/SSE control-plane API for the agent-native platform.

pub mod auth;
pub mod config;
pub mod metrics;
pub mod routes;
pub mod state;

pub use auth::BearerAuth;
pub use config::{ServerConfig, DEFAULT_QUEUE_NAME};
pub use metrics::{Metrics, MetricsGauges, PROMETHEUS_CONTENT_TYPE};
pub use routes::build_router;
pub use state::{
    A2aConnector, ActiveRuns, DefaultA2aConnector, RunSlot, ServerAuditLog, ServerState,
    WorkflowDispatcher,
};

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("invalid server config: {0}")]
    InvalidConfig(String),
    #[error("workflow dispatch capacity reached")]
    Capacity,
    #[error("workflow error: {0}")]
    Workflow(#[from] workflow_engine::WorkflowError),
    #[error("dispatch error: {0}")]
    Dispatch(String),
}
