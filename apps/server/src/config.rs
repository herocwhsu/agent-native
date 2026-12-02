use std::fmt;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use agent_adapter_a2a::SsrfPolicy;

use crate::ServerError;

pub const DEFAULT_QUEUE_NAME: &str = "agent_native_workflows";

#[derive(Clone)]
pub struct ServerConfig {
    pub bind_addr: SocketAddr,
    pub queue_name: String,
    pub api_token: Option<String>,
    pub protect_metrics: bool,
    pub max_request_body_bytes: usize,
    pub max_graph_nodes: usize,
    pub max_graph_edges: usize,
    pub max_goal_timeout: Duration,
    pub max_workflow_wait_timeout: Duration,
    pub ssrf_policy: SsrfPolicy,
    pub sse_buffer_capacity: usize,
    pub max_sse_subscribers: usize,
    pub max_audit_query_limit: usize,
    pub max_tracked_workflows: usize,
    pub max_record_bytes: usize,
    pub max_concurrent_record_builds: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 8080)),
            queue_name: DEFAULT_QUEUE_NAME.to_owned(),
            api_token: None,
            protect_metrics: false,
            max_request_body_bytes: 1_048_576,
            max_graph_nodes: 256,
            max_graph_edges: 1024,
            max_goal_timeout: Duration::from_secs(300),
            max_workflow_wait_timeout: Duration::from_secs(300),
            ssrf_policy: SsrfPolicy::strict(),
            sse_buffer_capacity: 256,
            max_sse_subscribers: 128,
            max_audit_query_limit: 500,
            max_tracked_workflows: 4096,
            max_record_bytes: 32 * 1024 * 1024,
            max_concurrent_record_builds: 2,
        }
    }
}

impl ServerConfig {
    pub fn validate(&self) -> Result<(), ServerError> {
        if self
            .api_token
            .as_deref()
            .is_some_and(|token| token.trim().is_empty())
        {
            return Err(invalid("api_token must not be empty when set"));
        }
        if self.queue_name.trim().is_empty() {
            return Err(invalid("queue_name must not be empty"));
        }
        let limits = [
            ("max_request_body_bytes", self.max_request_body_bytes),
            ("max_graph_nodes", self.max_graph_nodes),
            ("max_graph_edges", self.max_graph_edges),
            ("sse_buffer_capacity", self.sse_buffer_capacity),
            ("max_sse_subscribers", self.max_sse_subscribers),
            ("max_audit_query_limit", self.max_audit_query_limit),
            ("max_tracked_workflows", self.max_tracked_workflows),
            ("max_record_bytes", self.max_record_bytes),
            (
                "max_concurrent_record_builds",
                self.max_concurrent_record_builds,
            ),
        ];
        if let Some((name, _)) = limits.iter().find(|(_, value)| *value == 0) {
            return Err(invalid(&format!("{name} must be at least 1")));
        }
        let timeouts = [
            ("max_goal_timeout", self.max_goal_timeout),
            ("max_workflow_wait_timeout", self.max_workflow_wait_timeout),
        ];
        if let Some((name, _)) = timeouts.iter().find(|(_, value)| value.is_zero()) {
            return Err(invalid(&format!("{name} must be non-zero")));
        }
        Ok(())
    }
}

impl fmt::Debug for ServerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerConfig")
            .field("bind_addr", &self.bind_addr)
            .field("queue_name", &self.queue_name)
            .field("api_token", &self.api_token.as_ref().map(|_| "[REDACTED]"))
            .field("protect_metrics", &self.protect_metrics)
            .field("max_request_body_bytes", &self.max_request_body_bytes)
            .field("max_graph_nodes", &self.max_graph_nodes)
            .field("max_graph_edges", &self.max_graph_edges)
            .field("max_goal_timeout", &self.max_goal_timeout)
            .field("max_workflow_wait_timeout", &self.max_workflow_wait_timeout)
            .field("ssrf_policy", &self.ssrf_policy)
            .field("sse_buffer_capacity", &self.sse_buffer_capacity)
            .field("max_sse_subscribers", &self.max_sse_subscribers)
            .field("max_audit_query_limit", &self.max_audit_query_limit)
            .field("max_tracked_workflows", &self.max_tracked_workflows)
            .field("max_record_bytes", &self.max_record_bytes)
            .field(
                "max_concurrent_record_builds",
                &self.max_concurrent_record_builds,
            )
            .finish()
    }
}

fn invalid(message: &str) -> ServerError {
    ServerError::InvalidConfig(message.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rejects(mutate: impl FnOnce(&mut ServerConfig), needle: &str) {
        let mut config = ServerConfig::default();
        mutate(&mut config);
        let error = config.validate().expect_err(needle).to_string();
        assert!(error.contains(needle), "{error} should mention {needle}");
    }

    #[test]
    fn defaults_are_valid_and_ssrf_strict() {
        let config = ServerConfig::default();
        config.validate().unwrap();
        assert_eq!(config.ssrf_policy, SsrfPolicy::strict());
        assert_eq!(config.bind_addr, "127.0.0.1:8080".parse().unwrap());
        assert_eq!(config.queue_name, "agent_native_workflows");
        assert_eq!(config.max_request_body_bytes, 1_048_576);
        assert_eq!(config.max_record_bytes, 32 * 1024 * 1024);
        assert_eq!(config.max_concurrent_record_builds, 2);
        assert!(!config.protect_metrics);
    }

    #[test]
    fn validate_rejects_empty_token_queue_and_zero_limits() {
        rejects(|c| c.api_token = Some(String::new()), "api_token");
        rejects(|c| c.queue_name = "  ".into(), "queue_name");
        rejects(|c| c.max_request_body_bytes = 0, "max_request_body_bytes");
        rejects(|c| c.max_graph_nodes = 0, "max_graph_nodes");
        rejects(|c| c.max_graph_edges = 0, "max_graph_edges");
        rejects(|c| c.max_goal_timeout = Duration::ZERO, "max_goal_timeout");
        rejects(
            |c| c.max_workflow_wait_timeout = Duration::ZERO,
            "max_workflow_wait_timeout",
        );
        rejects(|c| c.sse_buffer_capacity = 0, "sse_buffer_capacity");
        rejects(|c| c.max_sse_subscribers = 0, "max_sse_subscribers");
        rejects(|c| c.max_audit_query_limit = 0, "max_audit_query_limit");
        rejects(|c| c.max_tracked_workflows = 0, "max_tracked_workflows");
        rejects(|c| c.max_record_bytes = 0, "max_record_bytes");
        rejects(
            |c| c.max_concurrent_record_builds = 0,
            "max_concurrent_record_builds",
        );
    }

    #[test]
    fn debug_redacts_api_token() {
        let config = ServerConfig {
            api_token: Some("super-secret-token".into()),
            ..ServerConfig::default()
        };
        let debug = format!("{config:?}");
        assert!(!debug.contains("super-secret-token"));
        assert!(debug.contains("[REDACTED]"));
        assert!(debug.contains("max_tracked_workflows"));
        assert!(debug.contains("max_record_bytes"));
        assert!(debug.contains("max_concurrent_record_builds"));
    }
}
