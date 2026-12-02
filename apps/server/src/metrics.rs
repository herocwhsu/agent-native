use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};

pub const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

#[derive(Debug, Default)]
pub struct Metrics {
    http_requests: AtomicU64,
    auth_failures: AtomicU64,
    workflows_submitted: AtomicU64,
    workflows_rejected: AtomicU64,
    goals_submitted: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct MetricsGauges {
    pub active_workflows: usize,
    pub registered_agents: usize,
    pub sse_subscribers: usize,
    pub pending_approvals: usize,
}

impl Metrics {
    pub fn inc_http_requests(&self) {
        self.http_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_auth_failures(&self) {
        self.auth_failures.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_workflows_submitted(&self) {
        self.workflows_submitted.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_workflows_rejected(&self) {
        self.workflows_rejected.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_goals_submitted(&self) {
        self.goals_submitted.fetch_add(1, Ordering::Relaxed);
    }

    pub fn render(&self, gauges: MetricsGauges) -> String {
        let counters = [
            (
                "http_requests_total",
                "HTTP requests received.",
                &self.http_requests,
            ),
            (
                "auth_failures_total",
                "Rejected bearer token authentications.",
                &self.auth_failures,
            ),
            (
                "workflows_submitted_total",
                "Workflow runs accepted.",
                &self.workflows_submitted,
            ),
            (
                "workflows_rejected_total",
                "Workflow submissions rejected at capacity.",
                &self.workflows_rejected,
            ),
            (
                "goals_submitted_total",
                "Goal runs started.",
                &self.goals_submitted,
            ),
        ];
        let gauge_values = [
            (
                "active_workflows",
                "Workflow runs tracked by this process.",
                gauges.active_workflows,
            ),
            (
                "registered_agents",
                "Agents registered in the runtime.",
                gauges.registered_agents,
            ),
            (
                "sse_subscribers",
                "Connected SSE event subscribers.",
                gauges.sse_subscribers,
            ),
            (
                "pending_approvals",
                "Approval requests awaiting a decision.",
                gauges.pending_approvals,
            ),
        ];
        let mut out = String::new();
        for (name, help, value) in counters {
            write_metric(
                &mut out,
                name,
                help,
                "counter",
                value.load(Ordering::Relaxed),
            );
        }
        for (name, help, value) in gauge_values {
            write_metric(&mut out, name, help, "gauge", value as u64);
        }
        out
    }
}

fn write_metric(out: &mut String, name: &str, help: &str, kind: &str, value: u64) {
    let _ = writeln!(out, "# HELP agent_native_{name} {help}");
    let _ = writeln!(out, "# TYPE agent_native_{name} {kind}");
    let _ = writeln!(out, "agent_native_{name} {value}");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_prometheus_text_with_counters_and_gauges() {
        let metrics = Metrics::default();
        metrics.inc_http_requests();
        metrics.inc_http_requests();
        metrics.inc_auth_failures();
        metrics.inc_workflows_submitted();
        metrics.inc_workflows_rejected();
        metrics.inc_goals_submitted();
        let text = metrics.render(MetricsGauges {
            active_workflows: 3,
            registered_agents: 2,
            sse_subscribers: 1,
            pending_approvals: 4,
        });
        for line in [
            "# TYPE agent_native_http_requests_total counter",
            "agent_native_http_requests_total 2",
            "agent_native_auth_failures_total 1",
            "agent_native_workflows_submitted_total 1",
            "agent_native_workflows_rejected_total 1",
            "agent_native_goals_submitted_total 1",
            "# TYPE agent_native_active_workflows gauge",
            "agent_native_active_workflows 3",
            "agent_native_registered_agents 2",
            "agent_native_sse_subscribers 1",
            "agent_native_pending_approvals 4",
        ] {
            assert!(
                text.lines().any(|l| l == line),
                "missing `{line}` in:\n{text}"
            );
        }
        assert!(text.ends_with('\n'));
        let help = text.lines().filter(|l| l.starts_with("# HELP ")).count();
        assert_eq!(help, 9);
    }
}
