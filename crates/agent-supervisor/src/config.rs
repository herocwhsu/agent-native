use std::time::Duration;

use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct SupervisorConfig {
    pub max_concurrency: usize,
    pub default_timeout: Duration,
    pub grace_period: Duration,
    pub reconcile_timeout: Duration,
    pub abort_drain_timeout: Duration,
}

impl Default for SupervisorConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 8,
            default_timeout: Duration::from_secs(300),
            grace_period: Duration::from_secs(5),
            reconcile_timeout: Duration::from_secs(5),
            abort_drain_timeout: Duration::from_millis(250),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct ExecutionOptions {
    pub timeout_override: Option<Duration>,
    pub parent_cancel_token: Option<CancellationToken>,
}
