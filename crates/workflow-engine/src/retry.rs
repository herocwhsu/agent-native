use std::time::Duration;

use agent_core::AgentError;
use serde::{Deserialize, Serialize};

use crate::error::WorkflowError;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub backoff_multiplier: f64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(2),
            backoff_multiplier: 2.0,
        }
    }
}

impl RetryPolicy {
    pub fn validate(&self) -> Result<(), WorkflowError> {
        if self.max_attempts == 0 {
            return Err(WorkflowError::InvalidGraph(
                "retry policy max_attempts must be >= 1".into(),
            ));
        }
        if !self.backoff_multiplier.is_finite() || self.backoff_multiplier < 1.0 {
            return Err(WorkflowError::InvalidGraph(
                "retry policy backoff_multiplier must be finite and >= 1.0".into(),
            ));
        }
        Ok(())
    }

    pub fn backoff_for_attempt(&self, attempt: u32) -> Duration {
        let max_secs = self.max_backoff.as_secs_f64();
        if !max_secs.is_finite() || max_secs <= 0.0 {
            return Duration::ZERO;
        }
        let initial_secs = self.initial_backoff.as_secs_f64();
        if !initial_secs.is_finite() || initial_secs <= 0.0 {
            return Duration::ZERO;
        }
        let mult = if self.backoff_multiplier.is_finite() && self.backoff_multiplier >= 1.0 {
            self.backoff_multiplier
        } else {
            1.0
        };
        let exp = i32::try_from(attempt.saturating_sub(1)).unwrap_or(i32::MAX);
        let scaled = initial_secs * mult.powi(exp);
        if !scaled.is_finite() || scaled >= max_secs {
            return self.max_backoff;
        }
        Duration::from_secs_f64(scaled.max(0.0))
    }

    pub fn should_retry(
        &self,
        attempt: u32,
        err: &AgentError,
        confirms_remote_cancel: bool,
    ) -> bool {
        if attempt >= self.max_attempts || !err.is_retryable() {
            return false;
        }
        if matches!(err, AgentError::TimedOut(_)) && !confirms_remote_cancel {
            return false;
        }
        true
    }
}
