//! Unified agent runtime wiring registry, supervisor, and event bus.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use agent_core::{
    AgentAdapter, AgentError, AgentEvent, AgentId, AgentRequest, AgentResponse, ExecutionId,
    Reconciler,
};
use agent_event_bus::EventBus;
use agent_registry::AgentRegistry;
pub use agent_supervisor::{AgentSupervisor, ExecutionHandle, ExecutionOptions, SupervisorConfig};
use tokio::sync::{broadcast, mpsc};
use tokio_util::task::TaskTracker;

pub const EXECUTION_EVENT_BUFFER: usize = 256;
const BRIDGE_FLUSH_TIMEOUT: Duration = Duration::from_millis(250);
const MIN_SHUTDOWN_BRIDGE_DRAIN: Duration = Duration::from_millis(50);

#[derive(Clone, Debug)]
pub struct AgentRuntimeConfig {
    pub supervisor: SupervisorConfig,
    pub event_bus_capacity: usize,
}

impl Default for AgentRuntimeConfig {
    fn default() -> Self {
        Self {
            supervisor: SupervisorConfig::default(),
            event_bus_capacity: 1024,
        }
    }
}

pub struct AgentRuntime {
    registry: AgentRegistry,
    supervisor: AgentSupervisor,
    event_bus: EventBus,
    bridge_tracker: TaskTracker,
}

impl fmt::Debug for AgentRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentRuntime")
            .field("registry", &self.registry)
            .field("supervisor", &self.supervisor)
            .field("event_bus", &self.event_bus)
            .field("bridge_count", &self.bridge_tracker.len())
            .finish_non_exhaustive()
    }
}

impl Default for AgentRuntime {
    fn default() -> Self {
        Self::new(AgentRuntimeConfig::default())
    }
}

impl AgentRuntime {
    pub fn try_new(config: AgentRuntimeConfig) -> Result<Self, AgentError> {
        let supervisor = AgentSupervisor::try_new(config.supervisor)?;
        let event_bus = EventBus::new(config.event_bus_capacity);
        Ok(Self {
            registry: AgentRegistry::new(),
            supervisor,
            event_bus,
            bridge_tracker: TaskTracker::new(),
        })
    }

    pub fn new(config: AgentRuntimeConfig) -> Self {
        Self::try_new(config).expect("invalid runtime config")
    }

    pub fn with_reconciler(mut self, reconciler: Arc<dyn Reconciler>) -> Self {
        self.supervisor = self.supervisor.with_reconciler(reconciler);
        self
    }

    pub fn register_adapter(&self, adapter: Arc<dyn AgentAdapter>) -> Result<(), AgentError> {
        self.registry.register(adapter)
    }

    pub fn registry(&self) -> &AgentRegistry {
        &self.registry
    }

    pub fn supervisor(&self) -> &AgentSupervisor {
        &self.supervisor
    }

    pub fn active_count(&self) -> usize {
        self.supervisor.active_count()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<AgentEvent> {
        self.event_bus.subscribe()
    }

    pub async fn execute(
        &self,
        agent_id: &AgentId,
        request: AgentRequest,
        timeout_override: Option<Duration>,
    ) -> Result<AgentResponse, AgentError> {
        self.execute_with_options(
            agent_id,
            request,
            ExecutionOptions {
                timeout_override,
                parent_cancel_token: None,
            },
        )
        .await
    }

    pub async fn execute_with_options(
        &self,
        agent_id: &AgentId,
        request: AgentRequest,
        options: ExecutionOptions,
    ) -> Result<AgentResponse, AgentError> {
        let adapter = self.registry.get(agent_id)?;
        let (tx, rx) = mpsc::channel(EXECUTION_EVENT_BUFFER);
        let bridge_handle = self.spawn_bridge(rx);
        let result = self
            .supervisor
            .execute_with_options(adapter, request, Some(tx), options)
            .await;
        let _ = tokio::time::timeout(BRIDGE_FLUSH_TIMEOUT, bridge_handle).await;
        result
    }

    pub fn spawn(
        &self,
        agent_id: &AgentId,
        request: AgentRequest,
        timeout_override: Option<Duration>,
    ) -> Result<ExecutionHandle, AgentError> {
        self.spawn_with_options(
            agent_id,
            request,
            ExecutionOptions {
                timeout_override,
                parent_cancel_token: None,
            },
        )
    }

    pub fn spawn_with_options(
        &self,
        agent_id: &AgentId,
        request: AgentRequest,
        options: ExecutionOptions,
    ) -> Result<ExecutionHandle, AgentError> {
        let adapter = self.registry.get(agent_id)?;
        let (tx, rx) = mpsc::channel(EXECUTION_EVENT_BUFFER);
        let _bridge_handle = self.spawn_bridge(rx);
        self.supervisor
            .spawn_with_options(adapter, request, Some(tx), options)
    }

    pub async fn cancel(
        &self,
        execution_id: &ExecutionId,
        reason: impl Into<String>,
    ) -> Result<(), AgentError> {
        self.supervisor.cancel(execution_id, reason).await
    }

    pub async fn shutdown(&self, drain_timeout: Duration) -> Result<(), AgentError> {
        let deadline = tokio::time::Instant::now() + drain_timeout;
        let supervisor_res = self.supervisor.shutdown(drain_timeout).await;
        self.bridge_tracker.close();

        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        // Always give event bridges a short minimum window to flush terminal/reconcile events.
        let bridge_wait_timeout = remaining.max(MIN_SHUTDOWN_BRIDGE_DRAIN);
        let bridge_timed_out =
            tokio::time::timeout(bridge_wait_timeout, self.bridge_tracker.wait())
                .await
                .is_err();

        supervisor_res?;
        if bridge_timed_out {
            return Err(AgentError::TimedOut(drain_timeout));
        }
        Ok(())
    }

    fn spawn_bridge(&self, rx: mpsc::Receiver<AgentEvent>) -> tokio::task::JoinHandle<()> {
        let event_bus = self.event_bus.clone();
        self.bridge_tracker.spawn(async move {
            let _ = event_bus.spawn_mpsc_bridge(rx).await;
        })
    }
}
