//! Thread-safe agent registration and capability discovery.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, RwLock};

use agent_core::{AgentAdapter, AgentCapabilities, AgentError, AgentId};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CapabilityFilter {
    pub tag: Option<String>,
    pub requires_streaming: bool,
    pub requires_cancellation: bool,
    pub requires_tools: bool,
}

impl CapabilityFilter {
    fn matches(&self, caps: &AgentCapabilities) -> bool {
        if let Some(tag) = &self.tag {
            if !caps.tags.iter().any(|t| t == tag) {
                return false;
            }
        }
        if self.requires_streaming && !caps.supports_streaming {
            return false;
        }
        if self.requires_cancellation && !caps.supports_cancellation {
            return false;
        }
        if self.requires_tools && !caps.supports_tools {
            return false;
        }
        true
    }
}

#[derive(Clone, Default)]
pub struct AgentRegistry {
    adapters: Arc<RwLock<HashMap<AgentId, Arc<dyn AgentAdapter>>>>,
}

impl fmt::Debug for AgentRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = self
            .adapters
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len();
        f.debug_struct("AgentRegistry")
            .field("adapter_count", &count)
            .finish_non_exhaustive()
    }
}

impl AgentRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, adapter: Arc<dyn AgentAdapter>) -> Result<(), AgentError> {
        let agent_id = adapter.capabilities().agent_id;
        let mut guard = self.adapters.write().unwrap_or_else(|e| e.into_inner());
        match guard.entry(agent_id) {
            Entry::Occupied(entry) => Err(AgentError::InvalidRequest(format!(
                "agent '{}' is already registered",
                entry.key()
            ))),
            Entry::Vacant(entry) => {
                entry.insert(adapter);
                Ok(())
            }
        }
    }

    pub fn upsert(&self, adapter: Arc<dyn AgentAdapter>) {
        let agent_id = adapter.capabilities().agent_id;
        let mut guard = self.adapters.write().unwrap_or_else(|e| e.into_inner());
        guard.insert(agent_id, adapter);
    }

    pub fn unregister(&self, id: &AgentId) -> Result<Arc<dyn AgentAdapter>, AgentError> {
        let mut guard = self.adapters.write().unwrap_or_else(|e| e.into_inner());
        guard
            .remove(id)
            .ok_or_else(|| AgentError::NotFound(format!("agent '{id}'")))
    }

    pub fn get(&self, id: &AgentId) -> Result<Arc<dyn AgentAdapter>, AgentError> {
        let guard = self.adapters.read().unwrap_or_else(|e| e.into_inner());
        guard
            .get(id)
            .cloned()
            .ok_or_else(|| AgentError::NotFound(format!("agent '{id}'")))
    }

    pub fn list_capabilities(&self) -> Vec<AgentCapabilities> {
        // Snapshot Arcs before invoking adapter.capabilities() so no registry lock is held across trait calls.
        let adapters: Vec<Arc<dyn AgentAdapter>> = {
            let guard = self.adapters.read().unwrap_or_else(|e| e.into_inner());
            guard.values().cloned().collect()
        };
        adapters.into_iter().map(|a| a.capabilities()).collect()
    }

    pub fn find_matching(&self, filter: &CapabilityFilter) -> Vec<AgentCapabilities> {
        self.list_capabilities()
            .into_iter()
            .filter(|caps| filter.matches(caps))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use agent_core::mock::MockAgentAdapter;

    use super::*;

    #[test]
    fn recovers_from_poisoned_rwlock() {
        let registry = AgentRegistry::new();
        let adapter: Arc<dyn AgentAdapter> = Arc::new(MockAgentAdapter::new("poison-survivor"));
        registry.register(Arc::clone(&adapter)).unwrap();

        let poisoned = Arc::clone(&registry.adapters);
        let _ = std::thread::spawn(move || {
            let _guard = poisoned.write().unwrap();
            panic!("poison lock intentionally");
        })
        .join();

        assert!(registry.adapters.is_poisoned());
        assert!(registry.get(&AgentId::new("poison-survivor")).is_ok());
        assert_eq!(registry.list_capabilities().len(), 1);
    }
}
