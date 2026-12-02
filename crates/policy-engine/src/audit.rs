use std::collections::VecDeque;
use std::io::SeekFrom;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use agent_core::{AgentId, ExecutionId};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::Mutex as AsyncMutex;

use crate::error::PolicyError;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AuditCategory {
    Policy,
    Approval,
    Budget,
    Execution,
    Tool,
    Sandbox,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AuditDecision {
    Allowed,
    Denied,
    RequireApproval,
    Approved,
    Rejected,
    TimedOut,
    Succeeded,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AuditEvent {
    pub seq: u64,
    pub timestamp: DateTime<Utc>,
    pub actor_agent_id: AgentId,
    pub execution_id: ExecutionId,
    pub category: AuditCategory,
    pub action: String,
    pub decision: AuditDecision,
    pub details: serde_json::Value,
}

#[async_trait::async_trait]
pub trait AuditSink: Send + Sync {
    async fn record(&self, event: AuditEvent) -> Result<(), PolicyError>;
}

struct InMemoryAuditState {
    next_seq: u64,
    events: VecDeque<AuditEvent>,
}

/// Bounded in-memory audit sink (drops oldest entries once `max_events` is reached).
/// Use `JsonlAuditSink` for unbounded crash-durable audit logs.
#[derive(Clone)]
pub struct InMemoryAuditSink {
    max_events: usize,
    state: Arc<Mutex<InMemoryAuditState>>,
}

impl std::fmt::Debug for InMemoryAuditSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = lock_mutex(&self.state);
        f.debug_struct("InMemoryAuditSink")
            .field("max_events", &self.max_events)
            .field("len", &state.events.len())
            .field("next_seq", &state.next_seq)
            .finish()
    }
}

impl InMemoryAuditSink {
    pub fn try_new(max_events: usize) -> Result<Self, PolicyError> {
        if max_events == 0 {
            return Err(PolicyError::InvalidConfig(
                "InMemoryAuditSink max_events must be >= 1".into(),
            ));
        }
        Ok(Self {
            max_events,
            state: Arc::new(Mutex::new(InMemoryAuditState {
                next_seq: 1,
                events: VecDeque::with_capacity(max_events.min(1024)),
            })),
        })
    }

    pub fn events(&self) -> Vec<AuditEvent> {
        lock_mutex(&self.state).events.iter().cloned().collect()
    }
}

#[async_trait::async_trait]
impl AuditSink for InMemoryAuditSink {
    async fn record(&self, mut event: AuditEvent) -> Result<(), PolicyError> {
        let mut state = lock_mutex(&self.state);
        event.seq = state.next_seq;
        state.next_seq = state.next_seq.saturating_add(1);
        if state.events.len() >= self.max_events {
            state.events.pop_front();
        }
        state.events.push_back(event);
        Ok(())
    }
}

struct JsonlAuditState {
    file: File,
    next_seq: u64,
}

#[derive(Clone)]
pub struct JsonlAuditSink {
    path: PathBuf,
    state: Arc<AsyncMutex<JsonlAuditState>>,
}

impl std::fmt::Debug for JsonlAuditSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JsonlAuditSink")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl JsonlAuditSink {
    pub async fn try_open(path: impl Into<PathBuf>) -> Result<Self, PolicyError> {
        let path = path.into();
        let mut opts = OpenOptions::new();
        opts.create(true).read(true).append(true);
        #[cfg(unix)]
        {
            opts.mode(0o600);
        }

        let mut file = opts.open(&path).await.map_err(|e| {
            PolicyError::AuditFailed(format!("failed to open {}: {e}", path.display()))
        })?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let perms = std::fs::Permissions::from_mode(0o600);
            file.set_permissions(perms).await.map_err(|e| {
                PolicyError::AuditFailed(format!("failed to chmod {}: {e}", path.display()))
            })?;
        }

        file.seek(SeekFrom::Start(0)).await.map_err(|e| {
            PolicyError::AuditFailed(format!("failed to seek {}: {e}", path.display()))
        })?;

        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).await.map_err(|e| {
            PolicyError::AuditFailed(format!("failed to read {}: {e}", path.display()))
        })?;

        if bytes.last().is_some_and(|b| *b != b'\n') {
            let keep = bytes
                .iter()
                .rposition(|b| *b == b'\n')
                .map_or(0, |idx| idx + 1);
            file.set_len(keep as u64).await.map_err(|e| {
                PolicyError::AuditFailed(format!("failed to truncate {}: {e}", path.display()))
            })?;
            file.sync_data().await.map_err(|e| {
                PolicyError::AuditFailed(format!("failed to sync {}: {e}", path.display()))
            })?;
            bytes.truncate(keep);
        }

        let next_seq = bytes
            .split(|b| *b == b'\n')
            .filter_map(|line| serde_json::from_slice::<AuditEvent>(line).ok())
            .map(|event| event.seq)
            .max()
            .map_or(1, |max| max.saturating_add(1));

        Ok(Self {
            path,
            state: Arc::new(AsyncMutex::new(JsonlAuditState { file, next_seq })),
        })
    }

    pub fn path(&self) -> &PathBuf {
        &self.path
    }
}

#[async_trait::async_trait]
impl AuditSink for JsonlAuditSink {
    async fn record(&self, mut event: AuditEvent) -> Result<(), PolicyError> {
        let mut guard = self.state.lock().await;
        event.seq = guard.next_seq;
        let mut encoded = serde_json::to_vec(&event).map_err(|e| {
            PolicyError::AuditFailed(format!("failed to serialize audit event: {e}"))
        })?;
        encoded.push(b'\n');

        guard
            .file
            .write_all(&encoded)
            .await
            .map_err(|e| PolicyError::AuditFailed(format!("failed to write audit event: {e}")))?;
        guard
            .file
            .sync_data()
            .await
            .map_err(|e| PolicyError::AuditFailed(format!("failed to sync audit log: {e}")))?;

        guard.next_seq = guard.next_seq.saturating_add(1);
        Ok(())
    }
}

fn lock_mutex<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
