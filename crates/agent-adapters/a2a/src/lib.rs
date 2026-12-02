//! A2A v0.1 remote agent adapter.

mod adapter;
mod config;
mod protocol;
mod ssrf;

pub use adapter::A2aAdapter;
pub use config::{
    A2aAdapterConfig, SsrfPolicy, MAX_AGENT_CARD_BYTES, MAX_ERROR_BODY_BYTES,
    MAX_PENDING_REMOTE_CANCELS, MAX_POLL_COUNT, MAX_RPC_RESPONSE_BYTES, MAX_SSE_EVENT_BYTES,
    MIN_POLL_INTERVAL,
};
pub use protocol::{
    A2aAgentCard, A2aArtifact, A2aCapabilities, A2aMessage, A2aPart, A2aSkill, A2aStreamResult,
    A2aTask, A2aTaskState, A2aTaskStatus, JsonRpcRequest, JsonRpcResponse,
};
pub use ssrf::{is_blocked_host, is_blocked_ip, validate_url, SsrfDnsResolver};
