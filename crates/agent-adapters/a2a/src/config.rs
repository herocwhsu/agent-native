use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use agent_core::AgentId;

pub const MIN_POLL_INTERVAL: Duration = Duration::from_millis(50);
pub const MAX_POLL_COUNT: u32 = 120;
pub const MAX_AGENT_CARD_BYTES: usize = 256 * 1024;
pub const MAX_RPC_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_SSE_EVENT_BYTES: usize = 1024 * 1024;
pub const MAX_ERROR_BODY_BYTES: usize = 256;
pub const MAX_PENDING_REMOTE_CANCELS: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SsrfPolicy {
    pub allow_http: bool,
    pub block_private_ips: bool,
    pub allow_redirects: bool,
    pub allow_cross_origin_card_url: bool,
}

impl Default for SsrfPolicy {
    fn default() -> Self {
        Self {
            allow_http: true,
            block_private_ips: false,
            allow_redirects: false,
            allow_cross_origin_card_url: false,
        }
    }
}

impl SsrfPolicy {
    pub fn strict() -> Self {
        Self {
            allow_http: false,
            block_private_ips: true,
            allow_redirects: false,
            allow_cross_origin_card_url: false,
        }
    }
}

#[derive(Clone)]
pub struct A2aAdapterConfig {
    pub agent_id: AgentId,
    pub name: String,
    pub base_url: String,
    pub agent_card_path: String,
    pub rpc_path: String,
    pub connect_timeout: Duration,
    pub request_timeout: Option<Duration>,
    pub poll_interval: Duration,
    pub max_polls: u32,
    pub headers: BTreeMap<String, String>,
    pub tags: Vec<String>,
    pub streaming: bool,
    pub ssrf_policy: SsrfPolicy,
}

impl A2aAdapterConfig {
    pub fn new(
        agent_id: impl Into<AgentId>,
        name: impl Into<String>,
        base_url: impl Into<String>,
    ) -> Self {
        Self {
            agent_id: agent_id.into(),
            name: name.into(),
            base_url: base_url.into(),
            agent_card_path: "/.well-known/agent.json".to_owned(),
            rpc_path: "/".to_owned(),
            connect_timeout: Duration::from_secs(10),
            request_timeout: Some(Duration::from_secs(120)),
            poll_interval: Duration::from_millis(250),
            max_polls: 0,
            headers: BTreeMap::new(),
            tags: Vec::new(),
            streaming: false,
            ssrf_policy: SsrfPolicy::default(),
        }
    }
}

struct RedactedHeaders<'a>(&'a BTreeMap<String, String>);

impl fmt::Debug for RedactedHeaders<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map()
            .entries(self.0.keys().map(|key| (key, &"[REDACTED]")))
            .finish()
    }
}

impl fmt::Debug for A2aAdapterConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("A2aAdapterConfig")
            .field("agent_id", &self.agent_id)
            .field("name", &self.name)
            .field("base_url", &self.base_url)
            .field("agent_card_path", &self.agent_card_path)
            .field("rpc_path", &self.rpc_path)
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("poll_interval", &self.poll_interval)
            .field("max_polls", &self.max_polls)
            .field("headers", &RedactedHeaders(&self.headers))
            .field("tags", &self.tags)
            .field("streaming", &self.streaming)
            .field("ssrf_policy", &self.ssrf_policy)
            .finish()
    }
}
