use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use agent_core::AgentId;

const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct HttpAdapterConfig {
    pub agent_id: AgentId,
    pub name: String,
    pub endpoint: String,
    pub cancel_path: Option<String>,
    pub connect_timeout: Duration,
    pub request_timeout: Option<Duration>,
    pub headers: BTreeMap<String, String>,
    pub streaming: bool,
    pub tags: Vec<String>,
}

impl HttpAdapterConfig {
    pub fn new(
        agent_id: impl Into<AgentId>,
        name: impl Into<String>,
        endpoint: impl Into<String>,
    ) -> Self {
        Self {
            agent_id: agent_id.into(),
            name: name.into(),
            endpoint: endpoint.into(),
            cancel_path: None,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            request_timeout: None,
            headers: BTreeMap::new(),
            streaming: false,
            tags: Vec::new(),
        }
    }
}

struct RedactedHeaders<'a>(&'a BTreeMap<String, String>);

impl fmt::Debug for RedactedHeaders<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map()
            .entries(self.0.keys().map(|k| (k, &"[REDACTED]")))
            .finish()
    }
}

impl fmt::Debug for HttpAdapterConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpAdapterConfig")
            .field("agent_id", &self.agent_id)
            .field("name", &self.name)
            .field("endpoint", &self.endpoint)
            .field("cancel_path", &self.cancel_path)
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("headers", &RedactedHeaders(&self.headers))
            .field("streaming", &self.streaming)
            .field("tags", &self.tags)
            .finish()
    }
}
