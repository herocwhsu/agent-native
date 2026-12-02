use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use agent_core::{
    AgentAdapter, AgentCapabilities, AgentError, AgentEvent, AgentRequest, AgentResponse,
    ExecutionContext, ExecutionId, FinishReason, OutputStream,
};
use futures::StreamExt;
use reqwest::dns::Resolve;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, ACCEPT};
use reqwest::{StatusCode, Url};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use crate::config::{
    A2aAdapterConfig, MAX_AGENT_CARD_BYTES, MAX_ERROR_BODY_BYTES, MAX_PENDING_REMOTE_CANCELS,
    MAX_POLL_COUNT, MAX_RPC_RESPONSE_BYTES, MAX_SSE_EVENT_BYTES, MIN_POLL_INTERVAL,
};
use crate::protocol::{
    A2aAgentCard, A2aArtifact, A2aMessage, A2aPart, A2aStreamResult, A2aTask, A2aTaskState,
    JsonRpcRequest, JsonRpcResponse,
};
use crate::ssrf::{find_ssrf_block, validate_redirect, validate_url, SsrfDnsResolver};

struct ActiveExecution {
    cancel_token: CancellationToken,
    remote_task_id: String,
    idempotency_key: String,
    remote_cancel_sent: bool,
    remote_task_may_exist: bool,
}

struct ActiveExecutionGuard {
    state: Arc<Mutex<ExecutionState>>,
    execution_id: ExecutionId,
    finished: bool,
}

impl ActiveExecutionGuard {
    fn finish(&mut self) {
        self.finished = true;
    }
}

impl Drop for ActiveExecutionGuard {
    fn drop(&mut self) {
        let mut state = lock(&self.state);
        if let Some(active) = state.active.remove(&self.execution_id) {
            if !self.finished && !active.remote_cancel_sent && active.remote_task_may_exist {
                state.pending_remote.insert(
                    self.execution_id.clone(),
                    (active.remote_task_id, active.idempotency_key),
                );
            }
        }
    }
}

struct BoundedFifo<V> {
    entries: HashMap<ExecutionId, V>,
    order: VecDeque<ExecutionId>,
}

impl<V> Default for BoundedFifo<V> {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
        }
    }
}

impl<V> BoundedFifo<V> {
    fn insert(&mut self, id: ExecutionId, value: V) {
        if self.entries.insert(id.clone(), value).is_none() {
            self.order.push_back(id);
        }
        while self.entries.len() > MAX_PENDING_REMOTE_CANCELS {
            match self.order.pop_front() {
                Some(oldest) => {
                    self.entries.remove(&oldest);
                }
                None => break,
            }
        }
    }

    fn remove(&mut self, id: &ExecutionId) -> Option<V> {
        let value = self.entries.remove(id)?;
        self.order.retain(|queued| queued != id);
        Some(value)
    }

    fn len(&self) -> usize {
        self.entries.len()
    }
}

#[derive(Default)]
struct ExecutionState {
    active: HashMap<ExecutionId, ActiveExecution>,
    pending_remote: BoundedFifo<(String, String)>,
    early_cancelled: BoundedFifo<()>,
    internally_cancelled: BoundedFifo<()>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

pub struct A2aAdapter {
    config: A2aAdapterConfig,
    capabilities: AgentCapabilities,
    client: reqwest::Client,
    base_url: Url,
    card_url: Url,
    effective_rpc_url: Url,
    strip_rpc_headers: bool,
    agent_card: OnceLock<A2aAgentCard>,
    state: Arc<Mutex<ExecutionState>>,
}

impl fmt::Debug for A2aAdapter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("A2aAdapter")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl A2aAdapter {
    pub fn try_new(config: A2aAdapterConfig) -> Result<Self, AgentError> {
        Self::with_optional_dns_resolver(config, None)
    }

    pub fn with_dns_resolver(
        config: A2aAdapterConfig,
        resolver: Arc<dyn Resolve>,
    ) -> Result<Self, AgentError> {
        Self::with_optional_dns_resolver(config, Some(resolver))
    }

    fn with_optional_dns_resolver(
        config: A2aAdapterConfig,
        resolver: Option<Arc<dyn Resolve>>,
    ) -> Result<Self, AgentError> {
        validate_config(&config)?;
        let base_url = validate_url(&config.base_url, &config.ssrf_policy)?;
        let card_url = join_relative(&base_url, &config.agent_card_path, "agent_card_path")?;
        let effective_rpc_url = join_relative(&base_url, &config.rpc_path, "rpc_path")?;
        let client = build_client(&config, resolver)?;
        let capabilities = AgentCapabilities {
            agent_id: config.agent_id.clone(),
            name: config.name.clone(),
            supports_streaming: config.streaming,
            supports_cancellation: true,
            confirms_remote_cancel: true,
            supports_tools: false,
            tags: config.tags.clone(),
            max_concurrency: None,
        };
        Ok(Self {
            config,
            capabilities,
            client,
            base_url,
            card_url,
            effective_rpc_url,
            strip_rpc_headers: false,
            agent_card: OnceLock::new(),
            state: Arc::new(Mutex::new(ExecutionState::default())),
        })
    }

    pub fn capabilities(&self) -> AgentCapabilities {
        self.capabilities.clone()
    }

    #[doc(hidden)]
    pub fn pending_cancel_counts(&self) -> (usize, usize, usize) {
        let state = lock(&self.state);
        (
            state.pending_remote.len(),
            state.internally_cancelled.len(),
            state.early_cancelled.len(),
        )
    }

    pub fn agent_card(&self) -> Option<&A2aAgentCard> {
        self.agent_card.get()
    }

    pub async fn discover_and_connect(config: A2aAdapterConfig) -> Result<Self, AgentError> {
        let mut adapter = Self::try_new(config)?;
        let card = adapter.discover_agent_card().await?;
        let rpc_url = validate_url(&card.url, &adapter.config.ssrf_policy)?;
        let cross_origin = !same_origin(&adapter.base_url, &rpc_url);
        if cross_origin && !adapter.config.ssrf_policy.allow_cross_origin_card_url {
            return Err(AgentError::InvalidRequest(
                "agent card URL must use the base URL origin".to_owned(),
            ));
        }
        adapter.effective_rpc_url = rpc_url;
        adapter.strip_rpc_headers = cross_origin;
        adapter.capabilities.supports_streaming =
            adapter.config.streaming && card.capabilities.streaming;
        for skill in &card.skills {
            for tag in &skill.tags {
                if !adapter.capabilities.tags.contains(tag) {
                    adapter.capabilities.tags.push(tag.clone());
                }
            }
        }
        Ok(adapter)
    }

    pub async fn discover_agent_card(&self) -> Result<A2aAgentCard, AgentError> {
        if let Some(card) = self.agent_card.get() {
            return Ok(card.clone());
        }
        let response = self
            .unary_request(
                self.client
                    .get(self.card_url.clone())
                    .headers(self.custom_headers()?),
            )
            .await?;
        ensure_success(
            response.status(),
            response,
            MAX_AGENT_CARD_BYTES,
            "agent card",
            self.config.request_timeout,
        )
        .await
        .and_then(|body| {
            let card: A2aAgentCard = parse_json(&body, "agent card")?;
            let card_url = validate_url(&card.url, &self.config.ssrf_policy)?;
            if !same_origin(&self.base_url, &card_url)
                && !self.config.ssrf_policy.allow_cross_origin_card_url
            {
                return Err(AgentError::InvalidRequest(
                    "agent card URL must use the base URL origin".to_owned(),
                ));
            }
            let _ = self.agent_card.set(card.clone());
            Ok(card)
        })
    }

    fn custom_headers(&self) -> Result<HeaderMap, AgentError> {
        build_headers(&self.config.headers)
    }

    fn rpc_headers(&self, idempotency_key: &str) -> Result<HeaderMap, AgentError> {
        let mut headers = if self.strip_rpc_headers {
            HeaderMap::new()
        } else {
            self.custom_headers()?
        };
        headers.insert(
            HeaderName::from_static("idempotency-key"),
            HeaderValue::from_str(idempotency_key).map_err(|error| {
                AgentError::InvalidRequest(format!("invalid idempotency key: {error}"))
            })?,
        );
        Ok(headers)
    }

    async fn unary_request(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, AgentError> {
        self.unary_request_tracked(request, &mut false).await
    }

    async fn unary_request_tracked(
        &self,
        mut request: reqwest::RequestBuilder,
        connect_failed: &mut bool,
    ) -> Result<reqwest::Response, AgentError> {
        if let Some(timeout) = self.config.request_timeout {
            request = request.timeout(timeout);
        }
        request.send().await.map_err(|error| {
            *connect_failed = error.is_connect();
            map_reqwest(error, self.config.request_timeout)
        })
    }

    async fn rpc_unary(
        &self,
        method: &str,
        params: Value,
        idempotency_key: &str,
    ) -> Result<A2aTask, AgentError> {
        self.rpc_unary_tracked(method, params, idempotency_key, &mut false, &mut false)
            .await
    }

    async fn rpc_unary_tracked(
        &self,
        method: &str,
        params: Value,
        idempotency_key: &str,
        connect_failed: &mut bool,
        response_received: &mut bool,
    ) -> Result<A2aTask, AgentError> {
        let envelope = JsonRpcRequest {
            jsonrpc: "2.0",
            id: idempotency_key.to_owned(),
            method: method.to_owned(),
            params,
        };
        let response = self
            .unary_request_tracked(
                self.client
                    .post(self.effective_rpc_url.clone())
                    .headers(self.rpc_headers(idempotency_key)?)
                    .json(&envelope),
                connect_failed,
            )
            .await?;
        *response_received = true;
        let status = response.status();
        if !status.is_success() {
            let body = read_prefix(response, MAX_ERROR_BODY_BYTES)
                .await
                .unwrap_or_default();
            return Err(http_error(status, &body));
        }
        let body = read_limited(
            response,
            MAX_RPC_RESPONSE_BYTES,
            "RPC response",
            self.config.request_timeout,
        )
        .await?;
        parse_rpc_response(&body)
    }

    async fn send_remote_cancel(
        &self,
        remote_task_id: &str,
        idempotency_key: &str,
    ) -> Result<(), AgentError> {
        self.rpc_unary(
            "tasks/cancel",
            json!({ "id": remote_task_id }),
            idempotency_key,
        )
        .await
        .map(|_| ())
    }

    async fn execute_unary(
        &self,
        request: &AgentRequest,
        ctx: &ExecutionContext,
        token: &CancellationToken,
        idempotency_key: &str,
    ) -> Result<AgentResponse, AgentError> {
        let params = send_params(request, &ctx.execution_id);
        self.mark_remote_task_may_exist(&ctx.execution_id);
        let mut connect_failed = false;
        let mut response_received = false;
        let sent = await_cancel(
            token,
            self.rpc_unary_tracked(
                "tasks/send",
                params,
                idempotency_key,
                &mut connect_failed,
                &mut response_received,
            ),
        )
        .await;
        if !response_received
            && (connect_failed
                || matches!(
                    &sent,
                    Err(AgentError::Transport(_) | AgentError::InvalidRequest(_))
                ))
        {
            self.mark_no_remote_task(&ctx.execution_id);
        }
        let mut task = sent?;
        if let Some(active) = lock(&self.state).active.get_mut(&ctx.execution_id) {
            active.remote_task_id = task.id.clone();
        }
        let started = Instant::now();
        if matches!(
            task.status.state,
            A2aTaskState::Submitted | A2aTaskState::Working
        ) {
            if self.config.max_polls == 0 {
                return Err(AgentError::Adapter {
                    message: format!("remote task is {:?}", task.status.state),
                    retryable: true,
                });
            }
            for poll in 0..self.config.max_polls {
                tokio::select! {
                    biased;
                    _ = token.cancelled() => return Err(AgentError::Cancelled),
                    _ = tokio::time::sleep(self.config.poll_interval) => {}
                }
                task = await_cancel(
                    token,
                    self.rpc_unary(
                        "tasks/get",
                        json!({ "id": task.id }),
                        &format!("{idempotency_key}:poll:{poll}"),
                    ),
                )
                .await?;
                if !matches!(
                    task.status.state,
                    A2aTaskState::Submitted | A2aTaskState::Working
                ) {
                    break;
                }
            }
            if matches!(
                task.status.state,
                A2aTaskState::Submitted | A2aTaskState::Working
            ) {
                {
                    let mut state = lock(&self.state);
                    if let Some(active) = state.active.get_mut(&ctx.execution_id) {
                        active.remote_cancel_sent = true;
                    }
                    state
                        .internally_cancelled
                        .insert(ctx.execution_id.clone(), ());
                }
                if let Err(error) = self
                    .send_remote_cancel(&task.id, &format!("{idempotency_key}:timeout-cancel"))
                    .await
                {
                    tracing::warn!(
                        execution_id = %ctx.execution_id,
                        error = %error,
                        "best-effort A2A poll-exhaustion cancel failed"
                    );
                }
                return Err(AgentError::TimedOut(started.elapsed()));
            }
        }
        task_to_response(task, ctx.execution_id.clone())
    }

    async fn execute_streaming(
        &self,
        request: &AgentRequest,
        ctx: &ExecutionContext,
        token: &CancellationToken,
        idempotency_key: &str,
    ) -> Result<AgentResponse, AgentError> {
        let envelope = JsonRpcRequest {
            jsonrpc: "2.0",
            id: idempotency_key.to_owned(),
            method: "tasks/sendSubscribe".to_owned(),
            params: send_params(request, &ctx.execution_id),
        };
        let mut headers = self.rpc_headers(idempotency_key)?;
        headers.insert(ACCEPT, HeaderValue::from_static("text/event-stream"));
        let request = self
            .client
            .post(self.effective_rpc_url.clone())
            .headers(headers)
            .json(&envelope);
        self.mark_remote_task_may_exist(&ctx.execution_id);
        let mut connect_failed = false;
        let sent = await_cancel(token, async {
            request.send().await.map_err(|error| {
                connect_failed = error.is_connect();
                map_transport(error)
            })
        })
        .await;
        if connect_failed
            || matches!(
                &sent,
                Err(AgentError::Transport(_) | AgentError::InvalidRequest(_))
            )
        {
            self.mark_no_remote_task(&ctx.execution_id);
        }
        let response = sent?;
        let status = response.status();
        if !status.is_success() {
            let body = read_prefix(response, MAX_ERROR_BODY_BYTES)
                .await
                .unwrap_or_default();
            return Err(http_error(status, &body));
        }
        let mut stream = response.bytes_stream();
        let mut pending = Vec::new();
        let mut output = String::new();
        let mut terminal = None;
        loop {
            let next = tokio::select! {
                biased;
                _ = token.cancelled() => return Err(AgentError::Cancelled),
                next = stream.next() => next,
            };
            let Some(chunk) = next else {
                break;
            };
            let chunk = chunk.map_err(|error| AgentError::Transport(error.to_string()))?;
            pending.extend_from_slice(&chunk);
            while let Some((end, separator)) = find_sse_boundary(&pending) {
                if end > MAX_SSE_EVENT_BYTES {
                    return Err(oversized_sse_error());
                }
                let event = pending.drain(..end).collect::<Vec<_>>();
                pending.drain(..separator);
                if let Some(state) = self.handle_sse_event(&event, ctx, &mut output).await? {
                    terminal = Some(state);
                    break;
                }
            }
            if terminal.is_some() {
                break;
            }
            if pending.len() > MAX_SSE_EVENT_BYTES {
                return Err(oversized_sse_error());
            }
        }
        let Some(state) = terminal else {
            return Err(AgentError::Transport(
                "truncated SSE stream before terminal event".to_owned(),
            ));
        };
        match state {
            A2aTaskState::Completed => Ok(AgentResponse {
                execution_id: ctx.execution_id.clone(),
                output,
                finish_reason: FinishReason::Completed,
                usage: None,
                tool_calls: Vec::new(),
                metadata: Default::default(),
            }),
            A2aTaskState::Canceled => Err(AgentError::Cancelled),
            _ => Err(AgentError::Adapter {
                message: format!("stream ended in {state:?}"),
                retryable: false,
            }),
        }
    }

    fn mark_no_remote_task(&self, execution_id: &ExecutionId) {
        if let Some(active) = lock(&self.state).active.get_mut(execution_id) {
            active.remote_task_may_exist = false;
        }
    }

    fn mark_remote_task_may_exist(&self, execution_id: &ExecutionId) {
        if let Some(active) = lock(&self.state).active.get_mut(execution_id) {
            active.remote_task_may_exist = true;
        }
    }

    async fn handle_sse_event(
        &self,
        event: &[u8],
        ctx: &ExecutionContext,
        output: &mut String,
    ) -> Result<Option<A2aTaskState>, AgentError> {
        let event = parse_sse_event(event)?;
        if event.data.is_empty() {
            return Ok(None);
        }
        let envelope: JsonRpcResponse<A2aStreamResult> =
            parse_json(event.data.as_bytes(), "SSE event")?;
        if let Some(error) = envelope.error {
            return Err(AgentError::Adapter {
                message: error.message,
                retryable: false,
            });
        }
        match envelope.result.ok_or_else(|| AgentError::Adapter {
            message: "SSE event has neither result nor error".to_owned(),
            retryable: false,
        })? {
            A2aStreamResult::ArtifactUpdate {
                artifact, r#final, ..
            } => {
                for chunk in text_parts(&artifact.parts) {
                    output.push_str(&chunk);
                    if let Some(tx) = &ctx.event_tx {
                        let _ = tx.try_send(AgentEvent::OutputChunk {
                            execution_id: ctx.execution_id.clone(),
                            stream: OutputStream::Assistant,
                            chunk,
                        });
                    }
                }
                Ok(r#final
                    .filter(|final_event| *final_event)
                    .map(|_| A2aTaskState::Completed))
            }
            A2aStreamResult::StatusUpdate {
                status, r#final, ..
            } => {
                if matches!(
                    status.state,
                    A2aTaskState::Failed | A2aTaskState::InputRequired | A2aTaskState::Unknown
                ) {
                    return Err(task_state_error(&status.state, status.message.as_ref()));
                }
                if r#final
                    || matches!(
                        status.state,
                        A2aTaskState::Completed | A2aTaskState::Canceled
                    )
                {
                    Ok(Some(status.state))
                } else {
                    Ok(None)
                }
            }
        }
    }
}

#[async_trait::async_trait]
impl AgentAdapter for A2aAdapter {
    fn capabilities(&self) -> AgentCapabilities {
        A2aAdapter::capabilities(self)
    }

    async fn execute(
        &self,
        request: AgentRequest,
        ctx: ExecutionContext,
    ) -> Result<AgentResponse, AgentError> {
        let token = ctx.cancel_token.child_token();
        if token.is_cancelled() {
            return Err(AgentError::Cancelled);
        }
        let idempotency_key = request
            .idempotency_key
            .clone()
            .unwrap_or_else(|| ctx.execution_id.to_string());
        {
            let mut state = lock(&self.state);
            if state.early_cancelled.remove(&ctx.execution_id).is_some() {
                return Err(AgentError::Cancelled);
            }
            state.internally_cancelled.remove(&ctx.execution_id);
            state.pending_remote.remove(&ctx.execution_id);
            if state.active.contains_key(&ctx.execution_id) {
                return Err(AgentError::InvalidRequest(
                    "duplicate active execution_id".to_owned(),
                ));
            }
            state.active.insert(
                ctx.execution_id.clone(),
                ActiveExecution {
                    cancel_token: token.clone(),
                    remote_task_id: ctx.execution_id.to_string(),
                    idempotency_key: idempotency_key.clone(),
                    remote_cancel_sent: false,
                    remote_task_may_exist: false,
                },
            );
        }
        let mut guard = ActiveExecutionGuard {
            state: Arc::clone(&self.state),
            execution_id: ctx.execution_id.clone(),
            finished: false,
        };
        let result = if self.capabilities.supports_streaming {
            self.execute_streaming(&request, &ctx, &token, &idempotency_key)
                .await
        } else {
            self.execute_unary(&request, &ctx, &token, &idempotency_key)
                .await
        };
        let preserve_remote_cancel = matches!(
            result,
            Err(AgentError::Transport(_) | AgentError::TimedOut(_))
        ) || matches!(result, Err(AgentError::Cancelled))
            && token.is_cancelled();
        if !preserve_remote_cancel {
            guard.finish();
        }
        result
    }

    async fn cancel(&self, execution_id: &ExecutionId) -> Result<(), AgentError> {
        enum Target {
            Active(CancellationToken, String, String),
            Pending(String, String),
        }
        let target = {
            let mut state = lock(&self.state);
            if state.internally_cancelled.remove(execution_id).is_some() {
                return Ok(());
            }
            if let Some(active) = state.active.get_mut(execution_id) {
                if active.remote_cancel_sent {
                    None
                } else {
                    active.remote_cancel_sent = true;
                    Some(Target::Active(
                        active.cancel_token.clone(),
                        active.remote_task_id.clone(),
                        active.idempotency_key.clone(),
                    ))
                }
            } else if let Some((remote_id, key)) = state.pending_remote.remove(execution_id) {
                Some(Target::Pending(remote_id, key))
            } else {
                state.early_cancelled.insert(execution_id.clone(), ());
                None
            }
        };
        let (remote_id, key) = match target {
            Some(Target::Active(token, remote_id, key)) => {
                token.cancel();
                (remote_id, key)
            }
            Some(Target::Pending(remote_id, key)) => (remote_id, key),
            None => return Ok(()),
        };
        self.send_remote_cancel(&remote_id, &format!("{key}:cancel"))
            .await
    }
}

fn validate_config(config: &A2aAdapterConfig) -> Result<(), AgentError> {
    if config.agent_id.as_str().trim().is_empty() {
        return Err(AgentError::InvalidRequest(
            "agent_id must not be empty".to_owned(),
        ));
    }
    if config.name.trim().is_empty() {
        return Err(AgentError::InvalidRequest(
            "name must not be empty".to_owned(),
        ));
    }
    if config.max_polls > MAX_POLL_COUNT {
        return Err(AgentError::InvalidRequest(format!(
            "max_polls must be <= {MAX_POLL_COUNT}"
        )));
    }
    if config.max_polls > 0 && config.poll_interval < MIN_POLL_INTERVAL {
        return Err(AgentError::InvalidRequest(format!(
            "poll_interval must be at least {MIN_POLL_INTERVAL:?}"
        )));
    }
    for (name, value) in &config.headers {
        if name.contains(['\r', '\n']) || value.contains(['\r', '\n']) {
            return Err(AgentError::InvalidRequest(
                "header contains CR or LF".to_owned(),
            ));
        }
        let parsed = HeaderName::from_bytes(name.as_bytes()).map_err(|error| {
            AgentError::InvalidRequest(format!("invalid header name '{name}': {error}"))
        })?;
        let reserved = matches!(
            parsed.as_str(),
            "host"
                | "content-length"
                | "transfer-encoding"
                | "connection"
                | "te"
                | "trailer"
                | "upgrade"
                | "proxy-connection"
                | "keep-alive"
                | "idempotency-key"
        );
        if reserved {
            return Err(AgentError::InvalidRequest(format!(
                "reserved header '{name}' is forbidden"
            )));
        }
        HeaderValue::from_str(value).map_err(|error| {
            AgentError::InvalidRequest(format!("invalid header value for '{name}': {error}"))
        })?;
    }
    Ok(())
}

fn join_relative(base: &Url, path: &str, field: &str) -> Result<Url, AgentError> {
    if path.starts_with("//") || Url::parse(path).is_ok() {
        return Err(AgentError::InvalidRequest(format!(
            "{field} must be a relative path"
        )));
    }
    base.join(path)
        .map_err(|error| AgentError::InvalidRequest(format!("invalid {field} '{path}': {error}")))
}

fn build_client(
    config: &A2aAdapterConfig,
    resolver: Option<Arc<dyn Resolve>>,
) -> Result<reqwest::Client, AgentError> {
    let mut builder = reqwest::Client::builder().connect_timeout(config.connect_timeout);
    if config.ssrf_policy.allow_redirects {
        let policy = config.ssrf_policy;
        builder = builder.redirect(reqwest::redirect::Policy::custom(move |attempt| {
            if attempt.previous().len() >= MAX_REDIRECTS {
                return attempt.error("too many redirects");
            }
            match validate_redirect(attempt.url(), &policy) {
                Ok(()) => attempt.follow(),
                Err(blocked) => attempt.error(blocked),
            }
        }));
    } else {
        builder = builder.redirect(reqwest::redirect::Policy::none());
    }
    if config.ssrf_policy.block_private_ips {
        builder = builder.no_proxy().dns_resolver(match resolver {
            Some(resolver) => SsrfDnsResolver::with_inner(resolver),
            None => SsrfDnsResolver::new(),
        });
    } else if let Some(resolver) = resolver {
        builder = builder.no_proxy().dns_resolver(resolver);
    }
    builder
        .build()
        .map_err(|error| AgentError::Internal(format!("failed to build HTTP client: {error}")))
}

fn build_headers(
    values: &std::collections::BTreeMap<String, String>,
) -> Result<HeaderMap, AgentError> {
    let mut headers = HeaderMap::new();
    for (name, value) in values {
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|error| {
            AgentError::InvalidRequest(format!("invalid header name '{name}': {error}"))
        })?;
        let value = HeaderValue::from_str(value).map_err(|error| {
            AgentError::InvalidRequest(format!("invalid header value: {error}"))
        })?;
        headers.insert(name, value);
    }
    Ok(headers)
}

fn same_origin(left: &Url, right: &Url) -> bool {
    left.scheme() == right.scheme()
        && left.host_str() == right.host_str()
        && left.port_or_known_default() == right.port_or_known_default()
}

const MAX_REDIRECTS: usize = 10;

fn map_reqwest(error: reqwest::Error, timeout: Option<Duration>) -> AgentError {
    if error.is_timeout() && find_ssrf_block(&error).is_none() {
        AgentError::TimedOut(timeout.unwrap_or_default())
    } else {
        map_transport(error)
    }
}

fn map_transport(error: reqwest::Error) -> AgentError {
    match find_ssrf_block(&error) {
        Some(blocked) => AgentError::InvalidRequest(blocked.to_string()),
        None => AgentError::Transport(error.to_string()),
    }
}

fn send_params(request: &AgentRequest, execution_id: &ExecutionId) -> Value {
    let mut metadata = request.metadata.clone();
    if let Some(system_prompt) = &request.system_prompt {
        metadata.insert("system_prompt".to_owned(), json!(system_prompt));
    }
    json!({
        "id": execution_id.as_str(),
        "message": {
            "role": "user",
            "parts": [{"type": "text", "text": request.prompt}],
            "metadata": metadata,
        }
    })
}

async fn await_cancel<T, F>(token: &CancellationToken, future: F) -> Result<T, AgentError>
where
    F: std::future::Future<Output = Result<T, AgentError>>,
{
    tokio::select! {
        biased;
        _ = token.cancelled() => Err(AgentError::Cancelled),
        result = future => result,
    }
}

fn parse_rpc_response(body: &[u8]) -> Result<A2aTask, AgentError> {
    let envelope: JsonRpcResponse<A2aTask> = parse_json(body, "JSON-RPC response")?;
    if let Some(error) = envelope.error {
        return Err(AgentError::Adapter {
            message: error.message,
            retryable: false,
        });
    }
    envelope.result.ok_or_else(|| AgentError::Adapter {
        message: "JSON-RPC response has neither result nor error".to_owned(),
        retryable: false,
    })
}

fn task_to_response(task: A2aTask, execution_id: ExecutionId) -> Result<AgentResponse, AgentError> {
    match task.status.state {
        A2aTaskState::Completed => {
            let output = task
                .artifacts
                .as_deref()
                .filter(|artifacts| !artifacts.is_empty())
                .map(artifact_text)
                .unwrap_or_else(|| {
                    task.status
                        .message
                        .as_ref()
                        .map(message_text)
                        .unwrap_or_default()
                });
            Ok(AgentResponse {
                execution_id,
                output,
                finish_reason: FinishReason::Completed,
                usage: None,
                tool_calls: Vec::new(),
                metadata: task.metadata,
            })
        }
        A2aTaskState::Canceled => Err(AgentError::Cancelled),
        A2aTaskState::Submitted | A2aTaskState::Working => Err(AgentError::Adapter {
            message: format!("remote task is {:?}", task.status.state),
            retryable: true,
        }),
        state => Err(task_state_error(&state, task.status.message.as_ref())),
    }
}

fn task_state_error(state: &A2aTaskState, message: Option<&A2aMessage>) -> AgentError {
    let detail = message.map(message_text).unwrap_or_default();
    AgentError::Adapter {
        message: if detail.is_empty() {
            format!("remote task ended in {}", state_name(state))
        } else {
            format!("remote task ended in {}: {detail}", state_name(state))
        },
        retryable: false,
    }
}

fn state_name(state: &A2aTaskState) -> &'static str {
    match state {
        A2aTaskState::Submitted => "submitted",
        A2aTaskState::Working => "working",
        A2aTaskState::InputRequired => "input-required",
        A2aTaskState::Completed => "completed",
        A2aTaskState::Canceled => "canceled",
        A2aTaskState::Failed => "failed",
        A2aTaskState::Unknown => "unknown",
    }
}

fn artifact_text(artifacts: &[A2aArtifact]) -> String {
    artifacts
        .iter()
        .flat_map(|artifact| text_parts(&artifact.parts))
        .collect()
}

fn message_text(message: &A2aMessage) -> String {
    text_parts(&message.parts).concat()
}

fn text_parts(parts: &[A2aPart]) -> Vec<String> {
    parts
        .iter()
        .filter_map(|part| match part {
            A2aPart::Text { text } => Some(text.clone()),
            A2aPart::Data { .. } | A2aPart::File { .. } => None,
        })
        .collect()
}

fn find_sse_boundary(buffer: &[u8]) -> Option<(usize, usize)> {
    buffer
        .windows(2)
        .position(|window| window == b"\n\n")
        .map(|index| (index, 2))
        .or_else(|| {
            buffer
                .windows(4)
                .position(|window| window == b"\r\n\r\n")
                .map(|index| (index, 4))
        })
}

fn parse_sse_event(raw: &[u8]) -> Result<eventsource_stream::Event, AgentError> {
    let text = std::str::from_utf8(raw).map_err(|error| AgentError::Adapter {
        message: format!("invalid SSE UTF-8: {error}"),
        retryable: false,
    })?;
    let mut event = eventsource_stream::Event::default();
    let mut data = Vec::new();
    for line in text.lines() {
        if let Some(value) = line.strip_prefix("data:") {
            data.push(value.strip_prefix(' ').unwrap_or(value));
        } else if let Some(value) = line.strip_prefix("event:") {
            event.event = value.strip_prefix(' ').unwrap_or(value).to_owned();
        } else if let Some(value) = line.strip_prefix("id:") {
            event.id = value.strip_prefix(' ').unwrap_or(value).to_owned();
        }
    }
    event.data = data.join("\n");
    Ok(event)
}

fn oversized_sse_error() -> AgentError {
    AgentError::Adapter {
        message: format!("SSE event exceeded {MAX_SSE_EVENT_BYTES} bytes"),
        retryable: false,
    }
}

async fn ensure_success(
    status: StatusCode,
    response: reqwest::Response,
    limit: usize,
    label: &str,
    timeout: Option<Duration>,
) -> Result<Vec<u8>, AgentError> {
    if status.is_success() {
        read_limited(response, limit, label, timeout).await
    } else {
        let body = read_prefix(response, MAX_ERROR_BODY_BYTES)
            .await
            .unwrap_or_default();
        Err(http_error(status, &body))
    }
}

async fn read_limited(
    response: reqwest::Response,
    limit: usize,
    label: &str,
    timeout: Option<Duration>,
) -> Result<Vec<u8>, AgentError> {
    let mut stream = response.bytes_stream();
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| map_reqwest(error, timeout))?;
        if body.len().saturating_add(chunk.len()) > limit {
            return Err(AgentError::Adapter {
                message: format!("{label} exceeded {limit} bytes"),
                retryable: false,
            });
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

async fn read_prefix(response: reqwest::Response, limit: usize) -> Result<Vec<u8>, AgentError> {
    let mut stream = response.bytes_stream();
    let mut body = Vec::new();
    while body.len() < limit {
        let Some(chunk) = stream.next().await else {
            break;
        };
        let chunk = chunk.map_err(|error| AgentError::Transport(error.to_string()))?;
        let remaining = limit - body.len();
        body.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
    }
    Ok(body)
}

fn parse_json<T: DeserializeOwned>(body: &[u8], label: &str) -> Result<T, AgentError> {
    serde_json::from_slice(body).map_err(|error| AgentError::Adapter {
        message: format!("invalid {label} JSON: {error}"),
        retryable: false,
    })
}

fn http_error(status: StatusCode, body: &[u8]) -> AgentError {
    let snippet = String::from_utf8_lossy(body);
    let message = if snippet.trim().is_empty() {
        format!("HTTP {status}")
    } else {
        format!("HTTP {status}: {}", snippet.trim())
    };
    AgentError::Adapter {
        message,
        retryable: matches!(status.as_u16(), 408 | 429 | 500..=599),
    }
}
