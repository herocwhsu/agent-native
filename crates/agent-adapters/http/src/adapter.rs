use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use agent_core::{
    AgentAdapter, AgentCapabilities, AgentError, AgentEvent, AgentRequest, AgentResponse,
    ExecutionContext, ExecutionId, FinishReason, OutputStream, RecordedToolCall, TokenUsage,
};
use eventsource_stream::Eventsource;
use futures::StreamExt;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::config::HttpAdapterConfig;

const MAX_ERROR_BODY_BYTES: usize = 256;
const MAX_PENDING_REMOTE_CANCELS: usize = 1024;

struct ActiveExecution {
    cancel_token: CancellationToken,
    idempotency_key: String,
    remote_cancel_sent: bool,
}

#[derive(Default)]
struct ExecutionState {
    active: HashMap<ExecutionId, ActiveExecution>,
    pending_remote_cancels: HashMap<ExecutionId, String>,
    pending_order: VecDeque<ExecutionId>,
}

impl ExecutionState {
    fn record_pending_remote_cancel(&mut self, execution_id: ExecutionId, idempotency_key: String) {
        if let Some(existing) = self.pending_remote_cancels.get_mut(&execution_id) {
            *existing = idempotency_key;
            return;
        }
        while self.pending_remote_cancels.len() >= MAX_PENDING_REMOTE_CANCELS {
            let Some(oldest) = self.pending_order.pop_front() else {
                break;
            };
            self.pending_remote_cancels.remove(&oldest);
        }
        self.pending_remote_cancels
            .insert(execution_id.clone(), idempotency_key);
        self.pending_order.push_back(execution_id);
    }

    fn take_pending_remote_cancel(&mut self, execution_id: &ExecutionId) -> Option<String> {
        let key = self.pending_remote_cancels.remove(execution_id)?;
        self.pending_order.retain(|id| id != execution_id);
        Some(key)
    }
}

fn lock_state(state: &Mutex<ExecutionState>) -> MutexGuard<'_, ExecutionState> {
    state.lock().unwrap_or_else(|e| e.into_inner())
}

struct ActiveExecutionGuard {
    state: Arc<Mutex<ExecutionState>>,
    execution_id: ExecutionId,
    has_cancel_path: bool,
    finished_cleanly: bool,
}

impl ActiveExecutionGuard {
    fn mark_finished(&mut self) {
        self.finished_cleanly = true;
    }
}

impl Drop for ActiveExecutionGuard {
    fn drop(&mut self) {
        let mut state = lock_state(&self.state);
        if let Some(entry) = state.active.remove(&self.execution_id) {
            // Preserve remote cancel eligibility when ctx.cancel_token fires or the task
            // is aborted before adapter.cancel(&id) runs (e.g. under AgentSupervisor).
            if self.has_cancel_path && !self.finished_cleanly && !entry.remote_cancel_sent {
                state
                    .record_pending_remote_cancel(self.execution_id.clone(), entry.idempotency_key);
            }
        }
    }
}

#[derive(Serialize)]
struct HttpExecutionPayload<'a> {
    execution_id: &'a ExecutionId,
    prompt: &'a str,
    system_prompt: Option<&'a str>,
    metadata: &'a BTreeMap<String, Value>,
}

#[derive(Serialize)]
struct HttpCancelPayload<'a> {
    execution_id: &'a ExecutionId,
}

#[derive(Deserialize)]
struct HttpJsonResponse {
    output: String,
    #[serde(default)]
    finish_reason: Option<FinishReason>,
    #[serde(default)]
    usage: Option<TokenUsage>,
    #[serde(default)]
    tool_calls: Vec<RecordedToolCall>,
    #[serde(default)]
    metadata: BTreeMap<String, Value>,
}

pub struct HttpAdapter {
    config: HttpAdapterConfig,
    client: reqwest::Client,
    state: Arc<Mutex<ExecutionState>>,
}

impl fmt::Debug for HttpAdapter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpAdapter")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl HttpAdapter {
    pub fn try_new(config: HttpAdapterConfig) -> Result<Self, AgentError> {
        // Only apply connect_timeout at the client level so request_timeout never
        // kills healthy long-lived SSE transfers across the whole stream.
        let client = reqwest::Client::builder()
            .connect_timeout(config.connect_timeout)
            .build()
            .map_err(|err| AgentError::Internal(format!("failed to build HTTP client: {err}")))?;

        Ok(Self {
            config,
            client,
            state: Arc::new(Mutex::new(ExecutionState::default())),
        })
    }

    pub fn new(config: HttpAdapterConfig) -> Self {
        Self::try_new(config).expect("failed to build reqwest HTTP client")
    }

    pub fn config(&self) -> &HttpAdapterConfig {
        &self.config
    }

    pub fn active_count(&self) -> usize {
        lock_state(&self.state).active.len()
    }

    fn build_headers(
        &self,
        execution_id: &ExecutionId,
        idempotency_key: &str,
    ) -> Result<HeaderMap, AgentError> {
        let mut headers = HeaderMap::new();
        for (name, value) in &self.config.headers {
            let header_name = HeaderName::from_bytes(name.as_bytes()).map_err(|err| {
                AgentError::InvalidRequest(format!("invalid header name '{name}': {err}"))
            })?;
            let header_value = HeaderValue::from_str(value).map_err(|err| {
                AgentError::InvalidRequest(format!("invalid header value for '{name}': {err}"))
            })?;
            headers.insert(header_name, header_value);
        }

        let exec_header = HeaderValue::from_str(execution_id.as_str()).map_err(|err| {
            AgentError::InvalidRequest(format!("invalid execution_id header value: {err}"))
        })?;
        let idem_header = HeaderValue::from_str(idempotency_key).map_err(|err| {
            AgentError::InvalidRequest(format!("invalid idempotency_key header value: {err}"))
        })?;

        headers.insert(HeaderName::from_static("x-execution-id"), exec_header);
        headers.insert(HeaderName::from_static("idempotency-key"), idem_header);
        Ok(headers)
    }

    fn resolve_cancel_url(&self, cancel_path: &str) -> Result<Url, AgentError> {
        if cancel_path.starts_with("http://") || cancel_path.starts_with("https://") {
            return Url::parse(cancel_path).map_err(|err| {
                AgentError::InvalidRequest(format!("invalid cancel_path URL: {err}"))
            });
        }
        let base = Url::parse(&self.config.endpoint)
            .map_err(|err| AgentError::InvalidRequest(format!("invalid endpoint URL: {err}")))?;
        base.join(cancel_path).map_err(|err| {
            AgentError::InvalidRequest(format!("failed to join cancel_path '{cancel_path}': {err}"))
        })
    }

    async fn await_with_cancel_and_timeout<T, E, Fut>(
        fut: Fut,
        child_token: &CancellationToken,
        timeout: Option<Duration>,
    ) -> Result<T, AgentError>
    where
        Fut: Future<Output = Result<T, E>>,
        E: fmt::Display,
    {
        if child_token.is_cancelled() {
            return Err(AgentError::Cancelled);
        }

        match timeout {
            Some(dur) => {
                tokio::select! {
                    biased;
                    _ = child_token.cancelled() => Err(AgentError::Cancelled),
                    res = tokio::time::timeout(dur, fut) => match res {
                        Ok(Ok(val)) => Ok(val),
                        Ok(Err(err)) => Err(AgentError::Transport(err.to_string())),
                        Err(_) => Err(AgentError::TimedOut(dur)),
                    },
                }
            }
            None => {
                tokio::select! {
                    biased;
                    _ = child_token.cancelled() => Err(AgentError::Cancelled),
                    res = fut => res.map_err(|err| AgentError::Transport(err.to_string())),
                }
            }
        }
    }

    async fn read_body_text(
        resp: reqwest::Response,
        child_token: &CancellationToken,
        timeout: Option<Duration>,
    ) -> Result<String, AgentError> {
        Self::await_with_cancel_and_timeout(resp.text(), child_token, timeout).await
    }

    async fn handle_2xx_response(
        &self,
        resp: reqwest::Response,
        ctx: &ExecutionContext,
        child_token: &CancellationToken,
    ) -> Result<AgentResponse, AgentError> {
        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(|v| {
                v.split(';')
                    .next()
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase()
            });

        match content_type.as_deref() {
            Some("text/event-stream") => self.handle_sse_response(resp, ctx, child_token).await,
            Some("application/json") => {
                let body =
                    Self::read_body_text(resp, child_token, self.config.request_timeout).await?;
                parse_json_response(&body, ctx.execution_id.clone())
            }
            Some(ct) if ct.ends_with("+json") => {
                let body =
                    Self::read_body_text(resp, child_token, self.config.request_timeout).await?;
                parse_json_response(&body, ctx.execution_id.clone())
            }
            Some("text/plain") => {
                let output =
                    Self::read_body_text(resp, child_token, self.config.request_timeout).await?;
                Ok(AgentResponse {
                    execution_id: ctx.execution_id.clone(),
                    output,
                    finish_reason: FinishReason::Completed,
                    usage: None,
                    tool_calls: Vec::new(),
                    metadata: BTreeMap::new(),
                })
            }
            Some("text/html") => Err(AgentError::Adapter {
                message: "unexpected HTML response from endpoint".to_owned(),
                retryable: true,
            }),
            Some(other) => Err(AgentError::Adapter {
                message: format!("unexpected content-type from endpoint: {other}"),
                retryable: true,
            }),
            None => {
                let body =
                    Self::read_body_text(resp, child_token, self.config.request_timeout).await?;
                if body.trim_start().starts_with('<') {
                    return Err(AgentError::Adapter {
                        message: "unexpected HTML response from endpoint".to_owned(),
                        retryable: true,
                    });
                }
                parse_json_response(&body, ctx.execution_id.clone())
            }
        }
    }

    async fn handle_sse_response(
        &self,
        resp: reqwest::Response,
        ctx: &ExecutionContext,
        child_token: &CancellationToken,
    ) -> Result<AgentResponse, AgentError> {
        let mut stream = resp.bytes_stream().eventsource();
        let mut assembled = String::new();
        let mut usage = None;
        let mut finish_reason = None;
        let mut metadata = BTreeMap::new();
        let mut completed = false;

        loop {
            let next_event =
                next_sse_event(&mut stream, child_token, self.config.request_timeout).await?;
            let Some(ev) = next_event else {
                break;
            };

            if ev.event == "error" {
                return Err(AgentError::Adapter {
                    message: truncate_utf8(ev.data.trim(), MAX_ERROR_BODY_BYTES),
                    retryable: true,
                });
            }

            if matches!(
                ev.event.trim().to_ascii_lowercase().as_str(),
                "ping" | "heartbeat" | "keepalive"
            ) {
                continue;
            }

            if ev.data.trim() == "[DONE]" || ev.event == "done" {
                if ev.event == "done" {
                    let trimmed = ev.data.trim();
                    if !trimmed.is_empty() && trimmed != "[DONE]" {
                        if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(trimmed) {
                            extract_optional_fields(
                                &map,
                                &mut usage,
                                &mut finish_reason,
                                &mut metadata,
                            );
                        }
                    }
                }
                completed = true;
                break;
            }

            if ev.data.is_empty() {
                continue;
            }

            if let Some(chunk) =
                parse_sse_chunk(&ev.data, &mut usage, &mut finish_reason, &mut metadata)?
            {
                if !chunk.is_empty() {
                    assembled.push_str(&chunk);
                    ctx.emit(AgentEvent::OutputChunk {
                        execution_id: ctx.execution_id.clone(),
                        stream: OutputStream::Assistant,
                        chunk,
                    })
                    .await;
                }
            }
        }

        if !completed {
            return Err(AgentError::Transport(
                "truncated SSE stream before completion marker".to_owned(),
            ));
        }

        Ok(AgentResponse {
            execution_id: ctx.execution_id.clone(),
            output: assembled,
            finish_reason: finish_reason.unwrap_or(FinishReason::Completed),
            usage,
            tool_calls: Vec::new(),
            metadata,
        })
    }
}

#[async_trait::async_trait]
impl AgentAdapter for HttpAdapter {
    fn capabilities(&self) -> AgentCapabilities {
        AgentCapabilities {
            agent_id: self.config.agent_id.clone(),
            name: self.config.name.clone(),
            supports_streaming: self.config.streaming,
            supports_cancellation: true,
            confirms_remote_cancel: self.config.cancel_path.is_some(),
            supports_tools: false,
            tags: self.config.tags.clone(),
            max_concurrency: None,
        }
    }

    async fn execute(
        &self,
        request: AgentRequest,
        ctx: ExecutionContext,
    ) -> Result<AgentResponse, AgentError> {
        let child_token = ctx.cancel_token.child_token();
        if child_token.is_cancelled() {
            return Err(AgentError::Cancelled);
        }

        let idempotency_key = request
            .idempotency_key
            .clone()
            .unwrap_or_else(|| ctx.execution_id.0.clone());

        let endpoint = Url::parse(&self.config.endpoint)
            .map_err(|err| AgentError::InvalidRequest(format!("invalid endpoint URL: {err}")))?;
        let headers = self.build_headers(&ctx.execution_id, &idempotency_key)?;

        {
            let mut state = lock_state(&self.state);
            if state.active.contains_key(&ctx.execution_id) {
                return Err(AgentError::InvalidRequest(
                    "duplicate active execution_id".into(),
                ));
            }
            if child_token.is_cancelled() {
                return Err(AgentError::Cancelled);
            }
            state.take_pending_remote_cancel(&ctx.execution_id);
            state.active.insert(
                ctx.execution_id.clone(),
                ActiveExecution {
                    cancel_token: child_token.clone(),
                    idempotency_key: idempotency_key.clone(),
                    remote_cancel_sent: false,
                },
            );
        }

        let mut guard = ActiveExecutionGuard {
            state: Arc::clone(&self.state),
            execution_id: ctx.execution_id.clone(),
            has_cancel_path: self.config.cancel_path.is_some(),
            finished_cleanly: false,
        };

        if child_token.is_cancelled() {
            guard.mark_finished();
            return Err(AgentError::Cancelled);
        }

        let payload = HttpExecutionPayload {
            execution_id: &ctx.execution_id,
            prompt: &request.prompt,
            system_prompt: request.system_prompt.as_deref(),
            metadata: &request.metadata,
        };

        let send_fut = self
            .client
            .post(endpoint)
            .headers(headers)
            .json(&payload)
            .send();

        let resp = Self::await_with_cancel_and_timeout(
            send_fut,
            &child_token,
            self.config.request_timeout,
        )
        .await?;

        let status = resp.status();
        if !status.is_success() {
            let body = Self::read_body_text(resp, &child_token, self.config.request_timeout)
                .await
                .unwrap_or_default();
            tracing::warn!(
                execution_id = %ctx.execution_id,
                status = %status,
                "HTTP adapter execution returned non-2xx status"
            );
            guard.mark_finished();
            return Err(map_error_status(status, &body));
        }

        let result = self.handle_2xx_response(resp, &ctx, &child_token).await;
        match &result {
            Ok(_) | Err(AgentError::Adapter { .. }) => guard.mark_finished(),
            Err(_) => {}
        }
        result
    }

    async fn cancel(&self, execution_id: &ExecutionId) -> Result<(), AgentError> {
        enum CancelTarget {
            Active {
                cancel_token: CancellationToken,
                idempotency_key: String,
            },
            Pending {
                idempotency_key: String,
            },
        }

        let target = {
            let mut state = lock_state(&self.state);
            if let Some(entry) = state.active.get_mut(execution_id) {
                if entry.remote_cancel_sent {
                    None
                } else {
                    entry.remote_cancel_sent = true;
                    Some(CancelTarget::Active {
                        cancel_token: entry.cancel_token.clone(),
                        idempotency_key: entry.idempotency_key.clone(),
                    })
                }
            } else {
                state
                    .take_pending_remote_cancel(execution_id)
                    .map(|idempotency_key| CancelTarget::Pending { idempotency_key })
            }
        };

        let idempotency_key = match target {
            Some(CancelTarget::Active {
                cancel_token,
                idempotency_key,
            }) => {
                cancel_token.cancel();
                idempotency_key
            }
            Some(CancelTarget::Pending { idempotency_key }) => idempotency_key,
            None => return Ok(()),
        };

        let Some(cancel_path) = &self.config.cancel_path else {
            return Ok(());
        };

        let cancel_url = self.resolve_cancel_url(cancel_path)?;
        let headers = self.build_headers(execution_id, &idempotency_key)?;
        let payload = HttpCancelPayload { execution_id };

        let restore_retry_eligibility = || {
            let mut state = lock_state(&self.state);
            if let Some(entry) = state.active.get_mut(execution_id) {
                entry.remote_cancel_sent = false;
            } else {
                state.record_pending_remote_cancel(execution_id.clone(), idempotency_key.clone());
            }
        };

        let send_fut = self
            .client
            .post(cancel_url)
            .headers(headers)
            .json(&payload)
            .send();

        let resp = match self.config.request_timeout {
            Some(dur) => match tokio::time::timeout(dur, send_fut).await {
                Ok(Ok(r)) => r,
                Ok(Err(err)) => {
                    tracing::warn!(
                        execution_id = %execution_id,
                        error = %err,
                        "remote cancel request failed"
                    );
                    restore_retry_eligibility();
                    return Err(AgentError::Transport(err.to_string()));
                }
                Err(_) => {
                    restore_retry_eligibility();
                    return Err(AgentError::Transport(format!(
                        "remote cancel timed out after {dur:?}"
                    )));
                }
            },
            None => match send_fut.await {
                Ok(r) => r,
                Err(err) => {
                    restore_retry_eligibility();
                    return Err(AgentError::Transport(err.to_string()));
                }
            },
        };

        let status = resp.status();
        if status.is_server_error()
            || status == StatusCode::REQUEST_TIMEOUT
            || status == StatusCode::TOO_MANY_REQUESTS
        {
            let uncancelled = CancellationToken::new();
            let body = Self::read_body_text(resp, &uncancelled, self.config.request_timeout)
                .await
                .unwrap_or_default();
            let snippet = truncate_utf8(body.trim(), MAX_ERROR_BODY_BYTES);
            let message = if snippet.is_empty() {
                format!("remote cancel returned HTTP {status}")
            } else {
                format!("remote cancel returned HTTP {status}: {snippet}")
            };
            restore_retry_eligibility();
            return Err(AgentError::Transport(message));
        }

        Ok(())
    }
}

async fn next_sse_event<S, E>(
    stream: &mut S,
    child_token: &CancellationToken,
    idle_timeout: Option<Duration>,
) -> Result<Option<eventsource_stream::Event>, AgentError>
where
    S: futures::Stream<Item = Result<eventsource_stream::Event, E>> + Unpin,
    E: fmt::Display,
{
    if child_token.is_cancelled() {
        return Err(AgentError::Cancelled);
    }

    match idle_timeout {
        Some(dur) => {
            tokio::select! {
                biased;
                _ = child_token.cancelled() => Err(AgentError::Cancelled),
                res = tokio::time::timeout(dur, stream.next()) => match res {
                    Ok(Some(Ok(ev))) => Ok(Some(ev)),
                    Ok(Some(Err(err))) => Err(AgentError::Transport(err.to_string())),
                    Ok(None) => Ok(None),
                    Err(_) => Err(AgentError::TimedOut(dur)),
                },
            }
        }
        None => {
            tokio::select! {
                biased;
                _ = child_token.cancelled() => Err(AgentError::Cancelled),
                res = stream.next() => match res {
                    Some(Ok(ev)) => Ok(Some(ev)),
                    Some(Err(err)) => Err(AgentError::Transport(err.to_string())),
                    None => Ok(None),
                },
            }
        }
    }
}

fn parse_sse_chunk(
    data: &str,
    usage: &mut Option<TokenUsage>,
    finish_reason: &mut Option<FinishReason>,
    metadata: &mut BTreeMap<String, Value>,
) -> Result<Option<String>, AgentError> {
    if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(data) {
        if let Some(err_val) = map.get("error").filter(|v| !v.is_null()) {
            let raw_message = err_val
                .as_str()
                .map(str::to_owned)
                .or_else(|| {
                    err_val
                        .get("message")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .unwrap_or_else(|| err_val.to_string());
            return Err(AgentError::Adapter {
                message: truncate_utf8(raw_message.trim(), MAX_ERROR_BODY_BYTES),
                retryable: true,
            });
        }
        extract_optional_fields(&map, usage, finish_reason, metadata);
        return Ok(map
            .get("delta")
            .and_then(Value::as_str)
            .or_else(|| map.get("output").and_then(Value::as_str))
            .map(str::to_owned));
    }
    Ok(Some(data.to_owned()))
}

fn extract_optional_fields(
    map: &serde_json::Map<String, Value>,
    usage: &mut Option<TokenUsage>,
    finish_reason: &mut Option<FinishReason>,
    metadata: &mut BTreeMap<String, Value>,
) {
    if let Some(u_val) = map.get("usage") {
        if let Ok(parsed) = serde_json::from_value::<TokenUsage>(u_val.clone()) {
            *usage = Some(parsed);
        }
    }
    if let Some(fr_val) = map.get("finish_reason") {
        if let Ok(parsed) = serde_json::from_value::<FinishReason>(fr_val.clone()) {
            *finish_reason = Some(parsed);
        }
    }
    if let Some(Value::Object(meta)) = map.get("metadata") {
        for (k, v) in meta {
            metadata.insert(k.clone(), v.clone());
        }
    }
}

fn parse_json_response(body: &str, execution_id: ExecutionId) -> Result<AgentResponse, AgentError> {
    if body.trim_start().starts_with('<') {
        return Err(AgentError::Adapter {
            message: "unexpected HTML response from endpoint".to_owned(),
            retryable: true,
        });
    }

    let parsed: HttpJsonResponse =
        serde_json::from_str(body).map_err(|err| AgentError::Adapter {
            message: format!("invalid JSON response from endpoint: {err}"),
            retryable: true,
        })?;

    Ok(AgentResponse {
        execution_id,
        output: parsed.output,
        finish_reason: parsed.finish_reason.unwrap_or(FinishReason::Completed),
        usage: parsed.usage,
        tool_calls: parsed.tool_calls,
        metadata: parsed.metadata,
    })
}

fn map_error_status(status: StatusCode, body: &str) -> AgentError {
    let retryable = matches!(status.as_u16(), 408 | 429 | 500..=599);
    let snippet = truncate_utf8(body.trim(), MAX_ERROR_BODY_BYTES);
    let message = if snippet.is_empty() {
        format!("HTTP {status}")
    } else {
        format!("HTTP {status}: {snippet}")
    };
    AgentError::Adapter { message, retryable }
}

fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...[truncated]", &s[..end])
}
