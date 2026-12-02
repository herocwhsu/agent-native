use std::time::Duration;

use reqwest::{Method, StatusCode};
use serde::Serialize;
use serde_json::Value;
use url::Url;

use crate::cli::Secret;

#[derive(Debug, thiserror::Error)]
pub enum CliError {
    #[error("HTTP {status}: {message}")]
    Http { status: StatusCode, message: String },
    #[error("request failed: {0}")]
    Request(#[from] reqwest::Error),
    #[error("I/O failed for {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid JSON in {path}: {source}")]
    JsonFile {
        path: String,
        #[source]
        source: serde_json::Error,
    },
    #[error("JSON serialization failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid server URL: {0}")]
    Url(#[from] url::ParseError),
    #[error("server URL cannot be used as a hierarchical base URL")]
    InvalidBaseUrl,
    #[error("operation timed out after {0} seconds")]
    Timeout(u64),
    #[error("operation cancelled")]
    Cancelled,
    #[error("event stream failed: {0}")]
    EventStream(String),
}

impl CliError {
    pub fn exit_code(&self) -> u8 {
        1
    }
}

#[derive(Clone, Debug)]
pub struct CliClient {
    base_url: Url,
    token: Option<Secret>,
    client: reqwest::Client,
    timeout: Duration,
}

impl CliClient {
    pub fn new(base_url: Url, token: Option<Secret>, timeout: Duration) -> Result<Self, CliError> {
        let client = reqwest::Client::builder().build()?;
        Ok(Self {
            base_url,
            token,
            client,
            timeout,
        })
    }

    pub fn request(&self, method: Method, path: &str) -> Result<reqwest::RequestBuilder, CliError> {
        let segments = path
            .split('/')
            .filter(|segment| !segment.is_empty())
            .collect::<Vec<_>>();
        self.request_segments(method, &segments, &[])
    }

    pub fn request_segments(
        &self,
        method: Method,
        segments: &[&str],
        query: &[(&str, String)],
    ) -> Result<reqwest::RequestBuilder, CliError> {
        let mut url = self.base_url.clone();
        {
            let mut path = url
                .path_segments_mut()
                .map_err(|_| CliError::InvalidBaseUrl)?;
            path.pop_if_empty();
            path.extend(segments);
        }
        url.query_pairs_mut()
            .extend_pairs(query.iter().map(|(key, value)| (*key, value.as_str())));
        let request = self.client.request(method, url);
        Ok(match &self.token {
            Some(token) => request.bearer_auth(token.expose()),
            None => request,
        })
    }

    pub async fn get(&self, path: &str) -> Result<Value, CliError> {
        self.send(self.request(Method::GET, path)?).await
    }

    pub async fn delete(&self, path: &str) -> Result<Value, CliError> {
        self.send(self.request(Method::DELETE, path)?).await
    }

    pub async fn post<T: Serialize + ?Sized>(
        &self,
        path: &str,
        body: &T,
    ) -> Result<Value, CliError> {
        self.send(self.request(Method::POST, path)?.json(body))
            .await
    }

    pub async fn send_request(&self, request: reqwest::RequestBuilder) -> Result<Value, CliError> {
        self.send(request).await
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> Result<Value, CliError> {
        let response = request.timeout(self.timeout).send().await?;
        let status = response.status();
        let bytes = response.bytes().await?;
        if !status.is_success() {
            return Err(decode_http_error(status, &bytes));
        }
        if bytes.is_empty() {
            return Ok(serde_json::json!({"status": "ok"}));
        }
        Ok(serde_json::from_slice(&bytes)?)
    }
}

pub fn decode_http_error(status: StatusCode, body: &[u8]) -> CliError {
    let message = serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|value| {
            value
                .get("error")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| {
            let text = String::from_utf8_lossy(body).trim().to_owned();
            if text.is_empty() {
                status
                    .canonical_reason()
                    .unwrap_or("request failed")
                    .to_owned()
            } else {
                text
            }
        });
    CliError::Http { status, message }
}
