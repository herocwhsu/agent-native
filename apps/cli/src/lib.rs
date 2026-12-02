//! Command-line client for the Agent Native control-plane API.

pub mod cli;
pub mod client;
pub mod output;

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;
use std::time::Instant;

use eventsource_stream::Eventsource;
use futures::StreamExt;
use reqwest::Method;
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use workflow_engine::WorkflowGraph;
use workflow_evaluator::GoalSpec;

pub use cli::{CliArgs, Command, OutputFormat};
pub use client::{decode_http_error, CliClient, CliError};
pub use output::render_output;

pub fn read_workflow_request(
    graph_path: &Path,
    context_path: Option<&Path>,
) -> Result<Value, CliError> {
    let graph: WorkflowGraph = read_json(graph_path)?;
    let initial_context = read_context(context_path)?;
    Ok(json!({"graph": graph, "initial_context": initial_context, "wait": false}))
}

pub fn read_goal_request(goal_path: &Path, context_path: Option<&Path>) -> Result<Value, CliError> {
    let goal: GoalSpec = read_json(goal_path)?;
    let context_overrides = read_context(context_path)?;
    Ok(json!({"goal": goal, "context_overrides": context_overrides}))
}

fn read_context(path: Option<&Path>) -> Result<BTreeMap<String, Value>, CliError> {
    path.map(read_json)
        .transpose()
        .map(Option::unwrap_or_default)
}

fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T, CliError> {
    let bytes = std::fs::read(path).map_err(|source| CliError::Io {
        path: path.display().to_string(),
        source,
    })?;
    serde_json::from_slice(&bytes).map_err(|source| CliError::JsonFile {
        path: path.display().to_string(),
        source,
    })
}

pub async fn execute(args: CliArgs, cancel: CancellationToken) -> Result<String, CliError> {
    let timeout = Duration::from_secs(args.timeout_secs);
    let client = CliClient::new(args.server.clone(), args.token.clone(), timeout)?;
    let value = match &args.command {
        Command::Health => client.get("healthz").await?,
        Command::Ready => client.get("readyz").await?,
        Command::Agents(command) => execute_agents(&client, command).await?,
        Command::Workflow(command) => {
            return execute_workflow(&client, command, args.timeout_secs, args.output, cancel)
                .await;
        }
        Command::Goal(command) => execute_goal(&client, command).await?,
        Command::Approvals(command) => execute_approvals(&client, command).await?,
        Command::Budget(command) => {
            let query = command
                .agent_id
                .as_ref()
                .map(|id| vec![("agent_id", id.clone())])
                .unwrap_or_default();
            let request = client.request_segments(Method::GET, &["api", "v1", "budget"], &query)?;
            client.send_request(request).await?
        }
        Command::Audit(command) => {
            let query = command
                .limit
                .map(|limit| vec![("limit", limit.to_string())])
                .unwrap_or_default();
            let request = client.request_segments(Method::GET, &["api", "v1", "audit"], &query)?;
            client.send_request(request).await?
        }
        Command::Events(command) => {
            stream_events(&client, command.limit, args.timeout_secs, cancel).await?
        }
    };
    render_output(&value, args.output)
}

async fn execute_agents(
    client: &CliClient,
    command: &cli::AgentsCommand,
) -> Result<Value, CliError> {
    match &command.command {
        cli::AgentsSubcommand::List => client.get("api/v1/agents").await,
        cli::AgentsSubcommand::RegisterA2a(args) => {
            client
                .post(
                    "api/v1/agents/a2a",
                    &json!({
                        "agent_id": args.id,
                        "name": args.name,
                        "base_url": args.url.as_str(),
                        "tags": args.tag
                    }),
                )
                .await
        }
        cli::AgentsSubcommand::Remove { agent_id } => {
            let request =
                client.request_segments(Method::DELETE, &["api", "v1", "agents", agent_id], &[])?;
            client.send_request(request).await
        }
    }
}

async fn execute_workflow(
    client: &CliClient,
    command: &cli::WorkflowCommand,
    timeout_secs: u64,
    output: OutputFormat,
    cancel: CancellationToken,
) -> Result<String, CliError> {
    let value = match &command.command {
        cli::WorkflowSubcommand::Run(args) => {
            let started = Instant::now();
            let request = read_workflow_request(&args.file, args.context.as_deref())?;
            let submitted = client.post("api/v1/workflows", &request).await?;
            if !args.wait {
                submitted
            } else {
                let run_id = submitted
                    .get("run_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        CliError::EventStream("workflow response omitted run_id".into())
                    })?;
                let timeout = Duration::from_secs(timeout_secs);
                let remaining = timeout.saturating_sub(started.elapsed());
                if remaining.is_zero() {
                    return Err(CliError::Timeout(timeout_secs));
                }
                poll_workflow(
                    client,
                    run_id,
                    Duration::from_millis(args.poll_interval_ms.max(50)),
                    remaining,
                    timeout_secs,
                    cancel,
                )
                .await?
            }
        }
        cli::WorkflowSubcommand::Status { run_id } => {
            let request =
                client.request_segments(Method::GET, &["api", "v1", "workflows", run_id], &[])?;
            client.send_request(request).await?
        }
        cli::WorkflowSubcommand::Record(args) => {
            let request = client.request_segments(
                Method::GET,
                &["api", "v1", "workflows", &args.run_id, "record"],
                &[],
            )?;
            let record = client.send_request(request).await?;
            return match &args.out {
                Some(path) => {
                    write_record_file(path, &record)?;
                    render_output(
                        &json!({"status": "ok", "path": path.display().to_string()}),
                        output,
                    )
                }
                None => Ok(serde_json::to_string_pretty(&record)?),
            };
        }
        cli::WorkflowSubcommand::Cancel { run_id } => {
            let request = client.request_segments(
                Method::POST,
                &["api", "v1", "workflows", run_id, "cancel"],
                &[],
            )?;
            client.send_request(request).await?
        }
    };
    render_output(&value, output)
}

fn write_record_file(path: &Path, value: &Value) -> Result<(), CliError> {
    use std::io::Write;
    let mut bytes = serde_json::to_vec_pretty(value)?;
    bytes.push(b'\n');
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path).map_err(|source| CliError::Io {
        path: path.display().to_string(),
        source,
    })?;
    file.write_all(&bytes).map_err(|source| CliError::Io {
        path: path.display().to_string(),
        source,
    })
}

async fn poll_workflow(
    client: &CliClient,
    run_id: &str,
    interval: Duration,
    remaining: Duration,
    timeout_secs: u64,
    cancel: CancellationToken,
) -> Result<Value, CliError> {
    let poll = async {
        loop {
            let request =
                client.request_segments(Method::GET, &["api", "v1", "workflows", run_id], &[])?;
            let run = client.send_request(request).await?;
            if run
                .get("status")
                .and_then(Value::as_str)
                .is_some_and(|status| matches!(status, "completed" | "failed" | "cancelled"))
            {
                return Ok(run);
            }
            tokio::select! {
                _ = cancel.cancelled() => return Err(CliError::Cancelled),
                _ = tokio::time::sleep(interval) => {}
            }
        }
    };
    tokio::time::timeout(remaining, poll)
        .await
        .map_err(|_| CliError::Timeout(timeout_secs))?
}

async fn execute_goal(client: &CliClient, command: &cli::GoalCommand) -> Result<Value, CliError> {
    match &command.command {
        cli::GoalSubcommand::Run(args) => {
            let request = read_goal_request(&args.file, args.context.as_deref())?;
            client.post("api/v1/goals", &request).await
        }
    }
}

async fn execute_approvals(
    client: &CliClient,
    command: &cli::ApprovalsCommand,
) -> Result<Value, CliError> {
    match &command.command {
        cli::ApprovalsSubcommand::List => client.get("api/v1/approvals").await,
        cli::ApprovalsSubcommand::Approve {
            request_id,
            approver,
            comment,
        } => decide_approval(client, request_id, true, approver, comment.as_deref()).await,
        cli::ApprovalsSubcommand::Reject {
            request_id,
            approver,
            reason,
        } => decide_approval(client, request_id, false, approver, Some(reason)).await,
    }
}

async fn decide_approval(
    client: &CliClient,
    request_id: &str,
    approved: bool,
    approver: &str,
    reason_or_comment: Option<&str>,
) -> Result<Value, CliError> {
    let request = client
        .request_segments(
            Method::POST,
            &["api", "v1", "approvals", request_id, "decision"],
            &[],
        )?
        .json(&json!({
            "approved": approved,
            "approver": approver,
            "reason_or_comment": reason_or_comment
        }));
    client.send_request(request).await
}

async fn stream_events(
    client: &CliClient,
    limit: Option<usize>,
    timeout_secs: u64,
    cancel: CancellationToken,
) -> Result<Value, CliError> {
    if limit == Some(0) {
        return Ok(Value::Array(Vec::new()));
    }
    let request = client.request_segments(Method::GET, &["api", "v1", "events", "stream"], &[])?;
    let connect_cancel = cancel.clone();
    let connect = || {
        let cancel = connect_cancel.clone();
        let request = request.try_clone().expect("SSE GET request is clonable");
        async move {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => Ok(None),
                response = request.send() => response.map(Some).map_err(CliError::from),
            }
        }
    };
    let receive = |response: reqwest::Response| {
        let cancel = cancel.clone();
        async move {
            let status = response.status();
            if !status.is_success() {
                let bytes = response.bytes().await?;
                return Err(decode_http_error(status, &bytes));
            }
            let mut stream = response.bytes_stream().eventsource();
            let mut events = Vec::new();
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Ok(Value::Array(events)),
                    event = stream.next() => {
                        let Some(event) = event else { return Ok(Value::Array(events)); };
                        let event = event.map_err(|error| CliError::EventStream(error.to_string()))?;
                        if !matches!(event.event.as_str(), "agent_event" | "lagged") {
                            continue;
                        }
                        let data = serde_json::from_str(&event.data)
                            .unwrap_or(Value::String(event.data));
                        events.push(json!({"event": event.event, "data": data}));
                        if limit.is_some_and(|limit| events.len() >= limit) {
                            return Ok(Value::Array(events));
                        }
                    }
                }
            }
        }
    };
    if limit.is_some() {
        let limited = async {
            let Some(response) = connect().await? else {
                return Ok(Value::Array(Vec::new()));
            };
            receive(response).await
        };
        tokio::time::timeout(Duration::from_secs(timeout_secs), limited)
            .await
            .map_err(|_| CliError::Timeout(timeout_secs))?
    } else {
        let response = tokio::time::timeout(Duration::from_secs(timeout_secs), connect())
            .await
            .map_err(|_| CliError::Timeout(timeout_secs))??;
        match response {
            Some(response) => receive(response).await,
            None => Ok(Value::Array(Vec::new())),
        }
    }
}
