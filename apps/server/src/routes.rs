use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use agent_adapter_a2a::{A2aAdapter, A2aAdapterConfig, MAX_POLL_COUNT, MIN_POLL_INTERVAL};
use agent_core::{AgentError, AgentId};
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{header, HeaderValue, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use chrono::Utc;
use futures::stream;
use policy_engine::{ApprovalDecision, AuditCategory, AuditDecision, AuditEvent, AuditSink};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use state_store::{
    NodeExecutionRecord, StateError, WorkflowRunId, WorkflowRunRecord, WorkflowStatus,
};
use tokio::sync::broadcast::error::RecvError;
use tokio_util::sync::CancellationToken;
use workflow_engine::WorkflowGraph;
use workflow_planner::{GoalSpec, PlannerError};

use crate::{MetricsGauges, ServerError, ServerState, PROMETHEUS_CONTENT_TYPE};

const DASHBOARD: &str = include_str!("../static/dashboard.html");
const CSP: &str = "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'";

#[derive(Debug, Deserialize)]
struct SubmitWorkflowRequest {
    graph: WorkflowGraph,
    #[serde(default)]
    initial_context: BTreeMap<String, Value>,
    #[serde(default)]
    wait: bool,
}

#[derive(Debug, Serialize)]
struct RunStatusResponse {
    run_id: WorkflowRunId,
    status: WorkflowStatus,
}

#[derive(Debug, Deserialize)]
struct GoalRequest {
    goal: GoalSpec,
    #[serde(default)]
    context_overrides: BTreeMap<String, Value>,
}

#[derive(Debug, Deserialize)]
struct RegisterA2aRequest {
    agent_id: String,
    name: String,
    base_url: String,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default)]
    tags: Vec<String>,
    #[serde(default)]
    streaming: bool,
    #[serde(default = "default_poll_interval_ms")]
    poll_interval_ms: u64,
    #[serde(default)]
    max_polls: u32,
}

#[derive(Debug, Deserialize)]
struct ApprovalDecisionRequest {
    approved: bool,
    approver: String,
    reason_or_comment: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct AuditQuery {
    limit: Option<usize>,
}

#[derive(Debug, Default, Deserialize)]
struct BudgetQuery {
    agent_id: Option<String>,
}

fn default_poll_interval_ms() -> u64 {
    250
}

pub fn build_router(state: Arc<ServerState>) -> Router {
    let api = Router::new()
        .route("/agents", get(list_agents))
        .route("/agents/a2a", post(register_a2a_agent))
        .route("/agents/{agent_id}", delete(delete_agent))
        .route("/workflows", post(submit_workflow))
        .route("/workflows/{run_id}", get(get_workflow))
        .route("/workflows/{run_id}/record", get(get_workflow_record))
        .route("/workflows/{run_id}/cancel", post(cancel_workflow))
        .route("/goals", post(run_goal))
        .route("/approvals", get(list_approvals))
        .route("/approvals/{request_id}/decision", post(decide_approval))
        .route("/budget", get(get_budget))
        .route("/audit", get(get_audit))
        .route("/events/stream", get(events_stream))
        .layer(DefaultBodyLimit::max(state.config.max_request_body_bytes))
        .route_layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            require_api_auth,
        ));
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .route("/", get(dashboard))
        .route("/dashboard", get(dashboard))
        .nest("/api/v1", api)
        .with_state(state)
}

async fn healthz() -> StatusCode {
    StatusCode::OK
}

async fn readyz(State(state): State<Arc<ServerState>>) -> StatusCode {
    if state.is_ready() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn metrics(State(state): State<Arc<ServerState>>, request: Request<Body>) -> Response {
    if state.config.protect_metrics
        && !state
            .auth
            .verify(request.headers().get(header::AUTHORIZATION))
    {
        state.metrics.inc_auth_failures();
        return api_error(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    let body = state.metrics.render(MetricsGauges {
        active_workflows: state.dispatcher.active_runs().len(),
        registered_agents: state.runtime.registry().list_capabilities().len(),
        sse_subscribers: state
            .config
            .max_sse_subscribers
            .saturating_sub(state.sse_permits.available_permits()),
        pending_approvals: state
            .approval_gate
            .as_ref()
            .map_or(0, |gate| gate.list_pending().len()),
    });
    let mut response = body.into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(PROMETHEUS_CONTENT_TYPE),
    );
    response
}

async fn dashboard() -> Response {
    let mut response = Html(DASHBOARD).into_response();
    response
        .headers_mut()
        .insert("content-security-policy", HeaderValue::from_static(CSP));
    response.headers_mut().insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    response
}

async fn require_api_auth(
    State(state): State<Arc<ServerState>>,
    request: Request<Body>,
    next: Next,
) -> Response {
    state.metrics.inc_http_requests();
    if !state
        .auth
        .verify(request.headers().get(header::AUTHORIZATION))
    {
        state.metrics.inc_auth_failures();
        return api_error(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    next.run(request).await
}

async fn list_agents(State(state): State<Arc<ServerState>>) -> Json<Value> {
    let mut agents = state.runtime.registry().list_capabilities();
    agents.sort_by(|a, b| a.agent_id.as_str().cmp(b.agent_id.as_str()));
    Json(json!(agents))
}

async fn register_a2a_agent(
    State(state): State<Arc<ServerState>>,
    Json(request): Json<RegisterA2aRequest>,
) -> Response {
    let agent_id = AgentId::new(request.agent_id);
    if state.runtime.registry().get(&agent_id).is_ok() {
        return api_error(StatusCode::CONFLICT, "agent is already registered");
    }
    if request.max_polls > MAX_POLL_COUNT
        || (request.max_polls > 0
            && Duration::from_millis(request.poll_interval_ms) < MIN_POLL_INTERVAL)
    {
        return api_error(StatusCode::BAD_REQUEST, "invalid A2A polling bounds");
    }
    let mut config = A2aAdapterConfig::new(agent_id, request.name, request.base_url);
    config.headers = request.headers;
    config.tags = request.tags;
    config.streaming = request.streaming;
    config.poll_interval = Duration::from_millis(request.poll_interval_ms);
    config.max_polls = request.max_polls;
    config.ssrf_policy = state.config.ssrf_policy;
    if let Err(error) = A2aAdapter::try_new(config.clone()) {
        let status = if is_ssrf_error(&error) {
            StatusCode::UNPROCESSABLE_ENTITY
        } else {
            StatusCode::BAD_REQUEST
        };
        return api_error(status, &error.to_string());
    }
    let adapter = match state.a2a_connector.connect(config).await {
        Ok(adapter) => adapter,
        Err(AgentError::InvalidRequest(message)) => {
            let status = if is_ssrf_message(&message) {
                StatusCode::UNPROCESSABLE_ENTITY
            } else {
                StatusCode::BAD_REQUEST
            };
            return api_error(status, &message);
        }
        Err(error) => return api_error(StatusCode::BAD_GATEWAY, &error.to_string()),
    };
    let capabilities = adapter.capabilities();
    match state.runtime.register_adapter(adapter) {
        Ok(()) => (StatusCode::CREATED, Json(capabilities)).into_response(),
        Err(error) => api_error(StatusCode::CONFLICT, &error.to_string()),
    }
}

fn is_ssrf_error(error: &AgentError) -> bool {
    matches!(error, AgentError::InvalidRequest(message) if is_ssrf_message(message))
}

fn is_ssrf_message(message: &str) -> bool {
    [
        "SSRF policy",
        "blocked",
        "private",
        "loopback",
        "credentials",
    ]
    .iter()
    .any(|needle| message.contains(needle))
}

async fn delete_agent(
    State(state): State<Arc<ServerState>>,
    Path(agent_id): Path<String>,
) -> Response {
    match state.runtime.registry().unregister(&AgentId::new(agent_id)) {
        Ok(adapter) => Json(adapter.capabilities()).into_response(),
        Err(AgentError::NotFound(_)) => api_error(StatusCode::NOT_FOUND, "agent not found"),
        Err(error) => api_error(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()),
    }
}

async fn submit_workflow(
    State(state): State<Arc<ServerState>>,
    Json(request): Json<SubmitWorkflowRequest>,
) -> Response {
    if let Err(message) = check_graph_bounds(&state, &request.graph) {
        return api_error(StatusCode::BAD_REQUEST, message);
    }
    let run_id = match state
        .dispatcher
        .submit(request.graph, request.initial_context)
        .await
    {
        Ok(run_id) => run_id,
        Err(ServerError::Capacity) => {
            state.metrics.inc_workflows_rejected();
            return api_error(StatusCode::TOO_MANY_REQUESTS, "workflow capacity reached");
        }
        Err(ServerError::Workflow(error)) => {
            return api_error(StatusCode::BAD_REQUEST, &error.to_string());
        }
        Err(error) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()),
    };
    state.metrics.inc_workflows_submitted();
    if request.wait {
        return wait_for_workflow(&state, run_id).await;
    }
    (
        StatusCode::ACCEPTED,
        Json(RunStatusResponse {
            run_id,
            status: WorkflowStatus::Pending,
        }),
    )
        .into_response()
}

fn check_graph_bounds(state: &ServerState, graph: &WorkflowGraph) -> Result<(), &'static str> {
    if graph.nodes.len() > state.config.max_graph_nodes {
        return Err("graph exceeds max_graph_nodes");
    }
    if graph.edges.len() > state.config.max_graph_edges {
        return Err("graph exceeds max_graph_edges");
    }
    Ok(())
}

async fn run_goal(
    State(state): State<Arc<ServerState>>,
    Json(mut request): Json<GoalRequest>,
) -> Response {
    let Some(runner) = &state.goal_runner else {
        return api_error(StatusCode::NOT_IMPLEMENTED, "goal runner is not configured");
    };
    if request.goal.constraints.max_nodes > state.config.max_graph_nodes {
        return api_error(StatusCode::BAD_REQUEST, "goal exceeds max_graph_nodes");
    }
    if let Err(error) = request.goal.validate() {
        return api_error(StatusCode::BAD_REQUEST, &error.to_string());
    }
    request
        .goal
        .initial_context
        .extend(request.context_overrides);
    state.metrics.inc_goals_submitted();
    let cancel = CancellationToken::new();
    let _guard = CancelOnDrop(cancel.clone());
    match tokio::time::timeout(
        state.config.max_goal_timeout,
        runner.run(request.goal, Some(cancel)),
    )
    .await
    {
        Ok(Ok(result)) => Json(result).into_response(),
        Ok(Err(error)) => api_error(planner_error_status(&error), &error.to_string()),
        Err(_) => api_error(StatusCode::GATEWAY_TIMEOUT, "goal run timed out"),
    }
}

pub fn planner_error_status(error: &PlannerError) -> StatusCode {
    match error {
        PlannerError::InvalidPlan(_) | PlannerError::InvalidConfig(_) => StatusCode::BAD_REQUEST,
        PlannerError::NoMatchingAgent(_) => StatusCode::UNPROCESSABLE_ENTITY,
        PlannerError::Cancelled => StatusCode::REQUEST_TIMEOUT,
        PlannerError::TimedOut(_) => StatusCode::GATEWAY_TIMEOUT,
        PlannerError::Agent(_) | PlannerError::Workflow(_) | PlannerError::Evaluator(_) => {
            StatusCode::BAD_GATEWAY
        }
    }
}

struct CancelOnDrop(CancellationToken);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

async fn list_approvals(State(state): State<Arc<ServerState>>) -> Json<Value> {
    Json(json!(state
        .approval_gate
        .as_ref()
        .map_or_else(Vec::new, |gate| gate.list_pending())))
}

async fn decide_approval(
    State(state): State<Arc<ServerState>>,
    Path(request_id): Path<String>,
    Json(request): Json<ApprovalDecisionRequest>,
) -> Response {
    if request.approver.trim().is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "approver must not be empty");
    }
    if !request.approved
        && request
            .reason_or_comment
            .as_deref()
            .is_none_or(|reason| reason.trim().is_empty())
    {
        return api_error(StatusCode::BAD_REQUEST, "rejection reason is required");
    }
    let Some(gate) = &state.approval_gate else {
        return api_error(StatusCode::NOT_FOUND, "approval request not found");
    };
    let Some(pending) = gate
        .list_pending()
        .into_iter()
        .find(|item| item.request_id == request_id)
    else {
        return api_error(StatusCode::NOT_FOUND, "approval request not found");
    };
    let decision = if request.approved {
        ApprovalDecision::Approved {
            approver: request.approver,
            comment: request.reason_or_comment,
            decided_at: Utc::now(),
        }
    } else {
        ApprovalDecision::Rejected {
            approver: request.approver,
            reason: request.reason_or_comment.unwrap_or_default(),
            decided_at: Utc::now(),
        }
    };
    if let Err(error) = gate.decide(&request_id, decision) {
        let message = error.to_string();
        let status = approval_error_status(&message);
        return api_error(status, &message);
    }
    if let Some(audit) = &state.audit_log {
        let _ = audit
            .record(AuditEvent {
                seq: 0,
                timestamp: Utc::now(),
                actor_agent_id: pending.actor_agent_id,
                execution_id: pending.execution_id,
                category: AuditCategory::Approval,
                action: "approval.decision".into(),
                decision: if request.approved {
                    AuditDecision::Approved
                } else {
                    AuditDecision::Denied
                },
                details: json!({"request_id": request_id}),
            })
            .await;
    }
    Json(json!({"request_id": request_id, "status": "decided"})).into_response()
}

fn approval_error_status(message: &str) -> StatusCode {
    if message.contains("waiter dropped") {
        StatusCode::GONE
    } else if message.contains("not found or already closed") {
        StatusCode::CONFLICT
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    }
}

async fn get_budget(
    State(state): State<Arc<ServerState>>,
    Query(query): Query<BudgetQuery>,
) -> Json<Value> {
    let Some(budget) = &state.budget else {
        return Json(json!({"global": null, "agent": null}));
    };
    let agent = query.agent_id.map(|id| {
        let id = AgentId::new(id);
        json!({
            "agent_id": id,
            "usage": budget.agent_usage(&id),
            "reserved": budget.agent_reserved(&id)
        })
    });
    Json(json!({
        "global": {
            "usage": budget.global_usage(),
            "reserved": budget.global_reserved()
        },
        "agent": agent
    }))
}

async fn get_audit(
    State(state): State<Arc<ServerState>>,
    Query(query): Query<AuditQuery>,
) -> Json<Value> {
    let limit = query
        .limit
        .unwrap_or(100)
        .min(state.config.max_audit_query_limit);
    Json(json!(state
        .audit_log
        .as_ref()
        .map_or_else(Vec::new, |audit| audit.recent(limit))))
}

async fn events_stream(State(state): State<Arc<ServerState>>) -> Response {
    let permit = match Arc::clone(&state.sse_permits).try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            return api_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "maximum SSE subscribers reached",
            );
        }
    };
    let mut events = state.runtime.subscribe();
    let (tx, rx) = tokio::sync::mpsc::channel(state.config.sse_buffer_capacity);
    tokio::spawn(async move {
        loop {
            let received = tokio::select! {
                _ = tx.closed() => break,
                received = events.recv() => received,
            };
            let event = match received {
                Ok(event) => Event::default()
                    .event("agent_event")
                    .json_data(event)
                    .unwrap_or_else(|_| Event::default().event("serialization_error")),
                Err(RecvError::Lagged(count)) => Event::default()
                    .event("lagged")
                    .json_data(json!({"dropped": count}))
                    .unwrap_or_else(|_| Event::default().event("lagged")),
                Err(RecvError::Closed) => break,
            };
            if tx
                .send(Ok::<_, std::convert::Infallible>(event))
                .await
                .is_err()
            {
                break;
            }
        }
    });
    let output = stream::unfold((rx, permit), |(mut rx, permit)| async move {
        rx.recv().await.map(|event| (event, (rx, permit)))
    });
    Sse::new(output)
        .keep_alive(KeepAlive::default())
        .into_response()
}

async fn wait_for_workflow(state: &ServerState, run_id: WorkflowRunId) -> Response {
    let poll = async {
        loop {
            match state.store.load_checkpoint(&run_id).await {
                Ok(checkpoint) if is_terminal(checkpoint.run.status) => {
                    return Ok::<_, StateError>(RunStatusResponse {
                        run_id: checkpoint.run.run_id,
                        status: checkpoint.run.status,
                    });
                }
                Ok(_) => tokio::time::sleep(Duration::from_millis(10)).await,
                Err(error) => return Err(error),
            }
        }
    };
    match tokio::time::timeout(state.config.max_workflow_wait_timeout, poll).await {
        Ok(Ok(response)) => (StatusCode::OK, Json(response)).into_response(),
        Ok(Err(error)) => api_error(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()),
        Err(_) => api_error(StatusCode::GATEWAY_TIMEOUT, "workflow wait timed out"),
    }
}

async fn get_workflow(
    State(state): State<Arc<ServerState>>,
    Path(run_id): Path<String>,
) -> Response {
    match state.store.get_run(&WorkflowRunId(run_id)).await {
        Ok(run) => Json(run).into_response(),
        Err(StateError::NotFound(_)) => api_error(StatusCode::NOT_FOUND, "workflow run not found"),
        Err(error) => api_error(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()),
    }
}

#[derive(Debug)]
enum CapError {
    TooLarge,
    Serialize(String),
}

struct CappedWriter {
    buf: Vec<u8>,
    cap: usize,
}

impl std::io::Write for CappedWriter {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if self.buf.len() + data.len() > self.cap {
            return Err(std::io::Error::new(
                std::io::ErrorKind::OutOfMemory,
                "serialized record exceeds cap",
            ));
        }
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn serialize_capped<T: Serialize>(value: &T, cap: usize) -> Result<Vec<u8>, CapError> {
    let mut writer = CappedWriter {
        buf: Vec::new(),
        cap,
    };
    match serde_json::to_writer(&mut writer, value) {
        Ok(()) => Ok(writer.buf),
        Err(error) if error.is_io() => Err(CapError::TooLarge),
        Err(error) => Err(CapError::Serialize(error.to_string())),
    }
}

#[derive(Serialize)]
struct WorkflowRecordResponse {
    schema_version: u32,
    run: WorkflowRunRecord,
    nodes: Vec<NodeExecutionRecord>,
    context_snapshot: Value,
}

async fn get_workflow_record(
    State(state): State<Arc<ServerState>>,
    Path(run_id): Path<String>,
) -> Response {
    if !state.auth.is_enabled() {
        return api_error(
            StatusCode::FORBIDDEN,
            "workflow record endpoint requires an API token",
        );
    }
    let Ok(_permit) = state.record_permits.try_acquire() else {
        return api_error(
            StatusCode::TOO_MANY_REQUESTS,
            "too many concurrent record builds",
        );
    };
    let checkpoint = match state.store.load_checkpoint(&WorkflowRunId(run_id)).await {
        Ok(checkpoint) => checkpoint,
        Err(StateError::NotFound(_)) => {
            return api_error(StatusCode::NOT_FOUND, "workflow run not found");
        }
        Err(error) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()),
    };
    let record = WorkflowRecordResponse {
        schema_version: 1,
        run: checkpoint.run,
        nodes: checkpoint.nodes.into_values().collect(),
        context_snapshot: checkpoint.context_snapshot,
    };
    let body = match serialize_capped(&record, state.config.max_record_bytes) {
        Ok(body) => body,
        Err(CapError::TooLarge) => {
            return api_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "workflow record exceeds max_record_bytes",
            );
        }
        Err(CapError::Serialize(error)) => {
            return api_error(StatusCode::INTERNAL_SERVER_ERROR, &error);
        }
    };
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        body,
    )
        .into_response()
}

async fn cancel_workflow(
    State(state): State<Arc<ServerState>>,
    Path(run_id): Path<String>,
) -> Response {
    let run_id = WorkflowRunId(run_id);
    let run = match state.store.get_run(&run_id).await {
        Ok(run) => run,
        Err(StateError::NotFound(_)) => {
            return api_error(StatusCode::NOT_FOUND, "workflow run not found");
        }
        Err(error) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()),
    };
    if is_terminal(run.status) {
        return api_error(StatusCode::CONFLICT, "workflow run already terminal");
    }
    if state.dispatcher.active_runs().cancel(&run_id) {
        return (
            StatusCode::ACCEPTED,
            Json(json!({"run_id": run_id, "status": "cancel_requested"})),
        )
            .into_response();
    }
    if run.status == WorkflowStatus::Pending && run.lease_owner.is_none() {
        return match state
            .store
            .update_run_status(&run_id, WorkflowStatus::Cancelled, None)
            .await
        {
            Ok(()) => (
                StatusCode::ACCEPTED,
                Json(json!({"run_id": run_id, "status": "cancelled"})),
            )
                .into_response(),
            Err(error) => api_error(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()),
        };
    }
    api_error(
        StatusCode::CONFLICT,
        "run is owned by a remote worker without local cancellation channel",
    )
}

fn is_terminal(status: WorkflowStatus) -> bool {
    matches!(
        status,
        WorkflowStatus::Completed | WorkflowStatus::Failed | WorkflowStatus::Cancelled
    )
}

fn api_error(status: StatusCode, message: &str) -> Response {
    let mut response = (status, Json(json!({"error": message}))).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_approval_races_and_dropped_waiters() {
        assert_eq!(
            approval_error_status("approval request 'a' not found or already closed"),
            StatusCode::CONFLICT
        );
        assert_eq!(
            approval_error_status("approval request 'a' waiter dropped before decision"),
            StatusCode::GONE
        );
    }
}

#[cfg(test)]
mod record_cap_tests {
    use super::{serialize_capped, CapError};

    #[test]
    fn serialize_capped_stops_at_the_limit_without_building_the_whole_body() {
        let big = serde_json::json!({ "v": "x".repeat(10_000) });
        assert!(matches!(
            serialize_capped(&big, 1_000),
            Err(CapError::TooLarge)
        ));
        let bytes = serialize_capped(&serde_json::json!({"a": 1}), 1_000).unwrap();
        assert_eq!(bytes, br#"{"a":1}"#);
    }

    #[test]
    fn serialize_capped_allows_a_body_of_exactly_the_limit() {
        let value = serde_json::json!({"a": 1});
        let exact = serde_json::to_vec(&value).unwrap().len();
        assert!(serialize_capped(&value, exact).is_ok());
        assert!(matches!(
            serialize_capped(&value, exact - 1),
            Err(CapError::TooLarge)
        ));
    }
}
