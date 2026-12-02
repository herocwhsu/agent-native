# Phase 5: Agent Platform Specification

**Status:** Reviewed & Ready for Implementation (Dual Spec Review Applied)  
**Branch:** `feat/phase-5-agent-platform`  
**Depends on:** Phases 1–4 (`agent-core`..`agent-runtime`, `state-store`, `context-manager`, `workflow-engine`, `workflow-evaluator`, `workflow-planner`, `policy-engine`, `tool-gateway`)

## 1. Objective

Phase 5 delivers the **Agent Platform** layer on top of Phases 1–4 while keeping all Phase 1–4 public trait signatures frozen:

1. **`crates/agent-adapters/a2a` (`agent-adapter-a2a`)**: Remote A2A (v0.1 JSON-RPC 2.0 + `/.well-known/agent.json`) protocol adapter implementing `agent_core::AgentAdapter`, with in-process `SsrfResolver` DNS pinning, redirect/proxy hardening, cross-origin credential protection, redacted headers, bounded RPC/SSE reads, and early-cancel suppression.
2. **`apps/worker` (`agent-native-worker`)**: Distributed Apalis worker binary & library executing queued `WorkflowJob` runs (`MemoryStorage` and `PostgresStorage` + `Pubsub`), retiring Phase 2's deferred `list_stale_runs` sweeper with safe re-enqueue idempotency keys, and implementing `DrainAndRelease` vs `CancelInFlight` shutdown semantics.
3. **`apps/server` (`agent-native-server`)**: Axum HTTP/SSE control-plane API (`Router` library + binary) exposing health/readiness probes, Prometheus text metrics, agent & A2A dynamic registration, workflow submission/status/cancel, goal execution (`GoalRunner`), interactive approval listing/decisions (`InteractiveApprovalGate`), budget & audit queries, live SSE event streaming (`AgentRuntime::subscribe()`), constant-time hashed Bearer auth, and an XSS-hardened embedded web dashboard (`static/dashboard.html`).
4. **`apps/cli` (`agent-native-cli`)**: `clap`-based CLI library & binary interacting with `agent-native-server` across all control-plane operations (workflows, goals, agents, approvals, budget, audit, SSE stream) with table/JSON output and end-to-end integration tests against an in-process server.

Note: `workflow-engine` receives one strictly additive helper (`apalis_worker::prepare_pending_run`) to deduplicate graph/context validation and `Pending` run creation between `submit_workflow` and `apps/server` Direct/Queue dispatchers without changing any trait signature.

---

## 2. Crate-by-Crate Architecture & Public Contracts

### 2.1 `crates/agent-adapters/a2a` (`agent-adapter-a2a`)

Protocol pinned to **A2A v0.1**: `GET /.well-known/agent.json`, JSON-RPC 2.0 `tasks/send`, `tasks/sendSubscribe` (SSE), `tasks/get`, and `tasks/cancel`.

#### Configuration & SSRF Hardening
```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SsrfPolicy {
    pub allow_http: bool,
    pub block_private_ips: bool,
    pub allow_redirects: bool,
    pub allow_cross_origin_card_url: bool,
}

impl Default for SsrfPolicy {
    /// Local-dev friendly default: HTTP allowed, redirects disabled, private IPs allowed, same-origin card URL required.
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
    /// Production strict preset: requires HTTPS, blocks loopback/private/link-local/NAT64/6to4/CGNAT/benchmarking/reserved/multicast/unspecified IPs, disables env proxies & redirects, requires same-origin card URL.
    pub fn strict() -> Self {
        Self {
            allow_http: false,
            block_private_ips: true,
            allow_redirects: false,
            allow_cross_origin_card_url: false,
        }
    }
}

pub const MIN_POLL_INTERVAL: Duration = Duration::from_millis(50);
pub const MAX_POLL_COUNT: u32 = 120;
pub const MAX_AGENT_CARD_BYTES: usize = 256 * 1024;
pub const MAX_RPC_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_SSE_EVENT_BYTES: usize = 1024 * 1024;
pub const MAX_ERROR_BODY_BYTES: usize = 256;
pub const MAX_PENDING_REMOTE_CANCELS: usize = 1024;

#[derive(Clone)]
pub struct A2aAdapterConfig {
    pub agent_id: AgentId,
    pub name: String,
    pub base_url: String,
    pub agent_card_path: String,          // default "/.well-known/agent.json"
    pub rpc_path: String,                 // default "/"
    pub connect_timeout: Duration,        // default 10s
    pub request_timeout: Option<Duration>,// default Some(120s); applied ONLY per unary HTTP request, NEVER on SSE streams
    pub poll_interval: Duration,          // default 250ms (>= 50ms when max_polls > 0)
    pub max_polls: u32,                   // default 0 (<= MAX_POLL_COUNT)
    pub headers: BTreeMap<String, String>,
    pub tags: Vec<String>,
    pub streaming: bool,
    pub ssrf_policy: SsrfPolicy,
}
```
- **Custom `Debug`:** Redacts all values in `headers` as `"[REDACTED]"` (matching `HttpAdapterConfig`).
- **SSRF & Header Validation (`validate_url` + `SsrfResolver`):**
  - Reject empty `agent_id` / `name`, invalid URLs, schemes outside `http`/`https` (require `https` when `!ssrf_policy.allow_http`), missing host, or embedded `username`/`password` in URL.
  - Reject header names/values containing `\r`/`\n`, invalid HTTP syntax, OR reserved hop-by-hop / smuggling / protocol headers (`host`, `content-length`, `transfer-encoding`, `connection`, `te`, `trailer`, `upgrade`, `proxy-connection`, `keep-alive`, `idempotency-key`).
  - Disable automatic redirects (`reqwest::redirect::Policy::none()`) whenever `!ssrf_policy.allow_redirects`. When `ssrf_policy.block_private_ips` is `true`, ALSO configure `.no_proxy()` on `reqwest::ClientBuilder` (preventing `HTTP_PROXY`/`HTTPS_PROXY` SSRF bypass) and install a custom `reqwest::dns::Resolve` implementation (`SsrfDnsResolver`) that resolves DNS inside `reqwest` and filters **every resolved `SocketAddr`** against blocked ranges before returning addresses to the socket connector (eliminating DNS rebinding TOCTOU).
  - Blocked host/IP filter covers:
    - Hostnames `localhost`, `localhost.`, `*.localhost`
    - IPv4: `0.0.0.0/8` (unspecified), `10.0.0.0/8` (private), `100.64.0.0/10` (CGNAT), `127.0.0.0/8` (loopback), `169.254.0.0/16` (link-local/metadata), `172.16.0.0/12` (private), `192.0.0.0/24` (IETF protocol), `192.0.2.0/24` (TEST-NET-1), `192.168.0.0/16` (private), `198.18.0.0/15` (benchmarking), `198.51.100.0/24`, `203.0.113.0/24`, `224.0.0.0/4` (multicast), `240.0.0.0/4` (reserved), `255.255.255.255/32` (broadcast)
    - IPv6: `::/128` (unspecified), `::1/128` (loopback), `fc00::/7` (ULA), `fe80::/10` (link-local), `ff00::/8` (multicast), `64:ff9b::/96` & `64:ff9b:1::/48` (NAT64), `2002::/16` (6to4), `2001:db8::/32` (doc), and IPv4-mapped IPv6 (`::ffff:0:0/96`, unwrapped to IPv4 rules) and IPv4-compatible IPv6.
  - Validate `poll_interval >= MIN_POLL_INTERVAL` when `max_polls > 0`, and `max_polls <= MAX_POLL_COUNT`.

#### A2A Protocol Types (`protocol.rs`)
- `A2aAgentCard`: `name`, `description: Option<String>`, `url: String`, `version: Option<String>`, `capabilities: A2aCapabilities` (`streaming: bool`, `push_notifications: bool`, `state_transition_history: bool`), `skills: Vec<A2aSkill>` (`id`, `name`, `description: Option<String>`, `tags: Vec<String>`), `default_input_modes: Vec<String>`, `default_output_modes: Vec<String>`.
- `#[serde(rename_all = "kebab-case")] pub enum A2aTaskState`: `Submitted`, `Working`, `InputRequired`, `Completed`, `Canceled`, `Failed`, `Unknown`.
- `#[serde(tag = "type", rename_all = "lowercase")] pub enum A2aPart`: `Text { text: String }`, `Data { data: serde_json::Value }`, `File { name: Option<String>, mime_type: Option<String>, uri: Option<String> }`.
- `A2aMessage`: `role: String`, `parts: Vec<A2aPart>`, `metadata: BTreeMap<String, serde_json::Value>`.
- `A2aArtifact`: `name: Option<String>`, `parts: Vec<A2aPart>`, `index: Option<u32>`, `last_chunk: Option<bool>`.
- `A2aTaskStatus`: `state: A2aTaskState`, `message: Option<A2aMessage>`, `timestamp: Option<String>`.
- `A2aTask`: `id: String`, `session_id: Option<String>`, `status: A2aTaskStatus`, `artifacts: Option<Vec<A2aArtifact>>`, `metadata: BTreeMap<String, serde_json::Value>`.
- Streaming events (`A2aStreamResult`, untagged or `status`/`artifact` discrimination):
  - `StatusUpdate { id: String, status: A2aTaskStatus, r#final: bool, metadata }`
  - `ArtifactUpdate { id: String, artifact: A2aArtifact, r#final: Option<bool>, metadata }`
- JSON-RPC 2.0 envelope: `JsonRpcRequest<P>` & `JsonRpcResponse<R>`.

#### Adapter Behavior (`A2aAdapter` implementing `agent_core::AgentAdapter` ONLY)
- Constructors & Discovery:
  - `pub fn try_new(config: A2aAdapterConfig) -> Result<Self, AgentError>`
  - `pub async fn discover_and_connect(config: A2aAdapterConfig) -> Result<Self, AgentError>`: creates adapter, executes `discover_agent_card()`, sets `effective_rpc_url` (enforcing same origin with `base_url` unless `ssrf_policy.allow_cross_origin_card_url == true`, in which case custom configured `headers` MUST be stripped for cross-origin RPC/cancel calls!), updates `supports_streaming = config.streaming && card.capabilities.streaming`, and merges skill tags.
  - `pub async fn discover_agent_card(&self) -> Result<A2aAgentCard, AgentError>`: `GET` card endpoint using streaming chunked read capped at `MAX_AGENT_CARD_BYTES`, validates `card.url` against `ssrf_policy` + origin rule, caches card.
- `capabilities(&self) -> &AgentCapabilities` (returns full `AgentCapabilities` including `confirms_remote_cancel: true`, `supports_cancellation: true`, `supports_tools: false`, `max_concurrency: None`).
- `execute(&self, req: AgentRequest, ctx: ExecutionContext) -> Result<AgentResponse, AgentError>`:
  - Checks `early_cancelled` (`MAX_PENDING_REMOTE_CANCELS`); if `ctx.execution_id` was already cancelled before `execute()` registered, consumes the marker and returns `Err(AgentError::Cancelled)` immediately without issuing `tasks/send`!
  - Registers `ActiveExecution` + `ActiveExecutionGuard`.
  - **Non-streaming path** (`!self.capabilities.supports_streaming`):
    - Sends JSON-RPC `tasks/send` (`timeout` = `config.request_timeout` on this request builder) with `Idempotency-Key`, bounded read (`MAX_RPC_RESPONSE_BYTES`). Non-2xx reads up to `MAX_ERROR_BODY_BYTES`.
    - `Completed` -> concatenates text parts (`artifacts` else `status.message`) into `AgentResponse { finish_reason: FinishReason::Completed, ... }`.
    - `Canceled` -> `Err(AgentError::Cancelled)`.
    - `Failed` / `InputRequired` / `Unknown` -> `Err(AgentError::Adapter { message, retryable: false })`.
    - `Submitted` / `Working`: if `max_polls == 0`, returns `Err(AgentError::Adapter { message, retryable: true })`; otherwise polls `tasks/get` at `poll_interval` up to `max_polls` (honoring `cancel_token`). If still non-terminal after `max_polls`, sends best-effort `tasks/cancel` and returns `Err(AgentError::Timeout { elapsed })`.
  - **Streaming path** (`self.capabilities.supports_streaming`):
    - Sends `POST` JSON-RPC `tasks/sendSubscribe` (`Accept: text/event-stream`, NO unary `request_timeout` on the stream body).
    - Reads SSE byte chunks through a custom bounded line/event accumulator enforcing `MAX_SSE_EVENT_BYTES`; oversized event fails closed with `AgentError::Adapter { message, retryable: false }`.
    - Forwards streamed text parts via `ctx.event_tx.try_send(AgentEvent::OutputChunk { execution_id, stream: OutputStream::Assistant, chunk })` (NEVER emits duplicate `Started`/`Completed`/`Failed` — `AgentSupervisor` owns lifecycle events), accumulating full text until terminal `final: true` or terminal `A2aTaskState`.
- `cancel(&self, execution_id: &ExecutionId) -> Result<(), AgentError>`:
  - If active: cancels local `CancellationToken` AND dispatches `POST` `tasks/cancel` (`{ id: remote_task_id }`, bounded timeout + `Idempotency-Key`).
  - If not yet active: records in `early_cancelled` (bounded `MAX_PENDING_REMOTE_CANCELS` FIFO) so an immediately arriving `execute()` suppresses launch and returns `AgentError::Cancelled`.

---

### 2.2 `apps/worker` (`agent-native-worker`)

#### Types & Validation
```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerShutdownMode {
    CancelInFlight,
    #[default]
    DrainAndRelease,
}

#[derive(Clone, Debug)]
pub struct WorkerConfig {
    pub worker_id: String,
    pub queue_name: String,             // default "agent_native_workflows"
    pub concurrency: usize,             // default 4 (>= 1)
    pub shutdown_mode: WorkerShutdownMode,
    pub drain_timeout: Duration,        // default 30s (> 0)
    pub stale_sweep_interval: Duration, // default 15s (> 0)
    pub stale_after: Duration,          // default 60s (> 0)
    pub sweep_cooldown: Duration,       // default 30s
    pub max_seen_stale: usize,          // default 4096 (>= 1)
    pub executor_config: WorkflowExecutorConfig,
}
```
- `WorkerConfig::validate()` rejects empty `worker_id` / `queue_name`, `concurrency == 0`, `drain_timeout == Duration::ZERO`, `stale_sweep_interval == Duration::ZERO`, `stale_after == Duration::ZERO`, `max_seen_stale == 0`, and synchronizes `executor_config.worker_id = worker_id.clone()`.

#### Shutdown Semantics & Apalis Monitor Ordering
- **`ManagedWorkflowService`** runs jobs against `Arc<WorkflowExecutor>`, `Arc<dyn StateStore>`, and `WorkerShutdownConfig`:
  - **`CancelInFlight`**: monitors `wrk.is_shutting_down()`; when triggered, cancels `job_cancel: CancellationToken` passed into `executor.resume(&job.run_id, Some(job_cancel))` -> nodes cancel cleanly, lease releases via `LeaseGuard`, and run transitions to `WorkflowStatus::Cancelled` (`AbortError` in Apalis).
  - **`DrainAndRelease`**: when `wrk.is_shutting_down()` triggers, Apalis stops accepting new tasks while active `executor.resume(&job.run_id, None)` (NO cancel token!) continues running up to `config.drain_timeout`:
    - If `resume` finishes within `drain_timeout`, `LeaseGuard` releases cleanly with final `Completed`/`Failed` state.
    - If `drain_timeout` expires first, the `resume` future is dropped immediately **without** setting `WorkflowStatus::Cancelled` (preserving `WorkflowStatus::Running` for recovery!), and the service synchronously awaits `store.release_run_lease(&job.run_id, &worker_id)` before returning `Err(Box::new(TransientDrainError))` so the Apalis task is released/retried and another worker can pick up cleanly!
- **Apalis `Monitor` Shutdown Margin:** Caller/helper `build_monitor` configures Apalis `Monitor::shutdown_timeout` to `config.drain_timeout + Duration::from_secs(5)` (strictly greater than `drain_timeout`), and cancels `StaleRunSweeper` *before* initiating Apalis monitor teardown so no new jobs are pushed into a closing backend.
- **Postgres Config Note:** `apalis_postgres::Config` in `worker` sets `.queue(&config.queue_name).heartbeat_interval(Duration::from_secs(1)).missed_heartbeats(...)` matching lease expectations; documented that existing `StateStore::list_stale_runs` has no SQL `LIMIT` and selects full `graph_json` as inherited Phase 2 scope.

#### Stale-Run Recovery (`StaleRunSweeper`) & Memory Sink Sharing
- Note on `apalis 1.3.0`: `MemoryStorage<WorkflowJob>` is `!Clone`, and `MemorySink<WorkflowJob>` (created via `MemoryStorage::new_with` or `mpsc` channel pair; concrete helper `create_memory_queue() -> (MemoryStorage<WorkflowJob>, MemoryJobEnqueuer)`) provides shared multi-producer submission!
- **`JobEnqueuer` trait** in `apps/worker` (`async fn enqueue_recovery(&self, job: WorkflowJob, recovery_key: &str) -> Result<(), WorkerError>`): implemented for `MemoryJobEnqueuer` (`Arc<Mutex<MemorySink<WorkflowJob>>>` via `SinkExt::send`) and `PostgresJobEnqueuer` (`Arc<Mutex<PostgresStorage<WorkflowJob>>>` via `TaskSink::push_task`).
- **Avoiding `idx_jobs_idempotency_key` collision:** `submit_workflow` sets `idempotency_key = run_id`. Postgres creates `UNIQUE INDEX (job_type, idempotency_key)` and `MemorySink` silently drops duplicate keys! Therefore `StaleRunSweeper` enqueues recovery tasks with a fresh epoch key `format!("{}:recover:{}:{}", run.run_id, run.updated_at.timestamp_millis(), sweep_seq)` (NEVER reusing `run_id`), relying on process-local `sweep_cooldown` (`max_seen_stale` bounded LRU/FIFO) + `WorkflowExecutor::resume`'s `acquire_run_lease` fencing (`StateError::Conflict` -> terminal no-op on redundant Apalis job) to prevent duplicate execution safely!
- **`apps/worker` Binary (`main.rs`):** CLI/env flags (`DATABASE_URL`, `--queue-name`, `--worker-id`, `--concurrency`, `--shutdown-mode`, `--drain-timeout-secs`, `--sweep-interval-secs`, `--stale-after-secs`, `--migrate`, optional `--agents-config <json>` where A2A agent entries default to `SsrfPolicy::strict()` unless explicit dev override field is set).

---

### 2.3 `apps/server` (`agent-native-server`)

#### Configuration & Hardened Defaults
```rust
#[derive(Clone)]
pub struct ServerConfig {
    pub bind_addr: SocketAddr,             // default 127.0.0.1:8080
    pub queue_name: String,                // default "agent_native_workflows" (matches WorkerConfig)
    pub api_token: Option<String>,         // redacted in Debug; hashed constant-time compare
    pub protect_metrics: bool,             // default false
    pub max_request_body_bytes: usize,     // default 1 MiB (1_048_576)
    pub max_graph_nodes: usize,            // default 256
    pub max_graph_edges: usize,            // default 1024
    pub max_goal_timeout: Duration,        // default 300s
    pub max_workflow_wait_timeout: Duration,// default 300s
    pub ssrf_policy: SsrfPolicy,           // strict() in main.rs; SsrfPolicy::default() in ServerConfig::default() only or explicit in builder
    pub sse_buffer_capacity: usize,        // default 256 (per-subscriber bounded channel)
    pub max_sse_subscribers: usize,        // default 128
    pub max_audit_query_limit: usize,      // default 500
    pub max_tracked_workflows: usize,      // default 4096
}
```
- Notice clarity: `ServerConfig::default()` sets safe non-zero defaults (`ssrf_policy: SsrfPolicy::strict()` so even library defaults are SSRF-safe; localhost tests explicitly configure `SsrfPolicy::default()`!).
- `validate()` rejects `api_token == Some("")`, empty `queue_name`, zero limits/timeouts.
- **Constant-Time Auth (`sha2` + `subtle`):** Precompute `expected_hash: [u8; 32] = Sha256::digest(token.as_bytes())`; middleware extracts `Authorization: Bearer <provided>`, hashes `<provided>` with `Sha256`, and compares `[u8; 32]` via `subtle::ConstantTimeEq::ct_eq` — zero length timing leak! Applied to `/api/v1/*` and optionally `/metrics`.

#### Deterministic Component Choices (`ServerState`)
1. **`WorkflowDispatcher`:**
   - Uses `workflow_engine::apalis_worker::prepare_pending_run` (strictly additive helper validating `graph`, `ContextManager`, inputs, and calling `store.create_run` with `WorkflowStatus::Pending`) so both modes obtain `run_id` upfront cleanly!
   - `Direct`: acquires slot in bounded `ActiveRuns` (`>= max_tracked_workflows` returns `429 Too Many Requests` without evicting live runs!), inserts `CancellationToken`, spawns tokio task calling `executor.resume(&run_id, Some(token))` and removes entry on finish, returning `202 Accepted { run_id, status: "pending" }` (or awaiting completion up to `max_workflow_wait_timeout` returning `200 OK` / `504 Gateway Timeout` when `wait: true`; note client disconnect on HTTP `wait: true` drops handler wait handle while background task remains tracked in `ActiveRuns` unless explicitly cancelled).
   - `Queue`: pushes `WorkflowJob { run_id, kind: Start }` via `JobEnqueuer` (`MemoryJobEnqueuer` sharing an in-process worker channel OR `PostgresJobEnqueuer` for multi-process `agent-native-worker` using `config.queue_name`). Note: `wait: true` in Queue mode polls `store.load_checkpoint(&run_id)` until terminal or `max_workflow_wait_timeout`.
2. **`ServerAuditLog` (`AuditSink` + reader):**
   - Single clear mechanism: `AuditLogHandle` wraps an optional downstream `Arc<dyn AuditSink>` (e.g., `JsonlAuditSink`) AND stores recent events in a bounded `Mutex<VecDeque<AuditEvent>>` (or wraps `Arc<InMemoryAuditSink>` directly when configured). `GET /api/v1/audit?limit=N` returns the **most recent `N` events in chronological (`seq` ascending) order** (default `N = 100`, capped at `max_audit_query_limit`; returns `[]` if no audit sink configured).
3. **Interactive Approval Error Mapping (`POST /api/v1/approvals/{request_id}/decision`):**
   - Body `{ approved: bool, approver: String, reason_or_comment?: String }`:
   - If `approver.trim().is_empty()` -> `400 Bad Request`.
   - If `!approved` and `reason_or_comment.as_deref().is_none_or(|s| s.trim().is_empty())` -> `400 Bad Request` (`ApprovalDecision::Rejected` requires a non-empty reason).
   - Check `gate.list_pending().iter().any(|r| r.request_id == request_id)`; if absent -> `404 Not Found` (`"approval request not found"`).
   - Construct `ApprovalDecision` and call `gate.decide(&request_id, decision)`: map error containing `"waiter dropped"` -> `410 Gone`, `"not found or already closed"` -> `409 Conflict` (lost race), else `500`. Emit optional `AuditEvent` (`AuditCategory::Approval`).
4. **Cancel Semantics (`POST /api/v1/workflows/{run_id}/cancel`):**
   - Load `run = store.get_run(&run_id)` (`StateError::NotFound` -> `404 Not Found`).
   - If terminal (`Completed | Failed | Cancelled`) -> `409 Conflict` (`{ error: "workflow run already terminal" }`).
   - If present in local `ActiveRuns` -> trigger `CancellationToken` -> return `202 Accepted { run_id, status: "cancel_requested" }`.
   - If NOT in local `ActiveRuns`:
     - If `run.status == Pending && run.lease_owner.is_none()` -> call `store.update_run_status(&run_id, WorkflowStatus::Cancelled, ...)` -> return `202 Accepted { run_id, status: "cancelled" }` (explicitly documented: `StateStore` lacks atomic CAS, so Queue-mode race with an about-to-start worker is bounded by worker lease semantics).
     - Otherwise (remote worker holds lease / `Running` outside this process) -> return `409 Conflict` (`{ error: "run is owned by a remote worker without local cancellation channel" }`) rather than falsely reporting cancellation!
5. **Goal Endpoint (`POST /api/v1/goals`):**
   - Body `{ goal: GoalSpec, context_overrides?: BTreeMap<String, Value> }`: merges `context_overrides` entries onto `goal.initial_context` (override wins), enforces `graph`/`goal` limits, runs `goal_runner.run(goal, Some(cancel_token))` with `tokio::time::timeout(config.max_goal_timeout, ...)` (`504 Gateway Timeout` if exceeded; client disconnect triggers `cancel_token` via drop guard), returns `501 Not Implemented` if no `GoalRunner` configured.
6. **A2A Agent Registration (`POST /api/v1/agents/a2a`):**
   - Enforces `runtime.registry().get(&agent_id).is_some()` -> `409 Conflict`.
   - Validates `poll_interval_ms >= 50` (when `max_polls > 0`), `max_polls <= 120`, reserved headers absent, and `ssrf_policy` -> invalid input / SSRF returns `400 Bad Request` / `422 Unprocessable Entity`.
   - Runs `A2aAdapter::discover_and_connect(a2a_config)` (discovery transport/parse errors -> `502 Bad Gateway`) and registers in `AgentRuntime`, returning `201 Created`.
7. **Graph Bounds & Body Limits:**
   - `DefaultBodyLimit::max(config.max_request_body_bytes)` via Axum / `tower_http::limit::RequestBodyLimitLayer` returning `413 Payload Too Large`.
   - Enforce `graph.nodes.len() <= config.max_graph_nodes` and `graph.edges.len() <= config.max_graph_edges` (`400 Bad Request` before calling `WorkflowGraph::validate()`).
8. **SSE Stream & Embedded Dashboard XSS/CSP:**
   - `/api/v1/events/stream` acquires subscriber permit (`Semaphore` of size `config.max_sse_subscribers`; `503 Service Unavailable` when exhausted) and spawns bounded forwarding channel (`mpsc::channel(config.sse_buffer_capacity)`) draining `AgentRuntime::subscribe()` into SSE `agent_event` frames and converting `BroadcastStreamRecvError::Lagged(n)` into synthetic `event: lagged`.
   - `/` & `/dashboard` serve `static/dashboard.html` with strict headers:
     - `Content-Security-Policy: default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'`
     - `X-Content-Type-Options: nosniff`
     - All dynamic text (agent names, descriptions, errors, audit reasons, SSE outputs) rendered exclusively via `element.textContent` / DOM creation — ZERO `innerHTML` / `outerHTML` / `insertAdjacentHTML`, and optional Bearer token kept strictly in JS memory (`let authToken = ...`, never persisted to `localStorage`).

---

### 2.4 `apps/cli` (`agent-native-cli`)

- Global flags: `--server <URL>` (env `AGENT_NATIVE_SERVER`, default `http://127.0.0.1:8080`), `--token <TOKEN>` (env `AGENT_NATIVE_TOKEN`), `--output <table|json>` (`-o json`), `--timeout-secs <u64>` (default `30`, automatically extended/per-poll for `workflow run --wait` & `events`).
- Subcommands: `health`, `ready`, `agents list`, `agents register-a2a`, `agents remove`, `workflow run [--wait] [--poll-interval-ms <ms>]`, `workflow status`, `workflow cancel`, `goal run`, `approvals list`, `approvals approve`, `approvals reject --reason <text>`, `budget [--agent-id <id>]`, `audit [--limit <n>]`, `events [--limit <n>]`.
- `workflow run --wait` defaults to submitting asynchronously (`wait: false`) and polling `GET /api/v1/workflows/{run_id}` at `--poll-interval-ms` (clamped `>= 50ms`) until terminal or `--timeout-secs` expires, avoiding holding long HTTP requests open!

---

## 3. Dependency Wiring & Workspace Scope

- Root `Cargo.toml` adds workspace members: `crates/agent-adapters/a2a`, `apps/worker`, `apps/server`, `apps/cli`.
- New workspace/crate dependencies:
  - Internal paths added as referenced: `agent-adapter-a2a`, `workflow-planner`, `tool-gateway`, `agent-native-worker`, `agent-native-server`.
  - External crates added as referenced: `sha2 = "0.10"`, `subtle = "2.6"`, `tower-http = { version = "0.6", features = ["limit"] }`, `url = "2.5"`, `clap = { version = "4", features = ["derive", "env"] }`, `tokio-stream = { version = "0.1", features = ["sync"] }`.
- Additive `workflow-engine` helper: `apalis_worker::prepare_pending_run`. Zero other Phase 1–4 edits unless a concrete bug is reproduced with a failing test first.

---

## 4. Test & Verification Plan (§6)

1. **Wave 5.1 (`agent-adapter-a2a`)**:
   - `/.well-known/agent.json` discovery, `discover_and_connect`, `A2aTaskState` kebab-case (`input-required`, `completed`, `canceled`), `tasks/send` artifacts & message fallback.
   - `tasks/sendSubscribe` SSE streaming emitting `OutputChunk` (no duplicate `Started`/`Completed`), `MAX_SSE_EVENT_BYTES` fail-closed test, `MAX_AGENT_CARD_BYTES` & `MAX_RPC_RESPONSE_BYTES` overflow tests.
   - `tasks/get` polling (`Working -> Completed`) and `max_polls` timeout sending `tasks/cancel` -> `AgentError::Timeout`.
   - `early_cancelled`: `cancel(exec_id)` before `execute(exec_id)` skips `tasks/send` and returns `AgentError::Cancelled`.
   - Security: `SsrfPolicy::strict()` blocks `127.0.0.1`, `169.254.169.254`, `::1`, `::ffff:127.0.0.1`, `64:ff9b::127.0.0.1`, `http://`, embedded credentials, cross-origin `card.url`, DNS rebinding via test resolver, redirects disabled, `.no_proxy()`, reserved headers (`Host`/`Content-Length`/`Idempotency-Key`), `\r\n` header injection, redacted `Debug`.
2. **Wave 5.2 (`agent-native-worker`)**:
   - `WorkerConfig::validate()` rejects `concurrency == 0`, zero `drain_timeout`, zero `stale_sweep_interval`, zero `stale_after`, zero `max_seen_stale`, empty IDs.
   - `MemoryStorage` + `MemoryJobEnqueuer` end-to-end execution -> `Completed`.
   - `StaleRunSweeper::sweep_once()` recovers runs previously submitted via `submit_workflow` (proving `idx_jobs_idempotency_key` collision avoidance!), backlogged `Pending` runs respecting `sweep_cooldown`, and `Running` lease-expired runs, plus `max_seen_stale` eviction.
   - `CancelInFlight` vs `DrainAndRelease`: fast job completes during `DrainAndRelease`; slow job exceeding `drain_timeout` preserves `WorkflowStatus::Running` and synchronously releases lease before returning (`Monitor::shutdown_timeout > drain_timeout`).
   - Live Docker Postgres tests (`DATABASE_URL`-gated) verifying queue execution, sweeper recovery of `submit_workflow` rows, and lease release.
3. **Wave 5.3 (`agent-native-server`)**:
   - `/healthz`, `/readyz` (`200` and `503`), `/metrics` (counters + `protect_metrics: true` `401`/`200`), `/` & `/dashboard` (`200`, CSP header, no `innerHTML`, no external CDN script).
   - Auth: SHA-256 constant-time compare rejects missing/short/long/wrong tokens (`401`) and accepts exact match.
   - Body limit (`413 Payload Too Large`), `max_graph_nodes`/`max_graph_edges` (`400`), `ActiveRuns` capacity (`429`).
   - Agents: `GET`, `POST /api/v1/agents/a2a` (`201`, duplicate `409`, SSRF blocked `400`/`422`, bad poll bounds `400`, discovery failure `502`), `DELETE` (`200` & `404`).
   - Workflows: `POST` (`202` Direct & Queue-backed, `wait: true` -> `200`), `GET` (`200` & `404`), `POST .../cancel` (`202` pending/active, `409` terminal & remote-owned, `404` missing).
   - Goals: `POST /api/v1/goals` (`context_overrides` merge, `501` unconfigured, `504` timeout).
   - Approvals/Budget/Audit: `GET /api/v1/approvals`, `POST .../decision` (`400` empty approver/missing reject reason, `404` missing, `409` race, `200` unblocking pending task), `GET /api/v1/budget`, `GET /api/v1/audit?limit=N` (newest N in seq order).
   - SSE `/api/v1/events/stream`: live events, `Lagged` synthetic warning event, subscriber cap `503`.
4. **Wave 5.4 (`agent-native-cli`)**:
   - `clap` parsing & env var fallback (`AGENT_NATIVE_SERVER`, `AGENT_NATIVE_TOKEN`), `CliError::Http` exit code handling.
   - E2E tests against live in-process `agent-native-server` covering `health`, `ready`, `agents list/register-a2a/remove`, `workflow run --wait`, `workflow status`, `workflow cancel`, `goal run`, `approvals list/approve/reject`, `budget`, `audit`, `events --limit`.
5. **Final Verification Gates**:
   - `./init.sh` (all 5 checks across all 19 workspace crates).
   - Live Postgres suite across `-p state-store -p workflow-engine -p agent-native-worker`.
   - `CARGO_RUNNER=docker ./scripts/cargo-run.sh doctor`.
