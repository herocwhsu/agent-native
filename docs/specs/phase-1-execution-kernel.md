# Phase 1 Specification — Agent Execution Kernel (Option B)

## 1. Purpose & Architectural Scope
This specification defines **Phase 1 — Agent Execution Kernel** of the **Agent Native Platform** under **Option B** (Tokio + Apalis + Rig + custom Agent Adapters + ACP/A2A/MCP + PostgreSQL + Axum).

Phase 1 delivers deterministic, controllable execution of heterogeneous agents behind one unified Rust contract (`AgentAdapter`), enforced by a multi-level Tokio supervisor (`AgentSupervisor`), decoupled runtime discovery (`AgentRegistry`), real-time event fan-out (`EventBus`), and a single runtime facade (`AgentRuntime`). Phase 2 (Apalis + PostgreSQL + Petgraph DAG) will call `AgentRuntime` / `AgentSupervisor` without altering adapter implementations.

### Core Invariant
> **Non-deterministic Planning + Deterministic Execution Control**
> Adapters choose how to invoke a model, CLI, or remote service; `AgentSupervisor` owns concurrency bounds, timeouts, cooperative/forced cancellation, resource cleanup, and reconciliation hooks.

---

## 2. Crate Dependency Topology

```text
agent-core (zero workspace deps)
  ├── agent-supervisor
  ├── event-bus (package: agent-event-bus)
  ├── agent-registry
  ├── agent-adapters/subprocess (package: agent-adapter-subprocess)
  ├── agent-adapters/http (package: agent-adapter-http)
  └── agent-adapters/rig (package: agent-adapter-rig)
        └── agent-runtime (depends on core, supervisor, event-bus, registry; dev-depends on adapters)
```

---

## 3. `crates/agent-core` Contract

### 3.1 Identifiers & Metadata
- `ExecutionId(pub String)` — `ExecutionId::new()` (UUID v4), `as_str(&self) -> &str`, `Display`, `From<String>`, `From<&str>`, `Clone`, `Debug`, `PartialEq`, `Eq`, `Hash`, `Serialize`, `Deserialize`.
- `AgentId(pub String)` — `AgentId::new(id: impl Into<String>)`, `as_str(&self) -> &str`, `Display`, `From<String>`, `From<&str>`, `Clone`, `Debug`, `PartialEq`, `Eq`, `Hash`, `Serialize`, `Deserialize`.
- `AgentCapabilities`:
  ```rust
  #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
  pub struct AgentCapabilities {
      pub agent_id: AgentId,
      pub name: String,
      pub supports_streaming: bool,
      pub supports_cancellation: bool,
      pub confirms_remote_cancel: bool,
      pub supports_tools: bool,
      pub tags: Vec<String>,
      pub max_concurrency: Option<usize>,
  }
  ```
  - `confirms_remote_cancel`: `true` for local/in-process adapters (`MockAgentAdapter`, `SubprocessAdapter`, `RigAdapter`) and for `HttpAdapter` when `cancel_path.is_some()`; `false` for `HttpAdapter` when `cancel_path.is_none()`.

### 3.2 Request, Response, Tool Calls & Usage
- `AgentRequest`:
  ```rust
  #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
  pub struct AgentRequest {
      pub execution_id: ExecutionId,
      pub idempotency_key: Option<String>,
      pub prompt: String,
      pub system_prompt: Option<String>,
      pub metadata: BTreeMap<String, serde_json::Value>,
  }
  ```
  Helper constructor `AgentRequest::new(prompt: impl Into<String>)` generates a fresh `ExecutionId`, `idempotency_key: None`, `system_prompt: None`, `metadata: BTreeMap::new()`.
- `FinishReason`: `Completed | Cancelled | TimedOut | Failed` (`Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize`).
- `TokenUsage`: `{ pub input_tokens: u64, pub output_tokens: u64 }` (`Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize`).
- `RecordedToolCall`: `{ pub name: String, pub arguments: serde_json::Value }` (`Clone, Debug, PartialEq, Serialize, Deserialize`).
- `AgentResponse`:
  ```rust
  #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
  pub struct AgentResponse {
      pub execution_id: ExecutionId,
      pub output: String,
      pub finish_reason: FinishReason,
      pub usage: Option<TokenUsage>,
      #[serde(default)]
      pub tool_calls: Vec<RecordedToolCall>,
      #[serde(default)]
      pub metadata: BTreeMap<String, serde_json::Value>,
  }
  ```

### 3.3 Events & ExecutionContext
- `OutputStream`: `Stdout | Stderr | Assistant` (`Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize`).
- `CancelLevel`: `Cooperative | GracePeriod | ForceTerminate | Reconcile` (`Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize`).
- `AgentEvent` (`Clone, Debug, PartialEq, Serialize, Deserialize`):
  - `Started { execution_id: ExecutionId, agent_id: AgentId }`
  - `OutputChunk { execution_id: ExecutionId, stream: OutputStream, chunk: String }`
  - `ToolCall { execution_id: ExecutionId, name: String, arguments: serde_json::Value }`
  - `Cancelling { execution_id: ExecutionId, level: CancelLevel, reason: String }`
  - `Reconciled { execution_id: ExecutionId, reason: ReconcileReason, outcome: ReconcileOutcome }`
  - `Completed { execution_id: ExecutionId, finish_reason: FinishReason }`
  - `Failed { execution_id: ExecutionId, error: AgentError }`
- `ExecutionContext`:
  ```rust
  #[derive(Clone, Debug)]
  pub struct ExecutionContext {
      pub execution_id: ExecutionId,
      pub cancel_token: CancellationToken,
      pub timeout: Option<Duration>,
      pub event_tx: Option<mpsc::Sender<AgentEvent>>,
  }
  ```
  - `ExecutionContext::new(execution_id: ExecutionId) -> Self`
  - `ExecutionContext::with_cancel_token(mut self, token: CancellationToken) -> Self`
  - `ExecutionContext::with_timeout(mut self, timeout: Duration) -> Self`
  - `ExecutionContext::with_event_tx(mut self, tx: mpsc::Sender<AgentEvent>) -> Self`
  - `pub async fn emit(&self, event: AgentEvent)` — sends to `event_tx` if `Some`, silently ignores closed/dropped receiver or `None` so adapter execution never fails because an observer disconnected.

### 3.4 Errors, Traits & Canonical Adapter Rules
- `AgentError` (`thiserror::Error, Clone, Debug, PartialEq, Eq, Serialize, Deserialize`):
  - `Cancelled` (`"execution cancelled"`)
  - `TimedOut(Duration)` (`"execution timed out after {0:?}"`)
  - `NotFound(String)` (`"not found: {0}"`)
  - `InvalidRequest(String)` (`"invalid request: {0}"`)
  - `Adapter { message: String, retryable: bool }` (`"adapter error (retryable={retryable}): {message}"`)
  - `Transport(String)` (`"transport error: {0}"`)
  - `Process(String)` (`"process error: {0}"`)
  - `Internal(String)` (`"internal error: {0}"`)
  - `pub fn is_retryable(&self) -> bool`: returns `true` for `TimedOut(_) | Transport(_)`, `*retryable` for `Adapter { retryable, .. }`, and `false` for all other variants.
- `#[async_trait::async_trait] pub trait AgentAdapter: Send + Sync`:
  - `fn capabilities(&self) -> AgentCapabilities;`
  - `async fn execute(&self, request: AgentRequest, ctx: ExecutionContext) -> Result<AgentResponse, AgentError>;`
  - `async fn cancel(&self, execution_id: &ExecutionId) -> Result<(), AgentError>;`
- **Canonical Adapter Rules:**
  1. Adapters key any active execution tracking map on `ctx.execution_id` (and reject duplicate in-flight `ctx.execution_id` with `Err(AgentError::InvalidRequest("duplicate active execution_id".into()))`).
  2. Adapters derive a `child_token = ctx.cancel_token.child_token()` for internal active-map cancellation so direct `adapter.cancel(&id)` never mutates the caller's token.
  3. Adapters remove their active-map entry using an RAII `Drop` guard so Level 3 task aborts never leave stale entries behind.
  4. `AgentAdapter::cancel(&id)` MUST be **idempotent**: returning `Ok(())` when `id` is unknown or already finished (never `NotFound`), so racing with natural completion never triggers spurious reconciliation.
- `ReconcileReason` (`Clone, Debug, PartialEq, Eq, Serialize, Deserialize`):
  - `TimedOut | ForceTerminated | CancelFailed(String) | Shutdown | Orphaned`
- `ReconcileOutcome` (`Clone, Debug, PartialEq, Eq, Serialize, Deserialize`):
  - `ConfirmedStopped | Compensated(String) | ManualInterventionRequired(String)`
- `ReconcileContext` (`Clone, Debug, PartialEq, Serialize, Deserialize`):
  ```rust
  #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
  pub struct ReconcileContext {
      pub execution_id: ExecutionId,
      pub agent_id: AgentId,
      pub idempotency_key: Option<String>,
      pub metadata: BTreeMap<String, serde_json::Value>,
      pub reason: ReconcileReason,
  }
  ```
- `#[async_trait::async_trait] pub trait Reconciler: Send + Sync`:
  - `async fn reconcile(&self, ctx: ReconcileContext) -> Result<ReconcileOutcome, AgentError>;`

### 3.5 `MockAgentAdapter` (`agent_core::mock`)
Configurable in-memory `AgentAdapter` supporting:
- Static or dynamic response output and optional `TokenUsage` and `tool_calls`.
- Simulated delay before/between chunks.
- Streaming chunks emitted as `OutputChunk { stream: OutputStream::Assistant, .. }`.
- Cancel mode: `Cooperative` (honors `child_token` / `adapter.cancel(&id)` and returns `Err(AgentError::Cancelled)`) vs `IgnoreCancel` (ignores cancellation to test supervisor Level 3 force termination).
- Configurable `supports_cancellation` and `confirms_remote_cancel` flags and `max_concurrency`.
- Error injection (`Option<AgentError>`).
- Thread-safe inspection (`std::sync::RwLock` / `Mutex`) of recorded `AgentRequest`s and `cancel(&ExecutionId)` calls; tracks active `ctx.execution_id` with duplicate rejection and RAII drop cleanup.

---

## 4. `crates/agent-supervisor` Contract

### 4.1 Configuration & Options
```rust
#[derive(Clone, Debug)]
pub struct SupervisorConfig {
    pub max_concurrency: usize,
    pub default_timeout: Duration,
    pub grace_period: Duration,
    pub reconcile_timeout: Duration,
    pub abort_drain_timeout: Duration,
}
```
- `Default`: `max_concurrency: 8`, `default_timeout: 300s`, `grace_period: 5s`, `reconcile_timeout: 5s`, `abort_drain_timeout: 250ms`.
- `AgentSupervisor::try_new(config: SupervisorConfig) -> Result<Self, AgentError>`: returns `Err(AgentError::InvalidRequest("max_concurrency must be >= 1".into()))` when `config.max_concurrency == 0`.
- `AgentSupervisor::new(config: SupervisorConfig) -> Self`: asserts `config.max_concurrency >= 1` via `try_new(config).expect(...)`.

```rust
#[derive(Clone, Debug, Default)]
pub struct ExecutionOptions {
    pub timeout_override: Option<Duration>,
    pub parent_cancel_token: Option<CancellationToken>,
}
```

### 4.2 Execution, Handles & 4-Level Cancellation State Machine
`AgentSupervisor` holds:
- `semaphore: Arc<Semaphore>` (capacity `config.max_concurrency`)
- `per_agent_semaphores: Arc<std::sync::RwLock<HashMap<AgentId, (usize, Arc<Semaphore>)>>>`
- `tracker: TaskTracker`
- `root_token: CancellationToken`
- `closing: Arc<AtomicBool>`
- `active: Arc<std::sync::RwLock<HashMap<ExecutionId, ActiveExecution>>>`
- `reconciler: Option<Arc<dyn Reconciler>>`

Public API:
- `pub fn try_new(config: SupervisorConfig) -> Result<Self, AgentError>`
- `pub fn new(config: SupervisorConfig) -> Self`
- `pub fn with_reconciler(mut self, reconciler: Arc<dyn Reconciler>) -> Self`
- `pub fn active_count(&self) -> usize` (reads `std::sync::RwLock` synchronously; safe inside async contexts)
- `pub async fn execute(&self, adapter: Arc<dyn AgentAdapter>, request: AgentRequest, event_tx: Option<mpsc::Sender<AgentEvent>>, timeout_override: Option<Duration>) -> Result<AgentResponse, AgentError>`
- `pub async fn execute_with_options(&self, adapter: Arc<dyn AgentAdapter>, request: AgentRequest, event_tx: Option<mpsc::Sender<AgentEvent>>, options: ExecutionOptions) -> Result<AgentResponse, AgentError>`
- `pub fn spawn(&self, adapter: Arc<dyn AgentAdapter>, request: AgentRequest, event_tx: Option<mpsc::Sender<AgentEvent>>, timeout_override: Option<Duration>) -> Result<ExecutionHandle, AgentError>`
- `pub fn spawn_with_options(&self, adapter: Arc<dyn AgentAdapter>, request: AgentRequest, event_tx: Option<mpsc::Sender<AgentEvent>>, options: ExecutionOptions) -> Result<ExecutionHandle, AgentError>`
- `pub async fn cancel(&self, execution_id: &ExecutionId, reason: impl Into<String>) -> Result<(), AgentError>`
- `pub async fn shutdown(&self, drain_timeout: Duration) -> Result<(), AgentError>`

`ExecutionHandle`:
- `pub fn execution_id(&self) -> &ExecutionId`
- `pub fn cancel_token(&self) -> &CancellationToken`
- `pub async fn wait(self) -> Result<AgentResponse, AgentError>`
- Dropping an `ExecutionHandle` does **not** cancel the execution (it stays tracked in `TaskTracker` until completion, `cancel`, or `shutdown`).
- Dropping the future returned by `execute(...)` / `execute_with_options(...)` triggers cooperative cancellation of that execution via a drop guard (`CancelOnDrop`) while the tracked driver task finishes L1–L4 cleanup cleanly.

#### Execution Lifecycle & Race-Free Rules
1. **Synchronous admission inside `spawn_with_options`:**
   - Reject if `closing.load(Ordering::Acquire)` or `root_token.is_cancelled()` -> `Err(AgentError::Cancelled)`.
   - Validate `request.execution_id` is not already in `active` (`Err(AgentError::InvalidRequest("duplicate active execution_id".into()))`).
   - Create `child_token` linked to `root_token` (and `options.parent_cancel_token` if provided), a `watch::channel::<Option<String>>(None)` cancel trigger, and register `ActiveExecution` into `active` **synchronously before returning `ExecutionHandle`** so an immediate `supervisor.cancel(&id, ...)` after `spawn` never races with `NotFound`.
   - Enforce `request.execution_id == ctx.execution_id` by constructing `ctx.execution_id = request.execution_id.clone()`.
2. **Single tracked driver task owns permits & `ActiveGuard`:**
   - One `tracker.spawn(...)` driver task holds `ActiveGuard` (removes `execution_id` from `active` on drop) and acquires both the global `OwnedSemaphorePermit` and, if `adapter.capabilities().max_concurrency` is `Some(limit)` (`limit >= 1`), the per-agent `OwnedSemaphorePermit`.
   - While queued for permits, race `acquire_owned()` against `child_token.cancelled()` / cancel `watch` trigger / `root_token.cancelled()`. If cancelled while queued: emit `Cancelling { level: Cooperative }` and `Completed { finish_reason: Cancelled }` (one terminal event), do **not** invoke `adapter.cancel` or `Reconciler`, and return `Err(AgentError::Cancelled)`.
3. **Timeout starts after permit acquisition:**
   - Emit `AgentEvent::Started { execution_id, agent_id }`.
   - Spawn inner `adapter.execute(request_clone, ctx)` inside `tokio::spawn` and track its `AbortHandle` in `ActiveExecution` (so `shutdown` can abort if `drain_timeout` expires).
   - Race inner `JoinHandle` against `tokio::time::sleep(timeout)`, `child_token.cancelled()`, and the `watch` cancel signal.
4. **4-Level Escalation inside the driver task:**
   - **Normal completion (`JoinHandle` yields `Ok(result)`):**
     - `Ok(resp)` -> emit `Completed { finish_reason: resp.finish_reason }`, return `Ok(resp)`.
     - `Err(err)` -> emit `Failed { error: err.clone() }`, return `Err(err)`.
     - `Err(JoinError)` (panic) -> map to `AgentError::Internal("adapter task panicked".into())`, emit `Failed`, return `Err`.
   - **Triggered by Cancel / Shutdown / Timeout:**
     - **Level 1 (`Cooperative`):** Emit `Cancelling { level: Cooperative, reason }`. Cancel `child_token`. If `adapter.capabilities().supports_cancellation`, call `adapter.cancel(&execution_id)` under `tokio::time::timeout(config.grace_period, ...)` (recording any `Err` or timeout as `cancel_err`). If `!supports_cancellation`, skip Level 2 and proceed directly to Level 3 (checking first whether `JoinHandle` already finished).
     - **Level 2 (`GracePeriod`, when `supports_cancellation == true`):** Emit `Cancelling { level: GracePeriod, reason }` and await the inner `JoinHandle` for up to `config.grace_period`:
       - **Preserve completed work:** If inner `JoinHandle` yields `Ok(Ok(resp))` during the grace period, **return `Ok(resp)`** and emit `Completed { finish_reason: resp.finish_reason }` (never discard an already-completed side effect as `TimedOut`).
       - If inner yields `Ok(Err(AgentError::Cancelled))` or `Ok(Err(err))`: if triggered by timeout and `!adapter.capabilities().confirms_remote_cancel`, trigger Level 4 (`ReconcileReason::TimedOut`) before returning `Err(AgentError::TimedOut(timeout))`; otherwise emit terminal event and return `Err(AgentError::TimedOut(timeout))` (for timeout) or `Err(AgentError::Cancelled)` / `Err(err)` (for cancel).
     - **Level 3 (`ForceTerminate`):** If still running after `grace_period` (or `!supports_cancellation` and still running), emit `Cancelling { level: ForceTerminate, reason }`, call `abort_handle.abort()`, and await the aborted `JoinHandle` up to `config.abort_drain_timeout` (preventing a blocking task from hanging `execute`/`shutdown`).
     - **Level 4 (`Reconcile`):** Run if `reconciler.is_some()` AND any of: (a) Level 3 fired (`ForceTerminated`), (b) `adapter.cancel` returned `Err` or timed out (`CancelFailed`), (c) triggered by `Shutdown` without cooperative stop (`Shutdown`), or (d) triggered by timeout on an adapter with `!confirms_remote_cancel` (`TimedOut`).
       - Emit `Cancelling { level: Reconcile, reason }`.
       - Call `reconciler.reconcile(ReconcileContext { ... })` bounded by `config.reconcile_timeout`:
         - `Ok(outcome)` -> emit `AgentEvent::Reconciled { execution_id, reason, outcome }`.
         - `Err(err)` or reconcile timeout -> emit `Failed { error }` (or record reconcile failure in `Failed` terminal event instead of dropping it silently).
     - **Single terminal event guarantee:** Before exiting, the driver task emits **exactly one** terminal event: `Completed { finish_reason: Cancelled | TimedOut | Completed }` or `Failed { error }`. (If `Reconcile` failed or inner panicked/erred with non-cancel error, emit `Failed`; if cancelled cleanly, emit `Completed { finish_reason: Cancelled }`; if timed out cleanly, emit `Completed { finish_reason: TimedOut }`).
5. **`supervisor.cancel(&id, reason)`:**
   - Looks up `id` in `active`; returns `Err(AgentError::NotFound(...))` if absent.
   - Sends `reason` via the entry's `watch::Sender<Option<String>>` (idempotent — only first trigger initiates escalation) and triggers `child_token.cancel()`, then returns `Ok(())`. Does NOT call `adapter.cancel` directly (preventing double calls and queued-cancel `NotFound` races).
6. **`shutdown(drain_timeout)`:**
   - Sets `closing = true`, cancels `root_token`, marks shutdown reason on active entries, closes `tracker`, and awaits `tracker.wait()` up to `drain_timeout`.
   - If `drain_timeout` expires, aborts any remaining `AbortHandle`s stored in `active`, triggers bounded `Reconciler` (`ReconcileReason::Shutdown`) for them if configured, and returns `Err(AgentError::TimedOut(drain_timeout))`. Returns `Ok(())` if drained within `drain_timeout`.

---

## 5. `crates/agent-adapters/subprocess` Contract

### 5.1 Dependency Injection (`CommandRunner`) & Process-Group Cleanup
```rust
#[derive(Clone, Debug)]
pub struct CommandSpec {
    pub program: String,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub cwd: Option<PathBuf>,
    pub stdin: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandOutput {
    pub stdout: String,
    pub stderr: String,
    pub exit_code: i32,
}

#[async_trait::async_trait]
pub trait CommandRunner: Send + Sync {
    async fn run(
        &self,
        spec: CommandSpec,
        ctx: ExecutionContext,
        grace_period: Duration,
    ) -> Result<CommandOutput, AgentError>;
}
```
- `LocalCommandRunner` implements `CommandRunner`:
  - Spawns `tokio::process::Command` with `.process_group(0)` (`std::os::unix::process::CommandExt` on `#[cfg(unix)]`), piped `stdout`, piped `stderr`, and piped `stdin` (when `spec.stdin.is_some()`, else `Stdio::null()`).
  - Captures `pgid = child.id()` **immediately upon `spawn()`** before awaiting exit/reap.
  - Installs a `ProcessGroupGuard` (`Drop`) storing `pgid: Option<i32>` and `reaped: bool`: if dropped while `reaped == false` and `pgid > 0` (e.g., due to Supervisor Level 3 task abort), `Drop` synchronously invokes `killpg(Pid::from_raw(pgid), Signal::SIGKILL)` (ignoring `ESRCH`) so no process group or grandchild survives a Level 3 abort.
  - Spawns concurrent tasks BEFORE `child.wait()`:
    1. `stdin` writer task (writes `spec.stdin`, ignores `ErrorKind::BrokenPipe`, drops handle to close pipe EOF).
    2. `stdout` chunk reader (`AsyncReadExt::read` in byte chunks, converts via `String::from_utf8_lossy`, emits `OutputChunk { Stdout, .. }`, caps accumulated `CommandOutput.stdout` at `max_output_bytes` default 4 MiB).
    3. `stderr` chunk reader (same for `OutputStream::Stderr`, capped at `max_output_bytes`).
  - Races `child.wait()` against `ctx.cancel_token.cancelled()`:
    - **Normal exit:** marks `reaped = true`, awaits `stdout`/`stderr` reader tasks with a bounded drain timeout (`200ms`, in case a `setsid`-detached descendant inherited pipe FDs; explicitly documented limitation until Phase 4 OS sandbox), maps `status.code()` or `128 + signal` (`ExitStatusExt::signal()`), else `-1`.
    - **Cancel:** sends `killpg(pgid, Signal::SIGTERM)` (ignoring `ESRCH`), awaits `child.wait()` up to `grace_period`, then always sends `killpg(pgid, Signal::SIGKILL)` (ignoring `ESRCH`) so `SIGTERM`-ignoring grandchildren cannot survive even if the direct leader exited on `SIGTERM`, awaits `child.wait()` if still running to guarantee zombie reaping, marks `reaped = true`, drains reader tasks bounded by `200ms`, and returns `Err(AgentError::Cancelled)`.
- `SubprocessConfig`:
  - `{ pub agent_id: AgentId, pub name: String, pub program: String, pub base_args: Vec<String>, pub env: BTreeMap<String, String>, pub cwd: Option<PathBuf>, pub grace_period: Duration, pub pass_prompt_via_stdin: bool, pub max_output_bytes: usize, pub tags: Vec<String> }`.
  - Default `grace_period: Duration::from_secs(1)` (shorter than Supervisor's `5s` default), `max_output_bytes: 4 * 1024 * 1024`.
- `SubprocessAdapter`:
  - `SubprocessAdapter::new(config: SubprocessConfig)` (`LocalCommandRunner`) and `with_runner(config, Arc<dyn CommandRunner>)`.
  - `CommandSpec` mapping: starts with `config.base_args`; if `pass_prompt_via_stdin == true`, sets `stdin = Some(request.prompt)`, else appends `request.prompt` to `args`. Sets env `config.env` plus `AGENT_EXECUTION_ID`, optional `AGENT_IDEMPOTENCY_KEY`, optional `AGENT_SYSTEM_PROMPT`.
  - Keys active map on `ctx.execution_id` (using `child_token`), rejects duplicate active `execution_id`, removes on drop, `cancel(&id)` is idempotent (`Ok(())` if unknown/finished).
  - Non-zero `exit_code` returns `Err(AgentError::Process(format!("exit code {exit_code}: {stderr}")))`.

---

## 6. `crates/agent-adapters/http` Contract
- `HttpAdapterConfig` (custom `Debug` redacting `headers` values as `"[REDACTED]"`):
  - `pub agent_id: AgentId`
  - `pub name: String`
  - `pub endpoint: String`
  - `pub cancel_path: Option<String>`
  - `pub connect_timeout: Duration` (default `10s`)
  - `pub request_timeout: Option<Duration>` (applies to unary requests and SSE chunk idle wait — NOT whole-stream total transfer, so healthy long-lived SSE streams are never killed by reqwest)
  - `pub headers: BTreeMap<String, String>`
  - `pub streaming: bool`
  - `pub tags: Vec<String>`
- `capabilities()`: sets `supports_streaming: config.streaming`, `supports_cancellation: true`, `confirms_remote_cancel: config.cancel_path.is_some()`.
- Request execution:
  - Sends JSON POST `{ execution_id, prompt, system_prompt, metadata }`.
  - Always sets `X-Execution-Id: <ctx.execution_id>`, sets `Idempotency-Key` to `request.idempotency_key.as_deref().unwrap_or(ctx.execution_id.as_str())` (Phase 2 retries MUST set `request.idempotency_key` stably across retry attempts).
  - Status mapping:
    - `408 | 429 | 500..=599` -> `Err(AgentError::Adapter { message, retryable: true })` (redacting large/sensitive bodies).
    - Other `4xx` -> `Err(AgentError::Adapter { message, retryable: false })`.
  - Content handling on `2xx`:
    - `text/event-stream`: parses via `eventsource_stream::EventStream` racing against `child_token.cancelled()` (and optional per-chunk idle timeout). If `event.event == "error"`, returns `Err(AgentError::Adapter { message: event.data, retryable: true })`. If `event.data == "[DONE]"` or `event.event == "done"`, marks stream cleanly completed. Parses JSON `{"delta": "..."}` / `{"output": "..."}` or raw text `data`, emitting `OutputChunk { Assistant, .. }`. If stream hits EOF without `[DONE]` / `done`, returns `Err(AgentError::Transport("truncated SSE stream before completion marker".into()))`.
    - `application/json`: parses `{ output, finish_reason?, usage?, metadata? }`.
    - `text/plain`: accepts plain text as `output`.
    - `text/html` or unexpected non-JSON error pages on 200 -> `Err(AgentError::Adapter { message: "unexpected HTML response from endpoint".into(), retryable: true })`.
- Remote cancel (`adapter.cancel(&id)`):
  - If `id` is active or recorded in the bounded `pending_remote_cancels` set (e.g. local `ctx.cancel_token` aborted `execute` before `adapter.cancel` was called, when `cancel_path` is `Some` and an HTTP request was dispatched), cancel `child_token` immediately and send POST to `cancel_path` (if `path.starts_with("http://") || path.starts_with("https://")` use verbatim, else `Url::parse(&config.endpoint)?.join(path)?`) with `config.headers`, `X-Execution-Id`, `Idempotency-Key`, and JSON `{ "execution_id": id }`.
  - Return `Ok(())` on `2xx` or non-retryable `4xx` (`404 Not Found` / `410 Gone` mean the remote job already finished), and return `Err(AgentError::Transport(...))` on transport/`408`/`429`/`5xx` failure while keeping the execution retry-eligible for subsequent `cancel(&id)` calls; return `Ok(())` idempotently if unknown, completed cleanly, or already cancelled remotely.

---

## 7. `crates/agent-adapters/rig` Contract
- Built against `rig-core = "0.47.1"` (`DynModel<Completion>`, `CompletionRequest`, `CompletionResponse`, `completion::{AssistantContent, Usage}`, `streaming::{Item, StreamEvent, Streamed}`).
- `RigAdapterConfig`:
  - `pub agent_id: AgentId`
  - `pub name: String`
  - `pub default_preamble: Option<String>`
  - `pub streaming: bool`
  - `pub supports_tools: bool`
  - `pub tags: Vec<String>`
- `RigAdapter::new(config: RigAdapterConfig, model: impl Into<DynModel<Completion>>)`:
  - Builds `let mut req = CompletionRequest::new(request.prompt);` and conditionally sets `req = req.preamble(sys);` if `request.system_prompt.as_deref().or(config.default_preamble.as_deref())` is `Some(sys)`.
  - Keys active map on `ctx.execution_id` with `child_token` and RAII `Drop` removal; `cancel(&id)` is idempotent (`Ok(())` if unknown/finished).
  - **Non-streaming (`!config.streaming`):** races `model.call(req)` against `child_token.cancelled()`. Extracts all `AssistantContent::Text` into `output`, and for each `AssistantContent::ToolCall` emits `AgentEvent::ToolCall` and pushes `RecordedToolCall` into `AgentResponse.tool_calls`. Maps `Usage { input_tokens: u.input_tokens.unwrap_or(0), output_tokens: u.output_tokens.unwrap_or(0) }`.
  - **Streaming (`config.streaming`):** calls `model.stream(req)` and iterates `Streamed<Completion>` via `futures::StreamExt::next()` in `tokio::select!` against `child_token.cancelled()`:
    - `Item::Event(StreamEvent::Text { text, .. })` -> emits `AgentEvent::OutputChunk { stream: OutputStream::Assistant, chunk: text }`.
    - `Item::Event(StreamEvent::End { content: AssistantContent::ToolCall(tc), .. })` -> emits `AgentEvent::ToolCall { execution_id, name: tc.function.name, arguments: tc.function.arguments }`.
    - `Item::Unknown(_)` -> ignored safely without failing the stream.
    - On `Err(provider_err)` -> maps error via `provider_err.is_retryable()` and returns immediately.
    - **On cancellation:** drops `stream` immediately (NEVER calls `stream.finish().await`, which would re-poll until EOF) and returns `Err(AgentError::Cancelled)`.
    - **On normal stream EOF:** calls `stream.finish().await` to obtain folded `CompletionResponse`, `output`, `tool_calls`, and `Usage`.
  - Error mapping: `ProviderError::Request(_)` -> `AgentError::InvalidRequest(...)`; other `ProviderError` variants -> `AgentError::Adapter { message: err.to_string(), retryable: err.is_retryable() }`.

---

## 8. `crates/agent-registry` Contract
- `CapabilityFilter` (`Clone, Debug, Default`): `{ pub tag: Option<String>, pub requires_streaming: bool, pub requires_cancellation: bool, pub requires_tools: bool }`.
- `AgentRegistry` (`Clone`, backed by `Arc<std::sync::RwLock<HashMap<AgentId, Arc<dyn AgentAdapter>>>>`):
  - `new() -> Self`
  - `register(&self, adapter: Arc<dyn AgentAdapter>) -> Result<(), AgentError>` — rejects duplicate `AgentId` with `Err(AgentError::InvalidRequest(...))`.
  - `upsert(&self, adapter: Arc<dyn AgentAdapter>)` — inserts or replaces adapter explicitly.
  - `unregister(&self, id: &AgentId) -> Result<Arc<dyn AgentAdapter>, AgentError>` — `NotFound` if missing.
  - `get(&self, id: &AgentId) -> Result<Arc<dyn AgentAdapter>, AgentError>` — `NotFound` if missing.
  - `list_capabilities(&self) -> Vec<AgentCapabilities>`
  - `find_matching(&self, filter: &CapabilityFilter) -> Vec<AgentCapabilities>`

---

## 9. `crates/event-bus` (`agent-event-bus`) Contract
- `EventBus` (`Clone` via `tokio::sync::broadcast::Sender<AgentEvent>`):
  - `EventBus::new(capacity: usize) -> Self` — uses `capacity.max(1)`.
  - `publish(&self, event: AgentEvent) -> usize` — returns subscriber count; returns `0` cleanly when no subscribers exist (never errors).
  - `subscribe(&self) -> broadcast::Receiver<AgentEvent>`
  - `subscriber_count(&self) -> usize`
  - `spawn_mpsc_bridge(&self, mut rx: mpsc::Receiver<AgentEvent>) -> tokio::task::JoinHandle<()>` — drains `rx` and publishes every `AgentEvent` onto the bus until `rx` closes.
- **Note for Phase 2:** `EventBus` is a best-effort live telemetry fan-out (`broadcast` drops old messages with `RecvError::Lagged` for slow subscribers). Phase 2 durable checkpoints and audit state MUST persist from `AgentResponse` / `StateStore` rather than relying solely on `EventBus`.

---

## 10. `crates/agent-runtime` Contract
- `AgentRuntimeConfig`: `{ pub supervisor: SupervisorConfig, pub event_bus_capacity: usize }` (`Default`: `SupervisorConfig::default(), event_bus_capacity: 1024`).
- `EXECUTION_EVENT_BUFFER = 256` for per-execution `mpsc::channel`.
- `AgentRuntime`:
  - Composes `registry: AgentRegistry`, `supervisor: AgentSupervisor`, `event_bus: EventBus`, and `bridge_tracker: TaskTracker`.
  - Constructors: `new(config)`, `try_new(config) -> Result<Self, AgentError>`, `with_reconciler(self, reconciler: Arc<dyn Reconciler>)`.
  - Methods:
    - `register_adapter(&self, adapter: Arc<dyn AgentAdapter>) -> Result<(), AgentError>`
    - `registry(&self) -> &AgentRegistry`
    - `supervisor(&self) -> &AgentSupervisor`
    - `active_count(&self) -> usize`
    - `subscribe(&self) -> broadcast::Receiver<AgentEvent>`
    - `execute(&self, agent_id: &AgentId, request: AgentRequest, timeout_override: Option<Duration>) -> Result<AgentResponse, AgentError>`
    - `execute_with_options(&self, agent_id: &AgentId, request: AgentRequest, options: ExecutionOptions) -> Result<AgentResponse, AgentError>`
    - `spawn(&self, agent_id: &AgentId, request: AgentRequest, timeout_override: Option<Duration>) -> Result<ExecutionHandle, AgentError>`
    - `spawn_with_options(&self, agent_id: &AgentId, request: AgentRequest, options: ExecutionOptions) -> Result<ExecutionHandle, AgentError>`
    - `cancel(&self, execution_id: &ExecutionId, reason: impl Into<String>) -> Result<(), AgentError>`
    - `shutdown(&self, drain_timeout: Duration) -> Result<(), AgentError>`
  - `execute*` spawns the `mpsc` bridge in `bridge_tracker` and awaits the bridge `JoinHandle` (bounded by a short `250ms` flush window so a detached adapter task holding `ctx` cannot hang `execute` past its timeout) after supervisor execution finishes and drops `tx`, ensuring `Started`/`OutputChunk`/`Cancelling`/`Reconciled`/`Completed`/`Failed` events are published to `EventBus` before `execute` returns. `shutdown` closes and drains `bridge_tracker` after `supervisor.shutdown`.

---

## 11. Phase 2 Readiness Guarantees
- `AgentAdapter`, `AgentRequest` (with `idempotency_key`, `metadata`), `AgentResponse` (with `tool_calls`, `usage`, `metadata`), `AgentError` (with `is_retryable()` + serde), and `AgentRuntime` (`ExecutionOptions::parent_cancel_token`, `active_count()`) are `Send + Sync + 'static` so Phase 2 Apalis jobs and Petgraph DAG workflows can schedule, cancel, and retry agents without modifying Phase 1 adapters.
- `Reconciler` receives full `ReconcileContext` (`execution_id`, `agent_id`, `idempotency_key`, `metadata`, `reason` including `Orphaned` and `Shutdown`) for Phase 2 durable compensation.
