# Phase 4 Specification: Governance & Sandbox

**Status:** Approved for Implementation (Dual Review Findings Folded)  
**Architecture:** Option B (`Tokio` + `AgentAdapter` Decorator + `CommandRunner` DI Sandbox + Fail-Closed Policy / Approval / Budget / Audit)  
**Design Principle:** *Fail-Closed Governance + Bounded Sandbox Execution without Breaking Phase 1–3 Contracts* (`docs/agent-native.md` §6, §9 Phase 4)

---

## 1. Scope & Crate Boundaries

Phase 4 adds deterministic runtime governance and container sandboxing via two new crates with an acyclic dependency layout:

```
agent-core (+ chrono/serde/tokio/tokio-util/thiserror/uuid)
  └── policy-engine   (PolicyEngine, ApprovalGate, BudgetTracker, AuditSink, GovernedAgentAdapter)
         └── tool-gateway  (agent-adapter-subprocess::CommandRunner DI, ToolGateway, DockerCommandRunner)
```

Phase 1–3 public traits (`AgentAdapter`, `Reconciler`, `CommandRunner`, `StateStore`, `WorkflowPlanner`, `GoalEvaluator`) remain unchanged. Governance wraps execution cleanly at the adapter (`GovernedAgentAdapter`), tool invocation (`ToolGateway`), and command runner (`DockerCommandRunner`) seams. (Note: `RigAdapter` only records model-internal tool calls passively in Phase 1; runtime registration enforcement and Rig tool callback bridging belong in Phase 5 `apps/server` / `apps/worker`.)

---

## 2. Crate 1: `crates/policy-engine`

### 2.1 Errors (`src/error.rs`)
- **`PolicyError`** (`thiserror::Error`, `Clone, Debug, PartialEq, Eq`):
  - `Denied(String)`
  - `ApprovalRejected(String)`
  - `ApprovalTimedOut`
  - `BudgetExceeded(String)`
  - `AuditFailed(String)`
  - `InvalidConfig(String)`
  - `Cancelled`

### 2.2 Policy Engine (`src/policy.rs`)
- **`RiskLevel`** (`Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize`, ordered `ReadOnly < Mutating < Destructive`).
- **`PolicyEffect`** (`Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize`):
  - `Allow`
  - `Deny`
  - `RequireApproval`
- **`PolicyActionKind`** (`Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize`):
  - `AgentExecute`
  - `ToolInvoke`
  - `WorkflowPlan`
- **`PolicyAction`** (`Clone, Debug, PartialEq, Eq, Serialize, Deserialize`):
  - `AgentExecute { agent_id: AgentId, tags: Vec<String>, prompt_bytes: usize, metadata_keys: Vec<String> }`
  - `ToolInvoke { agent_id: AgentId, tool_name: String, risk_level: RiskLevel }`
  - `WorkflowPlan { goal_id: String, node_count: usize, agent_ids: Vec<AgentId> }`
- **`PolicyRule`** (`Clone, Debug, PartialEq, Eq, Serialize, Deserialize`):
  - `rule_id: String` (trimmed non-empty)
  - `action_kind: PolicyActionKind` (**required** — prevents cross-action bypass where an agent rule accidentally matches a tool invocation or vice versa)
  - `agent_id: Option<AgentId>` (exact match for `AgentExecute`/`ToolInvoke`; matches `WorkflowPlan` iff `agent_ids.iter().any(|id| id == target)`)
  - `required_tag: Option<String>` (valid only when `action_kind == AgentExecute`; exact case-sensitive match against `tags`)
  - `tool_prefix: Option<String>` (valid only when `action_kind == ToolInvoke`; matches `tool_name.starts_with(prefix)`)
  - `min_risk_level: Option<RiskLevel>` (valid only when `action_kind == ToolInvoke`; matches `risk_level >= min`)
  - `effect: PolicyEffect`
  - `reason: String`
  - A rule with all optional matchers set to `None` acts as an explicit wildcard scoped strictly to its single `action_kind`.
- **`PolicyEngineConfig`**:
  - `default_effect: PolicyEffect` (default **`PolicyEffect::Deny`** — fail-closed!)
  - `rules: Vec<PolicyRule>` (validated in `PolicyEngine::try_new`: reject whitespace-empty or duplicate `rule_id`, whitespace-empty `required_tag` / `tool_prefix` / `agent_id`, and incompatible matcher fields for the rule's `action_kind` with `PolicyError::InvalidConfig`)
- **`PolicyDecision`** (`Clone, Debug, PartialEq, Eq, Serialize, Deserialize`):
  - `effect: PolicyEffect`
  - `matched_rule_id: Option<String>`
  - `reason: String`
- **`PolicyEngine`**:
  - `evaluate(&self, action: &PolicyAction) -> PolicyDecision`:
    - Matches rules whose `action_kind == action.kind()`, evaluating across all matching rules using strict fail-closed precedence:
      **`Deny > RequireApproval > Allow > default_effect`**
    - Broad `Deny` rules cannot be overridden by narrower `Allow` rules (fail-closed precedence).
    - Within the highest matched tier, returns the first matching rule in definition order.

### 2.3 Human Approval Gate (`src/approval.rs`)
- **`ApprovalRequest`** (`Clone, Debug, PartialEq, Serialize, Deserialize`):
  - `request_id: String` (trimmed non-empty; unique while pending)
  - `idempotency_key: Option<String>`
  - `actor_agent_id: AgentId`
  - `execution_id: ExecutionId`
  - `action: PolicyAction`
  - `reason: String`
  - `created_at: DateTime<Utc>`
- **`ApprovalDecision`** (`Clone, Debug, PartialEq, Eq, Serialize, Deserialize`):
  - `Approved { approver: String, comment: Option<String>, decided_at: DateTime<Utc> }`
  - `Rejected { approver: String, reason: String, decided_at: DateTime<Utc> }`
  - `TimedOut`
- **`#[async_trait::async_trait] pub trait ApprovalGate: Send + Sync`**:
  - `async fn request_approval(&self, req: ApprovalRequest, timeout: Duration, cancel: Option<CancellationToken>) -> Result<ApprovalDecision, PolicyError>;`
- **`StaticApprovalGate`**:
  - `always_approve(approver)` / `always_reject(approver, reason)`. Checks `cancel.is_cancelled()` first (`Err(PolicyError::Cancelled)`).
- **`InteractiveApprovalGate`**:
  - `try_new(max_pending: usize) -> Result<Self, PolicyError>` (default `1024`; rejects `0` with `InvalidConfig`).
  - Backed by poison-recovered `Mutex<PendingMap>` mapping `request_id -> (u64 token, ApprovalRequest, oneshot::Sender<ApprovalDecision>)`.
  - `list_pending(&self) -> Vec<ApprovalRequest>`
  - `decide(&self, request_id: &str, decision: ApprovalDecision) -> Result<(), PolicyError>`:
    - Rejects `ApprovalDecision::TimedOut` or blank `approver` (`trim().is_empty()`) with `InvalidConfig`.
    - Under a single mutex lock, looks up, removes the entry, and calls `tx.send(decision)`: returns `Err(PolicyError::InvalidConfig(...))` if `request_id` is absent OR `tx.send` fails (receiver dropped/closed), preventing false `Ok(())` on expired/aborted requests.
  - `request_approval`:
    - Checks `cancel.is_cancelled()` -> `Err(PolicyError::Cancelled)`.
    - Rejects empty `req.request_id` (`InvalidConfig`), duplicate `req.request_id` (`InvalidConfig`), and `pending.len() >= max_pending` (`PolicyError::Denied("approval queue is full")`).
    - Arms an RAII `PendingEntryGuard` keyed by the unique `u64` entry token so Drop removes ONLY its own entry on abort/timeout/cancel.
    - Handles zero `timeout` (`Ok(ApprovalDecision::TimedOut)` unless cancelled), `tokio::select! { biased; cancel => Err(Cancelled), sleep(timeout) => Ok(TimedOut), rx => ... }` (mapping `RecvError` if gate dropped cleanly to `InvalidConfig`), and post-wait cancellation check.

### 2.4 Token & Cost Budget Control (`src/budget.rs`)
- **`BudgetLimits`** (`Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize`):
  - `max_executions: Option<u64>` (governs agent executions via `try_reserve_agent`)
  - `max_tool_calls: Option<u64>` (governs tool invocations via `try_reserve_tool`, decoupled from agent `max_executions`)
  - `max_input_tokens: Option<u64>`
  - `max_output_tokens: Option<u64>`
  - `max_total_tokens: Option<u64>`
  - `max_cost_micro_usd: Option<u64>`
- **`CostModel`** (`Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize`):
  - `input_micro_usd_per_1k: u64`
  - `output_micro_usd_per_1k: u64`
  - `compute_cost_micro_usd(input_tokens: u64, output_tokens: u64) -> Result<u64, PolicyError>`:
    - Uses exact `u128` ceiling division `(tokens as u128 * rate as u128).div_ceil(1000)` per component (`input` + `output`), checking conversion back to `u64` (`Err(PolicyError::BudgetExceeded("cost overflow"))` on overflow).
- **`BudgetConfig`** (`Clone, Debug, Default`):
  - `global: BudgetLimits`
  - `per_agent: HashMap<AgentId, BudgetLimits>`
  - `global_cost_model: CostModel`
  - `agent_cost_models: HashMap<AgentId, CostModel>` (cost computed per scope using effective scope model cleanly)
- **`BudgetUsage`** (`Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize`):
  - `executions: u64`, `tool_calls: u64`, `input_tokens: u64`, `output_tokens: u64`, `total_tokens: u64`, `cost_micro_usd: u64`
- **`BudgetTracker`** (`Arc`-backed poison-recovered `Mutex`):
  - `try_reserve_agent(&self, agent_id: &AgentId, est_input: u64, est_output: u64) -> Result<BudgetReservation, PolicyError>`
  - `try_reserve_tool(&self, agent_id: &AgentId, est_tool_tokens: u64) -> Result<BudgetReservation, PolicyError>`
  - Under one lock across both `global` and optional per-agent limits:
    - Always verifies **current committed + in-flight reserved** is strictly below every configured token/cost limit (`used + reserved < max`) AND checked `(used + reserved + est) <= max` (preventing zero-estimate bypasses when budget is exhausted or `usage == max`), plus `exec_or_tool_count + 1 <= max` (`BudgetExceeded` on any overflow or cap hit).
  - **`BudgetReservation`** RAII guard:
    - `mark_dispatched(&mut self)` (called ONLY immediately before calling `inner.execute` or `handler.call`, after all pre-dispatch audits succeed).
    - `commit(mut self, actual: Option<TokenUsage>)` (subtracts reserved tokens/cost; adds actual `TokenUsage` if `Some` or `0` tokens if `None`, while retaining `1` execution/tool-call unit; saturates/checks cleanly and disarms `Drop`).
    - `rollback(mut self)` (releases slot + tokens + cost cleanly when cancelled/failed prior to dispatch).
    - `Drop` (when dropped without `commit`/`rollback`): releases reserved tokens/cost; keeps the `1` execution/tool-call slot ONLY if `mark_dispatched()` was called (accounting cleanly if task aborted mid-flight).

### 2.5 Audit Sink (`src/audit.rs`)
- **`AuditCategory`**: `Policy | Approval | Budget | Execution | Tool | Sandbox`
- **`AuditDecision`**: `Allowed | Denied | RequireApproval | Approved | Rejected | TimedOut | Succeeded | Failed | Cancelled`
- **`AuditEvent`**: `seq: u64`, `timestamp: DateTime<Utc>`, `actor_agent_id: AgentId`, `execution_id: ExecutionId`, `category: AuditCategory`, `action: String`, `decision: AuditDecision`, `details: serde_json::Value`.
- **`#[async_trait::async_trait] pub trait AuditSink: Send + Sync`**:
  - `async fn record(&self, event: AuditEvent) -> Result<(), PolicyError>;`
- **`InMemoryAuditSink`**:
  - `try_new(max_events: usize)` (rejects `0`). Stores up to `max_events` in bounded ring `VecDeque` under poison-recovered `Mutex`, assigning monotonic `seq >= 1`. Documented clearly as bounded in-memory sink (use `JsonlAuditSink` for unbounded crash-durable logs).
- **`JsonlAuditSink`**:
  - `try_open(path: impl Into<PathBuf>)`: opens/creates append-only JSONL file. Each file has a single writer: exactly one `JsonlAuditSink` (one process) may own a given path at a time; concurrent sinks on the same file are unsupported. On open, a crash-truncated tail (file non-empty and last byte not `\n`) is truncated back to just after the last `\n` (or to `0` if none) via `set_len` + `sync_data`, so appends always start on a clean line boundary. `next_seq` is `max(seq)` across valid parsed `AuditEvent` lines `saturating_add(1)` (default `1`), so it continues monotonically across restarts; enforces Unix `0o600` permissions even on pre-existing files via `set_permissions`, serializes each `AuditEvent` line under `tokio::sync::Mutex`, writes cleanly + calls `sync_data().await` for crash durability (`PolicyError::AuditFailed` on I/O errors).

### 2.6 `GovernedAgentAdapter` Decorator (`src/governed_adapter.rs`)
- Wraps `inner: Arc<dyn AgentAdapter>` with `policy: Arc<PolicyEngine>`, `approval_gate: Arc<dyn ApprovalGate>`, `budget: Arc<BudgetTracker>`, `audit_sink: Arc<dyn AuditSink>`, `config: GovernanceConfig`.
- `GovernanceConfig { approval_timeout: Duration (default 60s), estimated_input_tokens: u64 (default 0), estimated_output_tokens: u64 (default 0), fail_closed_on_audit_error: bool (default true), cache_approved_idempotency_keys: bool (default true), approval_cache_max_entries: usize (default 1024), approval_cache_ttl: Duration (default 3600s) }`.
- Approval cache: key is `(AgentId, idempotency_key, canonical_request_payload)`, where `canonical_request_payload` is the exact JSON serialization of `(&request.prompt, &request.system_prompt, &request.metadata)` (deterministic since `metadata` is a sorted `BTreeMap`). Reusing an idempotency key with a different prompt, system prompt, or metadata requires fresh approval. Entries track insertion `Instant` + `VecDeque` insertion order under the cache `Mutex`; expired entries (`>= approval_cache_ttl`) are pruned and the oldest entry is evicted when at `approval_cache_max_entries`. Caching is skipped when `approval_cache_max_entries == 0` or `approval_cache_ttl.is_zero()`.
- Implements `AgentAdapter`:
  - `capabilities(&self)` forwards `inner.capabilities()`.
  - Tracks active `execution_id -> CancellationToken` under `Mutex` with RAII guard so `GovernedAgentAdapter::cancel(&exec_id)` immediately cancels pending approval/budget waits even before `inner.execute` begins, as well as forwarding `inner.cancel(&exec_id)`.
  - `execute(&self, request, ctx)` sequence:
    1. Check `ctx.cancel_token.is_cancelled()` -> `Err(AgentError::Cancelled)`.
    2. Evaluate `PolicyAction::AgentExecute`; emit `AuditCategory::Policy` (`Allowed` / `Denied` / `RequireApproval`) — abort with non-retryable `InvalidRequest` if `fail_closed_on_audit_error && audit.is_err()`.
    3. If `Deny` -> return `Err(AgentError::InvalidRequest("policy denied: ..."))` (non-retryable in `WorkflowExecutor`!).
    4. If `RequireApproval`: check idempotency cache when enabled; if not cached, bound wait strictly inside `ctx.timeout` (`ctx.timeout.map(|t| approval_timeout.min(t.saturating_sub(Duration::from_millis(50)).max(Duration::from_millis(1))))`), call `approval_gate.request_approval(...)` linking both `ctx.cancel_token` and per-execution cancel token, emit `AuditCategory::Approval` (`Approved`/`Rejected`/`TimedOut`); return `InvalidRequest` on `Rejected`/`TimedOut` (non-retryable) or `Cancelled` on cancel.
    5. `budget.try_reserve_agent(&agent_id, est_in, est_out)` -> on `BudgetExceeded` emit `Budget::Denied` and return `InvalidRequest` (non-retryable).
    6. Emit `Execution::Allowed` audit **BEFORE** calling `reservation.mark_dispatched()`. If audit fails and `fail_closed_on_audit_error`, call `reservation.rollback()` and return `InvalidRequest`!
    7. Re-check cancel (`rollback()` + `Cancelled` if triggered), THEN call `reservation.mark_dispatched()` + arm RAII `CompletionAuditGuard` (spawns closing `Execution::Cancelled` audit task if dropped/aborted mid-await by `AgentSupervisor`!).
    8. Execute `inner.execute(request, ctx)`.
    9. Commit budget `reservation.commit(resp.usage)` on `Ok(resp)` (or consume execution slot via `commit(None)` / `Drop` on `Err`), disarm `CompletionAuditGuard`, emit closing `AuditCategory::Execution` (`Succeeded`/`Failed`/`Cancelled` matching `FinishReason`/`AgentError`). Post-execution audit failure logs error cleanly without discarding an already-completed `Ok(resp)`.

---

## 3. Crate 2: `crates/tool-gateway`

### 3.1 Tool Permission Gateway (`src/gateway.rs`)
- **`ToolError`**: `NotFound(String)`, `Policy(#[from] PolicyError)`, `ExecutionFailed(String)`, `TimedOut(Duration)`, `InvalidConfig(String)`, `Cancelled`.
- **`ToolSpec`**: `name: String` (trimmed non-empty), `description: String`, `risk_level: RiskLevel`, `timeout: Duration` (`> 0`), `max_output_bytes: usize` (`> 0`).
- **`ToolInvocation`**: `tool_name: String`, `arguments: serde_json::Value`, `metadata: BTreeMap<String, serde_json::Value>`.
- **`ToolRequest`** (constructed internally by `ToolGateway` binding trusted caller identity): `execution_id: ExecutionId`, `agent_id: AgentId`, `tool_name: String`, `arguments: serde_json::Value`, `metadata: BTreeMap<String, serde_json::Value>`.
- **`ToolResponse`**: `output: serde_json::Value`, `truncated: bool`.
- **`#[async_trait::async_trait] pub trait ToolHandler: Send + Sync`**:
  - `fn spec(&self) -> &ToolSpec;`
  - `async fn call(&self, req: ToolRequest, cancel: CancellationToken) -> Result<serde_json::Value, ToolError>;`
- **`ToolGatewayConfig`**: `max_concurrent_calls: usize` (default `16`, `>= 1`), `approval_timeout: Duration` (default `60s`), `fail_closed_on_audit_error: bool` (default `true`), `audit_raw_arguments: bool` (default `false` — logs argument byte size/top keys rather than raw secret values), `agent_allowed_tools: HashMap<AgentId, Vec<String>>`, `agent_denied_tools: HashMap<AgentId, Vec<String>>`, `tool_token_cost: u64` (default `1`).
- **`ToolGateway`**:
  - `try_new(...)` validates `config.max_concurrent_calls >= 1`.
  - `register(&self, handler: Arc<dyn ToolHandler>)` validates `!name.trim().is_empty()`, `!timeout.is_zero()`, `max_output_bytes > 0`, rejects duplicates (`InvalidConfig`).
  - `invoke(&self, caller_agent_id: &AgentId, execution_id: &ExecutionId, invocation: ToolInvocation, cancel: Option<CancellationToken>) -> Result<ToolResponse, ToolError>`:
    1. Check `cancel` -> `Err(ToolError::Cancelled)`.
    2. Lookup registered `handler` (`NotFound` + audit).
    3. Check per-agent `agent_denied_tools` then `agent_allowed_tools` -> `Denied` + audit.
    4. Evaluate `PolicyAction::ToolInvoke` -> `Deny` / `RequireApproval` -> `ApprovalGate` + audit.
    5. Acquire `BudgetReservation` via `try_reserve_tool` if `budget` is `Some`.
    6. Pre-dispatch audit `Tool::Allowed` (rollback reservation if `fail_closed_on_audit_error` fails).
    7. Wait for `Semaphore` permit **inside** remaining `spec.timeout` racing against `cancel`: on timeout/cancel while waiting, `rollback()` reservation and return `TimedOut` / `Cancelled` + audit!
    8. Mark reservation dispatched + arm RAII guard, create child `CancellationToken` cancelled cleanly on `spec.timeout` expiry, invoke `handler.call(req, child_token)`.
    9. Commit budget (`Some` `tool_token_cost` on `Ok`, release tokens while keeping `tool_calls` count on `Err`/`TimedOut` via `commit(None)`), audit completion, and enforce hard output byte invariant:
       `serde_json::to_vec(&final_output)?.len() <= spec.max_output_bytes` (trimming serialized string UTF-8 bytes inside `Value::String` accounting for JSON quotes/escapes — falling back to `Value::String("")` when it fits, and to JSON value `0` (1 byte) when `max_output_bytes < 2` — and setting `truncated: true`).

### 3.2 Container Sandbox (`src/sandbox.rs`)
- **`NetworkMode`**: `None` (default), `Bridge`
- **`MountMode`**: `ReadOnly` (default), `ReadWrite`
- **`SandboxConfig`**:
  - `image: String` (default `"alpine:3.20"` — callers SHOULD pin by digest in production; validated trimmed non-empty, no whitespace/`'\0'`, cannot start with `'-'`)
  - `network: NetworkMode` (default `NetworkMode::None`)
  - `mount_mode: MountMode` (default `MountMode::ReadOnly`)
  - `allowed_host_roots: Vec<PathBuf>` (canonicalized & verified existing directories in `try_new`, rejecting paths with `':'`, `','`, or `'\0'`; empty rejects all host `cwd` mounts)
  - `env_allowlist: Vec<String>` (validated no `'='`, `'\0'`, whitespace, or leading `'-'`; default empty)
  - `forward_agent_env: bool` (default `true` — forwards `AGENT_EXECUTION_ID`, `AGENT_IDEMPOTENCY_KEY`, `AGENT_SYSTEM_PROMPT` safely via `-e KEY` + `CommandSpec.env`)
  - `memory_mb: u64` (default `512`, `> 0`), `cpus: f64` (default `1.0`, finite `> 0.0`), `pids_limit: u32` (default `128`, `> 0`)
  - `read_only_root: bool` (default `true`; adds `--tmpfs /tmp:rw,noexec,nosuid,size=64m`), `drop_all_caps: bool` (default `true`), `no_new_privileges: bool` (default `true`)
  - `user: Option<String>` (default `Some("65534:65534".to_owned())`; validated non-empty, no whitespace/`'\0'`/leading `'-'`)
  - `execution_timeout: Option<Duration>` (default `None`; when `Some`, enforces deadline cleanly using `tokio::time::timeout` + `CancellationToken` since `LocalCommandRunner` ignores `ctx.timeout`)
  - `cleanup_timeout: Duration` (default `Duration::from_secs(5)`, `> 0`)
- **`DockerCommandRunner`** (`inner: Arc<dyn CommandRunner>`):
  - `try_new(config, inner)` canonicalizes `allowed_host_roots` upfront cleanly.
  - `run(&self, spec: CommandSpec, ctx: ExecutionContext, grace_period: Duration)`:
    1. Validate `spec.program` (non-empty, no `'\0'`) and `spec.args` (no `'\0'`).
    2. Validate & canonicalize `spec.cwd`: require `!canonical_roots.is_empty()`, verify `is_dir()`, `canonicalize()`, reject `':'`/','`/`'\0'`, check component-wise `Path::starts_with` against `canonical_roots`, mount via `--mount type=bind,source=<canonical>,target=/workspace[,readonly]` and `-w /workspace`.
    3. Filter `spec.env` using `env_allowlist` (+ optional `AGENT_*` keys when `forward_agent_env`): emit `-e KEY` in `docker run` argv and store `(KEY, VALUE)` in `CommandSpec.env` forwarded to `self.inner.run(...)` (avoiding secret exposure in `ps` CLI args).
    4. Emit `-i` whenever `spec.stdin.is_some()`.
    5. Generate `agent-native-sbx-<uuid>`, arm RAII `ContainerCleanupGuard` (`Drop` spawns `docker rm -f <name>` if dropped/aborted mid-await!).
    6. Build `docker run` args directly (NO `"--"` before `image`):
       `["run", "--rm", "--init", if stdin "-i", "--name", name, "--network", ..., security flags, resource flags, user, mount, tmpfs, env "-e KEY", &config.image, &spec.program, ...spec.args]`.
    7. Execute `self.inner.run(...)` wrapped in optional `tokio::time::timeout(timeout, ...)` cancelling a child `CancellationToken` on expiry.
    8. On `Err(Cancelled | TimedOut(_))` or `ctx.cancel_token.is_cancelled()`, run bounded `docker rm -f <name>` under `tokio::time::timeout(config.cleanup_timeout, ...)` + cleanup `CancellationToken` and disarm `ContainerCleanupGuard`.

---

## 4. Test Plan

1. **`crates/policy-engine` tests**:
   - Policy precedence (`Deny > RequireApproval > Allow > default Deny`, broad `Deny` cannot be bypassed by narrow `Allow`), required `action_kind` preventing cross-action bypass, `WorkflowPlan` `agent_ids` matching, and dead/conflicting rule rejection in `try_new`.
   - `InteractiveApprovalGate`: queue listing, `Approved`/`Rejected`, timeout cleanup, `decide()` racing expired/dropped waiter returns error, duplicate `request_id` rejected, queue overflow -> `Denied`, blank `approver` / `TimedOut` rejected in `decide()`.
   - `BudgetTracker`: exact `CostModel` integer micro-USD ceiling math + overflow check, global + per-agent caps, concurrent `tokio::spawn` `try_reserve_agent` race, `est == 0` stopped when `usage == max`, tool budget decoupled from `max_executions`, `rollback()` full release, `commit()` reconciliation, `Drop` after `mark_dispatched()` retains slot while releasing tokens.
   - `InMemoryAuditSink` & `JsonlAuditSink` (file creation + `0o600` on pre-existing `0644` file, monotonic `seq` preserved across reopen/restart, `sync_data` durability).
   - `GovernedAgentAdapter`: `Deny`/`ApprovalRejected`/`ApprovalTimedOut`/`BudgetExceeded`/`AuditFailed` -> non-retryable `AgentError::InvalidRequest`, proven via `WorkflowExecutor` retrying 0 times; `AgentAdapter::cancel()` cancels active approval wait immediately; audit ordering (`rollbacks` when pre-dispatch audit fails; post-dispatch `Ok(resp)` still returns on post-audit failure; Drop audit guard writes `Cancelled` if future aborted mid-flight); approval timeout bounded strictly inside `ctx.timeout`; idempotency-key approval cache.
2. **`crates/tool-gateway` tests**:
   - `ToolGateway`: empty/duplicate registration + bad `ToolSpec` rejected, trusted `caller_agent_id` enforcement, denylist > allowlist, `PolicyEngine` `RequireApproval` + `InteractiveApprovalGate`, `try_reserve_tool` charge vs `rollback()` on semaphore wait timeout/cancel, `Semaphore` max concurrency + permit wait bounded inside `spec.timeout`, `child_token` cancelled on timeout, strict `serde_json::to_vec(output).len() <= max_output_bytes` invariant (including tiny caps and escaped quotes), redacted audit args.
   - `DockerCommandRunner`: config validation, hardened flags (`--network none`, `--read-only`, `--tmpfs`, `--cap-drop=ALL`, `--security-opt=no-new-privileges:true`, `--user 65534:65534`, `--pids-limit`, `--memory`, `--cpus`), `-i` present iff `stdin.is_some()`, `--mount` canonicalization + component-wise `starts_with` + sibling-prefix (`/root-evil`) + `..` traversal + real `tempdir` symlink escape + colon rejection, `-e KEY` in args with secret value only in `CommandSpec.env` + `AGENT_*` forwarding, explicit timeout enforcement despite `LocalCommandRunner` ignoring `ctx.timeout`, inline cleanup (`docker rm -f`) on cancel/timeout, and RAII `Drop` guard cleanup on mid-flight future abort.
