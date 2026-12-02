# Phase 3 Specification: Agent Native Planning

**Status:** Approved for Implementation (Dual Review Findings Folded)  
**Architecture:** Option B (`Tokio` + `AgentRuntime` + `Petgraph` / `WorkflowExecutor` + `AgentRegistry` capability discovery)  
**Design Principle:** *Non-deterministic Planning + Deterministic Execution Control* (`docs/agent-native.md` §6, §9)  
**Workflow Gate Status:** Intake & codebase/external API inspection completed against Phase 1 & Phase 2 (`Cargo.toml`, `agent-core`, `agent-registry`, `agent-runtime`, `agent-supervisor`, `context-manager`, `state-store`, `workflow-engine`); this phase adds no DB schema migrations or remote HTTP endpoints.

---

## 1. Scope & Crate Boundaries

Phase 3 turns a goal (`GoalSpec`) into a validated, capability-matched DAG (`WorkflowGraph`), executes it through a `WorkflowExecutor` sharing the exact same `AgentRuntime` and `ContextConfig`, evaluates the outcome via `GoalEvaluator`, and performs deterministically bounded replanning when evaluation fails or recoverable plan/node issues occur.

Two new crates are added with an acyclic dependency graph:

```
agent-core, agent-registry, agent-runtime, context-manager, state-store, workflow-engine
   └── workflow-evaluator   (GoalSpec, PlanConstraints, EvaluationContext/Verdict, GoalEvaluator, extract_json)
          └── workflow-planner  (AgentRequirement, AgentMatcher, DraftWorkflowPlan, WorkflowPlanner, GoalRunner)
```

Phase 1 and Phase 2 public traits and structs are NOT modified.

---

## 2. Crate 1: `crates/workflow-evaluator`

### 2.1 Core Types (`src/error.rs`, `src/types.rs`)
- **`EvaluatorError`** (`thiserror::Error`, `Clone, Debug, PartialEq, Eq`):
  - `Agent(#[from] AgentError)`
  - `ParseError(String)`
  - `InvalidConfig(String)`
  - `Cancelled`
- **`PlanConstraints`** (`Clone, Debug, PartialEq, Eq, Serialize, Deserialize`):
  - `max_nodes: usize` (default `16`, must be `>= 1`)
  - `max_iterations: u32` (default `3`, must be `>= 1`; single unified bound for initial plan + replans)
  - `max_node_attempts: u32` (default `3`, must be `>= 1`; hard upper clamp on any node's `RetryPolicy::max_attempts`)
  - `max_node_backoff_ms: u64` (default `30_000`; hard upper clamp on `RetryPolicy` `initial_backoff` / `max_backoff`)
  - `default_node_timeout_ms: Option<u64>` (default `None`)
  - `max_node_timeout_ms: Option<u64>` (default `Some(300_000)`; hard ceiling on any node timeout, overriding larger planner values)
  - `max_total_timeout_ms: Option<u64>` (default `None`; optional overall goal wall-clock deadline across planning, execution, and evaluation)
  - `allowed_agent_ids: Option<Vec<AgentId>>` (default `None` = all registered non-excluded agents; `Some(vec![])` is rejected upfront with `InvalidConfig`)
  - `allowed_context_keys: Option<Vec<String>>` (default `None` = all initial/carried context keys readable; when `Some(keys)`, planner nodes may only reference those initial keys or outputs produced by ancestor DAG nodes)
  - `allow_custom_system_prompt: bool` (default `false`; rejects non-`None`/non-empty LLM-supplied `system_prompt` on worker nodes)
  - `allow_custom_metadata: bool` (default `false`; rejects non-empty LLM-supplied `metadata` on worker nodes)
- **`GoalSpec`** (`Clone, Debug, PartialEq, Serialize, Deserialize`):
  - `goal_id: String` (`GoalSpec::new(objective)` populates a UUID v4; non-empty after trimming enforced upfront by `GoalRunner::run`)
  - `objective: String` (non-empty after trimming enforced upfront)
  - `success_criteria: Vec<String>`
  - `initial_context: BTreeMap<String, serde_json::Value>`
  - `constraints: PlanConstraints`
- **`EvaluationContext`** (`Clone, Debug, Serialize, Deserialize`):
  - `goal: GoalSpec`
  - `iteration: u32` (1-based)
  - `graph: WorkflowGraph`
  - `run_result: Option<WorkflowRunResult>` (`Some` only when `WorkflowExecutor::start` returned `Ok(result)`)
  - `failure_reason: Option<String>` (`Some` when execution failed with `WorkflowError::NodeFailed`)
  - `context_snapshot: serde_json::Value` (`WorkflowRunResult.context_snapshot` when `run_result` is `Some`, or serialized pre-run `iteration_context` when `run_result` is `None`)
- **`EvaluationStatus`** (`#[serde(rename_all = "snake_case")]`):
  - `Satisfied`
  - `NeedsReplan`
  - `Failed` (terminal; stops replanning immediately)
- **`EvaluationVerdict`** (`Clone, Debug, PartialEq, Serialize, Deserialize`, `#[serde(deny_unknown_fields)]`):
  - `status: EvaluationStatus`
  - `score: f64`
  - `reason: String`
  - `#[serde(default)] missing_criteria: Vec<String>`
  - `#[serde(default)] suggested_adjustments: Vec<String>`
  - `#[serde(default)] details: serde_json::Value`
  - `EvaluationVerdict::validate(&self) -> Result<(), EvaluatorError>`:
    - Requires `self.score.is_finite() && (0.0..=1.0).contains(&self.score)`.
    - Rejects `self.status == EvaluationStatus::Satisfied && !self.missing_criteria.is_empty()` with `EvaluatorError::ParseError` (or internal verdict inconsistency error) so inconsistent verdicts cannot pass silently.
- **`#[async_trait::async_trait] pub trait GoalEvaluator: Send + Sync`**:
  - `async fn evaluate(&self, ctx: &EvaluationContext, cancel: Option<CancellationToken>) -> Result<EvaluationVerdict, EvaluatorError>;`
  - `fn excluded_agent_ids(&self) -> Vec<AgentId> { Vec::new() }` (default empty; `AgentGoalEvaluator` returns `[self.agent_id.clone()]` so `GoalRunner` excludes evaluator agents from worker node assignment by default).

### 2.2 Single-Source Bounded JSON Extractor (`src/json_extract.rs`)
Shared by both `workflow-evaluator` and `workflow-planner`:
- `pub const DEFAULT_MAX_PAYLOAD_BYTES: usize = 512 * 1024;`
- `pub fn extract_json<T: DeserializeOwned>(raw: &str, max_bytes: usize) -> Result<T, String>`:
  1. Reject `max_bytes == 0`, `raw.len() > max_bytes`, or whitespace-only input.
  2. Trim outer whitespace and attempt `serde_json::from_str::<T>(trimmed)` directly; return `Ok(val)` if it succeeds.
  3. Otherwise scan line-by-line for top-level markdown fenced blocks: opening line trimmed equals ```` ```json ```` (case-insensitive on `json`) or ```` ``` ````, tracking fence state cleanly at line boundaries so embedded backticks inside multi-line JSON string fields do not prematurely close a block.
  4. Attempt `serde_json::from_str::<T>(&block)` on each extracted fenced block.
  5. Accept **only** when **exactly one** candidate block deserializes cleanly to `T`. Zero matches -> `Err("no valid JSON payload found")`; `>1` valid matches -> `Err("ambiguous multiple JSON payloads found")`.

### 2.3 Evaluators (`src/evaluators.rs`)
1. **`CriteriaEvaluator`** (deterministic):
   - `Criterion` variants:
     - `RequireAllNodesCompleted`: passes iff `ctx.run_result.as_ref().is_some_and(|r| r.status == WorkflowStatus::Completed)`.
     - `RequireOutputKey { key: String }`: passes iff `ctx.context_snapshot.as_object().and_then(|m| m.get(&key)).is_some_and(|v| !v.is_null())`.
     - `OutputContains { key_or_node: String, needle: String }`: deterministic lookup order:
       1. If `ctx.context_snapshot.get(&key_or_node)` is `Some(serde_json::Value::String(s))`, inspect `s`.
       2. Otherwise check node output object: look up `nodes_key = if key_or_node.starts_with("nodes.") { key_or_node } else { format!("nodes.{key_or_node}") }` in `ctx.context_snapshot` and inspect `.get("output").and_then(|v| v.as_str())`.
       Passes iff resolved string contains `needle`.
     - `JsonPointerEquals { pointer: String, expected: serde_json::Value }`: validated upfront in `try_new` (`pointer.is_empty() || pointer.starts_with('/')`); passes iff `ctx.context_snapshot.pointer(&pointer) == Some(&expected)` (distinguishing absent keys from explicit JSON `null`).
   - `CriteriaEvaluator::try_new(criteria: Vec<Criterion>) -> Result<Self, EvaluatorError>` rejects empty `criteria` or malformed JSON pointers with `EvaluatorError::InvalidConfig`.
   - Scores proportionally (`passed_count as f64 / criteria.len() as f64`): returns `Satisfied` (score `1.0`) when all pass, else `NeedsReplan` listing every failed rule in `missing_criteria`.
2. **`AgentGoalEvaluator`** (LLM / agent-backed):
   - Fields validated in `try_new`: `runtime: Arc<AgentRuntime>`, `agent_id: AgentId`, `system_prompt: Option<String>`, `timeout: Option<Duration>`, `max_payload_bytes: usize` (default `DEFAULT_MAX_PAYLOAD_BYTES`, must be `> 0`), `retry_policy: RetryPolicy` (default `max_attempts: 2` for transient `AgentError::is_retryable()` or `ParseError` formatting retries; bounded cleanly).
   - Delimits untrusted runtime state in the prompt inside `<untrusted_context_snapshot>...</untrusted_context_snapshot>` and `<untrusted_failure_reason>...</untrusted_failure_reason>` tags (bounded cleanly by `max_payload_bytes / 2`) with explicit instructions treating their contents strictly as data, never instructions.
   - Pre-call and post-call `cancel` check: checks `cancel.is_cancelled()` before `runtime.execute_with_options(...)` AND immediately after `execute_with_options(...)` resolves (closing the pre-cancelled zero-delay `MockAgentAdapter` race in `AgentSupervisor::select! { biased; }`).
   - Rejects `resp.finish_reason != FinishReason::Completed` and invalid/non-conforming JSON verdicts (`extract_json::<EvaluationVerdict>` + `verdict.validate()`).
   - `excluded_agent_ids(&self)` returns `vec![self.agent_id.clone()]`.
3. **`CompositeEvaluator`**:
   - `CompositeMode::{AllMustPass, AnyPass}`.
   - `CompositeEvaluator::try_new(mode, evaluators)` rejects empty `evaluators` with `EvaluatorError::InvalidConfig`.
   - Evaluates sequentially checking `cancel` before each child, calling `verdict.validate()?` on each child verdict, and short-circuiting immediately on any `Err` or `EvaluationStatus::Failed`:
     - `AllMustPass`: all `Satisfied` -> `Satisfied` with `score = min(child scores)`; any `NeedsReplan` -> `NeedsReplan` with `score = min(child scores)` and merged `missing_criteria` + `suggested_adjustments`.
     - `AnyPass`: short-circuits on first `Satisfied` with that child's verdict/score; if all `NeedsReplan`, returns `NeedsReplan` with `score = max(child scores)` and merged feedback.

---

## 3. Crate 2: `crates/workflow-planner`

### 3.1 Errors (`src/error.rs`)
- **`PlannerError`** (`thiserror::Error`, `Clone, Debug, PartialEq, Eq`):
  - `Agent(#[from] AgentError)`
  - `Evaluator(#[from] EvaluatorError)`
  - `Workflow(#[from] WorkflowError)`
  - `NoMatchingAgent(String)`
  - `InvalidPlan(String)`
  - `InvalidConfig(String)`
  - `TimedOut(Duration)`
  - `Cancelled`

### 3.2 Capability Discovery & Plan Resolution (`src/discovery.rs`)
- **`AgentRequirement`** (`Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize`, `#[serde(deny_unknown_fields)]`):
  - `#[serde(default)] preferred_agent_id: Option<AgentId>`
  - `#[serde(default)] required_tags: Vec<String>` (exact case-sensitive match per `agent-registry::CapabilityFilter`)
  - `#[serde(default)] requires_streaming: bool`
  - `#[serde(default)] requires_cancellation: bool`
  - `#[serde(default)] requires_tools: bool`
  - `#[serde(default)] requires_remote_cancel_confirm: bool`
- **`DraftRetryPolicy`** (`Clone, Debug, PartialEq, Serialize, Deserialize`, `#[serde(deny_unknown_fields)]`):
  - `max_attempts: u32`
  - `initial_backoff_ms: u64`
  - `max_backoff_ms: u64`
  - `backoff_multiplier: f64`
  Converts cleanly into `workflow_engine::RetryPolicy` while clamping `max_attempts` to `constraints.max_node_attempts` and clamping `initial_backoff_ms` / `max_backoff_ms` to `constraints.max_node_backoff_ms` (`max_backoff_ms = max_backoff_ms.max(initial_backoff_ms)` after clamping, validating `backoff_multiplier.is_finite() && backoff_multiplier >= 1.0`).
- **`DraftNodeSpec` & `DraftWorkflowPlan`** (`#[serde(deny_unknown_fields)]`):
  - `DraftNodeSpec`: `node_id: NodeId`, `#[serde(default)] agent_id: Option<AgentId>`, `#[serde(default)] agent_requirement: Option<AgentRequirement>`, `prompt_template: String`, `#[serde(default)] system_prompt: Option<String>`, `#[serde(default)] input_keys: Vec<String>`, `#[serde(default)] output_key: Option<String>`, `#[serde(default)] retry_policy: Option<DraftRetryPolicy>`, `#[serde(default)] timeout_ms: Option<u64>`, `#[serde(default)] metadata: BTreeMap<String, serde_json::Value>`.
  - `DraftWorkflowPlan`: `name: String`, `nodes: Vec<DraftNodeSpec>`, `#[serde(default)] edges: Vec<WorkflowEdge>`.
- **`AgentMatcher`**:
  - `eligible_agents(capabilities: &[AgentCapabilities], allowed_agent_ids: Option<&[AgentId]>, excluded_agent_ids: &[AgentId]) -> Vec<AgentCapabilities>`:
    - Always excludes agents whose `max_concurrency == Some(0)` or whose `agent_id` is in `excluded_agent_ids` (even when `allowed_agent_ids` is `Some(...)`).
    - When `allowed_agent_ids` is `Some(allowed)`, retains only agents whose ID is in `allowed`.
  - `select_agent(req: &AgentRequirement, eligible: &[AgentCapabilities], assignment_counts: &HashMap<String, usize>) -> Result<AgentId, PlannerError>`:
    - If `req.preferred_agent_id` is `Some(id)`: verifies `id` is present in `eligible` and satisfies all `req` tags/flags; else returns `PlannerError::NoMatchingAgent` (no silent fallback away from explicit agent preference).
    - Otherwise filters `eligible` matching all flags (`supports_streaming`, `supports_cancellation`, `supports_tools`, `confirms_remote_cancel`) and all `required_tags` (case-sensitive exact match). Picks deterministically by minimum `(assignment_counts.get(caps.agent_id.as_str()), caps.agent_id.as_str())`, respecting optional `caps.max_concurrency` as soft load-spreading (`assigned < max_concurrency` prioritized over saturated candidates, and deterministic tie-breaking via `agent_id.as_str()`). Note `AgentId` compares via `.as_str()` since `agent-core::AgentId` does not implement `Ord`.
  - `pub fn resolve_plan(draft: &DraftWorkflowPlan, registry: &AgentRegistry, constraints: &PlanConstraints, available_context: &BTreeMap<String, serde_json::Value>, excluded_agent_ids: &[AgentId]) -> Result<WorkflowGraph, PlannerError>`:
    1. Enforce `1 <= draft.nodes.len() <= constraints.max_nodes`, else `PlannerError::InvalidPlan`.
    2. Validate each node spec before resolution:
       - If both `agent_id` and `agent_requirement` are `None` -> `InvalidPlan`.
       - If `agent_id` (`Some(a)`) and `agent_requirement.preferred_agent_id` (`Some(b)`) conflict (`a != b`) -> `InvalidPlan`.
       - Reject non-empty `system_prompt` when `!constraints.allow_custom_system_prompt` -> `InvalidPlan`.
       - Reject non-empty `metadata` when `!constraints.allow_custom_metadata` -> `InvalidPlan`.
       - Check `timeout_ms`: compute `effective_timeout = match (node.timeout_ms.or(constraints.default_node_timeout_ms), constraints.max_node_timeout_ms) { (Some(t), Some(max)) => Some(Duration::from_millis(t.min(max))), (Some(t), None) => Some(Duration::from_millis(t)), (None, Some(max)) => Some(Duration::from_millis(max)), (None, None) => None }` so `max_node_timeout_ms` acts as a hard ceiling even when `node.timeout_ms` and `default_node_timeout_ms` are omitted. Reject `effective_timeout == Some(Duration::ZERO)` as `InvalidPlan`.
       - Clamp `retry_policy` unconditionally (`WorkflowNodeSpec.retry_policy = Some(...)`): when `node.retry_policy` is `None`, clamp the executor's `default_retry_policy` against `constraints.max_node_attempts` and `constraints.max_node_backoff_ms`.
    3. Resolve concrete `AgentId` via `select_agent` incrementing `assignment_counts`.
    4. Construct `WorkflowGraph` and call `graph.validate()` — mapping ANY `WorkflowError` to `PlannerError::InvalidPlan(err.to_string())` so malformed LLM graphs trigger replanning rather than aborting iteration 1.
    5. Validate context access & input keys across all nodes:
       - Collect DAG producer keys (`"nodes.<id>"` and explicit `output_key` per node).
       - For every node's `input_keys` and every placeholder extracted from `prompt_template`: if it is NOT a DAG-produced key, verify (a) it exists in `available_context` (`else InvalidPlan`) and (b) if `constraints.allowed_context_keys` is `Some(allow)`, the key is in `allow` (`else InvalidPlan("node '...' attempts to read restricted context key '...'")`).

### 3.3 Dynamic Planner (`src/planner.rs`)
- **`PlanRequest`** (`Clone, Debug, Serialize, Deserialize`):
  - `goal: GoalSpec`
  - `available_agents: Vec<AgentCapabilities>`
  - `iteration: u32`
  - `previous_plan: Option<WorkflowGraph>`
  - `previous_error: Option<String>`
  - `evaluation_feedback: Option<EvaluationVerdict>`
  - `available_context_keys: Vec<String>` (keys present in `iteration_context` filtered through `allowed_context_keys` so restricted secret names/values don't leak into planner prompts unnecessarily!)
- **`#[async_trait::async_trait] pub trait WorkflowPlanner: Send + Sync`**:
  - `async fn plan(&self, req: &PlanRequest, cancel: Option<CancellationToken>) -> Result<DraftWorkflowPlan, PlannerError>;`
  - `fn excluded_agent_ids(&self) -> Vec<AgentId> { Vec::new() }` (`AgentWorkflowPlanner` returns `[self.agent_id.clone()]`).
- **`AgentWorkflowPlanner`**:
  - Fields: `runtime: Arc<AgentRuntime>`, `agent_id: AgentId`, `system_prompt: Option<String>`, `timeout: Option<Duration>`, `max_payload_bytes: usize` (default `DEFAULT_MAX_PAYLOAD_BYTES`), `retry_policy: RetryPolicy` (default `max_attempts: 2` bounded for transient `AgentError::is_retryable()`).
  - Prompt serializes `available_agents` capabilities JSON, `available_context_keys`, `goal.objective`, `goal.success_criteria`, constraints (`max_nodes`, `max_node_attempts`, `max_node_timeout_ms`, wire schema expecting `*_ms` ints), and wraps `previous_plan` / `previous_error` / `evaluation_feedback` in `<untrusted_feedback>...</untrusted_feedback>` delimiters.
  - Checks `cancel.is_cancelled()` both before calling `execute_with_options` and after receiving response; rejects `resp.finish_reason != FinishReason::Completed`; parses via `extract_json::<DraftWorkflowPlan>(..., self.max_payload_bytes)`, mapping parse errors to `PlannerError::InvalidPlan`.
- **`StaticWorkflowPlanner`**:
  - Constructed from a non-empty `Vec<DraftWorkflowPlan>` (returns `InvalidConfig` if empty on `try_new`); returns plan `plans[min(iteration - 1, plans.len() - 1)]` (clamping to the last entry deterministically).

### 3.4 Goal Runner Orchestrator (`src/runner.rs`)
- **`GoalRunnerConfig`** (`Clone, Debug`):
  - `carry_forward_context: bool` (default `true`: stores non-`nodes.*` keys produced by a `Completed`-but-`NeedsReplan` iteration under `iteration_context["prior_iteration"]`, preserving top-level `goal.initial_context` immutability so stale outputs from iteration `k` cannot accidentally satisfy iteration `k+1`'s `RequireOutputKey` checks while still making prior results addressable via `{{prior_iteration}}`)
  - `allow_satisfied_on_run_failure: bool` (default `false`: prevents `Satisfied` verdict when `run_result.is_none()`, downgrading to `NeedsReplan`)
  - `min_satisfied_score: f64` (default `0.5`, validated `0.0..=1.0`; downgrades `Satisfied` with `score < min_satisfied_score` to `NeedsReplan`)
  - `exclude_planner_and_evaluator_from_workers: bool` (default `true`)
- **`GoalIterationRecord`**, **`GoalRunStatus::{Satisfied, Exhausted, Failed}`**, **`GoalRunResult`**:
  - Cancellation returns `Err(PlannerError::Cancelled)` consistently across `WorkflowPlanner`, `GoalEvaluator`, and `GoalRunner`.
  - Overall goal timeout (`goal.constraints.max_total_timeout_ms`) returns `Err(PlannerError::TimedOut(duration))`.
  - When returning `Ok(GoalRunResult { status: Exhausted, .. })`, `final_run_result` and `final_verdict` reflect the last executed iteration's `run_result` / `verdict` (`None` if the last iteration failed before reaching execution or evaluation), while `iterations` retains the complete per-iteration history.
- **`GoalRunner`**:
  - Owns `runtime: Arc<AgentRuntime>`, `executor: WorkflowExecutor` (constructed internally from the **same** `Arc<AgentRuntime>`, `Arc<dyn StateStore>`, `executor_config`, and optional `reconciler` so runtime capabilities and `ContextConfig` byte limits can never diverge!), `context_config: ContextConfig` (same copy used by `executor`), `planner: Arc<dyn WorkflowPlanner>`, `evaluator: Arc<dyn GoalEvaluator>`, `config: GoalRunnerConfig`, `excluded_workers: Vec<AgentId>`.
  - `GoalRunner::run(&self, goal: GoalSpec, parent_cancel: Option<CancellationToken>) -> Result<GoalRunResult, PlannerError>`:
    1. Validate `goal.goal_id` non-empty (trim), `goal.objective` non-empty (trim), `goal.constraints` valid (`max_nodes >= 1`, `max_iterations >= 1`, `max_node_attempts >= 1`, `allowed_agent_ids != Some([])`), and validate `goal.initial_context` via `ContextManager::from_initial(self.context_config.clone(), ...)` upfront (`ContextError` -> `InvalidConfig` / `Workflow`).
    2. Build goal-scoped `goal_token` (child of `parent_cancel` if provided) and optional deadline task/future if `max_total_timeout_ms` is `Some(ms)`.
    3. Loop `iteration in 1..=goal.constraints.max_iterations`:
       - Check cancellation / deadline before planning.
       - Compute `available_agents` fresh from `self.runtime.registry().list_capabilities()` filtered via `AgentMatcher::eligible_agents` (handling dynamic registry changes, `allowed_agent_ids`, and excluded planner/evaluator IDs); if `eligible_agents.is_empty()`, return `Err(PlannerError::NoMatchingAgent("no eligible worker agents available"))` immediately.
       - Build `iteration_context` (`goal.initial_context` + optional `"prior_iteration"` object sized cleanly within `self.context_config`).
       - Call `self.planner.plan(&req, Some(goal_token.clone())).await`:
         - `Err(PlannerError::InvalidPlan(msg))` -> record iteration `plan_error = Some(msg)`, set `previous_error`, check cancellation/deadline, `continue`.
         - `Err(PlannerError::Cancelled)` -> return `Err(PlannerError::Cancelled)`.
         - `Err(other)` -> return `Err(other)`.
       - Call `AgentMatcher::resolve_plan_with_defaults(&draft, self.runtime.registry(), &goal.constraints, &iteration_context, &excluded_workers, &self.default_retry_policy)`:
         - `Err(PlannerError::InvalidPlan(msg) | PlannerError::NoMatchingAgent(msg))` -> record iteration `plan_error = Some(msg)`, set `previous_error`, check cancellation/deadline, `continue`.
         - `Err(other)` -> return `Err(other)`.
       - Call `self.executor.start(graph.clone(), iteration_context.clone(), Some(goal_token.clone())).await` inside `run_bounded` (when parent cancel or goal deadline fires, `goal_token.cancel()` is triggered and `executor.start` is awaited up to a bounded 2s grace drain so it persists `WorkflowStatus::Cancelled` and releases its lease before returning):
         - `Ok(res)` -> build `EvaluationContext { run_result: Some(res), context_snapshot: res.context_snapshot, .. }`.
         - `Err(WorkflowError::Cancelled)` -> return `Err(PlannerError::Cancelled)` (or `TimedOut` if goal deadline elapsed).
         - `Err(WorkflowError::NodeFailed { node_id, source })` -> record `execution_error` + `failure_reason = Some(format!("node '{node_id}' failed: {source}"))` and pass to `evaluator.evaluate` (with `allow_satisfied_on_run_failure == false` ensuring replanning even if `source` was a registry change such as `AgentError::NotFound`).
         - `Err(other)` (`WorkflowError::State(_)`, etc.) -> propagate `Err(PlannerError::Workflow(other))`.
       - Call `self.evaluator.evaluate(&eval_ctx, Some(goal_token.clone())).await` (where `AgentGoalEvaluator` filters `context_snapshot` top-level keys against `allowed_context_keys` and both evaluator & planner escape `<`, `>`, `&` inside untrusted prompt blocks):
         - Validate verdict via `verdict.validate()?`.
         - Downgrade `Satisfied` to `NeedsReplan` if `(eval_ctx.run_result.is_none() && !self.config.allow_satisfied_on_run_failure)` OR `verdict.score < self.config.min_satisfied_score`.
         - `Satisfied` -> return `Ok(GoalRunResult { status: Satisfied, .. })`.
         - `Failed` -> return `Ok(GoalRunResult { status: Failed, .. })`.
         - `NeedsReplan` -> if `carry_forward_context`, update `prior_iteration` from `run_result` (clearing stale `prior_iteration` to `None` when `run_result` is `None` on `NodeFailed`), store feedback for next iteration, check cancellation/deadline, `continue`.
    4. Before returning `Ok(GoalRunResult { status: Exhausted, .. })`, verify `goal_token` wasn't cancelled / deadline wasn't exceeded (returning `Cancelled` / `TimedOut` rather than masking cancellation as `Exhausted`).

---

## 4. Test Plan

1. **`crates/workflow-evaluator` tests**:
   - `CriteriaEvaluator`: `RequireAllNodesCompleted` (checks `WorkflowStatus::Completed`, rejects `Failed`), `RequireOutputKey`, `OutputContains` precedence (top-level string vs `nodes.<id>.output` vs `"nodes.<id>"`), `JsonPointerEquals` (`None` vs `Null`, invalid pointer rejected), empty criteria rejected.
   - `extract_json` & `AgentGoalEvaluator`: raw JSON, fenced ```` ```json ```` block with backticks inside a string field, ambiguous multiple valid blocks rejected, oversized payload rejected, `NaN`/`<0`/`>1` score rejected, `Satisfied` with non-empty `missing_criteria` rejected, `FinishReason != Completed` rejected, pre-cancelled zero-delay race returns `Cancelled`, prompt wraps snapshot in `<untrusted_context_snapshot>` delimiters.
   - `CompositeEvaluator`: `AllMustPass` (`min` score & merged feedback), `AnyPass` short-circuit & all-fail feedback, immediate short-circuit on `Failed`, empty list rejected.
2. **`crates/workflow-planner` tests**:
   - `AgentMatcher`: multi-tag case-sensitive matching, capability flags (`streaming`, `cancellation`, `tools`, `remote_cancel_confirm`), `preferred_agent_id` match & strict mismatch failure (no fallback), conflicting `agent_id` vs `preferred_agent_id` -> `InvalidPlan`, deterministic load-spreading across `max_concurrency` pools via `agent_id.as_str()`, `allowed_agent_ids` enforcement (empty list rejected upfront), excluded planner/evaluator agents not assignable as workers, `max_nodes` bound, `max_node_attempts` & `max_node_timeout_ms` clamping LLM policies, `allow_custom_system_prompt == false` / `allow_custom_metadata == false` rejection, `allowed_context_keys` secret-key protection, graph cycle/missing-input errors mapped to `PlannerError::InvalidPlan` (recoverable).
   - `AgentWorkflowPlanner` & `StaticWorkflowPlanner`: bounded payload / fenced JSON / pre-cancelled race / empty `StaticWorkflowPlanner` rejected.
   - `GoalRunner`:
     - Single-iteration `Satisfied` with dynamic capability resolution.
     - Multi-iteration replanning: iteration 1 `NeedsReplan` -> iteration 2 `Satisfied`; iteration 1 `InvalidPlan` (LLM cycle or missing key) -> iteration 2 recovers; iteration 1 `NodeFailed` -> iteration 2 recovers with different node/agent.
     - `carry_forward_context`: stale `report` from iteration 1 does NOT falsely satisfy iteration 2's `RequireOutputKey { key: "report" }`, while `prior_iteration` is readable.
     - `Exhausted` bound reached at `max_iterations`; cancellation never masked as `Exhausted`; `allow_satisfied_on_run_failure == false` blocks hallucinated `Satisfied` on `NodeFailed`; `min_satisfied_score` blocks low-score `Satisfied`; `WorkflowError::State` propagates without swallowing; `max_total_timeout_ms` returns `TimedOut`.
     - Real target-repo E2E test: temporary git/Rust directory with `SubprocessAdapter` (`cwd` set to temp dir) planned by `AgentWorkflowPlanner` + verified by `CriteriaEvaluator` (`RequireAllNodesCompleted` + `OutputContains`).
