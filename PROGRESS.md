# Progress

## Current state
Phase 3 (Agent Native Planning — Option B) is squash-merged on `main` (`b9cc8eb` -> `7adb7f4` -> Phase 3 squash commit). Ready for Phase 4 planning.

## In flight
None. Ready for Phase 4 planning.

## Done (2026-12-01)
- **Phase 0 & Phase 1 — Agent Execution Kernel (squash-merged to `main` at `b9cc8eb`):**
  - Installed `rustup` (`rustc 1.100.1`), implemented `rustup`/`docker` DI runner (`scripts/cargo-run.sh`, `8/8` DI runner tests) and stateless `./init.sh`.
  - Implemented all 8 Phase 1 crates (`agent-core`, `agent-supervisor`, `agent-adapter-subprocess`, `agent-adapter-http`, `agent-adapter-rig`, `agent-registry`, `agent-event-bus`, `agent-runtime`), verified with dual inner + outside (`claude-kiro`) reviews and `./init.sh` (`99/99` Rust tests passing, 0 clippy warnings).
- **Phase 2 — Workflow Engine (Option B, squash-merged to `main` at `7adb7f4`):**
  - **Spec & Environment:** Authored `docs/specs/phase-2-workflow-engine.md` (reviewed by inner `research` subagent `0d88b7c5` and outside `claude-kiro` reviewer `task-471`) and added `docker-compose.yml` (`postgres:16-alpine`, `mem_limit: 512m`, port `54329`).
  - **`crates/state-store`:** Implemented `StateStore`, `InMemoryStateStore`, and `PostgresStateStore` with embedded migrations (`crates/state-store/sqlx.toml` using `_state_store_migrations`), atomic run/node/context creation, run leases, attempt/execution fencing, `REPEATABLE READ READ ONLY` `load_checkpoint`, orphaned-node queries, and stale-run queries (`15/15` tests).
  - **`crates/context-manager`:** Implemented `ContextManager` with key/value scopes, single-pass JSON-safe `{{key}}` template rendering, snapshot byte-size caps, and snapshot/restore (`12/12` tests).
  - **`crates/workflow-engine`:** Implemented `WorkflowGraph` (`petgraph::stable_graph::StableDiGraph`), `RetryPolicy`, `WorkflowExecutor` (checkpointed crash/orphan recovery, `Reconciler` hooks, `fail_fast` & `fail_slow` cascade skips, `LeaseGuard` heartbeat TTL fencing & sibling preservation across transient `StateError`), and `apalis` / `apalis-postgres` durable job worker integration (`24/24` tests: `22` in-memory/unit + `2` Postgres).
  - **Reviews & Verification:** Completed Wave 2.1/2.2 reviews, whole-branch Phase 2 review (2 inner `research` reviewers + 1 outside `claude-kiro` reviewer via `outside-agent.sh --rubric`), consolidated TDD fix commit (`cfc8fd9`), and `Approved` scoped re-review (`04288e96`). Verified green with `./init.sh` (exit 0: `8/8` DI runner tests, `fmt --check` clean, `clippy --workspace --all-targets -- -D warnings` 0 warnings, `150/150` workspace tests across 11 crates), live Docker Postgres (`DATABASE_URL=postgres://agent_native:agent_native@127.0.0.1:54329/agent_native ./scripts/cargo-run.sh test -p state-store -p workflow-engine`, exit 0: `state-store` `15/15` + `workflow-engine` `24/24`), and `CARGO_RUNNER=docker ./scripts/cargo-run.sh doctor` (exit 0).
- **Phase 3 — Agent Native Planning (Option B, squash-merged to `main`):**
  - **Spec:** Authored `docs/specs/phase-3-agent-native-planning.md` with dual planning review (inner `research` `0106b2ed` + outside `claude-kiro` `task-779`), resolving shared executor runtime/context ownership, hard clamps, strict wire schemas, and cancellation contracts prior to coding.
  - **`crates/workflow-evaluator`:** Implemented `GoalSpec`, `PlanConstraints`, `EvaluationContext`, `EvaluationVerdict` (`#[serde(deny_unknown_fields)]`), `GoalEvaluator` trait, `CriteriaEvaluator`, `AgentGoalEvaluator` (prompt-safe untrusted delimiters, `allowed_context_keys` snapshot filtering scoped to executed nodes, bounded retries), `CompositeEvaluator`, and bounded JSON extractor (`11/11` tests).
  - **`crates/workflow-planner`:** Implemented `AgentRequirement`, `AgentMatcher` (multi-tag exact capability matching, deterministic `max_concurrency` load spreading, unconditional planner/evaluator worker exclusion, retry/timeout policy ceilings, secret key checks), `AgentWorkflowPlanner`, `StaticWorkflowPlanner`, and `GoalRunner` (unified `WorkflowExecutor` + `AgentRuntime` + `ContextConfig`, bounded replanning, `prior_iteration` isolation, bounded cancel drain) (`26/26` tests incl. `SubprocessAdapter` tempdir E2E).
  - **Reviews & Verification:** Dual whole-branch review (inner `c60b4db1` Approved, inner `3d4ff3c1` Changes Requested, outside `claude-kiro` `task-818` CONDITIONAL), TDD fixes (`1630428`), scoped re-review (`83e0b3fe`) finding 1 remaining snapshot-prefix leak fixed via TDD (`c12b317`). Verified green with `./init.sh` (exit 0: `8/8` DI runner tests, `fmt --check` clean, `clippy --workspace --all-targets -- -D warnings` 0 warnings, `187/187` workspace tests across 13 crates).

## Open minor / deferred items
- `crates/agent-adapters/http/src/adapter.rs`: `HttpAdapterConfig::request_timeout` applies separately to unary `.send()` and response body reading (effective unary bound up to `2 * request_timeout`).
- `crates/agent-runtime/src/lib.rs`: `spawn()`/`spawn_with_options()` returns `ExecutionHandle` whose `.wait()` can resolve slightly before its background `mpsc` bridge finishes flushing trailing events to `EventBus` (strict ordering is guaranteed for `execute*`).
- `crates/agent-supervisor/src/supervisor.rs`: When a timeout occurs and the adapter returns a non-cancel `Err` during Level 2 grace, the emitted terminal event is `Failed { error }` while `execute()` returns `Err(AgentError::TimedOut(_))`.
- `crates/workflow-engine/src/apalis_worker.rs` & `crates/state-store`: background sweeper loop calling `StateStore::list_stale_runs` for runs stranded between `create_run` and Apalis `push_task` is deferred to Phase 3 service runtime.

## Standing decisions
- **Architecture:** Option B (Tokio + Apalis + Rig + custom Agent Adapters + ACP/A2A/MCP + PostgreSQL + Axum).
- **Subagent policy:** Both inner (`agy`) and outside (`claude-kiro` / `codex-kiro`) subagents are used for planning review and whole-branch code review; concurrency cap <= 3.
- **Toolchain DI:** `scripts/cargo-run.sh` injects `scripts/runners/rustup.sh` (default) or `scripts/runners/docker.sh`, driven by `rust-toolchain.toml` and invoked by stateless `./init.sh`.
- **Runtime DI:** `SubprocessAdapter` accepts `Arc<dyn CommandRunner>` (`LocalCommandRunner` default).
- **Phase 2 DAG & Queue:** Use `petgraph::stable_graph::StableDiGraph` + `WorkflowExecutor` for runtime-dynamic, JSON-serializable, checkpointed DAGs (ready for Phase 3 dynamic planning/replanning) rather than `apalis-workflow`'s compile-time tuple DAGs, with `apalis` / `apalis-postgres` handling durable job queuing and worker dispatch.
- **Phase 2 Postgres:** SQLx runtime queries (`sqlx::query` + embedded `sqlx::migrate!`) so `./init.sh` builds/tests offline; Docker Postgres (`postgres:16-alpine`, `mem_limit: 512m`, port `54329`) runs live integration tests.
- **Phase 2 Worker Shutdown:** `apalis_worker.rs` bridges `WorkerContext::is_shutting_down()` to `parent_cancel` (`WorkflowStatus::Cancelled`, terminal) per `docs/specs/phase-2-workflow-engine.md`; separating graceful rolling-deploy drain/re-queue from explicit user cancellation is deferred to Phase 3 (HTTP control plane).
- **Phase 3 Planning & Control Separation:** Follow *Non-deterministic Planning + Deterministic Execution Control*: `GoalRunner` owns a unified `WorkflowExecutor`/`AgentRuntime`/`ContextConfig`, hard-clamps LLM-generated retry and timeout policies against `PlanConstraints`, filters restricted context keys and escapes untrusted prompt blocks, excludes planner/evaluator agents from worker nodes unconditionally, and grace-drains cancelled/timed-out runs before returning.
