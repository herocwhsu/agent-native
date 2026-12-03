# Agent Native Platform

## Verification Entrypoint
Run `./init.sh` before and after changes. It is stateless and executes:
1. `./scripts/cargo-run.sh doctor`
2. `./scripts/tests/test-cargo-run.sh`
3. `./scripts/tests/test-record-run.sh`
4. `./scripts/tests/test-example-wrappers.sh`
5. `./scripts/tests/test-scan-host.sh`
6. `./scripts/cargo-run.sh fmt --all -- --check`
7. `./scripts/cargo-run.sh clippy --workspace --all-targets -- -D warnings`
8. `./scripts/cargo-run.sh test --workspace`

For Phase 2 & 5 PostgreSQL integration tests (`state-store`, `workflow-engine`, and `agent-native-worker`):
```bash
docker compose up -d --wait postgres
DATABASE_URL=postgres://agent_native:agent_native@127.0.0.1:54329/agent_native ./scripts/cargo-run.sh test -p state-store -p workflow-engine -p agent-native-worker
docker compose down
```

## Toolchain DI Switcher (`rustup` default <-> `docker`)
Always invoke Cargo through `./scripts/cargo-run.sh` (never raw `cargo` or `docker`):
- Default (`rustup` on host): `./scripts/cargo-run.sh test --workspace`
- Docker backend: `CARGO_RUNNER=docker ./scripts/cargo-run.sh test --workspace` or `./scripts/cargo-run.sh --runner docker test --workspace`
- Note: Do NOT run heavy parallel builds inside Colima Docker VM during local development (`kiro-gateway` shares that VM). Keep the `postgres` compose service capped at `mem_limit: 512m`.

## Workspace Layout
- Phase 1 (`Agent Execution Kernel`):
  - `crates/agent-core`: shared traits (`AgentAdapter`, `Reconciler`), request/response/event/error types, `MockAgentAdapter`
  - `crates/agent-supervisor`: 4-level cancellation supervisor, semaphore concurrency cap, timeout, `TaskTracker` shutdown
  - `crates/agent-adapters/subprocess`: `CommandRunner` DI + Unix process-group isolation (`killpg` SIGTERM -> grace -> SIGKILL)
  - `crates/agent-adapters/http`: `reqwest` + SSE streaming adapter with idempotency headers & remote cancel
  - `crates/agent-adapters/rig`: `rig-core` completion/streaming adapter
  - `crates/agent-registry`: `RwLock` registry and `CapabilityFilter` discovery
  - `crates/event-bus`: `broadcast` fan-out and `mpsc` bridge
  - `crates/agent-runtime`: runtime facade wiring registry, supervisor, and event bus
- Phase 2 (`Workflow Engine`):
  - `crates/state-store`: `StateStore` trait, `InMemoryStateStore`, `PostgresStateStore` (`sqlx` + migrations), checkpoint & orphan recovery queries
  - `crates/context-manager`: `ContextManager` key/value scope, template rendering, byte-size caps, snapshot/restore
  - `crates/workflow-engine`: `WorkflowGraph` (Petgraph DAG), `RetryPolicy`, `WorkflowExecutor`, `apalis` / `apalis-postgres` job worker
- Phase 3 (`Agent Native Planning`):
  - `crates/workflow-evaluator`: `GoalSpec`, `PlanConstraints`, `GoalEvaluator`, `CriteriaEvaluator`, `AgentGoalEvaluator`, `CompositeEvaluator`, bounded JSON extractor & prompt delimiter escaping
  - `crates/workflow-planner`: `AgentRequirement`, `AgentMatcher` capability discovery & policy/context enforcement, `AgentWorkflowPlanner`, `StaticWorkflowPlanner`, bounded `GoalRunner` replanner
- Phase 4 (`Governance & Sandbox`):
  - `crates/policy-engine`: fail-closed `PolicyEngine`, `InteractiveApprovalGate`/`StaticApprovalGate`, atomic `BudgetTracker`, `JsonlAuditSink`/`InMemoryAuditSink`, `GovernedAgentAdapter` decorator
  - `crates/tool-gateway`: `ToolGateway` (permissions, approvals, semaphore, strict output truncation) & hardened `DockerCommandRunner` (`CommandRunner` DI sandbox)
- Phase 5 (`Agent Platform`):
  - `crates/agent-adapters/a2a`: A2A v0.1 JSON-RPC 2.0 + `/.well-known/agent.json` adapter with `SsrfDnsResolver` DNS pinning, redirect/proxy/cross-origin hardening, bounded RPC/SSE payloads, and remote cancel
  - `apps/worker` (`agent-native-worker`): distributed Apalis worker (`MemoryStorage` & `PostgresStorage` + `Pubsub`), `PollSemaphore` concurrency backpressure, `DrainAndRelease`/`CancelInFlight` shutdown, and resilient `StaleRunSweeper`
  - `apps/server` (`agent-native-server`): Axum HTTP/SSE control-plane API, SHA-256 constant-time Bearer auth, Prometheus `/metrics`, governance endpoints, and CSP/XSS-hardened embedded `static/dashboard.html`
  - `apps/cli` (`agent-native-cli`): `clap` control-plane CLI (`agents`, `workflow`, `goal`, `approvals`, `budget`, `audit`, `events`) with table/JSON output and in-process server E2E suite

## Conventions
- Keep edits scoped to your assigned crate; do not modify root `Cargo.toml` during parallel waves.
- Follow strict TDD: failing test -> minimal implementation -> passing test -> commit.
- Commit format: `type(scope): short description` (no trailers). Never push without explicit user instruction.
- No code comments unless explaining a non-obvious WHY.
