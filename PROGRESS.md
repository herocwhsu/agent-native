# Progress

## Current state
Phase 1 (Agent Execution Kernel) is complete and verified green on branch `feat/phase-1-execution-kernel` (`main` remains at `76ab95e`). All 8 Phase 1 crates, toolchain DI scripts (`rustup` default / `docker`), stateless `./init.sh`, and dual-reviewed specification (`docs/specs/phase-1-execution-kernel.md`) are implemented and tested.

## In flight
None. Ready for Phase 2 planning (Option B: Apalis + PostgreSQL + Petgraph DAG) once `feat/phase-1-execution-kernel` is merged into `main`.

## Done (2026-12-01)
- **Phase 0 — Toolchain, DI Runner, Workspace & Spec:**
  - Installed local `rustup` toolchain (`rustc 1.100.1`, `cargo 1.100.1`, `clippy 0.1.100`, `rustfmt 1.11.0-stable`) pinned in `rust-toolchain.toml`.
  - Built DI toolchain dispatcher (`scripts/cargo-run.sh`, `scripts/runners/{rustup,docker}.sh`), DI self-tests (`scripts/tests/test-cargo-run.sh`: 8/8 assertions passed), and stateless `./init.sh`. Verified `CARGO_RUNNER=docker ./scripts/cargo-run.sh doctor` (exit 0).
  - Authored `docs/specs/phase-1-execution-kernel.md`, reviewed by both inner `research` subagent and outside `claude-kiro` reviewer (`outside-agent.sh`), folding all blockers/edge cases into the spec before implementation.
- **Phase 1 — Agent Execution Kernel (8 Crates):**
  - `crates/agent-core`: IDs, capabilities (`confirms_remote_cancel`), request/response/tool-calls/usage, `AgentEvent` (including `Failed { error: AgentError }` and `Reconciled`), `ExecutionContext`, `AgentError::is_retryable()`, `AgentAdapter` & `Reconciler` traits, `MockAgentAdapter` (12 integration tests).
  - `crates/agent-supervisor`: `AgentSupervisor` with global + per-agent `Semaphore` concurrency caps, synchronous `spawn` admission, `CancelOnDrop` on `execute`, 4-level cancellation (`Cooperative` -> `GracePeriod` preserving `Ok` -> bounded `ForceTerminate` -> bounded `Reconcile`), single terminal event guarantee, and bounded `shutdown` (20 integration tests).
  - `crates/agent-adapters/subprocess`: `CommandRunner` DI + `LocalCommandRunner` (Unix `.process_group(0)`, `ProcessGroupGuard` drop `SIGKILL`, `SIGTERM` -> grace -> unconditional `killpg(SIGKILL)` + reap, concurrent stdin/stdout/stderr with split UTF-8 chunk buffering, `4 MiB` cap, `200ms` bounded drain) (1 unit + 18 integration tests).
  - `crates/agent-adapters/http`: `HttpAdapter` (`reqwest` + `eventsource-stream`), redacted `Debug` headers, `X-Execution-Id` / `Idempotency-Key`, per-chunk SSE idle timeout, `[DONE]` / `error` / control-event filtering / truncation, HTML rejection, `pending_remote_cancels` preserving remote cancel after local token cancellation, `404`/`410` idempotency, and retryable `5xx`/`408`/`429` remote cancel (14 integration tests).
  - `crates/agent-adapters/rig`: `RigAdapter` wrapping `rig-core 0.47.1` `DynModel<Completion>`, unary + streaming, `AssistantContent::ToolCall` extraction, drop-on-cancel without `.finish()`, `ProviderError::is_retryable()` mapping (10 integration tests).
  - `crates/agent-registry`: `std::sync::RwLock` registry with poison recovery, `register`/`upsert`/`unregister`/`get`/`list_capabilities`/`find_matching` (1 unit + 8 integration tests).
  - `crates/event-bus`: `broadcast` `EventBus` (`capacity.max(1)`) + `spawn_mpsc_bridge` (6 integration tests).
  - `crates/agent-runtime`: `AgentRuntime` facade wiring registry, supervisor, and tracked `EventBus` bridges + bounded flush/drain and E2E tests across all 4 adapters (9 integration tests).
- **Verification & Reviews:**
  - Whole-branch review completed by 2 fresh inner `research` reviewers + 1 outside `claude-kiro` reviewer (`--rubric`), followed by TDD fixes for every confirmed defect and an `Approved` scoped re-review.
  - `./init.sh` verified green: `8/8` DI runner tests, `fmt --check` clean, `clippy --workspace --all-targets -- -D warnings` (0 warnings, 0 `unused_dependencies`), and `99/99` Rust tests passing (`12` core, `20` supervisor, `1+18` subprocess, `14` http, `10` rig, `1+8` registry, `6` event-bus, `9` runtime E2E).

## Open minor / deferred items
- `crates/agent-adapters/http/src/adapter.rs`: `HttpAdapterConfig::request_timeout` applies separately to unary `.send()` and response body reading (effective unary bound up to `2 * request_timeout`).
- `crates/agent-runtime/src/lib.rs`: `spawn()`/`spawn_with_options()` returns `ExecutionHandle` whose `.wait()` can resolve slightly before its background `mpsc` bridge finishes flushing trailing events to `EventBus` (strict ordering is guaranteed for `execute*`).
- `crates/agent-supervisor/src/supervisor.rs`: When a timeout occurs and the adapter returns a non-cancel `Err` during Level 2 grace, the emitted terminal event is `Failed { error }` while `execute()` returns `Err(AgentError::TimedOut(_))`.

## Standing decisions
- **Architecture:** Option B (Tokio + Apalis + Rig + custom Agent Adapters + ACP/A2A/MCP + PostgreSQL + Axum).
- **Initial scope:** Phase 1 (Agent Execution Kernel) with `MockAgentAdapter`, `SubprocessAdapter`, `HttpAdapter`, and `RigAdapter` completed before speccing Phase 2.
- **Subagent policy:** Both inner (`agy`) and outside (`claude-kiro` / `codex-kiro`) subagents are used for planning review and whole-branch code review; concurrency cap <= 3.
- **Toolchain DI:** `scripts/cargo-run.sh` injects `scripts/runners/rustup.sh` (default) or `scripts/runners/docker.sh`, driven by `rust-toolchain.toml` and invoked by stateless `./init.sh`.
- **Runtime DI:** `SubprocessAdapter` accepts `Arc<dyn CommandRunner>` (`LocalCommandRunner` default; ready for `DockerCommandRunner` in Phase 4).
