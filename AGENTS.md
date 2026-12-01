# Agent Native Platform

## Verification Entrypoint
Run `./init.sh` before and after changes. It is stateless and executes:
1. `./scripts/cargo-run.sh doctor`
2. `./scripts/tests/test-cargo-run.sh`
3. `./scripts/cargo-run.sh fmt --all -- --check`
4. `./scripts/cargo-run.sh clippy --workspace --all-targets -- -D warnings`
5. `./scripts/cargo-run.sh test --workspace`

## Toolchain DI Switcher (`rustup` default <-> `docker`)
Always invoke Cargo through `./scripts/cargo-run.sh` (never raw `cargo` or `docker`):
- Default (`rustup` on host): `./scripts/cargo-run.sh test --workspace`
- Docker backend: `CARGO_RUNNER=docker ./scripts/cargo-run.sh test --workspace` or `./scripts/cargo-run.sh --runner docker test --workspace`
- Note: Do NOT run heavy parallel builds inside Colima Docker VM during local development (`kiro-gateway` shares that VM).

## Workspace Layout (Phase 1)
- `crates/agent-core`: shared traits (`AgentAdapter`, `Reconciler`), request/response/event/error types, `MockAgentAdapter`
- `crates/agent-supervisor`: 4-level cancellation supervisor, semaphore concurrency cap, timeout, `TaskTracker` shutdown
- `crates/agent-adapters/subprocess`: `CommandRunner` DI + Unix process-group isolation (`killpg` SIGTERM -> grace -> SIGKILL)
- `crates/agent-adapters/http`: `reqwest` + SSE streaming adapter with idempotency headers & remote cancel
- `crates/agent-adapters/rig`: `rig-core` completion/streaming adapter
- `crates/agent-registry`: `RwLock` registry and `CapabilityFilter` discovery
- `crates/event-bus`: `broadcast` fan-out and `mpsc` bridge
- `crates/agent-runtime`: runtime facade wiring registry, supervisor, and event bus

## Conventions
- Keep edits scoped to your assigned crate; do not modify root `Cargo.toml` during parallel waves.
- Follow strict TDD: failing test -> minimal implementation -> passing test -> commit.
- Commit format: `type(scope): short description` (no trailers). Never push without explicit user instruction.
- No code comments unless explaining a non-obvious WHY.
