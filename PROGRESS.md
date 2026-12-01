# Progress

## Current state
Phase 0 bootstrap in progress: Rust 1.100.1 installed locally, toolchain DI runner (`rustup` default / `docker`), stateless `./init.sh`, and Option B Phase 1 workspace scaffolded.

## In flight
- Phase 0 Step 0.3: Phase 1 spec & dual planning review (inner + outside subagents).
- Phase 1: Agent Execution Kernel implementation across 8 crates.

## Standing decisions
- **Architecture:** Option B (Tokio + Apalis + Rig + custom Agent Adapters + ACP/A2A/MCP + PostgreSQL + Axum).
- **Initial scope:** Complete Phase 1 (Agent Execution Kernel) with `MockAgentAdapter`, `SubprocessAdapter`, `HttpAdapter`, and `RigAdapter` before speccing Phase 2.
- **Subagent policy:** Use both inner (`agy`) and outside (`claude-kiro` / `codex-kiro`) subagents for planning review and branch code review; maintain concurrency <= 3.
- **Toolchain DI:** `scripts/cargo-run.sh` injects `scripts/runners/rustup.sh` (default) or `scripts/runners/docker.sh`, driven by `rust-toolchain.toml` and invoked by stateless `./init.sh`.
- **Runtime DI:** `SubprocessAdapter` accepts `Arc<dyn CommandRunner>` (`LocalCommandRunner` default).
