# Agent Native

A Rust-based **Agent Execution Kernel, Durable Workflow Engine, Governance Layer, and Distributed Control Plane** for orchestrating multiple AI coding/review CLIs, HTTP/SSE endpoints, and remote A2A agents on real repositories.

---

## 1. Mental Model: Interactive CLI vs. `agent-native` Orchestrator

`agent-native` does **not** replace `claude`, `codex`, `agy`, or your test suite—it wraps them as registered workers behind a deterministic Rust runtime:

| Mode | Who drives the loop? | Best fit |
|---|---|---|
| **Interactive single-agent CLI** (`claude` / `codex` / `agy` inside a repo) | You manually prompt, review, switch windows, and track state | Exploratory design, clarifying requirements, defining a Definition of Done (DoD) |
| **`agent-native` Orchestrator** (`agent-native-server` + `agent-native-cli` + optional `agent-native-worker`) | Deterministic DAG / bounded `GoalRunner` engine manages context, retries, parallelism, checkpoints, auth, and cancellation | Repeatable multi-agent pipelines (Plan → Review → Implement → Parallel Test + Security Review), unattended/CI runs, crash-resumable workflows |

You can operate `agent-native` in **three ways**:
1. **Chat-driven:** Discuss the task and DoD with your AI assistant and have it generate `workflow.json` / `task.json` and run `agent-native-cli`.
2. **Direct Terminal CLI:** Run `agent-native-cli` directly with reusable templates in [`examples/repo-crud/`](examples/repo-crud/).
3. **API / CI Automation:** Call `agent-native-server` HTTP/SSE endpoints from CI pipelines, cron jobs, or webhooks.

---

## 2. Architecture

### Five-Phase System Components

```mermaid
flowchart TD
    subgraph Clients["Control-Plane Clients (Phase 5)"]
        CLI["agent-native-cli"]
        UI["Embedded /dashboard (CSP + SSE)"]
        HTTP["External HTTP / CI Clients"]
    end

    subgraph Server["agent-native-server (Axum HTTP/SSE)"]
        Auth["SHA-256 Constant-Time Bearer Auth"]
        API["/healthz /readyz /metrics /api/v1/*"]
    end

    subgraph Core["Planning & Governance (Phases 3 & 4)"]
        Planner["workflow-planner & workflow-evaluator\n(GoalRunner, AgentMatcher, CriteriaEvaluator)"]
        Gov["policy-engine & tool-gateway\n(PolicyEngine, ApprovalGate, BudgetTracker, AuditSink, DockerCommandRunner)"]
    end

    subgraph Engine["Workflow Engine & Persistence (Phase 2)"]
        Exec["workflow-engine (WorkflowExecutor, ContextManager)"]
        Store["state-store (InMemoryStateStore / PostgresStateStore)"]
        Queue["apalis / apalis-postgres Queue"]
        Worker["agent-native-worker\n(PollSemaphore, DrainAndRelease, StaleRunSweeper)"]
    end

    subgraph Kernel["Agent Execution Kernel (Phase 1 & 5 A2A)"]
        Runtime["agent-runtime (AgentRegistry, AgentSupervisor, EventBus)"]
        Sub["subprocess\n(Local / CLI wrappers)"]
        HttpA["http\n(HTTP/SSE)"]
        RigA["rig\n(LLM providers)"]
        A2a["a2a\n(A2A v0.1 + SSRF DNS pin)"]
    end

    CLI --> Auth
    UI --> Auth
    HTTP --> Auth
    Auth --> API
    API --> Planner
    API --> Gov
    API --> Exec
    API --> Queue
    Queue --> Worker
    Worker --> Exec
    Exec --> Store
    Exec --> Runtime
    Planner --> Exec
    Runtime --> Sub
    Runtime --> HttpA
    Runtime --> RigA
    Runtime --> A2a
```

### Deployment Modes & Workflow Execution Sequence

```mermaid
sequenceDiagram
    autonumber
    actor Operator as Operator / CLI
    participant Server as agent-native-server
    participant Store as StateStore / Queue
    participant Worker as Direct Task or agent-native-worker
    participant Agents as Registered Agents (planner / coder / tester / reviewer)

    Operator->>Server: POST /api/v1/workflows (graph + initial_context)
    Server->>Store: prepare_pending_run() -> Pending checkpoint
    Server-->>Operator: 202 Accepted { run_id, status: "pending" }
    Worker->>Store: acquire_run_lease(run_id, worker_id, ttl)
    loop Topological DAG execution
        Worker->>Agents: execute(rendered prompt + context)
        Agents-->>Server: AgentEvent::OutputChunk -> EventBus SSE (/api/v1/events/stream)
        Worker->>Store: save_context_snapshot & upsert_node_execution
    end
    Worker->>Store: update_run_status(Completed) & release_run_lease
    Operator->>Server: GET /api/v1/workflows/{run_id}
    Server-->>Operator: 200 OK { status: "completed", ... }
```

---

## 3. Prerequisites & Verification

All Cargo commands run through `./scripts/cargo-run.sh`, which switches between host `rustup` (default) and Docker (`CARGO_RUNNER=docker`) via `rust-toolchain.toml`.

```bash
# Run full workspace checks (doctor, DI runner tests, fmt, clippy, all 19 crates)
./init.sh

# Optional: switch toolchain runner to Docker
CARGO_RUNNER=docker ./scripts/cargo-run.sh doctor
```

---

## 4. Step-by-Step Quickstart

### Mode A: Single-Process Local Quickstart (In-Memory)

Use the included [`examples/repo-crud/`](examples/repo-crud/) pipeline (`plan` → `implement` → parallel `verify` + `review`).

1. **Build the server and CLI binaries:**
   ```bash
   ./scripts/cargo-run.sh build -p agent-native-server -p agent-native-cli
   ```

2. **Point `TARGET_REPO` at your repository and configure your agent CLI wrappers** (if your `claude`/`codex` commands use custom aliases, set `CLAUDE_CMD`, `CODEX_CMD`, or `TEST_CMD`; see [`docs/use-cases.md`](docs/use-cases.md)):
   ```bash
   export TARGET_REPO=/path/to/your/target-repo
   export AGENT_NATIVE_SERVER="http://127.0.0.1:8080"
   export AGENT_NATIVE_TOKEN="change-me-dev-token"
   ```

3. **Start `agent-native-server` with `agents.json`:**
   ```bash
   ./target/debug/agent-native-server \
     --bind 127.0.0.1:8080 \
     --api-token "$AGENT_NATIVE_TOKEN" \
     --agents-config ./examples/repo-crud/agents.json
   ```

4. **In a second terminal, inspect health and registered agents:**
   ```bash
   export AGENT_NATIVE_SERVER="http://127.0.0.1:8080"
   export AGENT_NATIVE_TOKEN="change-me-dev-token"

   ./target/debug/agent-native-cli health
   ./target/debug/agent-native-cli ready
   ./target/debug/agent-native-cli agents list
   ```

5. **Stream live events (optional third terminal) or open the embedded dashboard:**
   - Browser dashboard: `http://127.0.0.1:8080/dashboard` (enter `AGENT_NATIVE_TOKEN` in the top-right input and click **Connect**).
   - Terminal SSE stream:
     ```bash
     ./target/debug/agent-native-cli events
     ```

6. **Submit the CRUD workflow and wait for completion:**
   ```bash
   ./target/debug/agent-native-cli --timeout-secs 600 workflow run \
     --file ./examples/repo-crud/crud-workflow.json \
     --context ./examples/repo-crud/task.json \
     --wait
   ```

7. **Inspect run status, budget, audit log, and Prometheus metrics:**
   ```bash
   ./target/debug/agent-native-cli workflow status <run_id>
   ./target/debug/agent-native-cli budget
   ./target/debug/agent-native-cli audit --limit 20
   curl -s http://127.0.0.1:8080/metrics | grep '^agent_native_'
   ```

---

### Mode B: Durable Distributed Mode (PostgreSQL + `agent-native-worker`)

For durable checkpoints, multi-worker concurrency backpressure, stale-run recovery, and graceful `drain-and-release` rolling restarts:

1. **Start PostgreSQL 16 (bounded to 512 MB):**
   ```bash
   docker compose up -d --wait postgres
   export DATABASE_URL="postgres://agent_native:agent_native@127.0.0.1:54329/agent_native"
   ```

2. **Start the control-plane server in queue mode (runs SQLx + Apalis migrations):**
   ```bash
   ./scripts/cargo-run.sh build -p agent-native-server -p agent-native-worker -p agent-native-cli

   ./target/debug/agent-native-server \
     --bind 127.0.0.1:8080 \
     --database-url "$DATABASE_URL" \
     --migrate \
     --queue-name agent_native_workflows \
     --api-token "$AGENT_NATIVE_TOKEN" \
     --agents-config ./examples/repo-crud/agents.json
   ```

3. **Start one or more worker daemons:**
   ```bash
   ./target/debug/agent-native-worker \
     --database-url "$DATABASE_URL" \
     --queue-name agent_native_workflows \
     --concurrency 4 \
     --shutdown-mode drain-and-release \
     --drain-timeout-secs 30 \
     --sweep-interval-secs 15 \
     --stale-after-secs 60 \
     --agents-config ./examples/repo-crud/agents.json
   ```

4. **Submit workflows via `agent-native-cli` as in Mode A.** When finished:
   ```bash
   docker compose down
   ```

To run the live PostgreSQL integration tests:
```bash
docker compose up -d --wait postgres
DATABASE_URL=postgres://agent_native:agent_native@127.0.0.1:54329/agent_native \
  ./scripts/cargo-run.sh test -p state-store -p workflow-engine -p agent-native-worker
docker compose down
```

---

## 5. Command Reference

Global CLI flags for `agent-native-cli`:
- `--server <URL>` (env `AGENT_NATIVE_SERVER`, default `http://127.0.0.1:8080`)
- `--token <TOKEN>` (env `AGENT_NATIVE_TOKEN`)
- `-o, --output <table|json>` (default `table`)
- `--timeout-secs <SECONDS>` (default `30`, applied to unary calls and `--wait` polling)

| CLI Command | HTTP Endpoint | Purpose |
|---|---|---|
| `agent-native-cli health` | `GET /healthz` | Server liveness probe |
| `agent-native-cli ready` | `GET /readyz` | Server & store readiness probe |
| `agent-native-cli agents list` | `GET /api/v1/agents` | List registered agents & capabilities |
| `agent-native-cli agents register-a2a --id <id> --name <name> --url <url> [--tag <tag>]` | `POST /api/v1/agents/a2a` | Discover (`/.well-known/agent.json`) & register remote A2A agent |
| `agent-native-cli agents remove <agent_id>` | `DELETE /api/v1/agents/{agent_id}` | Unregister an agent |
| `agent-native-cli workflow run --file <graph.json> [--context <ctx.json>] [--wait] [--poll-interval-ms <ms>]` | `POST /api/v1/workflows` | Submit workflow DAG (`--wait` polls status until terminal) |
| `agent-native-cli workflow status <run_id>` | `GET /api/v1/workflows/{run_id}` | Inspect workflow run state & metadata |
| `agent-native-cli workflow record <run_id> [--out <file>]` | `GET /api/v1/workflows/{run_id}/record` | Export full workflow run record (prompts, nodes, context; requires server API token) |
| `agent-native-cli workflow cancel <run_id>` | `POST /api/v1/workflows/{run_id}/cancel` | Cancel an active or unleased pending workflow run |
| `agent-native-cli goal run --file <goal.json> [--context <ctx.json>]` | `POST /api/v1/goals` | Execute `GoalRunner` plan-execute-replan loop (requires server `--planner-agent`) |
| `agent-native-cli approvals list` | `GET /api/v1/approvals` | List pending interactive approvals |
| `agent-native-cli approvals approve <id> --approver <name> [--comment <text>]` | `POST /api/v1/approvals/{id}/decision` | Approve a gated action |
| `agent-native-cli approvals reject <id> --approver <name> --reason <text>` | `POST /api/v1/approvals/{id}/decision` | Reject a gated action |
| `agent-native-cli budget [--agent-id <id>]` | `GET /api/v1/budget` | Query global or per-agent token/cost budget usage |
| `agent-native-cli audit [--limit <n>]` | `GET /api/v1/audit` | Fetch recent audit events in chronological order |
| `agent-native-cli events [--limit <n>]` | `GET /api/v1/events/stream` | Stream live `AgentEvent` SSE frames (`Ctrl-C` or `--limit` stops) |

<details>
<summary>Server & Worker Binary Flags</summary>

**`agent-native-server`:**
- `--bind <SOCKET_ADDR>` (default `127.0.0.1:8080`)
- `--queue-name <NAME>` (default `agent_native_workflows`)
- `--api-token <TOKEN>` (env `AGENT_NATIVE_TOKEN`)
- `--protect-metrics` (require Bearer token on `/metrics`)
- `--database-url <URL>` (env `DATABASE_URL`; omit for in-memory single-process mode)
- `--migrate` (run SQLx + Apalis migrations on startup when `--database-url` is set)
- `--agents-config <PATH>` (JSON roster file)
- `--planner-agent <AGENT_ID>` (env `AGENT_NATIVE_PLANNER_AGENT`; enables `/api/v1/goals`)

**`agent-native-worker`:**
- `--database-url <URL>` (env `DATABASE_URL`, required)
- `--queue-name <NAME>` (default `agent_native_workflows`)
- `--worker-id <ID>` (default generated UUID/host ID)
- `--concurrency <N>` (default `4`)
- `--shutdown-mode <drain-and-release|cancel-in-flight>` (default `drain-and-release`)
- `--drain-timeout-secs <SECONDS>` (default `30`)
- `--sweep-interval-secs <SECONDS>` (default `15`)
- `--stale-after-secs <SECONDS>` (default `60`)
- `--migrate` (run migrations on startup)
- `--agents-config <PATH>` (JSON roster file)

</details>

---

## 6. Workspace Layout

| Phase | Crates / Apps | Spec |
|---|---|---|
| **1 — Execution Kernel** | `agent-core`, `agent-supervisor`, `agent-registry`, `agent-event-bus`, `agent-runtime`, `agent-adapters/{subprocess,http,rig}` | [AGENTS.md](AGENTS.md) |
| **2 — Workflow Engine** | `state-store`, `context-manager`, `workflow-engine` | [phase-2-workflow-engine.md](docs/specs/phase-2-workflow-engine.md) |
| **3 — Planning** | `workflow-evaluator`, `workflow-planner` | [phase-3-agent-native-planning.md](docs/specs/phase-3-agent-native-planning.md) |
| **4 — Governance & Sandbox** | `policy-engine`, `tool-gateway` (`DockerCommandRunner`) | [phase-4-governance-sandbox.md](docs/specs/phase-4-governance-sandbox.md) |
| **5 — Agent Platform** | `agent-adapters/a2a`, `apps/worker`, `apps/server`, `apps/cli` | [phase-5-agent-platform.md](docs/specs/phase-5-agent-platform.md) |

---

## 7. Current Scope & Practical Notes

- **Governance & sandbox in binaries vs. Rust SDK:** `agent-native-server` wires `/api/v1/approvals`, `/api/v1/budget`, and `/api/v1/audit`, while `register_configured_agents` loads raw `subprocess`/`http`/`a2a` adapters from `agents.json`. Wrapping adapters in `GovernedAgentAdapter` with custom `PolicyEngine` rules or `DockerCommandRunner` is currently configured via Rust library code (`PolicyConfig`, `ToolGateway`, `DockerCommandRunner`).
- **Target repo scoping:** `SubprocessAgentDefinition` accepts `program`, `args`, `env`, `pass_prompt_via_stdin`, and `tags` (not a per-node `cwd` field yet), so wrapper scripts like [`examples/repo-crud/scripts/`](examples/repo-crud/scripts/) `cd` into `$TARGET_REPO`.
- **Goal evaluator default:** `--planner-agent` pairs with `CriteriaEvaluator([RequireAllNodesCompleted])`; custom `AgentGoalEvaluator` / `CompositeEvaluator` setups can be embedded in Rust via `ServerState::with_goal_runner`.
- **Workflow status output:** `GET /api/v1/workflows/{run_id}` returns `WorkflowRunRecord` summary status; individual node execution results are stored in `StateStore` (`load_checkpoint`) and streamed live via `/api/v1/events/stream`.

- **Integration with `h2-workflow` & Langfuse:** Generate `agents.json` from h2-workflow's `catalog.json` (`~/Project/h2-workflow`, else the Pi-installed clone under `~/.pi/agent/git/`; `--catalog` or `H2_WORKFLOW_CATALOG` overrides) via `scripts/generate-agents-config.py --backend kiro|agy|direct`, and export recorded bundles (`record-run.sh` / `workflow record`) into local Langfuse via `scripts/eval/export-langfuse.py <bundle> --push` (idempotent `uuid5` IDs, secret redaction, `catalog.json` pricing fallback, and efficiency/quality scores).

See [`docs/use-cases.md`](docs/use-cases.md) for detailed walkthroughs covering existing-repo CRUD, greenfield `GoalRunner` loops, remote A2A agents, Rust embedding, and [`h2-workflow` + Langfuse integration](docs/use-cases.md#7-integrating-with-h2-workflow--langfuse).
