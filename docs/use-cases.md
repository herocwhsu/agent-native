# Use Cases & Practical Walkthroughs

This guide complements [`README.md`](../README.md) with concrete workflows using the templates in [`examples/repo-crud/`](../examples/repo-crud/).

---

## 1. Existing vs. New Repo CRUD Pipeline (`workflow run`)

Use a fixed DAG when your team wants a repeatable sequence: **Plan → Implement → Parallel (Unit Test + Code Review)**.

```mermaid
flowchart LR
    T["task.json + crud-workflow.json"] --> P["plan\n(planner: read repo & design)"]
    P --> I["implement\n(coder: edit code & tests)"]
    I --> V["verify\n(tester: deterministic unittest/cargo/npm)"]
    I --> R["review\n(reviewer: read-only diff review)"]
```

### Step-by-Step Commands

1. **Prepare a target repository** (existing repo or a fresh `git init` directory):
   ```bash
   export TARGET_REPO=/path/to/your/target-repo
   ```
   > **Tip for custom shell aliases:** If you invoke Claude Code or Codex through wrapper commands (such as `claude-kiro` or `codex-kiro` defined in your shell), set `CLAUDE_CMD`, `CODEX_CMD`, or `TEST_CMD` before starting `agent-native-server`.

2. **Build binaries & start the server:**
   ```bash
   ./scripts/cargo-run.sh build -p agent-native-server -p agent-native-cli

   export AGENT_NATIVE_SERVER="http://127.0.0.1:8080"
   export AGENT_NATIVE_TOKEN="change-me-dev-token"

   ./target/debug/agent-native-server \
     --bind 127.0.0.1:8080 \
     --api-token "$AGENT_NATIVE_TOKEN" \
     --agents-config ./examples/repo-crud/agents.json
   ```

3. **Verify the roster in another terminal:**
   ```bash
   export AGENT_NATIVE_SERVER="http://127.0.0.1:8080"
   export AGENT_NATIVE_TOKEN="change-me-dev-token"

   ./target/debug/agent-native-cli agents list
   ```

4. **Run the pipeline and wait for completion:**
   ```bash
   ./target/debug/agent-native-cli --timeout-secs 600 workflow run \
     --file ./examples/repo-crud/crud-workflow.json \
     --context ./examples/repo-crud/task.json \
     --wait
   ```

5. **Inspect the generated changes in `$TARGET_REPO`:**
   ```bash
   git -C "$TARGET_REPO" status -s
   git -C "$TARGET_REPO" diff
   ```

To adapt this template for a **new repo**, keep the exact same workflow JSON and update `task.json` (`"task"` and `"dod"`) plus `TEST_CMD` (for example `TEST_CMD="cargo test"` or `TEST_CMD="npm test"`).

---

## 2. Dynamic Plan–Execute–Replan Loop (`goal run`)

Use `goal run` when you want `GoalRunner` to choose capable agents dynamically by tags, generate a DAG, evaluate completion, and replan if a step fails (up to `constraints.max_iterations`).

1. **Start the server with `--planner-agent` enabled:**
   ```bash
   ./target/debug/agent-native-server \
     --bind 127.0.0.1:8080 \
     --api-token "$AGENT_NATIVE_TOKEN" \
     --agents-config ./examples/repo-crud/agents.json \
     --planner-agent planner
   ```

2. **Submit [`examples/repo-crud/goal.json`](../examples/repo-crud/goal.json):**
   ```bash
   ./target/debug/agent-native-cli --timeout-secs 600 goal run \
     --file ./examples/repo-crud/goal.json \
     --context ./examples/repo-crud/task.json \
     -o json
   ```

---

## 3. Remote A2A Agents, Live SSE & Operations

### Dynamically Register and Remove an A2A Agent
```bash
# Discovers /.well-known/agent.json and enforces SSRF policy before registering
./target/debug/agent-native-cli agents register-a2a \
  --id remote-reviewer \
  --name "Remote A2A Reviewer" \
  --url https://agent.example.com \
  --tag review --tag a2a

./target/debug/agent-native-cli agents list
./target/debug/agent-native-cli agents remove remote-reviewer
```

### Live Event Streaming & Run Cancellation
```bash
# Terminal 1: stream live AgentEvent SSE frames (stop with Ctrl-C or --limit 25)
./target/debug/agent-native-cli events --limit 25

# Terminal 2: submit async (without --wait), check status, or cancel cleanly
RUN_ID=$(./target/debug/agent-native-cli -o json workflow run \
  --file ./examples/repo-crud/crud-workflow.json \
  --context ./examples/repo-crud/task.json | jq -r '.run_id')

./target/debug/agent-native-cli workflow status "$RUN_ID"
./target/debug/agent-native-cli workflow cancel "$RUN_ID"
```

### Interactive Approvals, Budget & Audit
When a `GovernedAgentAdapter` is wired with `InteractiveApprovalGate`:
```bash
./target/debug/agent-native-cli approvals list
./target/debug/agent-native-cli approvals approve <request_id> --approver "alice" --comment "LGTM"
./target/debug/agent-native-cli approvals reject <request_id> --approver "alice" --reason "Missing tests"
./target/debug/agent-native-cli budget
./target/debug/agent-native-cli audit --limit 50
```

---

## 4. Embedding as a Rust Library (Governance + Docker Sandbox)

When embedding `agent-native` in your own Rust service to enforce policies, budgets, interactive approvals, or Docker sandboxing:

```rust
use std::sync::Arc;
use agent_adapter_subprocess::{SubprocessAdapter, SubprocessConfig};
use agent_runtime::AgentRuntime;
use policy_engine::{
    BudgetConfig, BudgetTracker, GovernanceConfig, GovernedAgentAdapter,
    InMemoryAuditSink, InteractiveApprovalGate, PolicyConfig, PolicyEngine,
};

let raw_adapter = Arc::new(SubprocessAdapter::new(SubprocessConfig::new("coder", "./scripts/code.sh")));
let policy = Arc::new(PolicyEngine::new(PolicyConfig::default())?);
let gate = Arc::new(InteractiveApprovalGate::default());
let budget = Arc::new(BudgetTracker::new(BudgetConfig::default()));
let audit = Arc::new(InMemoryAuditSink::try_new(1024)?);

let governed = Arc::new(GovernedAgentAdapter::new(
    raw_adapter,
    policy,
    gate,
    budget,
    audit,
    GovernanceConfig::default(),
));

let runtime = AgentRuntime::default();
runtime.register_adapter(governed)?;
```

For tool execution inside isolated containers, pair `ToolGateway` with `DockerCommandRunner` (`crates/tool-gateway`) using `--network none`, `--read-only`, and canonicalized mount validation.

---

## 5. Recording a run for evaluation

Use [`scripts/eval/record-run.sh`](../scripts/eval/record-run.sh) to capture a self-contained evaluation bundle for a single workflow run.

1. **Start the server with `--no-fail-fast` and an API token** (so downstream nodes like `review` still run if `verify` fails, and `/api/v1/workflows/{id}/record` is enabled):
   ```bash
   export AGENT_NATIVE_SERVER="http://127.0.0.1:8080"
   export AGENT_NATIVE_TOKEN="change-me-dev-token"
   export TARGET_REPO=/path/to/your/target-repo

   ./target/debug/agent-native-server \
     --bind 127.0.0.1:8080 \
     --api-token "$AGENT_NATIVE_TOKEN" \
     --no-fail-fast \
     --agents-config ./examples/repo-crud/agents.claude-only.json
   ```

2. **Record a run into a fresh bundle directory outside `$TARGET_REPO`:**
   ```bash
   ./scripts/eval/record-run.sh \
     --bundle-dir /tmp/eval-bundles/run-01 \
     --target-repo "$TARGET_REPO" \
     --workflow ./examples/repo-crud/crud-workflow.json \
     --context ./examples/repo-crud/task-unittest.json \
     --roster ./examples/repo-crud/agents.claude-only.json \
     --wrapper-dir ./examples/repo-crud/scripts \
     --label "repo-crud-unittest" \
     --timeout-secs 1800
   ```
   `--timeout-secs` (default 1200) bounds how long the CLI waits for the run to finish. The repo diff covers files git lists (tracked plus untracked, not `.gitignore`d) and is built from plain copies, so the target repo's git config is never executed.

3. **Bundle contents:**
   - `manifest.json`: schema version, label, start/end epochs, CLI exit code, `run_id`, `agent-native` git SHA, SHA-256 hashes of the roster and wrapper scripts, binary versions, and target repo `HEAD` SHA.
   - `record.json`: full run record from `agent-native-cli workflow record` (per-node rendered prompts, outputs, usage/cost metadata, tool calls, attempt history, and context snapshot).
   - `run-result.json`: stdout from `workflow run --wait -o json`.
   - `context.json`: copy of the input `--context` file.
   - `repo_before.txt`, `repo_after.diff`, `repo_status.txt`: target repo `HEAD` and status before the run, full tracked + untracked diff after (without mutating the repo's real index), and final `git status --porcelain`.
   - `events.sse`: best-effort, lossy SSE stream capture (omit with `--no-events`).

> **Security note:** Bundles contain rendered prompts, agent outputs, tool calls, context inputs, and repository diffs verbatim, which may include secrets or tokens. Keep bundle directories private (`0700`/`0600`) and always outside `$TARGET_REPO`.

## 6. Mixed agents, per-agent usage and host scan

Each roster entry in `agents.json` picks its own parser with `"output_format"`: `claude_stream_json` for `claude`, `agy_json` for `agy`, or omit it for plain text. Set `"fail_on_permission_denial": true` to fail a node whose agent was denied a tool (otherwise the denial is only flagged in the node metadata as `permission_denied_count`). Give each entry its own model with the `env` map (`"env": {"MODEL": "gemini-4-neon-high"}`); the wrappers validate it and pass `--model`.

Wrappers in `examples/repo-crud/scripts`: `plan.sh`, `code.sh`, `review-claude.sh` (claude), `review.sh` (codex), `agy-plan.sh`, `agy-review.sh`, `agy-code.sh` (agy), and `claude-kiro-*.sh`, `codex-kiro-review.sh` for a gateway host. Only the kiro wrappers pass the gateway variables (`ANTHROPIC_BASE_URL`/`ANTHROPIC_API_KEY`/`ANTHROPIC_AUTH_TOKEN`, or `OPENAI_BASE_URL`/`OPENAI_API_KEY`) from the worker's environment; every other wrapper strips them. Agy roles use per-session allow rules instead of skipping permissions.

Check what a host can run, then record it with a run:

```bash
./scripts/eval/scan-host.sh --host-label lab-1 --out /tmp/caps.json          # add --probe for one tiny live call per agent
./scripts/eval/record-run.sh ... --capabilities /tmp/caps.json --host-label lab-1
```

The scan reports binary, login, version, usage format, agy models and quota, and for kiro agents whether the gateway answers and the variable names are set (never values). `record-run.sh` exits 4 if a gateway key value appears anywhere in the bundle.

---

## 7. Integrating with `pi-workflow` & Langfuse

Use `pi-workflow` as the single source of truth for models, pricing, and observability while `agent-native` executes durable multi-agent DAGs (`Pi → agent-native → worker CLIs`).

```mermaid
flowchart LR
  Pi[Pi session] -->|heavy or unattended pipeline| AN[agent-native server]
  CAT[(pi-workflow catalog.json<br/>outsideAgents: runner:family)] -->|generate-agents-config.py| AJ[agents.json roster]
  AJ --> AN
  AN -->|worker CLIs| GW[claude / codex via kiro-gateway :7788]
  AN -->|worker CLIs| AG[agy]
  AN -->|worker CLIs| DR[claude / codex direct login]
  AN -->|record-run.sh bundle| EX[export-langfuse.py<br/>tag harness:agent-native]
  EX -->|OTLP v4 when LANGFUSE_API_MODE=otel,<br/>else ingestion| LF[(Langfuse)]
```

1. **Generate `agents.json` from `pi-workflow/catalog.json`:**
   ```bash
   python3 ./scripts/generate-agents-config.py \
     --backend kiro \
     --out /tmp/agents-kiro.json
   # Backends: kiro (kiro-gw:claude + kiro-gw:gpt), agy (agy:gemini), or direct (direct:claude + direct:gpt)
   ```

2. **Boot `agent-native-server` with `kiro-gateway` env vars & run a recorded pipeline:**
   ```bash
   PROXY_KEY="$(security find-generic-password -s "agent-skills-setup:kiro-gateway" -a "proxy-key" -w)"
   export ANTHROPIC_BASE_URL="http://localhost:7788"
   export ANTHROPIC_API_KEY="$PROXY_KEY"
   export OPENAI_BASE_URL="http://localhost:7788/v1"
   export OPENAI_API_KEY="$PROXY_KEY"
   export TARGET_REPO=/path/to/your/target-repo

   export AGENT_NATIVE_SERVER="http://127.0.0.1:8080"
   export AGENT_NATIVE_TOKEN="change-me-dev-token"

   ./target/debug/agent-native-server \
     --bind 127.0.0.1:8080 \
     --api-token "$AGENT_NATIVE_TOKEN" \
     --no-fail-fast \
     --agents-config /tmp/agents-kiro.json
   ```
   `examples/repo-crud/task.json` specifies `"verify_cmd"`, which flows into `plan`, `implement`, and `verify` (`scripts/test.sh` executes single-line `verify_cmd` from stdin when `TEST_CMD` is unset), and `verify` feeds `test_result` into `review`:
   ```bash
   ./scripts/eval/record-run.sh \
     --bundle-dir /tmp/eval-bundles/run-kiro \
     --target-repo "$TARGET_REPO" \
     --workflow ./examples/repo-crud/crud-workflow.json \
     --context ./examples/repo-crud/task.json \
     --roster /tmp/agents-kiro.json \
     --label "repo-crud-kiro" \
     --host-label "local-mac"
   ```

3. **Export the recorded bundle to Langfuse (idempotent, redacted, `catalog.json` pricing fallback):**
   ```bash
   # Preview summary & scores without network calls
   python3 ./scripts/eval/export-langfuse.py /tmp/eval-bundles/run-kiro

   # Push to local Langfuse (reads ~/.pi/agent/langfuse.env)
   python3 ./scripts/eval/export-langfuse.py /tmp/eval-bundles/run-kiro --push
   ```
   Emits `agent-native:<workflow>` traces, per-node generations/spans, and deterministic scores (`workflow_success`, `node_success_rate`, `verify_passed`, `cache_hit_rate`). Re-running `--push` on the same bundle is idempotent via `uuid5` event IDs.
