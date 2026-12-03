# Phase 6: Run Recording Specification

**Status:** Revised after dual planning review (inner correctness + inner security/permissions). The outside reviewer was unavailable: `agy` failed with `--effort is not supported for model "gemini-3.8-flash-high"` (agent-skills-setup config issue, not worked around).
**Branch:** `feat/phase-6-run-recording`
**Depends on:** Phases 1–5. `agent-core` trait signatures stay frozen. Additive fields on `CommandOutput`, `NodeExecutionRecord` and `SubprocessConfig` are the only public type changes.

## 1. Objective

Make every workflow run produce one complete, self-contained, machine-readable **run record** so runs can be evaluated now and re-evaluated later on topics not yet chosen. The record is raw data; scoring lives outside the platform.

Gaps found by a real `repo-crud` run on 2026-12-02 (run `2971f693`) and confirmed in code:

| Gap | Evidence |
|---|---|
| `GET /workflows/{id}` returns graph + status only; node records exist but are not exposed | `routes.rs::get_workflow` calls `get_run` only |
| The rendered prompt each node received is not stored | `NodeExecutionRecord` has no prompt field |
| Retried attempts overwrite each other | `node_executions` PK is `(run_id, node_id)`; `upsert_node_execution` overwrites; each retry writes a fresh `Running` record with `output: None` (`executor.rs:489-500`) |
| `SubprocessAdapter` returns `usage: None`, empty `tool_calls`/`metadata` | `adapter.rs` response construction |
| Wrapper scripts print plain text, discarding tokens, cost, session id, tool calls | `examples/repo-crud/scripts/*.sh` |
| `fail_fast: true` is hard-coded for the server, so a failed `verify` skips `review` | `main.rs:100` uses `WorkflowExecutorConfig::default()` |

Non-goals (deferred, §7): event timeline timestamps/node tagging, `GoalRunner` iteration recording, governance wiring for configured subprocess agents, OTel/Langfuse export, scoring code, prompt redaction.

## 2. Evaluation topics the record must support

| # | Topic | Fields that supply it |
|---|---|---|
| 1 | Task success (DoD by deterministic checks) | node outputs, run status, harness repo-after diff + test result |
| 2 | Plan quality (plan vs built) | `plan` output, `implement` output, repo diff |
| 3 | Handoff fidelity | `context_snapshot`, per-node `rendered_prompt` vs upstream outputs |
| 4 | Cost / tokens per node | `usage`, `metadata.cost_usd`, cache-token metadata, `attempt_history` (agent-reported, see §3.3) |
| 5 | Latency | `started_at`/`finished_at` (platform-measured), `metadata.duration_ms`/`duration_api_ms` (agent-reported) |
| 6 | Reliability | `attempt`, `attempt_history`, `error`, node `status`, skipped nodes |
| 7 | Review effectiveness | `review` output vs planted-defect set (harness-side) |

Known gaps, stated rather than hidden: a node that crashed mid-attempt is recorded in `attempt_history` as an interrupted attempt when it is retried on resume; a failed attempt that returned only an agent error carries no partial output or usage (`error` text only, stderr is inside the exit-code string); render failures and pre-attempt cancellation write no prompt; a running node has prompt and `started_at` but no output until it finishes.

## 3. Contracts

### 3.1 `crates/state-store`: rendered prompt and attempt history (data model change)

- `NodeExecutionRecord` gains, both `#[serde(default)]`:
  - `rendered_prompt: Option<String>`: the prompt sent for the node, capped at `max_rendered_prompt_bytes` (default 1 MiB, char-boundary truncation, suffix `…[truncated N bytes]`). Context caps (1 MiB/entry, 16 MiB total) do not bound a rendered prompt, so this cap is new.
  - `attempt_history: Vec<AttemptSummary>`: earlier attempts of the same node, appended on every retry: `{attempt, execution_id, status, error, started_at, finished_at, usage: Option<TokenUsage>, metadata: BTreeMap}`. The current attempt stays in the top-level fields. Max 16 entries kept (oldest dropped, with `attempt_history_dropped: u32` count in the record).
- Migration `0002_node_attempts.sql`: `ALTER TABLE node_executions ADD COLUMN IF NOT EXISTS rendered_prompt TEXT, ADD COLUMN IF NOT EXISTS attempt_history_json JSONB NOT NULL DEFAULT '[]', ADD COLUMN IF NOT EXISTS attempt_history_dropped INTEGER NOT NULL DEFAULT 0`. Old rows read as `None` / empty.
- `PostgresStateStore` must carry both columns in every path: `create_run` insert, upsert `INSERT` **and** `DO UPDATE SET`, `list_node_executions`, `load_checkpoint`, `list_orphaned_running_nodes`, and `row_to_node`. A missing `SET` clause would drop data silently on Postgres while in-memory passes, so the Postgres test must round-trip through the upsert. If `crates/state-store` has no `build.rs`, add `rerun-if-changed=migrations` so a new migration file triggers a rebuild.
- `InMemoryStateStore` round-trips both fields. Every `NodeExecutionRecord` struct literal (executor, stores, tests) is updated.

### 3.2 `crates/workflow-engine`: record prompt, attempts, kept responses

- The attempt loop (in the node worker) holds a local `Vec<AttemptSummary>`, seeded from the previous record's `attempt_history` on crash-resume, and writes it on every `upsert_node_execution` it makes. When an attempt fails and is retried, a summary is pushed before the next `Running` write.
- `rendered_prompt` is set on the worker's `Running` record **and threaded into the coordinator's terminal-record construction**, which builds from the pre-run `Pending` record (`executor.rs` ~1251 merge failure, ~1315 completed, ~1384 failed/cancelled; the prompt is already in scope near 1078/1162). Otherwise the terminal upsert overwrites it with `None`.
- On context-merge failure the record keeps `output: Some(resp)` so usage/cost of an agent that did respond is not lost.
- Not recorded (documented gap): render failure (~1618) and the pre-attempt `run_token.is_cancelled()` return (~476).
- `WorkflowExecutorConfig.fail_fast` is exposed by the server as `--no-fail-fast` (env `AGENT_NATIVE_NO_FAIL_FAST`), default unchanged (`true`).

### 3.3 `crates/agent-adapters/subprocess`: parse Claude stream-json (opt-in)

- `CommandOutput` gains `stdout_truncated: bool` and `stdout_tail: String` (last 256 KiB of stdout, always kept). `append_capped` keeps the head, so without a tail the final `result` line is the first thing lost when stdout exceeds `max_output_bytes` (default 4 MiB). `LocalCommandRunner`, `DockerCommandRunner` and all `CommandOutput` constructors/tests are updated; this widens the change beyond `adapter.rs`.
- `SubprocessConfig` gains `output_format: OutputFormat` (`Plain` default, `ClaudeStreamJson`); `agents.json` accepts `"output_format": "claude_stream_json"`. Default behavior is unchanged.
- In `ClaudeStreamJson` mode the adapter parses NDJSON, line by line, each line capped at 1 MiB (longer lines are skipped and counted):
  - `output` = `result` of the **last** `type:"result"` line; if more than one exists set `metadata.multiple_result_lines=true`. The result line is searched in `stdout`, then in `stdout_tail` when `stdout_truncated`.
  - `usage` = `{input_tokens, output_tokens}` from that line.
  - `tool_calls` = `tool_use` blocks from `type:"assistant"` lines in order, max 1000, each `arguments` value capped at 16 KiB (oversized replaced by a `{"truncated":true,"bytes":N}` object). If the head was truncated set `metadata.tool_calls_incomplete=true`.
  - `metadata` is whitelisted with type checks (strings ≤ 256 bytes; numbers finite and ≥ 0); unknown keys are dropped. Keys: `cost_usd`, `session_id`, `num_turns`, `duration_ms`, `duration_api_ms`, `cache_read_input_tokens`, `cache_creation_input_tokens`, `model`, `is_error`.
  - `metadata.usage_source = "agent_reported"` is always set. **Trust rule:** these values are asserted by the agent process (which in the example roster has Bash and can print a forged `result` line). Platform-measured `started_at`/`finished_at` are the source of truth for latency. Nothing may feed `BudgetTracker` from them without an independent bound; this is a constraint on the future governance wiring in §7.
- `is_error: true` maps to `AgentError::Process`, like a non-zero exit. On a non-zero exit in this mode the error message also carries the result subtype and `errors` entries when the stream has them (usage and cost of such a run are still not recorded: `AgentError` carries no metadata).
- **Fail loud:** no `result` line, a truncated stream without a tail result, or an unparsable result line returns raw stdout as `output` with `metadata.parse_error` (reason) and, where relevant, `metadata.output_truncated`. It never invents usage. Panics on malformed input are a bug; parsing relies on `serde_json`'s recursion limit and per-line caps.
- `TokenUsage` (frozen) is not extended.
- Live format is pinned by committed fixtures captured from a real `claude -p --output-format stream-json --verbose` run (success, tool-using, error result).

### 3.4 `apps/server`: run record endpoint

- `GET /api/v1/workflows/{run_id}/record`, Bearer-protected like sibling routes, **and refused with `403` when the server runs with no API token** (this route returns prompts and context verbatim; `BearerAuth::verify` otherwise accepts everyone when no token is set).
- Response, from one `StateStore::load_checkpoint` (consistent snapshot, `nodes` ordered by `node_id`):
  ```json
  { "schema_version": 1, "run": WorkflowRunRecord, "nodes": [NodeExecutionRecord], "context_snapshot": {} }
  ```
- Bounds: serialized size capped by `max_record_bytes` (default 32 MiB) → `413` with a message; concurrent record builds limited by a semaphore (default 2) → `429`. `DefaultBodyLimit` covers request bodies only and does not protect this route.
- `404` unknown run; partial record for a running run. `GET /workflows/{id}` is unchanged.

### 3.5 `apps/cli`: `workflow record`

- `agent-native-cli workflow record <run_id> [--out <file>]`. File creation uses `create_new` (`O_CREAT|O_EXCL`) with mode `0o600`; it refuses any existing path, including symlinks (dangling ones too), and never relaxes an existing file's mode. `O_NOFOLLOW` is not added because `O_EXCL` already fails on a symlink and `libc` is not a workspace dependency.

### 3.6 Harness script (outside the platform): `scripts/eval/record-run.sh`

Writes a bundle directory with: `manifest.json` (agent-native git SHA, roster file hash, wrapper script hashes, binary versions, `claude --version`, start/end epoch, task and DoD), `record.json` (from §3.4), `repo_before.txt`, `repo_after.diff`, `repo_status.txt`, and `events.sse` (best-effort, lossy). It does not score.

Hardening requirements:
- `umask 077`; bundle dir created `mkdir -m 700`; refuses a pre-existing dir or symlink; the bundle path must be **outside `TARGET_REPO`** (the agent has Bash there and could read or alter it).
- All paths/task text passed as quoted arguments; no `eval`, no `bash -c "$var"`.
- The agent can rewrite the target repo's config, `.gitattributes`, filter drivers and `core.worktree`, so git never processes file contents inside that repo. It only lists paths (`ls-files -z --cached --others --exclude-standard`, which runs no filters) with `--work-tree` pinned to the resolved target, `core.fsmonitor`/`core.hooksPath` blanked, and a scrubbed environment (`env -i` with `PATH`, `HOME`, `GIT_CONFIG_NOSYSTEM=1`, `GIT_CONFIG_GLOBAL=/dev/null`), so `AGENT_NATIVE_TOKEN` is never visible to git. File contents come from plain copies taken before and after the run into a private temp directory by `scripts/eval/snapshot_worktree.py` (stdlib Python): it skips any listed path that is absolute, contains `..`, or has a symlink in a parent directory (a crafted index entry like `leak/id_rsa` with `leak` -> `~/.ssh` must not read host files), recreates symlink leaves as links instead of following them, walks parent directories by file descriptor with `O_NOFOLLOW` (no check-then-open race), opens leaves with `O_NOFOLLOW|O_NONBLOCK` and re-checks the opened descriptor is a regular file (a FIFO swapped in cannot block), enforces the 64 MiB cap on bytes actually read, and skips any file that cannot be read, without stopping the copy. A node cancelled during retry backoff keeps its current attempt number and is recorded once; the failed attempt it was waiting to retry is not added to history, so that attempt's own error is not retained. A tar-based copy was replaced because its safety depended on the installed tar, and the diff is `git diff --no-index --no-ext-diff --no-textconv --binary` run in that directory with repo discovery capped, so no repo config applies. Files matched by `.gitignore` are not captured (documented limitation). Per-key neutralization of filter names was rejected: a filter named `a=b` bypassed it.
- `--timeout-secs N` (default 1200) is passed to the CLI; the CLI default of 30 s would otherwise lose the run id for real runs. The token must match `[A-Za-z0-9._~+/=-]+` (it is written into a curl config file).
- The bundle is treated as sensitive: `repo_after.diff` may contain secrets the agent wrote.

Updated `examples/repo-crud`: wrappers use `claude -p --output-format stream-json --verbose` and run under a scrubbed environment (`env -i` plus an allowlist: `PATH`, `HOME`, `TERM`, `LANG`, `TARGET_REPO`; `test.sh` runs agent-authored tests the same way, with the test command passed as a shell argument rather than in the environment), since the runner only adds to the server's environment (`cmd.envs`) and an agent can print `env`. `agents.json` sets `output_format`. The reviewer wrapper uses a read-only `claude` invocation (`codex` is not installed here; `CODEX_CMD` shim documented).

## 4. Security & data handling

- A record contains every prompt, output, tool call and context input verbatim, which may include secrets (context inputs are the likeliest place to pass tokens; nothing in `context-manager`/`workflow-planner` redacts them). `/record` is new exposure compared with `GET /workflows/{id}`; it therefore requires a configured token (§3.4). Bundles inherit this sensitivity.
- Tool calls recorded under `--verbose` include Bash commands and file reads; outputs of `env`-like commands persist verbatim. Mitigated in examples by environment scrubbing, not enforced by the platform.
- Stream-json stdout is untrusted: bounded per line, per field, per array; whitelisted metadata; parsed values tagged `agent_reported` (§3.3).
- Retention: node data lives with the run row (`ON DELETE CASCADE`); no separate retention is added in v1.
- Redaction is out of scope for v1 and recorded as a deferred owner decision.

## 5. Test & verification plan

TDD per repo convention (failing test first):

1. `state-store`: both stores round-trip `rendered_prompt` and `attempt_history` including via upsert; prompt truncation at the cap on a char boundary; legacy row reads defaults; Postgres live test applies `0002` over an existing schema and survives `list_orphaned_running_nodes`/`load_checkpoint`.
2. `workflow-engine`: completed, merge-failure, failed-then-retried (history has the first attempt's error), cancelled, and crash-resumed nodes persist prompt and history; skipped node has `None`; merge-failure keeps `output`.
3. `subprocess`: fixture parse tests (success, tool-using, `is_error`, no `result` line, truncated head with tail result, multiple result lines, garbage and oversized lines, forged huge metadata/tool args) asserting caps, whitelist, `usage_source`, flags; `Plain` output unchanged; `CommandOutput` tail/truncation flags for both runners.
4. `server`: record shape; `401` bad token; `403` when no token configured; `404`; `413` over cap; `429` over semaphore; running run partial; `--no-fail-fast` flows to executor.
5. `cli`: `workflow record` writes a `0o600` file; refuses existing path and symlink.
6. Harness: `scripts/tests/` check that `record-run.sh` produces all bundle files from a stub run with no live LLM, refuses an existing/symlinked/inside-repo bundle path, and uses the safe git flags.
7. Verification: `./init.sh` green; the Postgres integration command from `AGENTS.md` green; then live runs (§8).

## 6. Rollout order (one reviewed branch)

1. `state-store` fields + migration (+ Postgres paths). 2. `workflow-engine` threading + `--no-fail-fast`. 3. Runner tail/truncation + stream-json parser. 4. Server route + CLI. 5. Harness script + example wrappers. Whole-branch review: two fresh-context reviewers (correctness; security/permissions) on the cumulative diff.

## 7. Deferred (explicit)

- Event timeline timestamps and `run_id`/`node_id` tagging on SSE events (the broadcast channel is lossy; node records are the source of truth in v1).
- `GoalRunner` recording (iterations, planner output, evaluator verdicts).
- Wrapping configured subprocess agents in `GovernedAgentAdapter` so budget/audit populate (must not trust `agent_reported` usage unbounded).
- OTel export to self-hosted Langfuse; scoring/judge code; prompt redaction; retention policy.

## 8. Acceptance criteria

- A workflow run on the default in-memory server can be exported with one CLI command, including per-node rendered prompt, output, usage, cost, tool calls, attempts (with earlier-attempt history) and timestamps, with `agent_reported` values labeled.
- Plain-mode agents and all existing tests behave unchanged.
- Three live `repo-crud` runs plus one variant with the test framework named in the DoD produce four bundles, and each topic in §2 is computable from a bundle alone (known gaps in §2 excepted and stated).
