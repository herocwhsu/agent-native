# First recorded evaluation: `repo-crud` pipeline (2026-12-02)

First evaluation made from Phase 6 run records. Four live runs of `examples/repo-crud/crud-workflow.json` (plan → implement → verify + review) with real Claude agents (`claude 2.1.334`, `claude-sonnet-5-5`), roster `agents.claude-only.json`, server `--no-fail-fast`, each recorded by `scripts/eval/record-run.sh` and scored by `scripts/eval/score_repo_crud.py` using only the bundle contents.

- **A1–A3:** default `task.json` (DoD names no test framework or location).
- **B1:** `task-unittest.json` (DoD says tests use `unittest` and are found by `python3 -m unittest discover -s tests`).
- Raw data: `docs/evaluations/data/2026-12-02-repo-crud/` (scores and manifests; full bundles hold prompts and outputs verbatim and stay out of the repo).
- Sample size is 3 + 1 on one task. Treat everything below as a first signal, not a measurement.

## Result in one line

The agents wrote correct code in 4/4 runs (10/10 deterministic behavior probes, tests passing), but the flow marked **3/4 runs failed** because its `verify` step assumes a test layout nobody told the coder about.

## The seven topics

| # | Topic | A1 | A2 | A3 | B1 |
|---|---|---|---|---|---|
| 1 | Task success (probes / tests pass independently) | 10/10, pass | 10/10, pass | 10/10, pass | 10/10, pass |
| 1 | Flow verdict (`verify` node) | **failed** | **failed** | **failed** | completed |
| 2 | Plan framework → built framework | pytest → pytest | pytest → pytest | unittest → unittest | unittest → unittest |
| 3 | Handoff intact (plan→implement, implement→review/verify) | yes | yes | yes | yes |
| 4 | Cost per run (agent-reported) | $0.349 | $0.342 | $0.333 | $0.369 |
| 5 | Critical path (platform-measured) | 59.3 s | 62.6 s | 60.7 s | 67.3 s |
| 6 | Retries / errors | 0 / `verify` | 0 / `verify` | 0 / `verify` | 0 / none |
| 7 | Review verdict vs deterministic result | approved, code correct | approved, code correct | approved, code correct | approved, code correct |

Per-node averages across the four runs: plan ≈ $0.108 and 23 s, implement ≈ $0.137 and 27 s, review ≈ $0.102 and 12 s, verify ≈ 0.14 s (one 10.8 s outlier in A2, hidden behind the parallel review). Cache reads dominate input tokens (plan ≈ 73 k, implement ≈ 145 k, review ≈ 40 k per run).

## Findings and proposed improvements

1. **Verify contract mismatch (topics 1, 2, 3).** In A1–A3 the planner picked its own framework (pytest twice, unittest once) and put the tests at the repo root. `verify` runs `unittest discover -s tests`, so it found nothing and failed. A3 used unittest and still failed because of the location. With the DoD naming the command (B1), the same flow passes. Proposed fix: have the plan state the exact test command and have `verify` run that command (or have the coder report it), or require it in the task template.
2. **Review is blind to verify (topic 7).** `review` depends on `implement` only, so it approved all four runs including the three that the flow failed. It was right that the code was correct, but the flow gave the human a contradictory signal. Proposed fix: feed the verify result into the review prompt, or merge the verdicts before the run status is set.
3. **Plan is the most expensive way to say little (topic 4).** The plan costs about a third of a run for a task this small. Worth testing a cheaper planner model or a shorter plan prompt once there is an eval set to guard quality.
4. **Latency is dominated by the two agent calls (topic 5).** About 80% of the critical path is plan + implement. Verify and review already run in parallel.
5. **Reliability is clean (topic 6).** No retries and no agent errors in four runs; the only failure is finding 1.
6. **Harness lessons (not product bugs).**
   - The first batch was invalid. The coder committed inside the target repo and `git reset --hard` kept its commit, so later runs started with the work already done. The recorded `target_repo_head_sha` exposed it. Runs now reset to the base commit and the batch runner checks the recorded SHA.
   - git does not track empty directories, so a clean reset removes `tests/`. The coder then wrote tests at the root. This is the same root cause as finding 1.

## Limits of this evaluation

- Cost, tokens and `duration_ms` are agent-reported (`usage_source: agent_reported`); only `started_at`/`finished_at` are platform-measured.
- Topic 7 has no planted-defect set, so review precision and recall are not computable; the table compares the verdict against deterministic checks only.
- One task, one model, one repo. Variance between A1–A3 is small, but that says little about other tasks.

## Platform defects this evaluation found in itself

The first recorded run showed `started_at` ≈ `finished_at` for every node (microseconds apart). The fix (terminal records keep the attempt's own start time) is in this branch and is what makes the latency column above valid.
