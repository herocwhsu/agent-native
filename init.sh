#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

RUNNER_ARGS=()
if [ "${1:-}" = "--runner" ]; then
  if [ $# -lt 2 ]; then
    echo "error: --runner requires a value (rustup|docker)" >&2
    exit 2
  fi
  RUNNER_ARGS=(--runner "$2")
  shift 2
fi

./scripts/cargo-run.sh ${RUNNER_ARGS[@]+"${RUNNER_ARGS[@]}"} doctor
./scripts/tests/test-cargo-run.sh
./scripts/tests/test-record-run.sh
./scripts/tests/test-example-wrappers.sh
./scripts/tests/test-scan-host.sh
python3 -m unittest ./scripts/tests/test_generate_agents_config.py ./scripts/tests/test_export_langfuse.py
./scripts/cargo-run.sh ${RUNNER_ARGS[@]+"${RUNNER_ARGS[@]}"} fmt --all -- --check
./scripts/cargo-run.sh ${RUNNER_ARGS[@]+"${RUNNER_ARGS[@]}"} clippy --workspace --all-targets -- -D warnings
./scripts/cargo-run.sh ${RUNNER_ARGS[@]+"${RUNNER_ARGS[@]}"} test --workspace
