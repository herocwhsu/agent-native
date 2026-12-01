#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
export REPO_ROOT

runner="${CARGO_RUNNER:-rustup}"
if [ "${1:-}" = "--runner" ]; then
  if [ $# -lt 2 ]; then
    echo "error: --runner requires a value" >&2
    exit 2
  fi
  runner="$2"
  shift 2
fi

if [ $# -lt 1 ]; then
  echo "usage: $0 [--runner rustup|docker] <doctor|cargo-args...>" >&2
  exit 2
fi

runners_dir="${CARGO_RUNNERS_DIR:-$SCRIPT_DIR/runners}"
export CARGO_SELECTED_RUNNER="$runner"

if [ -n "${CARGO_RUNNER_SCRIPT:-}" ]; then
  if [ ! -f "$CARGO_RUNNER_SCRIPT" ]; then
    echo "error: CARGO_RUNNER_SCRIPT not found: $CARGO_RUNNER_SCRIPT" >&2
    exit 1
  fi
  runner_script="$CARGO_RUNNER_SCRIPT"
else
  runner_script="$runners_dir/${runner}.sh"
  if [ ! -f "$runner_script" ]; then
    echo "error: unknown cargo runner '$runner' (expected one of: rustup, docker)" >&2
    exit 2
  fi
fi

# shellcheck source=/dev/null
source "$runner_script"

if [ "$1" = "doctor" ]; then
  shift
  runner_doctor "$@"
else
  runner_exec "$@"
fi
