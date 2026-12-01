#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.cargo/bin:$PATH"

runner_doctor() {
  local missing=0
  for bin in rustc cargo rustfmt; do
    if ! command -v "$bin" >/dev/null 2>&1; then
      echo "error: '$bin' not found in PATH ($PATH)" >&2
      missing=1
    fi
  done
  if ! cargo clippy --version >/dev/null 2>&1; then
    echo "error: 'cargo clippy' is not available" >&2
    missing=1
  fi
  if [ "$missing" -ne 0 ]; then
    return 1
  fi
  echo "runner=rustup"
  rustc --version
  cargo --version
  cargo clippy --version
  rustfmt --version
}

runner_exec() {
  cargo "$@"
}
