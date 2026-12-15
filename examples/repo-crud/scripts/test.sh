#!/usr/bin/env bash
set -euo pipefail
stdin_cmd="$(cat | tr -d '\r')"
cd "${TARGET_REPO:?Set TARGET_REPO to your target repository path}"
if [ -z "${TEST_CMD:-}" ]; then
  if [ -n "$stdin_cmd" ] && [[ "$stdin_cmd" != *$'\n'* ]]; then
    TEST_CMD="$stdin_cmd"
  else
    TEST_CMD="python3 -m unittest discover -s tests -v"
  fi
fi
exec env -i \
  PATH="$PATH" \
  HOME="${HOME:-}" \
  TERM="${TERM:-xterm-256color}" \
  LANG="${LANG:-en_US.UTF-8}" \
  TARGET_REPO="$TARGET_REPO" \
  bash -c "$TEST_CMD"
