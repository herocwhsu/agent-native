#!/usr/bin/env bash
set -euo pipefail
cat >/dev/null
cd "${TARGET_REPO:?Set TARGET_REPO to your target repository path}"
TEST_CMD="${TEST_CMD:-python3 -m unittest discover -s tests -v}"
exec env -i \
  PATH="$PATH" \
  HOME="${HOME:-}" \
  TERM="${TERM:-xterm-256color}" \
  LANG="${LANG:-en_US.UTF-8}" \
  TARGET_REPO="$TARGET_REPO" \
  bash -c "$TEST_CMD"
