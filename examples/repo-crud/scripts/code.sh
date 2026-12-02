#!/usr/bin/env bash
set -euo pipefail
PROMPT="$(cat)"
cd "${TARGET_REPO:?Set TARGET_REPO to your target repository path}"
CLAUDE_BIN="${CLAUDE_CMD:-claude}"
exec env -i \
  PATH="$PATH" \
  HOME="${HOME:-}" \
  TERM="${TERM:-xterm-256color}" \
  LANG="${LANG:-en_US.UTF-8}" \
  TARGET_REPO="$TARGET_REPO" \
  "$CLAUDE_BIN" -p --permission-mode acceptEdits --allowedTools "Read,Edit,Write,Bash,Glob,Grep" --output-format stream-json --verbose -- "$PROMPT"
