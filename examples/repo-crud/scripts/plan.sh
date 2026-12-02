#!/usr/bin/env bash
set -euo pipefail
PROMPT="$(cat)"
cd "${TARGET_REPO:?Set TARGET_REPO to your target repository path}"
CLAUDE_BIN="${CLAUDE_CMD:-claude}"
exec "$CLAUDE_BIN" -p --permission-mode plan -- "$PROMPT"
