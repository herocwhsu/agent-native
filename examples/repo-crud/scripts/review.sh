#!/usr/bin/env bash
set -euo pipefail
PROMPT="$(cat)"
cd "${TARGET_REPO:?Set TARGET_REPO to your target repository path}"
CODEX_BIN="${CODEX_CMD:-codex}"
printf '%s\n' "$PROMPT" | exec "$CODEX_BIN" exec --skip-git-repo-check -s read-only -
