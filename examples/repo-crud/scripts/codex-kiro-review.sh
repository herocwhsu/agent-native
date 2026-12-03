#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"
run_codex_review "OPENAI_BASE_URL OPENAI_API_KEY"
