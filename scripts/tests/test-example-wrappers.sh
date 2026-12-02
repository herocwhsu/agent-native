#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
WRAPPERS="$REPO_ROOT/examples/repo-crud/scripts"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

TARGET_REPO="$TMP_DIR/target"
mkdir -p "$TARGET_REPO"

FAKE_CLAUDE="$TMP_DIR/fake-claude.sh"
printf '#!/usr/bin/env bash\nenv\n' > "$FAKE_CLAUDE"
chmod +x "$FAKE_CLAUDE"

export AGENT_NATIVE_TOKEN="secret-token-xyz"
export DATABASE_URL="postgres://user:pw@db.example/agent_native"
export TARGET_REPO

check_scrubbed() {
  local name="$1" out="$2"
  case "$out" in
    *secret-token-xyz*|*postgres://*)
      echo "FAIL: $name leaked the server environment" >&2
      exit 1
      ;;
  esac
  case "$out" in
    *TARGET_REPO=*) ;;
    *)
      echo "FAIL: $name lost TARGET_REPO" >&2
      exit 1
      ;;
  esac
}

for w in plan.sh code.sh review-claude.sh; do
  out="$(printf 'hello' | CLAUDE_CMD="$FAKE_CLAUDE" bash "$WRAPPERS/$w")"
  check_scrubbed "$w" "$out"
done

out="$(printf 'ignored' | TEST_CMD='env' bash "$WRAPPERS/test.sh")"
check_scrubbed "test.sh" "$out"

out="$(printf 'ignored' | TEST_CMD='printf "%s" "$MARKER_CHECK"' MARKER_CHECK=leaked bash "$WRAPPERS/test.sh")"
if [ -n "$out" ]; then
  echo "FAIL: test.sh passed through an unlisted variable: $out" >&2
  exit 1
fi

echo "test-example-wrappers.sh: all assertions passed"
