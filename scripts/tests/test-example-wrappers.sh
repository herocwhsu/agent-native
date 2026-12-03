#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
WRAPPERS="$REPO_ROOT/examples/repo-crud/scripts"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

TARGET_REPO="$TMP_DIR/target"
mkdir -p "$TARGET_REPO"

FAKE="$TMP_DIR/fake-cli.sh"
cat > "$FAKE" <<'FAKE_EOF'
#!/usr/bin/env bash
for a in "$@"; do printf 'ARG:%s\n' "$a"; done
env
FAKE_EOF
chmod +x "$FAKE"

export AGENT_NATIVE_TOKEN="secret-token-xyz"
export DATABASE_URL="postgres://user:pw@db.example/agent_native"
export ANTHROPIC_BASE_URL="http://gw.invalid:1"
export ANTHROPIC_API_KEY="sk-anthropic-gw"
export ANTHROPIC_AUTH_TOKEN="tok-anthropic-gw"
export OPENAI_BASE_URL="http://gw.invalid:2"
export OPENAI_API_KEY="sk-openai-gw"
export TARGET_REPO

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

has() { case "$1" in *"$2"*) return 0 ;; *) return 1 ;; esac; }

run_wrapper() {
  local w="$1"
  shift
  printf 'the prompt' | env CLAUDE_CMD="$FAKE" CODEX_CMD="$FAKE" AGY_CMD="$FAKE" "$@" bash "$WRAPPERS/$w"
}

ALWAYS_SECRET="secret-token-xyz postgres://"
ANTHROPIC_VALUES="http://gw.invalid:1 sk-anthropic-gw tok-anthropic-gw"
OPENAI_VALUES="http://gw.invalid:2 sk-openai-gw"

check_none() {
  local name="$1" out="$2" v
  for v in $ALWAYS_SECRET $ANTHROPIC_VALUES $OPENAI_VALUES; do
    has "$out" "$v" && fail "$name leaked $v"
  done
  has "$out" "TARGET_REPO=" || fail "$name lost TARGET_REPO"
  return 0
}

for w in plan.sh code.sh review-claude.sh review.sh agy-plan.sh agy-review.sh agy-code.sh; do
  out="$(run_wrapper "$w")"
  check_none "$w" "$out"
done

out="$(printf 'ignored' | TEST_CMD='env' bash "$WRAPPERS/test.sh")"
check_none "test.sh" "$out"

for w in claude-kiro-plan.sh claude-kiro-code.sh claude-kiro-review.sh; do
  out="$(run_wrapper "$w")"
  for v in $ANTHROPIC_VALUES; do has "$out" "$v" || fail "$w did not pass $v"; done
  for v in $ALWAYS_SECRET $OPENAI_VALUES; do has "$out" "$v" && fail "$w leaked $v"; done
done

out="$(run_wrapper codex-kiro-review.sh)"
for v in $OPENAI_VALUES; do has "$out" "$v" || fail "codex-kiro-review.sh did not pass $v"; done
for v in $ALWAYS_SECRET $ANTHROPIC_VALUES; do has "$out" "$v" && fail "codex-kiro-review.sh leaked $v"; done

out="$(printf 'ignored' | TEST_CMD='printf "%s" "$MARKER_CHECK"' MARKER_CHECK=leaked bash "$WRAPPERS/test.sh")"
[ -z "$out" ] || fail "test.sh passed through an unlisted variable: $out"

out="$(run_wrapper plan.sh MODEL=claude-test-1)"
has "$out" "ARG:--model" || fail "plan.sh did not pass --model"
has "$out" "ARG:claude-test-1" || fail "plan.sh did not pass the model value"
out="$(run_wrapper review.sh MODEL=gpt-test-1)"
has "$out" "ARG:-m" || fail "review.sh did not pass -m"
out="$(run_wrapper agy-review.sh)"
has "$out" "ARG:gemini-4-neon-high" || fail "agy-review.sh default model missing"
has "$out" "ARG:plan" || fail "agy-review.sh must use plan mode"
has "$out" "dangerously-skip-permissions" && fail "agy-review.sh must not skip permissions"
out="$(run_wrapper agy-code.sh)"
has "$out" "ARG:gemini-4-hydrogen-medium" || fail "agy-code.sh default model missing"
has "$out" "ARG:accept-edits" || fail "agy-code.sh must use accept-edits"
has "$out" "ARG:--settings" || fail "agy-code.sh must pass scoped allow rules"
has "$out" "unittest|pytest" || fail "agy-code.sh must allow test commands"
out="$(run_wrapper agy-review.sh)"
has "$out" "ARG:--settings" || fail "agy-review.sh must pass scoped allow rules"
has "$out" "git (status|diff|log|show)" || fail "agy-review.sh must allow read-only git"
has "$out" "unittest|pytest" && fail "agy-review.sh must not allow test commands"
out="$(run_wrapper agy-plan.sh MODEL=gemini-x-1)"
has "$out" "ARG:gemini-x-1" || fail "agy-plan.sh MODEL override ignored"

hostile_prompt="--dangerously-skip-permissions do things"
out="$(printf '%s' "$hostile_prompt" | env AGY_CMD="$FAKE" bash "$WRAPPERS/agy-review.sh")"
has "$out" "ARG:-p=$hostile_prompt" || fail "agy prompt must be attached to -p so a leading dash cannot become a flag"
out="$(printf '%s' "$hostile_prompt" | env CLAUDE_CMD="$FAKE" bash "$WRAPPERS/plan.sh")"
printf '%s\n' "$out" | awk -v want="ARG:$hostile_prompt" 'prev == "ARG:--" && $0 == want { found = 1 } { prev = $0 } END { exit !found }' \
  || fail "claude prompt must be the argument right after a bare --"

for bad in '--model' 'a b' '../x' '' 'x;rm' "$(printf 'a%.0s' $(seq 1 70))"; do
  [ -n "$bad" ] || continue
  set +e
  printf 'p' | env MODEL="$bad" CLAUDE_CMD="$FAKE" bash "$WRAPPERS/plan.sh" >/dev/null 2>&1
  rc=$?
  set -e
  [ "$rc" -ne 0 ] || fail "invalid MODEL '$bad' was accepted"
done

echo "test-example-wrappers.sh: all assertions passed"
