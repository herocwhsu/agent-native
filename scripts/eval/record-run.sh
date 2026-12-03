#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

BUNDLE_DIR=""
TARGET_REPO=""
WORKFLOW=""
CONTEXT=""
ROSTER=""
WRAPPER_DIR=""
LABEL=""
NO_EVENTS=0
TIMEOUT_SECS=1200
CAPABILITIES=""
HOST_LABEL=""

die_setup() {
  echo "error: $1" >&2
  exit 3
}

while [ $# -gt 0 ]; do
  case "$1" in
    --bundle-dir)
      [ $# -ge 2 ] || die_setup "--bundle-dir requires a value"
      BUNDLE_DIR="$2"
      shift 2
      ;;
    --target-repo)
      [ $# -ge 2 ] || die_setup "--target-repo requires a value"
      TARGET_REPO="$2"
      shift 2
      ;;
    --workflow)
      [ $# -ge 2 ] || die_setup "--workflow requires a value"
      WORKFLOW="$2"
      shift 2
      ;;
    --context)
      [ $# -ge 2 ] || die_setup "--context requires a value"
      CONTEXT="$2"
      shift 2
      ;;
    --roster)
      [ $# -ge 2 ] || die_setup "--roster requires a value"
      ROSTER="$2"
      shift 2
      ;;
    --wrapper-dir)
      [ $# -ge 2 ] || die_setup "--wrapper-dir requires a value"
      WRAPPER_DIR="$2"
      shift 2
      ;;
    --label)
      [ $# -ge 2 ] || die_setup "--label requires a value"
      LABEL="$2"
      shift 2
      ;;
    --timeout-secs)
      [ $# -ge 2 ] || die_setup "--timeout-secs requires a value"
      TIMEOUT_SECS="$2"
      shift 2
      ;;
    --capabilities)
      [ $# -ge 2 ] || die_setup "--capabilities requires a value"
      CAPABILITIES="$2"
      shift 2
      ;;
    --host-label)
      [ $# -ge 2 ] || die_setup "--host-label requires a value"
      HOST_LABEL="$2"
      shift 2
      ;;
    --no-events)
      NO_EVENTS=1
      shift
      ;;
    *)
      die_setup "unknown argument: $1"
      ;;
  esac
done

[ -n "$BUNDLE_DIR" ] || die_setup "--bundle-dir is required"
[ -n "$TARGET_REPO" ] || die_setup "--target-repo is required"
[ -n "$WORKFLOW" ] || die_setup "--workflow is required"
[ -n "$CONTEXT" ] || die_setup "--context is required"
[ -n "${AGENT_NATIVE_TOKEN:-}" ] || die_setup "AGENT_NATIVE_TOKEN is required"
case "$AGENT_NATIVE_TOKEN" in
  *[!A-Za-z0-9._~+/=-]*) die_setup "AGENT_NATIVE_TOKEN contains characters outside [A-Za-z0-9._~+/=-]" ;;
esac
case "$TIMEOUT_SECS" in
  ''|*[!0-9]*) die_setup "--timeout-secs must be a positive integer" ;;
esac
[ "$TIMEOUT_SECS" -gt 0 ] || die_setup "--timeout-secs must be a positive integer"

if [ -n "$HOST_LABEL" ] && ! [[ "$HOST_LABEL" =~ ^[A-Za-z0-9._-]{1,64}$ ]]; then
  die_setup "--host-label must match [A-Za-z0-9._-]{1,64}"
fi
if [ -n "$CAPABILITIES" ]; then
  [ -f "$CAPABILITIES" ] || die_setup "--capabilities does not exist: $CAPABILITIES"
  [ ! -L "$CAPABILITIES" ] || die_setup "--capabilities must not be a symlink"
fi

AGENT_NATIVE_SERVER="${AGENT_NATIVE_SERVER:-http://127.0.0.1:8080}"
AGENT_NATIVE_CLI="${AGENT_NATIVE_CLI:-$REPO_ROOT/target/debug/agent-native-cli}"

[ -x "$AGENT_NATIVE_CLI" ] || die_setup "AGENT_NATIVE_CLI is not executable: $AGENT_NATIVE_CLI"
[ -d "$TARGET_REPO" ] || die_setup "--target-repo does not exist: $TARGET_REPO"
[ -f "$WORKFLOW" ] || die_setup "--workflow does not exist: $WORKFLOW"
[ -f "$CONTEXT" ] || die_setup "--context does not exist: $CONTEXT"
if [ -n "$ROSTER" ] && [ ! -f "$ROSTER" ]; then
  die_setup "--roster does not exist: $ROSTER"
fi
if [ -n "$WRAPPER_DIR" ] && [ ! -d "$WRAPPER_DIR" ]; then
  die_setup "--wrapper-dir does not exist: $WRAPPER_DIR"
fi

while [ "$BUNDLE_DIR" != "/" ] && [ "${BUNDLE_DIR%/}" != "$BUNDLE_DIR" ]; do
  BUNDLE_DIR="${BUNDLE_DIR%/}"
done

if [ -e "$BUNDLE_DIR" ] || [ -L "$BUNDLE_DIR" ]; then
  die_setup "bundle dir already exists: $BUNDLE_DIR"
fi

PARENT_DIR="$(dirname "$BUNDLE_DIR")"
[ -d "$PARENT_DIR" ] || die_setup "bundle parent directory does not exist: $PARENT_DIR"

TARGET_REAL="$(cd "$TARGET_REPO" && pwd -P)"
PARENT_REAL="$(cd "$PARENT_DIR" && pwd -P)"
BUNDLE_BASE="$(basename "$BUNDLE_DIR")"
if [ "$PARENT_REAL" = "/" ]; then
  BUNDLE_REAL="/$BUNDLE_BASE"
else
  BUNDLE_REAL="$PARENT_REAL/$BUNDLE_BASE"
fi

case "$BUNDLE_REAL" in
  "$TARGET_REAL"|"$TARGET_REAL"/*)
    die_setup "bundle dir must resolve outside target-repo"
    ;;
esac

if [ -n "$CAPABILITIES" ]; then
  CAPABILITIES_REAL="$(cd "$(dirname "$CAPABILITIES")" && pwd -P)/$(basename "$CAPABILITIES")"
  case "$CAPABILITIES_REAL" in
    "$TARGET_REAL"/*) die_setup "--capabilities must be outside target-repo" ;;
  esac
fi

# The agent can rewrite the target repo's config, attributes and worktree pointer, so git never
# runs on file contents there: it only lists paths (no filters run), and contents are diffed from
# plain copies in a neutral directory with no repo, global or system config.
git_list() {
  env -i PATH="$PATH" HOME="${HOME:-/}" GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null \
    git -C "$TARGET_REAL" --no-pager --work-tree="$TARGET_REAL" \
    -c core.fsmonitor= -c core.hooksPath=/dev/null -c core.untrackedCache=false "$@"
}

git_neutral() {
  env -i PATH="$PATH" HOME="${HOME:-/}" GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null \
    GIT_CEILING_DIRECTORIES="$(cd "$(dirname "$WORK_DIR")" && pwd -P)" \
    git --no-pager -c core.quotepath=false "$@"
}

snapshot_worktree() {
  local dest="$1" listing
  mkdir -p -- "$dest"
  listing="$(mktemp "$WORK_DIR/list.XXXXXX")"
  git_list ls-files -z --cached --others --exclude-standard > "$listing"
  python3 -I "$SCRIPT_DIR/snapshot_worktree.py" "$listing" "$TARGET_REAL" "$dest" 2>/dev/null || true
  rm -f -- "$listing"
}

git_list rev-parse --git-dir >/dev/null 2>&1 || die_setup "--target-repo is not a git repository: $TARGET_REPO"

umask 077
mkdir -m 700 -- "$BUNDLE_DIR"
WORK_DIR="$(mktemp -d)"
CURL_CFG=""
EVENTS_PID=""

cleanup() {
  if [ -n "$EVENTS_PID" ]; then
    kill "$EVENTS_PID" 2>/dev/null || true
    wait "$EVENTS_PID" 2>/dev/null || true
  fi
  if [ -n "$CURL_CFG" ]; then
    rm -f -- "$CURL_CFG"
  fi
  rm -rf -- "$WORK_DIR"
}
trap cleanup EXIT

cat "$CONTEXT" > "$BUNDLE_DIR/context.json"

HEAD_BEFORE="$(git_list rev-parse HEAD 2>/dev/null || printf 'NO_HEAD')"
snapshot_worktree "$WORK_DIR/before"
{
  printf 'HEAD %s\n' "$HEAD_BEFORE"
  printf 'files %s\n' "$(find "$WORK_DIR/before" \( -type f -o -type l \) | wc -l | tr -d ' ')"
} > "$BUNDLE_DIR/repo_before.txt"

if [ "$NO_EVENTS" -eq 0 ]; then
  CURL_CFG="$(mktemp)"
  printf 'header = "Authorization: Bearer %s"\n' "$AGENT_NATIVE_TOKEN" > "$CURL_CFG"
  # Best-effort lossy capture of broadcast SSE events; node records remain the source of truth.
  curl -sS -N -K "$CURL_CFG" "${AGENT_NATIVE_SERVER%/}/api/v1/events/stream" \
    > "$BUNDLE_DIR/events.sse" 2>/dev/null &
  EVENTS_PID=$!
fi

START_EPOCH="$(date +%s)"
set +e
"$AGENT_NATIVE_CLI" --timeout-secs "$TIMEOUT_SECS" workflow run \
  --file "$WORKFLOW" --context "$CONTEXT" --wait -o json \
  > "$BUNDLE_DIR/run-result.json" 2>/dev/null
CLI_EXIT_CODE=$?
set -e
END_EPOCH="$(date +%s)"

if [ -n "$EVENTS_PID" ]; then
  kill "$EVENTS_PID" 2>/dev/null || true
  wait "$EVENTS_PID" 2>/dev/null || true
  EVENTS_PID=""
fi

RUN_ID="$(jq -r '.run_id // empty' "$BUNDLE_DIR/run-result.json" 2>/dev/null || true)"
RECORD_ERROR=""
if [ -n "$RUN_ID" ]; then
  set +e
  "$AGENT_NATIVE_CLI" workflow record "$RUN_ID" --out "$BUNDLE_DIR/record.json" >/dev/null 2>&1
  rec_rc=$?
  set -e
  if [ "$rec_rc" -ne 0 ]; then
    RECORD_ERROR="workflow record exited $rec_rc"
  fi
else
  RECORD_ERROR="missing run_id in run-result.json"
fi

snapshot_worktree "$WORK_DIR/after"
set +e
(cd "$WORK_DIR" && git_neutral diff --no-index --no-ext-diff --no-textconv --binary before after) \
  > "$BUNDLE_DIR/repo_after.diff"
(cd "$WORK_DIR" && git_neutral diff --no-index --no-ext-diff --no-textconv --name-status before after) \
  > "$BUNDLE_DIR/repo_status.txt"
set -e

AGENT_NATIVE_SHA="$(git -C "$REPO_ROOT" --no-pager -c core.fsmonitor= -c core.hooksPath=/dev/null rev-parse HEAD 2>/dev/null || printf 'unknown')"
CLI_VERSION="$("$AGENT_NATIVE_CLI" --version 2>/dev/null | head -n 1 || true)"
if [ -z "$CLI_VERSION" ]; then
  CLI_VERSION="unknown"
fi
CLAUDE_VERSION=""
if command -v claude >/dev/null 2>&1; then
  CLAUDE_VERSION="$(claude --version 2>/dev/null | head -n 1 || true)"
fi
if [ -z "$CLAUDE_VERSION" ]; then
  CLAUDE_VERSION="unavailable"
fi

CAPABILITIES_SHA=""
if [ -n "$CAPABILITIES" ]; then
  (umask 077 && cat "$CAPABILITIES" > "$BUNDLE_DIR/host-capabilities.json")
  CAPABILITIES_SHA="$(shasum -a 256 "$BUNDLE_DIR/host-capabilities.json" | awk '{print $1}')"
fi

SECRET_FINDINGS=""
SECRET_SCAN_ERROR=0
for secret_var in ANTHROPIC_API_KEY ANTHROPIC_AUTH_TOKEN OPENAI_API_KEY; do
  secret_value="${!secret_var:-}"
  [ "${#secret_value}" -ge 8 ] || continue
  grep_rc=0
  hits="$(
    {
      printf '%s\n' "$secret_value"
      printf '%s' "$secret_value" | jq -R -r '@json | .[1:-1]'
    } | grep -rlF -f - "$BUNDLE_DIR" 2>/dev/null
  )" || grep_rc=$?
  if [ "$grep_rc" -gt 1 ]; then
    SECRET_SCAN_ERROR=1
  fi
  while IFS= read -r hit; do
    [ -n "$hit" ] || continue
    rel="${hit#"$BUNDLE_DIR"/}"
    case "
$SECRET_FINDINGS
" in *"
$rel
"*) ;; *) SECRET_FINDINGS="${SECRET_FINDINGS:+$SECRET_FINDINGS
}$rel" ;; esac
  done <<EOF_HITS
$hits
EOF_HITS
done
SECRET_FINDINGS_JSON="$(printf '%s' "$SECRET_FINDINGS" | jq -R -s 'split("\n") | map(select(. != ""))')"

ROSTER_SHA=""
if [ -n "$ROSTER" ]; then
  ROSTER_SHA="$(shasum -a 256 "$ROSTER" | awk '{print $1}')"
fi

WRAPPER_JSON="{}"
if [ -n "$WRAPPER_DIR" ]; then
  WRAPPER_JSON="$(
    find "$WRAPPER_DIR" -maxdepth 1 -type f | LC_ALL=C sort | while IFS= read -r f; do
      name="$(basename "$f")"
      hash="$(shasum -a 256 "$f" | awk '{print $1}')"
      jq -n --arg k "$name" --arg v "$hash" '{($k): $v}'
    done | jq -s 'add // {}'
  )"
fi

jq -n \
  --argjson schema_version 1 \
  --arg label "$LABEL" \
  --argjson started_at_epoch "$START_EPOCH" \
  --argjson finished_at_epoch "$END_EPOCH" \
  --argjson cli_exit_code "$CLI_EXIT_CODE" \
  --argjson timeout_secs "$TIMEOUT_SECS" \
  --arg run_id "$RUN_ID" \
  --arg record_error "$RECORD_ERROR" \
  --arg agent_native_git_sha "$AGENT_NATIVE_SHA" \
  --arg roster_sha256 "$ROSTER_SHA" \
  --arg host_label "$HOST_LABEL" \
  --arg capabilities_sha256 "$CAPABILITIES_SHA" \
  --argjson secret_findings "$SECRET_FINDINGS_JSON" \
  --argjson wrapper_sha256s "$WRAPPER_JSON" \
  --arg cli_version "$CLI_VERSION" \
  --arg claude_version "$CLAUDE_VERSION" \
  --arg target_repo_head_sha "$HEAD_BEFORE" \
  '{
    schema_version: $schema_version,
    label: (if $label == "" then null else $label end),
    started_at_epoch: $started_at_epoch,
    finished_at_epoch: $finished_at_epoch,
    cli_exit_code: $cli_exit_code,
    timeout_secs: $timeout_secs,
    run_id: (if $run_id == "" then null else $run_id end),
    record_error: (if $record_error == "" then null else $record_error end),
    agent_native_git_sha: $agent_native_git_sha,
    roster_sha256: (if $roster_sha256 == "" then null else $roster_sha256 end),
    host_label: (if $host_label == "" then null else $host_label end),
    capabilities_sha256: (if $capabilities_sha256 == "" then null else $capabilities_sha256 end),
    secret_findings: $secret_findings,
    wrapper_sha256s: $wrapper_sha256s,
    cli_version: $cli_version,
    claude_version: $claude_version,
    target_repo_head_sha: $target_repo_head_sha
  }' > "$BUNDLE_DIR/manifest.json"

printf 'bundle=%s cli_exit=%d\n' "$BUNDLE_DIR" "$CLI_EXIT_CODE"
if [ "$SECRET_SCAN_ERROR" -eq 1 ]; then
  echo "error: the secret scan could not read every bundle file; treat the bundle as unchecked" >&2
  exit 4
fi
if [ -n "$SECRET_FINDINGS" ]; then
  printf 'error: a gateway or API key value appears in the bundle (files: %s); rotate it and delete the bundle\n' \
    "$(printf '%s' "$SECRET_FINDINGS" | tr '\n' ' ')" >&2
  exit 4
fi
exit 0
