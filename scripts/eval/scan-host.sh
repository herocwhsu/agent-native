#!/usr/bin/env bash
set -euo pipefail

OUT=""
HOST_LABEL="unnamed"
PROBE=0
ALLOW_REMOTE_GATEWAY=0
BOUND_SECS=10

die_setup() {
  echo "error: $1" >&2
  exit 3
}

while [ $# -gt 0 ]; do
  case "$1" in
    --out) [ $# -ge 2 ] || die_setup "--out requires a value"; OUT="$2"; shift 2 ;;
    --host-label) [ $# -ge 2 ] || die_setup "--host-label requires a value"; HOST_LABEL="$2"; shift 2 ;;
    --probe) PROBE=1; shift ;;
    --allow-remote-gateway) ALLOW_REMOTE_GATEWAY=1; shift ;;
    *) die_setup "unknown argument: $1" ;;
  esac
done

[ -z "$OUT" ] || [ ! -L "$OUT" ] || die_setup "--out must not be a symlink"
[[ "$HOST_LABEL" =~ ^[A-Za-z0-9._-]{1,64}$ ]] || die_setup "--host-label must match [A-Za-z0-9._-]{1,64}"

GATEWAY="${OUTSIDE_AGENT_GATEWAY:-http://localhost:7788}"
if [ "$ALLOW_REMOTE_GATEWAY" -eq 1 ]; then
  [[ "$GATEWAY" =~ ^https?://[A-Za-z0-9.-]+(:[0-9]{1,5})?$ ]] || die_setup "OUTSIDE_AGENT_GATEWAY must be http(s)://host[:port]"
else
  [[ "$GATEWAY" =~ ^https?://(localhost|127\.0\.0\.1|\[::1\])(:[0-9]{1,5})?$ ]] \
    || die_setup "OUTSIDE_AGENT_GATEWAY must be loopback (use --allow-remote-gateway to override)"
fi

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

bounded() {
  local secs="$1" out_file="$2" pid killer rc
  shift 2
  "$@" >"$out_file" 2>/dev/null </dev/null &
  pid=$!
  (sleep "$secs"; kill "$pid" 2>/dev/null) >/dev/null 2>&1 &
  killer=$!
  set +e
  wait "$pid" 2>/dev/null
  rc=$?
  set -e
  kill "$killer" 2>/dev/null || true
  wait "$killer" 2>/dev/null || true
  return "$rc"
}

cap() { head -c "${2:-200}" | tr -d '\000-\010\013-\037' | head -n 1; }

version_of() {
  local f="$WORK/version.out"
  if bounded "$BOUND_SECS" "$f" env -i PATH="$PATH" HOME="${HOME:-/}" "$1" --version; then
    cap "$f" 120 < "$f"
  fi
}

GATEWAY_OK=0
if command -v curl >/dev/null 2>&1; then
  code="$(curl -s -o /dev/null --max-redirs 0 --max-time 2 -w '%{http_code}' "$GATEWAY/openapi.json" 2>/dev/null || true)"
  [ "$code" = "200" ] && GATEWAY_OK=1
fi

entry() {
  jq -n \
    --argjson available "$1" --arg reason "$2" --arg version "$3" --arg login "$4" \
    --arg usage_format "$5" --arg probe "$6" --argjson models "${7:-null}" --argjson quota "${8:-null}" \
    --argjson gateway_variables_set "${9:-null}" \
    '{available: $available,
      reason: (if $reason == "" then null else $reason end),
      version: (if $version == "" then null else $version end),
      login: $login,
      usage_format: (if $usage_format == "" then null else $usage_format end),
      probe: $probe,
      models: $models, quota: $quota, gateway_variables_set: $gateway_variables_set}'
}

probe_dir() {
  local d
  d="$(mktemp -d "$WORK/probe.XXXXXX")"
  printf '%s' "$d"
}

PROMPT_PROBE='Reply with the single word ok.'

probe_claude() {
  local d f
  d="$(probe_dir)"; f="$WORK/probe-claude.out"
  (cd "$d" && bounded 120 "$f" env -i PATH="$PATH" HOME="${HOME:-/}" TERM=xterm LANG=en_US.UTF-8 "$@" \
    claude -p --permission-mode plan --output-format stream-json --verbose -- "$PROMPT_PROBE") || true
  if tail -n 5 "$f" 2>/dev/null | jq -e -s 'map(select(.type=="result")) | last | (.usage.input_tokens|type)=="number" and (.usage.output_tokens|type)=="number"' >/dev/null 2>&1; then
    printf 'shape_matches:claude_stream_json'
  else
    printf 'shape_mismatch'
  fi
}

probe_agy() {
  local d f
  d="$(probe_dir)"; f="$WORK/probe-agy.out"
  (cd "$d" && bounded 120 "$f" env -i PATH="$PATH" HOME="${HOME:-/}" TERM=xterm LANG=en_US.UTF-8 \
    agy --mode plan --output-format json "-p=$PROMPT_PROBE") || true
  if jq -e -s 'length == 1 and (.[0] | type == "object" and (.status|type)=="string" and (.usage.input_tokens|type)=="number" and (.usage.output_tokens|type)=="number")' "$f" >/dev/null 2>&1; then
    printf 'shape_matches:agy_json'
  else
    printf 'shape_mismatch'
  fi
}

AGENTS_JSON="{}"
add() { AGENTS_JSON="$(printf '%s' "$AGENTS_JSON" | jq --arg k "$1" --argjson v "$2" '. + {($k): $v}')"; }

# claude
if ! command -v claude >/dev/null 2>&1; then
  add claude "$(entry false "claude not on PATH" "" "unchecked" "claude_stream_json" unprobed)"
else
  ver="$(version_of claude)"
  login="unchecked"
  avail=true
  reason=""
  if command -v security >/dev/null 2>&1; then
    if security find-generic-password -s "Claude Code-credentials" >/dev/null 2>&1; then login="ok"; else login="missing"; avail=false; reason="no Claude Code login in the keychain"; fi
  fi
  pr="unprobed"
  if [ "$PROBE" -eq 1 ] && [ "$avail" = true ]; then pr="$(probe_claude)"; fi
  add claude "$(entry "$avail" "$reason" "$ver" "$login" "claude_stream_json" "$pr")"
fi

# codex
if ! command -v codex >/dev/null 2>&1; then
  add codex "$(entry false "codex not on PATH" "" "unchecked" "" unprobed)"
else
  ver="$(version_of codex)"
  if [ -f "${HOME:-/nonexistent}/.codex/auth.json" ]; then
    add codex "$(entry true "" "$ver" "ok" "" unprobed)"
  else
    add codex "$(entry false "no ~/.codex/auth.json" "$ver" "missing" "" unprobed)"
  fi
fi

# agy
if ! command -v agy >/dev/null 2>&1; then
  add agy "$(entry false "agy not on PATH" "" "unchecked" "agy_json" unprobed)"
else
  ver="$(version_of agy)"
  uf="$WORK/agy-usage.out"
  models_json=null
  quota_json=null
  if bounded "$BOUND_SECS" "$uf" env -i PATH="$PATH" HOME="${HOME:-/}" agy usage; then
    login="ok"; avail=true; reason=""
    quota_json="$(awk -F'\t' 'NF>=4 {gsub(/%/,"",$3); print $1 "\t" $2 "\t" $3 "\t" $4}' "$uf" 2>/dev/null \
      | jq -R -s 'split("\n") | map(select(. != "") | split("\t") | select(length==4) | {family: .[0], window: .[1], remaining_percent: (.[2]|tonumber? // null), resets_at: .[3]}) | .[:20]' 2>/dev/null)" || quota_json=null
    [ -n "$quota_json" ] || quota_json=null
  else
    login="missing"; avail=false; reason="agy usage failed (not logged in or unreachable)"
  fi
  mf="$WORK/agy-models.out"
  if bounded "$BOUND_SECS" "$mf" env -i PATH="$PATH" HOME="${HOME:-/}" agy models; then
    models_json="$({ cut -f1 "$mf" | grep -E '^[a-z0-9][a-z0-9.-]{0,63}$' || true; } | jq -R -s 'split("\n") | map(select(. != "")) | .[:50]' 2>/dev/null)" || models_json=null
    [ -n "$models_json" ] || models_json=null
  fi
  pr="unprobed"
  if [ "$PROBE" -eq 1 ] && [ "$avail" = true ]; then pr="$(probe_agy)"; fi
  add agy "$(entry "$avail" "$reason" "$ver" "$login" "agy_json" "$pr" "$models_json" "$quota_json")"
fi

kiro_entry() {
  local name="$1" bin="$2" base_var="$3" key_vars="$4" fmt="$5" ver vars_set=false reason="" avail=true key_var
  if ! command -v "$bin" >/dev/null 2>&1; then
    add "$name" "$(entry false "$bin not on PATH" "" "unchecked" "$fmt" unprobed null null false)"
    return
  fi
  ver="$(version_of "$bin")"
  if [ -n "${!base_var:-}" ]; then
    for key_var in $key_vars; do
      if [ -n "${!key_var:-}" ]; then vars_set=true; fi
    done
  fi
  if [ "$GATEWAY_OK" -ne 1 ]; then avail=false; reason="kiro gateway not answering at the configured URL"
  elif [ "$vars_set" != true ]; then avail=false; reason="gateway variables not set: need $base_var and one of: $key_vars"; fi
  add "$name" "$(entry "$avail" "$reason" "$ver" "gateway_key" "$fmt" unprobed null null "$vars_set")"
}
kiro_entry claude-kiro claude ANTHROPIC_BASE_URL "ANTHROPIC_API_KEY ANTHROPIC_AUTH_TOKEN" claude_stream_json
kiro_entry codex-kiro codex OPENAI_BASE_URL "OPENAI_API_KEY" ""

RESULT="$(jq -n --arg host_label "$HOST_LABEL" --arg scanned_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --arg gateway_ok "$GATEWAY_OK" \
  --argjson agents "$AGENTS_JSON" \
  '{scanner_version: 1, host_label: $host_label, scanned_at: $scanned_at, gateway_answering: ($gateway_ok == "1"), agents: $agents}')"

if [ -n "$OUT" ]; then
  OUT_TMP="$(mktemp "$(dirname "$OUT")/.scan-host.XXXXXX")"
  printf '%s\n' "$RESULT" > "$OUT_TMP"
  mv -f "$OUT_TMP" "$OUT"
else
  printf '%s\n' "$RESULT"
fi
