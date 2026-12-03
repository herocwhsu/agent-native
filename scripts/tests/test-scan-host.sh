#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
SCAN="$REPO_ROOT/scripts/eval/scan-host.sh"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

JQ_DIR="$(dirname "$(command -v jq)")"
BASE_PATH="$JQ_DIR:/usr/bin:/bin"

fail() { echo "FAIL: $*" >&2; exit 1; }

mkstub() {
  local dir="$1" name="$2" body="$3"
  mkdir -p "$dir"
  printf '#!/usr/bin/env bash\n%s\n' "$body" > "$dir/$name"
  chmod +x "$dir/$name"
}

full_stubs() {
  local d="$1"
  mkstub "$d" claude 'case "${1:-}" in --version) echo "2.1.999 (Claude Code)";; *) echo "{\"type\":\"result\",\"is_error\":false,\"result\":\"ok\",\"usage\":{\"input_tokens\":1,\"output_tokens\":2}}";; esac'
  mkstub "$d" codex 'echo "codex-cli 9.9.9"'
  mkstub "$d" agy 'case "${1:-}" in
  --version) echo "1.5.99";;
  usage) printf "Gemini Models\tWeekly Limit Remaining\t29%%\t2026-12-08T06:15:51Z\nGemini Models\tFive Hour Limit Remaining\t98%%\t2026-12-03T17:16:21Z\n";;
  models) printf "gemini-4-neon-high\tGemini 4 Neon (High)\ngemini-4-hydrogen-medium\tGemini 4 Hydrogen (Medium)\n";;
  *) echo "{\"status\":\"SUCCESS\",\"response\":\"ok\",\"usage\":{\"input_tokens\":3,\"output_tokens\":4}}";;
esac'
  mkstub "$d" security 'exit 0'
  mkstub "$d" curl 'printf "%s\n" "$*" >> "${CURL_LOG:-/dev/null}"; printf 200'
}

scan() {
  local out="$1"
  shift
  env -i HOME="$TMP_DIR/home" TERM=xterm "$@" /bin/bash "$SCAN" --out "$out" --host-label lab-1
}

mkdir -p "$TMP_DIR/home"
STUBS="$TMP_DIR/stubs"
full_stubs "$STUBS"

SECRET="sk-planted-secret-0123456789" # gitleaks:allow
OUT1="$TMP_DIR/caps1.json"
CURL_LOG="$TMP_DIR/curl.log"
: > "$CURL_LOG"
scan "$OUT1" PATH="$STUBS:$BASE_PATH" CURL_LOG="$CURL_LOG" \
  ANTHROPIC_BASE_URL="http://gw.local" ANTHROPIC_API_KEY="$SECRET" \
  OPENAI_BASE_URL="http://gw.local" OPENAI_API_KEY="$SECRET" \
  OUTSIDE_AGENT_GATEWAY="http://localhost:7788" >/dev/null
mkdir -p "$TMP_DIR/home/.codex"; printf '{}' > "$TMP_DIR/home/.codex/auth.json"
OUT1B="$TMP_DIR/caps1b.json"
scan "$OUT1B" PATH="$STUBS:$BASE_PATH" CURL_LOG="$CURL_LOG" \
  ANTHROPIC_BASE_URL="http://gw.local" ANTHROPIC_API_KEY="$SECRET" \
  OPENAI_BASE_URL="http://gw.local" OPENAI_API_KEY="$SECRET" >/dev/null

jqv() { jq -r "$2" "$1"; }

[ "$(jqv "$OUT1" .host_label)" = "lab-1" ] || fail "host_label"
[ "$(jqv "$OUT1" .scanner_version)" = "1" ] || fail "scanner_version"
for a in claude agy; do
  [ "$(jqv "$OUT1" ".agents[\"$a\"].available")" = "true" ] || fail "$a should be available"
done
[ "$(jqv "$OUT1" '.agents.codex.available')" = "false" ] || fail "codex without auth.json must be unavailable"
[ "$(jqv "$OUT1B" '.agents.codex.available')" = "true" ] || fail "codex with auth.json must be available"
[ "$(jqv "$OUT1" '.agents.claude.version')" = "2.1.999 (Claude Code)" ] || fail "claude version"
[ "$(jqv "$OUT1" '.agents.claude.usage_format')" = "claude_stream_json" ] || fail "claude usage_format"
[ "$(jqv "$OUT1" '.agents.agy.usage_format')" = "agy_json" ] || fail "agy usage_format"
[ "$(jqv "$OUT1" '.agents.agy.models | length')" = "2" ] || fail "agy models"
[ "$(jqv "$OUT1" '.agents.agy.quota | length')" = "2" ] || fail "agy quota"
[ "$(jqv "$OUT1" '.agents.agy.quota[0].remaining_percent')" = "29" ] || fail "agy quota percent"
[ "$(jqv "$OUT1" '.agents["claude-kiro"].available')" = "true" ] || fail "claude-kiro available with gateway, binary and variables"
[ "$(jqv "$OUT1" '.agents["codex-kiro"].available')" = "true" ] || fail "codex-kiro needs only the binary, the OpenAI variables and the gateway, not a codex login"
grep -q -- "--max-redirs 0" "$CURL_LOG" || fail "gateway probe must not follow redirects"
grep -q -- "--max-time" "$CURL_LOG" || fail "gateway probe must be bounded"
if grep -rqF -- "$SECRET" "$OUT1" "$OUT1B"; then fail "secret value appeared in the scan output"; fi
[ "$(jqv "$OUT1" '.agents["claude-kiro"].gateway_variables_set')" = "true" ] || fail "variable presence flag"

NOKEY="$TMP_DIR/caps-nokey.json"
scan "$NOKEY" PATH="$STUBS:$BASE_PATH" CURL_LOG="$CURL_LOG" >/dev/null
[ "$(jqv "$NOKEY" '.agents["claude-kiro"].available')" = "false" ] || fail "kiro without variables must be unavailable"
case "$(jqv "$NOKEY" '.agents["claude-kiro"].reason')" in *variable*) ;; *) fail "kiro reason should mention variables" ;; esac

EMPTY="$TMP_DIR/empty-bin"
mkdir -p "$EMPTY"
NONE="$TMP_DIR/caps-none.json"
scan "$NONE" PATH="$EMPTY:$BASE_PATH" >/dev/null
for a in claude codex agy claude-kiro codex-kiro; do
  [ "$(jqv "$NONE" ".agents[\"$a\"].available")" = "false" ] || fail "$a must be unavailable with no binaries"
done
case "$(jqv "$NONE" '.agents.claude.reason')" in *PATH*) ;; *) fail "missing binary reason" ;; esac

DOWN="$TMP_DIR/gw-down-bin"
full_stubs "$DOWN"
mkstub "$DOWN" curl 'printf 000; exit 7'
GWD="$TMP_DIR/caps-gwdown.json"
scan "$GWD" PATH="$DOWN:$BASE_PATH" ANTHROPIC_BASE_URL="http://gw.local" ANTHROPIC_API_KEY="$SECRET" >/dev/null
[ "$(jqv "$GWD" '.agents["claude-kiro"].available')" = "false" ] || fail "gateway down must make kiro unavailable"
case "$(jqv "$GWD" '.agents["claude-kiro"].reason')" in *gateway*) ;; *) fail "gateway reason" ;; esac
[ "$(jqv "$GWD" '.agents.claude.available')" = "true" ] || fail "non-kiro agents are independent of the gateway"

NOSEC="$TMP_DIR/nosec-bin"
full_stubs "$NOSEC"
mkstub "$NOSEC" security 'exit 44'
NS="$TMP_DIR/caps-nosec.json"
scan "$NS" PATH="$NOSEC:$BASE_PATH" >/dev/null
[ "$(jqv "$NS" '.agents.claude.available')" = "false" ] || fail "missing keychain item must make claude unavailable"
LIN="$TMP_DIR/lin-bin"
full_stubs "$LIN"
rm -f "$LIN/security"
NOSEC_TOOLS="$TMP_DIR/nosec-tools"
mkdir -p "$NOSEC_TOOLS"
for t in jq awk head tr grep date mktemp mv env cat sleep kill rm sed bash dirname basename seq wc cut sort; do
  p="$(command -v "$t" 2>/dev/null || true)"
  [ -n "$p" ] && ln -sf "$p" "$NOSEC_TOOLS/$t"
done
LS="$TMP_DIR/caps-linux.json"
scan "$LS" PATH="$LIN:$NOSEC_TOOLS" >/dev/null
[ "$(jqv "$LS" '.agents.claude.login')" = "unchecked" ] || fail "no security command means login unchecked"
[ "$(jqv "$LS" '.agents.claude.available')" = "true" ] || fail "claude stays available when the login cannot be checked"

for bad_gw in 'http://evil.example.com' 'http://localhost:7788 --output /tmp/x' 'file:///etc/passwd'; do
  set +e
  env -i HOME="$TMP_DIR/home" PATH="$STUBS:$BASE_PATH" OUTSIDE_AGENT_GATEWAY="$bad_gw" /bin/bash "$SCAN" --out "$TMP_DIR/bad.json" >/dev/null 2>&1
  rc=$?
  set -e
  [ "$rc" -eq 3 ] || fail "gateway '$bad_gw' must be rejected (rc=$rc)"
done
set +e
env -i HOME="$TMP_DIR/home" PATH="$STUBS:$BASE_PATH" OUTSIDE_AGENT_GATEWAY="http://gw.remote.example:7788" /bin/bash "$SCAN" --out "$TMP_DIR/remote.json" --allow-remote-gateway >/dev/null 2>&1
rc=$?
set -e
[ "$rc" -eq 0 ] || fail "--allow-remote-gateway should accept a remote gateway (rc=$rc)"

PROBE_ENV="$TMP_DIR/probe-env.txt"
PROBE_STUBS="$TMP_DIR/probe-stubs"
full_stubs "$PROBE_STUBS"
mkstub "$PROBE_STUBS" claude 'case "${1:-}" in --version) echo "2.1.999";; *) env > "'"$PROBE_ENV"'"; pwd >> "'"$PROBE_ENV"'"; echo "{\"type\":\"result\",\"usage\":{\"input_tokens\":1,\"output_tokens\":2}}";; esac'
env -i HOME="$TMP_DIR/home" TERM=xterm PATH="$PROBE_STUBS:$BASE_PATH" AGENT_NATIVE_TOKEN="must-not-reach-probe" DATABASE_URL="postgres://x" ANTHROPIC_API_KEY="$SECRET" /bin/bash "$SCAN" --out "$TMP_DIR/probe-iso.json" --probe >/dev/null
[ -s "$PROBE_ENV" ] || fail "probe did not run the claude stub"
if grep -qE "must-not-reach-probe|postgres://|$SECRET" "$PROBE_ENV"; then fail "probe environment leaked a secret"; fi
case "$(tail -n 1 "$PROBE_ENV")" in *"$REPO_ROOT"*) fail "probe must run in an empty temp directory, not in the repo" ;; esac

PROBE="$TMP_DIR/caps-probe.json"
env -i HOME="$TMP_DIR/home" TERM=xterm PATH="$STUBS:$BASE_PATH" AGENT_NATIVE_TOKEN="must-not-reach-probe" /bin/bash "$SCAN" --out "$PROBE" --probe >/dev/null
[ "$(jqv "$PROBE" '.agents.claude.probe')" = "shape_matches:claude_stream_json" ] || fail "claude probe shape"
[ "$(jqv "$PROBE" '.agents.agy.probe')" = "shape_matches:agy_json" ] || fail "agy probe shape"
[ "$(jqv "$OUT1" '.agents.claude.probe')" = "unprobed" ] || fail "no probe without --probe"

MANY="$TMP_DIR/many-bin"
full_stubs "$MANY"
mkstub "$MANY" agy 'case "${1:-}" in
  --version) echo "1.5.99";;
  usage) for i in $(seq 1 4000); do printf "Gemini Models\tWindow %s\t%s%%\t2026-12-08T06:15:51Z\n" "$i" "$((i % 100))"; done;;
  models) for i in $(seq 1 4000); do echo "gemini-model-$i"; done;;
  *) exit 1;;
esac'
BIG="$TMP_DIR/caps-many.json"
scan "$BIG" PATH="$MANY:$BASE_PATH" >/dev/null || fail "a very long agy models/usage listing must not abort the scan"
[ "$(jqv "$BIG" '.agents.agy.models | length')" = "50" ] || fail "models capped at 50"
[ "$(jqv "$BIG" '.agents.agy.quota | length')" = "20" ] || fail "quota capped at 20"

ln -s "$TMP_DIR/elsewhere.json" "$TMP_DIR/out-link.json"
set +e
scan "$TMP_DIR/out-link.json" PATH="$STUBS:$BASE_PATH" >/dev/null 2>&1
rc=$?
set -e
[ "$rc" -eq 3 ] || fail "a symlinked --out must be rejected (rc=$rc)"
[ ! -e "$TMP_DIR/elsewhere.json" ] || fail "the scan wrote through a symlink"

ENVCHK="$TMP_DIR/env-bin"
full_stubs "$ENVCHK"
mkstub "$ENVCHK" agy 'case "${1:-}" in --version|usage|models) env > "'"$TMP_DIR"'/agy-env-$1.txt"; echo ok;; *) echo "{}";; esac'
scan "$TMP_DIR/caps-env.json" PATH="$ENVCHK:$BASE_PATH" OPENAI_API_KEY="$SECRET" ANTHROPIC_API_KEY="$SECRET" >/dev/null
for f in "$TMP_DIR"/agy-env-*.txt; do
  if grep -qF -- "$SECRET" "$f"; then fail "agy was run with gateway keys in its environment ($f)"; fi
done

TOK="$TMP_DIR/caps-token.json"
scan "$TOK" PATH="$STUBS:$BASE_PATH" ANTHROPIC_BASE_URL="http://gw.local" ANTHROPIC_AUTH_TOKEN="$SECRET" >/dev/null
[ "$(jqv "$TOK" '.agents["claude-kiro"].available')" = "true" ] || fail "claude-kiro must accept ANTHROPIC_AUTH_TOKEN in place of ANTHROPIC_API_KEY"

NOISY="$TMP_DIR/noisy-bin"
full_stubs "$NOISY"
mkstub "$NOISY" claude 'case "${1:-}" in --version) echo "2.1.999";; *) echo "stderr notice" >&2; echo "{\"type\":\"result\",\"usage\":{\"input_tokens\":1,\"output_tokens\":2}}";; esac'
mkstub "$NOISY" agy 'case "${1:-}" in --version) echo "1.5.99";; usage) echo "x";; models) echo "gemini-4-neon-high";; *) echo "notice on stderr" >&2; echo "{\"status\":\"SUCCESS\",\"response\":\"a\",\"usage\":{\"input_tokens\":1,\"output_tokens\":2}}"; echo "{\"status\":\"SUCCESS\",\"response\":\"b\",\"usage\":{\"input_tokens\":1,\"output_tokens\":2}}";; esac'
scan "$TMP_DIR/caps-noisy.json" PATH="$NOISY:$BASE_PATH" --probe >/dev/null 2>&1 || true
env -i HOME="$TMP_DIR/home" PATH="$NOISY:$BASE_PATH" /bin/bash "$SCAN" --out "$TMP_DIR/caps-noisy.json" --probe >/dev/null
[ "$(jqv "$TMP_DIR/caps-noisy.json" '.agents.claude.probe')" = "shape_matches:claude_stream_json" ] || fail "stderr noise must not break the claude probe"
[ "$(jqv "$TMP_DIR/caps-noisy.json" '.agents.agy.probe')" = "shape_mismatch" ] || fail "two agy objects on stdout must not count as the agy_json shape"

printf 'old\n' > "$TMP_DIR/existing.json"
chmod 644 "$TMP_DIR/existing.json"
scan "$TMP_DIR/existing.json" PATH="$STUBS:$BASE_PATH" >/dev/null
[ "$(python3 -I -c 'import os,sys;print(oct(os.stat(sys.argv[1]).st_mode & 0o777)[2:])' "$TMP_DIR/existing.json")" = "600" ] || fail "an existing output file must end up 0600"

echo "test-scan-host.sh: all assertions passed"
