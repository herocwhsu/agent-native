#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
RECORD_RUN="$REPO_ROOT/scripts/eval/record-run.sh"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

TARGET_REPO="$TMP_DIR/target-repo"
mkdir -p "$TARGET_REPO"
git -C "$TARGET_REPO" init -q
git -C "$TARGET_REPO" config user.email "test@example.com"
git -C "$TARGET_REPO" config user.name "Test User"
printf 'initial\n' > "$TARGET_REPO/tracked.txt"
git -C "$TARGET_REPO" add tracked.txt
git -C "$TARGET_REPO" commit -q -m "init"

printf 'tracked.txt filter=evil\nuntracked.txt filter=a=b\n' > "$TARGET_REPO/.gitattributes"
git -C "$TARGET_REPO" add .gitattributes
git -C "$TARGET_REPO" commit -q -m "attrs"

# Hostile git config that must never execute
git -C "$TARGET_REPO" config filter.evil.clean "touch $TMP_DIR/filter_clean_ran; cat"
git -C "$TARGET_REPO" config filter.evil.process "touch $TMP_DIR/filter_process_ran"
git -C "$TARGET_REPO" config "filter.a=b.clean" "touch $TMP_DIR/filter_eq_ran; cat"
git -C "$TARGET_REPO" config "filter.a=b.smudge" "touch $TMP_DIR/filter_eq_smudge_ran; cat"
git -C "$TARGET_REPO" config core.fsmonitor "touch $TMP_DIR/fsmonitor_ran"
git -C "$TARGET_REPO" config diff.external "touch $TMP_DIR/diff_external_ran"

WORKFLOW_FILE="$TMP_DIR/workflow.json"
CONTEXT_FILE="$TMP_DIR/context.json"
ROSTER_FILE="$TMP_DIR/agents.json"
WRAPPER_DIR="$TMP_DIR/wrappers"
mkdir -p "$WRAPPER_DIR"
printf '{"nodes":[]}\n' > "$WORKFLOW_FILE"
printf '{"task":"demo","dod":"pass"}\n' > "$CONTEXT_FILE"
printf '{"agents":[]}\n' > "$ROSTER_FILE"
printf '#!/usr/bin/env bash\necho ok\n' > "$WRAPPER_DIR/plan.sh"
printf '#!/usr/bin/env bash\necho ok\n' > "$WRAPPER_DIR/code.sh"

STUB_CLI="$TMP_DIR/stub-cli.sh"
cat >"$STUB_CLI" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

if [ "${1:-}" = "--timeout-secs" ]; then
  if [ -n "${STUB_TIMEOUT_FILE:-}" ]; then
    printf '%s\n' "${2:-}" > "$STUB_TIMEOUT_FILE"
  fi
  shift 2
fi

if [ "${1:-}" = "--version" ]; then
  echo "agent-native-cli 0.1.0-stub"
  exit 0
fi

if [ "${1:-}" = "workflow" ] && [ "${2:-}" = "run" ]; then
  if [ -n "${STUB_TARGET_REPO:-}" ]; then
    printf 'modified\n' >> "$STUB_TARGET_REPO/tracked.txt"
    printf 'brand new\n' > "$STUB_TARGET_REPO/untracked.txt"
  fi
  printf '{"run_id":"r-1","status":"failed","note":"%s"}\n' "${STUB_LEAK:-}"
  exit 1
fi

if [ "${1:-}" = "workflow" ] && [ "${2:-}" = "record" ]; then
  run_id="${3:-}"
  if [ "$run_id" != "r-1" ]; then
    echo "unexpected run_id: $run_id" >&2
    exit 2
  fi
  out_file=""
  shift 3
  while [ $# -gt 0 ]; do
    case "$1" in
      --out)
        out_file="$2"
        shift 2
        ;;
      *)
        shift
        ;;
    esac
  done
  if [ -z "$out_file" ] || [ -L "$out_file" ]; then
    echo "invalid out_file" >&2
    exit 2
  fi
  (
    set -C
    printf '{"schema_version":1,"run":{"run_id":"r-1"},"nodes":[],"context_snapshot":{}}\n' > "$out_file"
  )
  if [ -n "${STUB_UNREADABLE:-}" ]; then
    chmod 000 "$out_file"
  fi
  exit 0
fi

echo "unexpected cli args: $*" >&2
exit 2
EOF
chmod +x "$STUB_CLI"

assert_eq() {
  local expected="$1"
  local actual="$2"
  local msg="$3"
  if [ "$expected" != "$actual" ]; then
    echo "FAIL: $msg (expected='$expected', actual='$actual')" >&2
    exit 1
  fi
}

assert_mode() {
  local expected="$1"
  local path="$2"
  local actual
  actual="$(stat -f '%Lp' "$path")"
  assert_eq "$expected" "$actual" "mode for $path"
}

BUNDLE_DIR="$TMP_DIR/bundle-1"

set +e
STUB_TARGET_REPO="$TARGET_REPO" \
STUB_TIMEOUT_FILE="$TMP_DIR/timeout-main" \
AGENT_NATIVE_TOKEN="test-token" \
AGENT_NATIVE_CLI="$STUB_CLI" \
  /bin/bash "$RECORD_RUN" \
    --bundle-dir "$BUNDLE_DIR" \
    --target-repo "$TARGET_REPO" \
    --workflow "$WORKFLOW_FILE" \
    --context "$CONTEXT_FILE" \
    --roster "$ROSTER_FILE" \
    --wrapper-dir "$WRAPPER_DIR" \
    --label "smoke" \
    --no-events
rc=$?
set -e

assert_eq "0" "$rc" "record-run.sh should exit 0 even when workflow run exits 1"

assert_mode "700" "$BUNDLE_DIR"
for f in manifest.json record.json run-result.json context.json repo_before.txt repo_after.diff repo_status.txt; do
  if [ ! -f "$BUNDLE_DIR/$f" ]; then
    echo "FAIL: missing bundle file $f" >&2
    exit 1
  fi
  assert_mode "600" "$BUNDLE_DIR/$f"
done

assert_eq "1200" "$(cat "$TMP_DIR/timeout-main")" "default --timeout-secs passed to the CLI"
jq empty "$BUNDLE_DIR/manifest.json"
assert_eq "r-1" "$(jq -r '.run_id' "$BUNDLE_DIR/manifest.json")" "manifest run_id"
assert_eq "1" "$(jq -r '.cli_exit_code' "$BUNDLE_DIR/manifest.json")" "manifest cli_exit_code"
assert_eq "1" "$(jq -r '.schema_version' "$BUNDLE_DIR/manifest.json")" "manifest schema_version"
assert_eq "smoke" "$(jq -r '.label' "$BUNDLE_DIR/manifest.json")" "manifest label"

if ! grep -q "untracked.txt" "$BUNDLE_DIR/repo_after.diff"; then
  echo "FAIL: repo_after.diff should contain untracked.txt" >&2
  exit 1
fi
if ! grep -q "tracked.txt" "$BUNDLE_DIR/repo_after.diff"; then
  echo "FAIL: repo_after.diff should contain tracked.txt" >&2
  exit 1
fi
if ! grep -q '^+modified$' "$BUNDLE_DIR/repo_after.diff" || ! grep -q '^+brand new$' "$BUNDLE_DIR/repo_after.diff"; then
  echo "FAIL: repo_after.diff must keep the real file contents despite neutralized filters" >&2
  exit 1
fi

cached_diff="$(git -C "$TARGET_REPO" --no-pager -c core.fsmonitor= -c diff.external= diff --cached)"
assert_eq "" "$cached_diff" "target repo real index must remain unchanged"

if [ -e "$TMP_DIR/fsmonitor_ran" ]; then
  echo "FAIL: hostile core.fsmonitor executed" >&2
  exit 1
fi
if [ -e "$TMP_DIR/diff_external_ran" ]; then
  echo "FAIL: hostile diff.external executed" >&2
  exit 1
fi
if [ -e "$TMP_DIR/filter_clean_ran" ] || [ -e "$TMP_DIR/filter_process_ran" ] || [ -e "$TMP_DIR/filter_eq_ran" ] || [ -e "$TMP_DIR/filter_eq_smudge_ran" ]; then
  echo "FAIL: hostile filter driver executed" >&2
  exit 1
fi

# Refuses existing bundle dir
set +e
AGENT_NATIVE_TOKEN="test-token" AGENT_NATIVE_CLI="$STUB_CLI" \
  /bin/bash "$RECORD_RUN" --bundle-dir "$BUNDLE_DIR" --target-repo "$TARGET_REPO" --workflow "$WORKFLOW_FILE" --context "$CONTEXT_FILE" --no-events >/dev/null 2>&1
rc=$?
set -e
assert_eq "3" "$rc" "should refuse existing bundle dir"

# Refuses symlink bundle path
ln -s "$TMP_DIR/nonexistent-target" "$TMP_DIR/symlink-bundle"
set +e
AGENT_NATIVE_TOKEN="test-token" AGENT_NATIVE_CLI="$STUB_CLI" \
  /bin/bash "$RECORD_RUN" --bundle-dir "$TMP_DIR/symlink-bundle" --target-repo "$TARGET_REPO" --workflow "$WORKFLOW_FILE" --context "$CONTEXT_FILE" --no-events >/dev/null 2>&1
rc=$?
set -e
assert_eq "3" "$rc" "should refuse symlink bundle path"

# Refuses bundle dir inside target repo
set +e
AGENT_NATIVE_TOKEN="test-token" AGENT_NATIVE_CLI="$STUB_CLI" \
  /bin/bash "$RECORD_RUN" --bundle-dir "$TARGET_REPO/inside-bundle" --target-repo "$TARGET_REPO" --workflow "$WORKFLOW_FILE" --context "$CONTEXT_FILE" --no-events >/dev/null 2>&1
rc=$?
set -e
assert_eq "3" "$rc" "should refuse bundle dir inside target repo"

# Refuses missing token
set +e
env -u AGENT_NATIVE_TOKEN AGENT_NATIVE_CLI="$STUB_CLI" \
  /bin/bash "$RECORD_RUN" --bundle-dir "$TMP_DIR/bundle-no-token" --target-repo "$TARGET_REPO" --workflow "$WORKFLOW_FILE" --context "$CONTEXT_FILE" --no-events >/dev/null 2>&1
rc=$?
set -e
assert_eq "3" "$rc" "should refuse missing AGENT_NATIVE_TOKEN"

# Honors --timeout-secs
set +e
STUB_TIMEOUT_FILE="$TMP_DIR/timeout-custom" AGENT_NATIVE_TOKEN="test-token" AGENT_NATIVE_CLI="$STUB_CLI" \
  /bin/bash "$RECORD_RUN" --bundle-dir "$TMP_DIR/bundle-timeout" --target-repo "$TARGET_REPO" --workflow "$WORKFLOW_FILE" --context "$CONTEXT_FILE" --timeout-secs 7 --no-events >/dev/null 2>&1
rc=$?
set -e
assert_eq "0" "$rc" "custom timeout run should succeed"
assert_eq "7" "$(cat "$TMP_DIR/timeout-custom")" "--timeout-secs value reaches the CLI"

# Refuses a token that could inject curl config
set +e
AGENT_NATIVE_TOKEN='bad"token' AGENT_NATIVE_CLI="$STUB_CLI" \
  /bin/bash "$RECORD_RUN" --bundle-dir "$TMP_DIR/bundle-bad-token" --target-repo "$TARGET_REPO" --workflow "$WORKFLOW_FILE" --context "$CONTEXT_FILE" --no-events >/dev/null 2>&1
rc=$?
set -e
assert_eq "3" "$rc" "should refuse a token containing a quote"

# core.worktree must not pull files from outside the target repo into the diff
WT_REPO="$TMP_DIR/wt-repo"
OTHER_WT="$TMP_DIR/other-worktree"
mkdir -p "$WT_REPO" "$OTHER_WT"
git -C "$WT_REPO" init -q
git -C "$WT_REPO" config user.email "test@example.com"
git -C "$WT_REPO" config user.name "Test User"
printf 'own\n' > "$WT_REPO/own.txt"
git -C "$WT_REPO" add own.txt
git -C "$WT_REPO" commit -q -m "init"
printf 'TOPSECRET-FROM-ELSEWHERE\n' > "$OTHER_WT/secret.txt"
git -C "$WT_REPO" config core.worktree "$OTHER_WT"
set +e
AGENT_NATIVE_TOKEN="test-token" AGENT_NATIVE_CLI="$STUB_CLI" \
  /bin/bash "$RECORD_RUN" --bundle-dir "$TMP_DIR/bundle-wt" --target-repo "$WT_REPO" --workflow "$WORKFLOW_FILE" --context "$CONTEXT_FILE" --no-events >/dev/null 2>&1
rc=$?
set -e
assert_eq "0" "$rc" "worktree-redirected repo run should finish"
if grep -rq "TOPSECRET-FROM-ELSEWHERE" "$TMP_DIR/bundle-wt"; then
  echo "FAIL: core.worktree redirect leaked outside files into the bundle" >&2
  exit 1
fi

# A crafted index entry that traverses a symlinked directory must not copy host files
LEAK_REPO="$TMP_DIR/leak-repo"
SECRET_DIR="$TMP_DIR/host-secrets"
mkdir -p "$LEAK_REPO" "$SECRET_DIR"
printf 'TOPSECRET-SSH-KEY\n' > "$SECRET_DIR/id_rsa"
git -C "$LEAK_REPO" init -q
git -C "$LEAK_REPO" config user.email "test@example.com"
git -C "$LEAK_REPO" config user.name "Test User"
printf 'own\n' > "$LEAK_REPO/own.txt"
git -C "$LEAK_REPO" add own.txt
git -C "$LEAK_REPO" commit -q -m "init"
ln -s "$SECRET_DIR" "$LEAK_REPO/leak"
blob="$(printf 'x\n' | git -C "$LEAK_REPO" hash-object -w --stdin)"
git -C "$LEAK_REPO" update-index --add --cacheinfo "100644,$blob,leak/id_rsa"
set +e
AGENT_NATIVE_TOKEN="test-token" AGENT_NATIVE_CLI="$STUB_CLI" \
  /bin/bash "$RECORD_RUN" --bundle-dir "$TMP_DIR/bundle-leak" --target-repo "$LEAK_REPO" --workflow "$WORKFLOW_FILE" --context "$CONTEXT_FILE" --no-events >/dev/null 2>&1
rc=$?
set -e
assert_eq "0" "$rc" "symlink-leak repo run should finish"
if grep -rq "TOPSECRET-SSH-KEY" "$TMP_DIR/bundle-leak"; then
  echo "FAIL: symlinked directory leaked a host file into the bundle" >&2
  exit 1
fi

# One unreadable file must not drop the files listed after it
SNAP_SRC="$TMP_DIR/snap-src"
SNAP_DST="$TMP_DIR/snap-dst"
mkdir -p "$SNAP_SRC" "$SNAP_DST"
printf 'a\n' > "$SNAP_SRC/a"
printf 'b\n' > "$SNAP_SRC/b"
printf 'c\n' > "$SNAP_SRC/c"
chmod 000 "$SNAP_SRC/b"
printf 'a\0b\0c\0' > "$TMP_DIR/snap-list"
python3 -I "$REPO_ROOT/scripts/eval/snapshot_worktree.py" "$TMP_DIR/snap-list" "$SNAP_SRC" "$SNAP_DST" 2>/dev/null || true
chmod 600 "$SNAP_SRC/b"
if [ "$(id -u)" != "0" ]; then
  [ -f "$SNAP_DST/c" ] || { echo "FAIL: file after an unreadable one was not copied" >&2; exit 1; }
fi

# A FIFO in the tree must not block the snapshot, and the file after it is still copied
FIFO_SRC="$TMP_DIR/fifo-src"
FIFO_DST="$TMP_DIR/fifo-dst"
mkdir -p "$FIFO_SRC" "$FIFO_DST"
mkfifo "$FIFO_SRC/a-pipe"
printf 'z\n' > "$FIFO_SRC/z"
printf 'a-pipe\0z\0' > "$TMP_DIR/fifo-list"
python3 - "$REPO_ROOT/scripts/eval/snapshot_worktree.py" "$TMP_DIR/fifo-list" "$FIFO_SRC" "$FIFO_DST" <<'PY' || { echo "FAIL: FIFO blocked the snapshot" >&2; exit 1; }
import subprocess, sys
subprocess.run(["python3", "-I", *sys.argv[1:]], timeout=10, stderr=subprocess.DEVNULL)
PY
[ -f "$FIFO_DST/z" ] || { echo "FAIL: file after a FIFO was not copied" >&2; exit 1; }

# The size cap applies to bytes actually read, not only the size seen before open
python3 -I - "$REPO_ROOT/scripts/eval/snapshot_worktree.py" <<'PY' || { echo "FAIL: copy_stream ignores the cap" >&2; exit 1; }
import importlib.util, io, sys
src = open(sys.argv[1]).read().replace("\nmain()\n", "\n")
ns = {}
exec(compile(src, "snap", "exec"), ns)
out = io.BytesIO()
ok = ns["copy_stream"](io.BytesIO(b"x" * 100), out, 10)
sys.exit(0 if ok is False else 1)
PY

run_record() {
  local name="$1"
  shift
  AGENT_NATIVE_TOKEN="test-token" AGENT_NATIVE_CLI="$STUB_CLI" \
    /bin/bash "$RECORD_RUN" --bundle-dir "$TMP_DIR/$name" --target-repo "$TARGET_REPO" \
    --workflow "$WORKFLOW_FILE" --context "$CONTEXT_FILE" --no-events "$@"
}

file_mode() { python3 -I -c 'import os,sys;print(oct(os.stat(sys.argv[1]).st_mode & 0o777)[2:])' "$1"; }

CAPS_FILE="$TMP_DIR/caps.json"
printf '{"host_label":"lab-1","agents":{"claude":{"available":true}}}\n' > "$CAPS_FILE"
set +e
run_record bundle-caps --capabilities "$CAPS_FILE" --host-label lab-1 >/dev/null 2>&1
rc=$?
set -e
assert_eq "0" "$rc" "run with capabilities should finish"
cmp -s "$CAPS_FILE" "$TMP_DIR/bundle-caps/host-capabilities.json" || { echo "FAIL: capabilities file not copied" >&2; exit 1; }
assert_eq "600" "$(file_mode "$TMP_DIR/bundle-caps/host-capabilities.json")" "capabilities copy must be 0600"
assert_eq "lab-1" "$(jq -r .host_label "$TMP_DIR/bundle-caps/manifest.json")" "manifest host_label"
assert_eq "$(shasum -a 256 "$CAPS_FILE" | awk '{print $1}')" "$(jq -r .capabilities_sha256 "$TMP_DIR/bundle-caps/manifest.json")" "manifest capabilities_sha256"

run_record bundle-nocaps >/dev/null 2>&1 || true
assert_eq "null" "$(jq -c .host_label "$TMP_DIR/bundle-nocaps/manifest.json")" "no host_label without flag"
assert_eq "null" "$(jq -c .capabilities_sha256 "$TMP_DIR/bundle-nocaps/manifest.json")" "no capabilities hash without flag"
[ ! -e "$TMP_DIR/bundle-nocaps/host-capabilities.json" ] || { echo "FAIL: capabilities written without flag" >&2; exit 1; }

ln -s "$CAPS_FILE" "$TMP_DIR/caps-link.json"
printf '{}\n' > "$TARGET_REPO/inrepo-caps.json"
for spec in "link|$TMP_DIR/caps-link.json" "inrepo|$TARGET_REPO/inrepo-caps.json" "missing|$TMP_DIR/nope.json"; do
  name="${spec%%|*}"
  path="${spec#*|}"
  set +e
  run_record "bundle-bad-$name" --capabilities "$path" >/dev/null 2>&1
  rc=$?
  set -e
  assert_eq "3" "$rc" "capabilities $name must be rejected at setup"
  [ ! -e "$TMP_DIR/bundle-bad-$name" ] || { echo "FAIL: bundle created for rejected capabilities $name" >&2; exit 1; }
done
rm -f "$TARGET_REPO/inrepo-caps.json"
for label in 'a b' '../x' "$(printf 'l%.0s' $(seq 1 70))" 'x;y'; do
  set +e
  run_record bundle-bad-label --host-label "$label" >/dev/null 2>&1
  rc=$?
  set -e
  assert_eq "3" "$rc" "host label '$label' must be rejected"
done

LEAK_KEY="sk-test-key-0123456789" # gitleaks:allow
set +e
out="$(ANTHROPIC_API_KEY="$LEAK_KEY" STUB_LEAK="$LEAK_KEY" run_record bundle-secret 2>&1)"
rc=$?
set -e
assert_eq "4" "$rc" "a key printed into the bundle must fail loud"
case "$out" in *"$LEAK_KEY"*) echo "FAIL: the secret value was printed" >&2; exit 1 ;; esac
case "$out" in *run-result.json*) ;; *) echo "FAIL: leaking file name not reported" >&2; exit 1 ;; esac
assert_eq "run-result.json" "$(jq -r '.secret_findings[0]' "$TMP_DIR/bundle-secret/manifest.json")" "manifest lists the leaking file"
if grep -rqF "$LEAK_KEY" "$TMP_DIR/bundle-secret/manifest.json"; then
  echo "FAIL: manifest contains the secret value" >&2
  exit 1
fi

set +e
ANTHROPIC_API_KEY="$LEAK_KEY" run_record bundle-nosecret >/dev/null 2>&1
rc=$?
set -e
assert_eq "0" "$rc" "a set but unleaked key must not fail the run"
assert_eq "[]" "$(jq -c .secret_findings "$TMP_DIR/bundle-nosecret/manifest.json")" "no findings when nothing leaked"

ESC_KEY='sk-ab"cd\ef12345'
ESC_JSON='sk-ab\"cd\\ef12345'
set +e
out="$(ANTHROPIC_API_KEY="$ESC_KEY" STUB_LEAK="$ESC_JSON" run_record bundle-escaped 2>&1)"
rc=$?
set -e
assert_eq "4" "$rc" "a key that appears JSON-escaped in the bundle must be found"

set +e
out="$(ANTHROPIC_API_KEY="$LEAK_KEY" STUB_UNREADABLE=1 run_record bundle-unreadable 2>&1)"
rc=$?
set -e
chmod -R u+rw "$TMP_DIR/bundle-unreadable" 2>/dev/null || true
assert_eq "4" "$rc" "an unreadable bundle file must fail the secret scan loudly, not pass silently"
case "$out" in *"$LEAK_KEY"*) echo "FAIL: the secret value was printed" >&2; exit 1 ;; esac

echo "test-record-run.sh: all assertions passed"
