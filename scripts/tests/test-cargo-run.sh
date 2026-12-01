#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
CARGO_RUN="$REPO_ROOT/scripts/cargo-run.sh"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

mkdir -p "$TMP_DIR/runners"

cat >"$TMP_DIR/runners/rustup.sh" <<'EOF'
runner_doctor() {
  printf 'DOCTOR:rustup:%s\n' "$CARGO_SELECTED_RUNNER"
}
runner_exec() {
  printf 'EXEC:rustup'
  for arg in "$@"; do
    printf '|%s' "$arg"
  done
  printf '\n'
}
EOF

cat >"$TMP_DIR/runners/docker.sh" <<'EOF'
runner_doctor() {
  printf 'DOCTOR:docker:%s\n' "$CARGO_SELECTED_RUNNER"
}
runner_exec() {
  printf 'EXEC:docker'
  for arg in "$@"; do
    printf '|%s' "$arg"
  done
  printf '\n'
}
EOF

cat >"$TMP_DIR/direct-mock.sh" <<'EOF'
runner_doctor() {
  printf 'DIRECT_DOCTOR:%s\n' "$CARGO_SELECTED_RUNNER"
}
runner_exec() {
  printf 'DIRECT_EXEC:%s\n' "$*"
}
EOF

assert_eq() {
  local expected="$1"
  local actual="$2"
  local msg="$3"
  if [ "$expected" != "$actual" ]; then
    echo "FAIL: $msg (expected='$expected', actual='$actual')" >&2
    exit 1
  fi
}

# 1. Default runner resolves to rustup when CARGO_RUNNER is unset
out="$(env -u CARGO_RUNNER CARGO_RUNNERS_DIR="$TMP_DIR/runners" "$CARGO_RUN" check)"
assert_eq "EXEC:rustup|check" "$out" "default runner should be rustup"

# 2. CARGO_RUNNER=docker selects docker runner
out="$(CARGO_RUNNER=docker CARGO_RUNNERS_DIR="$TMP_DIR/runners" "$CARGO_RUN" check)"
assert_eq "EXEC:docker|check" "$out" "CARGO_RUNNER=docker should select docker"

# 3. --runner docker overrides CARGO_RUNNER=rustup
out="$(CARGO_RUNNER=rustup CARGO_RUNNERS_DIR="$TMP_DIR/runners" "$CARGO_RUN" --runner docker check)"
assert_eq "EXEC:docker|check" "$out" "--runner docker should override CARGO_RUNNER=rustup"

# 4. Arguments containing spaces and flags are forwarded verbatim
out="$(CARGO_RUNNERS_DIR="$TMP_DIR/runners" "$CARGO_RUN" test -p agent-core -- --nocapture "my test")"
assert_eq "EXEC:rustup|test|-p|agent-core|--|--nocapture|my test" "$out" "arguments with spaces should forward verbatim"

# 5. doctor subcommand calls runner_doctor instead of runner_exec
out="$(CARGO_RUNNERS_DIR="$TMP_DIR/runners" "$CARGO_RUN" doctor)"
assert_eq "DOCTOR:rustup:rustup" "$out" "doctor subcommand should call runner_doctor"

# 6. CARGO_RUNNER_SCRIPT direct DI override works
out="$(CARGO_RUNNER_SCRIPT="$TMP_DIR/direct-mock.sh" "$CARGO_RUN" doctor)"
assert_eq "DIRECT_DOCTOR:rustup" "$out" "CARGO_RUNNER_SCRIPT override should work"

# 7. Unknown runner fails loud with non-zero exit code
set +e
err_out="$(CARGO_RUNNERS_DIR="$TMP_DIR/runners" "$CARGO_RUN" --runner nonexistent check 2>&1)"
rc=$?
set -e
if [ "$rc" -eq 0 ]; then
  echo "FAIL: unknown runner should fail non-zero" >&2
  exit 1
fi
case "$err_out" in
  *"unknown cargo runner 'nonexistent'"*) ;;
  *)
    echo "FAIL: unexpected error message for unknown runner: $err_out" >&2
    exit 1
    ;;
esac

# 8. docker.sh parses rust-toolchain.toml and computes distinct named target volumes per path
# shellcheck source=/dev/null
source "$REPO_ROOT/scripts/runners/docker.sh"
channel="$(docker_toolchain_channel "$REPO_ROOT/rust-toolchain.toml")"
assert_eq "1.100.1" "$channel" "docker_toolchain_channel should parse 1.100.1"

vol_a="$(docker_target_volume "/tmp/worktree-a")"
vol_b="$(docker_target_volume "/tmp/worktree-b")"
if [ -z "$vol_a" ] || [ "$vol_a" = "$vol_b" ]; then
  echo "FAIL: docker_target_volume should produce non-empty distinct volume names ($vol_a vs $vol_b)" >&2
  exit 1
fi
case "$vol_a" in
  agent-native-target-*) ;;
  *)
    echo "FAIL: unexpected volume prefix: $vol_a" >&2
    exit 1
    ;;
esac

echo "test-cargo-run.sh: all 8 assertions passed"
