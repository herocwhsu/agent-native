#!/usr/bin/env bash
set -euo pipefail

docker_toolchain_channel() {
  local toolchain_file="${1:?toolchain file required}"
  if [ ! -f "$toolchain_file" ]; then
    echo "error: missing $toolchain_file" >&2
    return 1
  fi
  local channel
  channel="$(awk -F'=' '/^[[:space:]]*channel[[:space:]]*=/{gsub(/["[:space:]]/, "", $2); print $2; exit}' "$toolchain_file")"
  if [ -z "$channel" ]; then
    echo "error: could not parse toolchain channel from $toolchain_file" >&2
    return 1
  fi
  printf '%s\n' "$channel"
}

docker_target_volume() {
  local repo_root="${1:?repo root required}"
  local hash
  if command -v shasum >/dev/null 2>&1; then
    hash="$(printf '%s' "$repo_root" | shasum -a 256 | cut -c1-12)"
  elif command -v sha256sum >/dev/null 2>&1; then
    hash="$(printf '%s' "$repo_root" | sha256sum | cut -c1-12)"
  else
    hash="$(printf '%s' "$repo_root" | cksum | awk '{print $1}')"
  fi
  printf 'agent-native-target-%s\n' "$hash"
}

runner_doctor() {
  local repo_root="${REPO_ROOT:-$(pwd)}"
  local channel
  channel="$(docker_toolchain_channel "$repo_root/rust-toolchain.toml")"
  local image="rust:${channel}-bookworm"
  local target_vol
  target_vol="$(docker_target_volume "$repo_root")"

  if ! command -v docker >/dev/null 2>&1; then
    echo "error: 'docker' CLI not found in PATH" >&2
    return 1
  fi
  if ! docker info >/dev/null 2>&1; then
    echo "error: docker daemon is not reachable" >&2
    return 1
  fi
  echo "runner=docker"
  echo "image=$image"
  echo "cargo_cache_volume=agent-native-cargo-cache"
  echo "target_volume=$target_vol"
}

runner_exec() {
  local repo_root="${REPO_ROOT:-$(pwd)}"
  local channel
  channel="$(docker_toolchain_channel "$repo_root/rust-toolchain.toml")"
  local image="rust:${channel}-bookworm"
  local target_vol
  target_vol="$(docker_target_volume "$repo_root")"

  docker run --rm \
    -v "$repo_root:/workspace" \
    -w /workspace \
    -v agent-native-cargo-cache:/usr/local/cargo/registry \
    -v "$target_vol:/target" \
    -e CARGO_TARGET_DIR=/target \
    "$image" \
    cargo "$@"
}
