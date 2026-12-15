#!/usr/bin/env bash
# Sourced by the example wrappers. Every child runs under env -i with a fixed allowlist;
# only the kiro wrappers name gateway variables to pass, so the opt-in is by file.

resolve_model() {
  MODEL_VALUE=""
  if [ -n "${MODEL:-}" ]; then
    if ! [[ "$MODEL" =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$ ]]; then
      echo "invalid MODEL value" >&2
      exit 2
    fi
    MODEL_VALUE="$MODEL"
  fi
}

exec_scrubbed() {
  local pass="$1" name
  shift
  local extra=()
  for name in $pass; do
    if [ -n "${!name:-}" ]; then
      extra+=("$name=${!name}")
    fi
  done
  exec env -i \
    PATH="$PATH" \
    HOME="${HOME:-}" \
    TERM="${TERM:-xterm-256color}" \
    LANG="${LANG:-en_US.UTF-8}" \
    TARGET_REPO="$TARGET_REPO" \
    ${extra[@]+"${extra[@]}"} \
    "$@"
}

enter_target() {
  PROMPT="$(cat)"
  cd "${TARGET_REPO:?Set TARGET_REPO to your target repository path}"
  resolve_model
}

run_claude() {
  local role="$1" pass="${2:-}"
  enter_target
  local args
  case "$role" in
    code) args=(-p --permission-mode acceptEdits --allowedTools "Read,Edit,Write,Bash,Glob,Grep") ;;
    *) args=(-p --permission-mode plan) ;;
  esac
  args+=(--output-format stream-json --verbose)
  if [ -n "$MODEL_VALUE" ]; then
    args+=(--model "$MODEL_VALUE")
  fi
  exec_scrubbed "$pass" "${CLAUDE_CMD:-claude}" "${args[@]}" -- "$PROMPT"
}

run_codex_review() {
  local pass="${1:-}"
  enter_target
  local args=(exec --skip-git-repo-check -s read-only)
  if [[ " $pass " == *" OPENAI_BASE_URL "* ]] && [ -n "${OPENAI_BASE_URL:-}" ]; then
    args+=(
      -c model_provider=kiro
      -c model_providers.kiro.name=Kiro
      -c "model_providers.kiro.base_url=${OPENAI_BASE_URL}"
      -c model_providers.kiro.env_key=OPENAI_API_KEY
      -c model_providers.kiro.wire_api=responses
    )
  fi
  if [ -n "$MODEL_VALUE" ]; then
    args+=(-m "$MODEL_VALUE")
  fi
  args+=(-)
  printf '%s\n' "$PROMPT" | exec_scrubbed "$pass" "${CODEX_CMD:-codex}" "${args[@]}"
}

AGY_ALLOW_GIT='command(regex:^git (status|diff|log|show)( +(-[A-Za-z0-9]+|--stat|--name-only|--oneline|--cached|--no-color|--short|--porcelain))*$)'
AGY_ALLOW_TESTS_PY='command(regex:^(python3|python) -m (unittest|pytest)( +[A-Za-z0-9_./=-]+)*$)'
AGY_ALLOW_TESTS_PYTEST='command(regex:^pytest( +[A-Za-z0-9_./=-]+)*$)'
AGY_ALLOW_TESTS_CARGO='command(regex:^cargo (test|fmt|clippy)( +[A-Za-z0-9_./=:-]+)*$)'

run_agy() {
  local role="$1" settings
  enter_target
  local args
  case "$role" in
    code)
      MODEL_VALUE="${MODEL_VALUE:-gemini-4-hydrogen-medium}"
      settings="{\"permissions\":{\"allow\":[\"$AGY_ALLOW_GIT\",\"$AGY_ALLOW_TESTS_PY\",\"$AGY_ALLOW_TESTS_PYTEST\",\"$AGY_ALLOW_TESTS_CARGO\"]}}"
      args=(--mode accept-edits --sandbox)
      ;;
    *)
      MODEL_VALUE="${MODEL_VALUE:-gemini-4-neon-high}"
      settings="{\"permissions\":{\"allow\":[\"$AGY_ALLOW_GIT\"]}}"
      args=(--mode plan)
      ;;
  esac
  args+=(--settings "$settings" --output-format json --model "$MODEL_VALUE" --print-timeout 1200s "-p=$PROMPT")
  exec_scrubbed "" "${AGY_CMD:-agy}" "${args[@]}"
}
