#!/usr/bin/env bash
# Fail-fast parallel CI lanes on a single runner:
#   server: gleam format, build (--warnings-as-errors), test, single-file beamc executable
#           (embedding ui lane's wasm32 web bundle), and empty-dir smoke test
#   ui:     zero hand-rolled Glass::liquid, pionc fmt, check, test (loop_core + loop_ui
#           Apple UI gate), wasm32 web build + 100% import check, open_loop.js syntax check
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LANE_DIR="${RUNNER_TEMP:-${TMPDIR:-/tmp}}/open-loop-ci-lanes-$$"

step() { echo "[${SECONDS}s] $*"; "$@"; }

server_lane() {
  (
    cd "$ROOT/server"
    step gleam format --check src test
    step gleam build --warnings-as-errors
    step gleam test
  )
  if [ -n "${OPEN_LOOP_LANE_WEB:-}" ]; then
    OPEN_LOOP_WEB_DIR="$OPEN_LOOP_LANE_WEB" \
      OPEN_LOOP_WEB_READY_FILE="$OPEN_LOOP_LANE_WEB.ready" \
      step bash "$ROOT/scripts/build-server-beamc.sh"
  else
    step bash "$ROOT/scripts/build-server-beamc.sh"
  fi
  step bash "$ROOT/scripts/smoke-beamc.sh"
  step bash "$ROOT/scripts/e2e-live.sh"
}

ui_lane() {
  local web_out="${OPEN_LOOP_LANE_WEB:-$LANE_DIR/web}"
  step bash "$ROOT/scripts/fetch-pion.sh"
  # shellcheck source=scripts/pion-env.sh
  source "$ROOT/scripts/pion-env.sh"
  export PION_CACHE_DIR="${PION_CACHE_DIR:-$HOME/.cache/open-loop/cas}"

  if grep -rn "Glass::liquid" "$ROOT/ui/"; then
    echo "ui_lane: hand-rolled Glass::liquid is forbidden (use packages/lg)" >&2
    return 1
  fi
  step "$PIONC" fmt --check "$ROOT/ui"
  step "$PIONC" check --locked "$ROOT/ui"
  step "$PIONC" test --locked --only-pkg "$ROOT/ui/packages/loop_core"
  step "$PIONC" test --locked --only-pkg "$ROOT/ui/packages/loop_ui"
  step node --check "$ROOT/ui/packages/loop_web/web/open_loop.js"
  step bash "$ROOT/scripts/build-web.sh" "$web_out"
  if [ -n "${OPEN_LOOP_LANE_WEB:-}" ]; then
    touch "$OPEN_LOOP_LANE_WEB.ready"
  fi
}

kill_tree() {
  local child
  for child in $(pgrep -P "$1" 2>/dev/null); do
    kill_tree "$child"
  done
  kill -TERM "$1" 2>/dev/null || true
}

lane_main() {
  SECONDS=0
  trap 'rc=$?; if [ "$LANE_NAME" = ui ] && [ "$rc" -ne 0 ] && [ -n "${OPEN_LOOP_LANE_WEB:-}" ] && [ ! -f "$OPEN_LOOP_LANE_WEB.ready" ]; then touch "$OPEN_LOOP_LANE_WEB.failed"; fi; echo "$rc" > "$LANE_DIR/$LANE_NAME.rc"; echo "$LANE_NAME ${SECONDS}s rc=$rc" > "$LANE_DIR/$LANE_NAME.timing"' EXIT
  "$1"
}

run_lanes() {
  export ROOT LANE_DIR
  export -f lane_main step
  rm -rf "$LANE_DIR"
  mkdir -p "$LANE_DIR"
  declare -A lane_of=()
  local name fn enabled
  while [ "$#" -gt 0 ]; do
    name="$1" fn="$2" enabled="$3"
    shift 3
    if [ "$enabled" != "true" ]; then
      echo "skipped" > "$LANE_DIR/$name.status"
      continue
    fi
    LANE_NAME="$name" bash -euo pipefail -c 'lane_main "$0"' "$fn" > "$LANE_DIR/$name.log" 2>&1 &
    lane_of[$!]="$name"
  done

  local fail=0 done_pid st rc pid
  while [ "${#lane_of[@]}" -gt 0 ]; do
    if wait -n -p done_pid "${!lane_of[@]}"; then st=0; else st=$?; fi
    name="${lane_of[$done_pid]}"
    unset "lane_of[$done_pid]"
    rc="$(cat "$LANE_DIR/$name.rc" 2>/dev/null || echo missing)"
    if [ "$st" -eq 0 ] && [ "$rc" = "0" ]; then
      echo "passed" > "$LANE_DIR/$name.status"
      continue
    fi
    echo "failed" > "$LANE_DIR/$name.status"
    echo "::error title=${name} lane failed::wait status ${st}, rc file ${rc}"
    fail=1
    for pid in "${!lane_of[@]}"; do
      echo "cancelled" > "$LANE_DIR/${lane_of[$pid]}.status"
      kill_tree "$pid"
    done
    for pid in "${!lane_of[@]}"; do
      wait "$pid" 2>/dev/null || true
    done
    lane_of=()
  done

  for f in "$LANE_DIR"/*.status; do
    name="$(basename "$f" .status)"
    echo "::group::${name} lane: $(cat "$f")"
    if [ -f "$LANE_DIR/$name.log" ]; then cat "$LANE_DIR/$name.log"; fi
    if [ -f "$LANE_DIR/$name.timing" ]; then cat "$LANE_DIR/$name.timing"; fi
    echo "::endgroup::"
  done
  return "$fail"
}

self_test() {
  local failures=0 start elapsed
  pass_fast() { echo ok; }
  pass_slow() { sleep 1; echo ok; }
  fail_fast() { echo boom >&2; false; echo "unreachable"; }
  hang() { sleep 30; }
  fail_in_pipe() { false | cat; }
  export -f pass_fast pass_slow fail_fast hang fail_in_pipe
  check() {
    local label="$1" want="$2"
    shift 2
    local got=0
    if ( run_lanes "$@" ) > "$LANE_DIR.selftest.log" 2>&1; then got=0; else got=1; fi
    if [ "$got" = "$want" ]; then echo "PASS $label"; else echo "FAIL $label (exit $got, want $want)"; cat "$LANE_DIR.selftest.log"; failures=$((failures + 1)); fi
  }
  check "both lanes pass" 0 server pass_fast true ui pass_slow true
  check "skipped lanes pass" 0 server pass_fast false ui pass_fast false
  check "set -e inside a lane fails it" 1 server fail_fast true ui pass_fast true
  check "pipefail inside a lane fails it" 1 server pass_fast true ui fail_in_pipe true
  start=$(date +%s)
  check "first failure cancels a hanging lane" 1 server hang true ui fail_fast true
  elapsed=$(( $(date +%s) - start ))
  if [ "$elapsed" -le 10 ]; then echo "PASS fail-fast took ${elapsed}s"; else echo "FAIL fail-fast took ${elapsed}s"; failures=$((failures + 1)); fi
  if grep -q unreachable "$LANE_DIR.selftest.log"; then echo "FAIL lane continued after an error"; failures=$((failures + 1)); fi
  rm -rf "$LANE_DIR" "$LANE_DIR.selftest.log"
  echo "ci-lanes self-test: $([ "$failures" -eq 0 ] && echo ok || echo FAILED)"
  return "$failures"
}

if [ "${1:-}" = "--self-test" ]; then
  self_test
  exit $?
fi

export -f server_lane ui_lane
only="${1:-}"
case "$only" in
  "" | server | ui) ;;
  *) echo "usage: ci-lanes.sh [server|ui|--self-test]" >&2; exit 2 ;;
esac
server=true ui=true
if [ "$only" = ui ]; then server=false; fi
if [ "$only" = server ]; then ui=false; fi
if [ "$server" = true ] && [ "$ui" = true ]; then export OPEN_LOOP_LANE_WEB="$LANE_DIR/web"; fi
run_lanes server server_lane "$server" ui ui_lane "$ui"
