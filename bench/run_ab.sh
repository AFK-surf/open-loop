#!/usr/bin/env bash
# Alternate two Open Loop executables on the same Linux machine.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [ "$#" -ne 2 ]; then
  echo "usage: $0 OLD_BINARY NEW_BINARY" >&2
  exit 2
fi
old=$(realpath -- "$1")
new=$(realpath -- "$2")
if [ ! -x "$old" ] || [ ! -x "$new" ]; then
  echo "run_ab: both binaries must be executable" >&2
  exit 2
fi
work="${BENCH_AB_WORK:-$(mktemp -d "${TMPDIR:-/tmp}/open-loop-ab.XXXXXXXX")}"
mkdir -p "$work"
work=$(realpath -- "$work")
echo "A/B workspace: $work"

stop_run() {
  kill -TERM "$runner" 2>/dev/null || true
  wait "$runner" || true
  exit "$1"
}

for round in 1 2; do
  for variant in old new; do
    run="$work/$variant-$round"
    mkdir "$run"
    status=0
    BENCH_WORK="$run" BENCH_STAGES=ha_mini OPEN_LOOP_BIN="${!variant}" \
      timeout --foreground "${BENCH_AB_TIMEOUT:-260s}" bash "$HERE/bench.sh" stages \
      > "$run/run.log" 2>&1 &
    runner=$!
    trap 'stop_run 130' INT
    trap 'stop_run 143' TERM
    wait "$runner" || status=$?
    trap - INT TERM
    printf '\n%s round %s (exit %s)\n' "$variant" "$round" "$status"
    if [ "$status" -ne 0 ]; then
      tail -40 "$run/run.log" >&2
      exit "$status"
    fi
    grep -E '^== |^autonomous:' "$run/run.log"
  done
done
tar -C "$work" -czf "$work/bench-ab.tgz" --exclude='s3trace.jsonl' old-1 new-1 old-2 new-2
echo "$work/bench-ab.tgz"
