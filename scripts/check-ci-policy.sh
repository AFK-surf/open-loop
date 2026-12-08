#!/bin/sh
# CI and version-pin policy gate (AGENTS.md §1.5 & §1.7).
set -eu
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
if [ "${1:-}" = "--self-test" ]; then
  sh "$ROOT/scripts/ci-policy/pion-check-ci-policy.sh" --self-test
else
  sh "$ROOT/scripts/ci-policy/pion-check-ci-policy.sh" --default-branch main "$ROOT"
fi
exec python3 "$ROOT/scripts/ci-policy/open_loop_rules.py" "$ROOT" "$@"
