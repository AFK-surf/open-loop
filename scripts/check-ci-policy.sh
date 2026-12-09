#!/bin/sh
# CI and version-pin policy gate (AGENTS.md §1.5 & §1.7).
set -eu
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
if [ "${1:-}" = "--self-test" ]; then
  sh "$ROOT/scripts/ci-policy/pion-check-ci-policy.sh" --self-test
else
  # The Pion CI linter checks ci.yml alone; deploy.yml is a deployment workflow
  # (main and manual runs only, 10m timeout) validated by open_loop_rules.py below.
  lint_root="$(mktemp -d)"
  mkdir -p "$lint_root/.github/workflows"
  cp "$ROOT/.github/workflows/ci.yml" "$lint_root/.github/workflows/"
  status=0
  sh "$ROOT/scripts/ci-policy/pion-check-ci-policy.sh" --default-branch main "$lint_root" || status=$?
  rm -rf "$lint_root"
  if [ "$status" != 0 ]; then exit "$status"; fi
fi
exec python3 "$ROOT/scripts/ci-policy/open_loop_rules.py" "$ROOT" "$@"
