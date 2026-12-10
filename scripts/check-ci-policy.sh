#!/bin/sh
# CI and version-pin policy gate (AGENTS.md §1.5 & §1.7).
set -eu
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LINT="$ROOT/scripts/ci-policy/pion-check-ci-policy.sh"
if [ "${1:-}" = "--self-test" ]; then
  sh "$LINT" --self-test
else
  # 1. The org-wide gate exactly as ci.yml's `ci-policy` job runs it: every workflow, with
  #    deploy.yml's 10-minute timeout as the cap and no heavy cache saves from pull requests.
  sh "$LINT" --default-branch main --max-timeout 10 --forbid-pr-cache-save "$ROOT"
  # 2. The Pion profile (3-minute cap) on ci.yml alone; deploy.yml is a deployment workflow
  #    (main and manual runs only, 10m timeout) validated by open_loop_rules.py below.
  lint_root="$(mktemp -d)"
  mkdir -p "$lint_root/.github/workflows"
  cp "$ROOT/.github/workflows/ci.yml" "$lint_root/.github/workflows/"
  status=0
  sh "$LINT" --default-branch main --forbid-pr-cache-save "$lint_root" || status=$?
  rm -rf "$lint_root"
  if [ "$status" != 0 ]; then exit "$status"; fi
fi
exec python3 "$ROOT/scripts/ci-policy/open_loop_rules.py" "$ROOT" "$@"
