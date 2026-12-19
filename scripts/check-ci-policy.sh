#!/bin/sh
# CI and version-pin policy gate (AGENTS.md §1.5 & §1.7).
set -eu
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LINT="$ROOT/scripts/ci-policy/pion-check-ci-policy.sh"
if [ "${1:-}" = "--self-test" ]; then
  sh "$LINT" --self-test
else
  # The org-wide gate exactly as ci.yml's `ci-policy` job runs it: every workflow, deploy.yml
  # included, at the 3-minute cap with the timing steps and no heavy cache saves from pull requests.
  sh "$LINT" --default-branch main --max-timeout 3 --forbid-pr-cache-save "$ROOT"
fi
exec python3 "$ROOT/scripts/ci-policy/open_loop_rules.py" "$ROOT" "$@"
