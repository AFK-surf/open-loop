#!/bin/sh
# Best-effort pruning of the rolling main-branch build caches (`server-v1-*`): for every key prefix, keep the
# newest <keep> entries saved on refs/heads/main and delete the older ones.
#
# Every main push that changes server sources saves a fresh `server-v1-*` key and nothing deleted the superseded
# ones, so they piled up to the 10 GB Actions cache quota and started evicting the toolchain caches every run
# needs. Restores only read the newest entry of a prefix (the second one kept is a fallback for a run that
# restored it just before this delete). Taken from AFK-surf/zan `.github/scripts/ci-prune-caches.sh`.
#
#   sh scripts/ci-prune-caches.sh [--dry-run] <deadline-epoch> <keep> <prefix>...
#
# Each prefix must be specific enough to never reach another cache's keys (`server-v1-Linux-<otp>-<gleam>-` stops
# before the manifest hash, so entries left behind by a manifest or beamc change are pruned too). Keys are
# matched as literal prefixes; a prefix outside [A-Za-z0-9._-] or shorter than 8 bytes is skipped.
#
# Environment: GH_TOKEN (actions: write on main), GITHUB_REPOSITORY, GITHUB_REF. It deletes only when GITHUB_REF is
# refs/heads/main, without --dry-run and PRUNE_DRY_RUN=1; anywhere else (pull requests, tags) it only lists what it
# would delete, so pull requests exercise it on every runner OS with no writes. Before each `gh` call it stops once
# fewer than 4 s are left before <deadline-epoch>, and caps the call at PRUNE_CALL_TIMEOUT seconds (default 8) or
# the time left minus 2 s. It always exits 0: a failing or hanging `gh` can never fail or stall the job. POSIX sh
# (Linux, macOS, and Git Bash on Windows; macOS runners have no coreutils `timeout`).
set -u

warn() { echo "::warning title=Cache prune::$*"; }

dry=0
if [ "${1:-}" = "--dry-run" ]; then
  dry=1
  shift
fi
if [ $# -lt 3 ]; then
  warn "usage: ci-prune-caches.sh [--dry-run] <deadline-epoch> <keep> <prefix>..."
  exit 0
fi
deadline=$1
keep=$2
shift 2
case "$deadline" in '' | *[!0-9]*) warn "deadline '$deadline' is not an epoch"; exit 0 ;; esac
case "$keep" in '' | *[!0-9]*) warn "keep '$keep' is not a number"; exit 0 ;; esac
if [ "$keep" -lt 1 ]; then
  warn "keep must be at least 1 (got $keep); nothing pruned"
  exit 0
fi
repo=${GITHUB_REPOSITORY:-}
if [ -z "$repo" ]; then
  warn "GITHUB_REPOSITORY is not set; nothing pruned"
  exit 0
fi
ref=refs/heads/main
if [ "${GITHUB_REF:-}" != "$ref" ] || [ "${PRUNE_DRY_RUN:-0}" = 1 ]; then
  dry=1
fi
call_cap=${PRUNE_CALL_TIMEOUT:-8}
case "$call_cap" in '' | *[!0-9]*) call_cap=8 ;; esac

tmp=$(mktemp -d 2>/dev/null || mktemp -d -t prune) || { warn "mktemp failed"; exit 0; }
trap 'rm -rf "$tmp"' EXIT

# Runs "$@" for at most $budget seconds, output as given by the caller. The watcher writes nowhere, so its sleep
# never holds the caller's output open.
bounded() {
  "$@" &
  b_pid=$!
  (sleep "$budget"; kill "$b_pid") >/dev/null 2>&1 &
  b_watch=$!
  wait "$b_pid"
  b_rc=$?
  { kill "$b_watch"; wait "$b_watch"; } >/dev/null 2>&1
  return "$b_rc"
}

# Sets $budget for the next call: the seconds left before the deadline minus a 2 s margin, at most $call_cap.
# Fails once fewer than 4 s are left.
call_budget() {
  budget=$(( deadline - $(date +%s) ))
  if [ "$budget" -lt 4 ]; then
    echo "::notice title=Cache prune stopped::${budget}s left before the step budget; the next main run prunes the rest"
    return 1
  fi
  budget=$(( budget - 2 ))
  [ "$budget" -gt "$call_cap" ] && budget=$call_cap
  return 0
}

[ "$dry" = 1 ] && echo "Dry run (GITHUB_REF=${GITHUB_REF:-unset}): listing only, no deletes"
deleted=0
stopped=0
for prefix in "$@"; do
  # An empty or very short prefix would match unrelated caches; other bytes would need URL encoding.
  if [ "${#prefix}" -lt 8 ]; then
    warn "prefix '$prefix' is too short; skipped"
    continue
  fi
  case "$prefix" in *[!A-Za-z0-9._-]*) warn "prefix '$prefix' has bytes outside [A-Za-z0-9._-]; skipped"; continue ;; esac
  call_budget || { stopped=1; break; }
  if ! bounded gh api --paginate \
      "repos/${repo}/actions/caches?ref=${ref}&key=${prefix}&per_page=100" \
      --jq '.actions_caches[] | "\(.created_at) \(.id) \(.size_in_bytes) \(.key)"' \
      > "$tmp/list" 2> "$tmp/err"; then
    warn "listing ${prefix} failed: $(tr '\n' ' ' < "$tmp/err")"
    continue
  fi
  # Newest first: created_at is ISO 8601 UTC, so it sorts as text. The API matches `key` as a prefix; check again.
  : > "$tmp/old"
  n=0
  sort -r "$tmp/list" > "$tmp/sorted"
  while read -r created id size key; do
    case "$key" in "$prefix"*) ;; *) continue ;; esac
    case "$id$size" in '' | *[!0-9]*) continue ;; esac
    n=$(( n + 1 ))
    [ "$n" -gt "$keep" ] && echo "$id $size $created $key" >> "$tmp/old"
  done < "$tmp/sorted"
  old=$(grep -c . "$tmp/old")
  echo "${prefix}: ${n} on ${ref}, ${old} beyond the newest ${keep}"
  while read -r id size created key; do
    mb=$(( size / 1048576 ))
    if [ "$dry" = 1 ]; then
      echo "  would delete ${id} (${mb} MB, ${created}) ${key}"
      continue
    fi
    call_budget || { stopped=1; break; }
    # A concurrent run may have deleted it already (404): keep going either way.
    if bounded gh api -X DELETE "repos/${repo}/actions/caches/${id}" > /dev/null 2> "$tmp/err"; then
      echo "  deleted ${id} (${mb} MB, ${created}) ${key}"
      deleted=$(( deleted + size ))
    else
      echo "  could not delete ${id} (${mb} MB) ${key}: $(tr '\n' ' ' < "$tmp/err")"
    fi
  done < "$tmp/old"
  [ "$stopped" = 1 ] && break
done
echo "Pruned $(( deleted / 1048576 )) MB of ${ref} caches"
exit 0
