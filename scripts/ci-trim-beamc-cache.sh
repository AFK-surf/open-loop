#!/bin/sh
# Keep the beamc object cache (`beamc --cache-dir`, saved in the `server-v1-*` Actions cache) to what one build
# uses, so the saved cache stops growing with every main push.
#
# beamc's cache is content-addressed and never evicts: every build whose sources changed stores a new
# whole-program object, a new executable object and a new linked executable (tens of MB each) beside the older
# ones, and restoring the newest entry, building and saving again carried all of them forward. `mark` runs right
# after the restore and before the build; `trim` runs after the build and before the save, and deletes every
# file in the cache that this run neither read nor wrote. "Read" is the file's access time: `mark` sets the
# restored files' atime to 2000-01-01, and any read (relatime updates an atime older than the mtime) moves it to
# now; "written" is an mtime newer than `mark`. Pack segments (`packs/*.pack`) are read whole by every build, so they stay.
#
#   sh scripts/ci-trim-beamc-cache.sh mark <state-dir> <cache-dir>...
#   sh scripts/ci-trim-beamc-cache.sh trim <state-dir> <cache-dir>... [--report <path>...]
#   sh scripts/ci-trim-beamc-cache.sh --self-test
#
# `--report` paths are only measured (the other directories of the same Actions cache). Fail-open: when `mark`
# did not run, or this filesystem does not update access times (a probe file in each cache directory says),
# `trim` deletes nothing; nor in a directory none of whose files this run read or wrote (beamc did not run
# against it), which would otherwise be saved empty and make the next build cold. It always exits 0: a trimming problem never fails the job, at worst the next run
# rebuilds what is missing. POSIX sh (find -neweram, touch -a -t).
set -u

# Temporary ceiling on pack segments until beamc can evict pack entries itself (an upstream `beamc cache gc`):
# a build that compiles reads every segment whole, so the trim above keeps them and they only grow (2.1 GB in
# open-loop). Above this many MB a directory's packs/ go, and the next compiling build runs without them
# (measured: no slower in open-loop, +11 s in Kozo). Delete this ceiling once the upstream command is used.
PACKS_MAX_MB=${TRIM_PACKS_MAX_MB:-512}

warn() { echo "::warning title=beamc cache trim::$*"; }

kb() { # PATH... -> total KiB of the existing ones
  for p in "$@"; do [ -e "$p" ] && du -sk "$p"; done 2>/dev/null | awk '{ s += $1 } END { print s + 0 }'
}

mb() { awk -v k="$1" 'BEGIN { printf "%.1f MB", k / 1024 }'; }

mark() {
  state=$1
  shift
  mkdir -p "$state" || { warn "cannot create $state"; return 0; }
  rm -f "$state/ref" "$state/now" "$state/marked" "$state/atime-ok"
  # Every access time set below is older than `ref`; every access during the build is newer. A file written
  # during the build is newer than `now`.
  touch -t 200101010000 "$state/ref" && touch "$state/now" || { warn "cannot create the reference files"; return 0; }
  ok=1
  for dir in "$@"; do
    [ -d "$dir" ] || continue
    probe="$dir/.trim-atime-probe"
    if printf x > "$probe" && touch -a -t 200001010000 "$probe" && cat "$probe" > /dev/null \
      && [ -n "$(find "$probe" -neweram "$state/ref" 2>/dev/null)" ]; then
      :
    else
      ok=0
    fi
    rm -f "$probe"
    find "$dir" -type f -exec touch -a -t 200001010000 {} + || ok=0
    echo "beamc cache $dir: restored $(find "$dir" -type f | wc -l | tr -d ' ') files, $(mb "$(kb "$dir")")"
  done
  if [ "${TRIM_NO_ATIME:-0}" = 1 ]; then ok=0; fi
  [ "$ok" = 1 ] && : > "$state/atime-ok"
  : > "$state/marked"
}

trim() {
  state=$1
  shift
  dirs=""
  report=0
  for a in "$@"; do
    if [ "$a" = "--report" ]; then report=1; continue; fi
    if [ "$report" = 1 ]; then
      echo "cached $a: $(mb "$(kb "$a")")"
      continue
    fi
    dirs="$dirs
$a"
  done
  if [ ! -f "$state/marked" ]; then
    warn "mark did not run before the build: nothing trimmed"
    return 0
  fi
  if [ ! -f "$state/atime-ok" ]; then
    warn "this filesystem did not update access times: nothing trimmed"
    return 0
  fi
  old_ifs=$IFS
  IFS='
'
  set -f
  for dir in $dirs; do
    IFS=$old_ifs
    set +f
    [ -n "$dir" ] && [ -d "$dir" ] || continue
    before=$(kb "$dir")
    if [ -n "$(find "$dir" -type f | head -n 1)" ] \
      && [ -z "$(find "$dir" -type f \( -neweram "$state/ref" -o -newer "$state/now" \) | head -n 1)" ]; then
      echo "::notice title=beamc cache trim::no file of $dir was read or written by this run (beamc did not use it): nothing trimmed"
      continue
    fi
    list="$state/unused"
    find "$dir" -type f ! -neweram "$state/ref" ! -newer "$state/now" > "$list" 2>/dev/null
    n=$(grep -c . "$list")
    gone=0
    if [ "$n" -gt 0 ]; then
      gone=$(tr '\n' '\0' < "$list" | xargs -0 du -k 2>/dev/null | awk '{ s += $1 } END { print s + 0 }')
      tr '\n' '\0' < "$list" | xargs -0 rm -f
      find "$dir" -mindepth 1 -type d -empty -delete 2>/dev/null
    fi
    packs=$(kb "$dir/packs")
    if [ "$packs" -gt $((PACKS_MAX_MB * 1024)) ]; then
      rm -rf "$dir/packs"
      echo "::notice title=beamc cache trim::$dir/packs was $(mb "$packs"), above the $PACKS_MAX_MB MB ceiling: deleted (the next compiling build runs without packs)"
    fi
    after=$(kb "$dir")
    files=$(find "$dir" -type f | wc -l | tr -d ' ')
    packs=$(kb "$dir/packs")
    echo "beamc cache $dir: $(mb "$before") -> $(mb "$after") (deleted $n files this build did not use, $(mb "$gone"); kept $files files, packs $(mb "$packs"))"
  done
  IFS=$old_ifs
  set +f
  return 0
}

self_test() {
  work=$(mktemp -d "${TMPDIR:-/tmp}/ci-trim-beamc-cache.XXXXXX") || exit 1
  trap 'rm -rf "$work"' EXIT
  me=$0
  failures=0
  fail() { echo "FAIL $*"; failures=$((failures + 1)); }
  setup() {
    rm -rf "$work/c" "$work/s"
    mkdir -p "$work/c/ab" "$work/c/cd" "$work/c/packs"
    echo used > "$work/c/ab/used.o"
    echo stale > "$work/c/cd/stale.o"
    echo seg > "$work/c/packs/code-1.pack"
  }
  build() { # what a build does between mark and trim
    cat "$work/c/ab/used.o" "$work/c/packs/code-1.pack" > /dev/null
    mkdir -p "$work/c/ef" && echo new > "$work/c/ef/new.o"
  }
  # 1. the stale object goes, its emptied shard directory too; read, new and pack files stay.
  setup
  sh "$me" mark "$work/s" "$work/c" > /dev/null
  if [ ! -f "$work/s/atime-ok" ]; then
    echo "SKIP access-time cases: this filesystem does not update access times"
  else
    build
    sh "$me" trim "$work/s" "$work/c" --report "$work/c/packs" > "$work/out"
    [ -f "$work/c/ab/used.o" ] || fail "a file the build read was deleted"
    [ -f "$work/c/ef/new.o" ] || fail "a file the build wrote was deleted"
    [ -f "$work/c/packs/code-1.pack" ] || fail "a pack segment the build read was deleted"
    [ ! -e "$work/c/cd/stale.o" ] || fail "an unused object was kept"
    [ ! -e "$work/c/cd" ] || fail "an emptied shard directory was kept"
    [ ! -e "$work/c/.trim-atime-probe" ] || fail "the probe file was left in the cache"
    grep -q "deleted 1 files" "$work/out" || fail "the report does not count the deleted file: $(cat "$work/out")"
    grep -q "^cached $work/c/packs: " "$work/out" || fail "--report path not measured"
    # 2. a second build over the trimmed cache uses all of it: nothing more goes.
    sh "$me" mark "$work/s" "$work/c" > /dev/null
    build
    sh "$me" trim "$work/s" "$work/c" > "$work/out"
    grep -q "deleted 0 files" "$work/out" || fail "a second identical build trimmed: $(cat "$work/out")"
  fi
  # 3. fail-open: no mark, or no access times: nothing deleted, exit 0.
  setup
  rm -rf "$work/s"
  sh "$me" trim "$work/s" "$work/c" > "$work/out" || fail "trim without mark failed"
  [ -f "$work/c/cd/stale.o" ] || fail "trim without mark deleted"
  grep -q "mark did not run" "$work/out" || fail "trim without mark did not warn"
  setup
  TRIM_NO_ATIME=1 sh "$me" mark "$work/s" "$work/c" > /dev/null
  sh "$me" trim "$work/s" "$work/c" > "$work/out" || fail "trim without access times failed"
  [ -f "$work/c/cd/stale.o" ] || fail "trim without access times deleted"
  grep -q "did not update access times" "$work/out" || fail "trim without access times did not warn"
  # 4. beamc never touched the cache this run: nothing deleted, a notice.
  setup
  sh "$me" mark "$work/s" "$work/c" > /dev/null
  if [ -f "$work/s/atime-ok" ]; then
    sh "$me" trim "$work/s" "$work/c" > "$work/out" || fail "trim of an untouched cache failed"
    [ -f "$work/c/cd/stale.o" ] && [ -f "$work/c/ab/used.o" ] || fail "trim of an untouched cache deleted"
    grep -q "was read or written by this run" "$work/out" || fail "trim of an untouched cache did not notice"
  fi
  # 5. the pack ceiling: above it packs/ goes, below it stays, without packs/ nothing happens.
  if [ -f "$work/s/atime-ok" ]; then
    setup
    dd if=/dev/zero of="$work/c/packs/code-1.pack" bs=1024 count=2048 2> /dev/null
    sh "$me" mark "$work/s" "$work/c" > /dev/null
    build
    TRIM_PACKS_MAX_MB=1 sh "$me" trim "$work/s" "$work/c" > "$work/out"
    [ ! -e "$work/c/packs" ] || fail "packs above the ceiling were kept"
    grep -q "above the 1 MB ceiling" "$work/out" || fail "no notice for packs above the ceiling"
    [ -f "$work/c/ab/used.o" ] || fail "the pack ceiling deleted an object"
    setup
    sh "$me" mark "$work/s" "$work/c" > /dev/null
    build
    TRIM_PACKS_MAX_MB=1 sh "$me" trim "$work/s" "$work/c" > "$work/out"
    [ -f "$work/c/packs/code-1.pack" ] || fail "packs below the ceiling were deleted"
    setup
    rm -rf "$work/c/packs"
    sh "$me" mark "$work/s" "$work/c" > /dev/null
    cat "$work/c/ab/used.o" > /dev/null
    TRIM_PACKS_MAX_MB=1 sh "$me" trim "$work/s" "$work/c" > "$work/out" || fail "trim without packs failed"
    grep -q "ceiling" "$work/out" && fail "a notice without packs"
  fi
  # 6. a cache miss (no directory) and a missing --report path are fine.
  sh "$me" mark "$work/s" "$work/none" > /dev/null || fail "mark of a missing directory failed"
  sh "$me" trim "$work/s" "$work/none" --report "$work/none2" > /dev/null || fail "trim of a missing directory failed"
  echo "ci-trim-beamc-cache self-test: $([ "$failures" -eq 0 ] && echo ok || echo FAILED)"
  return "$failures"
}

case "${1:-}" in
  mark) [ $# -ge 2 ] && { shift; mark "$@"; } ;;
  trim) [ $# -ge 2 ] && { shift; trim "$@"; } ;;
  --self-test) self_test; exit $? ;;
  *) warn "usage: ci-trim-beamc-cache.sh mark|trim <state-dir> <cache-dir>... | --self-test" ;;
esac
exit 0
