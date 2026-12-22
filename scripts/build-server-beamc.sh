#!/usr/bin/env bash
# Compile the Gleam server, OTP applications, static crypto/asn1 NIFs, and embedded web UI
# into ONE self-contained native executable using the pinned beamc release.
set -euo pipefail

# Keep checkout paths out of the shipment and the generated boot module.
export ERL_COMPILER_OPTIONS=deterministic
export LC_ALL=C

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BEAMC_HOME="${BEAMC_CACHE_DIR:-$HOME/.cache/open-loop/beamc-v2026.12.25}"
export BEAMC_CACHE_DIR="$BEAMC_HOME"
WORK="$ROOT/server/build/native-work${OPEN_LOOP_TARGET:+-$OPEN_LOOP_TARGET}"
OUT="${OPEN_LOOP_OUT:-$ROOT/server/build/native/open-loop}"
SECONDS=0
step() { echo "[build ${SECONDS}s] $*"; }

"$ROOT/scripts/fetch-beamc.sh" > /dev/null
rm -rf "$WORK"
mkdir -p "$WORK" "$(dirname "$OUT")"

web_dir="${OPEN_LOOP_WEB_DIR:-}"
web_pid=""
if [ -z "$web_dir" ]; then
  web_dir="$ROOT/server/build/web"
  rm -rf "$web_dir"
  mkdir -p "$web_dir"
  ("$ROOT/scripts/fetch-pion.sh" > /dev/null && "$ROOT/scripts/build-web.sh" "$web_dir" > /dev/null) &
  web_pid=$!
fi

"$ROOT/scripts/build-static-nifs.sh" "$WORK/nifs" > /dev/null &
nifs_pid=$!
(cd "$ROOT/server" && gleam export erlang-shipment > /dev/null)
step "gleam export"
wait "$nifs_pid"
escript "$ROOT/server/release.escript" "$ROOT/server/build/erlang-shipment" "$WORK/nifs/beams" "$WORK/release"
step "release inputs"

if [ -n "$web_pid" ]; then wait "$web_pid"; fi
if [ -n "${OPEN_LOOP_WEB_READY_FILE:-}" ]; then
  web_failed_file="${OPEN_LOOP_WEB_READY_FILE%.ready}.failed"
  if [ ! -f "$OPEN_LOOP_WEB_READY_FILE" ]; then
    step "waiting for web build ($OPEN_LOOP_WEB_READY_FILE)"
    until [ -f "$OPEN_LOOP_WEB_READY_FILE" ]; do
      if [ -f "$web_failed_file" ]; then
        echo "build-server-beamc: web build failed ($web_failed_file)" >&2
        exit 1
      fi
      sleep 0.2
    done
  fi
fi
[ -f "$web_dir/index.html" ] || { echo "build-server-beamc: $web_dir has no index.html" >&2; exit 1; }

libcrypto="${OPEN_LOOP_LIBCRYPTO:-$(${CC:-cc} ${OPEN_LOOP_NIF_CFLAGS:-} -print-file-name=libcrypto.a)}"
if [ ! -f "$libcrypto" ]; then
  echo "build-server-beamc: no libcrypto.a (got '$libcrypto'): install OpenSSL static library or set OPEN_LOOP_LIBCRYPTO" >&2
  exit 1
fi
crypto_libs=("$libcrypto")
if [ -z "${OPEN_LOOP_LIBCRYPTO:-}" ]; then
  undefined="$(nm -u "$libcrypto" 2> /dev/null || true)"
  for pair in ZSTD_:zstd deflate:z BrotliEncoder:brotlienc BrotliDecoder:brotlidec Brotli:brotlicommon \
    jent_:jitterentropy; do
    if grep -q " U ${pair%%:*}" <<< "$undefined"; then
      lib="$(${CC:-cc} ${OPEN_LOOP_NIF_CFLAGS:-} -print-file-name="lib${pair#*:}.a")"
      if [ ! -f "$lib" ]; then
        echo "build-server-beamc: $libcrypto needs lib${pair#*:}.a" >&2
        exit 1
      fi
      crypto_libs+=("$lib")
    fi
  done
fi

link_extra=()
for lib in "${crypto_libs[@]}"; do link_extra+=(--link-extra "$lib"); done
target_args=()
if [ -n "${OPEN_LOOP_TARGET:-}" ]; then target_args+=(--target "$OPEN_LOOP_TARGET"); fi
if [ -n "${OPEN_LOOP_SYSROOT:-}" ]; then target_args+=(--sysroot "$OPEN_LOOP_SYSROOT"); fi
if [ -n "${OPEN_LOOP_LINKER:-}" ]; then target_args+=(--linker "$OPEN_LOOP_LINKER"); fi

inputs=()
while IFS= read -r input || [ -n "$input" ]; do inputs+=("$input"); done < "$WORK/release/inputs.txt"
"$BEAMC_HOME/bin/beamc" --emit exe --entry open_loop_boot:main/1 ${target_args[@]+"${target_args[@]}"} \
  --tree-shake --keep-module "$(cat "$WORK/release/keep.txt")" \
  --embed open_loop/priv="$web_dir" \
  --link-extra "$WORK/nifs/libopen_loop_nifs.a" \
  "${link_extra[@]}" \
  --cache-dir "${BEAMC_OBJECT_CACHE:-$ROOT/server/build/beamc-cache}" \
  -o "$OUT" "${inputs[@]}"
step "beamc"
ls -l "$OUT"
