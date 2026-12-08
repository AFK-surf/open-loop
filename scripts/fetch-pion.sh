#!/usr/bin/env bash
# Install pinned pionc and invar into ~/.cache/open-loop/.
set -euo pipefail

# shellcheck source=scripts/pion-env.sh
source "$(dirname "${BASH_SOURCE[0]}")/pion-env.sh"

checkout() {
  git init -q "$3"
  git -C "$3" fetch -q --depth 1 "https://github.com/AFK-surf/$1.git" "$2"
  git -C "$3" checkout -q --detach FETCH_HEAD
}

staging() { mkdir -p "$(dirname "$1")" && mktemp -d "$(dirname "$1")/.fetch.XXXXXX"; }
tmp_pion="" tmp_invar=""
trap 'rm -rf "$tmp_pion" "$tmp_invar"' EXIT

if [ ! -x "$PIONC" ]; then
  tmp_pion="$(staging "$OPEN_LOOP_PION_DIR")"
  checkout pion "$PION_REV" "$tmp_pion/src"
  sh "$tmp_pion/src/scripts/build-release.sh" > "$tmp_pion/build.log" 2>&1 || {
    tail -40 "$tmp_pion/build.log" >&2
    exit 1
  }
  mkdir -p "$tmp_pion/dist/out" "$tmp_pion/dist/runtime"
  cp "$tmp_pion/src/out/pionc_release" "$tmp_pion/dist/out/pionc2"
  cp "$tmp_pion/src/out/qbe" "$tmp_pion/src/out/libpionrt.a" "$tmp_pion/dist/out/"
  cp "$tmp_pion"/src/runtime/pion_wasm_rt*.mjs "$tmp_pion/dist/runtime/"
  rm -rf "$OPEN_LOOP_PION_DIR"
  mv "$tmp_pion/dist" "$OPEN_LOOP_PION_DIR"
fi
"$PIONC" --version

if [ ! -f "$INVAR_ROOT/scripts/invar" ]; then
  tmp_invar="$(staging "$OPEN_LOOP_INVAR_DIR")"
  checkout invar "$INVAR_REV" "$tmp_invar"
  rm -rf "$OPEN_LOOP_INVAR_DIR"
  mv "$tmp_invar" "$OPEN_LOOP_INVAR_DIR"
fi
echo "invar $INVAR_REV"
