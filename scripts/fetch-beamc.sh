#!/usr/bin/env bash
# Install the pinned beamc release (compiler + runtime archives) and print its version.
# Never builds beamc from source.
#
#   scripts/fetch-beamc.sh  # -> ${BEAMC_CACHE_DIR:-~/.cache/open-loop/beamc-v2026.12.10}/bin/beamc
set -euo pipefail

VERSION=v2026.12.10
SUMS_SHA256=971a009271dcdec5377f43bddee05d80397053d656fbbeb529e7ebc462a8301d
BASE_URL="https://github.com/AFK-surf/beamc/releases/download/$VERSION"
DEST="${BEAMC_CACHE_DIR:-$HOME/.cache/open-loop/beamc-$VERSION}"

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) platform=linux-x86_64 ;;
  Linux-aarch64 | Linux-arm64) platform=linux-aarch64 ;;
  Darwin-arm64) platform=macos-aarch64 ;;
  *) echo "fetch-beamc: no beamc release for $(uname -s) $(uname -m)" >&2; exit 1 ;;
esac

marker="$DEST/.installed-$platform"
if [ -f "$marker" ] && [ "$(cat "$marker")" = "$SUMS_SHA256" ]; then
  "$DEST/bin/beamc" --version
  exit 0
fi

sha256() {
  if command -v sha256sum > /dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1
}

verify() {
  local actual
  actual="$(sha256 "$1")"
  if [ "$actual" != "$2" ]; then
    echo "fetch-beamc: sha256 mismatch for $(basename "$1"): expected $2, got $actual" >&2
    exit 1
  fi
}

mkdir -p "$(dirname "$DEST")"
tmp="$(mktemp -d "$(dirname "$DEST")/.beamc-fetch.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT

download() {
  curl --fail --silent --show-error --location --retry 5 --retry-all-errors \
    --connect-timeout 10 --speed-limit 10000 --speed-time 10 -o "$tmp/$1" "$BASE_URL/$1"
}

compiler="beamc-$VERSION-$platform.tar.gz"
runtimes="beamc-$VERSION-runtimes.tar.gz"
download SHA256SUMS.txt
verify "$tmp/SHA256SUMS.txt" "$SUMS_SHA256"
download "$compiler" & compiler_pid=$!
download "$runtimes"
wait "$compiler_pid"
for archive in "$compiler" "$runtimes"; do
  expected="$(awk -v name="$archive" '$2 == name { print $1 }' "$tmp/SHA256SUMS.txt")"
  verify "$tmp/$archive" "${expected:-missing from SHA256SUMS.txt}"
done

mkdir "$tmp/install"
tar -xzf "$tmp/$compiler" -C "$tmp/install" --strip-components 1
tar -xzf "$tmp/$runtimes" -C "$tmp/install"
"$tmp/install/bin/beamc" --version
echo "$SUMS_SHA256" > "$tmp/install/$(basename "$marker")"
rm -rf "$DEST"
mv "$tmp/install" "$DEST"
