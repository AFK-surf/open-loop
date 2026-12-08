#!/usr/bin/env bash
# Fetch pinned OTP 29.1.2 crypto/asn1 NIF and kernel standard_error sources, SHA-256 verified.
set -euo pipefail

VERSION=29.1.2
SHA256=c79966661e35fe4aff8ec003db63682e3b33b10b672220d51bf93c0a9244b049
DEST="${OPEN_LOOP_OTP_SRC_DIR:-$HOME/.cache/open-loop/otp-src-$VERSION}"
PARTS=(lib/crypto/c_src lib/asn1/c_src lib/kernel/src)

if [ -f "$DEST/.complete" ] && [ "$(cat "$DEST/.complete")" = "${PARTS[*]}" ]; then
  echo "$DEST"
  exit 0
fi

mkdir -p "$(dirname "$DEST")"
tmp="$(mktemp -d "$(dirname "$DEST")/.otp-src.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT
curl --fail --silent --show-error --location --retry 5 --retry-all-errors --connect-timeout 10 \
  -o "$tmp/otp.tar.gz" "https://github.com/erlang/otp/releases/download/OTP-$VERSION/otp_src_$VERSION.tar.gz"
if command -v sha256sum > /dev/null; then
  got="$(sha256sum "$tmp/otp.tar.gz" | cut -c1-64)"
else
  got="$(shasum -a 256 "$tmp/otp.tar.gz" | cut -c1-64)"
fi
if [ "$got" != "$SHA256" ]; then
  echo "fetch-otp-src: otp_src_$VERSION.tar.gz has sha256 $got, want $SHA256" >&2
  exit 1
fi
mkdir "$tmp/src"
tar -xzf "$tmp/otp.tar.gz" -C "$tmp/src" --strip-components 1 "${PARTS[@]/#/otp_src_$VERSION/}"
echo "${PARTS[*]}" > "$tmp/src/.complete"
rm -rf "$DEST"
mv "$tmp/src" "$DEST"
echo "$DEST"
