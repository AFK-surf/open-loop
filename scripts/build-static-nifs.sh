#!/usr/bin/env bash
# Build OTP crypto + asn1rt_nif static archive and synchronous standard_error.beam for beamc.
set -euo pipefail

# Expand the object list in byte order even when invoked on its own.
export LC_ALL=C

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="${1:?usage: build-static-nifs.sh OUT_DIR}"
SRC="$("$ROOT/scripts/fetch-otp-src.sh")"
CC="${CC:-cc}"
AR="${AR:-ar}"
read -r -a target_flags <<< "${OPEN_LOOP_NIF_CFLAGS:-}"
ERTS_INCLUDE="$(erl -noshell -eval 'io:format("~n~s~n", [filename:join(code:root_dir(), "usr/include")]), halt().' 2>/dev/null | awk '/^\// { last=$0 } END { print last }')"

rm -rf "$OUT"
mkdir -p "$OUT/obj" "$OUT/beams"

# OTP uses __FILE__ in NIF diagnostics. Keep the source tree relative to otp.
cflags=(-O2 -fPIC "-ffile-prefix-map=$SRC=otp" -D_GNU_SOURCE -DSTATIC_ERLANG_NIF -DDISABLE_EVP_DH=0 -DDISABLE_EVP_HMAC=0
  -DHAVE_OPENSSL_CRYPTO_MEMCMP -Wno-deprecated-declarations -I"$ERTS_INCLUDE")
if [ -n "${OPEN_LOOP_OPENSSL_INCLUDE:-}" ]; then cflags+=(-I"$OPEN_LOOP_OPENSSL_INCLUDE"); fi

crypto=(crypto dh digest dss ec ecdh eddsa engine evp fips hash hmac info mac math pkey rand rsa
  srp hash_equals pbkdf2_hmac aead aes algorithms api_ng atoms bn cipher cmac common
  crypto_callback)
pids=()
for name in "${crypto[@]}"; do
  "$CC" ${target_flags[@]+"${target_flags[@]}"} "${cflags[@]}" -c -o "$OUT/obj/crypto_$name.o" "$SRC/lib/crypto/c_src/$name.c" &
  pids+=("$!")
done
"$CC" ${target_flags[@]+"${target_flags[@]}"} "${cflags[@]}" -c -o "$OUT/obj/asn1_erl_nif.o" "$SRC/lib/asn1/c_src/asn1_erl_nif.c" &
pids+=("$!")
for pid in "${pids[@]}"; do
  wait "$pid"
done
ZERO_AR_DATE=1 "$AR" rcs "$OUT/libopen_loop_nifs.a" "$OUT"/obj/*.o

python3 -I - "$SRC/lib/kernel/src/standard_error.erl" "$OUT/obj/standard_error.erl" <<'PY'
import sys
source, out = sys.argv[1:]
old = """start() ->
    spawn(fun server/0).

server() ->
    process_flag(trap_exit, true),
    register(?NAME, self()),
"""
new = """start() ->
    Parent = self(),
    {Pid, Ref} = spawn_monitor(fun() -> server(Parent) end),
    receive
        {?NAME, Pid, ready} ->
            erlang:demonitor(Ref, [flush]),
            Pid;
        {'DOWN', Ref, process, Pid, Reason} ->
            exit(Reason)
    end.

server(Parent) ->
    process_flag(trap_exit, true),
    register(?NAME, self()),
    Parent ! {?NAME, self(), ready},
"""
text = open(source, encoding="utf-8").read()
if text.count(old) != 1:
    sys.exit(f"build-static-nifs: expected exactly one match in {source}")
open(out, "w", encoding="utf-8").write(text.replace(old, new))
PY
erlc +deterministic -o "$OUT/beams" "$OUT/obj/standard_error.erl"

echo "static nifs $OUT"
