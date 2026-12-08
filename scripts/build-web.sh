#!/usr/bin/env bash
# Build the wasm32 + WebGL2 web control plane with `invar web build`, attach open_loop.js,
# and pre-compress compressible assets (.br / .gz) for fast wire transfer.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="${1:?usage: build-web.sh OUT_DIR}"
# shellcheck source=scripts/pion-env.sh
source "$ROOT/scripts/pion-env.sh"

mkdir -p "$OUT"
python3 "$INVAR_ROOT/scripts/invar" web build --json --title "Open Loop" \
  --pkg "$ROOT/ui/packages/loop_web" --out "$OUT" \
  > "$OUT.build.json" || { cat "$OUT.build.json" >&2; exit 1; }
python3 -I - "$OUT.build.json" <<'PY'
import json, sys
r = json.load(open(sys.argv[1]))
missing = r.get("imports_missing")
if not r.get("ok") or missing is None or len(missing) > 0:
    print(json.dumps(r, indent=1)[:4000], file=sys.stderr)
    sys.exit(1)
print(f"wasm {r['raw_bytes']} B ({r['brotli_bytes']} B brotli), {r['imports_total']} imports, 0 missing")
PY
rm -f "$OUT.build.json"

cp "$ROOT/ui/packages/loop_web/web/open_loop.js" "$OUT/"
python3 -I - "$OUT/index.html" <<'PY'
import sys
p = sys.argv[1]
html = open(p, encoding="utf-8").read()
preload = '<link rel="preload" href="./open_loop.js" as="script">'
if preload not in html:
    if "</head>" not in html:
        sys.exit("build-web: index.html has no </head> tag")
    html = html.replace("</head>", preload + "</head>", 1)
tag = '<script src="./host.js"></script>'
if tag not in html:
    sys.exit("build-web: index.html has no host.js tag")
html = html.replace(tag, tag + '<script src="./open_loop.js"></script>', 1)
open(p, "w", encoding="utf-8").write(html)
PY

# Pre-compress compressible web assets for Accept-Encoding negotiation (br > gzip > identity).
# Only touch pre-compressed siblings of web asset extensions so caller archives (e.g. *.tar.gz) stay intact.
has_brotli=0
if command -v brotli > /dev/null 2>&1; then has_brotli=1; fi
shopt -s nullglob
for ext in wasm js mjs html svg json css; do
  rm -f "$OUT"/*."$ext".gz "$OUT"/*."$ext".br
done
for f in "$OUT"/*.wasm "$OUT"/*.js "$OUT"/*.mjs "$OUT"/*.html "$OUT"/*.svg "$OUT"/*.json "$OUT"/*.css; do
  raw_sz=$(wc -c < "$f")
  [ "$raw_sz" -ge 256 ] || continue
  gzip -6 -c "$f" > "$f.gz"
  gz_sz=$(wc -c < "$f.gz")
  if [ "$gz_sz" -ge "$raw_sz" ]; then rm -f "$f.gz"; fi
  if [ "$has_brotli" -eq 1 ]; then
    brotli -q 6 -f -o "$f.br" "$f"
    br_sz=$(wc -c < "$f.br")
    if [ "$br_sz" -ge "$raw_sz" ]; then rm -f "$f.br"; fi
  fi
done
shopt -u nullglob

if [ -f "$OUT/loop_web.wasm" ]; then
  raw_sz=$(wc -c < "$OUT/loop_web.wasm")
  gz_sz=$([ -f "$OUT/loop_web.wasm.gz" ] && wc -c < "$OUT/loop_web.wasm.gz" || echo "none")
  br_sz=$([ -f "$OUT/loop_web.wasm.br" ] && wc -c < "$OUT/loop_web.wasm.br" || echo "none")
  echo "wire loop_web.wasm: raw=${raw_sz} B, gz=${gz_sz} B, br=${br_sz} B"
fi
echo "web $OUT"
