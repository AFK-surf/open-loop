#!/usr/bin/env bash
# Build the wasm32 + WebGL2 web control plane with `invar web build` and attach open_loop.js.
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
base = '<base href="/">'
if base not in html:
    if "<head>" not in html:
        sys.exit("build-web: index.html has no <head> tag")
    html = html.replace("<head>", "<head>" + base, 1)
preload = '<link rel="preload" href="./open_loop.js" as="script">'
if preload not in html:
    if "</head>" not in html:
        sys.exit("build-web: index.html has no </head> tag")
    html = html.replace("</head>", preload + "</head>", 1)
tag = '<script defer src="./host.js"></script>'
if tag not in html:
    sys.exit("build-web: index.html has no host.js tag")
html = html.replace(tag, tag + '<script defer src="./open_loop.js"></script>', 1)
open(p, "w", encoding="utf-8").write(html)
PY
echo "web $OUT"
