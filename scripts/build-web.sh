#!/usr/bin/env bash
# Build the wasm32 + WebGL2 web control plane with `invar web build`, attach open_loop.js,
# and pre-compress managed compressible assets (.br / .gz) with manifest-based cleanup.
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

# Pre-compress only assets managed by this build (invar dist manifest + open_loop.js),
# tracking generated .gz/.br hashes in .open-loop-compressed.json so stale outputs are
# removed on rebuild without ever touching caller-owned files in OUT_DIR.
python3 -I - "$OUT" <<'PY'
import gzip, hashlib, json, os, shutil, subprocess, sys

out = sys.argv[1]
manifest_path = os.path.join(out, ".open-loop-compressed.json")
invar_manifest = os.path.join(out, ".invar-web-dist.json")
compressible_exts = {".wasm", ".js", ".mjs", ".html", ".svg", ".json", ".css"}

def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()

prev = {}
if os.path.isfile(manifest_path):
    try:
        data = json.load(open(manifest_path, encoding="utf-8"))
        if isinstance(data, dict):
            prev = {k: v for k, v in data.items() if isinstance(k, str) and isinstance(v, str)}
    except Exception:
        prev = {}

managed_sources = {"index.html", "open_loop.js"}
if os.path.isfile(invar_manifest):
    try:
        im = json.load(open(invar_manifest, encoding="utf-8"))
        if isinstance(im, dict):
            for entry in im.get("files", []):
                if isinstance(entry, str):
                    managed_sources.add(entry)
                elif isinstance(entry, dict) and isinstance(entry.get("path"), str):
                    managed_sources.add(entry["path"])
        elif isinstance(im, list):
            for entry in im:
                if isinstance(entry, str):
                    managed_sources.add(entry)
    except Exception:
        pass
# Fallback core assets in case upstream dist manifest schema omits them.
for core in ("host.js", "pion_host_bridge.mjs", "pion_wasm_rt_web.min.mjs", "loop_web.wasm", "boot-icon.svg"):
    if os.path.isfile(os.path.join(out, core)):
        managed_sources.add(core)

brotli_bin = shutil.which("brotli")
new_manifest = {}

for rel in sorted(managed_sources):
    if "/" in rel or rel.startswith("."):
        continue
    _, ext = os.path.splitext(rel)
    if ext.lower() not in compressible_exts:
        continue
    src = os.path.join(out, rel)
    if not os.path.isfile(src):
        continue
    raw = open(src, "rb").read()
    if len(raw) < 256:
        continue

    gz_bytes = gzip.compress(raw, compresslevel=6, mtime=0)
    if len(gz_bytes) < len(raw):
        gz_rel = rel + ".gz"
        gz_path = os.path.join(out, gz_rel)
        with open(gz_path, "wb") as f:
            f.write(gz_bytes)
        new_manifest[gz_rel] = hashlib.sha256(gz_bytes).hexdigest()

    if brotli_bin:
        br_rel = rel + ".br"
        br_path = os.path.join(out, br_rel)
        subprocess.run([brotli_bin, "-q", "6", "-f", "-o", br_path, src], check=True)
        br_bytes = open(br_path, "rb").read()
        if len(br_bytes) < len(raw):
            new_manifest[br_rel] = hashlib.sha256(br_bytes).hexdigest()
        else:
            os.remove(br_path)

for rel, prev_sha in prev.items():
    if rel in new_manifest or "/" in rel or rel.startswith("."):
        continue
    stale = os.path.join(out, rel)
    if os.path.isfile(stale) and sha256_file(stale) == prev_sha:
        os.remove(stale)

with open(manifest_path, "w", encoding="utf-8") as f:
    json.dump(new_manifest, f, indent=2, sort_keys=True)
    f.write("\n")

wasm = os.path.join(out, "loop_web.wasm")
if os.path.isfile(wasm):
    raw_sz = os.path.getsize(wasm)
    gz_sz = os.path.getsize(wasm + ".gz") if os.path.isfile(wasm + ".gz") else "none"
    br_sz = os.path.getsize(wasm + ".br") if os.path.isfile(wasm + ".br") else "none"
    print(f"wire loop_web.wasm: raw={raw_sz} B, gz={gz_sz} B, br={br_sz} B")
PY
echo "web $OUT"
