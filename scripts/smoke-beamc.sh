#!/usr/bin/env bash
# Copy the single-file native executable alone into an empty directory and verify:
#   1. `open-loop version` and `open-loop smoke`
#   2. `open-loop serve` serves embedded Web UI (/ + /open_loop.js + ETag 304),
#      /healthz, /openapi.json, LAN Host allowed, CSRF guard (415 on text/plain, 200 on empty POST),
#      full 4-stage zero-LLM Monoid-agent MCP lifecycle + default Auto-Merge to `converged`
#   3. Full Streamable HTTP MCP handshake (GET 405, initialize, notifications/initialized 202, ping, tools/list, tools/call)
#   4. SIGTERM stops cleanly with exit status 0
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${OPEN_LOOP_BIN:-$ROOT/server/build/native/open-loop}"
[ -x "$BIN" ] || { echo "smoke-beamc: executable not found at $BIN" >&2; exit 1; }

TMP="$(mktemp -d)"
SERVER_PID=""
cleanup() {
  if [ -n "$SERVER_PID" ] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill -TERM "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP"
}
trap cleanup EXIT

cp "$BIN" "$TMP/open-loop"
chmod +x "$TMP/open-loop"

(cd "$TMP" && ./open-loop version)
(cd "$TMP" && ./open-loop smoke)

PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
DATA_DIR="$TMP/data"
(
  cd "$TMP"
  unset OPEN_LOOP_STORAGE OPEN_LOOP_REDIS_URL
  OPEN_LOOP_PORT="$PORT" OPEN_LOOP_DATA_DIR="$DATA_DIR" exec ./open-loop serve > "$TMP/server.log" 2>&1
) &
SERVER_PID=$!

python3 -I - "$PORT" "$TMP/server.log" <<'PY'
import gzip, json, sys, time, urllib.request, urllib.error

port, log_path = sys.argv[1], sys.argv[2]
base = f"http://127.0.0.1:{port}"

def req(method, path, body=None, headers=None):
    hdrs = dict(headers or {})
    if isinstance(body, (dict, list)):
        data = json.dumps(body).encode()
        hdrs.setdefault("content-type", "application/json")
    elif isinstance(body, str):
        data = body.encode()
    else:
        data = None
    r = urllib.request.Request(base + path, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(r, timeout=5) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read()

for _ in range(100):
    try:
        st, _, _ = req("GET", "/healthz")
        if st == 200:
            break
    except Exception:
        time.sleep(0.1)
else:
    print(open(log_path).read(), file=sys.stderr)
    sys.exit("smoke-beamc: /healthz did not become ready")

st, _, ready = req("GET", "/readyz")
assert st == 200 and json.loads(ready)["storage_mode"] == "local", ready
assert json.loads(ready)["broker_mode"] == "local" and json.loads(ready)["broker_healthy"], ready

# Embedded web app: Tier-1 custom Open Loop boot screen + ETag 304 + Vary + pre-compressed wasm
st, hdrs, html = req("GET", "/")
assert st == 200 and b"open_loop.js" in html, f"unexpected /: status={st}"
assert b'<base href="/">' in html, "missing <base href=\"/\"> for nested SPA deep-link routes"
assert b"Open Loop" in html and b"Continuous Product Loop" in html, "missing Tier-1 Open Loop boot config"
assert b"boot-icon.svg" in html and b"modulepreload" in html, "missing boot-icon.svg or modulepreload"
st_deep, _, html_deep = req("GET", "/w/ws_demo/loops/loop_1/builds")
assert st_deep == 200 and b'<base href="/">' in html_deep and b"open_loop.js" in html_deep, f"SPA deep-link fallback failed: {st_deep}"
st_missing_asset, _, _ = req("GET", "/w/ws_demo/loops/missing.js")
assert st_missing_asset == 404, f"expected 404 for missing nested asset, got {st_missing_asset}"
assert hdrs.get("vary") == "accept-encoding", hdrs
etag = hdrs.get("etag")
assert etag, hdrs
st304, _, _ = req("GET", "/", headers={"if-none-match": etag})
assert st304 == 304, f"expected 304 for matching ETag, got {st304}"
st, ihdrs, icon_svg = req("GET", "/boot-icon.svg")
assert st == 200 and ihdrs.get("content-type") == "image/svg+xml" and b"<svg" in icon_svg, f"unexpected /boot-icon.svg: {st} {ihdrs}"
st, _, js = req("GET", "/open_loop.js")
assert st == 200 and b"startBootPrefetch" in js and b"open_loop.take_prefetch" in js, f"unexpected /open_loop.js: status={st}"
assert b"open_loop.request" not in js and b"open_loop.subscribe" not in js and b"TextDecoder" not in js, "legacy JS HTTP/SSE bridge should be migrated to pure Pion"

# On-demand cached gzip negotiation for loop_web.wasm (q=0 identity fallback, per-encoding ETag 304, *;q=0 -> 406)
st_raw, h_raw, wasm_raw = req("GET", "/loop_web.wasm", headers={"accept-encoding": "gzip;q=0"})
assert st_raw == 200 and h_raw.get("content-type") == "application/wasm" and not h_raw.get("content-encoding"), h_raw
assert wasm_raw[:4] == b"\x00asm", "invalid raw wasm magic"
st_gz, h_gz, wasm_gz = req("GET", "/loop_web.wasm", headers={"accept-encoding": "gzip, deflate, br"})
assert st_gz == 200 and h_gz.get("content-encoding") == "gzip" and h_gz.get("vary") == "accept-encoding", h_gz
assert len(wasm_gz) < len(wasm_raw), f"expected gzip ({len(wasm_gz)}) < raw ({len(wasm_raw)})"
assert gzip.decompress(wasm_gz) == wasm_raw, "gzip wasm payload mismatch"
assert h_gz.get("etag") != h_raw.get("etag"), "expected distinct ETag for gzip vs raw"
st_gz304, _, _ = req("GET", "/loop_web.wasm", headers={"accept-encoding": "gzip", "if-none-match": h_gz["etag"]})
assert st_gz304 == 304, f"expected 304 for gzip ETag, got {st_gz304}"
st_406, h_406, _ = req("GET", "/loop_web.wasm", headers={"accept-encoding": "*;q=0"})
assert st_406 == 406 and h_406.get("vary") == "accept-encoding", f"expected 406 for *;q=0: {st_406} {h_406}"

# OpenAPI 3.1 projection
st, _, oapi_raw = req("GET", "/openapi.json")
oapi = json.loads(oapi_raw)
assert st == 200 and oapi["openapi"] == "3.1.0", oapi
assert "/api/v1/loops/{id}/runs/{run_id}/pr" in oapi["paths"], oapi["paths"].keys()

# Tokenless DNS-rebinding guard: untrusted Host rejected with 403 unless OPEN_LOOP_TOKEN / OPEN_LOOP_ALLOWED_HOSTS set
st, _, _ = req("GET", "/api/v1/health", headers={"host": "evil.example.com"})
assert st == 403, f"expected 403 for untrusted Host in tokenless mode, got {st}"

# Whitespace-only non-empty POST without JSON content-type rejected with 415
st, _, _ = req("POST", "/api/v1/loops", '   ', headers={"content-type": "text/plain"})
assert st == 415, f"expected 415 for whitespace text/plain POST, got {st}"

# CSRF simple-request guard: non-empty text/plain POST rejected with 415
st, _, _ = req("POST", "/api/v1/loops", '{"name":"x"}', headers={"content-type": "text/plain"})
assert st == 415, f"expected 415 for text/plain POST, got {st}"

# Create loop (defaults to merge_policy="auto")
st, _, created_raw = req("POST", "/api/v1/loops", {
    "name": "Checkout Conversion Rate",
    "repo": "acme/storefront",
    "template": "custom",
    "metric_name": "checkout_conversion_bps",
    "metric_unit": "bps",
    "target_value": 450,
    "baseline_value": 320,
})
assert st == 201, f"create loop status={st} body={created_raw}"
loop = json.loads(created_raw)["loop"]
loop_id = loop["id"]
assert loop["stage"] == "observing" and loop["merge_policy"] == "auto", loop

# Stage 1: Agent reports arbitrary metrics & submits Suggestion
st, _, sig_raw = req("POST", f"/api/v1/loops/{loop_id}/signals", {
    "summary": "Measured mobile checkout conversion at 325 bps",
    "metrics": {"checkout_conversion_bps": 325, "cart_abandon_bps": 675},
    "severity": "warn",
})
assert st == 201 and json.loads(sig_raw)["signal"]["metric_value"] == 325

st, _, sug_raw = req("POST", f"/api/v1/loops/{loop_id}/suggestions", {
    "title": "Collapse shipping and payment into one checkout sheet",
    "rationale": "28% mobile drop-off on intermediate shipping confirmation step",
    "expected_impact": "Lift conversion from 325 bps to 460+ bps",
    "confidence_pct": 89,
})
assert st == 201 and json.loads(sug_raw)["loop"]["stage"] == "suggesting", sug_raw

# Stage 2: Agent submits concrete Solution Plan
st, _, sol_raw = req("POST", f"/api/v1/loops/{loop_id}/solutions", {
    "title": "Inline express payment selector into checkout summary",
    "summary": "Render saved address and express payment options inline without reload.",
    "tradeoffs": "Keeps multi-address fallback behind secondary toggle.",
    "files_scope": ["src/checkout/Summary.tsx"],
    "verification_plan": "Run checkout E2E suite and verify funnel telemetry.",
})
assert st == 201 and json.loads(sol_raw)["loop"]["stage"] == "planning", sol_raw

# Stage 3: Advance dispatches BUILD to Monoid Chat (empty POST without Content-Type works!)
st, _, adv_b_raw = req("POST", f"/api/v1/loops/{loop_id}/advance")
adv_b = json.loads(adv_b_raw)
assert st == 200 and adv_b["loop"]["stage"] == "building", adv_b
run_id = adv_b["run"]["id"]

# Agent reports opened PR via run_report_pr
st, _, pr_raw = req("POST", f"/api/v1/loops/{loop_id}/runs/{run_id}/pr", {
    "pr_url": "dry-run://acme/storefront/pull/1",
    "pr_number": 1,
    "test_summary": "64 checkout E2E tests passed",
})
assert st == 200 and json.loads(pr_raw)["loop"]["stage"] == "awaiting_pr_review", pr_raw

# Stage 4: Default AUTO-MERGE merges PR and transitions to Reflecting (0 manual merge!)
st, _, adv_m_raw = req("POST", f"/api/v1/loops/{loop_id}/advance")
adv_m = json.loads(adv_m_raw)
assert st == 200 and adv_m["action"] == "pr_auto_merged" and adv_m["loop"]["stage"] == "reflecting", adv_m

# Agent reports post-merge metric & submits Reflection -> Converged
st, _, _ = req("POST", f"/api/v1/loops/{loop_id}/signals", {
    "summary": "Post-merge conversion rose to 472 bps across 12k sessions",
    "metrics": {"checkout_conversion_bps": 472},
    "severity": "info",
})
assert st == 201

st, _, ref_raw = req("POST", f"/api/v1/loops/{loop_id}/reflections", {
    "learning": "Single-sheet checkout cut mobile drop-off by 147 bps.",
    "next_action": "Target 450 bps exceeded (472 bps); loop converged.",
})
ref = json.loads(ref_raw)
assert st == 201 and ref["loop"]["stage"] == "converged" and ref["reflection"]["verdict"] == "improved", ref

# Streamable HTTP MCP full client handshake
st, _, _ = req("GET", "/mcp")
assert st == 405, f"expected 405 for GET /mcp, got {st}"

st, _, init_raw = req("POST", "/mcp", {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
assert st == 200 and json.loads(init_raw)["result"]["serverInfo"]["name"] == "open-loop"

st, _, notif_raw = req("POST", "/mcp", {"jsonrpc": "2.0", "method": "notifications/initialized"})
assert st == 202 and notif_raw == b"", f"expected 202 empty body for notification, got {st} {notif_raw}"

st, _, ping_raw = req("POST", "/mcp", {"jsonrpc": "2.0", "id": 2, "method": "ping", "params": {}})
assert st == 200 and json.loads(ping_raw)["result"] == {}

st, _, tools_raw = req("POST", "/mcp", {"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {}})
tools = json.loads(tools_raw)["result"]["tools"]
tool_names = {t["name"] for t in tools}
assert {
    "loop_list",
    "loop_create",
    "loop_get",
    "loop_advance",
    "signal_ingest",
    "suggestion_create",
    "solution_create",
    "solution_approve",
    "run_report_pr",
    "run_record_merge",
    "reflection_create",
    "reflection_list",
}.issubset(tool_names), tool_names

st, _, call_raw = req("POST", "/mcp", {
    "jsonrpc": "2.0",
    "id": 4,
    "method": "tools/call",
    "params": {"name": "loop_get", "arguments": {"id": loop_id}},
})
call_res = json.loads(call_raw)
assert st == 200 and not call_res["result"].get("isError"), call_res
print("smoke-beamc: zero-LLM 1-Loop-1-Monoid-Chat + auto-merge + embedded web + ETag 304 + CSRF + OpenAPI + MCP ok")
PY

kill -TERM "$SERVER_PID"
wait "$SERVER_PID"
ec=$?
SERVER_PID=""
[ "$ec" -eq 0 ] || { echo "smoke-beamc: SIGTERM exited with $ec" >&2; exit 1; }
echo "smoke-beamc: SIGTERM exit 0 ok"

# Run the shipped file alone in a fresh directory, with all persistent
# storage in the S3 bucket. Keep the fixture outside that directory.
mkdir -p "$TMP/s3-fixture" "$TMP/s3-native"
cp "$BIN" "$TMP/s3-native/open-loop"
erlc -o "$TMP/s3-fixture" \
  "$ROOT/server/test/open_loop_s3_loopback.erl" \
  "$ROOT/server/test/open_loop_redis_mock.erl" \
  "$ROOT/server/build/packages/redis_resp/src/redis_resp_ffi.erl"
erl -noshell -pa "$TMP/s3-fixture" \
  -eval '[Bin, Dir] = init:get_plain_arguments(), open_loop_s3_loopback:native_smoke(Bin, Dir), open_loop_s3_loopback:native_broker_smoke(Bin, Dir), halt(0).' \
  -extra "$TMP/s3-native/open-loop" "$TMP/s3-native"
