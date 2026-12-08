#!/usr/bin/env bash
# Copy the single-file native executable alone into an empty directory and verify:
#   1. `open-loop version` and `open-loop smoke`
#   2. `open-loop serve` serves embedded Web UI (/ + /open_loop.js + ETag 304),
#      /healthz, /openapi.json, /api/v1/loops CRUD + CSRF guard (415),
#      and full Streamable HTTP MCP handshake (GET 405, initialize, notifications/initialized 202, ping, tools/list, tools/call)
#   3. SIGTERM stops cleanly with exit status 0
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
(cd "$TMP" && OPEN_LOOP_PORT="$PORT" OPEN_LOOP_DATA_DIR="$DATA_DIR" exec ./open-loop serve > "$TMP/server.log" 2>&1) &
SERVER_PID=$!

python3 -I - "$PORT" "$TMP/server.log" <<'PY'
import json, sys, time, urllib.request, urllib.error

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
        st, _, raw = req("GET", "/healthz")
        if st == 200:
            break
    except Exception:
        time.sleep(0.1)
else:
    print(open(log_path).read(), file=sys.stderr)
    sys.exit("smoke-beamc: /healthz did not become ready")

# Embedded web app + ETag 304
st, hdrs, html = req("GET", "/")
assert st == 200 and b"open_loop.js" in html, f"unexpected /: status={st}"
etag = hdrs.get("etag")
assert etag, hdrs
st304, _, _ = req("GET", "/", headers={"if-none-match": etag})
assert st304 == 304, f"expected 304 for matching ETag, got {st304}"
st, _, js = req("GET", "/open_loop.js")
assert st == 200 and b"open_loop.request" in js, f"unexpected /open_loop.js: status={st}"

# OpenAPI 3.1 projection
st, _, oapi_raw = req("GET", "/openapi.json")
oapi = json.loads(oapi_raw)
assert st == 200 and oapi["openapi"] == "3.1.0", oapi
assert "/api/v1/loops" in oapi["paths"], oapi["paths"].keys()

# Anti-DNS-rebinding guard: non-loopback Host header must be rejected with 403
st, _, _ = req("GET", "/api/v1/loops", headers={"host": "evil.example.com"})
assert st == 403, f"expected 403 for non-loopback Host header, got {st}"

# CSRF simple-request guard: text/plain POST must be rejected with 415
st, _, _ = req("POST", "/api/v1/loops", '{"name":"x"}', headers={"content-type": "text/plain"})
assert st == 415, f"expected 415 for text/plain POST, got {st}"

# REST CRUD + full 4-stage pipeline to converged via ops.gleam
st, _, created_raw = req("POST", "/api/v1/loops", {
    "name": "Checkout p95 Latency",
    "repo": "acme/storefront",
    "template": "latency",
    "metric_name": "checkout_p95_ms",
    "target_value": 250,
    "baseline_value": 480,
    "sandbox_driver": "local",
})
assert st == 201, f"create loop status={st} body={created_raw}"
loop = json.loads(created_raw)["loop"]
loop_id = loop["id"]
assert loop["stage"] == "observing", loop

st, _, listed_raw = req("GET", "/api/v1/loops")
listed = json.loads(listed_raw)["loops"]
assert any(item["id"] == loop_id for item in listed), listed

# Stage 1: Signal -> Suggestion
st, _, _ = req("POST", f"/api/v1/loops/{loop_id}/signals", {
    "source": "probe",
    "summary": "checkout p95 latency at 490ms",
    "metric_value": 490,
    "severity": "warn",
})
assert st == 201, f"signal ingest status={st}"

st, _, adv1_raw = req("POST", f"/api/v1/loops/{loop_id}/advance", {})
adv1 = json.loads(adv1_raw)
assert st == 200 and adv1["loop"]["stage"] == "suggesting", adv1
sug_id = adv1["suggestion"]["id"]

# Stage 2: Select Suggestion -> Solution Plan
st, _, sel_raw = req("POST", f"/api/v1/loops/{loop_id}/suggestions/{sug_id}/select", {})
sel = json.loads(sel_raw)
assert st == 200 and sel["loop"]["stage"] == "planning", sel
sol_id = sel["solution"]["id"]

# Stage 3: Approve Solution -> Async Sandbox Build -> Dry-Run PR Ref (NEVER auto-merged)
st, _, app_raw = req("POST", f"/api/v1/loops/{loop_id}/solutions/{sol_id}/approve", {})
app = json.loads(app_raw)
assert st == 202 and app["loop"]["stage"] == "building" and app["run"]["status"] == "running", app
run_id = app["run"]["id"]

for _ in range(50):
    st, _, detail_raw = req("GET", f"/api/v1/loops/{loop_id}")
    detail = json.loads(detail_raw)
    if detail["loop"]["stage"] == "awaiting_pr_review":
        break
    time.sleep(0.05)
else:
    sys.exit(f"smoke-beamc: async build did not reach awaiting_pr_review: {detail}")

assert detail["loop"]["active_pr_url"].startswith("dry-run://"), detail["loop"]
assert any(r["id"] == run_id and r["status"] == "dry_run_ready" for r in detail["runs"]), detail["runs"]

# Stage 4: Human Merge Recorded + Post-merge Metric -> Reflect -> Converged
st, _, mrg_raw = req("POST", f"/api/v1/loops/{loop_id}/runs/{run_id}/merged", {"commit_sha": "a1b2c3d"})
mrg = json.loads(mrg_raw)
assert st == 200 and mrg["loop"]["stage"] == "reflecting", mrg

st, _, _ = req("POST", f"/api/v1/loops/{loop_id}/signals", {
    "source": "probe",
    "summary": "post-merge checkout p95 dropped to 210ms",
    "metric_value": 210,
    "severity": "info",
})
assert st == 201

st, _, ref_raw = req("POST", f"/api/v1/loops/{loop_id}/advance", {})
ref = json.loads(ref_raw)
assert st == 200 and ref["loop"]["stage"] == "converged", ref
assert ref["reflection"]["merge_commit_sha"] == "a1b2c3d", ref
assert ref["reflection"]["verdict"] == "improved", ref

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
    "suggestion_select",
    "solution_approve",
    "run_record_merge",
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
print("smoke-beamc: DNS-rebinding + 4-stage loop + embedded web + ETag 304 + CSRF + OpenAPI + MCP ok")
PY

kill -TERM "$SERVER_PID"
wait "$SERVER_PID"
ec=$?
SERVER_PID=""
[ "$ec" -eq 0 ] || { echo "smoke-beamc: SIGTERM exited with $ec" >&2; exit 1; }
echo "smoke-beamc: SIGTERM exit 0 ok"
