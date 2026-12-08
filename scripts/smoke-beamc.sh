#!/usr/bin/env bash
# Copy the single-file native executable alone into an empty directory and verify:
#   1. `open-loop version` and `open-loop smoke`
#   2. `open-loop serve` serves embedded Web UI (/ + /open_loop.js), /healthz, /openapi.json,
#      /api/v1/loops CRUD, and /mcp JSON-RPC 2.0 (initialize + tools/list + tools/call)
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

def req(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"content-type": "application/json"} if data is not None else {}
    r = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    with urllib.request.urlopen(r, timeout=5) as resp:
        return resp.status, dict(resp.headers), resp.read()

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

# Embedded web app
st, _, html = req("GET", "/")
assert st == 200 and b"open_loop.js" in html, f"unexpected /: status={st}"
st, _, js = req("GET", "/open_loop.js")
assert st == 200 and b"open_loop.request" in js, f"unexpected /open_loop.js: status={st}"

# OpenAPI 3.1 projection
st, _, oapi_raw = req("GET", "/openapi.json")
oapi = json.loads(oapi_raw)
assert st == 200 and oapi["openapi"] == "3.1.0", oapi
assert "/api/v1/loops" in oapi["paths"], oapi["paths"].keys()

# REST CRUD via ops.gleam
st, _, created_raw = req("POST", "/api/v1/loops", {
    "name": "Checkout p95 Latency",
    "repo": "acme/storefront",
    "template": "latency",
    "metric_name": "checkout_p95_ms",
    "target_value": 250,
    "baseline_value": 480,
})
assert st == 201, f"create loop status={st} body={created_raw}"
loop = json.loads(created_raw)["loop"]
loop_id = loop["id"]
assert loop["stage"] == "observing", loop

st, _, listed_raw = req("GET", "/api/v1/loops")
listed = json.loads(listed_raw)["loops"]
assert any(item["id"] == loop_id for item in listed), listed

# MCP JSON-RPC 2.0 projection
st, _, init_raw = req("POST", "/mcp", {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
assert st == 200 and json.loads(init_raw)["result"]["serverInfo"]["name"] == "open-loop"

st, _, tools_raw = req("POST", "/mcp", {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
tools = json.loads(tools_raw)["result"]["tools"]
tool_names = {t["name"] for t in tools}
assert {"loop_list", "loop_create", "loop_get", "signal_ingest"}.issubset(tool_names), tool_names

st, _, call_raw = req("POST", "/mcp", {
    "jsonrpc": "2.0",
    "id": 3,
    "method": "tools/call",
    "params": {"name": "loop_get", "arguments": {"id": loop_id}},
})
call_res = json.loads(call_raw)
assert st == 200 and not call_res["result"].get("isError"), call_res
print("smoke-beamc: HTTP + embedded web + OpenAPI + REST + MCP ok")
PY

kill -TERM "$SERVER_PID"
wait "$SERVER_PID"
ec=$?
SERVER_PID=""
[ "$ec" -eq 0 ] || { echo "smoke-beamc: SIGTERM exited with $ec" >&2; exit 1; }
echo "smoke-beamc: SIGTERM exit 0 ok"
