#!/usr/bin/env bash
# Fully autonomous E2E check against the standalone `open-loop` binary wired to a real
# bidirectional Monoid MCP harness (ZERO manual `loop.advance`, ZERO manual PR merge, ZERO internal LLM):
#   - Starts a local Monoid MCP server that handles `chat_create`, `session_send`, and `chat_archive`
#     and drives the loop back via Open Loop's `/mcp` (`signal_ingest`, `suggestion_create`,
#     `solution_create`, `run_report_pr`, `reflection_create`)
#   - Starts `open-loop serve` in an empty directory pointing `OPEN_LOOP_MONOID_MCP_URL` at that Monoid MCP server
#   - Creates a loop with `cadence_seconds: 1` (default `merge_policy: "auto"`)
#   - Asserts the loop autonomously converges (`observing -> suggesting -> planning -> building ->
#     awaiting_pr_review -> [AUTO-MERGE] -> reflecting -> converged`) AND calls `chat_archive`
#   - Verifies clean SIGTERM exit 0
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${OPEN_LOOP_BIN:-$ROOT/server/build/native/open-loop}"
[ -x "$BIN" ] || { echo "e2e-live: executable not found at $BIN" >&2; exit 1; }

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

PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
MONOID_PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"

python3 -I - "$PORT" "$MONOID_PORT" "$TMP" <<'PY'
import http.server, json, os, re, subprocess, sys, threading, time, urllib.request, urllib.error

port, monoid_port, tmp = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
ol_base = f"http://127.0.0.1:{port}"
archived_chats = []
created_chats = []

def ol_mcp(tool_name, arguments):
    payload = json.dumps({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": tool_name, "arguments": arguments},
    }).encode()
    req = urllib.request.Request(
        ol_base + "/mcp",
        data=payload,
        headers={"content-type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        res = json.loads(resp.read().decode())
        assert not res["result"].get("isError"), res
        return json.loads(res["result"]["content"][0]["text"])

def handle_monoid_prompt(text):
    m_loop = re.search(r"loop_id=([A-Za-z0-9_]+)", text)
    if not m_loop:
        return
    loop_id = m_loop.group(1)
    if "Open Loop stage: OBSERVE" in text:
        ol_mcp("signal_ingest", {
            "id": loop_id,
            "summary": "Monoid agent measured checkout conversion at 325 bps",
            "metrics": {"checkout_conversion_bps": 325, "cart_abandon_bps": 675},
            "severity": "warn",
        })
        ol_mcp("suggestion_create", {
            "id": loop_id,
            "title": "Collapse shipping and payment into one express checkout sheet",
            "rationale": "28% mobile funnel drop-off occurs between address confirmation and payment selection.",
            "expected_impact": "Lift checkout conversion from 325 bps past 450 bps target",
            "confidence_pct": 90,
        })
    elif "Open Loop stage: PLAN" in text:
        ol_mcp("solution_create", {
            "id": loop_id,
            "title": "Render inline express payment selector in checkout summary",
            "summary": "Unify shipping confirmation and Apple Pay / card selector into a single validated sheet.",
            "tradeoffs": "Preserves multi-address fallback behind secondary toggle.",
            "files_scope": ["src/checkout/Summary.tsx", "tests/checkout.spec.ts"],
            "verification_plan": "Run 64 checkout E2E tests and verify mobile funnel telemetry.",
        })
    elif "Open Loop stage: BUILD" in text:
        m_run = re.search(r"run_id=([A-Za-z0-9_]+)", text)
        run_id = m_run.group(1)
        ol_mcp("run_report_pr", {
            "id": loop_id,
            "run_id": run_id,
            "pr_url": "dry-run://acme/storefront/pull/42",
            "pr_number": 42,
            "test_summary": "64 checkout E2E tests passed in Monoid chat workspace",
        })
    elif "Open Loop stage: REFLECT" in text:
        ol_mcp("signal_ingest", {
            "id": loop_id,
            "summary": "Post-merge conversion measured at 472 bps across 12k checkout sessions",
            "metrics": {"checkout_conversion_bps": 472, "cart_abandon_bps": 528},
            "severity": "info",
        })
        ol_mcp("reflection_create", {
            "id": loop_id,
            "learning": "Single-sheet checkout cut mobile drop-off by 147 bps with zero payment errors.",
            "next_action": "Target 450 bps exceeded (472 bps); loop converged.",
        })

class MonoidMcpHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass
    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        rpc = json.loads(raw.decode())
        method = rpc.get("method")
        if method == "initialize":
            body = json.dumps({
                "jsonrpc": "2.0",
                "id": rpc.get("id", 1),
                "result": {"protocolVersion": "2025-03-26", "capabilities": {"tools": {}}},
            }).encode()
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("mcp-session-id", "e2e-session-1")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if method == "notifications/initialized":
            assert self.headers.get("mcp-session-id") == "e2e-session-1"
            self.send_response(202)
            self.send_header("content-length", "0")
            self.end_headers()
            return
        assert self.headers.get("mcp-session-id") == "e2e-session-1", f"missing session id: {dict(self.headers)}"
        name = rpc["params"]["name"]
        args = rpc["params"]["arguments"]
        if name == "chat_create":
            chat_ref = f"https://monoid.example.com/c/{args['key']}"
            created_chats.append(chat_ref)
            threading.Thread(target=handle_monoid_prompt, args=(args["text"],), daemon=True).start()
            text = json.dumps({"chat": chat_ref})
        elif name == "session_send":
            threading.Thread(target=handle_monoid_prompt, args=(args["text"],), daemon=True).start()
            text = "ok"
        elif name == "chat_archive":
            archived_chats.append(args["chat"])
            text = "archived"
        else:
            text = "ok"
        body = json.dumps({
            "jsonrpc": "2.0",
            "id": rpc.get("id", 1),
            "result": {"content": [{"type": "text", "text": text}], "isError": False},
        }).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

monoid_srv = http.server.ThreadingHTTPServer(("127.0.0.1", monoid_port), MonoidMcpHandler)
threading.Thread(target=monoid_srv.serve_forever, daemon=True).start()

env = os.environ.copy()
env["OPEN_LOOP_PORT"] = str(port)
env["OPEN_LOOP_DATA_DIR"] = os.path.join(tmp, "data")
env["OPEN_LOOP_MONOID_MCP_URL"] = f"http://127.0.0.1:{monoid_port}/mcp"
log_file = open(os.path.join(tmp, "server.log"), "wb")
proc = subprocess.Popen(["./open-loop", "serve"], cwd=tmp, env=env, stdout=log_file, stderr=subprocess.STDOUT)

try:
    for _ in range(100):
        try:
            with urllib.request.urlopen(ol_base + "/healthz", timeout=2) as r:
                if r.status == 200:
                    break
        except Exception:
            time.sleep(0.1)
    else:
        sys.exit("e2e-live: open-loop failed to start")

    # Create autonomous loop (ZERO manual advance, ZERO manual merge!)
    created = ol_mcp("loop_create", {
        "name": "Autonomous Checkout Conversion E2E",
        "repo": "acme/storefront",
        "template": "custom",
        "metric_name": "checkout_conversion_bps",
        "metric_unit": "bps",
        "baseline_value": 320,
        "target_value": 450,
        "cadence_seconds": 1,
    })
    loop_id = created["loop"]["id"]

    for _ in range(80):
        detail = ol_mcp("loop_get", {"id": loop_id})
        if detail["loop"]["stage"] == "converged":
            break
        time.sleep(0.25)
    else:
        sys.exit(f"e2e-live: autonomous loop did not converge: {detail}")

    assert len(created_chats) == 1, f"expected 1 loop = 1 chat, got {created_chats}"
    assert detail["loop"]["monoid_chat"] == created_chats[0], detail["loop"]
    assert detail["runs"][-1]["status"] == "merged", detail["runs"]
    assert detail["reflections"][-1]["verdict"] == "improved", detail["reflections"]
    assert detail["reflections"][-1]["metric_after"] == 472, detail["reflections"]
    for _ in range(50):
        if archived_chats:
            break
        time.sleep(0.1)
    assert archived_chats == created_chats, f"expected chat archived on convergence, got {archived_chats}"
    print(f"e2e-live: 100% autonomous 1-Loop-1-Monoid-Chat converged with 0 manual steps (loop={loop_id}, chat={created_chats[0]})")
finally:
    proc.terminate()
    ec = proc.wait(timeout=10)
    monoid_srv.shutdown()
    log_file.close()
    assert ec == 0, f"e2e-live: SIGTERM exited with {ec}"
    print("e2e-live: SIGTERM exit 0 ok")
PY
