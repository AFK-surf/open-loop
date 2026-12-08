#!/usr/bin/env bash
# Live autonomous E2E check against the standalone `open-loop` binary:
#   - Starts `open-loop serve` in an empty directory
#   - Creates a loop with `cadence_seconds: 1` (ZERO manual `loop.advance` calls!)
#   - Ingests an initial signal and asserts the worker autonomously reaches `awaiting_pr_review`
#   - Records a human merge, asserts the worker waits for a fresh post-merge signal,
#     ingests the post-merge metric, and asserts the worker autonomously reaches `converged`
#   - Verifies clean SIGTERM exit 0
#
# Optional live GitHub PR mode: set OPEN_LOOP_GITHUB_TOKEN + OPEN_LOOP_BUILD_COMMAND + OPEN_LOOP_E2E_REPO.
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
REPO="${OPEN_LOOP_E2E_REPO:-acme/storefront}"
DRIVER="${OPEN_LOOP_SANDBOX_DRIVER:-local}"

(cd "$TMP" && OPEN_LOOP_PORT="$PORT" OPEN_LOOP_DATA_DIR="$TMP/data" OPEN_LOOP_SANDBOX_DRIVER="$DRIVER" exec ./open-loop serve > "$TMP/server.log" 2>&1) &
SERVER_PID=$!

python3 -I - "$PORT" "$REPO" "$DRIVER" "$TMP/server.log" <<'PY'
import json, sys, time, urllib.request, urllib.error

port, repo, driver, log_path = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
base = f"http://127.0.0.1:{port}"

def req(method, path, body=None):
    hdrs = {}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        hdrs["content-type"] = "application/json"
    r = urllib.request.Request(base + path, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(r, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode() or "{}")

for _ in range(100):
    try:
        st, _ = req("GET", "/healthz")
        if st == 200:
            break
    except Exception:
        time.sleep(0.1)
else:
    print(open(log_path).read(), file=sys.stderr)
    sys.exit("e2e-live: server failed to start")

st, created = req("POST", "/api/v1/loops", {
    "name": "Autonomous Latency E2E",
    "repo": repo,
    "template": "latency",
    "metric_name": "p95_ms",
    "target_value": 200,
    "baseline_value": 450,
    "sandbox_driver": driver,
    "cadence_seconds": 1,
})
assert st == 201, created
loop_id = created["loop"]["id"]

st, _ = req("POST", f"/api/v1/loops/{loop_id}/signals", {
    "source": "probe",
    "summary": "initial p95 latency 460ms",
    "metric_value": 460,
    "severity": "warn",
})
assert st == 201

# ZERO manual `loop.advance` calls: worker must autonomously drive Observing -> AwaitingPrReview
for _ in range(60):
    st, detail = req("GET", f"/api/v1/loops/{loop_id}")
    if detail["loop"]["stage"] == "awaiting_pr_review":
        break
    time.sleep(0.25)
else:
    sys.exit(f"e2e-live: autonomous loop did not reach awaiting_pr_review: {detail}")

run_id = detail["runs"][-1]["id"]
st, merged = req("POST", f"/api/v1/loops/{loop_id}/runs/{run_id}/merged", {"commit_sha": "a1b2c3d"})
assert st == 200 and merged["loop"]["stage"] == "reflecting", merged

# Wait 1.5s without post-merge signal: must NOT reflect on stale pre-merge value
time.sleep(1.5)
st, held = req("GET", f"/api/v1/loops/{loop_id}")
assert held["loop"]["stage"] == "reflecting" and len(held["reflections"]) == 0, held

# Ingest fresh post-merge signal: worker autonomously reflects -> converged
st, _ = req("POST", f"/api/v1/loops/{loop_id}/signals", {
    "source": "probe",
    "summary": "post-merge p95 dropped to 180ms",
    "metric_value": 180,
    "severity": "info",
})
assert st == 201

for _ in range(40):
    st, final = req("GET", f"/api/v1/loops/{loop_id}")
    if final["loop"]["stage"] == "converged":
        break
    time.sleep(0.2)
else:
    sys.exit(f"e2e-live: autonomous loop did not converge: {final}")

assert len(final["reflections"]) == 1, final["reflections"]
assert final["reflections"][0]["metric_after"] == 180, final["reflections"][0]
print(f"e2e-live: autonomous 4-stage loop converged with 0 manual advance calls (loop={loop_id})")
PY

kill -TERM "$SERVER_PID"
wait "$SERVER_PID"
ec=$?
SERVER_PID=""
[ "$ec" -eq 0 ] || { echo "e2e-live: SIGTERM exited with $ec" >&2; exit 1; }
echo "e2e-live: SIGTERM exit 0 ok"
