#!/usr/bin/env bash
# Open Loop stress run: 1 local replica baseline, then 2 replicas on MinIO + Redis.
# Usage: bench.sh [setup | all | stages]
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
W="${BENCH_WORK:-}"
if [ -z "$W" ]; then W=$(mktemp -d "${TMPDIR:-/tmp}/open-loop-bench.XXXXXXXX") || exit 1; fi
mkdir -p "$W/bin" "$W/out" || exit 1
W="$(cd "$W" && pwd)"
export PATH="$W/bin:$PATH"
echo "Benchmark workspace: $W"
OUT="$W/out"
RES="$OUT/results.jsonl"
A=http://127.0.0.1:8081
B=http://127.0.0.1:8082
RPORT=6390
RCLI="redis-cli -p $RPORT"

require_tools() {
  local tool
  for tool in minio mc redis-server redis-cli go curl python3 gzip tar; do
    if ! type -P "$tool" > /dev/null; then
      echo "bench: $tool is required on PATH" >&2
      return 1
    fi
  done
}

setup() {
  local bin="${OPEN_LOOP_BIN:-$HERE/../server/build/native/open-loop}"
  require_tools || return 1
  if [ ! -x "$bin" ]; then
    echo "bench: build Open Loop first or set OPEN_LOOP_BIN to an executable" >&2
    return 1
  fi
  cp "$bin" "$W/bin/open-loop" || return 1
  (cd "$HERE" && go build -o "$W/bin/olbench" main.go) || return 1
  redis-server --version; minio --version | head -1; go version; "$W/bin/open-loop" version
  nproc; free -m | sed -n 2p
}

mc() {
  command mc --config-dir "$W/mc" "$@"
}

pids() { # name -> pid
  cat "$W/$1.pid" 2> /dev/null
}

snap() { # prints "s3lines rediscmds cpuA cpuB cpuMinio cpuRedis rssA rssB"
  local s3 rc line=""
  s3=$(wc -l < "$OUT/s3trace.jsonl" 2> /dev/null || echo 0)
  rc=$($RCLI info stats 2> /dev/null | awk -F: '/total_commands_processed/{print $2+0}')
  line="$s3 ${rc:-0}"
  for n in A B minio redis; do
    p=$(pids $n)
    if [ -n "$p" ] && [ -r "/proc/$p/stat" ]; then
      line="$line $(awk '{print ($14+$15)/100}' /proc/$p/stat)"
    else line="$line 0"; fi
  done
  for n in A B; do
    p=$(pids $n)
    if [ -n "$p" ] && [ -r "/proc/$p/status" ]; then
      line="$line $(awk '/VmRSS/{print int($2/1024)}' /proc/$p/status)"
    else line="$line 0"; fi
  done
  echo "$line"
}

# phase LABEL -- command...   (command prints one JSON line, or nothing)
phase() {
  local label="$1"; shift; shift
  local before after t0 t1 json s3start
  before=$(snap); s3start=$(echo "$before" | cut -d' ' -f1); t0=$(date +%s.%N)
  json=$("$@" 2>> "$OUT/phase-errors.log" | tail -1)
  t1=$(date +%s.%N); sleep 0.3; after=$(snap)
  local apis
  apis=$(tail -n +"$((s3start + 1))" "$OUT/s3trace.jsonl" 2> /dev/null | grep -o '"api":"s3\.[A-Za-z0-9]*"' | sort | uniq -c | awk '{gsub(/"api":"s3\.|"/,"",$2); printf "%s\"%s\":%s", (NR>1?",":""), $2, $1}')
  python3 - "$label" "$before" "$after" "$t0" "$t1" "{$apis}" "${json:-null}" >> "$RES" << 'PY'
import json, sys
label, b, a, t0, t1, apis, res = sys.argv[1:8]
b = [float(x) for x in b.split()]; a = [float(x) for x in a.split()]
el = float(t1) - float(t0)
d = lambda i: round(a[i] - b[i], 2)
out = {"label": label, "wall_s": round(el, 2), "s3_reqs": int(d(0)), "s3_rps": round(d(0) / el, 1), "s3_by_api": json.loads(apis),
       "redis_cmds": int(d(1)), "redis_cps": round(d(1) / el, 1),
       "cpu_s": {"A": d(2), "B": d(3), "minio": d(4), "redis": d(5)}, "rss_mb": {"A": a[6], "B": a[7]}}
try: out["bench"] = json.loads(res)
except Exception: out["bench"] = res
print(json.dumps(out))
PY
  tail -1 "$RES" | python3 -c '
import json,sys
o=json.loads(sys.stdin.read()); b=o.get("bench") or {}
print("==", o["label"], "wall", o["wall_s"], "s3", o["s3_reqs"], o["s3_by_api"], "redis", o["redis_cmds"], "cpu", o["cpu_s"], "rss", o["rss_mb"])
if isinstance(b, dict):
    for k in ("cycles_ok","cycles_failed","cycles_per_s","loops_created","connected","connect_failed","writes_ok","events_received","events_per_write_per_conn","delivery_ms"):
        if k in b: print("   ", k, b[k])
    for s,v in sorted((b.get("steps") or {}).items()): print("   ", s, v)
    if b.get("errors"): print("    errors", json.dumps(b["errors"])[:900])
'
}

start_replica() { # name port extra-env...
  local name="$1" port="$2"; shift; shift
  mkdir -p "$W/run-$name"
  (cd "$W/run-$name" && exec env OPEN_LOOP_PORT="$port" "$@" "$W/bin/open-loop" serve >> "$OUT/replica-$name.log" 2>&1) &
  echo $! > "$W/$name.pid"
}

wait_ready() { # base [tries]
  for _ in $(seq 1 "${2:-150}"); do
    curl -fsS -o /dev/null "$1/healthz" 2> /dev/null && return 0
    sleep 0.1
  done
  echo "replica $1 not ready" >&2; return 1
}

HA_ENV=(OPEN_LOOP_STORAGE=s3://openloop/bench OPEN_LOOP_S3_ENDPOINT=http://127.0.0.1:9000 OPEN_LOOP_S3_ACCESS_KEY_ID=minioadmin
  OPEN_LOOP_S3_SECRET_ACCESS_KEY=minioadmin OPEN_LOOP_REDIS_URL=redis://127.0.0.1:$RPORT OPEN_LOOP_REDIS_PREFIX=bench)

start_redis() {
  redis-server --port $RPORT --save "" --appendonly no --bind 127.0.0.1 >> "$OUT/redis.log" 2>&1 &
  echo $! > "$W/redis.pid"
  for _ in $(seq 1 50); do $RCLI ping > /dev/null 2>&1 && break; sleep 0.1; done
}

start_minio() {
  mkdir -p "$W/minio-data"
  MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin minio server "$W/minio-data" --address 127.0.0.1:9000 --console-address 127.0.0.1:9001 >> "$OUT/minio.log" 2>&1 &
  echo $! > "$W/minio.pid"
  for _ in $(seq 1 100); do curl -fsS -o /dev/null http://127.0.0.1:9000/minio/health/live 2> /dev/null && break; sleep 0.1; done
}

stop_all() {
  for n in A B trace minio redis; do
    p=$(pids $n); [ -n "$p" ] && kill -TERM "$p" 2> /dev/null
    rm -f "$W/$n.pid"
  done
  sleep 1
}

ob() { olbench "$@"; }
nloops() { curl -fsS -m 120 "${1:-$B}/api/v1/loops" | python3 -c 'import json,sys; print(len(json.load(sys.stdin)["loops"]))' 2> /dev/null || echo "?"; }

SIG='{"summary":"bench signal {n}","metrics":{"checkout_conversion_bps":330},"severity":"info"}'
MCPGET='{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"loop_get","arguments":{"id":"{id}"}}}'

local_baseline() {
  echo "#### LOCAL BASELINE (1 replica, local FS, no Redis)"
  rm -rf "$W/run-A" "$W/local-data"
  start_replica A 8081 OPEN_LOOP_DATA_DIR="$W/local-data"
  wait_ready $A || { tail -20 "$OUT/replica-A.log"; return 1; }
  curl -s -m 10 $A/readyz; echo
  L="$OUT/ids-local.txt"; LO="$OUT/ids-local-obs.txt"; : > "$L"; : > "$LO"
  phase local/healthz_c64 -- ob -bases $A -c 64 -d 5s -path /healthz
  phase local/lifecycle_c1 -- ob -mode lifecycle -bases $A -c 1 -d 8s -out "$L"
  phase local/lifecycle_c8 -- ob -mode lifecycle -bases $A -c 8 -d 10s -out "$L"
  phase local/lifecycle_c32 -- ob -mode lifecycle -bases $A -c 32 -d 10s -out "$L"
  ob -mode lifecycle -steps create -bases $A -c 4 -d 3s -out "$LO" > /dev/null
  echo "loops now: $(nloops "$A")"
  phase local/loop_get_c1 -- ob -bases $A -c 1 -d 5s -path '/api/v1/loops/{id}' -ids "$L"
  phase local/loop_get_c32 -- ob -bases $A -c 32 -d 8s -path '/api/v1/loops/{id}' -ids "$L"
  phase local/loop_list_c1 -- ob -bases $A -c 1 -d 5s -path /api/v1/loops
  phase local/loop_list_c8 -- ob -bases $A -c 8 -d 8s -path /api/v1/loops
  phase local/signal_ingest_c16_own -- ob -bases $A -c 16 -d 8s -method POST -path '/api/v1/loops/{id}/signals' -body "$SIG" -ids "$LO" -idmode own
  stop_all
}

ha_up() {
  rm -rf "$W/minio-data" "$W/run-A" "$W/run-B"
  start_redis; start_minio
  mc alias set bench http://127.0.0.1:9000 minioadmin minioadmin > /dev/null && mc mb -p bench/openloop > /dev/null
  : > "$OUT/s3trace.jsonl"
  mc admin trace --json bench >> "$OUT/s3trace.jsonl" 2> /dev/null &
  echo $! > "$W/trace.pid"
  start_replica A 8081 "${HA_ENV[@]}"; start_replica B 8082 "${HA_ENV[@]}"
  wait_ready $A && wait_ready $B || { tail -30 "$OUT/replica-A.log"; return 1; }
  curl -s -m 10 $A/readyz; echo; curl -s -m 10 $B/readyz; echo
}

ha_core() {
  echo "#### HA (2 replicas + MinIO + Redis)"
  ha_up || return 1
  H="$OUT/ids-ha.txt"; HO="$OUT/ids-ha-obs.txt"; : > "$H"; : > "$HO"
  phase ha/idle_0_loops_10s -- sleep 10
  phase ha/healthz_c64 -- ob -bases $A,$B -c 64 -d 5s -path /healthz
  phase ha/readyz_c16 -- ob -bases $A,$B -c 16 -d 5s -path /readyz
  phase ha/lifecycle_c1_same -- ob -mode lifecycle -bases $A,$B -routing same -c 1 -d 12s -out "$H"
  phase ha/lifecycle_c8_same -- ob -mode lifecycle -bases $A,$B -routing same -c 8 -d 15s -out "$H"
  phase ha/lifecycle_c32_same -- ob -mode lifecycle -bases $A,$B -routing same -c 32 -d 15s -out "$H"
  phase ha/lifecycle_c8_random_lb -- ob -mode lifecycle -bases $A,$B -routing random -c 8 -d 20s -out "$H"
  echo "loops now: $(nloops)"
  phase ha/loop_get_c1 -- ob -bases $A,$B -c 1 -d 5s -path '/api/v1/loops/{id}' -ids "$H"
  phase ha/loop_get_c32 -- ob -bases $A,$B -c 32 -d 8s -path '/api/v1/loops/{id}' -ids "$H"
  phase ha/mcp_loop_get_c32 -- ob -bases $A,$B -c 32 -d 8s -method POST -path /mcp -body "$MCPGET" -ids "$H"
  phase ha/loop_list_c1 -- ob -bases $A,$B -c 1 -d 6s -path /api/v1/loops
  phase ha/loop_list_c8 -- ob -bases $A,$B -c 8 -d 8s -path /api/v1/loops
  ob -mode lifecycle -steps create -bases $A,$B -c 4 -d 4s -out "$HO" > /dev/null
  phase ha/signal_ingest_c16_own_sticky -- ob -bases $A,$B -routing sticky -c 16 -d 10s -method POST -path '/api/v1/loops/{id}/signals' -body "$SIG" -ids "$HO" -idmode own
  phase ha/signal_ingest_c16_own_random_lb -- ob -bases $A,$B -routing random -c 16 -d 10s -method POST -path '/api/v1/loops/{id}/signals' -body "$SIG" -ids "$HO" -idmode own
  phase ha/signal_ingest_c16_one_loop_random_lb -- ob -bases $A,$B -routing random -c 16 -d 10s -method POST -path '/api/v1/loops/{id}/signals' -body "$SIG" -ids "$HO" -idmode single
  phase ha/sse_1000conns_sticky_writes -- ob -mode sse -bases $A,$B -routing sticky -c 1000 -d 10s -ids "$HO"
  phase ha/sse_5000conns_sticky_writes -- ob -mode sse -bases $A,$B -routing sticky -c 5000 -d 10s -ids "$HO"
}

ha_scale() {
  echo "#### HA scale: autonomous loops (cadence 3600 s) holding leases"
  AU="$OUT/ids-ha-auto.txt"; : > "$AU"
  phase ha/create_autonomous_c16_via_A_40s -- ob -mode lifecycle -steps create -cadence 3600 -bases $A -c 16 -d 40s -out "$AU"
  echo "loops now: $(nloops); autonomous: $(wc -l < "$AU"); redis keys: $($RCLI dbsize)"
  sleep 8
  phase ha/idle_with_autonomous_20s -- sleep 20
  phase ha/loop_list_c1_at_scale -- ob -bases $A,$B -c 1 -d 8s -path /api/v1/loops
  phase ha/loop_get_c32_at_scale -- ob -bases $A,$B -c 32 -d 8s -path '/api/v1/loops/{id}' -ids "$OUT/ids-ha.txt"
  phase ha/healthz_c64_at_scale -- ob -bases $A,$B -c 64 -d 5s -path /healthz
}

ha_faults() {
  echo "#### HA faults"
  AU="$OUT/ids-ha-auto.txt"
  # Loops were created through A, so A holds their leases. Write through B only.
  (sleep 10; echo "kill -9 A at $(date +%T)"; kill -9 "$(pids A)") &
  fp=$!
  phase ha/fault_kill9_A_at_10s_writes_via_B_30s -- ob -bases $B -c 8 -d 30s -method POST -path '/api/v1/loops/{id}/signals' -body "$SIG" -ids "$AU" -idmode own -timeout 90s
  wait $fp
  echo "B readyz: $(curl -s -m 10 $B/readyz)"
  start_replica A 8081 "${HA_ENV[@]}"; t0=$(date +%s.%N); wait_ready $A 600; echo "A restart to healthz: $(python3 -c "import time;print(round(time.time()-$t0,2))") s with $(nloops) loops"
  (sleep 5; echo "FLUSHALL at $(date +%T)"; $RCLI flushall > /dev/null) &
  fp=$!
  phase ha/fault_redis_flushall_at_5s_writes_20s -- ob -bases $A,$B -routing sticky -c 8 -d 20s -method POST -path '/api/v1/loops/{id}/signals' -body "$SIG" -ids "$AU" -idmode own -timeout 90s
  wait $fp
  (sleep 5; echo "redis down at $(date +%T)"; kill -9 "$(pids redis)"; sleep 10; start_redis; echo "redis up at $(date +%T)") &
  fp=$!
  phase ha/fault_redis_down_5s_to_15s_writes_35s -- ob -bases $A,$B -routing sticky -c 8 -d 35s -method POST -path '/api/v1/loops/{id}/signals' -body "$SIG" -ids "$AU" -idmode own -timeout 90s
  wait $fp
  echo "A readyz: $(curl -s -m 10 $A/readyz)"; echo "B readyz: $(curl -s -m 10 $B/readyz)"
  (sleep 5; echo "minio down at $(date +%T)"; kill -9 "$(pids minio)"; sleep 10; start_minio; echo "minio up at $(date +%T)") &
  fp=$!
  phase ha/fault_minio_down_5s_to_15s_writes_35s -- ob -bases $A,$B -routing sticky -c 8 -d 35s -method POST -path '/api/v1/loops/{id}/signals' -body "$SIG" -ids "$AU" -idmode own -timeout 120s
  wait $fp
  sleep 3
  echo "A readyz: $(curl -s -m 10 $A/readyz)"; echo "B readyz: $(curl -s -m 10 $B/readyz)"
  phase ha/after_faults_signal_c8 -- ob -bases $A,$B -routing sticky -c 8 -d 8s -method POST -path '/api/v1/loops/{id}/signals' -body "$SIG" -ids "$AU" -idmode own
  for n in A B; do p=$(pids $n); echo "$n alive: $([ -d /proc/$p ] && echo yes || echo NO) rss_mb=$(awk '/VmRSS/{print int($2/1024)}' /proc/$p/status 2> /dev/null)"; done
  echo "replica log warnings/errors:"; grep -c -i "error\|warn\|crash" "$OUT"/replica-*.log
  grep -h -i "error\|crash" "$OUT"/replica-*.log | cut -c1-260 | sort | uniq -c | sort -rn | head -25
}

ha_small() {
  echo "#### SMALL: fresh HA stack, ~40 autonomous loops created through A"
  ha_up || return 1
  AU="$OUT/ids-ha-auto.txt"; : > "$AU"
  ob -mode lifecycle -steps create -cadence 3600 -bases $A -c 2 -d 1s -out "$AU.all" > /dev/null
  head -40 "$AU.all" > "$AU"; echo "autonomous loops: $(wc -l < "$AU.all") (using 40)"; sleep 8
  phase small/idle_20s -- sleep 20
  phase small/signal_c8_own_via_A -- ob -bases $A -c 8 -d 8s -method POST -path '/api/v1/loops/{id}/signals' -body "$SIG" -ids "$AU" -idmode own
}

ha_threshold() {
  echo "#### THRESHOLD: grow autonomous loops through both replicas"
  T="$OUT/ids-thr.txt"; : > "$T"
  for target in 250 500 1000 1500 2000 3000; do
    while [ "$(wc -l < "$T")" -lt "$target" ]; do
      ob -mode lifecycle -steps create -cadence 3600 -bases $A,$B -routing random -c 8 -d 3s -out "$T" > /dev/null
      sed -i '/^$/d' "$T"
    done
    sleep 20
    echo "--- autonomous loops (this stage): $(wc -l < "$T"); redis keys: $($RCLI dbsize)"
    phase "thr/idle_10s_at_$target" -- sleep 10
    tail -8 "$T" > "$T.own"
    phase "thr/signal_c8_own_sticky_at_$target" -- ob -bases $A,$B -routing sticky -c 8 -d 8s -method POST -path '/api/v1/loops/{id}/signals' -body "$SIG" -ids "$T.own" -idmode own -timeout 30s
    phase "thr/loop_get_c8_at_$target" -- ob -bases $A,$B -c 8 -d 5s -path '/api/v1/loops/{id}' -ids "$T.own" -timeout 30s
  done
}

resume_up() {
  echo "#### RESUME: cold start of the whole stack on existing bucket"
  start_redis; start_minio
  mc alias set bench http://127.0.0.1:9000 minioadmin minioadmin > /dev/null
  mc admin trace --json bench >> "$OUT/s3trace.jsonl" 2> /dev/null &
  echo $! > "$W/trace.pid"
  t0=$(date +%s.%N); start_replica A 8081 "${HA_ENV[@]}"; start_replica B 8082 "${HA_ENV[@]}"
  wait_ready $A 1200 && wait_ready $B 1200 || { tail -30 "$OUT/replica-A.log"; return 1; }
  echo "cold start both replicas to healthz: $(python3 -c "import time;print(round(time.time()-$t0,2))") s"
  echo "loops now: $(nloops); redis keys: $($RCLI dbsize)"
  sleep 15
  echo "redis keys after 15s: $($RCLI dbsize)"
  phase ha/idle_after_cold_start_20s -- sleep 20
  echo "redis keys: $($RCLI dbsize)"
}

case "${1:-all}" in
  setup) setup ;;
  all)
    setup || exit 1
    trap stop_all EXIT
    stop_all; rm -f "$RES" "$OUT"/*.log "$OUT"/*.txt "$OUT"/*.jsonl "$OUT"/*.gz; : > "$OUT/s3trace.jsonl"
    for s in ${BENCH_STAGES:-local_baseline ha_core ha_scale ha_faults}; do "$s" || { echo "stage $s failed, aborting" >&2; exit 1; }; done
    stop_all
    (cd "$OUT" && gzip -f s3trace.jsonl 2> /dev/null; tar czf "$W/bench-out.tgz" --exclude 's3trace.jsonl.gz' .)
    ;;
  stages)
    setup || exit 1
    trap stop_all EXIT
    for s in ${BENCH_STAGES:?set BENCH_STAGES}; do "$s" || exit 1; done
    ;;
  *)
    echo "usage: $0 [setup | all | stages]" >&2
    exit 2
    ;;
esac
