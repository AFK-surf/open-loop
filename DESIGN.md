# Open Loop — Architecture & Design

Open Loop is an open-source, self-hosted continuous product improvement agent inspired by Google Stitch Loop (*"Find what moves the needle. Loop until it does"*).

## 1. Core Four-Stage Loop

```
Signals (probe / webhook / GitHub / CLI / MCP)
   │
   ▼
Suggestions ──► Solutions (tradeoffs + file scope + verification plan)
                    │
                    ▼
             Build (async L4ES microVM or local sandbox → coding agent → tests → GitHub PR)
                    │
                    ▼  [HUMAN REVIEW & MERGE GATE — NEVER AUTO-MERGED]
                 Reflect (post-merge metric delta + Loop Memory → next cycle or Converged)
```

## 2. Layered OTP Architecture (Unidirectional Dependencies)

1. **Pure Domain (`server/src/open_loop/model.gleam` — single source of truth; `ui/packages/loop_core` is strictly read-only projection)**
   - Zero I/O, pure state machine enforcing:
     - `Building` can NEVER transition directly to `Reflecting` or `Converged`.
     - `AwaitingPrReview` enters `Reflecting` ONLY on verified `HumanMergedPr(commit_sha)` and clears `post_merge_metric` so Reflect requires a fresh post-merge observation carrying a `metric_value` (HTTP 4xx/5xx probe responses emit `metric_value: null`).
     - `Pause` preserves `paused_from`; `HumanMergedPr` arriving while `Paused` in `AwaitingPrReview` is queued in `pending_merge_sha` and replayed on `Resume`.
     - `MaxCyclesReached` transitions to terminal `Exhausted` (cannot be bypassed via `Resume`).
     - Strict allowlists for `repo`, `base_branch`, `l4es_target`, `sandbox_driver`, `commit_sha`, and SSRF-safe public `probe_url`.

2. **Minimal Port Boundaries**
   - `server/src/open_loop/sandbox.gleam` + `open_loop_exec_ffi.erl`:
     - `SandboxProvider` (`provision`, `exec`, `teardown`, `handle_for_name`) + `with_sandbox` guaranteed-teardown combinator.
     - **L4ES driver**: `{name}.<workspace>@<host>` SSH front-door (`create <name> --size <size>`, idempotent cold-boot `true` readiness probe with exit-255 retry, POSIX-quoted remote command execution without retrying non-idempotent build commands, `StrictHostKeyChecking=yes` when `known_hosts` is configured, guaranteed `rm <name> --force`). In Phase 1, L4ES supports dry-run probing and commands preinstalled in the microVM image; automatic build-script upload and short-lived git credential forwarding into L4ES microVMs is a planned follow-up.
     - **Local driver**: isolated per-run workspace directory (`cwd` pinned to sandbox dir, Open Loop secrets scrubbed from child env). Live GitHub PR mode runs `OPEN_LOOP_BUILD_COMMAND` (receiving `OPEN_LOOP_REPO`, `OPEN_LOOP_BASE_BRANCH`, `OPEN_LOOP_BRANCH`, `OPEN_LOOP_CODING_AGENT`, `OPEN_LOOP_SOLUTION_TITLE`, `OPEN_LOOP_VERIFICATION_PLAN`) and opens a real GitHub PR via `VcsProvider`.
     - `exec_argv/5` uses direct `execve` (`open_port({spawn_executable, ...})`), resolves non-slash binaries strictly via `PATH`, caps output at 1 MiB, and escalates timeout kills `SIGTERM -> SIGKILL`.
     - Live GitHub PR builds require `OPEN_LOOP_BUILD_COMMAND` (coding-agent script receiving `OPEN_LOOP_*` env vars); without `OPEN_LOOP_GITHUB_TOKEN`, builds run in explicit `dry-run://` mode (never fabricating clickable GitHub URLs).
   - `server/src/open_loop/llm.gleam`:
     - `LlmProvider` (`propose_suggestions`, `design_solution`, `summarize_reflection`).
     - Real OpenAI-compatible Chat Completions over `gleam_httpc` (30s timeout, injects recent signals & Loop Memory into prompts, surfaces errors explicitly without silent fallback) + deterministic `heuristic_provider` when no LLM env vars are configured.
   - `server/src/open_loop/vcs.gleam`:
     - `VcsProvider` exposes **ONLY** `open_pr` and `get_pr_status` — structurally zero merge capability.
     - Real GitHub REST API v3 provider (15s timeout, also verifies human merges during `run.record_merge`) + explicit `dry_run_vcs_provider`.
   - `server/src/open_loop/probe.gleam`:
     - SSRF-safe HTTP latency collector (`follow_redirects: False`, 10s timeout).

3. **Single-Root OTP `RestForOne` Supervision Tree (`server/src/open_loop.gleam`)**
   - `store` (serialized atomic fsync file store, named `process.Name`)
   - `events` (monitored SSE pub/sub hub, named `process.Name`)
   - `registry` (triggers async startup reconciliation of any `Building` loops interrupted by crash/restart, spawns workers only for existing loops, evicts on `ProcessDown`)
   - `factory_supervisor` (`Temporary` per-loop `worker` children, named `process.Name`)
   - `mist` (HTTP/SSE server)
   - Placing `registry` ahead of `factory_supervisor` in `RestForOne` guarantees that even a standalone `registry` restart terminates all old workers synchronously before restarting `registry` — eliminating dual-writer races. In addition, each worker self-heals `Building` on start if a prior worker crashed.

4. **Async Cooperative-Cancel Build & 24/7 Cadence Ownership (`server/src/open_loop/worker.gleam`)**
   - Each active loop is owned by one single-writer `worker` actor.
   - When `cadence_ms > 0` (`cadence_seconds` in `loop.create`), the worker runs an epoch-guarded OTP `process.send_after` timer that autonomously probes metrics, advances stages (`Observing -> Suggesting -> Planning -> Building`), polls GitHub PR merge status in `AwaitingPrReview`, and reflects once a fresh post-merge signal carrying a `metric_value` arrives — cancelled on `Pause` and re-armed on `Resume` (and auto-started on server boot by `registry`).
   - `solution.approve` transitions `Planning -> Building`, persists a `running` `BuildRun`, spawns a worker-monitored build runner, and returns `202 Accepted` immediately.
   - `loop.pause` during `Building` sends a cooperative `open_loop_cancel` signal to the runner; `open_loop_exec_ffi` immediately terminates the OS child process (`SIGTERM -> 200ms -> SIGKILL`), skips `open_pr`, runs `provider.teardown` sequentially via `with_sandbox`, and only then replies to `Pause` (if `open_pr` had already completed before cancel took effect, the opened PR is tracked and paused in `AwaitingPrReview` so no PR is ever orphaned).
   - On `BuildFinished`, the worker re-reads fresh state from `store` before persisting `AwaitingPrReview` or `BuildFailed`.

5. **Agent-First Single Source of Truth (`server/src/open_loop/ops.gleam`) & Unified HTTP Security (`http.gleam`)**
   - Every user-facing capability (17 ops) is declared once in `ops.all()` and mechanically projected to REST `/api/v1/*`, OpenAPI 3.1 `/openapi.json`, and Streamable HTTP MCP `/mcp` (3-way parity enforced by automated tests).
   - Unified security middleware: anti-DNS-rebinding loopback `Host` allowlist in tokenless mode (including GET & SSE), constant-time Bearer token auth (`OPEN_LOOP_TOKEN`), same-origin `Origin` + `Content-Type: application/json` mutation guard.

6. **Single-File Distribution & Native GPU Web UI**
   - `beamc` (`v2026.12.10`) AOT-compiles Gleam + OTP 29 + embedded `ui` assets into one standalone native binary with zero external database dependency.
   - `ui/` is built with pure Pion + Invar compiled to `wasm32` + WebGL2, organized around a centralized component system (`ui/packages/loop_ui/src/look.pion` + `packages/lg` mobile-native navigation & sheets): desktop (`>= 820px`) renders a 3-pane neutral workspace with centered `720px` continuous causal activity timeline and `240px` Properties rail (`12 / 14 / 16` Inter, `400 / 500`, `0.5px` borders, `Shadow::Xs`), while mobile (`< 820px`) renders a mobile-native iOS HIG shell (`lg::PageShell` floating Liquid Glass chrome, `InsetGrouped` touch rows with disclosure chevrons, `13 / 16 / 20` scale, `44pt` thumb-friendly controls), verified by `lg::assert_apple_ui` and 3x offscreen renders.
