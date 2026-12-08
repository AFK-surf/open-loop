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

1. **Pure Domain (`server/src/open_loop/model.gleam`, mirrored in `ui/packages/loop_core/src/model.pion`)**
   - Zero I/O, pure state machine enforcing:
     - `Building` can NEVER transition directly to `Reflecting` or `Converged`.
     - `AwaitingPrReview` enters `Reflecting` ONLY on verified `HumanMergedPr(commit_sha)`.
     - `Pause` preserves `paused_from`; `HumanMergedPr` arriving while `Paused` in `AwaitingPrReview` is queued in `pending_merge_sha` and replayed on `Resume`.
     - `MaxCyclesReached` transitions cleanly to `Paused(paused_from: Some(Observing))` and clears `pending_merge_sha` so resuming never re-reflects.
     - Strict allowlists for `repo`, `base_branch`, `l4es_target`, `sandbox_driver`, `commit_sha`, and SSRF-safe public `probe_url`.

2. **Minimal Port Boundaries**
   - `server/src/open_loop/sandbox.gleam` + `open_loop_exec_ffi.erl`:
     - `SandboxProvider` (`provision`, `exec`, `teardown`, `handle_for_name`) + `with_sandbox` guaranteed-teardown combinator.
     - **L4ES driver**: `{name}.<workspace>@<host>` SSH front-door (`create <name> --size <size>`, cold-boot SSH exit-255 retry, POSIX-quoted remote args, `StrictHostKeyChecking=yes` when `known_hosts` is configured, guaranteed `rm <name> --force`).
     - **Local driver**: isolated per-run workspace directory (`cwd` pinned to sandbox dir, server secrets scrubbed from child env).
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
   - `factory_supervisor` (`Temporary` per-loop `worker` children, named `process.Name`)
   - `registry` (reconciles any `Building` loops interrupted by crash/restart on init, spawns workers only for existing loops, evicts on `ProcessDown`)
   - `mist` (HTTP/SSE server)
   - Because `factory_supervisor` sits ahead of `registry` in `RestForOne`, any restart of `store` synchronously terminates all old workers before a new `registry` starts — eliminating dual-writer races and stale PIDs.

4. **Async Build Ownership (`server/src/open_loop/worker.gleam`)**
   - Each active loop is owned by one single-writer `worker` actor.
   - `solution.approve` transitions `Planning -> Building`, persists a `running` `BuildRun`, spawns a monitored unlinked build runner, and returns `202 Accepted` immediately.
   - `loop.pause` during `Building` immediately kills the runner process, triggers best-effort sandbox teardown, marks the run `cancelled`, and pauses cleanly.
   - On `BuildFinished`, the worker re-reads fresh state from `store` before persisting `AwaitingPrReview` or `BuildFailed`.
   - When a loop reaches `Converged`, its worker stops cleanly so idle converged loops consume zero processes.

5. **Agent-First Single Source of Truth (`server/src/open_loop/ops.gleam`) & Unified HTTP Security (`http.gleam`)**
   - Every user-facing capability (17 ops) is declared once in `ops.all()` and mechanically projected to REST `/api/v1/*`, OpenAPI 3.1 `/openapi.json`, and Streamable HTTP MCP `/mcp` (3-way parity enforced by automated tests).
   - Unified security middleware: anti-DNS-rebinding loopback `Host` allowlist in tokenless mode (including GET & SSE), constant-time Bearer token auth (`OPEN_LOOP_TOKEN`), same-origin `Origin` + `Content-Type: application/json` mutation guard.

6. **Single-File Distribution & Native GPU Web UI**
   - `beamc` (`v2026.12.10`) AOT-compiles Gleam + OTP 29 + embedded `ui` assets into one standalone native binary with zero external database dependency.
   - `ui/` is built with pure Pion + Invar (`packages/lg` Apple dual-layer solid paper surfaces + floating Liquid Glass controls) compiled to `wasm32` + WebGL2.
