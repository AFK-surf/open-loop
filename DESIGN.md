# Open Loop — Architecture & Design

Open Loop is an open-source, self-hosted continuous product improvement control plane built on **1 Loop = 1 Persistent [Monoid](https://github.com/AFK-surf/monoid) Agent Chat**.

## 1. Core Four-Stage Loop (Zero Internal LLM · Zero Sandbox)

```
Monoid Agent Chat (1 Loop = 1 Persistent Chat — holds workspace, tools, and ALL intelligence)
   │  MCP: signal_ingest / suggestion_create / solution_create / run_report_pr / reflection_create
   ▼
1. Observe  ──► 2. Suggest & Plan ──► 3. Build & PR ──► Auto-Merge (default) ──► 4. Reflect
   ▲                                      │                  │                       │
   │                                 session_send      (manual opt-in)        Loop Memory
   └───────────────────────── next cycle if target unmet ────────────────────────────┘
                                                                          Converged → chat_archive
```

## 2. Layered OTP Architecture (Unidirectional Dependencies)

1. **Pure Domain (`server/src/open_loop/model.gleam` — single source of truth; `ui/packages/loop_core` is strictly read-only projection)**
   - Zero I/O, zero LLM calls, zero sandbox types.
   - Enforces lifecycle invariants:
     - `MergePolicy` defaults to `AutoMerge` (`"auto"`); `ManualReview` (`"manual"`) is opt-in.
     - `Loop` stores `metric_unit`, `merge_policy`, `monoid: MonoidChatConfig`, and its 1:1 `monoid_chat: Option(String)`.
     - `Signal` stores primary `metric_value: Option(Int)` plus arbitrary `metrics: Dict(String, Int)` reported by the agent.
     - `Pause` preserves `paused_from`; `PrMerged` arriving while `Paused` in `AwaitingPrReview` is queued in `pending_merge_sha` and replayed on `Resume`.
     - `MaxCyclesReached` transitions to terminal `Exhausted`.

2. **Minimal Port Boundaries**
   - `server/src/open_loop/monoid.gleam`:
     - `MonoidClient` (`ensure_chat`, `send_turn`, `archive_chat`).
     - Real Streamable HTTP MCP client (`OPEN_LOOP_MONOID_MCP_URL`, optional `OPEN_LOOP_MONOID_TOKEN`) calling Monoid `chat_create` (idempotent per `open-loop-<loop_id>`), `session_send`, and `chat_archive`, plus zero-config `local_client()` fallback.
   - `server/src/open_loop/vcs.gleam`:
     - `VcsProvider` (`open_pr`, `get_pr_status`, `merge_pr`).
     - Real GitHub REST API v3 provider (`PUT /repos/{owner}/{repo}/pulls/{n}/merge` squash merge, returning `MergePending` on HTTP 405/409 so autonomous ticks retry cleanly once CI checks pass) + deterministic `dry_run_vcs_provider`.

3. **OTP Supervision Tree (`server/src/open_loop.gleam`)**
   - The root starts the object cache before the application subtree. Cache restarts are independent of the application.
   - Store startup prepares and migrates durable records before serving. Callers perform storage I/O directly, with per-object compare-and-swap and a replica-local ETag cache.
   - Dependent services use `RestForOne`, including `events` (SSE pub/sub), `registry` (autonomous Loop discovery and routing), the worker factory supervisor, and `mist` (HTTP/SSE).
   - Persistent Monoid Chats outlive Open Loop restarts, so `Building` loops seamlessly accept `run_report_pr` after a restart.

4. **Deterministic Per-Loop OTP Worker (`server/src/open_loop/worker.gleam`)**
   - Strictly deterministic: ZERO internal LLM calls, ZERO hardcoded metric probes, ZERO standalone build sandboxes.
   - Deduplicates autonomous wake-up prompts per `(stage, cycle)` via `last_prompt_key` so ticks never spam `session_send` while a Monoid Chat turn is running.
   - In `AwaitingPrReview`, automatically calls `vcs.merge_pr` when `merge_policy == AutoMerge`, marks the run `"merged"`, enters `Reflecting`, and sends a post-merge measurement prompt to the same Monoid Chat.
   - Archives the Monoid Chat best-effort once `Converged` or `Exhausted`.

5. **Agent-First Single Source of Truth (`server/src/open_loop/ops.gleam`) & Unified HTTP Security (`http.gleam`)**
   - Every capability (21 ops, including `signal.ingest`, `suggestion.create`, `solution.create`, `run.report_pr`, `run.record_merge`, `reflection.create`) is declared once in `ops.all()` and mechanically projected to REST `/api/v1/*`, OpenAPI 3.1 `/openapi.json`, and Streamable HTTP MCP `/mcp`.
   - Allows reverse-proxy/LAN `Host` headers and empty-body `POST` calls without `Content-Type`, while enforcing constant-time Bearer token auth (`OPEN_LOOP_TOKEN`), same-origin `Origin` checks, and `415` on non-empty non-JSON `POST` payloads.

6. **Single-File Distribution & Native GPU Web UI**
   - `beamc` (`v2026.12.10`) AOT-compiles Gleam + OTP 29 + embedded `ui` assets into one standalone native executable.
   - `ui/` is built with pure Pion + Invar (`wasm32` + WebGL2) with live SSE updates, adaptive 3-pane/2-pane Desktop (`>= 1030px` / `820..1029px`) and Mobile Native iOS HIG (`< 820px`) layouts, verified by `lg::assert_apple_ui` and 3x offscreen renders.
