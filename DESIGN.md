# Open Loop — Architecture & Product Design

## 1. Product Goal

**Open Loop** is an open-source, self-hosted continuous product improvement agent inspired by Google Stitch Loop (*"Find what moves the needle. Loop until it does."*).

Unlike one-shot coding assistants that stop when a pull request is opened, Open Loop runs 24/7 after launch:
1. **Signals → Suggestions**: Continuously ingests live signals (HTTP/Prometheus/JSON probes, webhooks, CLI/MCP push, GitHub issues & CI status, error/latency/a11y/security scans) and synthesizes evidence-backed, metric-ranked **Suggestions**.
2. **Solutions**: Explores the target repository and outlines concrete **Solutions** with architectural tradeoffs, file scope, expected metric lift, risk assessment, and verification plan.
3. **Build (L4ES Sandboxed PR)**: Provisions an isolated microVM sandbox via **L4ES** (SSH front-door protocol `{name}.<workspace>@<l4es-host>`, with configurable `OPEN_LOOP_L4ES_TARGET` / `OPEN_LOOP_L4ES_SIZE` / `OPEN_LOOP_L4ES_KEY_FILE`, plus a local git-worktree driver for offline/dev testing), clones the target repo, runs a pluggable coding agent (Claude Code, Codex, Gemini CLI, or custom command), executes verification checks, collects evidence, tears down the sandbox, and opens a **GitHub Pull Request**.
   - **Hard Safety Invariant**: Open Loop **never** auto-merges a PR. Every Build run stops at `awaiting_pr_review` until a human reviews and merges the PR.
4. **Reflect**: Tracks PR merge and deployment markers, monitors the target metric over an evaluation window, computes before/after delta and verdict (`improved` / `neutral` / `regressed`), persists learnings into **Loop Memory**, and starts the next cycle automatically if the goal metric has not converged.

## 2. Technology Stack (Self-Developed Core)

- **Backend & 24/7 Loop Orchestrator (`server/`)**: **Gleam + OTP 29**, compiled AOT to a **single native executable** with [`AFK-surf/beamc`](https://github.com/AFK-surf/beamc) (`v2026.12.10`).
  - OTP supervision tree (`loop_sup` + per-loop `loop_worker` actors) gives true fault isolation for long-running loops, timers, signal pollers, subprocess supervision, and live SSE fan-out.
  - Zero external database required: atomic JSON/JSONL file store under `OPEN_LOOP_DATA_DIR`, behind a clean storage module so external backends can be added later without changing domain logic.
  - **Single-Source-of-Truth Agent-First API (`server/src/open_loop/ops.gleam`)**: Every capability is declared once in `ops.gleam` and mechanically projected to REST (`/api/v1/*`), OpenAPI 3.1 (`/openapi.json`), and MCP (`/mcp`, JSON-RPC 2.0). CI rejects any business route that bypasses `ops.gleam`.
  - Web frontend is embedded inside the single executable (`beamc --embed open_loop/priv=<web>`).
- **Frontend & Verified Core (`ui/`)**: **Pion** (`AFK-surf/pion`) + **Invar** (`AFK-surf/invar`), compiled to **`wasm32` + WebGL2**.
  - `ui/packages/loop_core`: Pure Pion 4-stage loop state machine (`Observing → Suggesting → Planning → Building → AwaitingPR → Reflecting → Converged | Paused`), metric evaluator, and JSON protocol codecs. Designed for `#verify` compatibility: no closures or `World`, integer timestamps/basis-points, and mechanical enforcement of the no-auto-merge and single-active-build invariants.
  - `ui/packages/loop_ui`: Invar Apple dual-layer UI using `packages/lg` exclusively — solid paper surfaces (`lg::SurfaceCard` / `lg::SurfaceSection`) for signals, metric sparklines, solution tradeoffs, PR diffs, and reflection verdicts; floating Liquid Glass navigation and action capsules (`lg::PageShell`, `lg::BarPillGroup`, `lg::LiquidButton`) above scrolling content. Zero hand-rolled `Glass::liquid`, verified by `lg::assert_apple_ui`.
  - `ui/packages/loop_web`: `wasm32` + WebGL2 browser entry point + thin `open_loop.js` bridge (`/api/v1/*` fetch + `/api/v1/events` SSE).
  - `ui/packages/loop_shots` *(Phase 2)*: Native offscreen PNG verification via `film::picture` (Apple Metal / Linux EGL+GLES3).

## 3. Repository Layout

```text
server/                     # Gleam + OTP 29 backend (beamc v2026.12.10 single native binary)
  gleam.toml                # Gleam package & OTP applications
  native/open_loop_boot.erl # Single-file OTP boot entry (beamc --entry open_loop_boot:main/1)
  release.escript           # Compiles embedded release specs + inputs.txt + keep.txt
  priv/                     # Stand-in web page (replaced by beamc --embed in native build)
  src/
    open_loop.gleam         # CLI entry: open-loop [serve | smoke | version]
    open_loop_ffi.erl       # Erlang FFI: plain_arguments, version, embedded web_asset, atomic write
    open_loop/
      model.gleam           # Core domain types & strict JSON codecs
      store.gleam           # Atomic file-backed durable store (loops, signals, runs, reflections)
      ops.gleam             # Single source of truth: REST + OpenAPI 3.1 + MCP
      http.gleam            # mist/wisp HTTP router, SSE event stream, static embedded web assets
      events.gleam          # PubSub hub for live SSE notifications
      smoke.gleam           # Self-contained runtime smoke check
  test/                     # Gleeunit tests (model, store, ops parity, MCP, HTTP)

ui/                         # Pure Pion + Invar frontend (wasm32 + WebGL2)
  pion.toml                 # Workspace (loop_core, loop_ui, loop_shots)
  packages/
    loop_core/              # Pure Pion state machine, invariants, metric evaluator, API client
    loop_ui/                # Invar lg dual-layer control plane UI + Apple UI gate tests
    loop_shots/             # film::picture offscreen PNG snapshots
    loop_web/               # wasm32 + WebGL2 entry + web/open_loop.js bridge

scripts/
  fetch-beamc.sh            # Pinned beamc v2026.12.10 download + SHA-256 verification
  fetch-otp-src.sh          # Pinned OTP 29.1.2 NIF/kernel source + SHA-256 verification
  build-static-nifs.sh      # Static crypto + asn1rt_nif archive + synchronous standard_error
  build-server-beamc.sh     # Builds ONE self-contained server/build/native/open-loop binary
  pion-env.sh               # Pinned Pion & Invar revisions
  fetch-pion.sh             # Installs pinned pionc & invar
  build-web.sh              # wasm32 + WebGL2 bundle + import table 100% check
  smoke-beamc.sh            # Runs the single binary alone in an empty temp directory
  ci-lanes.sh               # Fail-fast parallel server ∥ ui CI lanes on one runner
  check-ci-policy.sh        # Single-job <= 3m & pin consistency gate
```

## 4. Core Domain Model & State Machine

```text
Observing ──(signals ready)──▶ Suggesting ──(suggestion selected)──▶ Planning
    ▲                                                                    │
    │                                                           (solution approved)
    │                                                                    ▼
Reflecting ◀──(human merged PR & deployed)── AwaitingPR ◀──(PR opened)── Building
    │
    ├──(metric converged to goal)──▶ Converged
    └──(goal not yet met)──────────▶ Observing (cycle + 1, memory appended)
```

- **Built-in Loop Templates**: `latency`, `security`, `accessibility`, `reliability`, `custom`.
- **Invariants enforced identically in `loop_core` (Pion) and `server` (Gleam)**:
  1. `Building` can only transition to `AwaitingPR` (with a PR URL/number) or back to `Observing` on failure — never directly to `Merged` or `Reflecting`.
  2. `AwaitingPR` can only transition to `Reflecting` upon explicit `HumanMergedPr` evidence.
  3. At most one active `BuildRun` per loop at any time.
  4. Cycle count never exceeds `max_cycles` (with optional spend caps in Phase 1).
  5. Pause preserves `paused_from` and Resume restores the exact prior stage (no orphaned PRs or duplicate builds).

## 5. Phased Execution Roadmap

- **Phase 0 (Foundation & Smoke Gate)**: Repo scaffold, `DESIGN.md`, `AGENTS.md`, `ops.gleam` (REST + OpenAPI + MCP), minimal atomic store, `beamc v2026.12.10` single-file binary smoke, Pion `loop_core` verified state machine, Invar `loop_ui` + `loop_web` wasm32 embedded shell, single-job `<= 3m` CI.
- **Phase 1 (24/7 OTP Loop Engine & End-to-End Pipeline)**: OTP supervision tree (`loop_sup` / `loop_worker`), built-in signal collectors (HTTP/Prometheus probe, webhook ingest, CLI/MCP push, GitHub issues/PRs), LLM provider adapters (OpenAI / Anthropic / Gemini / OpenRouter + deterministic test mode), isolated git worktree sandbox Build runner + GitHub PR creation, and Reflect post-merge metric evaluator + Loop Memory.
- **Phase 2 (Full Invar Control Plane UI & First Release)**: Complete 4-stage pipeline UI, metric sparklines & before/after comparison cards, template launcher, live SSE timeline, MCP config sheet, `film::picture` 3x offscreen visual verification, and `v2026.12.1` single-file release.
