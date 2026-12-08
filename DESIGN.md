# Open Loop — Architecture & Product Design

## 1. Product Goal

**Open Loop** is an open-source, self-hosted continuous product improvement agent inspired by Google Stitch Loop (*"Find what moves the needle. Loop until it does."*).

Unlike one-shot coding assistants that stop when a pull request is opened, Open Loop runs 24/7 after launch:
1. **Signals → Suggestions**: Continuously ingests live signals (HTTP metric probes, webhooks, CLI/MCP push, GitHub signals) and synthesizes evidence-backed, metric-ranked **Suggestions**.
2. **Solutions**: Explores the target repository and outlines concrete **Solutions** with architectural tradeoffs, file scope, expected metric lift, and verification plan.
3. **Build (L4ES Sandboxed PR)**: Provisions an isolated microVM sandbox via **L4ES** (SSH front-door protocol `{name}.<workspace>@<l4es-host>`, plus an isolated local git-worktree driver for environments without L4ES), runs a pluggable coding agent, executes verification checks, tears down the sandbox unconditionally, and opens a **GitHub Pull Request**.
   - **Hard Safety Invariant (Structural)**: Open Loop **never** auto-merges a PR. The VCS provider exposes only `open_pr` and `get_pr_status` (no merge operation exists), and the state machine forbids any transition from `Building` to `Reflecting` or `Converged`.
4. **Reflect**: Tracks human PR merge (`merge_commit_sha`) via GitHub API or webhook/op, evaluates post-deploy metric delta and verdict (`improved` / `neutral` / `regressed`), persists learnings into **Loop Memory**, and advances to the next cycle if the goal metric has not converged.

## 2. Layered Backend Architecture (Strict Unidirectional Dependencies)

```text
open_loop.gleam (CLI & OTP static_supervisor: RestForOne)
  ├── store.gleam             (Atomic fsync file repository, serialized actor)
  ├── events.gleam            (OTP PubSub SSE fan-out hub)
  ├── registry.gleam          (Per-loop OTP Worker lifecycle & lookup)
  │     └── worker.gleam      (Single-writer OTP Actor per Loop: cadence, active build handle, pause/resume replay)
  │           ├── sandbox/    (SandboxProvider port: l4es.gleam + local.gleam, execve-only, guaranteed teardown)
  │           ├── llm.gleam   (LlmProvider port: OpenAI-compatible HTTP client + Heuristic provider)
  │           ├── github.gleam(VcsProvider port: open_pr + get_pr_status only — NO merge method)
  │           └── probe.gleam (HTTP latency / JSON metric probe collector)
  └── mist / http.gleam       (Unified security middleware: Host allowlist, Bearer auth, Origin/JSON guard)
        └── ops.gleam         (Single Source of Truth -> REST /api/v1/*, OpenAPI 3.1, MCP /mcp)
              │
              ▼
         model.gleam          (Pure domain types, JSON codecs, state-machine invariants, input validators)
```

### Architectural Principles
1. **Single-Writer Per Loop**: Each loop is owned by one OTP `worker` actor. All stage transitions, active sandbox cancellation on `Pause`, and deferred PR merge replay on `Resume` happen inside that actor.
2. **Minimal Orthogonal Ports**: External side effects cross exactly three small records (`SandboxProvider`, `LlmProvider`, `VcsProvider`). Production and tests execute the exact same orchestrator code against real or deterministic adapters.
3. **Zero Shell Interpolation**: Subprocess execution (`open_loop_exec_ffi.erl`) uses Erlang `open_port({spawn_executable, ...}, [{args, Argv}])` (`execve`) directly — never `/bin/sh -c` with interpolated user strings.
4. **Single-Source-of-Truth API (`ops.gleam`)**: Every user-facing capability is declared once in `ops.gleam` and mechanically projected to REST `/api/v1/*`, OpenAPI 3.1 `/openapi.json`, and MCP `/mcp`.
5. **Unified Security Middleware (`http.gleam`)**:
   - Loopback mode (`OPEN_LOOP_TOKEN` unset): every request (including `GET` and SSE) must present a loopback `Host` header (`127.0.0.1`, `localhost`, `[::1]`) to prevent DNS rebinding.
   - Non-loopback `OPEN_LOOP_BIND`: server refuses to start unless `OPEN_LOOP_TOKEN` is set; all non-health API/MCP/SSE requests require constant-time `Authorization: Bearer <token>`.
   - All `POST` mutations require `Content-Type: application/json` and matching same-origin `Origin` (when sent by a browser).

## 3. Technology Stack (Self-Developed Core)

- **Backend (`server/`)**: **Gleam + OTP 29**, compiled AOT to a **single native executable** via [`AFK-surf/beamc`](https://github.com/AFK-surf/beamc) (`v2026.12.10`) with the web control plane embedded (`--embed open_loop/priv=<web>`).
- **Frontend & Verified Core (`ui/`)**: **Pion** (`AFK-surf/pion`) + **Invar** (`AFK-surf/invar`), compiled to **`wasm32` + WebGL2**.
  - `ui/packages/loop_core`: Pure Pion (`[no_io]`) 4-stage state machine, invariants, metric evaluator, and JSON codecs.
  - `ui/packages/loop_ui`: Invar `packages/lg` Apple dual-layer control plane (solid paper surfaces + floating Liquid Glass top bar, verified by `lg::assert_apple_ui`).
  - `ui/packages/loop_web`: `wasm32` + WebGL2 entry point + `open_loop.js` bridge.
  - `ui/packages/loop_shots` *(Phase 2)*: Native 3x offscreen PNG verification via `film::picture`.

## 4. Core Domain Model & State Machine

```text
Observing ──(signals ready)──▶ Suggesting ──(suggestion selected)──▶ Planning
    ▲                                                                    │
    │                                                           (solution approved)
    │                                                                    ▼
Reflecting ◀──(human merged PR)─────────── AwaitingPrReview ◀──(PR opened)── Building
    │
    ├──(metric converged to goal)──▶ Converged
    └──(goal not yet met)──────────▶ Observing (cycle + 1, memory appended)
```

- **Built-in Loop Templates**: `latency`, `security`, `accessibility`, `reliability`, `custom`.
- **Invariants enforced identically in `loop_core` (Pion) and `server` (Gleam)**:
  1. `Building` can only transition to `AwaitingPrReview` (with non-blank PR URL) or back to `Observing` on failure/cancellation — never directly to `Reflecting` or `Converged`.
  2. `AwaitingPrReview` transitions to `Reflecting` only upon explicit `HumanMergedPr` with a non-blank merge commit SHA.
  3. At most one active `BuildRun` per loop at any time.
  4. `PauseRequested` records `paused_from` and cancels any active build process; `ResumeRequested` restores `paused_from` and replays any merge recorded while paused.
  5. Cycle count never exceeds `max_cycles`.

## 5. Phased Execution Roadmap

- **Phase 0 (Done — merged `6d30502`)**: Repo foundation, `ops.gleam` (REST + OpenAPI + MCP), atomic store, `beamc v2026.12.10` single-file binary, Pion/Invar `wasm32` shell, 50s single-job CI.
- **Phase 1 (In Progress)**: Layered OTP supervision tree (`RestForOne`), per-loop `worker` actors, full 4-stage artifacts (`Suggestion`, `Solution`, `BuildRun`, `Reflection`), **L4ES** + local `SandboxProvider`, `LlmProvider`, `VcsProvider` (GitHub REST), HTTP metric probe, DNS rebinding guard, full `ops.gleam` lifecycle API & single-file 4-stage E2E.
- **Phase 2 (Next)**: Full Invar control plane UI (4-stage pipeline inspector, suggestions/solutions/PR/reflection views, sparklines & before/after metric cards, loop creator & pause/resume/advance actions, token auth UX), `loop_shots` 3x `film::picture` offscreen evidence, and first release (`v2026.12.1`).
