# AGENTS.md — Open Loop Repository Rules

## 1. Non-Negotiable Architecture Rules

1. **Fully Autonomous `1 Loop = 1 Monoid Chat` Architecture (Zero Internal LLM, Zero Sandbox)**:
   - Open Loop NEVER calls any LLM internally and NEVER manages standalone build sandboxes.
   - Each loop binds 1:1 to a persistent [`Monoid`](https://github.com/AFK-surf/monoid) Agent Chat via outbound station WebSocket connector (`GET /v1/connect`, native `comma <server> <token>` Tasks RPC: `task.invite`, `task.put`, `task.post`, `task.leave`) or optional direct Streamable HTTP MCP (`chat_create`, `session_send`, `chat_archive`). All intelligent work (measuring arbitrary product metrics, root-cause suggestions, solution plans, coding/testing/opening PRs, and post-merge reflections) runs inside that Monoid Chat and writes back via Open Loop's MCP tools (`signal_ingest`, `suggestion_create`, `solution_create`, `run_report_pr`, `reflection_create`).
   - PR merging defaults to `merge_policy = "auto"` (fully autonomous merge via `VcsProvider.merge_pr`, using squash by default). `manual` is opt-in only.
2. **Self-Developed Core Stack**:
   - Backend (`server/`): Gleam + OTP 29 compiled to a single native executable via `AFK-surf/beamc`.
   - Frontend & Core (`ui/`): Pure Pion (`AFK-surf/pion`) + Invar (`AFK-surf/invar`) compiled to `wasm32` + WebGL2 and embedded inside the single executable (`beamc --embed open_loop/priv=<web>`).
   - No third-party JS frontend frameworks, no external CDN fonts/scripts, no external database required for default operation.
   - Persistent records go through `open_loop/storage/port`. Local storage stays the zero-configuration default via `OPEN_LOOP_DATA_DIR`. S3-compatible storage uses `OPEN_LOOP_STORAGE=s3://bucket[/prefix]` and `OPEN_LOOP_S3_*` with AWS environment fallbacks. Keep S3 signing and transport on Gleam/OTP and verify them against the independently signed loopback fixture.
   - Redis is optional volatile coordination through `open_loop/broker/port`. Keep durable state in Storage and make Redis loss recoverable. Implement RESP2 and TLS with OTP, without new Hex packages or NIFs. Preserve the single-file native smoke test for shared S3 storage, Redis connectivity, and live cross-process events.
   - HA replicas share the S3/R2 prefix and Redis namespace. A renewable Redis Loop lease selects the worker. The Loop ETag fences every durable worker write, including the publication of immutable child versions. Reserve prompt and merge attempts durably before calling external providers. Cover expiry, a paused stale writer, cross-replica API handoff, and Redis reset against the protocol fixtures.
3. **Agent-First Single Source of Truth (`server/src/open_loop/ops.gleam`)**:
   - Every user-facing capability MUST be declared once in `ops.gleam`.
   - REST (`/api/v1/*`), OpenAPI 3.1 (`/openapi.json`), and MCP (`/mcp`) are mechanically projected from `ops.gleam`.
   - Tests enforce route parity: no business endpoint may bypass `ops.gleam` (transport-level `/api/v1/events` SSE, `/v1/connect` Monoid outbound WebSocket, and browser session/OAuth `/api/v1/auth/*` are the only allowed exceptions).
4. **Invar Componentized Control-Plane UI Discipline (`ui/packages/loop_ui/src/look.pion`)**:
   - All UI elements MUST be built through the centralized component library in `ui/packages/loop_ui/src/look.pion` (`Palette`, `Words`, `SectionLabel`, `DsBrandMark`, `DsStageGlyph`, `DsButton`, `DsIconButton`, `DsCodeChip`, `DsExternalLink`, `DsField`, `DsNavItem`, `MobileListRow`, `DsSegmentedFilter`, `DsTimelineEntry`, `DsPropRow`, `DsPipelineList`, `DsChart`, `DsErrorBanner`, `HLine`, `VLine`) plus `packages/lg` mobile-native chrome & overlays (`lg::PageShell`, `lg::BackButton`, `lg::BarPillGroup`, `lg::Sheet`, `lg::Icon`, `lg::provide_dark_by`). Never scatter ad-hoc colors, font sizes, or off-scale spacing inside `shell.pion`.
   - Adaptive platform architecture:
     - **Desktop (`>= 1030px` 3-pane / `820..1029px` 2-pane)**: Neutral workspace (`bg_secondary` sidebar + single full-height `0.5px`-bordered `bg_primary` sheet with centered `720px` causal activity timeline + `240px` right Properties rail, stacked inline below Activity at `820..1029px`); 3 Inter sizes (`12 / 14 / 16`, weights `400 / 500` only); spacing scale `0 / 2 / 4 / 8 / 10 / 12 / 16 / 20` (+ `24 / 32` page gutters); `0.5px` borders + `Shadow::Xs`; monochrome primary CTAs, zero colored pill/dot spam or `·` chains.
     - **Mobile Native (`< 820px`)**: Native iOS HIG shell (`lg::PageShell` floating Liquid Glass navigation bar, `lg::BackButton`, `lg::BarPillGroup`, `InsetGrouped` list with `ChevronRight` and `>= 44pt` touch targets, `13 / 16 / 20` phone type scale, safe-area bottom breathing room).
   - Zero hand-rolled `paint::Glass::liquid` in application code (enforced in CI).
   - Every UI view and overlay MUST pass `lg::assert_apple_ui(t, label=...)` (covering layout stability, scrollable hygiene, and `ui_craft_audit` in light & dark modes on desktop and mobile).
5. **Single-Job `<= 3m` CI & Railway Deploy Policy**:
   - `.github/workflows/ci.yml` MUST remain a single job `ci` with `timeout-minutes: 3` and a `> 60s` duration warning, plus the `ci-policy` job that only calls `AFK-surf/pion/.github/workflows/reusable-ci-policy.yml` pinned to the same SHA as `policy-ref`, the vendored `scripts/ci-policy/pion-check-ci-policy.sh` and every `setup-pion` action (`max-timeout: 10` for `deploy.yml`, `forbid-pr-cache-save: true`).
   - Pull requests restore caches but never save source-keyed ones (`server-v1-*`, the Pion CAS via `setup-pion`, which saves on `main` only); only toolchain caches keyed by pinned versions may be saved from a pull request. `main` runs are never cancelled.
   - The `server-v1-*` cache stays bounded: `scripts/ci-trim-beamc-cache.sh` keeps only the beamc objects the build read or wrote (marked after the restore, trimmed before the save) and drops a `packs/` above 512 MB (a stopgap until beamc evicts pack entries itself: then delete it), and after a `main` save `scripts/ci-prune-caches.sh` keeps the newest 2 `server-v1-<os>-<otp>-<gleam>-*` entries. That prune is the only step with `continue-on-error` and its own `timeout-minutes: 1`, and the only reason for the job's `actions: write`.
   - `.github/workflows/deploy.yml` is a deployment workflow (never triggered on pull requests; `push` to `main` and `workflow_dispatch` only, fork-guarded to `AFK-surf/open-loop`, `cancel-in-progress: false`, `timeout-minutes: 10`), validated by `scripts/ci-policy/open_loop_rules.py`.
   - Never split CI into multiple jobs or matrix shards; optimize parallelism inside `scripts/ci-lanes.sh`.
   - Run `sh scripts/check-ci-policy.sh` and `sh scripts/check-ci-policy.sh --self-test` before pushing workflow or script changes.
6. **Public Repository Hygiene**:
   - This is a public MIT repository. Never commit internal hostnames, private workspace links, real employee/customer emails, or internal tool paths. Use synthetic examples (`demo@example.com`, `acme/web-app`).
7. **Pinned Toolchain Versions (Keep Synchronized Across Scripts, Manifests & CI)**:
   - `OTP_VERSION`: `29.1.2`
   - `GLEAM_VERSION`: `1.19.2`
   - `REBAR3_VERSION`: `3.27.3`
   - `BEAMC_VERSION`: `v2026.12.10`
   - `PION_REV`: `21936fb8a44937e58a7c48c5f96984f3fd935cb0`
   - `INVAR_REV`: `5071a6dd8036b35993a17650be5a4f1db0e81a6c`

## 2. Fast Verification Commands

- Server tests: `cd server && gleam format --check src test && gleam test`
- UI check & tests: `source scripts/pion-env.sh && "$PIONC" check --locked ui && "$PIONC" test --locked ui`
- Single-file native binary + smoke: `bash scripts/build-server-beamc.sh && bash scripts/smoke-beamc.sh`
- Full parallel CI locally: `bash scripts/ci-lanes.sh`
- CI policy gate: `sh scripts/check-ci-policy.sh && sh scripts/check-ci-policy.sh --self-test`
