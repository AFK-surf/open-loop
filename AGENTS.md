# AGENTS.md — Open Loop Repository Rules

## 1. Non-Negotiable Architecture Rules

1. **Human-in-the-Loop PR Gate (Never Auto-Merge)**: Open Loop NEVER merges pull requests automatically. Every Build run MUST stop at `awaiting_pr_review` and transition to `reflecting` only after human merge evidence.
2. **Self-Developed Core Stack**:
   - Backend (`server/`): Gleam + OTP 29 compiled to a single native executable via `AFK-surf/beamc`.
   - Frontend & Core (`ui/`): Pure Pion (`AFK-surf/pion`) + Invar (`AFK-surf/invar`) compiled to `wasm32` + WebGL2 and embedded inside the single executable (`beamc --embed open_loop/priv=<web>`).
   - No third-party JS frontend frameworks, no external CDN fonts/scripts, no external database required for default operation.
3. **Agent-First Single Source of Truth (`server/src/open_loop/ops.gleam`)**:
   - Every user-facing capability MUST be declared once in `ops.gleam`.
   - REST (`/api/v1/*`), OpenAPI 3.1 (`/openapi.json`), and MCP (`/mcp`) are mechanically projected from `ops.gleam`.
   - Tests enforce route parity: no business endpoint may bypass `ops.gleam`.
4. **Invar Componentized Control-Plane UI Discipline (`ui/packages/loop_ui/src/look.pion`)**:
   - All UI elements MUST be built through the centralized component library in `ui/packages/loop_ui/src/look.pion` (`Palette`, `Words`, `DsButton`, `DsIconButton`, `DsField`, `DsNavItem`, `DsTab`, `DsPropRow`, `DsPipelineList`, `DsChart`, `DsLink`, `DsErrorBanner`, `HLine`, `VLine`) plus `packages/lg` overlays/icons (`lg::Sheet`, `lg::Icon`, `lg::provide_dark_by`). Never scatter ad-hoc colors, font sizes, or off-scale spacing inside `shell.pion`.
   - Strict visual tokens: neutral light/dark palette (`bg_secondary` frame ground + single `0.5px`-bordered `bg_primary` elevated sheet + right inspector rail), restrained link accent (monochrome primary CTAs, zero colored pill/dot spam or `·` metadata chains), 3 Inter sizes (`12 / 14 / 16`) with `400 / 500` weights only, spacing scale `0 / 2 / 4 / 8 / 10 / 12 / 16 / 20` (+ `24 / 32` page gutters), `0.5px` borders + `Shadow::Xs` elevation on inputs, cards, and secondary buttons.
   - Zero hand-rolled `paint::Glass::liquid` in application code (enforced in CI).
   - Every UI view and overlay MUST pass `lg::assert_apple_ui(t, label=...)` (covering layout stability, scrollable hygiene, and `ui_craft_audit` in light & dark modes on desktop and mobile).
5. **Single-Job `<= 3m` CI Policy**:
   - `.github/workflows/ci.yml` MUST remain a single job with `timeout-minutes: 3` and a `> 60s` duration warning.
   - Never split CI into multiple jobs or matrix shards; optimize parallelism inside `scripts/ci-lanes.sh`.
   - Run `sh scripts/check-ci-policy.sh` and `sh scripts/check-ci-policy.sh --self-test` before pushing workflow or script changes.
6. **Public Repository Hygiene**:
   - This is a public MIT repository. Never commit internal hostnames, private workspace links, real employee/customer emails, or internal tool paths. Use synthetic examples (`demo@example.com`, `acme/web-app`).
7. **Pinned Toolchain Versions (Keep Synchronized Across Scripts, Manifests & CI)**:
   - `OTP_VERSION`: `29.1.2`
   - `GLEAM_VERSION`: `1.19.2`
   - `REBAR3_VERSION`: `3.27.3`
   - `BEAMC_VERSION`: `v2026.12.10`
   - `PION_REV`: `47991b90fcee067447c6a115c15d9e007bdbd326`
   - `INVAR_REV`: `2cd945cfd4c8a951eccafe1a1f37641c0a59b484`

## 2. Fast Verification Commands

- Server tests: `cd server && gleam format --check src test && gleam test`
- UI check & tests: `source scripts/pion-env.sh && "$PIONC" check --locked ui && "$PIONC" test --locked ui`
- Single-file native binary + smoke: `bash scripts/build-server-beamc.sh && bash scripts/smoke-beamc.sh`
- Full parallel CI locally: `bash scripts/ci-lanes.sh`
- CI policy gate: `sh scripts/check-ci-policy.sh && sh scripts/check-ci-policy.sh --self-test`
