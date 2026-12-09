# Open Loop

*Find what moves the needle. Loop until it does — self-hosted and open source.*

[Architecture](DESIGN.md) · [License: MIT](LICENSE)

Open Loop is an open-source, self-hosted continuous product improvement control plane built on **1 Loop = 1 Persistent [Monoid](https://github.com/AFK-surf/monoid) Agent Chat**.

Open Loop itself is a **strictly deterministic, zero-LLM, zero-sandbox OTP state machine**. Every loop maps 1:1 to its own persistent Monoid Chat where the agent holds workspace context, tools, and full intelligence:

1. **Observe → Suggest** — The loop's Monoid Chat agent measures any product metric (conversion, latency, bundle size, security findings, custom KPIs) and reports structured signals (`signal_ingest`) and root-cause proposals (`suggestion_create`).
2. **Plan** — The Monoid Chat agent designs a concrete solution with file scope, tradeoffs, and verification steps (`solution_create`).
3. **Build & Auto-Merge** — Open Loop dispatches the approved plan to the same Monoid Chat (`session_send`). The agent implements, verifies, and opens a GitHub PR (`run_report_pr`). By default (`merge_policy: "auto"`), Open Loop automatically squash-merges once checks pass; `merge_policy: "manual"` is opt-in.
4. **Reflect** — After merge, Open Loop wakes the same Monoid Chat to re-measure post-merge impact (`signal_ingest` + `reflection_create`), records Loop Memory, archives the chat on convergence, or starts the next cycle automatically.

## Architecture

- **One native executable, zero external database**: Gleam + OTP 29 `RestForOne` supervision tree compiled AOT by [`beamc`](https://github.com/AFK-surf/beamc) (`v2026.12.10`) with the web control plane embedded inside.
- **Zero internal LLM, zero standalone sandbox**: All intelligence and execution live in [`Monoid`](https://github.com/AFK-surf/monoid) via Streamable HTTP MCP (`chat_create`, `session_send`, `chat_archive`).
- **Native GPU Web UI**: Pure [`Pion`](https://github.com/AFK-surf/pion) on [`Invar`](https://github.com/AFK-surf/invar) (`wasm32` + WebGL2) with live SSE updates and adaptive Desktop + Mobile Native iOS HIG layouts.
- **Agent-First by construction**: Every capability is declared once in [`server/src/open_loop/ops.gleam`](server/src/open_loop/ops.gleam) and projected mechanically to REST (`/api/v1/*`), OpenAPI 3.1 (`/openapi.json`), and MCP (`/mcp`).

## Quick Start

```sh
# Build the self-contained single-file executable (requires Gleam, OTP 29, cc, OpenSSL static libcrypto)
bash scripts/build-server-beamc.sh

# Run self-contained smoke check
./server/build/native/open-loop smoke

# Start the server + embedded Web UI + MCP endpoint
./server/build/native/open-loop serve
```

Then open <http://127.0.0.1:8080>.

## Configuration

| Environment Variable | Default | Description |
|---|---|---|
| `OPEN_LOOP_BIND` | `127.0.0.1` | Listen address. Non-loopback bindings require `OPEN_LOOP_TOKEN` or GitHub OAuth (with allowlist or `OPEN_LOOP_GITHUB_ALLOW_ANY=true`). |
| `OPEN_LOOP_PORT` | `8080` | HTTP / MCP / SSE port. |
| `OPEN_LOOP_TOKEN` | *(unset)* | Access token for API/MCP (`Authorization: Bearer`) and browser token sign-in (`POST /api/v1/auth/session`). Enables custom LAN/reverse-proxy `Host` headers automatically. |
| `OPEN_LOOP_GITHUB_CLIENT_ID` | *(unset)* | GitHub OAuth App client ID for browser sign-in (`GET /api/v1/auth/github`, callback `/api/v1/auth/github/callback`). |
| `OPEN_LOOP_GITHUB_CLIENT_SECRET` | *(unset)* | GitHub OAuth App client secret. |
| `OPEN_LOOP_GITHUB_ALLOWED_USERS` | *(unset)* | Comma-separated GitHub logins permitted to sign in. Required for GitHub OAuth unless `OPEN_LOOP_GITHUB_ALLOW_ANY=true` (fail-closed by default). |
| `OPEN_LOOP_GITHUB_ALLOW_ANY` | `false` | Set `true` to explicitly allow any GitHub account when `OPEN_LOOP_GITHUB_ALLOWED_USERS` is empty. |
| `OPEN_LOOP_PUBLIC_URL` | *(unset)* | Canonical public origin (e.g. `https://loop.example.com`) used for OAuth `redirect_uri` and HTTPS cookie flags behind reverse proxies. |
| `OPEN_LOOP_SESSION_SECRET` | *(derived)* | Optional secret key for signing `HttpOnly` session cookies and OAuth state cookies (defaults to HMAC-derived key from configured auth secret). |
| `OPEN_LOOP_GITHUB_OAUTH_BASE` | `https://github.com` | GitHub OAuth base URL (for GitHub Enterprise or mock testing). |
| `OPEN_LOOP_ALLOWED_HOSTS` | *(unset)* | Optional comma-separated hostnames trusted in tokenless mode alongside loopback (`127.0.0.1`, `localhost`, `[::1]`). |
| `OPEN_LOOP_DATA_DIR` | `.open-loop/data` | Local atomic JSON storage directory. |
| `OPEN_LOOP_MONOID_MCP_URL` | *(unset)* | Optional direct Monoid Streamable HTTP MCP URL (`chat_create`, `session_send`, `chat_archive`). Overrides outbound connector when set. |
| `OPEN_LOOP_MONOID_TOKEN` | *(unset)* | Optional bearer token for authenticating to `OPEN_LOOP_MONOID_MCP_URL`. |
| `OPEN_LOOP_MONOID_CONNECTOR` | `true` on non-loopback | Enable outbound Monoid station WebSocket connector (`GET /v1/connect`, native `comma <server> <token>` Tasks protocol). Defaults `false` on loopback local dev unless `OPEN_LOOP_CONNECTOR_TOKEN` is set. |
| `OPEN_LOOP_CONNECTOR_TOKEN` | `OPEN_LOOP_TOKEN` | Bearer token required for Monoid stations connecting to `wss://<host>/v1/connect`. Falls back to `OPEN_LOOP_TOKEN` when unset. |
| `OPEN_LOOP_GITHUB_TOKEN` | *(unset)* | GitHub token for PR status polling and autonomous squash merges (`PUT /repos/{owner}/{repo}/pulls/{n}/merge`). Runs in deterministic dry-run merge mode when unset. |
| `OPEN_LOOP_GITHUB_API_BASE` | `https://api.github.com` | GitHub REST API v3 base URL (for GitHub Enterprise or mock testing). |
| `OPEN_LOOP_ALLOW_NO_CI` | `false` | When `true`, allows GitHub auto-merge when a PR has zero check runs and zero commit statuses (by default, at least one green check/status is required). |

## Development

See [AGENTS.md](AGENTS.md) for toolchain pins, invariants, and fast verification commands.
