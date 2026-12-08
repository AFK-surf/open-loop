# Open Loop

*Find what moves the needle. Loop until it does — self-hosted and open source.*

[Architecture](DESIGN.md) · [License: MIT](LICENSE)

Open Loop is an open-source, self-hosted continuous product improvement agent. Connect it to your repository and live signals; it continuously runs the four-stage optimization loop:

1. **Signals → Suggestions** — Ingests production metrics, probes, webhooks, GitHub issues/PRs, and CLI/MCP signals to surface the highest-leverage improvement.
2. **Solutions** — Explores the codebase and proposes concrete solutions with tradeoffs, file scope, expected metric lift, and verification steps.
3. **Build** — Runs a pluggable coding agent inside an isolated sandbox/worktree and opens a **GitHub Pull Request** with verification evidence. **Never auto-merges** — human review is always required.
4. **Reflect** — Watches the live metric after merge and deployment, compares before/after results, records learnings into Loop Memory, and iterates until your target is met.

## Architecture

- **One native executable, zero external database**: Gleam + OTP 29 supervision tree compiled AOT by [`beamc`](https://github.com/AFK-surf/beamc) (`v2026.12.10`) with the web control plane embedded inside.
- **Native GPU Web UI**: Written in pure [`Pion`](https://github.com/AFK-surf/pion) on [`Invar`](https://github.com/AFK-surf/invar) (`wasm32` + WebGL2) with Apple dual-layer solid paper surfaces and floating Liquid Glass controls.
- **Agent-First by construction**: Every capability is declared once in [`server/src/open_loop/ops.gleam`](server/src/open_loop/ops.gleam) and projected to REST (`/api/v1/*`), OpenAPI 3.1 (`/openapi.json`), and MCP (`/mcp`).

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
| `OPEN_LOOP_BIND` | `127.0.0.1` | Listen address. Non-loopback bindings require `OPEN_LOOP_TOKEN`. |
| `OPEN_LOOP_PORT` | `8080` | HTTP / MCP / SSE port. |
| `OPEN_LOOP_TOKEN` | *(unset)* | Bearer token required for `/api/v1/*` (except `/api/v1/health`), `/mcp`, and `/api/v1/events`. In tokenless loopback mode, non-loopback `Host` headers are rejected with `403` to prevent DNS rebinding. |
| `OPEN_LOOP_DATA_DIR` | `.open-loop/data` | Local atomic JSON storage directory. |
| `OPEN_LOOP_SANDBOX_DRIVER` | `l4es` | Default sandbox driver for new loops (`l4es` or `local`). |
| `OPEN_LOOP_BUILD_COMMAND` | *(unset)* | Coding-agent / build command executed inside the sandbox (`OPEN_LOOP_REPO`, `OPEN_LOOP_BASE_BRANCH`, `OPEN_LOOP_BRANCH`, `OPEN_LOOP_CODING_AGENT`, `OPEN_LOOP_SOLUTION_TITLE`, `OPEN_LOOP_VERIFICATION_PLAN` passed via env). Required for live GitHub PR mode. |
| `OPEN_LOOP_L4ES_TARGET` | *(unset)* | L4ES SSH front-door template (`{name}.<workspace>@<host>`). |
| `OPEN_LOOP_L4ES_KEY_FILE` | *(unset)* | Optional SSH private key path (`-i`) for L4ES sandboxes. |
| `OPEN_LOOP_L4ES_KNOWN_HOSTS` | *(unset)* | Optional `UserKnownHostsFile` path for L4ES sandboxes (enables `StrictHostKeyChecking=yes`). |
| `OPEN_LOOP_LLM_BASE_URL` | *(unset)* | OpenAI-compatible API base URL (uses deterministic heuristic mode when unset; fails explicitly when configured). |
| `OPEN_LOOP_LLM_API_KEY` | *(unset)* | Bearer API key for the OpenAI-compatible LLM provider. |
| `OPEN_LOOP_LLM_MODEL` | *(unset)* | Model name for Chat Completions (e.g. `gpt-4.1`, `claude-sonnet-4-5`). |
| `OPEN_LOOP_GITHUB_TOKEN` | *(unset)* | GitHub token for opening PRs and verifying human merges (runs in explicit `dry-run://` mode when unset; structurally has no merge operation). |
| `OPEN_LOOP_GITHUB_API_BASE` | `https://api.github.com` | GitHub REST API v3 base URL (useful for GitHub Enterprise or mock testing). |

### Build Modes (Phase 1 Scope)

- **Local live PR mode**: Set `OPEN_LOOP_SANDBOX_DRIVER=local`, `OPEN_LOOP_GITHUB_TOKEN`, and `OPEN_LOOP_BUILD_COMMAND` (a script/command on the host that clones `$OPEN_LOOP_REPO`, checks out `$OPEN_LOOP_BRANCH`, runs `$OPEN_LOOP_CODING_AGENT` + verification, and pushes the branch using host git credentials). Open Loop then opens a real GitHub PR and verifies human merges against GitHub.
- **L4ES sandbox mode**: Provisions an isolated L4ES microVM via `{name}.<workspace>@<host>` (`create`, cold-boot `true` readiness probe, POSIX-quoted remote command execution, guaranteed `rm --force`). Currently executes commands already available inside the microVM image or runs in dry-run mode; automatic script upload and short-lived GitHub credential forwarding into L4ES microVMs is planned as a follow-up.
- **Dry-run mode** (default when `OPEN_LOOP_GITHUB_TOKEN` is unset): Exercises the full 4-stage loop using explicit non-clickable `dry-run://<repo>/<branch>` refs (`status: "dry_run_ready"`).

## Development

See [AGENTS.md](AGENTS.md) for toolchain pins, invariants, and fast verification commands.
