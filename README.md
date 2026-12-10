# Open Loop

*Find what moves the needle. Loop until it does — self-hosted and open source.*

[Architecture](DESIGN.md) · [License: MIT](LICENSE)

Open Loop is an open-source, self-hosted continuous product improvement control plane built on **1 Loop = 1 Persistent [Monoid](https://github.com/AFK-surf/monoid) Agent Chat**.

Open Loop itself is a **strictly deterministic, zero-LLM, zero-sandbox OTP state machine**. Every loop maps 1:1 to its own persistent Monoid Chat where the agent holds workspace context, tools, and full intelligence:

1. **Observe → Suggest** — The loop's Monoid Chat agent measures any product metric (conversion, latency, bundle size, security findings, custom KPIs) and reports structured signals (`signal_ingest`) and root-cause proposals (`suggestion_create`).
2. **Plan** — The Monoid Chat agent designs a concrete solution with file scope, tradeoffs, and verification steps (`solution_create`).
3. **Build & Auto-Merge** — Open Loop dispatches the approved plan to the same Monoid Chat (`session_send`). The agent implements, verifies, and opens a GitHub PR (`run_report_pr`). By default (`merge_policy: "auto"`), Open Loop automatically merges once checks pass using the loop's `merge_method` (`"squash"` by default, or `"rebase"` / `"merge"`). Set `merge_policy: "manual"` to require manual review.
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
| `OPEN_LOOP_DATA_DIR` | `.open-loop/data` | Local atomic JSON storage directory when `OPEN_LOOP_STORAGE` is unset. |
| `OPEN_LOOP_STORAGE` | `local://<OPEN_LOOP_DATA_DIR>` | `local:///absolute/path`, `local://relative/path`, or `s3://bucket[/prefix]`. |
| `OPEN_LOOP_REDIS_URL` | *(unset)* | Optional RESP2 broker endpoint. Use `redis://[user:password@]host[:port][/db]` or `rediss://` for TLS with system CA and hostname verification. Percent-encode reserved characters in credentials. |
| `OPEN_LOOP_REDIS_PREFIX` | `open_loop` | Namespace for Redis keys and channels. Use 1–64 ASCII letters, digits, dots, underscores, or hyphens. |
| `OPEN_LOOP_MONOID_MCP_URL` | *(unset)* | Optional direct Monoid Streamable HTTP MCP URL (`chat_create`, `session_send`, `chat_archive`). Overrides outbound connector when set. |
| `OPEN_LOOP_MONOID_TOKEN` | *(unset)* | Optional bearer token for authenticating to `OPEN_LOOP_MONOID_MCP_URL`. |
| `OPEN_LOOP_MONOID_CONNECTOR` | `true` on non-loopback | Enable workspace-isolated outbound Monoid station WebSocket connector (`GET /v1/connect`, native `comma <server> <ol_conn_token>` Tasks protocol). Mint per-workspace `ol_conn_*` and `ol_mcp_*` tokens via `/api/v1/workspaces/{workspace_id}/tokens`. |
| `OPEN_LOOP_GITHUB_TOKEN` | *(unset)* | GitHub token for PR status polling and autonomous PR merges (`PUT /repos/{owner}/{repo}/pulls/{n}/merge`). Runs in deterministic dry-run merge mode when unset. |
| `OPEN_LOOP_GITHUB_API_BASE` | `https://api.github.com` | GitHub REST API v3 base URL (for GitHub Enterprise or mock testing). |
| `OPEN_LOOP_ALLOW_NO_CI` | `false` | When `true`, allows GitHub auto-merge when a PR has zero check runs and zero commit statuses (by default, at least one green check/status is required). |

### S3-compatible storage

Set `OPEN_LOOP_STORAGE=s3://bucket[/prefix]` to store all persistent Open
Loop records in an existing S3-compatible bucket. For Cloudflare R2 or
MinIO, set `OPEN_LOOP_S3_ENDPOINT` to the service's HTTP(S) origin. HTTPS
uses the operating system's trusted CA certificates. Open Loop writes a
private PEM bundle once per process, so HTTPS S3 requires a writable
temporary directory (`TMPDIR`, then `TEMP`, then `/tmp`).

| Variable | AWS fallback | Default |
|---|---|---|
| `OPEN_LOOP_S3_ENDPOINT` | `AWS_ENDPOINT_URL_S3`, then `AWS_ENDPOINT_URL` | AWS regional S3 endpoint |
| `OPEN_LOOP_S3_REGION` | `AWS_REGION`, then `AWS_DEFAULT_REGION` | `auto` for a custom endpoint, `us-east-1` for AWS |
| `OPEN_LOOP_S3_ACCESS_KEY_ID` | `AWS_ACCESS_KEY_ID` | Required for S3 |
| `OPEN_LOOP_S3_SECRET_ACCESS_KEY` | `AWS_SECRET_ACCESS_KEY` | Required for S3 |
| `OPEN_LOOP_S3_SESSION_TOKEN` | `AWS_SESSION_TOKEN` | Optional for temporary credentials |
| `OPEN_LOOP_S3_PATH_STYLE` | | `true` for a custom endpoint or dotted bucket name, `false` otherwise |

Grant bucket listing and object read, write, and delete access for the
selected prefix. Startup checks the bucket and exits on a connection
or authentication error. `/readyz` reports `storage_mode` and caches
the bucket-list or local write probe for five seconds.

Existing local deployments keep using their volume with zero configuration.
At startup, the server imports legacy `workspaces.json` from the configured
backend into per-workspace objects and archives the original under
`workspaces.json.migrated`. To move from a volume to a bucket, stop the
server and copy the data directory contents to the target prefix before
starting with the S3 configuration.

Replicas sharing a prefix read workspace credentials and membership from
storage on each authorization check. The membership directory is keyed by
the hash of each user ID. A session lists only that user's index and reads
the corresponding workspace records. Initial memberships use
`workspace_members/<user-hash>/<workspace-id>.json`. Invitation grants add
a unique suffix so cleanup of old grants cannot delete a newer grant's
index. Existing split workspaces are indexed once on upgrade.

### Redis broker

Replicas use the same S3-compatible bucket and storage prefix, the same Redis
URL and broker prefix, and the same public URL and session signing secret.
Use a different Redis prefix for each environment. Pub/Sub channels are scoped
by prefix across the entire Redis server, including across logical databases.
An unset Redis URL keeps single-instance operation with local events,
Station routing, and the GitHub OAuth candidate cache.

Redis coordinates live SSE, routes RPCs to the replica holding a Station's
WebSocket, and distributes connector token revocations. It also holds Station
registrations with a 45-second TTL and GitHub OAuth installation candidates
with a five-minute TTL. S3/R2 is the only persistent source of truth for a
multi-replica deployment. Clearing Redis preserves durable records. It clears
pending OAuth choices and Station registrations, which Stations refresh at
the next 15-second heartbeat. SSE and Station RPCs use live delivery.

Use a trusted RESP2 Redis endpoint (Redis 6 or later). The broker needs
`PING`, `GET`, `MGET`, `SET`, `DEL`, `PEXPIRE`, `SCAN`, `EVAL`, `PUBLISH`,
`SUBSCRIBE`, and `UNSUBSCRIBE`, plus `SELECT` for a nonzero database.
Scope access to the deployment's key and channel prefix. Startup checks
connectivity and authentication and exits with a redacted error on failure.
`/readyz` reports `broker_mode` and `broker_healthy`, caches the command
`PING` for five seconds, and returns HTTP 503 if the broker is unavailable.

### Multi-replica Loop execution

Give all replicas the same `OPEN_LOOP_STORAGE=s3://bucket/prefix` and
`OPEN_LOOP_REDIS_URL=redis://...` (or `rediss://...`) along with the shared
settings above. Each active autonomous Loop has one 30-second Redis lease.
The worker renews it every 10 seconds. Replicas discover work at startup,
on Loop events, and every five seconds. A replica receiving a mutation for
a Loop it does not own requests handoff and applies the operation after
acquiring the lease.

S3/R2 holds the current ownership generation and the pointers to immutable
Run, Signal, Suggestion, Solution, and Reflection records on each Loop.
A conditional write of that Loop's ETag commits an update. A worker from an
older generation cannot overwrite the Loop or publish a stale child version.
Backups must include the entire storage prefix, including `loop_versions/`.
Upgrade all writers sharing a prefix to the lease-aware release before
enabling multi-replica scheduling.

A replica that takes over uses persisted prompt and merge reservations.
If a prompt result is ambiguous, the watchdog can retry after the stage's
SLA. GitHub polling reconciles the PR status before another merge attempt.
After Redis restarts or is cleared, replicas rebuild leases from S3/R2.

## Development

See [AGENTS.md](AGENTS.md) for toolchain pins, invariants, and fast verification commands.
