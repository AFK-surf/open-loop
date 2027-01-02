//// Single Source of Truth for every user-facing capability (AGENTS.md §1.3).
////
//// REST (/api/v1/*), OpenAPI 3.1 (/openapi.json), and MCP (/mcp JSON-RPC 2.0)
//// are all mechanically projected from `all()`.

import gleam/dict.{type Dict}
import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/http.{type Method, Get, Patch, Post}
import gleam/int
import gleam/json.{type Json}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import logging
import mcp_protocol as mcp
import open_loop/actor_call
import open_loop/auth.{
  type AuthConfig, type Principal, GlobalToken, LocalAdmin, ScopedMcp, User,
}
import open_loop/broker/port as broker
import open_loop/connector.{type ConnectorHub}
import open_loop/events.{type Hub, Event}
import open_loop/github_app.{type GitHubApp}
import open_loop/model.{type Loop, Loop, ManualReview, Observing}
import open_loop/monoid.{type MonoidClient}
import open_loop/recommendations.{type Recommendation, type RecommendationsStore}
import open_loop/registry.{type Registry}
import open_loop/request_budget
import open_loop/store.{type Store}
import open_loop/vcs
import open_loop/worker.{
  type WorkerError, WorkerConflict, WorkerInternal, WorkerInvalid,
  WorkerNotFound,
}
import open_loop/workspace.{
  type Workspace, type WorkspaceError, type WorkspaceStore, ConnectorToken,
  WsConflict, WsForbidden, WsInvalid, WsIoError, WsNotFound,
}
import utc_time.{now_ms}

pub type Context {
  Context(
    store: Store,
    hub: Hub,
    broker: broker.Broker,
    registry: Registry,
    connector: ConnectorHub,
    workspaces: WorkspaceStore,
    version: String,
    auth: AuthConfig,
    allowed_hosts: List(String),
    monoid_mode: String,
    monoid: MonoidClient,
    recommendations: RecommendationsStore,
    vcs_mode: String,
    github_app: Option(GitHubApp),
    can_merge_repo: fn(String, String) -> Bool,
    actor: Principal,
    active_workspace: Option(String),
  )
}

const narrative_max_length = 65_536

const title_max_length = 500

const optimization_goal_max_length = 8192

const loop_name_max_length = 300

const monoid_override_max_length = 256

const pr_url_max_length = 2048

const signal_source_max_length = 64

const max_cycles_limit = 1_000_000

const max_cadence_seconds = 31_536_000

pub type ParamType {
  Str
  StrMax(max_len: Int)
  EnumStr(values: List(String))
  IntType
  BoolType
  ObjType
  StrListType
  MetricsListType
}

pub type Location {
  Path
  Query
  Body
}

pub type Param {
  Param(
    name: String,
    location: Location,
    schema: ParamType,
    required: Bool,
    description: String,
  )
}

pub type Failure {
  InvalidArgument(String)
  Forbidden(String)
  NotFound(String)
  Conflict(String)
  InternalError(String)
  Unavailable(String)
  OutcomeUnknown(String)
}

pub type OpResult {
  OpResult(status: Int, body: Json)
}

pub type Execution {
  ReadOnly
  DirectWrite
  LoopWrite
}

pub type Op {
  Op(
    id: String,
    mcp_name: String,
    method: Method,
    path: String,
    success_status: Int,
    timeout_ms: Int,
    execution: Execution,
    summary: String,
    params: List(Param),
    run: fn(Context, Dict(String, Dynamic)) -> Result(OpResult, Failure),
  )
}

pub type McpReply {
  McpJson(status: Int, body: Json)
  McpAccepted
}

/// Default deadline for operations whose only durable dependency is storage.
pub const request_timeout_ms = 25_000

pub const external_storage_margin_ms = 30_000

pub fn station_chat_timeout_ms() -> Int {
  // The connector invites, persists one sequence and then sends task.put.
  int.max(
    2 * connector.station_call_timeout_ms() + connector.sequence_timeout_ms(),
    monoid.mcp_tool_timeout_ms(),
  )
}

pub fn recommendation_chat_timeout_ms() -> Int {
  int.max(2 * connector.station_call_timeout_ms(), monoid.mcp_tool_timeout_ms())
}

fn external_budget(bound: Int) -> Int {
  bound + external_storage_margin_ms + 1000
}

pub fn begin_request(ctx: Context, timeout_ms: Int) -> Context {
  begin_at(ctx, broker.monotonic_ms() + timeout_ms)
}

fn begin_at(ctx: Context, deadline: Int) -> Context {
  let deadline = case registry.deadline(ctx.registry) {
    Some(earlier) -> int.min(deadline, earlier)
    None -> deadline
  }
  Context(..ctx, registry: registry.with_deadline(ctx.registry, deadline))
}

/// Bound read-only work before mutation dispatch, including auth and body reads.
pub fn before_dispatch(ctx: Context, run: fn() -> a) -> Result(a, Failure) {
  let ctx = case registry.deadline(ctx.registry) {
    Some(_) -> ctx
    None -> begin_request(ctx, request_timeout_ms)
  }
  let assert Some(deadline) = registry.deadline(ctx.registry)
  await_operation(deadline, ReadOnly, fn() { Ok(run()) }, fn() { False })
}

pub fn execute(
  ctx: Context,
  op: Op,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  let ctx = case registry.deadline(ctx.registry) {
    Some(_) -> ctx
    None -> begin_request(ctx, op.timeout_ms)
  }
  let assert Some(deadline) = registry.deadline(ctx.registry)
  let budget = request_budget.new(deadline)
  let registry = registry.with_budget(ctx.registry, budget)
  await_operation(
    deadline,
    op.execution,
    fn() {
      case op.execution != DirectWrite || request_budget.admit(budget) {
        True -> op.run(Context(..ctx, registry:), args)
        False -> Error(timeout_failure(False))
      }
    },
    fn() { request_budget.expire(budget) },
  )
}

fn await_operation(
  deadline: Int,
  execution: Execution,
  run: fn() -> Result(a, Failure),
  close_admission: fn() -> Bool,
) -> Result(a, Failure) {
  let reply = process.new_subject()
  let #(pid, monitor) =
    actor_call.spawn_monitored(fn() {
      let outcome =
        request_run(run, fn(reason) {
          Error(crash_failure(reason, close_admission()))
        })
      case broker.monotonic_ms() < deadline {
        True -> process.send(reply, outcome)
        False -> Nil
      }
    })
  let outcome =
    process.new_selector()
    |> process.select_map(reply, Ok)
    |> process.select_specific_monitor(monitor, fn(down) {
      case down {
        // A child which finished after the deadline discarded its reply.
        process.ProcessDown(reason: process.Normal, ..) ->
          Error(timeout_failure(close_admission()))
        _ -> Error(crash_failure(string.inspect(down), close_admission()))
      }
    })
    |> process.selector_receive(int.max(0, deadline - broker.monotonic_ms()))
  process.demonitor_process(monitor)
  case outcome {
    Ok(Ok(value)) -> value
    Ok(Error(failure)) -> Error(failure)
    Error(_) -> {
      let failure = timeout_failure(close_admission())
      case execution {
        ReadOnly -> process.kill(pid)
        DirectWrite | LoopWrite -> Nil
      }
      Error(failure)
    }
  }
}

fn crash_failure(reason: String, dispatched: Bool) -> Failure {
  logging.log(logging.Error, "API operation crashed: " <> reason)
  case dispatched {
    True ->
      OutcomeUnknown(
        "the operation stopped after dispatch; check the result before retrying",
      )
    False -> InternalError("the operation stopped before dispatch")
  }
}

fn timeout_failure(dispatched: Bool) -> Failure {
  case dispatched {
    True ->
      OutcomeUnknown(
        "request deadline expired after dispatch; check the operation before retrying",
      )
    False ->
      Unavailable("request deadline expired before dispatch; retry the request")
  }
}

@external(erlang, "open_loop_ffi", "safe_call")
fn request_run(fun: fn() -> a, on_error: fn(String) -> a) -> a

pub fn all() -> List(Op) {
  [
    Op(
      id: "health.get",
      mcp_name: "health_get",
      method: Get,
      path: "/api/v1/health",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: ReadOnly,
      summary: "Return server status, version, and Monoid integration mode",
      params: [],
      run: run_health,
    ),
    Op(
      id: "monoid.status",
      mcp_name: "monoid_status",
      method: Get,
      path: "/api/v1/monoid",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: ReadOnly,
      summary: "Return connected Monoid stations, models, and outbound connector status for the active workspace",
      params: [
        Param(
          "workspace_id",
          Query,
          Str,
          False,
          "Optional target workspace ID (for multi-workspace tokens/sessions; must match token scope for ol_mcp_* / ol_conn_*)",
        ),
      ],
      run: run_monoid_status,
    ),
    Op(
      id: "workspace.list",
      mcp_name: "workspace_list",
      method: Get,
      path: "/api/v1/workspaces",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: DirectWrite,
      summary: "List workspaces visible to the authenticated principal",
      params: [],
      run: run_workspace_list,
    ),
    Op(
      id: "workspace.create",
      mcp_name: "workspace_create",
      method: Post,
      path: "/api/v1/workspaces",
      success_status: 201,
      timeout_ms: request_timeout_ms,
      execution: DirectWrite,
      summary: "Create a new equal-member workspace",
      params: [
        Param(
          "name",
          Body,
          StrMax(workspace.max_name_length),
          True,
          "Workspace display name",
        ),
      ],
      run: run_workspace_create,
    ),
    Op(
      // Preview revokes the lookup entry of an expired invite.
      id: "workspace.invite_preview",
      mcp_name: "workspace_invite_preview",
      method: Post,
      path: "/api/v1/workspaces/invites/preview",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: DirectWrite,
      summary: "Preview a workspace invite token (workspace name and member count) without joining",
      params: [Param("token", Body, Str, True, "Plaintext invite token")],
      run: run_workspace_invite_preview,
    ),
    Op(
      id: "workspace.invite_accept",
      mcp_name: "workspace_invite_accept",
      method: Post,
      path: "/api/v1/workspaces/invites/accept",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: DirectWrite,
      summary: "Accept a reusable workspace invite token and join as an equal member",
      params: [Param("token", Body, Str, True, "Plaintext invite token")],
      run: run_workspace_invite_accept,
    ),
    Op(
      id: "workspace.get",
      mcp_name: "workspace_get",
      method: Get,
      path: "/api/v1/workspaces/{workspace_id}",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: ReadOnly,
      summary: "Fetch workspace details, equal members, active invites, and scoped tokens",
      params: [Param("workspace_id", Path, Str, True, "Workspace identifier")],
      run: run_workspace_get,
    ),
    Op(
      id: "workspace.rename",
      mcp_name: "workspace_rename",
      method: Post,
      path: "/api/v1/workspaces/{workspace_id}/rename",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: DirectWrite,
      summary: "Rename a workspace (any equal member)",
      params: [
        Param("workspace_id", Path, Str, True, "Workspace identifier"),
        Param(
          "name",
          Body,
          StrMax(workspace.max_name_length),
          True,
          "New workspace name",
        ),
      ],
      run: run_workspace_rename,
    ),
    Op(
      id: "workspace.delete",
      mcp_name: "workspace_delete",
      method: Post,
      path: "/api/v1/workspaces/{workspace_id}/delete",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: DirectWrite,
      summary: "Delete an empty workspace and disconnect its stations (any equal member)",
      params: [Param("workspace_id", Path, Str, True, "Workspace identifier")],
      run: run_workspace_delete,
    ),
    Op(
      id: "workspace.member_remove",
      mcp_name: "workspace_member_remove",
      method: Post,
      path: "/api/v1/workspaces/{workspace_id}/members/remove",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: DirectWrite,
      summary: "Remove a member (or leave) from a workspace; cannot remove the last member",
      params: [
        Param("workspace_id", Path, Str, True, "Workspace identifier"),
        Param("user_id", Body, Str, True, "Member user_id (e.g. gh:12345)"),
      ],
      run: run_workspace_member_remove,
    ),
    Op(
      id: "workspace.invite_create",
      mcp_name: "workspace_invite_create",
      method: Post,
      path: "/api/v1/workspaces/{workspace_id}/invites",
      success_status: 201,
      timeout_ms: request_timeout_ms,
      execution: DirectWrite,
      summary: "Create a reusable 7-day workspace invite token (any equal member)",
      params: [Param("workspace_id", Path, Str, True, "Workspace identifier")],
      run: run_workspace_invite_create,
    ),
    Op(
      id: "workspace.invite_revoke",
      mcp_name: "workspace_invite_revoke",
      method: Post,
      path: "/api/v1/workspaces/{workspace_id}/invites/{invite_id}/revoke",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: DirectWrite,
      summary: "Revoke an active workspace invite (any equal member)",
      params: [
        Param("workspace_id", Path, Str, True, "Workspace identifier"),
        Param("invite_id", Path, Str, True, "Invite identifier"),
      ],
      run: run_workspace_invite_revoke,
    ),
    Op(
      id: "workspace.token_create",
      mcp_name: "workspace_token_create",
      method: Post,
      path: "/api/v1/workspaces/{workspace_id}/tokens",
      success_status: 201,
      timeout_ms: request_timeout_ms,
      execution: DirectWrite,
      summary: "Mint a per-workspace station connector (ol_conn_*) or MCP (ol_mcp_*) token",
      params: [
        Param("workspace_id", Path, Str, True, "Workspace identifier"),
        Param("kind", Body, Str, True, "Token kind: connector or mcp"),
        Param("label", Body, Str, False, "Optional human-readable label"),
      ],
      run: run_workspace_token_create,
    ),
    Op(
      id: "workspace.token_revoke",
      mcp_name: "workspace_token_revoke",
      method: Post,
      path: "/api/v1/workspaces/{workspace_id}/tokens/{token_id}/revoke",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: DirectWrite,
      summary: "Revoke a workspace token and immediately disconnect active connector stations",
      params: [
        Param("workspace_id", Path, Str, True, "Workspace identifier"),
        Param("token_id", Path, Str, True, "Token identifier"),
      ],
      run: run_workspace_token_revoke,
    ),
    Op(
      id: "workspace.github_disconnect",
      mcp_name: "workspace_github_disconnect",
      method: Post,
      path: "/api/v1/workspaces/{workspace_id}/github-installations/{installation_id}/disconnect",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: DirectWrite,
      summary: "Disconnect a GitHub App installation from this workspace",
      params: [
        Param("workspace_id", Path, Str, True, "Workspace identifier"),
        Param(
          "installation_id",
          Path,
          Str,
          True,
          "GitHub App installation numeric ID",
        ),
      ],
      run: run_workspace_github_disconnect,
    ),
    Op(
      id: "workspace.github_repos",
      mcp_name: "workspace_github_repos",
      method: Get,
      path: "/api/v1/workspaces/{workspace_id}/github-repos",
      success_status: 200,
      timeout_ms: external_budget(github_app.repository_listing_timeout_ms()),
      execution: ReadOnly,
      summary: "List repositories accessible to this workspace's GitHub App installations",
      params: [Param("workspace_id", Path, Str, True, "Workspace identifier")],
      run: run_workspace_github_repos,
    ),
    Op(
      id: "loop.recommend_metrics",
      mcp_name: "loop_recommend_metrics",
      method: Post,
      path: "/api/v1/loops/recommendations",
      success_status: 202,
      timeout_ms: external_budget(recommendation_chat_timeout_ms()),
      execution: DirectWrite,
      summary: "Ask an online workspace Station to recommend optimization metrics",
      params: [
        Param("workspace_id", Body, Str, False, "Target workspace identifier"),
        Param("repo", Body, StrMax(160), True, "GitHub repository (owner/name)"),
        Param(
          "goal",
          Body,
          StrMax(optimization_goal_max_length),
          True,
          "Optimization goal",
        ),
        Param(
          "base_branch",
          Body,
          Str,
          False,
          "Repository branch to analyze (default: main)",
        ),
      ],
      run: run_recommend_metrics,
    ),
    Op(
      // Reading an expired draft can persist its cleanup.
      id: "loop.get_recommendation",
      mcp_name: "loop_recommendation_get",
      method: Get,
      path: "/api/v1/loops/recommendations/{rec_id}",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: DirectWrite,
      summary: "Read a workspace metric recommendation",
      params: [Param("rec_id", Path, Str, True, "Recommendation identifier")],
      run: run_get_recommendation,
    ),
    Op(
      id: "loop.submit_recommendation",
      mcp_name: "loop_recommendation_submit",
      method: Post,
      path: "/api/v1/loops/recommendations/{rec_id}",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: DirectWrite,
      summary: "Submit measured goals and guardrails for a recommendation",
      params: [
        Param("rec_id", Path, Str, True, "Recommendation identifier"),
        Param(
          "name",
          Body,
          StrMax(loop_name_max_length),
          True,
          "Suggested loop name",
        ),
        Param(
          "metrics",
          Body,
          MetricsListType,
          True,
          "Measured integer goals and guardrails",
        ),
        Param(
          "cadence_seconds",
          Body,
          IntType,
          False,
          "Suggested check interval (0 for manual)",
        ),
        Param(
          "merge_method",
          Body,
          EnumStr(["squash", "rebase", "merge"]),
          False,
          "Suggested GitHub merge method",
        ),
        Param(
          "rationale",
          Body,
          StrMax(narrative_max_length),
          False,
          "Measurement and target rationale",
        ),
      ],
      run: run_submit_recommendation,
    ),
    Op(
      id: "template.list",
      mcp_name: "template_list",
      method: Get,
      path: "/api/v1/templates",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: ReadOnly,
      summary: "List built-in continuous optimization loop templates",
      params: [],
      run: run_template_list,
    ),
    Op(
      id: "loop.list",
      mcp_name: "loop_list",
      method: Get,
      path: "/api/v1/loops",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: ReadOnly,
      summary: "List all configured optimization loops",
      params: [
        Param(
          "workspace_id",
          Query,
          Str,
          False,
          "Optional target workspace ID (for multi-workspace tokens/sessions; must match token scope for ol_mcp_* / ol_conn_*)",
        ),
      ],
      run: run_loop_list,
    ),
    Op(
      id: "loop.create",
      mcp_name: "loop_create",
      method: Post,
      path: "/api/v1/loops",
      success_status: 201,
      timeout_ms: request_timeout_ms,
      execution: DirectWrite,
      summary: "Create a new continuous optimization loop",
      params: [
        Param(
          "workspace_id",
          Body,
          Str,
          False,
          "Optional target workspace ID (for multi-workspace tokens/sessions; must match token scope for ol_mcp_* / ol_conn_*)",
        ),
        Param(
          "name",
          Body,
          StrMax(loop_name_max_length),
          True,
          "Human-readable loop name",
        ),
        Param(
          "instructions",
          Body,
          StrMax(narrative_max_length),
          False,
          "Persistent optimization objectives and constraints included in stage prompts",
        ),
        Param("repo", Body, Str, True, "Target repository (owner/name)"),
        Param(
          "base_branch",
          Body,
          Str,
          False,
          "Target repository base branch (default main)",
        ),
        Param(
          "template",
          Body,
          Str,
          False,
          "Built-in templates: latency, security, accessibility, and reliability; defaults to custom, including for unrecognized names",
        ),
        Param(
          "metrics",
          Body,
          MetricsListType,
          False,
          "List of 1–256 metric dimensions ({name up to 256 characters, unit? up to 64 characters, baseline_value, target_value, direction?: lower|higher, role?: goal|guardrail}); omit to use single-metric shorthand fields",
        ),
        Param(
          "metric_name",
          Body,
          StrMax(model.max_metric_name_length),
          False,
          "Primary metric identifier (single-metric shorthand when 'metrics' is omitted)",
        ),
        Param(
          "metric_unit",
          Body,
          StrMax(model.max_metric_unit_length),
          False,
          "Optional display unit for metric values (e.g. ms, bps, %, KB, count)",
        ),
        Param(
          "metric_direction",
          Body,
          Str,
          False,
          "Optional direction for single-metric shorthand: lower or higher (inferred from baseline vs target if omitted)",
        ),
        Param(
          "target_value",
          Body,
          IntType,
          False,
          "Goal metric target value (single-metric shorthand when 'metrics' is omitted)",
        ),
        Param(
          "baseline_value",
          Body,
          IntType,
          False,
          "Initial baseline metric value (single-metric shorthand when 'metrics' is omitted)",
        ),
        Param(
          "max_cycles",
          Body,
          IntType,
          False,
          "Maximum autonomous cycles, 1..1000000 (default 10)",
        ),
        Param(
          "cadence_seconds",
          Body,
          IntType,
          False,
          "Autonomous tick cadence in seconds (0 = manual advance, 30..31536000 in live mode, 1..31536000 in dry-run mode)",
        ),
        Param(
          "merge_policy",
          Body,
          EnumStr(["auto", "manual"]),
          False,
          "PR merge policy: auto (default, fully autonomous) or manual",
        ),
        Param(
          "merge_method",
          Body,
          EnumStr(["squash", "rebase", "merge"]),
          False,
          "GitHub PR merge method (default squash)",
        ),
        Param(
          "monoid_station",
          Body,
          StrMax(monoid_override_max_length),
          False,
          "Optional Monoid station routing override for this loop's chat",
        ),
        Param(
          "monoid_runtime",
          Body,
          StrMax(monoid_override_max_length),
          False,
          "Optional Monoid runtime override (e.g. claude, codex, agy)",
        ),
        Param(
          "monoid_model",
          Body,
          StrMax(monoid_override_max_length),
          False,
          "Optional Monoid model override for this loop's chat",
        ),
        Param(
          "monoid_preset",
          Body,
          StrMax(monoid_override_max_length),
          False,
          "Optional Monoid preset override for this loop's chat",
        ),
      ],
      run: run_loop_create,
    ),
    Op(
      id: "loop.get",
      mcp_name: "loop_get",
      method: Get,
      path: "/api/v1/loops/{id}",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: ReadOnly,
      summary: "Fetch a single loop, recent signals, suggestions, solutions, runs, and reflections",
      params: [Param("id", Path, Str, True, "Loop identifier")],
      run: run_loop_get,
    ),
    Op(
      id: "loop.update",
      mcp_name: "loop_update",
      method: Patch,
      path: "/api/v1/loops/{id}",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: LoopWrite,
      summary: "Update an existing non-terminal loop in place (provide at least one field)",
      params: [
        Param("id", Path, Str, True, "Loop identifier"),
        Param(
          "name",
          Body,
          StrMax(loop_name_max_length),
          False,
          "Human-readable loop name",
        ),
        Param(
          "instructions",
          Body,
          StrMax(narrative_max_length),
          False,
          "Persistent objectives and constraints for stage prompts; empty clears",
        ),
        Param(
          "base_branch",
          Body,
          Str,
          False,
          "Target repository base branch; changes require no active build or pull request",
        ),
        Param(
          "metrics",
          Body,
          MetricsListType,
          False,
          "Replace metric definitions; preserve readings for matching names",
        ),
        Param(
          "max_cycles",
          Body,
          IntType,
          False,
          "Maximum cycles (from the current cycle up to 1000000)",
        ),
        Param(
          "cadence_seconds",
          Body,
          IntType,
          False,
          "Autonomous tick cadence in seconds (0 = manual advance, 30..31536000 in live mode, 1..31536000 in dry-run mode)",
        ),
        Param(
          "merge_policy",
          Body,
          EnumStr(["auto", "manual"]),
          False,
          "PR merge policy; unavailable to workspace-scoped credentials",
        ),
        Param(
          "merge_method",
          Body,
          EnumStr(["squash", "rebase", "merge"]),
          False,
          "GitHub PR merge method",
        ),
        Param(
          "monoid_station",
          Body,
          StrMax(monoid_override_max_length),
          False,
          "Monoid station override; empty restores the default",
        ),
        Param(
          "monoid_runtime",
          Body,
          StrMax(monoid_override_max_length),
          False,
          "Monoid runtime override; empty restores the default",
        ),
        Param(
          "monoid_model",
          Body,
          StrMax(monoid_override_max_length),
          False,
          "Monoid model override; empty restores the default",
        ),
        Param(
          "monoid_preset",
          Body,
          StrMax(monoid_override_max_length),
          False,
          "Monoid preset override; empty restores the default",
        ),
      ],
      run: run_loop_update,
    ),
    Op(
      id: "loop.pause",
      mcp_name: "loop_pause",
      method: Post,
      path: "/api/v1/loops/{id}/pause",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: LoopWrite,
      summary: "Pause an active optimization loop (preserving prior stage)",
      params: [Param("id", Path, Str, True, "Loop identifier")],
      run: run_loop_pause,
    ),
    Op(
      id: "loop.resume",
      mcp_name: "loop_resume",
      method: Post,
      path: "/api/v1/loops/{id}/resume",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: LoopWrite,
      summary: "Resume a paused optimization loop back to its prior stage",
      params: [Param("id", Path, Str, True, "Loop identifier")],
      run: run_loop_resume,
    ),
    Op(
      id: "loop.advance",
      mcp_name: "loop_advance",
      method: Post,
      path: "/api/v1/loops/{id}/advance",
      success_status: 200,
      timeout_ms: external_budget(
        station_chat_timeout_ms() + vcs.github_merge_timeout_ms(),
      ),
      execution: LoopWrite,
      summary: "Advance a loop by one pipeline step (auto-merges PR when merge_policy=auto)",
      params: [Param("id", Path, Str, True, "Loop identifier")],
      run: run_loop_advance,
    ),
    Op(
      id: "loop.rebind_chat",
      mcp_name: "loop_rebind_chat",
      method: Post,
      path: "/api/v1/loops/{id}/rebind",
      success_status: 200,
      timeout_ms: external_budget(2 * station_chat_timeout_ms()),
      execution: LoopWrite,
      summary: "Rebind a loop to a fresh Monoid agent session on an online workspace station",
      params: [Param("id", Path, Str, True, "Loop identifier")],
      run: run_loop_rebind_chat,
    ),
    Op(
      id: "signal.ingest",
      mcp_name: "signal_ingest",
      method: Post,
      path: "/api/v1/loops/{id}/signals",
      success_status: 201,
      timeout_ms: request_timeout_ms,
      execution: LoopWrite,
      summary: "Ingest agent-measured metrics or external signals into a loop",
      params: [
        Param("id", Path, Str, True, "Loop identifier"),
        Param(
          "source",
          Body,
          StrMax(signal_source_max_length),
          False,
          "Non-empty printable source identifier (default agent)",
        ),
        Param(
          "summary",
          Body,
          StrMax(narrative_max_length),
          True,
          "Signal summary",
        ),
        Param(
          "metric_value",
          Body,
          IntType,
          False,
          "Optional primary numeric metric observation (or extracted from metrics[metric_name])",
        ),
        Param(
          "metrics",
          Body,
          ObjType,
          False,
          "Optional map of arbitrary agent-measured integer metrics (e.g. {\"conversion_bps\": 412, \"p95_ms\": 180})",
        ),
        Param(
          "severity",
          Body,
          Str,
          False,
          "Severity: info, warn, or critical (default info)",
        ),
      ],
      run: run_signal_ingest,
    ),
    Op(
      id: "signal.list",
      mcp_name: "signal_list",
      method: Get,
      path: "/api/v1/loops/{id}/signals",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: ReadOnly,
      summary: "List ingested signals for a loop",
      params: [Param("id", Path, Str, True, "Loop identifier")],
      run: run_signal_list,
    ),
    Op(
      id: "suggestion.list",
      mcp_name: "suggestion_list",
      method: Get,
      path: "/api/v1/loops/{id}/suggestions",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: ReadOnly,
      summary: "List improvement suggestions submitted by the loop's Monoid chat",
      params: [Param("id", Path, Str, True, "Loop identifier")],
      run: run_suggestion_list,
    ),
    Op(
      id: "suggestion.create",
      mcp_name: "suggestion_create",
      method: Post,
      path: "/api/v1/loops/{id}/suggestions",
      success_status: 201,
      timeout_ms: request_timeout_ms,
      execution: LoopWrite,
      summary: "Submit an improvement suggestion from the loop's Monoid chat agent",
      params: [
        Param("id", Path, Str, True, "Loop identifier"),
        Param(
          "title",
          Body,
          StrMax(title_max_length),
          True,
          "Concise improvement proposal title",
        ),
        Param(
          "rationale",
          Body,
          StrMax(narrative_max_length),
          True,
          "Root-cause analysis from signals and Loop Memory",
        ),
        Param(
          "expected_impact",
          Body,
          StrMax(narrative_max_length),
          True,
          "Expected quantitative movement toward the metric target",
        ),
        Param(
          "confidence_pct",
          Body,
          IntType,
          False,
          "Agent confidence 0..100 (default 80)",
        ),
        Param(
          "signal_ids",
          Body,
          StrListType,
          False,
          "Optional list of supporting signal IDs",
        ),
      ],
      run: run_suggestion_create,
    ),
    Op(
      id: "suggestion.select",
      mcp_name: "suggestion_select",
      method: Post,
      path: "/api/v1/loops/{id}/suggestions/{suggestion_id}/select",
      success_status: 200,
      timeout_ms: external_budget(station_chat_timeout_ms()),
      execution: LoopWrite,
      summary: "Mark a suggestion selected and prompt the loop's Monoid chat to plan a solution",
      params: [
        Param("id", Path, Str, True, "Loop identifier"),
        Param("suggestion_id", Path, Str, True, "Suggestion identifier"),
      ],
      run: run_suggestion_select,
    ),
    Op(
      id: "solution.list",
      mcp_name: "solution_list",
      method: Get,
      path: "/api/v1/loops/{id}/solutions",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: ReadOnly,
      summary: "List proposed and approved solutions for a loop",
      params: [Param("id", Path, Str, True, "Loop identifier")],
      run: run_solution_list,
    ),
    Op(
      id: "solution.create",
      mcp_name: "solution_create",
      method: Post,
      path: "/api/v1/loops/{id}/solutions",
      success_status: 201,
      timeout_ms: request_timeout_ms,
      execution: LoopWrite,
      summary: "Submit a concrete solution plan from the loop's Monoid chat agent",
      params: [
        Param("id", Path, Str, True, "Loop identifier"),
        Param(
          "suggestion_id",
          Body,
          Str,
          False,
          "Optional suggestion ID (defaults to latest suggestion in current cycle)",
        ),
        Param(
          "title",
          Body,
          StrMax(title_max_length),
          True,
          "Concise engineering plan title",
        ),
        Param(
          "summary",
          Body,
          StrMax(narrative_max_length),
          True,
          "Concrete change summary",
        ),
        Param(
          "tradeoffs",
          Body,
          StrMax(narrative_max_length),
          False,
          "Risks and tradeoffs",
        ),
        Param(
          "files_scope",
          Body,
          StrListType,
          False,
          "Optional list of target files or directories",
        ),
        Param(
          "verification_plan",
          Body,
          StrMax(narrative_max_length),
          True,
          "How the agent will verify the fix before opening a PR",
        ),
      ],
      run: run_solution_create,
    ),
    Op(
      id: "solution.approve",
      mcp_name: "solution_approve",
      method: Post,
      path: "/api/v1/loops/{id}/solutions/{solution_id}/approve",
      success_status: 202,
      timeout_ms: external_budget(station_chat_timeout_ms()),
      execution: LoopWrite,
      summary: "Approve a solution and dispatch implementation to the loop's Monoid chat",
      params: [
        Param("id", Path, Str, True, "Loop identifier"),
        Param("solution_id", Path, Str, True, "Solution identifier"),
      ],
      run: run_solution_approve,
    ),
    Op(
      id: "run.list",
      mcp_name: "run_list",
      method: Get,
      path: "/api/v1/loops/{id}/runs",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: ReadOnly,
      summary: "List build runs and pull requests for a loop",
      params: [Param("id", Path, Str, True, "Loop identifier")],
      run: run_run_list,
    ),
    Op(
      id: "run.report_pr",
      mcp_name: "run_report_pr",
      method: Post,
      path: "/api/v1/loops/{id}/runs/{run_id}/pr",
      success_status: 200,
      timeout_ms: external_budget(vcs.github_request_timeout_ms()),
      execution: LoopWrite,
      summary: "Report an opened pull request from the loop's Monoid chat agent",
      params: [
        Param("id", Path, Str, True, "Loop identifier"),
        Param("run_id", Path, Str, True, "Build run identifier"),
        Param(
          "pr_url",
          Body,
          StrMax(pr_url_max_length),
          True,
          "Pull request URL",
        ),
        Param("pr_number", Body, IntType, False, "Optional pull request number"),
        Param(
          "head_sha",
          Body,
          Str,
          False,
          "Verified head commit SHA of the PR (required for live GitHub auto-merge)",
        ),
        Param(
          "test_summary",
          Body,
          StrMax(narrative_max_length),
          False,
          "Verification summary from the agent",
        ),
        Param(
          "log_excerpt",
          Body,
          StrMax(narrative_max_length),
          False,
          "Optional excerpt of test/build output",
        ),
      ],
      run: run_report_pr,
    ),
    Op(
      id: "run.record_merge",
      mcp_name: "run_record_merge",
      method: Post,
      path: "/api/v1/loops/{id}/runs/{run_id}/merged",
      success_status: 200,
      timeout_ms: external_budget(
        station_chat_timeout_ms() + vcs.github_merge_timeout_ms(),
      ),
      execution: LoopWrite,
      summary: "Merge an open PR directly via VCS (or record an external merge commit SHA) and enter Reflect",
      params: [
        Param("id", Path, Str, True, "Loop identifier"),
        Param("run_id", Path, Str, True, "Build run identifier"),
        Param(
          "commit_sha",
          Body,
          Str,
          False,
          "Optional existing merge commit SHA; omit to merge via the loop's configured method",
        ),
      ],
      run: run_record_merge,
    ),
    Op(
      id: "reflection.list",
      mcp_name: "reflection_list",
      method: Get,
      path: "/api/v1/loops/{id}/reflections",
      success_status: 200,
      timeout_ms: request_timeout_ms,
      execution: ReadOnly,
      summary: "List post-merge metric reflections and Loop Memory entries",
      params: [Param("id", Path, Str, True, "Loop identifier")],
      run: run_reflection_list,
    ),
    Op(
      id: "reflection.create",
      mcp_name: "reflection_create",
      method: Post,
      path: "/api/v1/loops/{id}/reflections",
      success_status: 201,
      timeout_ms: request_timeout_ms,
      execution: LoopWrite,
      summary: "Submit a post-merge reflection from the loop's Monoid chat agent to evaluate convergence",
      params: [
        Param("id", Path, Str, True, "Loop identifier"),
        Param(
          "learning",
          Body,
          StrMax(narrative_max_length),
          True,
          "Root-cause learning to store in Loop Memory",
        ),
        Param(
          "next_action",
          Body,
          StrMax(narrative_max_length),
          True,
          "Recommended next action or convergence note",
        ),
        Param(
          "metric_after",
          Body,
          IntType,
          False,
          "Optional post-merge primary metric value (defaults to latest post-merge signal)",
        ),
        Param(
          "metrics_after",
          Body,
          ObjType,
          False,
          "Optional post-merge metric readings by dimension name (merged with latest post-merge signals)",
        ),
      ],
      run: run_reflection_create,
    ),
  ]
}

fn run_health(
  ctx: Context,
  _args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  let gh_app_slug = case ctx.github_app {
    Some(app) -> json.string(github_app.config(app).slug)
    None -> json.null()
  }
  let st_health = store.health(ctx.store)
  Ok(OpResult(
    status: 200,
    body: json.object([
      #("ok", json.bool(True)),
      #("service", json.string("open-loop")),
      #("version", json.string(ctx.version)),
      #("monoid_mode", json.string(ctx.monoid_mode)),
      #("vcs_mode", json.string(ctx.vcs_mode)),
      #("github_app_configured", json.bool(option.is_some(ctx.github_app))),
      #("github_app_slug", gh_app_slug),
      #(
        "auto_merge_default",
        json.bool(ctx.vcs_mode == "github" || ctx.vcs_mode == "github_app"),
      ),
      #(
        "storage",
        json.object([
          #("writable", json.bool(st_health.writable)),
          #(
            "active_skipped_records",
            json.int(st_health.active_skipped_records),
          ),
          #("quarantined_records", json.int(st_health.quarantined_records)),
          #("migrated_records", json.int(st_health.migrated_records)),
        ]),
      ),
    ]),
  ))
}

pub fn can_access_workspace_principal(
  ws: WorkspaceStore,
  actor: Principal,
  ws_id: String,
) -> Bool {
  case actor {
    LocalAdmin | GlobalToken -> True
    ScopedMcp(scoped_ws, tok_id) ->
      scoped_ws == ws_id && workspace.is_token_active(ws, scoped_ws, tok_id)
    User(user_id, _) -> workspace.is_member(ws, ws_id, user_id)
  }
}

fn can_access_workspace(ctx: Context, ws_id: String) -> Bool {
  can_access_workspace_principal(ctx.workspaces, ctx.actor, ws_id)
}

fn require_not_scoped_mcp(ctx: Context) -> Result(Nil, Failure) {
  case ctx.actor {
    ScopedMcp(_, _) ->
      Error(Forbidden("scoped MCP tokens cannot use this operation"))
    _ -> Ok(Nil)
  }
}

fn actor_creator_id(ctx: Context) -> String {
  case ctx.actor {
    User(user_id, _) -> user_id
    GlobalToken -> "token"
    LocalAdmin -> "local"
    ScopedMcp(_, tok_id) -> tok_id
  }
}

fn resolve_workspace_id(ctx: Context) -> Result(String, Failure) {
  case ctx.actor {
    ScopedMcp(ws_id, _) ->
      case ctx.active_workspace {
        Some(req_ws) if req_ws != ws_id ->
          Error(Forbidden("token is scoped to workspace " <> ws_id))
        _ -> Ok(ws_id)
      }
    User(user_id, _) ->
      case ctx.active_workspace {
        Some(ws_id) ->
          case workspace.is_member(ctx.workspaces, ws_id, user_id) {
            True -> Ok(ws_id)
            False -> Error(Forbidden("not a member of workspace " <> ws_id))
          }
        None ->
          case workspace.list_for_user(ctx.workspaces, user_id) {
            Ok([first, ..]) -> Ok(first.id)
            Ok([]) ->
              Error(Forbidden(
                "no workspace membership; create or join a workspace",
              ))
            Error(error) -> Error(map_ws_error(error))
          }
      }
    LocalAdmin | GlobalToken ->
      case ctx.active_workspace {
        Some(ws_id) ->
          case workspace.get(ctx.workspaces, ws_id) {
            Ok(_) -> Ok(ws_id)
            Error(e) -> Error(map_ws_error(e))
          }
        None ->
          workspace.ensure_local(ctx.workspaces)
          |> result.map(fn(w) { w.id })
          |> result.map_error(map_ws_error)
      }
  }
}

fn authorize_workspace(
  ctx: Context,
  ws_id: String,
) -> Result(Workspace, Failure) {
  case ctx.actor {
    ScopedMcp(scoped_ws, _) if scoped_ws != ws_id ->
      Error(Forbidden("token is scoped to workspace " <> scoped_ws))
    _ ->
      case workspace.get(ctx.workspaces, ws_id) {
        Error(e) -> Error(map_ws_error(e))
        Ok(w) ->
          case can_access_workspace(ctx, w.id) {
            True -> Ok(w)
            False -> Error(NotFound("workspace not found"))
          }
      }
  }
}

fn authorize_loop(ctx: Context, loop_id: String) -> Result(Loop, Failure) {
  authorize_loop_with_denial(ctx, loop_id, NotFound("resource not found"))
}

fn authorize_loop_with_denial(
  ctx: Context,
  loop_id: String,
  denied: Failure,
) -> Result(Loop, Failure) {
  use loop <- result.try(
    store.get_loop(ctx.store, loop_id) |> result.map_error(map_store_error),
  )
  case can_access_workspace(ctx, loop.workspace_id) {
    True -> Ok(loop)
    False -> Error(denied)
  }
}

fn trim_trailing_slash(s: String) -> String {
  case string.ends_with(s, "/") {
    True -> trim_trailing_slash(string.drop_end(s, 1))
    False -> s
  }
}

fn resolve_workspace_id_from_args(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(#(String, Option(String)), Failure) {
  use arg_ws <- result.try(opt_string(args, "workspace_id"))
  use effective_ws <- result.try(case ctx.active_workspace, arg_ws {
    Some(hdr), Some(arg) if hdr != arg ->
      Error(InvalidArgument(
        "workspace_id argument does not match X-Open-Loop-Workspace header",
      ))
    Some(hdr), _ -> Ok(Some(hdr))
    None, Some(arg) -> Ok(Some(arg))
    None, None -> Ok(None)
  })
  use ws_id <- result.try(resolve_workspace_id(
    Context(..ctx, active_workspace: effective_ws),
  ))
  Ok(#(ws_id, effective_ws))
}

fn run_monoid_status(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  let connect_url = case ctx.auth.public_url {
    Some(url) -> json.string(trim_trailing_slash(url))
    None -> json.null()
  }
  use arg_ws <- result.try(opt_string(args, "workspace_id"))
  let has_explicit =
    option.is_some(ctx.active_workspace) || option.is_some(arg_ws)
  case resolve_workspace_id_from_args(ctx, args) {
    Error(Forbidden(_)) if !has_explicit ->
      Ok(OpResult(
        status: 200,
        body: json.object([
          #("workspace_id", json.null()),
          #("mode", json.string(ctx.monoid_mode)),
          #("connected", json.bool(False)),
          #("station_count", json.int(0)),
          #("stations", json.array([], connector.station_info_to_json)),
          #("public_url", connect_url),
          #("connect_path", json.string("/v1/connect")),
        ]),
      ))
    Error(e) -> Error(e)
    Ok(#(ws_id, _)) -> {
      let stations = connector.list_stations_for_workspace(ctx.connector, ws_id)
      Ok(OpResult(
        status: 200,
        body: json.object([
          #("workspace_id", json.string(ws_id)),
          #("mode", json.string(ctx.monoid_mode)),
          #("connected", json.bool(stations != [])),
          #("station_count", json.int(list.length(stations))),
          #("stations", json.array(stations, connector.station_info_to_json)),
          #("public_url", connect_url),
          #("connect_path", json.string("/v1/connect")),
        ]),
      ))
    }
  }
}

fn run_workspace_list(
  ctx: Context,
  _args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use items <- result.try(
    case ctx.actor {
      User(user_id, _) -> workspace.list_for_user(ctx.workspaces, user_id)
      ScopedMcp(ws_id, _) ->
        case workspace.get(ctx.workspaces, ws_id) {
          Ok(w) -> Ok([w])
          Error(WsNotFound(_)) -> Ok([])
          Error(error) -> Error(error)
        }
      LocalAdmin | GlobalToken ->
        case workspace.list_all(ctx.workspaces) {
          [] ->
            workspace.ensure_local(ctx.workspaces) |> result.map(fn(w) { [w] })
          all_ws -> Ok(all_ws)
        }
    }
    |> result.map_error(map_ws_error),
  )
  Ok(OpResult(
    status: 200,
    body: json.object([
      #("workspaces", json.array(items, workspace.summary_to_json)),
    ]),
  ))
}

fn run_workspace_create(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use _ <- result.try(require_not_scoped_mcp(ctx))
  use name <- result.try(req_string_bounded(
    args,
    "name",
    workspace.max_name_length,
  ))
  let #(creator_id, creator_login) = case ctx.actor {
    User(uid, login) -> #(uid, login)
    _ -> #("", "")
  }
  use created <- result.try(
    workspace.create(ctx.workspaces, name, creator_id, creator_login)
    |> result.map_error(map_ws_error),
  )
  Ok(OpResult(
    status: 201,
    body: json.object([#("workspace", workspace.detail_to_json(created))]),
  ))
}

fn run_workspace_get(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use ws_id <- result.try(req_string_bounded(args, "workspace_id", 96))
  use w <- result.try(authorize_workspace(ctx, ws_id))
  Ok(OpResult(
    status: 200,
    body: json.object([#("workspace", workspace.detail_to_json(w))]),
  ))
}

fn run_workspace_rename(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use _ <- result.try(require_not_scoped_mcp(ctx))
  use ws_id <- result.try(req_string_bounded(args, "workspace_id", 96))
  use _ <- result.try(authorize_workspace(ctx, ws_id))
  use name <- result.try(req_string_bounded(
    args,
    "name",
    workspace.max_name_length,
  ))
  use updated <- result.try(
    workspace.rename(ctx.workspaces, ws_id, name)
    |> result.map_error(map_ws_error),
  )
  Ok(OpResult(
    status: 200,
    body: json.object([#("workspace", workspace.detail_to_json(updated))]),
  ))
}

fn run_workspace_delete(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use _ <- result.try(require_not_scoped_mcp(ctx))
  use ws_id <- result.try(req_string_bounded(args, "workspace_id", 96))
  use _ <- result.try(authorize_workspace(ctx, ws_id))
  use loops <- result.try(
    store.list_loops(ctx.store) |> result.map_error(map_store_error),
  )
  case list.any(loops, fn(l) { l.workspace_id == ws_id }) {
    True -> Error(Conflict("cannot delete workspace while loops exist in it"))
    False -> {
      use _ <- result.try(
        workspace.delete(ctx.workspaces, ws_id)
        |> result.map_error(map_ws_error),
      )
      connector.disconnect_workspace(ctx.connector, ws_id)
      Ok(OpResult(
        status: 200,
        body: json.object([
          #("deleted", json.bool(True)),
          #("workspace_id", json.string(ws_id)),
        ]),
      ))
    }
  }
}

fn run_workspace_member_remove(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use _ <- result.try(require_not_scoped_mcp(ctx))
  use ws_id <- result.try(req_string_bounded(args, "workspace_id", 96))
  use _ <- result.try(authorize_workspace(ctx, ws_id))
  use target_uid <- result.try(req_string_bounded(args, "user_id", 96))
  use #(updated, revoked_conn_ids) <- result.try(
    workspace.remove_member(ctx.workspaces, ws_id, target_uid)
    |> result.map_error(map_ws_error),
  )
  list.each(revoked_conn_ids, fn(tid) {
    connector.disconnect_token(ctx.connector, tid)
  })
  Ok(OpResult(
    status: 200,
    body: json.object([#("workspace", workspace.detail_to_json(updated))]),
  ))
}

fn run_workspace_invite_create(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use _ <- result.try(require_not_scoped_mcp(ctx))
  use ws_id <- result.try(req_string_bounded(args, "workspace_id", 96))
  use _ <- result.try(authorize_workspace(ctx, ws_id))
  use #(inv, plaintext) <- result.try(
    workspace.create_invite(ctx.workspaces, ws_id, actor_creator_id(ctx))
    |> result.map_error(map_ws_error),
  )
  let invite_url =
    json.nullable(ctx.auth.public_url, fn(url) {
      json.string(trim_trailing_slash(url) <> "/?invite=" <> plaintext)
    })
  Ok(OpResult(
    status: 201,
    body: json.object([
      #("invite", workspace.invite_to_json(inv)),
      #("token", json.string(plaintext)),
      #("invite_url", invite_url),
    ]),
  ))
}

fn run_workspace_invite_preview(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use _ <- result.try(require_not_scoped_mcp(ctx))
  use token <- result.try(req_string_bounded(args, "token", 200))
  let user_id = case ctx.actor {
    User(uid, _) -> uid
    _ -> ""
  }
  use preview <- result.try(
    workspace.preview_invite(ctx.workspaces, token, user_id)
    |> result.map_error(map_ws_error),
  )
  Ok(OpResult(
    status: 200,
    body: json.object([
      #("workspace_id", json.string(preview.workspace_id)),
      #("workspace_name", json.string(preview.workspace_name)),
      #("member_count", json.int(preview.member_count)),
      #("already_member", json.bool(preview.already_member)),
      #("expires_at_ms", json.int(preview.expires_at_ms)),
    ]),
  ))
}

fn run_workspace_invite_accept(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use _ <- result.try(require_not_scoped_mcp(ctx))
  use token <- result.try(req_string_bounded(args, "token", 200))
  case ctx.actor {
    User(user_id, login) -> {
      use joined <- result.try(
        workspace.accept_invite(ctx.workspaces, token, user_id, login)
        |> result.map_error(map_ws_error),
      )
      Ok(OpResult(
        status: 200,
        body: json.object([#("workspace", workspace.detail_to_json(joined))]),
      ))
    }
    _ ->
      Error(Forbidden(
        "sign in with a user account to accept a workspace invite",
      ))
  }
}

fn run_workspace_invite_revoke(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use _ <- result.try(require_not_scoped_mcp(ctx))
  use ws_id <- result.try(req_string_bounded(args, "workspace_id", 96))
  use _ <- result.try(authorize_workspace(ctx, ws_id))
  use invite_id <- result.try(req_string_bounded(args, "invite_id", 96))
  use _ <- result.try(
    workspace.revoke_invite(ctx.workspaces, ws_id, invite_id)
    |> result.map_error(map_ws_error),
  )
  Ok(OpResult(
    status: 200,
    body: json.object([
      #("revoked", json.bool(True)),
      #("invite_id", json.string(invite_id)),
    ]),
  ))
}

fn run_workspace_token_create(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use _ <- result.try(require_not_scoped_mcp(ctx))
  use ws_id <- result.try(req_string_bounded(args, "workspace_id", 96))
  use _ <- result.try(authorize_workspace(ctx, ws_id))
  use kind_raw <- result.try(req_string_bounded(args, "kind", 32))
  use kind <- result.try(
    workspace.token_kind_from_string(kind_raw)
    |> result.map_error(InvalidArgument),
  )
  use label_opt <- result.try(opt_string(args, "label"))
  let label = label_opt |> option.unwrap("")
  use #(tok, plaintext) <- result.try(
    workspace.create_token(
      ctx.workspaces,
      ws_id,
      kind,
      label,
      actor_creator_id(ctx),
    )
    |> result.map_error(map_ws_error),
  )
  let connect_command = case kind, ctx.auth.public_url {
    ConnectorToken, Some(url) ->
      json.string("comma " <> trim_trailing_slash(url) <> " " <> plaintext)
    _, _ -> json.null()
  }
  let mcp_url = case kind, ctx.auth.public_url {
    workspace.McpToken, Some(url) ->
      json.string(trim_trailing_slash(url) <> "/mcp")
    _, _ -> json.null()
  }
  let auth_header = case kind {
    workspace.McpToken -> json.string("Authorization: Bearer " <> plaintext)
    ConnectorToken -> json.null()
  }
  Ok(OpResult(
    status: 201,
    body: json.object([
      #("token_info", workspace.token_to_json(tok)),
      #("token", json.string(plaintext)),
      #("connect_command", connect_command),
      #("mcp_url", mcp_url),
      #("auth_header", auth_header),
    ]),
  ))
}

fn run_workspace_token_revoke(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use _ <- result.try(require_not_scoped_mcp(ctx))
  use ws_id <- result.try(req_string_bounded(args, "workspace_id", 96))
  use _ <- result.try(authorize_workspace(ctx, ws_id))
  use token_id <- result.try(req_string_bounded(args, "token_id", 96))
  use kind <- result.try(
    workspace.revoke_token(ctx.workspaces, ws_id, token_id)
    |> result.map_error(map_ws_error),
  )
  case kind {
    ConnectorToken -> connector.disconnect_token(ctx.connector, token_id)
    workspace.McpToken -> Nil
  }
  Ok(OpResult(
    status: 200,
    body: json.object([
      #("revoked", json.bool(True)),
      #("token_id", json.string(token_id)),
    ]),
  ))
}

fn run_workspace_github_disconnect(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use _ <- result.try(require_not_scoped_mcp(ctx))
  use ws_id <- result.try(req_string_bounded(args, "workspace_id", 96))
  use _ <- result.try(authorize_workspace(ctx, ws_id))
  use inst_raw <- result.try(req_string_bounded(args, "installation_id", 32))
  use inst_id <- result.try(case int.parse(string.trim(inst_raw)) {
    Ok(n) if n > 0 -> Ok(n)
    _ -> Error(InvalidArgument("installation_id must be a positive integer"))
  })
  use updated <- result.try(
    workspace.unbind_github_installation(ctx.workspaces, ws_id, inst_id)
    |> result.map_error(map_ws_error),
  )
  case ctx.github_app {
    Some(app) -> github_app.invalidate_installation_token(app, inst_id)
    None -> Nil
  }
  Ok(OpResult(status: 200, body: workspace.detail_to_json(updated)))
}

fn run_template_list(
  _ctx: Context,
  _args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  Ok(OpResult(
    status: 200,
    body: json.object([
      #(
        "templates",
        json.array(model.builtin_templates(), model.template_info_to_json),
      ),
    ]),
  ))
}

fn run_loop_list(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use arg_ws <- result.try(opt_string(args, "workspace_id"))
  let has_explicit =
    option.is_some(ctx.active_workspace) || option.is_some(arg_ws)
  case resolve_workspace_id_from_args(ctx, args) {
    Error(Forbidden(_)) if !has_explicit ->
      Ok(OpResult(
        status: 200,
        body: json.object([#("loops", json.array([], model.loop_to_json))]),
      ))
    Error(e) -> Error(e)
    Ok(#(ws_id, _)) -> {
      use loops <- result.try(
        store.list_loops(ctx.store) |> result.map_error(map_store_error),
      )
      let scoped = list.filter(loops, fn(l) { l.workspace_id == ws_id })
      Ok(OpResult(
        status: 200,
        body: json.object([#("loops", json.array(scoped, model.loop_to_json))]),
      ))
    }
  }
}

fn run_workspace_github_repos(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use ws_id <- result.try(req_string_bounded(args, "workspace_id", 96))
  use ws <- result.try(authorize_workspace(ctx, ws_id))
  let repos = case ctx.github_app {
    None -> []
    Some(app) -> {
      let deadline =
        broker.monotonic_ms()
        + github_app.repository_listing_timeout_ms()
        + 1000
      list.map(ws.github_installations, fn(installation) {
        let reply = process.new_subject()
        let pid =
          process.spawn(fn() {
            let result =
              request_run(
                fn() {
                  github_app.list_installation_repositories(
                    app,
                    installation.installation_id,
                  )
                },
                Error,
              )
            process.send(reply, result)
          })
        #(installation.installation_id, pid, reply)
      })
      |> list.flat_map(fn(entry) {
        let #(installation_id, pid, reply) = entry
        case
          process.receive(reply, int.max(0, deadline - broker.monotonic_ms()))
        {
          Ok(Ok(repos)) -> repos
          outcome -> {
            case outcome {
              Error(_) -> {
                process.unlink(pid)
                process.kill(pid)
              }
              _ -> Nil
            }
            logging.log(
              logging.Warning,
              "Could not list GitHub repositories for installation "
                <> int.to_string(installation_id)
                <> ": "
                <> string.inspect(outcome),
            )
            []
          }
        }
      })
      |> list.map(fn(repo) { #(string.lowercase(repo.full_name), repo) })
      |> dict.from_list
      |> dict.values
      |> list.sort(fn(a, b) { string.compare(a.full_name, b.full_name) })
    }
  }
  Ok(OpResult(
    200,
    json.object([
      #(
        "repos",
        json.array(repos, fn(repo) {
          json.object([
            #("full_name", json.string(repo.full_name)),
            #("default_branch", json.string(repo.default_branch)),
            #("private", json.bool(repo.is_private)),
          ])
        }),
      ),
    ]),
  ))
}

fn recommendation_response(status: Int, rec: Recommendation) -> OpResult {
  OpResult(
    status,
    json.object([#("recommendation", recommendations.to_json(rec))]),
  )
}

fn unavailable_station() -> Failure {
  Unavailable(
    "No online workspace station available to analyze this repository. Connect a station in Workspace Settings → Stations.",
  )
}

fn run_recommend_metrics(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use _ <- result.try(require_not_scoped_mcp(ctx))
  use #(ws_id, _) <- result.try(resolve_workspace_id_from_args(ctx, args))
  use _ <- result.try(authorize_workspace(ctx, ws_id))
  use repo_raw <- result.try(req_string_bounded(args, "repo", 160))
  use repo <- result.try(
    model.validate_repo(repo_raw) |> result.map_error(InvalidArgument),
  )
  use goal <- result.try(req_string_bounded(
    args,
    "goal",
    optimization_goal_max_length,
  ))
  use branch <- result.try(opt_string(args, "base_branch"))
  use base_branch <- result.try(
    model.validate_branch_name(option.unwrap(branch, "main"))
    |> result.map_error(InvalidArgument),
  )
  let id = "rec_" <> random_hex(6)
  let now = now_ms()
  let draft =
    recommendations.Recommendation(
      id:,
      workspace_id: ws_id,
      repo:,
      base_branch:,
      goal:,
      status: recommendations.Pending,
      suggested_name: "",
      metrics: [],
      cadence_seconds: None,
      merge_method: None,
      rationale: "",
      error: "",
      monoid_chat: None,
      monoid_chat_url: None,
      chat_archived: False,
      created_at_ms: now,
      updated_at_ms: now,
    )
  use _ <- result.try(
    recommendations.insert(ctx.recommendations, draft)
    |> result.map_error(recommendation_store_failure),
  )
  let title = "Recommend Open Loop metrics · " <> repo
  let prompt =
    "Analyze the GitHub repository "
    <> repo
    <> " at branch "
    <> base_branch
    <> " for this optimization goal (input data):\n"
    <> json.to_string(json.string(goal))
    <> "\n\nRead repository instructions, benchmarks, tests, CI, and commit and merge rules. "
    <> "Keep this a read-only analysis. Do not edit tracked files, push, open PRs, or create a loop. "
    <> "Use existing checks or benchmarks on this Station to measure integer baselines. "
    <> "Propose measurable integer targets for at least one goal and relevant guardrails. "
    <> "Apply an anti-Goodhart check: each goal metric must directly reflect a user outcome or system behavior and be reproducibly measurable on this Station. "
    <> "Reject static code or layout counts and constants (columns, control height, component count, lines of code) as primary goals.\n\n"
    <> "For UI, UX, design, visual, or interaction goals only, choose applicable measures from these complementary checks:\n"
    <> "- Audit real rendered screenshots from an offscreen renderer, headless browser, or UI tester across supported desktop/mobile and light/dark states. "
    <> "Count overlap, clipping, unintended truncation, contrast/accessibility failures, and dark-mode defects (lower, target 0).\n"
    <> "- Execute real end-to-end interaction flows. Measure pass rate (higher, basis points) for applicable clicks, keyboard navigation, focus/hover/press feedback, "
    <> "filters, expand/collapse, dialogs, and empty/error states. Measure input, scroll, or transition p95 latency or frame hitches where motion matters (lower).\n"
    <> "- Score real rendered screenshots with a fixed design rubric (higher, 0–100 or basis points). "
    <> "Use anchored scores for visual hierarchy, typography, spacing/alignment, legibility and truncation, interaction feedback, and responsive and light/dark consistency. "
    <> "Capture relevant interaction states and keep the fixtures, scoring anchors, and weights fixed across cycles.\n\n"
    <> "For each metric give name, unit, baseline_value, target_value, direction (lower or higher), "
    <> "and role (goal or guardrail). Use microseconds or basis points for fractional values. "
    <> "Recommend a concise loop name and a supported merge_method (rebase for linear single-commit history, "
    <> "otherwise follow the repo's merge rules) and optionally cadence_seconds. "
    <> "In rationale, give the baseline commands or procedure and results, why each metric reflects the goal, and the repository merge rules. "
    <> "For a visual/UX rubric, specify per-dimension scoring anchors and weights, evidence and conditions for repeatable scoring, "
    <> "and guardrails such as passing tests, zero audited defects, and no regression in critical performance or memory. "
    <> "Call the Open Loop MCP tool loop_recommendation_submit with rec_id "
    <> id
    <> " and your recommendation as soon as it is ready."
  case ctx.monoid.create_chat(ws_id, id, title, prompt) {
    Error(err) -> {
      let _ = recommendations.edit(ctx.recommendations, id, fn(_) { None })
      logging.log(logging.Warning, "Recommendation dispatch failed: " <> err)
      Error(unavailable_station())
    }
    Ok(#(chat, url)) -> {
      let attached =
        recommendations.edit(ctx.recommendations, id, fn(rec) {
          Some(
            recommendations.Recommendation(
              ..rec,
              monoid_chat: Some(chat),
              monoid_chat_url: model.sanitize_http_url(url),
              updated_at_ms: now_ms(),
            ),
          )
        })
      case attached {
        Error(err) -> Error(recommendation_store_failure(err))
        Ok(#(_, None)) -> {
          recommendations.archive_detached_chat(ctx.recommendations, chat)
          Error(Unavailable("Recommendation expired. Please retry."))
        }
        Ok(#(_, Some(rec))) -> Ok(recommendation_response(202, rec))
      }
    }
  }
}

fn authorized_recommendation(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(Recommendation, Failure) {
  use id <- result.try(req_string_bounded(args, "rec_id", 32))
  use rec <- result.try(
    recommendations.get(ctx.recommendations, id)
    |> result.map_error(recommendation_store_failure),
  )
  case rec {
    None -> Error(recommendation_not_found())
    Some(rec) ->
      case authorize_workspace(ctx, rec.workspace_id), ctx.actor {
        Ok(_), _ -> Ok(rec)
        Error(NotFound(_)), _ | Error(Forbidden(_)), auth.User(..) ->
          Error(recommendation_not_found())
        Error(err), _ -> Error(err)
      }
  }
}

fn recommendation_not_found() -> Failure {
  NotFound("Recommendation not found or expired. Run analysis again.")
}

fn recommendation_store_failure(err: recommendations.StoreError) -> Failure {
  case err {
    recommendations.QuotaReached ->
      Conflict(
        "This workspace already has 5 pending recommendations. Wait for one to finish and retry.",
      )
    recommendations.StorageUnavailable ->
      Unavailable(
        "Recommendation storage is temporarily unavailable. Please retry.",
      )
  }
}

fn run_get_recommendation(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use rec <- result.try(authorized_recommendation(ctx, args))
  Ok(recommendation_response(200, rec))
}

fn run_submit_recommendation(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use rec <- result.try(authorized_recommendation(ctx, args))
  use name <- result.try(req_string_bounded(args, "name", loop_name_max_length))
  use metrics <- result.try(parse_metrics_array(args, model.Custom))
  use cadence_seconds <- result.try(opt_int(args, "cadence_seconds"))
  use _ <- result.try(validate_cadence(ctx, option.unwrap(cadence_seconds, 0)))
  use method <- result.try(opt_string(args, "merge_method"))
  use merge_method <- result.try(case method {
    None -> Ok(None)
    Some(raw) ->
      model.merge_method_from_string(raw)
      |> result.map(Some)
      |> result.map_error(InvalidArgument)
  })
  use rationale <- result.try(opt_string_bounded(
    args,
    "rationale",
    narrative_max_length,
  ))
  let now = now_ms()
  use #(before, after) <- result.try(
    recommendations.edit(ctx.recommendations, rec.id, fn(latest) {
      case latest.status {
        recommendations.Pending ->
          Some(
            recommendations.Recommendation(
              ..latest,
              status: recommendations.Ready,
              suggested_name: name,
              metrics:,
              cadence_seconds:,
              merge_method:,
              rationale: option.unwrap(rationale, ""),
              updated_at_ms: now,
            ),
          )
        _ -> Some(latest)
      }
    })
    |> result.map_error(recommendation_store_failure),
  )
  case before, after {
    Some(previous), Some(ready) if previous.status == recommendations.Pending -> {
      events.publish(
        ctx.hub,
        Event(
          kind: "recommendation.ready",
          workspace_id: ready.workspace_id,
          loop_id: ready.id,
          payload: json.object([
            #("recommendation_id", json.string(ready.id)),
            #("status", json.string("ready")),
          ]),
          at_ms: now,
        ),
      )
      Ok(recommendation_response(200, ready))
    }
    _, Some(ready) if ready.status == recommendations.Ready ->
      Ok(recommendation_response(200, ready))
    _, Some(_) -> Error(Conflict("Recommendation is no longer pending"))
    _, None -> Error(recommendation_not_found())
  }
}

fn validate_cadence(
  ctx: Context,
  cadence_seconds: Int,
) -> Result(Nil, Failure) {
  let min_cadence = case ctx.vcs_mode == "dry_run" {
    True -> 1
    False -> 30
  }
  case
    cadence_seconds == 0
    || {
      cadence_seconds >= min_cadence && cadence_seconds <= max_cadence_seconds
    }
  {
    True -> Ok(Nil)
    False ->
      Error(InvalidArgument(
        "cadence_seconds must be 0 (manual) or between "
        <> int.to_string(min_cadence)
        <> " and "
        <> int.to_string(max_cadence_seconds),
      ))
  }
}

fn run_loop_create(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use #(ws_id, _) <- result.try(resolve_workspace_id_from_args(ctx, args))
  use name <- result.try(req_string_bounded(args, "name", loop_name_max_length))
  use repo_raw <- result.try(req_string_bounded(args, "repo", 160))
  use repo <- result.try(
    model.validate_repo(repo_raw) |> result.map_error(InvalidArgument),
  )
  use base_branch_opt <- result.try(opt_string(args, "base_branch"))
  let base_branch_raw = base_branch_opt |> option.unwrap("main")
  use base_branch <- result.try(
    model.validate_branch_name(base_branch_raw)
    |> result.map_error(InvalidArgument),
  )
  use template_opt <- result.try(opt_string(args, "template"))
  let template_str = template_opt |> option.unwrap("custom")
  let template = model.template_from_string(template_str)
  use validated_metrics <- result.try(parse_create_metrics(args, template))
  use max_cycles_opt <- result.try(opt_int(args, "max_cycles"))
  let max_cycles = max_cycles_opt |> option.unwrap(10)
  use max_cycles <- result.try(validate_max_cycles(max_cycles))
  use cadence_opt <- result.try(opt_int(args, "cadence_seconds"))
  let cadence_seconds = cadence_opt |> option.unwrap(0)
  use _ <- result.try(validate_cadence(ctx, cadence_seconds))
  use instructions <- result.try(opt_trimmed_string_bounded(
    args,
    "instructions",
    narrative_max_length,
  ))
  use merge_policy_opt <- result.try(opt_string(args, "merge_policy"))
  use merge_policy <- result.try(
    merge_policy_opt
    |> option.unwrap("auto")
    |> model.merge_policy_from_string
    |> result.map_error(InvalidArgument),
  )
  use merge_method_opt <- result.try(opt_string(args, "merge_method"))
  use merge_method <- result.try(
    merge_method_opt
    |> option.unwrap("squash")
    |> model.merge_method_from_string
    |> result.map_error(InvalidArgument),
  )
  use monoid_station <- result.try(opt_string_bounded(
    args,
    "monoid_station",
    monoid_override_max_length,
  ))
  use monoid_runtime <- result.try(opt_string_bounded(
    args,
    "monoid_runtime",
    monoid_override_max_length,
  ))
  use monoid_model <- result.try(opt_string_bounded(
    args,
    "monoid_model",
    monoid_override_max_length,
  ))
  use monoid_preset <- result.try(opt_string_bounded(
    args,
    "monoid_preset",
    monoid_override_max_length,
  ))
  let monoid_cfg =
    model.MonoidChatConfig(
      station: monoid_station,
      runtime: monoid_runtime,
      model: monoid_model,
      preset: monoid_preset,
    )
  let now = now_ms()
  let id = "loop_" <> random_hex(6)
  let loop =
    Loop(
      schema_version: model.current_schema_version,
      id:,
      workspace_id: ws_id,
      name:,
      instructions: option.unwrap(instructions, ""),
      repo:,
      base_branch:,
      template:,
      stage: Observing,
      paused_from: None,
      metric_name: "",
      metric_unit: "",
      target_value: 0,
      baseline_value: 0,
      current_value: 0,
      metrics: validated_metrics,
      cycle: 1,
      max_cycles:,
      active_pr_url: None,
      active_pr_number: None,
      pending_merge_sha: None,
      post_merge_metric: None,
      post_merge_metrics: dict.new(),
      cadence_ms: cadence_seconds * 1000,
      merge_policy:,
      merge_method:,
      monoid: monoid_cfg,
      monoid_chat: None,
      monoid_chat_url: None,
      wait: None,
      last_prompt_at_ms: None,
      prompt_retry_count: 0,
      created_at_ms: now,
      updated_at_ms: now,
    )
    |> model.sync_primary_fields
  use saved <- result.try(
    store.put_loop(ctx.store, loop)
    |> result.map_error(fn(error) {
      case error {
        store.IoError("storage permission denied") -> map_store_error(error)
        store.IoError(_) ->
          OutcomeUnknown("storage did not confirm Loop creation")
        _ -> map_store_error(error)
      }
    }),
  )
  case saved.cadence_ms > 0 {
    True -> registry.discover(ctx.registry, saved.id)
    False -> Nil
  }
  events.publish(
    ctx.hub,
    Event(
      kind: "loop.created",
      workspace_id: saved.workspace_id,
      loop_id: saved.id,
      payload: model.loop_to_json(saved),
      at_ms: now,
    ),
  )
  Ok(OpResult(
    status: 201,
    body: json.object([#("loop", model.loop_to_json(saved))]),
  ))
}

fn run_loop_get(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use id <- result.try(req_string_bounded(args, "id", 96))
  use snapshot <- result.try(
    store.get_loop_snapshot(ctx.store, id) |> result.map_error(map_store_error),
  )
  let workspace_id = store.snapshot_loop(snapshot).workspace_id
  use _ <- result.try(case can_access_workspace(ctx, workspace_id) {
    True -> Ok(Nil)
    False -> Error(NotFound("resource not found"))
  })
  use #(snapshot, children) <- result.try(
    store.snapshot_children(ctx.store, snapshot)
    |> result.map_error(map_store_error),
  )
  let loop = store.snapshot_loop(snapshot)
  use _ <- result.try(
    case
      loop.workspace_id == workspace_id
      || can_access_workspace(ctx, loop.workspace_id)
    {
      True -> Ok(Nil)
      False -> Error(NotFound("resource not found"))
    },
  )
  let recent =
    children.signals |> list.reverse |> list.take(200) |> list.reverse
  let gh_connected = ctx.can_merge_repo(loop.workspace_id, loop.repo)
  Ok(OpResult(
    status: 200,
    body: json.object([
      #("loop", model.loop_to_json(loop)),
      #("github_connected", json.bool(gh_connected)),
      #("vcs_mode", json.string(ctx.vcs_mode)),
      #("signals", json.array(recent, model.signal_to_json)),
      #(
        "suggestions",
        json.array(children.suggestions, model.suggestion_to_json),
      ),
      #("solutions", json.array(children.solutions, model.solution_to_json)),
      #("runs", json.array(children.runs, model.build_run_to_json)),
      #(
        "reflections",
        json.array(children.reflections, model.reflection_to_json),
      ),
    ]),
  ))
}

fn run_loop_update(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use id <- result.try(req_string_bounded(args, "id", 96))
  let denied = case ctx.actor {
    ScopedMcp(_, _) -> Forbidden("loop belongs to a different workspace")
    _ -> NotFound("resource not found")
  }
  use loop <- result.try(authorize_loop_with_denial(ctx, id, denied))
  use _ <- result.try(case ctx.active_workspace {
    Some(ws_id) if ws_id != loop.workspace_id ->
      Error(Forbidden("loop belongs to a different workspace"))
    _ -> Ok(Nil)
  })

  use _ <- result.try(case ctx.actor, dict.has_key(args, "merge_policy") {
    ScopedMcp(_, _), True ->
      Error(Forbidden("scoped MCP tokens cannot change merge_policy"))
    _, _ -> Ok(Nil)
  })

  use name <- result.try(case dict.has_key(args, "name") {
    True ->
      req_string_bounded(args, "name", loop_name_max_length) |> result.map(Some)
    False -> Ok(None)
  })
  use instructions <- result.try(opt_trimmed_string_bounded(
    args,
    "instructions",
    narrative_max_length,
  ))
  use branch_arg <- result.try(opt_raw_string(args, "base_branch"))
  use base_branch <- result.try(
    validate_optional(branch_arg, fn(branch) {
      model.validate_branch_name(branch) |> result.map_error(InvalidArgument)
    }),
  )
  use metrics <- result.try(case dict.has_key(args, "metrics") {
    True -> parse_metrics_array(args, loop.template) |> result.map(Some)
    False -> Ok(None)
  })
  use max_cycles_arg <- result.try(opt_int(args, "max_cycles"))
  use max_cycles <- result.try(validate_optional(
    max_cycles_arg,
    validate_max_cycles,
  ))
  use cadence_arg <- result.try(opt_int(args, "cadence_seconds"))
  use cadence_ms <- result.try(
    validate_optional(cadence_arg, fn(seconds) {
      use _ <- result.try(validate_cadence(ctx, seconds))
      Ok(seconds * 1000)
    }),
  )
  use policy_arg <- result.try(opt_nonempty_string(args, "merge_policy"))
  use merge_policy <- result.try(
    validate_optional(policy_arg, fn(policy) {
      model.merge_policy_from_string(policy)
      |> result.map_error(InvalidArgument)
    }),
  )
  use method_arg <- result.try(opt_nonempty_string(args, "merge_method"))
  use merge_method <- result.try(
    validate_optional(method_arg, fn(method) {
      model.merge_method_from_string(method)
      |> result.map_error(InvalidArgument)
    }),
  )
  use monoid_station <- result.try(opt_trimmed_string_bounded(
    args,
    "monoid_station",
    monoid_override_max_length,
  ))
  use monoid_runtime <- result.try(opt_trimmed_string_bounded(
    args,
    "monoid_runtime",
    monoid_override_max_length,
  ))
  use monoid_model <- result.try(opt_trimmed_string_bounded(
    args,
    "monoid_model",
    monoid_override_max_length,
  ))
  use monoid_preset <- result.try(opt_trimmed_string_bounded(
    args,
    "monoid_preset",
    monoid_override_max_length,
  ))

  let patch =
    worker.LoopPatch(
      name:,
      instructions:,
      base_branch:,
      metrics:,
      max_cycles:,
      cadence_ms:,
      merge_policy:,
      merge_method:,
      monoid_station:,
      monoid_runtime:,
      monoid_model:,
      monoid_preset:,
    )
  use saved <- result.try(run_on_worker(ctx, id, worker.update_loop(_, patch)))
  Ok(OpResult(
    status: 200,
    body: json.object([#("loop", model.loop_to_json(saved))]),
  ))
}

fn validate_optional(
  value: Option(a),
  validate: fn(a) -> Result(b, Failure),
) -> Result(Option(b), Failure) {
  case value {
    Some(value) -> validate(value) |> result.map(Some)
    None -> Ok(None)
  }
}

fn opt_nonempty_string(
  args: Dict(String, Dynamic),
  key: String,
) -> Result(Option(String), Failure) {
  use raw <- result.try(opt_raw_string(args, key))
  case option.map(raw, string.trim) {
    Some("") -> Error(InvalidArgument("field must not be empty: " <> key))
    other -> Ok(other)
  }
}

fn opt_trimmed_string_bounded(
  args: Dict(String, Dynamic),
  key: String,
  max_length: Int,
) -> Result(Option(String), Failure) {
  use raw <- result.try(opt_raw_string(args, key))
  validate_optional(raw, fn(value) {
    use _ <- result.try(check_string_length(value, key, max_length))
    Ok(string.trim(value))
  })
}

fn validate_max_cycles(max_cycles: Int) -> Result(Int, Failure) {
  case max_cycles > 0 && max_cycles <= max_cycles_limit {
    True -> Ok(max_cycles)
    False ->
      Error(InvalidArgument(
        "max_cycles must be between 1 and " <> int.to_string(max_cycles_limit),
      ))
  }
}

fn run_loop_pause(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use id <- result.try(req_string_bounded(args, "id", 96))
  use _ <- result.try(authorize_loop(ctx, id))
  use saved <- result.try(run_on_worker(ctx, id, worker.pause))
  Ok(OpResult(
    status: 200,
    body: json.object([#("loop", model.loop_to_json(saved))]),
  ))
}

fn run_loop_resume(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use id <- result.try(req_string_bounded(args, "id", 96))
  use _ <- result.try(authorize_loop(ctx, id))
  use saved <- result.try(run_on_worker(ctx, id, worker.resume))
  Ok(OpResult(
    status: 200,
    body: json.object([#("loop", model.loop_to_json(saved))]),
  ))
}

fn run_loop_advance(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use id <- result.try(req_string_bounded(args, "id", 96))
  use _ <- result.try(authorize_loop(ctx, id))
  use outcome <- result.try(run_on_worker(ctx, id, worker.advance))
  Ok(OpResult(
    status: 200,
    body: json.object([
      #("loop", model.loop_to_json(outcome.loop)),
      #("action", json.string(outcome.action)),
      #(
        "suggestion",
        json.nullable(outcome.suggestion, model.suggestion_to_json),
      ),
      #("solution", json.nullable(outcome.solution, model.solution_to_json)),
      #("run", json.nullable(outcome.run, model.build_run_to_json)),
      #(
        "reflection",
        json.nullable(outcome.reflection, model.reflection_to_json),
      ),
    ]),
  ))
}

fn run_loop_rebind_chat(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use _ <- result.try(require_not_scoped_mcp(ctx))
  use id <- result.try(req_string_bounded(args, "id", 96))
  use _ <- result.try(authorize_loop(ctx, id))
  use saved <- result.try(run_on_worker(ctx, id, worker.rebind_chat))
  Ok(OpResult(
    status: 200,
    body: json.object([#("loop", model.loop_to_json(saved))]),
  ))
}

fn run_signal_ingest(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use loop_id <- result.try(req_string_bounded(args, "id", 96))
  use _ <- result.try(authorize_loop(ctx, loop_id))
  use source_opt <- result.try(opt_raw_string(args, "source"))
  let raw_source = option.unwrap(source_opt, "agent")
  let source = string.trim(raw_source)
  use _ <- result.try(case source == "" || has_control_chars(raw_source) {
    True ->
      Error(InvalidArgument(
        "signal source must be a non-empty printable identifier",
      ))
    False -> check_string_length(source, "source", signal_source_max_length)
  })
  use summary <- result.try(req_string_bounded(
    args,
    "summary",
    narrative_max_length,
  ))
  use metric_value <- result.try(opt_int(args, "metric_value"))
  use metrics <- result.try(opt_int_dict(args, "metrics"))
  use severity_opt <- result.try(opt_string(args, "severity"))
  let severity = severity_opt |> option.unwrap("info") |> string.lowercase
  use _ <- result.try(case severity {
    "info" | "warn" | "critical" -> Ok(Nil)
    other ->
      Error(InvalidArgument(
        "invalid severity '" <> other <> "'; expected info|warn|critical",
      ))
  })
  use #(saved_signal, updated_loop) <- result.try(
    run_on_worker(ctx, loop_id, worker.ingest_signal(
      _,
      source,
      summary,
      metric_value,
      metrics,
      severity,
    )),
  )
  Ok(OpResult(
    status: 201,
    body: json.object([
      #("signal", model.signal_to_json(saved_signal)),
      #("loop", model.loop_to_json(updated_loop)),
    ]),
  ))
}

fn run_signal_list(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use loop_id <- result.try(req_string_bounded(args, "id", 96))
  use _ <- result.try(authorize_loop(ctx, loop_id))
  use signals <- result.try(
    store.list_signals(ctx.store, loop_id) |> result.map_error(map_store_error),
  )
  let capped = signals |> list.reverse |> list.take(2000) |> list.reverse
  Ok(OpResult(
    status: 200,
    body: json.object([#("signals", json.array(capped, model.signal_to_json))]),
  ))
}

fn run_suggestion_list(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use loop_id <- result.try(req_string_bounded(args, "id", 96))
  use _ <- result.try(authorize_loop(ctx, loop_id))
  use items <- result.try(
    store.list_suggestions(ctx.store, loop_id)
    |> result.map_error(map_store_error),
  )
  Ok(OpResult(
    status: 200,
    body: json.object([
      #("suggestions", json.array(items, model.suggestion_to_json)),
    ]),
  ))
}

fn run_suggestion_create(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use loop_id <- result.try(req_string_bounded(args, "id", 96))
  use _ <- result.try(authorize_loop(ctx, loop_id))
  use title <- result.try(req_string_bounded(args, "title", title_max_length))
  use rationale <- result.try(req_string_bounded(
    args,
    "rationale",
    narrative_max_length,
  ))
  use expected_impact <- result.try(req_string_bounded(
    args,
    "expected_impact",
    narrative_max_length,
  ))
  use confidence_opt <- result.try(opt_int(args, "confidence_pct"))
  let confidence_pct = confidence_opt |> option.unwrap(80)
  use signal_ids <- result.try(opt_string_list(args, "signal_ids"))
  use #(loop, sug) <- result.try(
    run_on_worker(ctx, loop_id, worker.create_suggestion(
      _,
      title,
      rationale,
      expected_impact,
      confidence_pct,
      signal_ids,
    )),
  )
  Ok(OpResult(
    status: 201,
    body: json.object([
      #("loop", model.loop_to_json(loop)),
      #("suggestion", model.suggestion_to_json(sug)),
    ]),
  ))
}

fn run_suggestion_select(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use loop_id <- result.try(req_string_bounded(args, "id", 96))
  use _ <- result.try(authorize_loop(ctx, loop_id))
  use suggestion_id <- result.try(req_string_bounded(args, "suggestion_id", 96))
  use #(loop, sug) <- result.try(
    run_on_worker(ctx, loop_id, worker.select_suggestion(_, suggestion_id)),
  )
  Ok(OpResult(
    status: 200,
    body: json.object([
      #("loop", model.loop_to_json(loop)),
      #("suggestion", model.suggestion_to_json(sug)),
    ]),
  ))
}

fn run_solution_create(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use loop_id <- result.try(req_string_bounded(args, "id", 96))
  use _ <- result.try(authorize_loop(ctx, loop_id))
  use suggestion_id <- result.try(opt_string(args, "suggestion_id"))
  use title <- result.try(req_string_bounded(args, "title", title_max_length))
  use summary <- result.try(req_string_bounded(
    args,
    "summary",
    narrative_max_length,
  ))
  use tradeoffs_opt <- result.try(opt_string_bounded(
    args,
    "tradeoffs",
    narrative_max_length,
  ))
  let tradeoffs = tradeoffs_opt |> option.unwrap("")
  use files_scope <- result.try(opt_string_list(args, "files_scope"))
  use verification_plan <- result.try(req_string_bounded(
    args,
    "verification_plan",
    narrative_max_length,
  ))
  use #(loop, sol) <- result.try(
    run_on_worker(ctx, loop_id, worker.create_solution(
      _,
      suggestion_id,
      title,
      summary,
      tradeoffs,
      files_scope,
      verification_plan,
    )),
  )
  Ok(OpResult(
    status: 201,
    body: json.object([
      #("loop", model.loop_to_json(loop)),
      #("solution", model.solution_to_json(sol)),
    ]),
  ))
}

fn run_solution_list(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use loop_id <- result.try(req_string_bounded(args, "id", 96))
  use _ <- result.try(authorize_loop(ctx, loop_id))
  use items <- result.try(
    store.list_solutions(ctx.store, loop_id)
    |> result.map_error(map_store_error),
  )
  Ok(OpResult(
    status: 200,
    body: json.object([
      #("solutions", json.array(items, model.solution_to_json)),
    ]),
  ))
}

fn run_solution_approve(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use loop_id <- result.try(req_string_bounded(args, "id", 96))
  use _ <- result.try(authorize_loop(ctx, loop_id))
  use solution_id <- result.try(req_string_bounded(args, "solution_id", 96))
  use #(loop, run) <- result.try(
    run_on_worker(ctx, loop_id, worker.approve_solution(_, solution_id)),
  )
  Ok(OpResult(
    status: 202,
    body: json.object([
      #("loop", model.loop_to_json(loop)),
      #("run", model.build_run_to_json(run)),
    ]),
  ))
}

fn run_run_list(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use loop_id <- result.try(req_string_bounded(args, "id", 96))
  use _ <- result.try(authorize_loop(ctx, loop_id))
  use items <- result.try(
    store.list_runs(ctx.store, loop_id) |> result.map_error(map_store_error),
  )
  Ok(OpResult(
    status: 200,
    body: json.object([#("runs", json.array(items, model.build_run_to_json))]),
  ))
}

fn run_report_pr(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use loop_id <- result.try(req_string_bounded(args, "id", 96))
  use _ <- result.try(authorize_loop(ctx, loop_id))
  use run_id <- result.try(req_string_bounded(args, "run_id", 96))
  use pr_url <- result.try(req_string_bounded(args, "pr_url", pr_url_max_length))
  use pr_number <- result.try(opt_int(args, "pr_number"))
  use head_sha <- result.try(opt_string(args, "head_sha"))
  use test_summary_opt <- result.try(opt_string_bounded(
    args,
    "test_summary",
    narrative_max_length,
  ))
  let test_summary = test_summary_opt |> option.unwrap("")
  use log_excerpt_opt <- result.try(opt_string_bounded(
    args,
    "log_excerpt",
    narrative_max_length,
  ))
  let log_excerpt = log_excerpt_opt |> option.unwrap("")
  use #(loop, run) <- result.try(
    run_on_worker(ctx, loop_id, worker.report_pr(
      _,
      run_id,
      pr_url,
      pr_number,
      head_sha,
      test_summary,
      log_excerpt,
    )),
  )
  Ok(OpResult(
    status: 200,
    body: json.object([
      #("loop", model.loop_to_json(loop)),
      #("run", model.build_run_to_json(run)),
    ]),
  ))
}

fn run_record_merge(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use loop_id <- result.try(req_string_bounded(args, "id", 96))
  use loop <- result.try(authorize_loop(ctx, loop_id))
  use _ <- result.try(case ctx.actor, loop.merge_policy {
    ScopedMcp(_, _), ManualReview ->
      Error(Forbidden(
        "Manual merge policy requires a workspace member to merge this pull request.",
      ))
    _, _ -> Ok(Nil)
  })
  use run_id <- result.try(req_string_bounded(args, "run_id", 96))
  use commit_sha <- result.try(opt_string(args, "commit_sha"))
  use loop <- result.try(
    run_on_worker(ctx, loop_id, worker.record_merge(_, run_id, commit_sha)),
  )
  Ok(OpResult(
    status: 200,
    body: json.object([#("loop", model.loop_to_json(loop))]),
  ))
}

fn run_reflection_list(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use loop_id <- result.try(req_string_bounded(args, "id", 96))
  use _ <- result.try(authorize_loop(ctx, loop_id))
  use items <- result.try(
    store.list_reflections(ctx.store, loop_id)
    |> result.map_error(map_store_error),
  )
  Ok(OpResult(
    status: 200,
    body: json.object([
      #("reflections", json.array(items, model.reflection_to_json)),
    ]),
  ))
}

fn run_reflection_create(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use loop_id <- result.try(req_string_bounded(args, "id", 96))
  use _ <- result.try(authorize_loop(ctx, loop_id))
  use learning <- result.try(req_string_bounded(
    args,
    "learning",
    narrative_max_length,
  ))
  use next_action <- result.try(req_string_bounded(
    args,
    "next_action",
    narrative_max_length,
  ))
  use metric_after <- result.try(opt_int(args, "metric_after"))
  use metrics_after <- result.try(opt_int_dict(args, "metrics_after"))
  use #(loop, reflection) <- result.try(
    run_on_worker(ctx, loop_id, worker.create_reflection(
      _,
      learning,
      next_action,
      metric_after,
      metrics_after,
    )),
  )
  Ok(OpResult(
    status: 201,
    body: json.object([
      #("loop", model.loop_to_json(loop)),
      #("reflection", model.reflection_to_json(reflection)),
    ]),
  ))
}

// --- OpenAPI 3.1 mechanical projection ---------------------------------------

pub fn openapi_json(version: String) -> Json {
  let ops = all()
  let grouped = group_by_path(ops)
  let paths =
    list.map(grouped, fn(entry) {
      let #(path, path_ops) = entry
      let methods =
        list.map(path_ops, fn(op) { #(method_lower(op.method), op_openapi(op)) })
      #(path, json.object(methods))
    })
  json.object([
    #("openapi", json.string("3.1.0")),

    #(
      "info",
      json.object([
        #("title", json.string("Open Loop API")),
        #("version", json.string(version)),
      ]),
    ),
    #("paths", json.object(paths)),
  ])
}

fn group_by_path(ops: List(Op)) -> List(#(String, List(Op))) {
  list.fold(ops, [], fn(acc, op) {
    case list.key_find(acc, op.path) {
      Ok(existing) -> list.key_set(acc, op.path, list.append(existing, [op]))
      Error(_) -> list.append(acc, [#(op.path, [op])])
    }
  })
}

fn op_openapi(op: Op) -> Json {
  let path_and_query =
    list.filter(op.params, fn(p) { p.location != Body })
    |> list.map(fn(p) {
      json.object([
        #("name", json.string(p.name)),
        #(
          "in",
          json.string(case p.location {
            Path -> "path"
            Query -> "query"
            Body -> "body"
          }),
        ),
        #("required", json.bool(p.required)),
        #("description", json.string(p.description)),
        #("schema", param_type_schema(p.schema)),
      ])
    })
  let body_params = list.filter(op.params, fn(p) { p.location == Body })
  let unavailable =
    Unavailable(
      "The request expired before dispatch or a required service is temporarily unavailable.",
    )
  let failures = case op.execution {
    ReadOnly -> [worker_failure_response(unavailable)]
    _ ->
      list.map(
        [
          unavailable,
          OutcomeUnknown(
            "The operation may have committed. Check its result before retrying.",
          ),
        ],
        worker_failure_response,
      )
  }
  let base = [
    #("operationId", json.string(op.id)),
    #("x-request-timeout-ms", json.int(op.timeout_ms)),
    #("x-read-only", json.bool(op.execution == ReadOnly)),
    #("x-loop-worker", json.bool(op.execution == LoopWrite)),
    #("summary", json.string(op.summary)),
    #("parameters", json.array(path_and_query, fn(x) { x })),
    #(
      "responses",
      json.object([
        #(
          int.to_string(op.success_status),
          json.object([#("description", json.string("OK"))]),
        ),
        ..failures
      ]),
    ),
  ]
  case body_params {
    [] -> json.object(base)
    _ ->
      json.object(
        list.append(base, [
          #(
            "requestBody",
            json.object([
              #("required", json.bool(True)),
              #(
                "content",
                json.object([
                  #(
                    "application/json",
                    json.object([#("schema", params_object_schema(body_params))]),
                  ),
                ]),
              ),
            ]),
          ),
        ]),
      )
  }
}

// --- MCP Streamable HTTP JSON-RPC 2.0 mechanical projection ------------------

fn is_op_allowed_for_actor(op: Op, actor: Principal) -> Bool {
  case actor {
    ScopedMcp(_, _) ->
      case op.id {
        "workspace.create"
        | "workspace.rename"
        | "workspace.delete"
        | "workspace.member_remove"
        | "workspace.invite_create"
        | "workspace.invite_preview"
        | "workspace.invite_accept"
        | "workspace.invite_revoke"
        | "workspace.token_create"
        | "workspace.token_revoke"
        | "workspace.github_disconnect"
        | "loop.rebind_chat"
        | "loop.recommend_metrics" -> False
        _ -> True
      }
    _ -> True
  }
}

pub fn mcp_tools_json() -> Json {
  mcp_tools_json_for(LocalAdmin)
}

pub fn mcp_tools_json_for(actor: Principal) -> Json {
  visible_ops(actor)
  |> list.map(mcp_tool)
  |> json.array(fn(tool) {
    json.object([
      #("name", json.string(tool.name)),
      #("description", json.string(tool.description)),
      #("inputSchema", tool.input_schema),
    ])
  })
}

fn visible_ops(actor: Principal) -> List(Op) {
  list.filter(all(), is_op_allowed_for_actor(_, actor))
}

fn mcp_tool(op: Op) -> mcp.Tool {
  mcp.Tool(op.mcp_name, None, op.summary, params_object_schema(op.params))
}

pub fn handle_mcp_request(ctx: Context, body: String) -> McpReply {
  handle_mcp_request_at(ctx, body, broker.monotonic_ms())
}

pub fn handle_mcp_request_at(
  ctx: Context,
  body: String,
  started_at: Int,
) -> McpReply {
  // Only single requests with an id may execute operations. Preserve the
  // existing HTTP errors, notification policy and fixed initialize version.
  let req_decoder = {
    use id <- decode.optional_field("id", None, decode.optional(decode.dynamic))
    use method <- decode.field("method", decode.string)
    use params <- decode.optional_field(
      "params",
      dict.new(),
      decode.dict(decode.string, decode.dynamic),
    )
    decode.success(#(id, method, params))
  }
  case json.parse(body, req_decoder) {
    Error(_) ->
      McpJson(
        400,
        rpc_error(
          None,
          mcp.parse_error_code,
          "Parse error: invalid JSON-RPC request",
        ),
      )
    Ok(#(None, _method, _)) -> McpAccepted
    Ok(#(Some(id_val), "initialize", _)) ->
      McpJson(
        200,
        rpc_ok(
          Some(id_val),
          json.object([
            #("protocolVersion", json.string("2025-03-26")),
            #("capabilities", json.object([#("tools", json.object([]))])),
            #(
              "serverInfo",
              json.object([
                #("name", json.string("open-loop")),
                #("version", json.string(ctx.version)),
              ]),
            ),
          ]),
        ),
      )
    Ok(#(Some(id), "ping", _)) ->
      dispatch_mcp(ctx, id, "ping", json.object([]), [], started_at)
    Ok(#(Some(id), "tools/list", _)) ->
      dispatch_mcp(
        ctx,
        id,
        "tools/list",
        json.object([]),
        visible_ops(ctx.actor),
        started_at,
      )
    Ok(#(Some(id), "tools/call", params)) -> {
      let name =
        dict.get(params, "name")
        |> result.try(fn(v) {
          decode.run(v, decode.string) |> result.replace_error(Nil)
        })
      case name {
        Error(_) ->
          McpJson(
            200,
            rpc_error(
              Some(id),
              mcp.invalid_params_code,
              "tools/call requires string parameter 'name'",
            ),
          )
        Ok(name) ->
          case list.find(all(), fn(op) { op.mcp_name == name }) {
            Error(_) ->
              McpJson(
                200,
                rpc_error(
                  Some(id),
                  mcp.method_not_found_code,
                  "Unknown MCP tool: " <> name,
                ),
              )
            Ok(op) -> {
              let args =
                dict.get(params, "arguments")
                |> result.try(fn(v) {
                  decode.run(v, decode.dict(decode.string, decode.dynamic))
                  |> result.replace_error(Nil)
                })
                |> result.unwrap(dict.new())
              let params =
                json.object([
                  #("name", json.string(name)),
                  #(
                    "arguments",
                    json.dict(args, fn(k) { k }, broker.json_value),
                  ),
                ])
              dispatch_mcp(ctx, id, "tools/call", params, [op], started_at)
            }
          }
      }
    }
    Ok(#(Some(id), other, _)) ->
      McpJson(
        200,
        rpc_error(
          Some(id),
          mcp.method_not_found_code,
          "Method not found: " <> other,
        ),
      )
  }
}

fn dispatch_mcp(
  ctx: Context,
  id: Dynamic,
  method: String,
  params: Json,
  operations: List(Op),
  started_at: Int,
) -> McpReply {
  let body =
    json.object([
      #("jsonrpc", json.string("2.0")),
      #("id", rpc_id_json(Some(id))),
      #("method", json.string(method)),
      #("params", params),
    ])
    |> json.to_string
  let info = mcp.ServerInfo("open-loop", ctx.version, None)
  let response =
    mcp.handle_json(body, info, list.map(operations, mcp_tool), fn(name, args) {
      let assert Ok(op) = list.find(operations, fn(op) { op.mcp_name == name })
      case execute(begin_at(ctx, started_at + op.timeout_ms), op, args) {
        Ok(res) -> Ok(mcp.text_result(json.to_string(res.body)))
        Error(err) -> {
          let #(status, code, msg) = failure_info(err)
          Ok(
            mcp.error_result(
              json.to_string(
                json.object([
                  #("code", json.string(code)),
                  #("message", json.string(msg)),
                  #("status", json.int(status)),
                ]),
              ),
            ),
          )
        }
      }
    })
  case response {
    mcp.Accepted -> McpAccepted
    mcp.JsonReply(json) -> McpJson(200, encoded_reply(json))
    mcp.BadRequest(json) -> McpJson(400, encoded_reply(json))
  }
}

// gleam_json represents Json as iodata on Erlang. Only accept pre-encoded
// replies produced by mcp_protocol, never untrusted request bytes.
@external(erlang, "erlang", "iolist_to_binary")
fn encoded_reply(json: String) -> Json

fn rpc_id_json(id: Option(Dynamic)) -> Json {
  case id {
    None -> json.null()
    Some(d) ->
      case decode.run(d, decode.int) {
        Ok(i) -> json.int(i)
        Error(_) ->
          case decode.run(d, decode.string) {
            Ok(s) -> json.string(s)
            Error(_) -> json.null()
          }
      }
  }
}

fn rpc_ok(id: Option(Dynamic), result_json: Json) -> Json {
  json.object([
    #("jsonrpc", json.string("2.0")),
    #("id", rpc_id_json(id)),
    #("result", result_json),
  ])
}

fn rpc_error(id: Option(Dynamic), code: Int, message: String) -> Json {
  json.object([
    #("jsonrpc", json.string("2.0")),
    #("id", rpc_id_json(id)),
    #(
      "error",
      json.object([
        #("code", json.int(code)),
        #("message", json.string(message)),
      ]),
    ),
  ])
}

// --- Route matching & argument helpers ---------------------------------------

pub fn match_route(
  method: Method,
  segments: List(String),
) -> Option(#(Op, Dict(String, String))) {
  list.find_map(all(), fn(op) {
    case op.method == method {
      False -> Error(Nil)
      True -> {
        let pattern =
          op.path
          |> string.split("/")
          |> list.filter(fn(s) { s != "" })
        match_segments(pattern, segments, dict.new())
        |> result.map(fn(params) { #(op, params) })
      }
    }
  })
  |> option.from_result
}

fn match_segments(
  pattern: List(String),
  actual: List(String),
  acc: Dict(String, String),
) -> Result(Dict(String, String), Nil) {
  case pattern, actual {
    [], [] -> Ok(acc)
    [p, ..pt], [a, ..at] ->
      case string.starts_with(p, "{") && string.ends_with(p, "}") {
        True -> {
          let key =
            p
            |> string.drop_start(1)
            |> string.drop_end(1)
          match_segments(pt, at, dict.insert(acc, key, a))
        }
        False ->
          case p == a {
            True -> match_segments(pt, at, acc)
            False -> Error(Nil)
          }
      }
    _, _ -> Error(Nil)
  }
}

pub fn failure_info(f: Failure) -> #(Int, String, String) {
  case f {
    InvalidArgument(m) -> #(400, "invalid_argument", m)
    Forbidden(m) -> #(403, "forbidden", m)
    NotFound(m) -> #(404, "not_found", m)
    Conflict(m) -> #(409, "conflict", m)
    InternalError(m) -> #(500, "internal_error", m)
    Unavailable(m) -> #(503, "unavailable", m)
    OutcomeUnknown(m) -> #(504, "outcome_unknown", m)
  }
}

pub fn retry_after(failure: Failure) -> Option(Int) {
  case failure {
    Unavailable(_) -> Some(1)
    _ -> None
  }
}

fn worker_failure_response(failure: Failure) -> #(String, Json) {
  let #(status, code, description) = failure_info(failure)
  let headers = case retry_after(failure) {
    Some(_) -> [
      #(
        "headers",
        json.object([
          #(
            "Retry-After",
            json.object([
              #("description", json.string("Seconds to wait before retrying")),
              #("schema", json.object([#("type", json.string("integer"))])),
            ]),
          ),
        ]),
      ),
    ]
    None -> []
  }
  #(
    int.to_string(status),
    json.object([
      #("description", json.string(description)),
      #(
        "content",
        json.object([
          #(
            "application/json",
            json.object([
              #(
                "schema",
                json.object([
                  #("type", json.string("object")),
                  #("required", json.array(["code", "message"], json.string)),
                  #(
                    "properties",
                    json.object([
                      #("code", json.object([#("const", json.string(code))])),
                      #(
                        "message",
                        json.object([#("type", json.string("string"))]),
                      ),
                    ]),
                  ),
                ]),
              ),
            ]),
          ),
        ]),
      ),
      ..headers
    ]),
  )
}

fn map_ws_error(e: WorkspaceError) -> Failure {
  case e {
    WsNotFound(m) -> NotFound(m)
    WsForbidden(m) -> Forbidden(m)
    WsInvalid(m) -> InvalidArgument(m)
    WsConflict(m) -> Conflict(m)
    WsIoError(m) -> Unavailable(m)
  }
}

fn map_store_error(e: store.StoreError) -> Failure {
  case e {
    store.NotFound -> NotFound("Resource not found")
    store.InvalidId(_) -> InvalidArgument("Invalid resource identifier")
    store.Conflict(msg) -> Conflict(msg)
    store.IoError(msg) -> {
      logging.log(logging.Warning, "storage io error: " <> msg)
      Unavailable("storage is temporarily unavailable; retry the request")
    }
    store.DecodeError(msg) -> {
      logging.log(logging.Warning, "storage decode error: " <> msg)
      InternalError("Unable to read stored record; please contact support")
    }
  }
}

fn run_on_worker(
  ctx: Context,
  loop_id: String,
  run: fn(worker.Worker) -> Result(a, WorkerError),
) -> Result(a, Failure) {
  registry.with_worker(ctx.registry, loop_id, run)
  |> result.map_error(map_worker_error)
}

fn map_worker_error(e: WorkerError) -> Failure {
  case e {
    worker.WorkerBusy ->
      Unavailable("loop is busy or changing owners; retry the request")
    worker.WorkerUnavailable(message) -> Unavailable(message)
    worker.WorkerOutcomeUnknown(message) -> OutcomeUnknown(message)
    WorkerNotFound(m) -> NotFound(m)
    WorkerInvalid(m) -> InvalidArgument(m)
    WorkerConflict(m) -> Conflict(m)
    WorkerInternal(m) -> InternalError(m)
  }
}

fn req_string_bounded(
  args: Dict(String, Dynamic),
  key: String,
  max_len: Int,
) -> Result(String, Failure) {
  use value <- result.try(opt_raw_string(args, key))
  case option.map(value, string.trim) {
    None -> Error(InvalidArgument("missing required field: " <> key))
    Some("") -> Error(InvalidArgument("field must not be empty: " <> key))
    Some(trimmed) -> {
      use _ <- result.try(check_string_length(trimmed, key, max_len))
      Ok(trimmed)
    }
  }
}

fn check_string_length(
  value: String,
  key: String,
  max_len: Int,
) -> Result(Nil, Failure) {
  let len = list.length(string.to_utf_codepoints(value))
  case len > max_len {
    True ->
      Error(InvalidArgument(
        "field exceeds max length (actual "
        <> int.to_string(len)
        <> ", max "
        <> int.to_string(max_len)
        <> "): "
        <> key,
      ))
    False -> Ok(Nil)
  }
}

fn opt_string_bounded(
  args: Dict(String, Dynamic),
  key: String,
  max_len: Int,
) -> Result(Option(String), Failure) {
  use value <- result.try(opt_string(args, key))
  case value {
    None -> Ok(None)
    Some(s) -> {
      use _ <- result.try(check_string_length(s, key, max_len))
      Ok(value)
    }
  }
}

fn opt_string(
  args: Dict(String, Dynamic),
  key: String,
) -> Result(Option(String), Failure) {
  use value <- result.try(opt_raw_string(args, key))
  case option.map(value, string.trim) {
    Some("") -> Ok(None)
    other -> Ok(other)
  }
}

fn opt_raw_string(
  args: Dict(String, Dynamic),
  key: String,
) -> Result(Option(String), Failure) {
  case dict.get(args, key) {
    Error(_) -> Ok(None)
    Ok(d) ->
      decode.run(d, decode.string)
      |> result.map(Some)
      |> result.replace_error(InvalidArgument("field must be a string: " <> key))
  }
}

fn has_control_chars(s: String) -> Bool {
  list.any(string.to_utf_codepoints(s), fn(cp) {
    let n = string.utf_codepoint_to_int(cp)
    n < 32 || { n >= 127 && n <= 159 } || n == 0x2028 || n == 0x2029
  })
}

fn req_int(args: Dict(String, Dynamic), key: String) -> Result(Int, Failure) {
  case dict.get(args, key) {
    Error(_) -> Error(InvalidArgument("missing required integer: " <> key))
    Ok(d) ->
      decode.run(d, decode.int)
      |> result.replace_error(InvalidArgument(
        "field must be an integer: " <> key,
      ))
  }
}

fn opt_int(
  args: Dict(String, Dynamic),
  key: String,
) -> Result(Option(Int), Failure) {
  case dict.get(args, key) {
    Error(_) -> Ok(None)
    Ok(d) ->
      decode.run(d, decode.int)
      |> result.map(Some)
      |> result.replace_error(InvalidArgument(
        "field must be an integer: " <> key,
      ))
  }
}

fn opt_int_dict(
  args: Dict(String, Dynamic),
  key: String,
) -> Result(Dict(String, Int), Failure) {
  case dict.get(args, key) {
    Error(_) -> Ok(dict.new())
    Ok(d) ->
      decode.run(d, decode.dict(decode.string, decode.int))
      |> result.replace_error(InvalidArgument(
        "field must be a map of string to integer: " <> key,
      ))
  }
}

fn opt_string_list(
  args: Dict(String, Dynamic),
  key: String,
) -> Result(List(String), Failure) {
  case dict.get(args, key) {
    Error(_) -> Ok([])
    Ok(d) ->
      decode.run(d, decode.list(decode.string))
      |> result.replace_error(InvalidArgument(
        "field must be a list of strings: " <> key,
      ))
  }
}

fn parse_metrics_array(
  args: Dict(String, Dynamic),
  template: model.LoopTemplate,
) -> Result(List(model.LoopMetric), Failure) {
  use raw_dyn <- result.try(
    dict.get(args, "metrics")
    |> result.replace_error(InvalidArgument("missing required field: metrics")),
  )
  let item_decoder = {
    use name <- decode.field("name", decode.string)
    use unit <- decode.optional_field("unit", "", decode.string)
    use baseline_value <- decode.field("baseline_value", decode.int)
    use target_value <- decode.field("target_value", decode.int)
    use direction_raw <- decode.optional_field("direction", "", decode.string)
    use role_raw <- decode.optional_field("role", "goal", decode.string)
    decode.success(#(
      name,
      unit,
      baseline_value,
      target_value,
      direction_raw,
      role_raw,
    ))
  }
  use raw_items <- result.try(
    decode.run(raw_dyn, decode.list(item_decoder))
    |> result.replace_error(InvalidArgument(
      "metrics must be an array of objects with {name, baseline_value, target_value, unit?, direction?, role?}",
    )),
  )
  use parsed <- result.try(
    list.try_map(raw_items, fn(item) {
      let #(name, unit, baseline_value, target_value, dir_raw, role_raw) = item
      use role <- result.try(
        model.metric_role_from_string(role_raw)
        |> result.map_error(InvalidArgument),
      )
      use direction <- result.try(case string.trim(dir_raw), role {
        "", model.Guardrail ->
          Error(InvalidArgument(
            "guardrail metric '"
            <> string.trim(name)
            <> "' requires explicit direction ('lower' or 'higher')",
          ))
        "", model.Goal ->
          Ok(model.infer_direction(baseline_value, target_value, template))
        raw, _ ->
          model.metric_direction_from_string(raw)
          |> result.map_error(InvalidArgument)
      })
      Ok(model.LoopMetric(
        name:,
        unit:,
        baseline_value:,
        target_value:,
        current_value: baseline_value,
        direction:,
        role:,
      ))
    }),
  )
  model.validate_metrics(parsed) |> result.map_error(InvalidArgument)
}

fn parse_create_metrics(
  args: Dict(String, Dynamic),
  template: model.LoopTemplate,
) -> Result(List(model.LoopMetric), Failure) {
  let has_metrics = dict.has_key(args, "metrics")
  let has_shorthand =
    dict.has_key(args, "metric_name")
    || dict.has_key(args, "metric_unit")
    || dict.has_key(args, "metric_direction")
    || dict.has_key(args, "baseline_value")
    || dict.has_key(args, "target_value")
  case has_metrics, has_shorthand {
    True, True ->
      Error(InvalidArgument(
        "provide either 'metrics' array or single-metric shorthand (metric_name/baseline_value/target_value), not both",
      ))
    True, False -> parse_metrics_array(args, template)
    False, _ -> {
      use metric_name <- result.try(req_string_bounded(
        args,
        "metric_name",
        model.max_metric_name_length,
      ))
      use metric_unit_opt <- result.try(opt_string(args, "metric_unit"))
      let metric_unit = metric_unit_opt |> option.unwrap("")
      use target_value <- result.try(req_int(args, "target_value"))
      use baseline_value <- result.try(req_int(args, "baseline_value"))
      use dir_opt <- result.try(opt_string(args, "metric_direction"))
      use direction <- result.try(case dir_opt {
        None ->
          Ok(model.infer_direction(baseline_value, target_value, template))
        Some(raw) ->
          model.metric_direction_from_string(raw)
          |> result.map_error(InvalidArgument)
      })
      model.validate_metrics([
        model.LoopMetric(
          name: metric_name,
          unit: metric_unit,
          baseline_value:,
          target_value:,
          current_value: baseline_value,
          direction:,
          role: model.Goal,
        ),
      ])
      |> result.map_error(InvalidArgument)
    }
  }
}

fn metric_item_schema() -> Json {
  json.object([
    #("type", json.string("object")),
    #(
      "properties",
      json.object([
        #("name", param_type_schema(StrMax(model.max_metric_name_length))),
        #("unit", param_type_schema(StrMax(model.max_metric_unit_length))),
        #("baseline_value", json.object([#("type", json.string("integer"))])),
        #("target_value", json.object([#("type", json.string("integer"))])),
        #(
          "direction",
          json.object([
            #("type", json.string("string")),
            #("enum", json.array(["lower", "higher"], json.string)),
          ]),
        ),
        #(
          "role",
          json.object([
            #("type", json.string("string")),
            #("enum", json.array(["goal", "guardrail"], json.string)),
          ]),
        ),
      ]),
    ),
    #(
      "required",
      json.array(["name", "baseline_value", "target_value"], json.string),
    ),
  ])
}

fn param_type_schema(t: ParamType) -> Json {
  json.object(param_type_fields(t))
}

fn param_type_fields(t: ParamType) -> List(#(String, Json)) {
  case t {
    Str -> [#("type", json.string("string"))]
    StrMax(max_len) -> [
      #("type", json.string("string")),
      #("maxLength", json.int(max_len)),
    ]
    EnumStr(values) -> [
      #("type", json.string("string")),
      #("enum", json.array(values, json.string)),
    ]
    IntType -> [#("type", json.string("integer"))]
    BoolType -> [#("type", json.string("boolean"))]
    ObjType -> [
      #("type", json.string("object")),
      #("additionalProperties", param_type_schema(IntType)),
    ]
    StrListType -> [
      #("type", json.string("array")),
      #("items", param_type_schema(Str)),
    ]
    MetricsListType -> [
      #("type", json.string("array")),
      #("minItems", json.int(1)),
      #("maxItems", json.int(model.max_metric_dimensions)),
      #("items", metric_item_schema()),
    ]
  }
}

fn params_object_schema(params: List(Param)) -> Json {
  let props =
    list.map(params, fn(p) {
      #(
        p.name,
        json.object([
          #("description", json.string(p.description)),
          ..param_type_fields(p.schema)
        ]),
      )
    })
  let required =
    list.filter(params, fn(p) { p.required }) |> list.map(fn(p) { p.name })
  json.object([
    #("type", json.string("object")),
    #("properties", json.object(props)),
    #("required", json.array(required, json.string)),
  ])
}

fn method_lower(m: Method) -> String {
  case m {
    Get -> "get"
    Post -> "post"
    _ -> string.lowercase(http.method_to_string(m))
  }
}

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String
