//// Single Source of Truth for every user-facing capability (AGENTS.md §1.3).
////
//// REST (/api/v1/*), OpenAPI 3.1 (/openapi.json), and MCP (/mcp JSON-RPC 2.0)
//// are all mechanically projected from `all()`.

import gleam/dict.{type Dict}
import gleam/dynamic.{type Dynamic}
import gleam/dynamic/decode
import gleam/http.{type Method, Get, Post}
import gleam/int
import gleam/json.{type Json}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import open_loop/events.{type Hub, Event}
import open_loop/model.{Loop, Observing, PauseRequested, ResumeRequested, Signal}
import open_loop/store.{type Store}

pub type Context {
  Context(store: Store, hub: Hub, version: String, auth_token: Option(String))
}

pub type ParamType {
  Str
  IntType
  BoolType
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
  NotFound(String)
  Conflict(String)
  InternalError(String)
}

pub type OpResult {
  OpResult(status: Int, body: Json)
}

pub type Op {
  Op(
    id: String,
    mcp_name: String,
    method: Method,
    path: String,
    success_status: Int,
    summary: String,
    params: List(Param),
    run: fn(Context, Dict(String, Dynamic)) -> Result(OpResult, Failure),
  )
}

pub type McpReply {
  McpJson(status: Int, body: Json)
  McpAccepted
}

pub fn all() -> List(Op) {
  [
    Op(
      id: "health.get",
      mcp_name: "health_get",
      method: Get,
      path: "/api/v1/health",
      success_status: 200,
      summary: "Return server status, version, and sandbox driver defaults",
      params: [],
      run: run_health,
    ),
    Op(
      id: "template.list",
      mcp_name: "template_list",
      method: Get,
      path: "/api/v1/templates",
      success_status: 200,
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
      summary: "List all configured optimization loops",
      params: [],
      run: run_loop_list,
    ),
    Op(
      id: "loop.create",
      mcp_name: "loop_create",
      method: Post,
      path: "/api/v1/loops",
      success_status: 201,
      summary: "Create a new continuous optimization loop",
      params: [
        Param("name", Body, Str, True, "Human-readable loop name"),
        Param("repo", Body, Str, True, "Target repository (owner/name)"),
        Param(
          "template",
          Body,
          Str,
          False,
          "Built-in template: latency, security, accessibility, reliability, or custom",
        ),
        Param("metric_name", Body, Str, True, "Primary metric identifier"),
        Param("target_value", Body, IntType, True, "Goal metric target value"),
        Param(
          "baseline_value",
          Body,
          IntType,
          True,
          "Initial baseline metric value",
        ),
        Param(
          "max_cycles",
          Body,
          IntType,
          False,
          "Maximum autonomous cycles (default 10)",
        ),
        Param(
          "l4es_target",
          Body,
          Str,
          False,
          "Optional L4ES front-door target template ({name}.workspace@host)",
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
      summary: "Fetch a single loop and its recent signals (up to 50)",
      params: [Param("id", Path, Str, True, "Loop identifier")],
      run: run_loop_get,
    ),
    Op(
      id: "loop.pause",
      mcp_name: "loop_pause",
      method: Post,
      path: "/api/v1/loops/{id}/pause",
      success_status: 200,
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
      summary: "Resume a paused optimization loop back to its prior stage",
      params: [Param("id", Path, Str, True, "Loop identifier")],
      run: run_loop_resume,
    ),
    Op(
      id: "signal.ingest",
      mcp_name: "signal_ingest",
      method: Post,
      path: "/api/v1/loops/{id}/signals",
      success_status: 201,
      summary: "Ingest a live metric or incident signal into a loop",
      params: [
        Param("id", Path, Str, True, "Loop identifier"),
        Param(
          "source",
          Body,
          Str,
          True,
          "Signal source (probe, webhook, github, cli, mcp, custom)",
        ),
        Param("summary", Body, Str, True, "Concise signal summary"),
        Param(
          "metric_value",
          Body,
          IntType,
          False,
          "Optional numeric metric observation",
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
      summary: "List ingested signals for a loop",
      params: [Param("id", Path, Str, True, "Loop identifier")],
      run: run_signal_list,
    ),
  ]
}

fn run_health(
  ctx: Context,
  _args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  Ok(OpResult(
    status: 200,
    body: json.object([
      #("ok", json.bool(True)),
      #("service", json.string("open-loop")),
      #("version", json.string(ctx.version)),
      #("sandbox_default", json.string("l4es")),
      #("auto_merge_allowed", json.bool(False)),
    ]),
  ))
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
  _args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use loops <- result.try(
    store.list_loops(ctx.store) |> result.map_error(map_store_error),
  )
  Ok(OpResult(
    status: 200,
    body: json.object([#("loops", json.array(loops, model.loop_to_json))]),
  ))
}

fn run_loop_create(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  use name <- result.try(req_string_bounded(args, "name", 120))
  use repo_raw <- result.try(req_string_bounded(args, "repo", 160))
  use repo <- result.try(
    model.validate_repo(repo_raw) |> result.map_error(InvalidArgument),
  )
  use metric_name <- result.try(req_string_bounded(args, "metric_name", 120))
  use target_value <- result.try(req_int(args, "target_value"))
  use baseline_value <- result.try(req_int(args, "baseline_value"))
  let template_str = opt_string(args, "template") |> option.unwrap("custom")
  use template <- result.try(
    model.template_from_string(template_str)
    |> result.map_error(InvalidArgument),
  )
  let max_cycles = opt_int(args, "max_cycles") |> option.unwrap(10)
  use _ <- result.try(case max_cycles > 0 && max_cycles <= 1000 {
    True -> Ok(Nil)
    False -> Error(InvalidArgument("max_cycles must be between 1 and 1000"))
  })
  use l4es_target <- result.try(case opt_string(args, "l4es_target") {
    None -> Ok(None)
    Some(raw) ->
      model.validate_l4es_target(raw)
      |> result.map(Some)
      |> result.map_error(InvalidArgument)
  })
  let now = now_ms()
  let id = "loop_" <> random_hex(6)
  let default_sbx = model.default_sandbox()
  let loop =
    Loop(
      id:,
      name: string.trim(name),
      repo:,
      template:,
      stage: Observing,
      paused_from: None,
      metric_name: string.trim(metric_name),
      target_value:,
      baseline_value:,
      current_value: baseline_value,
      cycle: 1,
      max_cycles:,
      active_pr_url: None,
      sandbox: model.SandboxConfig(..default_sbx, l4es_target:),
      created_at_ms: now,
      updated_at_ms: now,
    )
  use saved <- result.try(
    store.put_loop(ctx.store, loop) |> result.map_error(map_store_error),
  )
  events.publish(
    ctx.hub,
    Event(
      kind: "loop.created",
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
  use loop <- result.try(
    store.get_loop(ctx.store, id) |> result.map_error(map_store_error),
  )
  use signals <- result.try(
    store.list_signals(ctx.store, id) |> result.map_error(map_store_error),
  )
  let recent =
    signals
    |> list.reverse
    |> list.take(50)
    |> list.reverse
  Ok(OpResult(
    status: 200,
    body: json.object([
      #("loop", model.loop_to_json(loop)),
      #("signals", json.array(recent, model.signal_to_json)),
    ]),
  ))
}

fn run_loop_pause(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  transition_loop_op(ctx, args, PauseRequested, "loop.paused")
}

fn run_loop_resume(
  ctx: Context,
  args: Dict(String, Dynamic),
) -> Result(OpResult, Failure) {
  transition_loop_op(ctx, args, ResumeRequested, "loop.resumed")
}

fn transition_loop_op(
  ctx: Context,
  args: Dict(String, Dynamic),
  ev: model.LoopEvent,
  event_kind: String,
) -> Result(OpResult, Failure) {
  use id <- result.try(req_string_bounded(args, "id", 96))
  let now = now_ms()
  use saved <- result.try(
    store.update_loop(ctx.store, id, fn(loop) {
      model.transition(loop, ev, now)
    })
    |> result.map_error(map_store_error),
  )
  events.publish(
    ctx.hub,
    Event(
      kind: event_kind,
      loop_id: saved.id,
      payload: model.loop_to_json(saved),
      at_ms: now,
    ),
  )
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
  use source_raw <- result.try(req_string_bounded(args, "source", 32))
  let source = string.lowercase(string.trim(source_raw))
  use _ <- result.try(case source {
    "probe" | "webhook" | "github" | "cli" | "mcp" | "custom" -> Ok(Nil)
    other ->
      Error(InvalidArgument(
        "invalid signal source '"
        <> other
        <> "'; expected probe|webhook|github|cli|mcp|custom",
      ))
  })
  use summary <- result.try(req_string_bounded(args, "summary", 500))
  let metric_value = opt_int(args, "metric_value")
  let severity =
    opt_string(args, "severity")
    |> option.unwrap("info")
    |> string.lowercase
  use _ <- result.try(case severity {
    "info" | "warn" | "critical" -> Ok(Nil)
    other ->
      Error(InvalidArgument(
        "invalid severity '" <> other <> "'; expected info|warn|critical",
      ))
  })
  let now = now_ms()
  let signal =
    Signal(
      id: "sig_" <> int.to_string(now) <> "_" <> random_hex(4),
      loop_id:,
      source:,
      summary: string.trim(summary),
      metric_value:,
      severity:,
      created_at_ms: now,
    )
  use #(saved_signal, updated_loop) <- result.try(
    store.ingest_signal(ctx.store, signal, fn(loop) {
      case metric_value {
        Some(v) -> Loop(..loop, current_value: v, updated_at_ms: now)
        None -> Loop(..loop, updated_at_ms: now)
      }
    })
    |> result.map_error(map_store_error),
  )
  events.publish(
    ctx.hub,
    Event(
      kind: "signal.ingested",
      loop_id:,
      payload: model.signal_to_json(saved_signal),
      at_ms: now,
    ),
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
  use _ <- result.try(
    store.get_loop(ctx.store, loop_id) |> result.map_error(map_store_error),
  )
  use signals <- result.try(
    store.list_signals(ctx.store, loop_id) |> result.map_error(map_store_error),
  )
  Ok(OpResult(
    status: 200,
    body: json.object([
      #("signals", json.array(signals, model.signal_to_json)),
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
  let base = [
    #("operationId", json.string(op.id)),
    #("summary", json.string(op.summary)),
    #("parameters", json.array(path_and_query, fn(x) { x })),
    #(
      "responses",
      json.object([
        #(
          int.to_string(op.success_status),
          json.object([#("description", json.string("OK"))]),
        ),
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

pub fn mcp_tools_json() -> Json {
  json.array(all(), fn(op) {
    json.object([
      #("name", json.string(op.mcp_name)),
      #("description", json.string(op.summary)),
      #("inputSchema", params_object_schema(op.params)),
    ])
  })
}

pub fn handle_mcp_request(ctx: Context, body: String) -> McpReply {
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
        rpc_error(None, -32_700, "Parse error: invalid JSON-RPC request"),
      )
    // JSON-RPC 2.0 notifications (no id, e.g. notifications/initialized) return 202 with empty body.
    Ok(#(None, method, _)) ->
      case string.starts_with(method, "notifications/") {
        True -> McpAccepted
        False -> McpAccepted
      }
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
    Ok(#(Some(id_val), "ping", _)) ->
      McpJson(200, rpc_ok(Some(id_val), json.object([])))
    Ok(#(Some(id_val), "tools/list", _)) ->
      McpJson(
        200,
        rpc_ok(Some(id_val), json.object([#("tools", mcp_tools_json())])),
      )
    Ok(#(Some(id_val), "tools/call", params)) -> {
      let id = Some(id_val)
      let name =
        dict.get(params, "name")
        |> result.try(fn(v) {
          decode.run(v, decode.string) |> result.replace_error(Nil)
        })
      let arguments =
        dict.get(params, "arguments")
        |> result.try(fn(v) {
          decode.run(v, decode.dict(decode.string, decode.dynamic))
          |> result.replace_error(Nil)
        })
        |> result.unwrap(dict.new())
      case name {
        Error(_) ->
          McpJson(
            200,
            rpc_error(
              id,
              -32_602,
              "tools/call requires string parameter 'name'",
            ),
          )
        Ok(tool_name) ->
          case list.find(all(), fn(op) { op.mcp_name == tool_name }) {
            Error(_) ->
              McpJson(
                200,
                rpc_error(id, -32_601, "Unknown MCP tool: " <> tool_name),
              )
            Ok(op) ->
              case op.run(ctx, arguments) {
                Ok(res) ->
                  McpJson(
                    200,
                    rpc_ok(
                      id,
                      json.object([
                        #(
                          "content",
                          json.array(
                            [
                              json.object([
                                #("type", json.string("text")),
                                #("text", json.string(json.to_string(res.body))),
                              ]),
                            ],
                            fn(x) { x },
                          ),
                        ),
                        #("isError", json.bool(False)),
                      ]),
                    ),
                  )
                Error(err) -> {
                  let #(_, code, msg) = failure_info(err)
                  McpJson(
                    200,
                    rpc_ok(
                      id,
                      json.object([
                        #(
                          "content",
                          json.array(
                            [
                              json.object([
                                #("type", json.string("text")),
                                #(
                                  "text",
                                  json.string(
                                    json.to_string(
                                      json.object([
                                        #("code", json.string(code)),
                                        #("message", json.string(msg)),
                                      ]),
                                    ),
                                  ),
                                ),
                              ]),
                            ],
                            fn(x) { x },
                          ),
                        ),
                        #("isError", json.bool(True)),
                      ]),
                    ),
                  )
                }
              }
          }
      }
    }
    Ok(#(Some(id_val), other, _)) ->
      McpJson(
        200,
        rpc_error(Some(id_val), -32_601, "Method not found: " <> other),
      )
  }
}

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
    NotFound(m) -> #(404, "not_found", m)
    Conflict(m) -> #(409, "conflict", m)
    InternalError(m) -> #(500, "internal_error", m)
  }
}

fn map_store_error(e: store.StoreError) -> Failure {
  case e {
    store.NotFound -> NotFound("resource not found")
    store.InvalidId(id) -> InvalidArgument("invalid identifier: " <> id)
    store.Conflict(msg) -> Conflict(msg)
    store.IoError(msg) -> InternalError("storage error: " <> msg)
    store.DecodeError(msg) -> InternalError("corrupt record: " <> msg)
  }
}

fn req_string_bounded(
  args: Dict(String, Dynamic),
  key: String,
  max_len: Int,
) -> Result(String, Failure) {
  case dict.get(args, key) {
    Error(_) -> Error(InvalidArgument("missing required field: " <> key))
    Ok(d) ->
      case decode.run(d, decode.string) {
        Ok(s) -> {
          let trimmed = string.trim(s)
          case trimmed == "", string.length(trimmed) > max_len {
            True, _ ->
              Error(InvalidArgument("field must not be empty: " <> key))
            _, True ->
              Error(InvalidArgument(
                "field exceeds max length ("
                <> int.to_string(max_len)
                <> "): "
                <> key,
              ))
            False, False -> Ok(trimmed)
          }
        }
        Error(_) -> Error(InvalidArgument("field must be a string: " <> key))
      }
  }
}

fn opt_string(args: Dict(String, Dynamic), key: String) -> Option(String) {
  case dict.get(args, key) {
    Error(_) -> None
    Ok(d) ->
      case decode.run(d, decode.string) {
        Ok(s) ->
          case string.trim(s) {
            "" -> None
            trimmed -> Some(trimmed)
          }
        Error(_) -> None
      }
  }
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

fn opt_int(args: Dict(String, Dynamic), key: String) -> Option(Int) {
  case dict.get(args, key) {
    Error(_) -> None
    Ok(d) -> decode.run(d, decode.int) |> option.from_result
  }
}

fn param_type_schema(t: ParamType) -> Json {
  case t {
    Str -> json.object([#("type", json.string("string"))])
    IntType -> json.object([#("type", json.string("integer"))])
    BoolType -> json.object([#("type", json.string("boolean"))])
  }
}

fn params_object_schema(params: List(Param)) -> Json {
  let props =
    list.map(params, fn(p) {
      #(
        p.name,
        json.object([
          #(
            "type",
            json.string(case p.schema {
              Str -> "string"
              IntType -> "integer"
              BoolType -> "boolean"
            }),
          ),
          #("description", json.string(p.description)),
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

@external(erlang, "open_loop_ffi", "now_ms")
fn now_ms() -> Int

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String
