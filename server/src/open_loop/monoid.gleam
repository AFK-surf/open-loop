//// Monoid client port: 1 Loop = 1 persistent Monoid Chat (https://github.com/AFK-surf/monoid).
////
//// Open Loop is a strictly deterministic, zero-LLM, zero-sandbox OTP control plane.
//// Every intelligent task — measuring metrics, synthesizing suggestions, planning solutions,
//// writing code, running tests, opening PRs, and reflecting post-merge — runs inside
//// the loop's persistent Monoid Agent Chat and reports back via Open Loop's MCP tools.

import gleam/dict.{type Dict}
import gleam/dynamic/decode
import gleam/erlang/process.{type Subject}
import gleam/http
import gleam/http/request
import gleam/httpc
import gleam/int
import gleam/json.{type Json}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/result
import gleam/string
import logging
import open_loop/model.{type BuildRun, type Loop, type Solution, type Suggestion}

pub const mcp_session_timeout_ms = 50_000

pub const mcp_http_timeout_ms = 20_000

/// A tool call can reinitialize and repeat once after a session reset.
pub fn mcp_tool_timeout_ms() -> Int {
  2 * { mcp_session_timeout_ms + mcp_http_timeout_ms }
}

pub type MonoidClient {
  MonoidClient(
    name: String,
    ensure_chat: fn(Loop, String) -> Result(#(String, Option(String)), String),
    create_chat: fn(String, String, String, String) ->
      Result(#(String, Option(String)), String),
    resolve_chat_url: fn(Loop) -> Result(Option(String), String),
    send_turn: fn(String, String) -> Result(Nil, String),
    archive_chat: fn(String) -> Result(Nil, String),
  )
}

/// Zero-config local client used when `OPEN_LOOP_MONOID_MCP_URL` is not configured.
/// Binds a deterministic local chat reference so local MCP agents, demos, and tests work out of the box.
pub fn local_client() -> MonoidClient {
  MonoidClient(
    name: "local",
    ensure_chat: fn(loop, _prompt) { Ok(#("monoid://local/" <> loop.id, None)) },
    create_chat: fn(_workspace_id, _key, _title, _prompt) {
      Error("A workspace Station connection is required")
    },
    resolve_chat_url: fn(_loop) { Ok(None) },
    send_turn: fn(_chat_ref, _prompt) { Ok(Nil) },
    archive_chat: fn(_chat_ref) { Ok(Nil) },
  )
}

type SessionMsg {
  EnsureSession(
    mcp_url: String,
    token: Option(String),
    reply: Subject(Result(#(Option(String), Int, Int), String)),
  )
  InitCompleted(outcome: Result(Option(String), String))
  ResetIfGen(stale_gen: Int)
}

type SessionState {
  SessionState(
    initialized: Bool,
    initializing: Bool,
    waiters: List(Subject(Result(#(Option(String), Int, Int), String))),
    session_id: Option(String),
    gen: Int,
    next_id: Int,
    self: Subject(SessionMsg),
  )
}

fn start_session_actor() -> Subject(SessionMsg) {
  let assert Ok(started) =
    actor.new_with_initialiser(5000, fn(self) {
      Ok(
        actor.initialised(SessionState(
          initialized: False,
          initializing: False,
          waiters: [],
          session_id: None,
          gen: 0,
          next_id: 1,
          self:,
        ))
        |> actor.returning(self),
      )
    })
    |> actor.on_message(fn(state: SessionState, msg: SessionMsg) {
      case msg {
        EnsureSession(mcp_url, token, reply) ->
          case state.initialized, state.initializing {
            True, _ -> {
              process.send(
                reply,
                Ok(#(state.session_id, state.gen, state.next_id)),
              )
              actor.continue(SessionState(..state, next_id: state.next_id + 1))
            }
            False, True ->
              // Single-flight: attach to in-flight handshake without blocking the actor mailbox.
              actor.continue(
                SessionState(..state, waiters: [reply, ..state.waiters]),
              )
            False, False -> {
              let init_id = state.next_id
              let self = state.self
              let _ =
                process.spawn_unlinked(fn() {
                  let outcome =
                    safe_call(
                      fn() { initialize_mcp_session(mcp_url, token, init_id) },
                      fn(err) {
                        Error("Monoid MCP initialize crashed: " <> err)
                      },
                    )
                  process.send(self, InitCompleted(outcome))
                })
              actor.continue(
                SessionState(
                  ..state,
                  initializing: True,
                  waiters: [reply, ..state.waiters],
                  next_id: init_id + 1,
                ),
              )
            }
          }
        InitCompleted(outcome) ->
          case outcome {
            Ok(new_sid) -> {
              let new_gen = state.gen + 1
              let final_next_id =
                list.fold(list.reverse(state.waiters), state.next_id, fn(id, w) {
                  process.send(w, Ok(#(new_sid, new_gen, id)))
                  id + 1
                })
              actor.continue(
                SessionState(
                  ..state,
                  initialized: True,
                  initializing: False,
                  waiters: [],
                  session_id: new_sid,
                  gen: new_gen,
                  next_id: final_next_id,
                ),
              )
            }
            Error(err) -> {
              list.each(state.waiters, fn(w) { process.send(w, Error(err)) })
              actor.continue(
                SessionState(
                  ..state,
                  initialized: False,
                  initializing: False,
                  waiters: [],
                  session_id: None,
                ),
              )
            }
          }
        ResetIfGen(stale_gen) ->
          case state.gen == stale_gen {
            True ->
              actor.continue(
                SessionState(..state, initialized: False, session_id: None),
              )
            False -> actor.continue(state)
          }
      }
    })
    |> actor.start
  started.data
}

fn await_session(
  session: Subject(SessionMsg),
  mcp_url: String,
  token: Option(String),
) -> Result(#(Option(String), Int, Int), String) {
  let reply = process.new_subject()
  process.send(session, EnsureSession(mcp_url:, token:, reply:))
  case process.receive(reply, mcp_session_timeout_ms) {
    Ok(res) -> res
    Error(_) -> Error("Monoid MCP session handshake timed out")
  }
}

/// Real Monoid Streamable HTTP MCP client (`POST <mcp_url>`, JSON-RPC 2.0).
/// Completes MCP `initialize` + `notifications/initialized` handshake first, reuses
/// negotiated `Mcp-Session-Id`, matches JSON-RPC request IDs across JSON or multi-event SSE,
/// and calls `chat_create` (idempotent per `open-loop-<loop_id>`), `session_send`, and `chat_archive`.
pub fn mcp_client(mcp_url: String, token: Option(String)) -> MonoidClient {
  let session = start_session_actor()
  MonoidClient(
    name: "monoid_mcp",
    ensure_chat: fn(loop, initial_prompt) {
      let args = chat_create_args(loop, initial_prompt)
      use resp_body <- result.try(call_mcp_tool(
        session,
        mcp_url,
        token,
        "chat_create",
        args,
      ))
      use chat_ref <- result.try(parse_chat_ref(resp_body))
      Ok(#(chat_ref, model.sanitize_http_url(Some(chat_ref))))
    },
    // The global MCP endpoint has no workspace-scoped Station routing.
    create_chat: fn(_workspace_id, _key, _title, _prompt) {
      Error("A workspace Station connection is required")
    },
    resolve_chat_url: fn(loop) { Ok(model.sanitize_http_url(loop.monoid_chat)) },
    send_turn: fn(chat_ref, prompt) {
      let args = [
        #("to", json.string(chat_ref)),
        #("text", json.string(prompt)),
      ]
      use _ <- result.try(call_mcp_tool(
        session,
        mcp_url,
        token,
        "session_send",
        args,
      ))
      Ok(Nil)
    },
    archive_chat: fn(chat_ref) {
      let args = [#("chat", json.string(chat_ref))]
      use _ <- result.try(call_mcp_tool(
        session,
        mcp_url,
        token,
        "chat_archive",
        args,
      ))
      Ok(Nil)
    },
  )
}

/// Deterministic idempotency key ensuring 1 Loop = 1 persistent Monoid Chat.
pub fn chat_key(loop_id: String) -> String {
  "open-loop-" <> loop_id
}

/// Derived Monoid chat title, truncated to Monoid's 120-character limit.
pub fn chat_title(loop_name: String) -> String {
  string.slice("Open Loop: " <> loop_name, 0, 120)
}

fn chat_create_args(
  loop: Loop,
  initial_prompt: String,
) -> List(#(String, Json)) {
  let base_args = [
    #("key", json.string(chat_key(loop.id))),
    #("for", json.string("me")),
    #("title", json.string(chat_title(loop.name))),
    #("text", json.string(initial_prompt)),
  ]
  let with_station =
    append_opt_string(base_args, "station", loop.monoid.station)
  let with_runtime =
    append_opt_string(with_station, "runtime", loop.monoid.runtime)
  let with_model = append_opt_string(with_runtime, "model", loop.monoid.model)
  append_opt_string(with_model, "preset", loop.monoid.preset)
}

/// Build the JSON-RPC 2.0 `tools/call` payload for Monoid `chat_create`.
pub fn build_chat_create_rpc(loop: Loop, initial_prompt: String) -> String {
  mcp_tool_call_json(1, "chat_create", chat_create_args(loop, initial_prompt))
}

/// Build the JSON-RPC 2.0 `tools/call` payload for Monoid `session_send`.
pub fn build_session_send_rpc(chat_ref: String, prompt: String) -> String {
  mcp_tool_call_json(1, "session_send", [
    #("to", json.string(chat_ref)),
    #("text", json.string(prompt)),
  ])
}

/// Build the JSON-RPC 2.0 `tools/call` payload for Monoid `chat_archive`.
pub fn build_chat_archive_rpc(chat_ref: String) -> String {
  mcp_tool_call_json(1, "chat_archive", [#("chat", json.string(chat_ref))])
}

/// Prompt instructing the loop's Monoid Chat Agent to measure metrics and submit a suggestion.
pub fn observe_prompt(loop: Loop) -> String {
  let dims_block = format_metrics_block(loop)
  "Open Loop stage: OBSERVE (loop_id="
  <> loop.id
  <> ", cycle="
  <> int.to_string(loop.cycle)
  <> "/"
  <> int.to_string(loop.max_cycles)
  <> ")\nName: "
  <> loop.name
  <> "\nRepository: "
  <> loop.repo
  <> " (base_branch="
  <> loop.base_branch
  <> ")\nMetrics:\n"
  <> dims_block
  <> "\n\n1. Measure every metric dimension above directly and report via Open Loop MCP tool `signal_ingest` (pass `metrics: { \"<name>\": <int>, ... }`)."
  <> measurement_evidence
  <> "\n2. Analyze root causes (plus any prior Loop Memory via `reflection_list`) and submit a concrete proposal via `suggestion_create`."
  <> instructions_block(loop)
}

/// Prompt instructing the loop's Monoid Chat Agent to design a solution plan for a suggestion.
pub fn plan_prompt(loop: Loop, suggestion: Suggestion) -> String {
  "Open Loop stage: PLAN (loop_id="
  <> loop.id
  <> ", cycle="
  <> int.to_string(loop.cycle)
  <> ", suggestion_id="
  <> suggestion.id
  <> ")\nSuggestion: "
  <> suggestion.title
  <> "\nRationale: "
  <> suggestion.rationale
  <> "\nExpected impact: "
  <> suggestion.expected_impact
  <> "\n\nDesign the concrete engineering plan (scope, tradeoffs, verification plan) and submit it via Open Loop MCP tool `solution_create`. If the change affects UI or interaction, plan rendering and interaction checks for the affected states and flows."
  <> instructions_block(loop)
}

/// Prompt instructing the loop's Monoid Chat Agent to implement the approved solution and open a PR.
pub fn build_prompt(loop: Loop, sol: Solution, run: BuildRun) -> String {
  let scope = case sol.files_scope {
    [] -> "(relevant repository files)"
    files -> string.join(files, ", ")
  }
  "Open Loop stage: BUILD (loop_id="
  <> loop.id
  <> ", run_id="
  <> run.id
  <> ", cycle="
  <> int.to_string(loop.cycle)
  <> ")\nRepository: "
  <> loop.repo
  <> " (branch="
  <> run.branch
  <> ", base="
  <> loop.base_branch
  <> ")\nApproved Solution: "
  <> sol.title
  <> "\nSummary: "
  <> sol.summary
  <> "\nScope: "
  <> scope
  <> "\nVerification Plan: "
  <> sol.verification_plan
  <> "\n\nImplement the change on branch `"
  <> run.branch
  <> "`, run verification tests, open a PR against `"
  <> loop.base_branch
  <> "`, and report `pr_url`, `pr_number`, and verified `head_sha` via Open Loop MCP tool `run_report_pr`."
  <> "\nFor UI or interaction changes, verify the affected states with real rendering or interaction checks for clipping, contrast, and interaction regressions. Include the evidence in the PR."
  <> instructions_block(loop)
}

/// Prompt instructing the loop's Monoid Chat Agent to fix a failing check, merge conflict,
/// or head SHA drift on an open pull request and re-confirm via `run_report_pr`.
pub fn pr_feedback_prompt(
  loop: Loop,
  pr_number: Int,
  run: BuildRun,
  issue_kind: String,
  detail: String,
) -> String {
  let pr_line = case loop.active_pr_url {
    Some(url) -> "PR #" <> int.to_string(pr_number) <> " (" <> url <> ")"
    None -> "PR #" <> int.to_string(pr_number)
  }
  let action_hint = case issue_kind, loop.merge_method {
    "merge_conflict", model.Rebase ->
      "Fetch origin and rebase `"
      <> run.branch
      <> "` onto the latest `origin/"
      <> loop.base_branch
      <> "` without creating a merge commit. Resolve all conflicts, re-run verification tests, push the updated branch with `git push --force-with-lease`, and call `run_report_pr` with the new verified `head_sha`."
    "merge_conflict", _ ->
      "Rebase or merge `"
      <> loop.base_branch
      <> "` into `"
      <> run.branch
      <> "`, resolve all merge conflicts, re-run verification tests, push the updated branch, and call `run_report_pr` with the new verified `head_sha`."
    "head_moved", _ ->
      "Inspect the latest commits on `"
      <> run.branch
      <> "`, ensure verification passes on the new head commit, and re-confirm via `run_report_pr` with the updated `head_sha`."
    _, _ ->
      "Inspect the failing checks on `"
      <> run.branch
      <> "`, fix the root cause, push the fix, and call `run_report_pr` with the new verified `head_sha`."
  }
  "Open Loop stage: PR FEEDBACK (loop_id="
  <> loop.id
  <> ", run_id="
  <> run.id
  <> ", cycle="
  <> int.to_string(loop.cycle)
  <> ")\nRepository: "
  <> loop.repo
  <> " (branch="
  <> run.branch
  <> ", base="
  <> loop.base_branch
  <> ")\nPull Request: "
  <> pr_line
  <> "\nIssue ("
  <> issue_kind
  <> "): "
  <> detail
  <> "\n\n"
  <> action_hint
  <> instructions_block(loop)
}

/// Prompt instructing the loop's Monoid Chat Agent to measure post-merge impact and submit a reflection.
pub fn reflect_prompt(
  loop: Loop,
  merge_sha: String,
  post_metrics: Dict(String, Int),
) -> String {
  let observed = case dict.size(post_metrics) {
    0 ->
      "\nRe-measure all metric dimensions on the merged code and report via `signal_ingest` (with `metrics: { ... }`)."
    _ -> {
      let pairs =
        dict.to_list(post_metrics)
        |> list.map(fn(kv) { kv.0 <> "=" <> int.to_string(kv.1) })
        |> string.join(", ")
      "\nLatest post-merge metrics observed: " <> pairs
    }
  }
  "Open Loop stage: REFLECT (loop_id="
  <> loop.id
  <> ", cycle="
  <> int.to_string(loop.cycle)
  <> ", merge_sha="
  <> merge_sha
  <> ")\nMetrics:\n"
  <> format_metrics_block(loop)
  <> observed
  <> measurement_evidence
  <> "\nEvaluate the post-merge delta across all goals and guardrails, then record your learning, next_action, and `metrics_after` via Open Loop MCP tool `reflection_create`."
  <> instructions_block(loop)
}

const measurement_evidence =
  "\nBase every metric on actual execution or rendering. Do not use static code constants or unmeasured estimates. For UI, visual, or interaction metrics, record rendered screenshots or executed flow results as evidence, and reuse the baseline procedure and scoring criteria."

fn instructions_block(loop: Loop) -> String {
  case loop.instructions {
    "" -> ""
    instructions -> "\n\nInstructions:\n" <> instructions
  }
}

fn format_metrics_block(loop: Loop) -> String {
  let ms = case loop.metrics {
    [] -> [model.primary_metric(loop)]
    xs -> xs
  }
  ms
  |> list.map(fn(m) {
    let unit = case string.trim(m.unit) {
      "" -> ""
      u -> " " <> u
    }
    let op = case m.direction {
      model.LowerIsBetter -> "<="
      model.HigherIsBetter -> ">="
    }
    "- ["
    <> model.metric_role_to_string(m.role)
    <> "] "
    <> m.name
    <> ": "
    <> int.to_string(m.current_value)
    <> unit
    <> " (target "
    <> op
    <> " "
    <> int.to_string(m.target_value)
    <> unit
    <> ", baseline "
    <> int.to_string(m.baseline_value)
    <> unit
    <> ")"
  })
  |> string.join("\n")
}

fn append_opt_string(
  fields: List(#(String, Json)),
  key: String,
  val: Option(String),
) -> List(#(String, Json)) {
  case val {
    Some(s) ->
      case string.trim(s) {
        "" -> fields
        trimmed -> list.append(fields, [#(key, json.string(trimmed))])
      }
    None -> fields
  }
}

fn mcp_tool_call_json(
  req_id: Int,
  tool_name: String,
  arguments: List(#(String, Json)),
) -> String {
  json.to_string(
    json.object([
      #("jsonrpc", json.string("2.0")),
      #("id", json.int(req_id)),
      #("method", json.string("tools/call")),
      #(
        "params",
        json.object([
          #("name", json.string(tool_name)),
          #("arguments", json.object(arguments)),
        ]),
      ),
    ]),
  )
}

type McpHttpError {
  InvalidUrl
  TransportFailed
  HttpRejected(status: Int, body: String)
}

fn format_mcp_http_err(err: McpHttpError) -> String {
  case err {
    InvalidUrl -> "invalid Monoid MCP URL"
    TransportFailed -> "Monoid MCP request failed"
    HttpRejected(status, body) ->
      "Monoid MCP returned HTTP "
      <> int.to_string(status)
      <> ": "
      <> string.slice(body, 0, 240)
  }
}

fn call_mcp_tool(
  session: Subject(SessionMsg),
  mcp_url: String,
  token: Option(String),
  tool_name: String,
  arguments: List(#(String, Json)),
) -> Result(String, String) {
  use #(sid, gen, req_id) <- result.try(await_session(session, mcp_url, token))
  let body = mcp_tool_call_json(req_id, tool_name, arguments)
  case send_mcp_http(mcp_url, token, sid, body, Some(req_id)) {
    Ok(#(payload, _)) ->
      case validate_rpc_result(payload, req_id) {
        Ok(valid) -> Ok(valid)
        Error(err_msg) ->
          case is_session_reset_error(err_msg) {
            True ->
              retry_after_reinit(
                session,
                gen,
                mcp_url,
                token,
                tool_name,
                arguments,
              )
            False -> Error(err_msg)
          }
      }
    Error(HttpRejected(status, _))
      if status == 400 || status == 404 || status == 406
    -> retry_after_reinit(session, gen, mcp_url, token, tool_name, arguments)
    Error(err) -> Error(format_mcp_http_err(err))
  }
}

fn retry_after_reinit(
  session: Subject(SessionMsg),
  stale_gen: Int,
  mcp_url: String,
  token: Option(String),
  tool_name: String,
  arguments: List(#(String, Json)),
) -> Result(String, String) {
  process.send(session, ResetIfGen(stale_gen))
  use #(sid, _gen, req_id) <- result.try(await_session(session, mcp_url, token))
  let body = mcp_tool_call_json(req_id, tool_name, arguments)
  case send_mcp_http(mcp_url, token, sid, body, Some(req_id)) {
    Ok(#(payload, _)) -> validate_rpc_result(payload, req_id)
    Error(err) -> Error(format_mcp_http_err(err))
  }
}

fn is_session_reset_error(msg: String) -> Bool {
  let lc = string.lowercase(msg)
  string.contains(lc, "not initialized")
  || string.contains(lc, "uninitialized")
  || string.contains(lc, "session")
}

fn initialize_mcp_session(
  mcp_url: String,
  token: Option(String),
  init_id: Int,
) -> Result(Option(String), String) {
  let init_body =
    json.to_string(
      json.object([
        #("jsonrpc", json.string("2.0")),
        #("id", json.int(init_id)),
        #("method", json.string("initialize")),
        #(
          "params",
          json.object([
            #("protocolVersion", json.string("2025-03-26")),
            #("capabilities", json.object([])),
            #(
              "clientInfo",
              json.object([
                #("name", json.string("open-loop")),
                #("version", json.string("0.2.0")),
              ]),
            ),
          ]),
        ),
      ]),
    )
  use #(init_payload, headers) <- result.try(
    send_mcp_http(mcp_url, token, None, init_body, Some(init_id))
    |> result.map_error(format_mcp_http_err),
  )
  use _ <- result.try(validate_rpc_result(init_payload, init_id))
  let sid =
    list.find_map(headers, fn(h) {
      case string.lowercase(h.0) == "mcp-session-id" {
        True ->
          case string.trim(h.1) {
            "" -> Error(Nil)
            trimmed -> Ok(trimmed)
          }
        False -> Error(Nil)
      }
    })
    |> option.from_result
  let notif_body =
    "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}"
  use _ <- result.try(
    send_mcp_http(mcp_url, token, sid, notif_body, None)
    |> result.map_error(fn(err) {
      "Monoid MCP notifications/initialized failed: "
      <> format_mcp_http_err(err)
    }),
  )
  Ok(sid)
}

fn send_mcp_http(
  mcp_url: String,
  token: Option(String),
  session_id: Option(String),
  body: String,
  expected_id: Option(Int),
) -> Result(#(String, List(#(String, String))), McpHttpError) {
  use req0 <- result.try(
    request.to(mcp_url) |> result.replace_error(InvalidUrl),
  )
  let req1 =
    req0
    |> request.set_method(http.Post)
    |> request.set_header("content-type", "application/json")
    |> request.set_header("accept", "application/json, text/event-stream")
    |> request.set_body(body)
  let req2 = case token {
    Some(tok) -> request.set_header(req1, "authorization", "Bearer " <> tok)
    None -> req1
  }
  let req = case session_id {
    Some(sid) -> request.set_header(req2, "mcp-session-id", sid)
    None -> req2
  }
  use resp <- result.try(
    httpc.configure()
    |> httpc.timeout(mcp_http_timeout_ms)
    |> httpc.dispatch(req)
    |> result.map_error(fn(e) {
      logging.log(
        logging.Warning,
        "Monoid MCP transport error: " <> string.inspect(e),
      )
      TransportFailed
    }),
  )
  case resp.status >= 200 && resp.status < 300 {
    False -> Error(HttpRejected(resp.status, resp.body))
    True -> {
      let is_sse =
        list.any(resp.headers, fn(h) {
          string.lowercase(h.0) == "content-type"
          && string.contains(string.lowercase(h.1), "text/event-stream")
        })
      let payload = case is_sse {
        True -> extract_sse_json(resp.body, expected_id)
        False -> resp.body
      }
      Ok(#(payload, resp.headers))
    }
  }
}

fn extract_sse_json(raw: String, expected_id: Option(Int)) -> String {
  let events =
    raw
    |> string.replace("\r\n", "\n")
    |> string.split("\n\n")
    |> list.filter_map(fn(block) {
      let data_lines =
        block
        |> string.split("\n")
        |> list.filter_map(fn(line) {
          case string.starts_with(line, "data:") {
            True -> Ok(string.trim(string.drop_start(line, 5)))
            False -> Error(Nil)
          }
        })
      case data_lines {
        [] -> Error(Nil)
        lines -> {
          let joined = string.join(lines, "\n")
          case string.starts_with(joined, "{") {
            True -> Ok(joined)
            False -> Error(Nil)
          }
        }
      }
    })
  case expected_id {
    Some(want_id) ->
      events
      |> list.find(fn(ev) {
        json.parse(ev, decode.at(["id"], decode.int)) == Ok(want_id)
      })
      |> result.unwrap("")
    None -> list.last(events) |> result.unwrap("")
  }
}

fn validate_rpc_result(
  resp_body: String,
  expected_id: Int,
) -> Result(String, String) {
  let id_ok = case json.parse(resp_body, decode.at(["id"], decode.int)) {
    Ok(got_id) -> got_id == expected_id
    Error(_) -> False
  }
  case id_ok {
    False -> Error("Monoid MCP response missing matching JSON-RPC request id")
    True -> {
      let err_msg_dec = decode.at(["error", "message"], decode.string)
      case json.parse(resp_body, err_msg_dec) {
        Ok(msg) -> Error("Monoid MCP error: " <> msg)
        Error(_) ->
          case json.parse(resp_body, decode.at(["error"], decode.dynamic)) {
            Ok(_) -> Error("Monoid MCP returned JSON-RPC error")
            Error(_) -> {
              let envelope_dec = {
                use rpc_v <- decode.field("jsonrpc", decode.string)
                use _ <- decode.field("result", decode.dynamic)
                decode.success(rpc_v)
              }
              case json.parse(resp_body, envelope_dec) {
                Ok("2.0") -> {
                  let is_err =
                    json.parse(
                      resp_body,
                      decode.at(["result", "isError"], decode.bool),
                    )
                    |> result.unwrap(False)
                  case is_err {
                    True ->
                      Error(
                        "Monoid MCP tool error: " <> extract_text(resp_body),
                      )
                    False -> Ok(resp_body)
                  }
                }
                _ -> Error("Monoid MCP returned invalid JSON-RPC 2.0 response")
              }
            }
          }
      }
    }
  }
}

/// Strictly extract an addressable Monoid chat link or ref from a JSON-RPC `chat_create` response.
/// Never fabricates a synthetic chat ref on empty or unparseable responses.
pub fn parse_chat_ref(resp_body: String) -> Result(String, String) {
  let text = extract_text(resp_body)
  let json_ref_dec =
    decode.one_of(decode.at(["chat"], decode.string), or: [
      decode.at(["link"], decode.string),
      decode.at(["url"], decode.string),
      decode.at(["thread"], decode.string),
    ])
  case json.parse(text, json_ref_dec) {
    Ok(ref) ->
      case is_addressable_chat_ref(ref) {
        True -> Ok(string.trim(ref))
        False -> Error("Monoid chat_create returned non-addressable chat ref")
      }
    Error(_) ->
      case find_url_token(text) {
        Some(url) -> Ok(url)
        None ->
          Error(
            "Monoid chat_create did not return an addressable chat reference",
          )
      }
  }
}

fn is_addressable_chat_ref(raw: String) -> Bool {
  let trimmed = string.trim(raw)
  string.length(trimmed) > 0
  && string.length(trimmed) <= 240
  && !string.contains(trimmed, "\n")
  && {
    string.starts_with(trimmed, "https://")
    || string.starts_with(trimmed, "http://")
    || string.starts_with(trimmed, "CHAT/")
    || string.starts_with(trimmed, "monoid://")
  }
}

fn extract_text(resp_body: String) -> String {
  let content_dec =
    decode.at(
      ["result", "content"],
      decode.list(decode.at(["text"], decode.string)),
    )
  case json.parse(resp_body, content_dec) {
    Ok([first, ..]) -> first
    _ -> resp_body
  }
}

fn find_url_token(text: String) -> Option(String) {
  text
  |> string.replace("\n", " ")
  |> string.split(" ")
  |> list.find(fn(tok) {
    string.starts_with(tok, "https://")
    || string.starts_with(tok, "http://")
    || string.starts_with(tok, "CHAT/")
  })
  |> option.from_result
}

@external(erlang, "open_loop_ffi", "safe_call")
fn safe_call(fun: fn() -> a, on_err: fn(String) -> a) -> a
