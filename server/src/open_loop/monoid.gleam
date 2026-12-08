//// Monoid client port: 1 Loop = 1 persistent Monoid Chat (https://github.com/AFK-surf/monoid).
////
//// Open Loop is a strictly deterministic, zero-LLM, zero-sandbox OTP control plane.
//// Every intelligent task — measuring metrics, synthesizing suggestions, planning solutions,
//// writing code, running tests, opening PRs, and reflecting post-merge — runs inside
//// the loop's persistent Monoid Agent Chat and reports back via Open Loop's MCP tools.

import gleam/dynamic/decode
import gleam/http
import gleam/http/request
import gleam/httpc
import gleam/int
import gleam/json.{type Json}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import logging
import open_loop/model.{type BuildRun, type Loop, type Solution, type Suggestion}

pub type MonoidClient {
  MonoidClient(
    name: String,
    ensure_chat: fn(Loop, String) -> Result(String, String),
    send_turn: fn(String, String) -> Result(Nil, String),
    archive_chat: fn(String) -> Result(Nil, String),
  )
}

/// Zero-config local client used when `OPEN_LOOP_MONOID_MCP_URL` is not configured.
/// Binds a deterministic local chat reference so local MCP agents, demos, and tests work out of the box.
pub fn local_client() -> MonoidClient {
  MonoidClient(
    name: "local",
    ensure_chat: fn(loop, _prompt) { Ok("monoid://local/" <> loop.id) },
    send_turn: fn(_chat_ref, _prompt) { Ok(Nil) },
    archive_chat: fn(_chat_ref) { Ok(Nil) },
  )
}

/// Real Monoid Streamable HTTP MCP client (`POST <mcp_url>`, JSON-RPC 2.0 `tools/call`).
/// Calls `chat_create` (idempotent per `open-loop-<loop_id>`), `session_send`, and `chat_archive`.
pub fn mcp_client(mcp_url: String, token: Option(String)) -> MonoidClient {
  MonoidClient(
    name: "monoid_mcp",
    ensure_chat: fn(loop, initial_prompt) {
      let body = build_chat_create_rpc(loop, initial_prompt)
      use resp_body <- result.try(post_mcp_rpc(mcp_url, token, body))
      parse_chat_ref(resp_body)
    },
    send_turn: fn(chat_ref, prompt) {
      let body = build_session_send_rpc(chat_ref, prompt)
      use _ <- result.try(post_mcp_rpc(mcp_url, token, body))
      Ok(Nil)
    },
    archive_chat: fn(chat_ref) {
      let body = build_chat_archive_rpc(chat_ref)
      use _ <- result.try(post_mcp_rpc(mcp_url, token, body))
      Ok(Nil)
    },
  )
}

/// Deterministic idempotency key ensuring 1 Loop = 1 persistent Monoid Chat.
pub fn chat_key(loop_id: String) -> String {
  "open-loop-" <> loop_id
}

/// Build the JSON-RPC 2.0 `tools/call` payload for Monoid `chat_create`.
pub fn build_chat_create_rpc(loop: Loop, initial_prompt: String) -> String {
  let base_args = [
    #("key", json.string(chat_key(loop.id))),
    #("for", json.string("me")),
    #("title", json.string("Open Loop: " <> loop.name)),
    #("text", json.string(initial_prompt)),
  ]
  let with_station =
    append_opt_string(base_args, "station", loop.monoid.station)
  let with_runtime =
    append_opt_string(with_station, "runtime", loop.monoid.runtime)
  let with_model = append_opt_string(with_runtime, "model", loop.monoid.model)
  let args = append_opt_string(with_model, "preset", loop.monoid.preset)
  mcp_tool_call_json("chat_create", args)
}

/// Build the JSON-RPC 2.0 `tools/call` payload for Monoid `session_send`.
pub fn build_session_send_rpc(chat_ref: String, prompt: String) -> String {
  mcp_tool_call_json("session_send", [
    #("to", json.string(chat_ref)),
    #("text", json.string(prompt)),
  ])
}

/// Build the JSON-RPC 2.0 `tools/call` payload for Monoid `chat_archive`.
pub fn build_chat_archive_rpc(chat_ref: String) -> String {
  mcp_tool_call_json("chat_archive", [#("chat", json.string(chat_ref))])
}

/// Prompt instructing the loop's Monoid Chat Agent to measure metrics and submit a suggestion.
pub fn observe_prompt(loop: Loop) -> String {
  let unit = case string.trim(loop.metric_unit) {
    "" -> ""
    u -> " " <> u
  }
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
  <> ")\nGoal: move '"
  <> loop.metric_name
  <> "' from "
  <> int.to_string(loop.current_value)
  <> unit
  <> " toward target "
  <> int.to_string(loop.target_value)
  <> unit
  <> ".\n\n1. Measure current product metric(s) directly and report via Open Loop MCP tool `signal_ingest`.\n2. Analyze root causes (plus any prior Loop Memory via `reflection_list`) and submit a concrete proposal via `suggestion_create`."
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
  <> "\n\nDesign the concrete engineering plan (scope, tradeoffs, verification plan) and submit it via Open Loop MCP tool `solution_create`."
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
  <> "\n\nImplement the change, run verification tests, open a PR, and report it via Open Loop MCP tool `run_report_pr`."
}

/// Prompt instructing the loop's Monoid Chat Agent to measure post-merge impact and submit a reflection.
pub fn reflect_prompt(
  loop: Loop,
  merge_sha: String,
  post_metric: Option(Int),
) -> String {
  let observed = case post_metric {
    Some(v) -> "\nLatest post-merge metric observed: " <> int.to_string(v)
    None ->
      "\nRe-measure '"
      <> loop.metric_name
      <> "' on the merged code and report via `signal_ingest`."
  }
  "Open Loop stage: REFLECT (loop_id="
  <> loop.id
  <> ", cycle="
  <> int.to_string(loop.cycle)
  <> ", merge_sha="
  <> merge_sha
  <> ")"
  <> observed
  <> "\nEvaluate the post-merge delta against target "
  <> int.to_string(loop.target_value)
  <> " and record your learning + next_action via Open Loop MCP tool `reflection_create`."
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
  tool_name: String,
  arguments: List(#(String, Json)),
) -> String {
  json.to_string(
    json.object([
      #("jsonrpc", json.string("2.0")),
      #("id", json.int(1)),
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

fn post_mcp_rpc(
  mcp_url: String,
  token: Option(String),
  body: String,
) -> Result(String, String) {
  case send_mcp_http(mcp_url, token, None, body) {
    Ok(payload) -> validate_rpc_result(payload)
    // Support stateful Streamable HTTP MCP servers that require initialize + Mcp-Session-Id.
    Error(HttpRejected(status, _))
      if status == 400 || status == 404 || status == 406
    -> {
      use sid <- result.try(initialize_mcp_session(mcp_url, token))
      case send_mcp_http(mcp_url, token, sid, body) {
        Ok(payload) -> validate_rpc_result(payload)
        Error(err) -> Error(format_mcp_http_err(err))
      }
    }
    Error(err) -> Error(format_mcp_http_err(err))
  }
}

fn initialize_mcp_session(
  mcp_url: String,
  token: Option(String),
) -> Result(Option(String), String) {
  let init_body =
    json.to_string(
      json.object([
        #("jsonrpc", json.string("2.0")),
        #("id", json.int(0)),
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
  use req0 <- result.try(
    request.to(mcp_url) |> result.replace_error("invalid Monoid MCP URL"),
  )
  let req1 =
    req0
    |> request.set_method(http.Post)
    |> request.set_header("content-type", "application/json")
    |> request.set_header("accept", "application/json, text/event-stream")
    |> request.set_body(init_body)
  let req = case token {
    Some(tok) -> request.set_header(req1, "authorization", "Bearer " <> tok)
    None -> req1
  }
  use resp <- result.try(
    httpc.configure()
    |> httpc.timeout(15_000)
    |> httpc.dispatch(req)
    |> result.replace_error("Monoid MCP initialize failed"),
  )
  case resp.status >= 200 && resp.status < 300 {
    False ->
      Error(
        "Monoid MCP initialize returned HTTP " <> int.to_string(resp.status),
      )
    True -> {
      let sid =
        list.find_map(resp.headers, fn(h) {
          case string.lowercase(h.0) == "mcp-session-id" {
            True -> Ok(h.1)
            False -> Error(Nil)
          }
        })
        |> option.from_result
      let notif_body =
        "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}"
      let _ = send_mcp_http(mcp_url, token, sid, notif_body)
      Ok(sid)
    }
  }
}

fn send_mcp_http(
  mcp_url: String,
  token: Option(String),
  session_id: Option(String),
  body: String,
) -> Result(String, McpHttpError) {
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
    |> httpc.timeout(20_000)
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
      case is_sse {
        True -> Ok(extract_sse_json(resp.body))
        False -> Ok(resp.body)
      }
    }
  }
}

fn extract_sse_json(raw: String) -> String {
  raw
  |> string.split("\n")
  |> list.filter_map(fn(line) {
    let trimmed = string.trim(line)
    case string.starts_with(trimmed, "data:") {
      True -> {
        let data = string.trim(string.drop_start(trimmed, 5))
        case string.starts_with(data, "{") {
          True -> Ok(data)
          False -> Error(Nil)
        }
      }
      False -> Error(Nil)
    }
  })
  |> list.last
  |> result.unwrap("")
}

fn validate_rpc_result(resp_body: String) -> Result(String, String) {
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
                  Error("Monoid MCP tool error: " <> extract_text(resp_body))
                False -> Ok(resp_body)
              }
            }
            _ -> Error("Monoid MCP returned invalid JSON-RPC 2.0 response")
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
