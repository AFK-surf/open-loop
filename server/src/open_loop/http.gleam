//// HTTP server with clean middleware:
////   1. Optional constant-time Bearer token auth (when OPEN_LOOP_TOKEN is set)
////   2. Same-origin Origin check + JSON Content-Type guard on non-empty bodies
////   3. Strict /api/v1/* dispatch through ops.gleam

import gleam/bytes_tree
import gleam/crypto
import gleam/dict
import gleam/dynamic
import gleam/dynamic/decode
import gleam/http.{Get, Post}
import gleam/http/request.{type Request}
import gleam/http/response.{type Response}
import gleam/int
import gleam/json
import gleam/list
import gleam/option.{None, Some}
import gleam/result
import gleam/string
import mist
import open_loop/events
import open_loop/ops.{type Context, McpAccepted, McpJson}
import wisp
import wisp/wisp_mist

pub fn serve(
  req: Request(mist.Connection),
  ctx: Context,
  secret_key_base: String,
) -> Response(mist.ResponseData) {
  let segments = request.path_segments(req)
  case req.method, segments {
    Get, ["api", "v1", "events"] ->
      case check_host(req, ctx), check_auth(req, ctx) {
        Error(resp), _ ->
          mist_json_error(
            resp.status,
            "forbidden",
            "Host header is not trusted in tokenless mode (set OPEN_LOOP_TOKEN or OPEN_LOOP_ALLOWED_HOSTS)",
          )
        Ok(_), Error(resp) ->
          mist_json_error(
            resp.status,
            "unauthorized",
            "missing or invalid bearer token",
          )
        Ok(_), Ok(_) -> events.stream(req, ctx.hub, 15_000)
      }
    _, _ -> wisp_mist.handler(handle_wisp(_, ctx), secret_key_base)(req)
  }
}

pub fn handle_wisp(req: wisp.Request, ctx: Context) -> wisp.Response {
  case check_host(req, ctx) {
    Error(resp) -> resp
    Ok(_) -> route_wisp(req, ctx)
  }
}

fn route_wisp(req: wisp.Request, ctx: Context) -> wisp.Response {
  let segments = wisp.path_segments(req)
  case req.method, segments {
    Get, ["healthz"] ->
      wisp.json_response(
        json.to_string(
          json.object([
            #("ok", json.bool(True)),
            #("service", json.string("open-loop")),
            #("version", json.string(ctx.version)),
          ]),
        ),
        200,
      )
    Get, ["openapi.json"] ->
      wisp.json_response(json.to_string(ops.openapi_json(ctx.version)), 200)
    Post, ["mcp"] -> {
      use _ <- guard_mutation(req, ctx)
      use body <- wisp.require_string_body(req)
      case ops.handle_mcp_request(ctx, body) {
        McpAccepted -> wisp.response(202)
        McpJson(status, reply) ->
          wisp.json_response(json.to_string(reply), status)
      }
    }
    _, ["mcp"] ->
      wisp.response(405)
      |> response.set_header("allow", "POST")
      |> response.set_header("content-type", "application/json")
      |> response.set_body(wisp.Text(
        "{\"code\":\"method_not_allowed\",\"message\":\"use POST /mcp\"}",
      ))
    _, ["api", "v1", ..] -> dispatch_op(req, ctx, segments)
    Get, _ -> serve_web(req)
    _, _ -> json_error(404, "not_found", "route not found")
  }
}

fn dispatch_op(
  req: wisp.Request,
  ctx: Context,
  segments: List(String),
) -> wisp.Response {
  case ops.match_route(req.method, segments) {
    None -> json_error(404, "not_found", "unknown API operation")
    Some(#(op, path_params)) -> {
      let auth_needed = op.id != "health.get"
      let check = case auth_needed {
        True -> check_auth(req, ctx)
        False -> Ok(Nil)
      }
      case check {
        Error(resp) -> resp
        Ok(_) ->
          case req.method {
            Get -> run_matched_op(op, ctx, path_params, dict.new())
            _ -> {
              use _ <- guard_same_origin(req)
              use body_str <- wisp.require_string_body(req)
              // Only an exact 0-byte empty body is exempt from Content-Type: application/json.
              case body_str {
                "" -> run_matched_op(op, ctx, path_params, dict.new())
                non_empty ->
                  case check_json_content_type(req) {
                    Error(resp) -> resp
                    Ok(_) ->
                      case
                        json.parse(
                          non_empty,
                          decode.dict(decode.string, decode.dynamic),
                        )
                      {
                        Error(_) ->
                          json_error(
                            400,
                            "invalid_json",
                            "invalid JSON request body",
                          )
                        Ok(body_args) ->
                          run_matched_op(op, ctx, path_params, body_args)
                      }
                  }
              }
            }
          }
      }
    }
  }
}

fn run_matched_op(
  op: ops.Op,
  ctx: Context,
  path_params: dict.Dict(String, String),
  body_args: dict.Dict(String, dynamic.Dynamic),
) -> wisp.Response {
  let merged =
    dict.fold(path_params, body_args, fn(acc, k, v) {
      dict.insert(acc, k, dynamic.string(v))
    })
  case op.run(ctx, merged) {
    Ok(res) -> wisp.json_response(json.to_string(res.body), res.status)
    Error(err) -> {
      let #(status, code, msg) = ops.failure_info(err)
      json_error(status, code, msg)
    }
  }
}

fn guard_mutation(
  req: wisp.Request,
  ctx: Context,
  next: fn(Nil) -> wisp.Response,
) -> wisp.Response {
  case check_auth(req, ctx) {
    Error(resp) -> resp
    Ok(_) -> guard_origin_and_json(req, next)
  }
}

fn guard_same_origin(
  req: wisp.Request,
  next: fn(Nil) -> wisp.Response,
) -> wisp.Response {
  case check_same_origin(req) {
    Error(resp) -> resp
    Ok(_) -> next(Nil)
  }
}

fn guard_origin_and_json(
  req: wisp.Request,
  next: fn(Nil) -> wisp.Response,
) -> wisp.Response {
  case check_same_origin(req), check_json_content_type(req) {
    Error(resp), _ -> resp
    Ok(_), Error(resp) -> resp
    Ok(_), Ok(_) -> next(Nil)
  }
}

fn check_host(req: Request(body), ctx: Context) -> Result(Nil, wisp.Response) {
  // Authenticated deployments (OPEN_LOOP_TOKEN set) trust any Host header (LAN / Tailscale / reverse proxy).
  // Tokenless local mode protects against browser DNS-rebinding by allowing loopback + OPEN_LOOP_ALLOWED_HOSTS.
  case ctx.auth_token {
    Some(_) -> Ok(Nil)
    None ->
      case request.get_header(req, "host") {
        Error(_) -> Ok(Nil)
        Ok(raw_host) -> {
          let host = strip_port(string.lowercase(string.trim(raw_host)))
          case is_trusted_local_host(host, ctx.allowed_hosts) {
            True -> Ok(Nil)
            False ->
              Error(json_error(
                403,
                "forbidden",
                "Host header is not trusted in tokenless mode (set OPEN_LOOP_TOKEN or OPEN_LOOP_ALLOWED_HOSTS)",
              ))
          }
        }
      }
  }
}

fn strip_port(host: String) -> String {
  case string.starts_with(host, "[") {
    True ->
      case string.split_once(host, "]") {
        Ok(#(ipv6, _)) -> ipv6 <> "]"
        Error(_) -> host
      }
    False ->
      case string.split_once(host, ":") {
        Ok(#(h, _)) -> h
        Error(_) -> host
      }
  }
}

fn is_trusted_local_host(host: String, allowed_hosts: List(String)) -> Bool {
  host == "127.0.0.1"
  || host == "localhost"
  || host == "[::1]"
  || list.any(allowed_hosts, fn(h) { h == host })
}

fn check_auth(req: Request(body), ctx: Context) -> Result(Nil, wisp.Response) {
  case ctx.auth_token {
    None -> Ok(Nil)
    Some(expected) ->
      case request.get_header(req, "authorization") {
        Ok(header) -> {
          let trimmed = string.trim(header)
          case string.starts_with(trimmed, "Bearer ") {
            True -> {
              let given = string.drop_start(trimmed, 7)
              case crypto.secure_compare(<<given:utf8>>, <<expected:utf8>>) {
                True -> Ok(Nil)
                False ->
                  Error(json_error(401, "unauthorized", "invalid bearer token"))
              }
            }
            False ->
              Error(json_error(
                401,
                "unauthorized",
                "expected Authorization: Bearer <token>",
              ))
          }
        }
        Error(_) ->
          Error(json_error(401, "unauthorized", "missing Authorization header"))
      }
  }
}

fn check_same_origin(req: wisp.Request) -> Result(Nil, wisp.Response) {
  case request.get_header(req, "origin") {
    Error(_) -> Ok(Nil)
    Ok(origin) -> {
      let host_header =
        request.get_header(req, "host")
        |> result.unwrap(case req.port {
          Some(p) -> req.host <> ":" <> int.to_string(p)
          None -> req.host
        })
      let origin_lc = string.lowercase(string.trim(origin))
      let host_lc = string.lowercase(string.trim(host_header))
      let allowed_http = "http://" <> host_lc
      let allowed_https = "https://" <> host_lc
      case origin_lc == allowed_http || origin_lc == allowed_https {
        True -> Ok(Nil)
        False ->
          Error(json_error(
            403,
            "forbidden_origin",
            "cross-origin state-changing requests are forbidden",
          ))
      }
    }
  }
}

fn check_json_content_type(req: wisp.Request) -> Result(Nil, wisp.Response) {
  case request.get_header(req, "content-type") {
    Ok(ct) -> {
      let media =
        ct
        |> string.split(";")
        |> fn(parts) {
          case parts {
            [first, ..] -> string.lowercase(string.trim(first))
            [] -> ""
          }
        }
      case media == "application/json" {
        True -> Ok(Nil)
        False ->
          Error(json_error(
            415,
            "unsupported_media_type",
            "Content-Type must be application/json",
          ))
      }
    }
    Error(_) ->
      Error(json_error(
        415,
        "unsupported_media_type",
        "Content-Type: application/json header is required",
      ))
  }
}

pub type AssetError {
  NotFound
  NotAcceptable
}

fn serve_web(req: wisp.Request) -> wisp.Response {
  let asset_path = case req.path {
    "/" | "" -> "/index.html"
    other -> other
  }
  let accept_encoding =
    request.get_header(req, "accept-encoding") |> result.unwrap("")
  let asset = case web_asset(asset_path, accept_encoding) {
    Ok(found) -> Ok(found)
    Error(NotAcceptable) -> Error(NotAcceptable)
    Error(NotFound) ->
      case string.contains(asset_path, ".") {
        True -> Error(NotFound)
        False -> web_asset("/index.html", accept_encoding)
      }
  }
  case asset {
    Error(NotFound) -> json_error(404, "not_found", "asset not found")
    Error(NotAcceptable) ->
      json_error(406, "not_acceptable", "no acceptable content encoding")
      |> response.set_header("vary", "accept-encoding")
    Ok(#(content_type, etag, cache_control, content_encoding, bytes)) -> {
      let matches_etag = case request.get_header(req, "if-none-match") {
        Ok(given) -> if_none_match_matches(given, etag)
        Error(_) -> False
      }
      let base = case matches_etag {
        True ->
          wisp.response(304)
          |> response.set_header("etag", etag)
          |> response.set_header("cache-control", cache_control)
          |> response.set_header("vary", "accept-encoding")
        False ->
          response.new(200)
          |> response.set_header("content-type", content_type)
          |> response.set_header("etag", etag)
          |> response.set_header("cache-control", cache_control)
          |> response.set_header("vary", "accept-encoding")
          |> response.set_body(wisp.Bytes(bytes_tree.from_bit_array(bytes)))
      }
      case content_encoding {
        "" -> base
        enc -> response.set_header(base, "content-encoding", enc)
      }
    }
  }
}

fn if_none_match_matches(header: String, etag: String) -> Bool {
  let trimmed = string.trim(header)
  case trimmed == "*" {
    True -> True
    False -> {
      let target = strip_weak_prefix(string.trim(etag))
      parse_etag_list(trimmed)
      |> list.any(fn(tag) { strip_weak_prefix(tag) == target })
    }
  }
}

fn parse_etag_list(raw: String) -> List(String) {
  split_etag_graphemes(string.to_graphemes(raw), False, False, [], [])
}

fn split_etag_graphemes(
  chars: List(String),
  in_quote: Bool,
  escaped: Bool,
  cur: List(String),
  acc: List(String),
) -> List(String) {
  case chars {
    [] -> finish_etag_token(cur, acc)
    [ch, ..rest] if escaped ->
      split_etag_graphemes(rest, in_quote, False, [ch, ..cur], acc)
    ["\\", ..rest] if in_quote ->
      split_etag_graphemes(rest, True, True, ["\\", ..cur], acc)
    ["\"", ..rest] ->
      split_etag_graphemes(rest, !in_quote, False, ["\"", ..cur], acc)
    [",", ..rest] if !in_quote ->
      split_etag_graphemes(rest, False, False, [], finish_etag_token(cur, acc))
    [ch, ..rest] ->
      split_etag_graphemes(rest, in_quote, False, [ch, ..cur], acc)
  }
}

fn finish_etag_token(cur: List(String), acc: List(String)) -> List(String) {
  let tok = cur |> list.reverse |> string.concat |> string.trim
  case tok {
    "" -> acc
    _ -> [tok, ..acc]
  }
}

fn strip_weak_prefix(tag: String) -> String {
  case string.starts_with(tag, "W/") {
    True -> string.drop_start(tag, 2)
    False -> tag
  }
}

fn mist_json_error(
  status: Int,
  code: String,
  message: String,
) -> Response(mist.ResponseData) {
  let body =
    json.to_string(
      json.object([
        #("code", json.string(code)),
        #("message", json.string(message)),
      ]),
    )
  response.new(status)
  |> response.set_header("content-type", "application/json")
  |> response.set_body(mist.Bytes(bytes_tree.from_string(body)))
}

fn json_error(status: Int, code: String, message: String) -> wisp.Response {
  wisp.json_response(
    json.to_string(
      json.object([
        #("code", json.string(code)),
        #("message", json.string(message)),
      ]),
    ),
    status,
  )
}

@external(erlang, "open_loop_ffi", "web_asset")
fn web_asset(
  path: String,
  accept_encoding: String,
) -> Result(#(String, String, String, String, BitArray), AssetError)
