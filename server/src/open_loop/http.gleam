//// HTTP server with unified security middleware:
////   1. Anti-DNS-rebinding Host allowlist (all requests in loopback tokenless mode)
////   2. Constant-time Bearer token auth (when OPEN_LOOP_TOKEN is set)
////   3. Same-origin Origin + Content-Type: application/json mutation guard
////   4. Strict /api/v1/* dispatch through ops.gleam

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
      case check_loopback_host(req, ctx), check_auth(req, ctx) {
        Error(resp), _ ->
          mist_json_error(
            resp.status,
            "forbidden_host",
            "host header must be loopback in tokenless mode",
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
  case check_loopback_host(req, ctx) {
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
              use _ <- guard_origin_and_json(req)
              use body_str <- wisp.require_string_body(req)
              let body_dict = case string.trim(body_str) {
                "" -> Ok(dict.new())
                trimmed ->
                  json.parse(
                    trimmed,
                    decode.dict(decode.string, decode.dynamic),
                  )
              }
              case body_dict {
                Error(_) ->
                  json_error(400, "invalid_json", "invalid JSON request body")
                Ok(body_args) -> run_matched_op(op, ctx, path_params, body_args)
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

/// Anti-DNS-rebinding guard: when running without OPEN_LOOP_TOKEN (loopback only),
/// every request must carry a loopback Host header (`127.0.0.1`, `localhost`, `[::1]`).
pub fn is_loopback_host(raw_host: String) -> Bool {
  let h = string.lowercase(string.trim(raw_host))
  case string.starts_with(h, "[::1]") {
    True ->
      h == "[::1]"
      || {
        string.starts_with(h, "[::1]:")
        && is_valid_port(string.drop_start(h, 6))
      }
    False ->
      case string.split_once(h, ":") {
        Ok(#(name, port_str)) ->
          { name == "127.0.0.1" || name == "localhost" }
          && is_valid_port(port_str)
        Error(_) -> h == "127.0.0.1" || h == "localhost"
      }
  }
}

fn is_valid_port(s: String) -> Bool {
  case int.parse(s) {
    Ok(p) -> p > 0 && p <= 65_535
    Error(_) -> False
  }
}

fn check_loopback_host(
  req: Request(body),
  ctx: Context,
) -> Result(Nil, wisp.Response) {
  case ctx.auth_token {
    Some(_) -> Ok(Nil)
    None -> {
      let host_val =
        request.get_header(req, "host")
        |> result.unwrap(req.host)
      case is_loopback_host(host_val) {
        True -> Ok(Nil)
        False ->
          Error(json_error(
            403,
            "forbidden_host",
            "non-loopback Host header rejected in tokenless loopback mode",
          ))
      }
    }
  }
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

fn serve_web(req: wisp.Request) -> wisp.Response {
  let asset_path = case req.path {
    "/" | "" -> "/index.html"
    other -> other
  }
  let asset = case web_asset(asset_path) {
    Ok(found) -> Ok(found)
    Error(_) ->
      case string.contains(asset_path, ".") {
        True -> Error(Nil)
        False -> web_asset("/index.html")
      }
  }
  case asset {
    Error(_) -> json_error(404, "not_found", "asset not found")
    Ok(#(content_type, etag, cache_control, bytes)) ->
      case request.get_header(req, "if-none-match") {
        Ok(given) if given == etag ->
          wisp.response(304)
          |> response.set_header("etag", etag)
          |> response.set_header("cache-control", cache_control)
        _ ->
          response.new(200)
          |> response.set_header("content-type", content_type)
          |> response.set_header("etag", etag)
          |> response.set_header("cache-control", cache_control)
          |> response.set_body(wisp.Bytes(bytes_tree.from_bit_array(bytes)))
      }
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
fn web_asset(path: String) -> Result(#(String, String, String, BitArray), Nil)
