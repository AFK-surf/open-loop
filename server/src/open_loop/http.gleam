//// HTTP server: embedded Invar Web UI, SSE event stream, /openapi.json, /mcp,
//// and /api/v1/* dispatched strictly through ops.gleam.

import gleam/bytes_tree
import gleam/dict
import gleam/dynamic
import gleam/dynamic/decode
import gleam/http.{Get, Post}
import gleam/http/request.{type Request}
import gleam/http/response.{type Response}
import gleam/json
import gleam/option.{None, Some}
import gleam/string
import mist
import open_loop/events
import open_loop/ops.{type Context}
import wisp
import wisp/wisp_mist

pub fn serve(
  req: Request(mist.Connection),
  ctx: Context,
  secret_key_base: String,
) -> Response(mist.ResponseData) {
  let segments = request.path_segments(req)
  case req.method, segments {
    Get, ["api", "v1", "events"] -> events.stream(req, ctx.hub, 15_000)
    _, _ -> wisp_mist.handler(handle_wisp(_, ctx), secret_key_base)(req)
  }
}

pub fn handle_wisp(req: wisp.Request, ctx: Context) -> wisp.Response {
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
      use body <- wisp.require_string_body(req)
      let #(status, reply) = ops.handle_mcp_request(ctx, body)
      wisp.json_response(json.to_string(reply), status)
    }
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
      use body_str <- wisp.require_string_body(req)
      let body_dict = case string.trim(body_str) {
        "" -> Ok(dict.new())
        trimmed ->
          json.parse(trimmed, decode.dict(decode.string, decode.dynamic))
      }
      case body_dict {
        Error(_) -> json_error(400, "invalid_json", "invalid JSON request body")
        Ok(body_args) -> {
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
      }
    }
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
      response.new(200)
      |> response.set_header("content-type", content_type)
      |> response.set_header("etag", etag)
      |> response.set_header("cache-control", cache_control)
      |> response.set_body(wisp.Bytes(bytes_tree.from_bit_array(bytes)))
  }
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
