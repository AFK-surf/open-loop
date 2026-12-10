//// HTTP server with clean middleware:
////   1. Principal auth: GitHub OAuth session, global token, or per-workspace
////      `ol_mcp_*` Bearer token; per-workspace `ol_conn_*` for `/v1/connect`.
////   2. Same-origin Origin + Sec-Fetch-Site check + JSON Content-Type guard.
////   3. Strict workspace-scoped /api/v1/*, /mcp, and /api/v1/events dispatch.

import gleam/bit_array
import gleam/bytes_tree
import gleam/dict
import gleam/dynamic
import gleam/dynamic/decode
import gleam/http.{Get, Post}
import gleam/http/request.{type Request}
import gleam/http/response.{type Response}
import gleam/int
import gleam/json
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import gleam/uri
import logging
import mist
import open_loop/auth.{type Principal, GlobalToken, LocalAdmin, ScopedMcp, User}
import open_loop/broker/port as broker
import open_loop/connector
import open_loop/events
import open_loop/github_app
import open_loop/ops.{type Context, Context, McpAccepted, McpJson}
import open_loop/registry
import open_loop/store
import open_loop/workspace
import wisp
import wisp/wisp_mist

pub fn serve(
  req: Request(mist.Connection),
  ctx: Context,
  secret_key_base: String,
) -> Response(mist.ResponseData) {
  let segments = request.path_segments(req)
  case req.method, segments {
    Get, ["v1", "connect"] ->
      case
        check_host(req, ctx),
        connector.verify_connector_auth(
          req,
          auth.is_required(ctx.auth),
          fn(tok) {
            workspace.verify_token(
              ctx.workspaces,
              tok,
              workspace.ConnectorToken,
            )
          },
        )
      {
        Error(resp), _ ->
          mist_json_error(
            resp.status,
            "forbidden",
            "Host header is not trusted for this instance",
          )
        Ok(_), Error(msg) -> mist_json_error(401, "unauthorized", msg)
        Ok(_), Ok(#(ws_id, token_id)) -> {
          let ws_name =
            workspace.get(ctx.workspaces, ws_id)
            |> result.map(fn(w) { w.name })
            |> option.from_result
          connector.handle_ws(
            req,
            ctx.connector,
            ctx.hub,
            ws_id,
            ws_name,
            token_id,
            fn() {
              case token_id {
                None -> True
                Some(id) -> workspace.is_token_active(ctx.workspaces, ws_id, id)
              }
            },
          )
        }
      }
    Get, ["api", "v1", "events"] ->
      case check_host(req, ctx), authenticate_req(req, ctx) {
        Error(resp), _ ->
          mist_json_error(
            resp.status,
            "forbidden",
            "Host header is not trusted for this instance",
          )
        Ok(_), Error(error) -> {
          let #(status, code, message) = auth_error_info(error)
          mist_json_error(status, code, message)
        }
        Ok(_), Ok(principal) -> {
          let req_ws = extract_events_workspace(req)
          let allowed = case req_ws {
            None -> True
            Some(ws_id) ->
              ops.can_access_workspace_principal(
                ctx.workspaces,
                principal,
                ws_id,
              )
          }
          case allowed {
            False ->
              mist_json_error(403, "forbidden", "workspace access denied")
            True -> {
              let allow_ws = fn(ev_ws: String) {
                let matches_filter = case req_ws {
                  None -> True
                  Some(target) -> ev_ws == target
                }
                matches_filter
                && ops.can_access_workspace_principal(
                  ctx.workspaces,
                  principal,
                  ev_ws,
                )
              }
              events.stream(req, ctx.hub, 15_000, allow_ws)
            }
          }
        }
      }
    _, _ -> wisp_mist.handler(handle_wisp(_, ctx), secret_key_base)(req)
  }
}

pub fn handle_wisp(req: wisp.Request, ctx: Context) -> wisp.Response {
  use <- wisp.rescue_crashes
  let resp = case check_host(req, ctx) {
    Error(r) -> r
    Ok(_) -> route_wisp(req, ctx)
  }
  with_security_headers(resp)
}

fn with_security_headers(resp: wisp.Response) -> wisp.Response {
  resp
  |> response.set_header("x-content-type-options", "nosniff")
  |> response.set_header("x-frame-options", "DENY")
  |> response.set_header("referrer-policy", "same-origin")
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
    Get, ["readyz"] -> {
      let st = store.health(ctx.store)
      let broker_healthy = result.is_ok(broker.health(ctx.broker))
      let registry_responsive = registry.responsive(ctx.registry)
      let ready =
        st.writable
        && st.active_skipped_records == 0
        && broker_healthy
        && registry_responsive
      let status = case ready {
        True -> 200
        False -> 503
      }
      wisp.json_response(
        json.to_string(
          json.object([
            #("ready", json.bool(ready)),
            #("service", json.string("open-loop")),
            #("version", json.string(ctx.version)),
            #("vcs_mode", json.string(ctx.vcs_mode)),
            #("monoid_mode", json.string(ctx.monoid_mode)),
            #("store_writable", json.bool(st.writable)),
            #("storage_mode", json.string(st.storage_mode)),
            #("broker_mode", json.string(ctx.broker.mode)),
            #("broker_healthy", json.bool(broker_healthy)),
            #("registry_responsive", json.bool(registry_responsive)),
            #("active_skipped_records", json.int(st.active_skipped_records)),
            #("quarantined_records", json.int(st.quarantined_records)),
            #("migrated_records", json.int(st.migrated_records)),
          ]),
        ),
        status,
      )
      |> response.set_header("cache-control", "no-store")
    }
    Get, ["openapi.json"] ->
      wisp.json_response(json.to_string(ops.openapi_json(ctx.version)), 200)
    Get, ["api", "v1", "auth", "status"] -> handle_auth_status(req, ctx)
    Post, ["api", "v1", "auth", "session"] -> handle_auth_session(req, ctx)
    Post, ["api", "v1", "auth", "logout"] -> handle_auth_logout(req, ctx)
    Get, ["api", "v1", "auth", "github"] -> handle_auth_github(req, ctx)
    Get, ["api", "v1", "auth", "github", "callback"] ->
      handle_auth_github_callback(req, ctx)
    Get, ["api", "v1", "auth", "github-app", "install"] ->
      handle_github_app_install(req, ctx)
    Get, ["api", "v1", "auth", "github-app", "connect"] ->
      handle_github_app_connect(req, ctx)
    Get, ["api", "v1", "auth", "github-app", "candidates"] ->
      handle_github_app_candidates(req, ctx)
    Post, ["api", "v1", "auth", "github-app", "connect"] ->
      handle_github_app_connect_bind(req, ctx)
    Get, ["api", "v1", "auth", "github-app", "callback"] ->
      handle_github_app_callback(req, ctx)
    Post, ["mcp"] -> {
      let started_at = broker.monotonic_ms()
      // The tool name is available only after the bounded body read.
      let ingress = ops.begin_request(ctx, ops.request_timeout_ms)
      use principal <- guard_mcp_mutation(req, ingress)
      use body <- require_request_body(req, ingress)
      let req_ctx =
        Context(
          ..ctx,
          actor: principal,
          active_workspace: extract_workspace_header(req),
        )
      case ops.handle_mcp_request_at(req_ctx, body, started_at) {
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
      let ctx = ops.begin_request(ctx, op.timeout_ms)
      let auth_needed = op.id != "health.get"
      let check = case auth_needed {
        True ->
          ops.before_dispatch(ctx, fn() { check_auth(req, ctx) })
          |> result.map_error(op_error)
          |> result.flatten
        False -> Ok(LocalAdmin)
      }
      case check {
        Error(resp) -> resp
        Ok(principal) -> {
          let req_ctx =
            Context(
              ..ctx,
              actor: principal,
              active_workspace: extract_workspace_header(req),
            )
          case req.method {
            Get -> {
              let query_args =
                wisp.get_query(req)
                |> list.fold(dict.new(), fn(acc, pair) {
                  let #(k, v) = pair
                  dict.insert(acc, k, dynamic.string(v))
                })
              run_matched_op(op, req_ctx, path_params, query_args)
            }
            _ -> {
              use _ <- guard_same_origin(req)
              use body_str <- require_request_body(req, ctx)
              // Only exact 0-byte empty body is exempt from JSON Content-Type.
              case body_str {
                "" -> run_matched_op(op, req_ctx, path_params, dict.new())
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
                          run_matched_op(op, req_ctx, path_params, body_args)
                      }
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
  case ops.execute(ctx, op, merged) {
    Ok(res) -> wisp.json_response(json.to_string(res.body), res.status)
    Error(err) -> op_error(err)
  }
}

fn require_request_body(
  req: wisp.Request,
  ctx: Context,
  next: fn(String) -> wisp.Response,
) -> wisp.Response {
  case ops.before_dispatch(ctx, fn() { wisp.read_body_bits(req) }) {
    Error(failure) ->
      // The client may still be uploading. Do not reuse this HTTP connection.
      op_error(failure) |> response.set_header("connection", "close")
    Ok(Error(_)) -> wisp.content_too_large()
    Ok(Ok(bits)) ->
      case bit_array.to_string(bits) {
        Ok(body) -> next(body)
        Error(_) -> wisp.bad_request("Invalid UTF-8 in request body")
      }
  }
}

fn op_error(err: ops.Failure) -> wisp.Response {
  let #(status, code, msg) = ops.failure_info(err)
  let reply = json_error(status, code, msg)
  case ops.retry_after(err) {
    Some(seconds) ->
      response.set_header(reply, "retry-after", int.to_string(seconds))
    None -> reply
  }
}

fn guard_mcp_mutation(
  req: wisp.Request,
  ctx: Context,
  next: fn(Principal) -> wisp.Response,
) -> wisp.Response {
  case ops.before_dispatch(ctx, fn() { authenticate_mcp_req(req, ctx) }) {
    Error(error) -> op_error(error)
    Ok(Error(error)) -> auth_error_response(error)
    Ok(Ok(principal)) -> guard_origin_and_json(req, fn(_) { next(principal) })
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
  case auth.is_required(ctx.auth) {
    True -> Ok(Nil)
    False ->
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
                "Host header is not trusted for this instance",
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

fn extract_workspace_header(req: Request(body)) -> Option(String) {
  case request.get_header(req, "x-open-loop-workspace") {
    Ok(raw) ->
      case string.trim(raw) {
        "" -> None
        ws -> Some(ws)
      }
    Error(_) -> None
  }
}

fn extract_events_workspace(req: Request(body)) -> Option(String) {
  let from_query = case req.query {
    None -> None
    Some(q) ->
      uri.parse_query(q)
      |> result.unwrap([])
      |> list.key_find("workspace")
      |> result.map(string.trim)
      |> result.try(fn(s) {
        case s {
          "" -> Error(Nil)
          v -> Ok(v)
        }
      })
      |> option.from_result
  }
  option.or(from_query, extract_workspace_header(req))
}

fn authenticate_req(
  req: Request(body),
  ctx: Context,
) -> Result(Principal, auth.AuthError) {
  auth.authenticate_principal(
    req,
    ctx.auth,
    fn(token) { verify_bearer(ctx, token, workspace.McpToken) },
    fn(uid) { known_member(ctx, uid) },
  )
}

fn authenticate_mcp_req(
  req: Request(body),
  ctx: Context,
) -> Result(Principal, auth.AuthError) {
  auth.authenticate_principal(
    req,
    ctx.auth,
    fn(token) {
      case verify_bearer(ctx, token, workspace.McpToken) {
        Ok(None) -> verify_bearer(ctx, token, workspace.ConnectorToken)
        result -> result
      }
    },
    fn(uid) { known_member(ctx, uid) },
  )
}

fn known_member(ctx: Context, user_id: String) -> Result(Bool, auth.AuthError) {
  workspace.is_known_member(ctx.workspaces, user_id)
  |> result.replace_error(auth.AuthUnavailable)
}

fn verify_bearer(
  ctx: Context,
  token: String,
  kind: workspace.TokenKind,
) -> Result(Option(#(String, String)), auth.AuthError) {
  workspace.verify_token_result(ctx.workspaces, token, kind)
  |> result.replace_error(auth.AuthUnavailable)
}

fn auth_error_info(error: auth.AuthError) -> #(Int, String, String) {
  case error {
    auth.Unauthorized(message) -> #(401, "unauthorized", message)
    auth.AuthUnavailable ->
      ops.failure_info(ops.Unavailable(
        "Workspace storage temporarily unavailable",
      ))
  }
}

fn auth_error_response(error: auth.AuthError) -> wisp.Response {
  let #(status, code, message) = auth_error_info(error)
  json_error(status, code, message)
}

fn auth_unavailable() -> wisp.Response {
  auth_error_response(auth.AuthUnavailable)
}

fn check_auth(
  req: Request(body),
  ctx: Context,
) -> Result(Principal, wisp.Response) {
  authenticate_req(req, ctx) |> result.map_error(auth_error_response)
}

fn workspaces_for_principal(
  ctx: Context,
  principal: Principal,
) -> Result(List(workspace.Workspace), workspace.WorkspaceError) {
  case principal {
    User(user_id, _) -> workspace.list_for_user(ctx.workspaces, user_id)
    ScopedMcp(ws_id, _) ->
      case workspace.get(ctx.workspaces, ws_id) {
        Ok(w) -> Ok([w])
        Error(workspace.WsNotFound(_)) -> Ok([])
        Error(error) -> Error(error)
      }
    LocalAdmin | GlobalToken ->
      case workspace.list_all(ctx.workspaces) {
        [] ->
          workspace.ensure_local(ctx.workspaces) |> result.map(fn(w) { [w] })
        all_ws -> Ok(all_ws)
      }
  }
}

fn pick_active_workspace(
  requested: Option(String),
  ws_list: List(workspace.Workspace),
) -> Option(String) {
  let valid_req = case requested {
    Some(id) ->
      case list.any(ws_list, fn(w) { w.id == id }) {
        True -> Some(id)
        False -> None
      }
    None -> None
  }
  case valid_req {
    Some(id) -> Some(id)
    None ->
      case ws_list {
        [first, ..] -> Some(first.id)
        [] -> None
      }
  }
}

fn handle_auth_status(req: wisp.Request, ctx: Context) -> wisp.Response {
  case authenticate_req(req, ctx) {
    Error(auth.AuthUnavailable) -> auth_unavailable()
    Error(auth.Unauthorized(_)) -> auth_status_response(ctx, None, [], None)
    Ok(principal) ->
      case workspaces_for_principal(ctx, principal) {
        Error(_) -> auth_unavailable()
        Ok(ws_list) -> {
          let active =
            pick_active_workspace(extract_workspace_header(req), ws_list)
          auth_status_response(ctx, Some(principal), ws_list, active)
        }
      }
  }
}

fn auth_status_response(
  ctx: Context,
  principal: Option(Principal),
  ws_list: List(workspace.Workspace),
  active_ws: Option(String),
) -> wisp.Response {
  let #(user_json, user_id_json) = case principal {
    None -> #(json.null(), json.null())
    Some(LocalAdmin) -> #(json.null(), json.string("local"))
    Some(GlobalToken) -> #(json.string("token"), json.string("token"))
    Some(ScopedMcp(_, tok_id)) -> #(json.string("mcp"), json.string(tok_id))
    Some(User(uid, login)) -> #(json.string(login), json.string(uid))
  }
  let gh_app_slug = case ctx.github_app {
    Some(app) -> json.string(github_app.config(app).slug)
    None -> json.null()
  }
  wisp.json_response(
    json.to_string(
      json.object([
        #("auth_required", json.bool(auth.is_required(ctx.auth))),
        #("authenticated", json.bool(option.is_some(principal))),
        #("user", user_json),
        #("user_id", user_id_json),
        #("providers", json.array(auth.providers(ctx.auth), json.string)),
        #("workspaces", json.array(ws_list, workspace.summary_to_json)),
        #("active_workspace", json.nullable(active_ws, json.string)),
        #("vcs_mode", json.string(ctx.vcs_mode)),
        #("github_app_configured", json.bool(option.is_some(ctx.github_app))),
        #("github_app_slug", gh_app_slug),
      ]),
    ),
    200,
  )
  |> response.set_header("cache-control", "no-store")
}

fn handle_auth_session(req: wisp.Request, ctx: Context) -> wisp.Response {
  use _ <- guard_origin_and_json(req)
  case auth.has_token(ctx.auth) {
    False ->
      json_error(
        400,
        "invalid_argument",
        "Token sign-in is not enabled on this server",
      )
      |> response.set_header("cache-control", "no-store")
    True -> {
      use body_str <- wisp.require_string_body(req)
      case json.parse(body_str, decode.at(["token"], decode.string)) {
        Error(_) ->
          json_error(400, "invalid_json", "expected JSON object with token")
          |> response.set_header("cache-control", "no-store")
        Ok(given) ->
          case auth.verify_token_secret(ctx.auth, string.trim(given)) {
            False ->
              json_error(401, "unauthorized", "Invalid access token")
              |> response.set_header("cache-control", "no-store")
            True -> {
              let secure = auth.is_https_request(req, ctx.auth)
              let cookie_val =
                auth.mint_session_cookie(
                  ctx.auth,
                  "token",
                  "token",
                  "token",
                  auth.now_ms() / 1000,
                )
              let set_cookie =
                auth.set_cookie_header(
                  auth.session_cookie_name,
                  cookie_val,
                  "/",
                  auth.session_ttl_seconds,
                  secure,
                )
              wisp.json_response(
                json.to_string(
                  json.object([
                    #("authenticated", json.bool(True)),
                    #("user", json.string("token")),
                  ]),
                ),
                200,
              )
              |> response.set_header("cache-control", "no-store")
              |> response.prepend_header("set-cookie", set_cookie)
            }
          }
      }
    }
  }
}

fn handle_auth_logout(req: wisp.Request, ctx: Context) -> wisp.Response {
  use _ <- guard_same_origin(req)
  let secure = auth.is_https_request(req, ctx.auth)
  let clear_cookie =
    auth.clear_cookie_header(auth.session_cookie_name, "/", secure)
  wisp.json_response(
    json.to_string(json.object([#("authenticated", json.bool(False))])),
    200,
  )
  |> response.set_header("cache-control", "no-store")
  |> response.prepend_header("set-cookie", clear_cookie)
}

fn handle_auth_github(req: wisp.Request, ctx: Context) -> wisp.Response {
  case auth.has_github(ctx.auth) {
    False ->
      json_error(404, "not_found", "GitHub OAuth is not configured")
      |> response.set_header("cache-control", "no-store")
    True -> {
      let query = wisp.get_query(req)
      let invite =
        list.key_find(query, "invite")
        |> result.map(string.trim)
        |> result.try(fn(s) {
          case s {
            "" -> Error(Nil)
            v -> Ok(v)
          }
        })
        |> option.from_result
      let state = auth.random_hex(24)
      let redirect_uri =
        auth.public_origin(req, ctx.auth) <> "/api/v1/auth/github/callback"
      case auth.build_github_authorize_url(ctx.auth, redirect_uri, state) {
        Error(msg) ->
          json_error(500, "internal_error", msg)
          |> response.set_header("cache-control", "no-store")
        Ok(target_url) -> {
          let secure = auth.is_https_request(req, ctx.auth)
          let signed_state =
            auth.mint_oauth_state_cookie(
              ctx.auth,
              state,
              invite,
              auth.now_ms() / 1000,
            )
          let state_cookie =
            auth.set_cookie_header(
              auth.oauth_state_cookie_name,
              signed_state,
              "/api/v1/auth/github/callback",
              auth.oauth_state_ttl_seconds,
              secure,
            )
          wisp.response(302)
          |> response.set_header("location", target_url)
          |> response.set_header("cache-control", "no-store")
          |> response.prepend_header("set-cookie", state_cookie)
        }
      }
    }
  }
}

fn handle_auth_github_callback(
  req: wisp.Request,
  ctx: Context,
) -> wisp.Response {
  let secure = auth.is_https_request(req, ctx.auth)
  let clear_state =
    auth.clear_cookie_header(
      auth.oauth_state_cookie_name,
      "/api/v1/auth/github/callback",
      secure,
    )
  let fail_redirect = fn(code: String) {
    wisp.response(302)
    |> response.set_header("location", "/?auth_error=" <> code)
    |> response.set_header("cache-control", "no-store")
    |> response.prepend_header("set-cookie", clear_state)
  }
  let ok_redirect = fn(user_id: String, login: String, dest: String) {
    let session_val =
      auth.mint_session_cookie(
        ctx.auth,
        user_id,
        login,
        "github",
        auth.now_ms() / 1000,
      )
    let session_cookie =
      auth.set_cookie_header(
        auth.session_cookie_name,
        session_val,
        "/",
        auth.session_ttl_seconds,
        secure,
      )
    wisp.response(302)
    |> response.set_header("location", dest)
    |> response.set_header("cache-control", "no-store")
    |> response.prepend_header("set-cookie", clear_state)
    |> response.prepend_header("set-cookie", session_cookie)
  }
  case auth.has_github(ctx.auth) {
    False -> fail_redirect("oauth_failed")
    True -> {
      let query = wisp.get_query(req)
      let code_opt = list.key_find(query, "code") |> option.from_result
      let state_opt = list.key_find(query, "state") |> option.from_result
      let cookie_state_opt =
        request.get_header(req, "cookie")
        |> result.map(fn(h) {
          auth.extract_cookie(h, auth.oauth_state_cookie_name)
        })
        |> result.unwrap(None)
      case code_opt, state_opt, cookie_state_opt {
        Some(code), Some(given_state), Some(signed_cookie)
          if code != "" && given_state != ""
        ->
          case
            auth.verify_oauth_state_cookie(
              ctx.auth,
              signed_cookie,
              given_state,
              auth.now_ms() / 1000,
            )
          {
            Error(_) -> fail_redirect("invalid_state")
            Ok(invite_opt) -> {
              let redirect_uri =
                auth.public_origin(req, ctx.auth)
                <> "/api/v1/auth/github/callback"
              case auth.exchange_github_code(ctx.auth, code, redirect_uri) {
                Error(err_code) -> fail_redirect(err_code)
                Ok(auth.GithubIdentity(user_id:, login:)) -> {
                  let finish_login = fn(dest: String) {
                    case workspace.ensure_user(ctx.workspaces, user_id, login) {
                      Ok(_) -> ok_redirect(user_id, login, dest)
                      Error(_) -> auth_unavailable()
                    }
                  }
                  let allowed = fn() {
                    auth.github_user_access(
                      ctx.auth,
                      login,
                      user_id,
                      known_member(ctx, _),
                    )
                  }
                  case invite_opt {
                    Some(invite) ->
                      case
                        workspace.accept_invite(
                          ctx.workspaces,
                          invite,
                          user_id,
                          login,
                        )
                      {
                        Ok(joined) ->
                          finish_login("/w/" <> uri.percent_encode(joined.id))
                        Error(workspace.WsIoError(_)) -> auth_unavailable()
                        Error(_) ->
                          case allowed() {
                            Ok(True) -> finish_login("/?invite_error=invalid")
                            Ok(False) -> fail_redirect("invite_invalid")
                            Error(_) -> auth_unavailable()
                          }
                      }
                    None ->
                      case allowed() {
                        Ok(True) -> finish_login("/")
                        Ok(False) -> fail_redirect("not_allowed")
                        Error(_) -> auth_unavailable()
                      }
                  }
                }
              }
            }
          }
        _, _, _ -> fail_redirect("invalid_state")
      }
    }
  }
}

fn handle_github_app_install(req: wisp.Request, ctx: Context) -> wisp.Response {
  start_github_app_redirect(req, ctx, fn(app, _redirect_uri, state_tok) {
    github_app.install_url(github_app.config(app), state_tok)
  })
}

fn handle_github_app_connect(req: wisp.Request, ctx: Context) -> wisp.Response {
  start_github_app_redirect(req, ctx, fn(app, redirect_uri, state_tok) {
    github_app.connect_oauth_url(
      github_app.config(app),
      redirect_uri,
      state_tok,
    )
  })
}

fn start_github_app_redirect(
  req: wisp.Request,
  ctx: Context,
  build_dest: fn(github_app.GitHubApp, String, String) -> String,
) -> wisp.Response {
  case ctx.github_app {
    None ->
      wisp.response(302)
      |> response.set_header("location", "/?github_error=not_configured")
      |> response.set_header("cache-control", "no-store")
    Some(app) ->
      case authenticate_req(req, ctx) {
        Error(auth.AuthUnavailable) -> auth_unavailable()
        Ok(User(user_id:, ..)) -> {
          let query = wisp.get_query(req)
          let ws_id =
            list.key_find(query, "workspace")
            |> result.map(string.trim)
            |> result.unwrap("")
          case
            ws_id != "" && workspace.is_member(ctx.workspaces, ws_id, user_id)
          {
            False ->
              wisp.response(302)
              |> response.set_header("location", "/?github_error=forbidden")
              |> response.set_header("cache-control", "no-store")
            True -> {
              let state_tok = auth.random_hex(24)
              let signed =
                auth.mint_gh_install_state_cookie(
                  ctx.auth,
                  state_tok,
                  ws_id,
                  user_id,
                  None,
                  auth.now_ms() / 1000,
                )
              let secure = auth.is_https_request(req, ctx.auth)
              let cookie =
                auth.set_cookie_header(
                  auth.gh_install_state_cookie_name,
                  signed,
                  "/api/v1/auth/github-app/callback",
                  auth.oauth_state_ttl_seconds,
                  secure,
                )
              let redirect_uri =
                auth.public_origin(req, ctx.auth)
                <> "/api/v1/auth/github-app/callback"
              let dest = build_dest(app, redirect_uri, state_tok)
              wisp.response(302)
              |> response.set_header("location", dest)
              |> response.set_header("cache-control", "no-store")
              |> response.prepend_header("set-cookie", cookie)
            }
          }
        }
        _ ->
          wisp.response(302)
          |> response.set_header("location", "/?github_error=signin_required")
          |> response.set_header("cache-control", "no-store")
      }
  }
}

fn handle_github_app_candidates(
  req: wisp.Request,
  ctx: Context,
) -> wisp.Response {
  case ctx.github_app {
    None ->
      wisp.json_response(
        json.to_string(
          json.object([#("candidates", json.array([], fn(x) { x }))]),
        ),
        200,
      )
    Some(app) ->
      case authenticate_req(req, ctx) {
        Error(auth.AuthUnavailable) -> auth_unavailable()
        Ok(User(user_id:, ..)) -> {
          let query = wisp.get_query(req)
          let ws_id =
            list.key_find(query, "workspace")
            |> result.map(string.trim)
            |> result.unwrap("")
          case
            ws_id != "" && workspace.is_member(ctx.workspaces, ws_id, user_id)
          {
            False ->
              json_error(403, "forbidden", "not a member of this workspace")
            True -> {
              let existing_ids = case workspace.get(ctx.workspaces, ws_id) {
                Ok(ws) ->
                  list.map(ws.github_installations, fn(i) { i.installation_id })
                Error(_) -> []
              }
              case github_app.get_connect_candidates(app, ws_id, user_id) {
                Error(reason) -> json_error(503, "unavailable", reason)
                Ok(candidates) -> {
                  let items =
                    candidates
                    |> list.filter(fn(c) {
                      !list.contains(existing_ids, c.installation_id)
                    })
                  let encoded =
                    json.object([
                      #(
                        "candidates",
                        json.array(items, fn(c) {
                          json.object([
                            #("installation_id", json.int(c.installation_id)),
                            #("account_login", json.string(c.account_login)),
                            #("account_type", json.string(c.account_type)),
                          ])
                        }),
                      ),
                    ])
                  wisp.json_response(json.to_string(encoded), 200)
                  |> response.set_header("cache-control", "no-store")
                }
              }
            }
          }
        }
        _ -> json_error(401, "unauthorized", "GitHub sign-in required")
      }
  }
}

fn handle_github_app_connect_bind(
  req: wisp.Request,
  ctx: Context,
) -> wisp.Response {
  case check_same_origin(req), check_json_content_type(req) {
    Error(resp), _ | _, Error(resp) -> resp
    Ok(_), Ok(_) ->
      case ctx.github_app {
        None ->
          json_error(
            400,
            "not_configured",
            "GitHub App integration is not enabled on this server",
          )
        Some(app) ->
          case authenticate_req(req, ctx) {
            Error(auth.AuthUnavailable) -> auth_unavailable()
            Ok(User(user_id:, ..)) -> {
              use body <- wisp.require_string_body(req)
              let dec = {
                use ws_id <- decode.field("workspace_id", decode.string)
                use inst_id <- decode.field("installation_id", decode.int)
                decode.success(#(string.trim(ws_id), inst_id))
              }
              case json.parse(body, dec) {
                Error(_) ->
                  json_error(
                    400,
                    "invalid_request",
                    "workspace_id and installation_id are required",
                  )
                Ok(#(ws_id, inst_id)) ->
                  case
                    ws_id != ""
                    && inst_id > 0
                    && workspace.is_member(ctx.workspaces, ws_id, user_id)
                  {
                    False ->
                      json_error(
                        403,
                        "forbidden",
                        "not a member of this workspace",
                      )
                    True ->
                      case
                        github_app.consume_connect_candidate(
                          app,
                          ws_id,
                          user_id,
                          inst_id,
                        )
                      {
                        Error(reason) ->
                          json_error(409, "session_expired", reason)
                        Ok(info) ->
                          case
                            workspace.bind_github_installation(
                              ctx.workspaces,
                              ws_id,
                              info.installation_id,
                              info.account_login,
                              info.account_type,
                              user_id,
                            )
                          {
                            Ok(_) ->
                              wisp.json_response(
                                json.to_string(
                                  json.object([
                                    #("ok", json.bool(True)),
                                    #(
                                      "installation_id",
                                      json.int(info.installation_id),
                                    ),
                                    #(
                                      "account_login",
                                      json.string(info.account_login),
                                    ),
                                  ]),
                                ),
                                200,
                              )
                            Error(_) ->
                              json_error(
                                500,
                                "save_failed",
                                "failed to save GitHub installation",
                              )
                          }
                      }
                  }
              }
            }
            _ -> json_error(401, "unauthorized", "GitHub sign-in required")
          }
      }
  }
}

fn handle_github_app_callback(
  req: wisp.Request,
  ctx: Context,
) -> wisp.Response {
  let secure = auth.is_https_request(req, ctx.auth)
  let clear_state =
    auth.clear_cookie_header(
      auth.gh_install_state_cookie_name,
      "/api/v1/auth/github-app/callback",
      secure,
    )
  let redirect_param = fn(ws_opt: Option(String), key: String, val: String) {
    let base = case ws_opt {
      Some(ws_id) if ws_id != "" ->
        "/w/" <> uri.percent_encode(ws_id) <> "/settings/github"
      _ -> "/"
    }
    wisp.response(302)
    |> response.set_header("location", base <> "?" <> key <> "=" <> val)
    |> response.set_header("cache-control", "no-store")
    |> response.prepend_header("set-cookie", clear_state)
  }
  let redirect_err = fn(ws_opt: Option(String), code: String) {
    redirect_param(ws_opt, "github_error", code)
  }
  let redirect_notice = fn(ws_id: String, code: String) {
    redirect_param(Some(ws_id), "github_notice", code)
  }
  case ctx.github_app {
    None -> redirect_err(None, "not_configured")
    Some(app) ->
      case authenticate_req(req, ctx) {
        Error(auth.AuthUnavailable) -> auth_unavailable()
        Ok(User(user_id:, ..)) -> {
          let query = wisp.get_query(req)
          let setup_action =
            list.key_find(query, "setup_action")
            |> result.map(string.trim)
            |> result.unwrap("")
          let oauth_error =
            list.key_find(query, "error")
            |> result.map(string.trim)
            |> result.unwrap("")
          let inst_raw =
            list.key_find(query, "installation_id")
            |> result.map(string.trim)
            |> result.unwrap("")
          let state_raw =
            list.key_find(query, "state")
            |> result.map(string.trim)
            |> result.unwrap("")
          let code_opt =
            list.key_find(query, "code")
            |> result.map(string.trim)
            |> option.from_result
          let cookie_state_opt =
            request.get_header(req, "cookie")
            |> result.map(fn(h) {
              auth.extract_cookie(h, auth.gh_install_state_cookie_name)
            })
            |> result.unwrap(None)
          case state_raw != "", cookie_state_opt {
            True, Some(signed_cookie) ->
              case
                auth.verify_gh_install_state_cookie(
                  ctx.auth,
                  signed_cookie,
                  state_raw,
                  user_id,
                  auth.now_ms() / 1000,
                )
              {
                Error(_) -> redirect_err(None, "invalid_state")
                Ok(#(ws_id, pending_inst_opt)) ->
                  case workspace.is_member(ctx.workspaces, ws_id, user_id) {
                    False -> redirect_err(None, "forbidden")
                    True ->
                      case
                        setup_action,
                        oauth_error != "",
                        int.parse(inst_raw),
                        code_opt
                      {
                        "request", _, _, _ ->
                          redirect_notice(ws_id, "install_requested")
                        _, True, _, _ ->
                          redirect_err(Some(ws_id), "access_denied")
                        _, False, Ok(inst_id), _ if inst_id > 0 -> {
                          let cfg = github_app.config(app)
                          case github_app.fetch_installation(cfg, inst_id) {
                            Error(reason) -> {
                              logging.log(
                                logging.Warning,
                                "github app callback fetch_installation failed (ws="
                                  <> ws_id
                                  <> ", inst="
                                  <> int.to_string(inst_id)
                                  <> "): "
                                  <> reason,
                              )
                              redirect_err(Some(ws_id), "verify_failed")
                            }
                            Ok(info) -> {
                              let has_code = case code_opt {
                                Some(c) if c != "" -> True
                                _ -> False
                              }
                              let redirect_uri =
                                auth.public_origin(req, ctx.auth)
                                <> "/api/v1/auth/github-app/callback"
                              case
                                info.suspended,
                                has_code,
                                info.account_type,
                                pending_inst_opt
                              {
                                True, _, _, _ -> {
                                  logging.log(
                                    logging.Warning,
                                    "github app callback rejected suspended installation (ws="
                                      <> ws_id
                                      <> ", inst="
                                      <> int.to_string(inst_id)
                                      <> ")",
                                  )
                                  redirect_err(Some(ws_id), "access_denied")
                                }
                                // GitHub install callbacks omit `code` when "Request user authorization
                                // during installation" is disabled or routed via Setup URL. Seamlessly
                                // chain into GitHub OAuth to verify user access to this org installation
                                // instead of forcing a manual "Connect Existing" retry.
                                False, False, acct, None if acct != "User" -> {
                                  let fresh_state = auth.random_hex(24)
                                  let fresh_signed =
                                    auth.mint_gh_install_state_cookie(
                                      ctx.auth,
                                      fresh_state,
                                      ws_id,
                                      user_id,
                                      Some(inst_id),
                                      auth.now_ms() / 1000,
                                    )
                                  let fresh_cookie =
                                    auth.set_cookie_header(
                                      auth.gh_install_state_cookie_name,
                                      fresh_signed,
                                      "/api/v1/auth/github-app/callback",
                                      auth.oauth_state_ttl_seconds,
                                      secure,
                                    )
                                  wisp.response(302)
                                  |> response.set_header(
                                    "location",
                                    github_app.connect_oauth_url(
                                      cfg,
                                      redirect_uri,
                                      fresh_state,
                                    ),
                                  )
                                  |> response.set_header(
                                    "cache-control",
                                    "no-store",
                                  )
                                  |> response.prepend_header(
                                    "set-cookie",
                                    fresh_cookie,
                                  )
                                }
                                _, _, _, _ ->
                                  case
                                    github_app.verify_user_installation_access(
                                      cfg,
                                      user_id,
                                      info,
                                      code_opt,
                                      redirect_uri,
                                    )
                                  {
                                    Error(reason) -> {
                                      logging.log(
                                        logging.Warning,
                                        "github app callback verification denied (ws="
                                          <> ws_id
                                          <> ", inst="
                                          <> int.to_string(inst_id)
                                          <> "): "
                                          <> reason,
                                      )
                                      redirect_err(Some(ws_id), "access_denied")
                                    }
                                    Ok(_) ->
                                      case
                                        workspace.bind_github_installation(
                                          ctx.workspaces,
                                          ws_id,
                                          info.installation_id,
                                          info.account_login,
                                          info.account_type,
                                          user_id,
                                        )
                                      {
                                        Ok(_) ->
                                          redirect_notice(ws_id, "connected")
                                        Error(_) ->
                                          redirect_err(
                                            Some(ws_id),
                                            "save_failed",
                                          )
                                      }
                                  }
                              }
                            }
                          }
                        }
                        _, False, _, Some(code) if code != "" -> {
                          let cfg = github_app.config(app)
                          let redirect_uri =
                            auth.public_origin(req, ctx.auth)
                            <> "/api/v1/auth/github-app/callback"
                          case
                            github_app.list_user_installations_by_code(
                              cfg,
                              user_id,
                              code,
                              redirect_uri,
                            )
                          {
                            Error(reason) -> {
                              logging.log(
                                logging.Warning,
                                "github app oauth callback failed (ws="
                                  <> ws_id
                                  <> "): "
                                  <> reason,
                              )
                              redirect_err(Some(ws_id), "access_denied")
                            }
                            Ok(accessible) ->
                              case pending_inst_opt {
                                Some(target_inst_id) ->
                                  case
                                    list.find(accessible, fn(i) {
                                      i.installation_id == target_inst_id
                                    })
                                  {
                                    Ok(info) ->
                                      case
                                        workspace.bind_github_installation(
                                          ctx.workspaces,
                                          ws_id,
                                          info.installation_id,
                                          info.account_login,
                                          info.account_type,
                                          user_id,
                                        )
                                      {
                                        Ok(_) ->
                                          redirect_notice(ws_id, "connected")
                                        Error(_) ->
                                          redirect_err(
                                            Some(ws_id),
                                            "save_failed",
                                          )
                                      }
                                    Error(_) -> {
                                      logging.log(
                                        logging.Warning,
                                        "github app chained oauth denied: user lacks access to installation "
                                          <> int.to_string(target_inst_id)
                                          <> " (ws="
                                          <> ws_id
                                          <> ")",
                                      )
                                      redirect_err(Some(ws_id), "access_denied")
                                    }
                                  }
                                None ->
                                  case accessible {
                                    [] -> {
                                      // User has no installations of this GitHub App yet — send straight to install flow.
                                      let fresh_state = auth.random_hex(24)
                                      let fresh_signed =
                                        auth.mint_gh_install_state_cookie(
                                          ctx.auth,
                                          fresh_state,
                                          ws_id,
                                          user_id,
                                          None,
                                          auth.now_ms() / 1000,
                                        )
                                      let fresh_cookie =
                                        auth.set_cookie_header(
                                          auth.gh_install_state_cookie_name,
                                          fresh_signed,
                                          "/api/v1/auth/github-app/callback",
                                          auth.oauth_state_ttl_seconds,
                                          secure,
                                        )
                                      wisp.response(302)
                                      |> response.set_header(
                                        "location",
                                        github_app.install_url(cfg, fresh_state),
                                      )
                                      |> response.set_header(
                                        "cache-control",
                                        "no-store",
                                      )
                                      |> response.prepend_header(
                                        "set-cookie",
                                        fresh_cookie,
                                      )
                                    }
                                    _ -> {
                                      let existing_ids = case
                                        workspace.get(ctx.workspaces, ws_id)
                                      {
                                        Ok(ws) ->
                                          list.map(
                                            ws.github_installations,
                                            fn(i) { i.installation_id },
                                          )
                                        Error(_) -> []
                                      }
                                      let unbound =
                                        list.filter(accessible, fn(i) {
                                          !list.contains(
                                            existing_ids,
                                            i.installation_id,
                                          )
                                        })
                                      case accessible, unbound {
                                        _, [] ->
                                          redirect_notice(
                                            ws_id,
                                            "already_connected",
                                          )
                                        [only], [_] ->
                                          case
                                            workspace.bind_github_installation(
                                              ctx.workspaces,
                                              ws_id,
                                              only.installation_id,
                                              only.account_login,
                                              only.account_type,
                                              user_id,
                                            )
                                          {
                                            Ok(_) ->
                                              redirect_notice(
                                                ws_id,
                                                "connected",
                                              )
                                            Error(_) ->
                                              redirect_err(
                                                Some(ws_id),
                                                "save_failed",
                                              )
                                          }
                                        _, _ ->
                                          case
                                            github_app.put_connect_candidates(
                                              app,
                                              ws_id,
                                              user_id,
                                              unbound,
                                            )
                                          {
                                            Ok(_) ->
                                              redirect_notice(
                                                ws_id,
                                                "pick_account",
                                              )
                                            Error(_) ->
                                              redirect_err(
                                                Some(ws_id),
                                                "save_failed",
                                              )
                                          }
                                      }
                                    }
                                  }
                              }
                          }
                        }
                        _, _, _, _ -> redirect_err(Some(ws_id), "invalid_state")
                      }
                  }
              }
            _, _ -> redirect_err(None, "invalid_state")
          }
        }
        _ -> redirect_err(None, "signin_required")
      }
  }
}

fn check_same_origin(req: wisp.Request) -> Result(Nil, wisp.Response) {
  let cross_site = case request.get_header(req, "sec-fetch-site") {
    Ok(v) -> string.lowercase(string.trim(v)) == "cross-site"
    Error(_) -> False
  }
  case cross_site {
    True ->
      Error(json_error(
        403,
        "forbidden_origin",
        "cross-site state-changing requests are forbidden",
      ))
    False ->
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
  split_etag_graphemes(string.to_graphemes(raw), False, [], [])
}

fn split_etag_graphemes(
  chars: List(String),
  in_quote: Bool,
  cur: List(String),
  acc: List(String),
) -> List(String) {
  case chars {
    [] -> finish_etag_token(cur, acc)
    ["\"", ..rest] -> split_etag_graphemes(rest, !in_quote, ["\"", ..cur], acc)
    [",", ..rest] if !in_quote ->
      split_etag_graphemes(rest, False, [], finish_etag_token(cur, acc))
    [ch, ..rest] -> split_etag_graphemes(rest, in_quote, [ch, ..cur], acc)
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
