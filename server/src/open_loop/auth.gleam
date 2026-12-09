//// Authentication, HMAC-signed HttpOnly session cookies, GitHub OAuth,
//// and multi-tenant Principal resolution (LocalAdmin, GlobalToken,
//// ScopedMcp, and GitHub User identified by immutable `gh:<numeric_id>`).

import gleam/bit_array
import gleam/crypto
import gleam/dynamic/decode
import gleam/http
import gleam/http/request.{type Request}
import gleam/httpc
import gleam/int
import gleam/json
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import gleam/uri

pub const session_cookie_name = "open_loop_session"

pub const oauth_state_cookie_name = "open_loop_oauth_state"

pub const gh_install_state_cookie_name = "open_loop_gh_install_state"

pub const session_ttl_seconds = 604_800

pub const oauth_state_ttl_seconds = 600

pub type AuthConfig {
  AuthConfig(
    token: Option(String),
    github_client_id: Option(String),
    github_client_secret: Option(String),
    github_allowed_users: List(String),
    github_allow_any: Bool,
    public_url: Option(String),
    session_key: BitArray,
    github_oauth_base: String,
    github_api_base: String,
  )
}

pub type Principal {
  LocalAdmin
  GlobalToken
  ScopedMcp(workspace_id: String, token_id: String)
  User(user_id: String, login: String)
}

pub type GithubIdentity {
  GithubIdentity(user_id: String, login: String)
}

pub type SessionUser {
  SessionUser(subject: String, login: String, method: String, exp_sec: Int)
}

pub fn token_only(token: Option(String)) -> AuthConfig {
  AuthConfig(
    token:,
    github_client_id: None,
    github_client_secret: None,
    github_allowed_users: [],
    github_allow_any: False,
    public_url: None,
    session_key: derive_session_key(None, None, token),
    github_oauth_base: "https://github.com",
    github_api_base: "https://api.github.com",
  )
}

pub fn derive_session_key(
  explicit_secret: Option(String),
  github_secret: Option(String),
  token: Option(String),
) -> BitArray {
  let seed = case explicit_secret, github_secret, token {
    Some(s), _, _ -> Some(s)
    None, Some(s), _ -> Some(s)
    None, None, Some(s) -> Some(s)
    None, None, None -> None
  }
  case seed {
    Some(s) ->
      crypto.hmac(<<"open-loop-session-v1":utf8>>, crypto.Sha256, <<s:utf8>>)
    None -> crypto.strong_random_bytes(32)
  }
}

pub fn has_github(cfg: AuthConfig) -> Bool {
  option.is_some(cfg.github_client_id)
  && option.is_some(cfg.github_client_secret)
  && { cfg.github_allowed_users != [] || cfg.github_allow_any }
}

pub fn has_token(cfg: AuthConfig) -> Bool {
  option.is_some(cfg.token)
}

pub fn is_required(cfg: AuthConfig) -> Bool {
  has_token(cfg) || has_github(cfg)
}

pub fn providers(cfg: AuthConfig) -> List(String) {
  let with_gh = case has_github(cfg) {
    True -> ["github"]
    False -> []
  }
  case has_token(cfg) {
    True -> list.append(with_gh, ["token"])
    False -> with_gh
  }
}

pub fn is_github_user_allowed(cfg: AuthConfig, login: String) -> Bool {
  let clean = string.lowercase(string.trim(login))
  case clean {
    "" -> False
    _ ->
      case cfg.github_allowed_users {
        [] -> cfg.github_allow_any
        allowed -> list.any(allowed, fn(u) { u == clean })
      }
  }
}

pub fn verify_token_secret(cfg: AuthConfig, given: String) -> Bool {
  case cfg.token {
    None -> False
    Some(expected) -> crypto.secure_compare(<<given:utf8>>, <<expected:utf8>>)
  }
}

fn token_fingerprint(token: String) -> String {
  crypto.hmac(<<"open-loop-token-fp-v1":utf8>>, crypto.Sha256, <<token:utf8>>)
  |> bit_array.base64_url_encode(False)
  |> string.slice(0, 22)
}

pub fn sign_value(key: BitArray, purpose: String, payload: String) -> String {
  let encoded = bit_array.base64_url_encode(<<payload:utf8>>, False)
  let signing_input = purpose <> ":" <> encoded
  let mac =
    crypto.hmac(<<signing_input:utf8>>, crypto.Sha256, key)
    |> bit_array.base64_url_encode(False)
  encoded <> "." <> mac
}

pub fn verify_value(
  key: BitArray,
  purpose: String,
  raw: String,
) -> Result(String, Nil) {
  case string.split(raw, ".") {
    [encoded, given_mac] -> {
      let signing_input = purpose <> ":" <> encoded
      let expected_mac =
        crypto.hmac(<<signing_input:utf8>>, crypto.Sha256, key)
        |> bit_array.base64_url_encode(False)
      case crypto.secure_compare(<<given_mac:utf8>>, <<expected_mac:utf8>>) {
        False -> Error(Nil)
        True ->
          case bit_array.base64_url_decode(encoded) {
            Ok(bytes) -> bit_array.to_string(bytes)
            Error(_) -> Error(Nil)
          }
      }
    }
    _ -> Error(Nil)
  }
}

pub fn mint_oauth_state_cookie(
  cfg: AuthConfig,
  state: String,
  invite: Option(String),
  now_sec: Int,
) -> String {
  let exp_sec = now_sec + oauth_state_ttl_seconds
  let payload =
    json.to_string(
      json.object([
        #("state", json.string(state)),
        #("exp", json.int(exp_sec)),
        #("invite", json.nullable(invite, json.string)),
      ]),
    )
  sign_value(cfg.session_key, "oauth-state-v1", payload)
}

pub fn verify_oauth_state_cookie(
  cfg: AuthConfig,
  cookie_val: String,
  given_state: String,
  now_sec: Int,
) -> Result(Option(String), Nil) {
  case verify_value(cfg.session_key, "oauth-state-v1", cookie_val) {
    Error(_) -> Error(Nil)
    Ok(payload) -> {
      let dec = {
        use expected_state <- decode.field("state", decode.string)
        use exp_sec <- decode.field("exp", decode.int)
        use invite <- decode.optional_field(
          "invite",
          None,
          decode.optional(decode.string),
        )
        decode.success(#(expected_state, exp_sec, invite))
      }
      case json.parse(payload, dec) {
        Error(_) -> Error(Nil)
        Ok(#(expected_state, exp_sec, invite)) ->
          case
            exp_sec > now_sec
            && crypto.secure_compare(<<given_state:utf8>>, <<
              expected_state:utf8,
            >>)
          {
            True -> Ok(invite)
            False -> Error(Nil)
          }
      }
    }
  }
}

pub fn mint_gh_install_state_cookie(
  cfg: AuthConfig,
  state: String,
  workspace_id: String,
  user_id: String,
  pending_installation_id: Option(Int),
  now_sec: Int,
) -> String {
  let exp_sec = now_sec + oauth_state_ttl_seconds
  let base_fields = [
    #("state", json.string(state)),
    #("workspace_id", json.string(workspace_id)),
    #("user_id", json.string(user_id)),
    #("exp", json.int(exp_sec)),
  ]
  let fields = case pending_installation_id {
    Some(inst_id) if inst_id > 0 -> [
      #("installation_id", json.int(inst_id)),
      ..base_fields
    ]
    _ -> base_fields
  }
  let payload = json.to_string(json.object(fields))
  sign_value(cfg.session_key, "gh-install-state-v1", payload)
}

pub fn verify_gh_install_state_cookie(
  cfg: AuthConfig,
  cookie_val: String,
  given_state: String,
  expected_user_id: String,
  now_sec: Int,
) -> Result(#(String, Option(Int)), Nil) {
  case verify_value(cfg.session_key, "gh-install-state-v1", cookie_val) {
    Error(_) -> Error(Nil)
    Ok(payload) -> {
      let dec = {
        use expected_state <- decode.field("state", decode.string)
        use workspace_id <- decode.field("workspace_id", decode.string)
        use user_id <- decode.field("user_id", decode.string)
        use exp_sec <- decode.field("exp", decode.int)
        use pending_inst <- decode.optional_field(
          "installation_id",
          None,
          decode.optional(decode.int),
        )
        decode.success(#(
          expected_state,
          workspace_id,
          user_id,
          exp_sec,
          pending_inst,
        ))
      }
      case json.parse(payload, dec) {
        Error(_) -> Error(Nil)
        Ok(#(expected_state, workspace_id, user_id, exp_sec, pending_inst)) ->
          case
            exp_sec > now_sec
            && workspace_id != ""
            && user_id == expected_user_id
            && crypto.secure_compare(<<given_state:utf8>>, <<
              expected_state:utf8,
            >>)
          {
            True -> {
              let valid_pending = case pending_inst {
                Some(id) if id > 0 -> Some(id)
                _ -> None
              }
              Ok(#(workspace_id, valid_pending))
            }
            False -> Error(Nil)
          }
      }
    }
  }
}

pub fn mint_session_cookie(
  cfg: AuthConfig,
  subject: String,
  login: String,
  method: String,
  now_sec: Int,
) -> String {
  let exp_sec = now_sec + session_ttl_seconds
  let base_fields = [
    #("sub", json.string(subject)),
    #("login", json.string(login)),
    #("method", json.string(method)),
    #("exp", json.int(exp_sec)),
  ]
  let fields = case method, cfg.token {
    "token", Some(tok) ->
      list.append(base_fields, [#("tfp", json.string(token_fingerprint(tok)))])
    _, _ -> base_fields
  }
  sign_value(cfg.session_key, "session-v1", json.to_string(json.object(fields)))
}

pub type AuthError {
  Unauthorized(String)
  AuthUnavailable
}

pub fn github_user_access(
  cfg: AuthConfig,
  login: String,
  subject: String,
  is_known_member: fn(String) -> Result(Bool, e),
) -> Result(Bool, e) {
  case is_github_user_allowed(cfg, login) {
    True -> Ok(True)
    False -> is_known_member(subject)
  }
}

pub fn verify_session_cookie_value(
  cfg: AuthConfig,
  cookie_val: String,
  now_sec: Int,
  is_known_member: fn(String) -> Result(Bool, AuthError),
) -> Result(Option(SessionUser), AuthError) {
  let decoder = {
    use subject <- decode.field("sub", decode.string)
    use login <- decode.field("login", decode.string)
    use method <- decode.field("method", decode.string)
    use exp_sec <- decode.field("exp", decode.int)
    use tfp <- decode.optional_field(
      "tfp",
      None,
      decode.optional(decode.string),
    )
    decode.success(#(SessionUser(subject:, login:, method:, exp_sec:), tfp))
  }
  let session =
    verify_value(cfg.session_key, "session-v1", cookie_val)
    |> result.try(fn(payload) {
      json.parse(payload, decoder) |> result.replace_error(Nil)
    })
  case session {
    Ok(#(user, tfp)) if user.exp_sec > now_sec ->
      case user.method, cfg.token, tfp {
        "token", Some(tok), Some(given_fp) ->
          case
            crypto.secure_compare(<<given_fp:utf8>>, <<
              token_fingerprint(tok):utf8,
            >>)
          {
            True -> Ok(Some(user))
            False -> Ok(None)
          }
        "github", _, _ ->
          case has_github(cfg) {
            False -> Ok(None)
            True -> {
              use allowed <- result.map(github_user_access(
                cfg,
                user.login,
                user.subject,
                is_known_member,
              ))
              case allowed {
                True -> Some(user)
                False -> None
              }
            }
          }
        _, _, _ -> Ok(None)
      }
    _ -> Ok(None)
  }
}

pub fn extract_cookie(cookie_header: String, name: String) -> Option(String) {
  cookie_header
  |> string.split(";")
  |> list.find_map(fn(part) {
    case string.split_once(string.trim(part), "=") {
      Ok(#(k, v)) ->
        case string.trim(k) == name {
          True ->
            case string.trim(v) {
              "" -> Error(Nil)
              val -> Ok(val)
            }
          False -> Error(Nil)
        }
      Error(_) -> Error(Nil)
    }
  })
  |> option.from_result
}

pub fn authenticate_principal(
  req: Request(body),
  cfg: AuthConfig,
  verify_mcp_token: fn(String) -> Result(Option(#(String, String)), AuthError),
  is_known_member: fn(String) -> Result(Bool, AuthError),
) -> Result(Principal, AuthError) {
  case request.get_header(req, "authorization") {
    Ok(header) -> {
      let trimmed = string.trim(header)
      case string.starts_with(trimmed, "Bearer ") {
        True -> {
          let given = string.drop_start(trimmed, 7)
          case verify_token_secret(cfg, given) {
            True -> Ok(GlobalToken)
            False ->
              case verify_mcp_token(given) {
                Ok(Some(#(ws_id, tok_id))) ->
                  Ok(ScopedMcp(workspace_id: ws_id, token_id: tok_id))
                Ok(None) -> Error(Unauthorized("invalid bearer token"))
                Error(error) -> Error(error)
              }
          }
        }
        False -> Error(Unauthorized("expected Authorization: Bearer <token>"))
      }
    }
    Error(_) ->
      case is_required(cfg) {
        False -> Ok(LocalAdmin)
        True ->
          case request.get_header(req, "cookie") {
            Ok(cookie_hdr) ->
              case extract_cookie(cookie_hdr, session_cookie_name) {
                Some(raw_val) ->
                  case
                    verify_session_cookie_value(
                      cfg,
                      raw_val,
                      now_ms() / 1000,
                      is_known_member,
                    )
                  {
                    Ok(Some(SessionUser(method: "token", ..))) ->
                      Ok(GlobalToken)
                    Ok(Some(SessionUser(subject:, login:, method: "github", ..))) ->
                      Ok(User(user_id: subject, login:))
                    Ok(_) -> Error(Unauthorized("session expired or invalid"))
                    Error(error) -> Error(error)
                  }
                None -> Error(Unauthorized("authentication required"))
              }
            Error(_) -> Error(Unauthorized("authentication required"))
          }
      }
  }
}

pub fn is_https_request(req: Request(body), cfg: AuthConfig) -> Bool {
  case cfg.public_url {
    Some(url) -> string.starts_with(string.lowercase(url), "https://")
    None ->
      case request.get_header(req, "x-forwarded-proto") {
        Ok(raw) -> {
          let first =
            raw
            |> string.split(",")
            |> list.first
            |> result.unwrap("")
            |> string.trim
            |> string.lowercase
          first == "https"
        }
        Error(_) -> req.scheme == http.Https
      }
  }
}

pub fn public_origin(req: Request(body), cfg: AuthConfig) -> String {
  case cfg.public_url {
    Some(url) -> trim_trailing_slash(string.trim(url))
    None -> {
      let scheme = case is_https_request(req, cfg) {
        True -> "https"
        False -> "http"
      }
      let host =
        request.get_header(req, "host")
        |> result.unwrap(case req.port {
          Some(p) -> req.host <> ":" <> int.to_string(p)
          None -> req.host
        })
        |> string.trim
      scheme <> "://" <> host
    }
  }
}

pub fn set_cookie_header(
  name: String,
  value: String,
  path: String,
  max_age_sec: Int,
  secure: Bool,
) -> String {
  let base =
    name
    <> "="
    <> value
    <> "; Path="
    <> path
    <> "; HttpOnly; SameSite=Lax; Max-Age="
    <> int.to_string(max_age_sec)
  case secure {
    True -> base <> "; Secure"
    False -> base
  }
}

pub fn clear_cookie_header(name: String, path: String, secure: Bool) -> String {
  set_cookie_header(name, "", path, 0, secure)
}

pub fn build_github_authorize_url(
  cfg: AuthConfig,
  redirect_uri: String,
  state: String,
) -> Result(String, String) {
  case cfg.github_client_id {
    None -> Error("GitHub OAuth is not configured")
    Some(client_id) -> {
      let base = trim_trailing_slash(cfg.github_oauth_base)
      let qs =
        uri.query_to_string([
          #("client_id", client_id),
          #("redirect_uri", redirect_uri),
          #("state", state),
        ])
      Ok(base <> "/login/oauth/authorize?" <> qs)
    }
  }
}

pub fn exchange_github_code(
  cfg: AuthConfig,
  code: String,
  redirect_uri: String,
) -> Result(GithubIdentity, String) {
  case cfg.github_client_id, cfg.github_client_secret {
    Some(client_id), Some(client_secret) -> {
      let token_url =
        trim_trailing_slash(cfg.github_oauth_base)
        <> "/login/oauth/access_token"
      use req0 <- result.try(
        request.to(token_url) |> result.replace_error("oauth_failed"),
      )
      let body =
        json.to_string(
          json.object([
            #("client_id", json.string(client_id)),
            #("client_secret", json.string(client_secret)),
            #("code", json.string(code)),
            #("redirect_uri", json.string(redirect_uri)),
          ]),
        )
      let req =
        req0
        |> request.set_method(http.Post)
        |> request.set_header("accept", "application/json")
        |> request.set_header("content-type", "application/json")
        |> request.set_header("user-agent", "open-loop")
        |> request.set_body(body)
      use resp <- result.try(
        httpc.configure()
        |> httpc.timeout(15_000)
        |> httpc.dispatch(req)
        |> result.replace_error("oauth_failed"),
      )
      case resp.status >= 200 && resp.status < 300 {
        False -> Error("oauth_failed")
        True ->
          case
            json.parse(resp.body, decode.at(["access_token"], decode.string))
          {
            Error(_) -> Error("oauth_failed")
            Ok(gh_token) -> fetch_github_identity(cfg, gh_token)
          }
      }
    }
    _, _ -> Error("oauth_failed")
  }
}

fn fetch_github_identity(
  cfg: AuthConfig,
  gh_token: String,
) -> Result(GithubIdentity, String) {
  let user_url = trim_trailing_slash(cfg.github_api_base) <> "/user"
  use req0 <- result.try(
    request.to(user_url) |> result.replace_error("oauth_failed"),
  )
  let req =
    req0
    |> request.set_method(http.Get)
    |> request.set_header("authorization", "Bearer " <> gh_token)
    |> request.set_header("accept", "application/vnd.github+json")
    |> request.set_header("user-agent", "open-loop")
  use resp <- result.try(
    httpc.configure()
    |> httpc.timeout(15_000)
    |> httpc.dispatch(req)
    |> result.replace_error("oauth_failed"),
  )
  case resp.status >= 200 && resp.status < 300 {
    False -> Error("oauth_failed")
    True -> {
      let dec = {
        use id <- decode.field("id", decode.int)
        use raw_login <- decode.field("login", decode.string)
        decode.success(#(id, string.trim(raw_login)))
      }
      case json.parse(resp.body, dec) {
        Ok(#(id, login)) if id > 0 && login != "" ->
          Ok(GithubIdentity(user_id: "gh:" <> int.to_string(id), login:))
        _ -> Error("oauth_failed")
      }
    }
  }
}

fn trim_trailing_slash(s: String) -> String {
  case string.ends_with(s, "/") {
    True -> trim_trailing_slash(string.drop_end(s, 1))
    False -> s
  }
}

@external(erlang, "open_loop_ffi", "now_ms")
pub fn now_ms() -> Int

@external(erlang, "open_loop_ffi", "random_hex")
pub fn random_hex(bytes: Int) -> String
