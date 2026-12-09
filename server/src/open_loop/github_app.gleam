//// Global singleton GitHub App integration: RS256 App JWT minting,
//// supervised per-installation access token cache, and cryptographic
//// installation verification for per-workspace GitHub bindings.

import gleam/bit_array
import gleam/dict.{type Dict}
import gleam/dynamic/decode
import gleam/erlang/process.{type Subject}
import gleam/http
import gleam/http/request
import gleam/httpc
import gleam/int
import gleam/json
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/otp/supervision
import gleam/result
import gleam/string
import logging

/// Safety margin before installation token expiry to force a fresh mint (2 minutes).
const token_refresh_margin_ms = 120_000

/// Fallback installation token TTL when GitHub omits or formats expires_at unexpectedly (50 minutes).
const default_token_ttl_ms = 3_000_000

pub type GitHubAppConfig {
  GitHubAppConfig(
    app_id: String,
    slug: String,
    private_key_pem: String,
    api_base: String,
    oauth_base: String,
    client_id: Option(String),
    client_secret: Option(String),
  )
}

pub type InstallationInfo {
  InstallationInfo(
    installation_id: Int,
    account_id: Int,
    account_login: String,
    account_type: String,
    suspended: Bool,
  )
}

pub opaque type GitHubApp {
  GitHubApp(config: GitHubAppConfig, subject: Subject(Message))
}

type CachedToken {
  CachedToken(token: String, expires_at_ms: Int)
}

type State {
  State(config: GitHubAppConfig, tokens: Dict(Int, CachedToken))
}

pub opaque type Message {
  GetToken(
    installation_id: Int,
    force_refresh: Bool,
    reply: Subject(Result(String, String)),
  )
  Invalidate(installation_id: Int)
}

/// Normalizes a PEM private key loaded from an environment variable:
/// supports raw multi-line PEM, single-line `\n`-escaped PEM, or base64-encoded PEM.
pub fn normalize_private_key_pem(raw: String) -> Result(String, String) {
  let trimmed = string.trim(raw)
  let candidate = case string.contains(trimmed, "-----BEGIN ") {
    True ->
      trimmed
      |> string.replace("\\r\\n", "\n")
      |> string.replace("\\n", "\n")
      |> string.replace("\r\n", "\n")
    False ->
      case bit_array.base64_decode(string.replace(trimmed, "\n", "")) {
        Ok(bytes) ->
          case bit_array.to_string(bytes) {
            Ok(decoded) ->
              decoded
              |> string.replace("\\r\\n", "\n")
              |> string.replace("\\n", "\n")
              |> string.replace("\r\n", "\n")
            Error(_) -> trimmed
          }
        Error(_) -> trimmed
      }
  }
  use _ <- result.try(validate_rsa_pem(<<candidate:utf8>>))
  Ok(candidate)
}

pub fn from_name(
  config: GitHubAppConfig,
  name: process.Name(Message),
) -> GitHubApp {
  GitHubApp(config:, subject: process.named_subject(name))
}

pub fn config(app: GitHubApp) -> GitHubAppConfig {
  app.config
}

pub fn install_url(cfg: GitHubAppConfig, state_token: String) -> String {
  strip_trailing_slash(cfg.oauth_base)
  <> "/apps/"
  <> cfg.slug
  <> "/installations/new?state="
  <> state_token
}

pub fn start_actor(
  config: GitHubAppConfig,
) -> Result(actor.Started(GitHubApp), actor.StartError) {
  start_with_name(config, None)
}

pub fn supervised(
  config: GitHubAppConfig,
  name: process.Name(Message),
) -> supervision.ChildSpecification(GitHubApp) {
  supervision.worker(fn() { start_with_name(config, Some(name)) })
}

fn start_with_name(
  config: GitHubAppConfig,
  name: Option(process.Name(Message)),
) -> Result(actor.Started(GitHubApp), actor.StartError) {
  let builder =
    actor.new_with_initialiser(1000, fn(self) {
      let handle = case name {
        Some(n) -> from_name(config, n)
        None -> GitHubApp(config:, subject: self)
      }
      actor.initialised(State(config:, tokens: dict.new()))
      |> actor.returning(handle)
      |> Ok
    })
    |> actor.on_message(handle)
  case name {
    Some(n) -> builder |> actor.named(n) |> actor.start
    None -> builder |> actor.start
  }
}

/// Returns a valid installation access token (cached until 2 min before expiry).
pub fn get_installation_token(
  app: GitHubApp,
  installation_id: Int,
) -> Result(String, String) {
  process.call(app.subject, 20_000, fn(reply) {
    GetToken(installation_id:, force_refresh: False, reply:)
  })
}

/// Evicts a cached installation token (e.g. after a 401/403 from GitHub).
pub fn invalidate_installation_token(
  app: GitHubApp,
  installation_id: Int,
) -> Nil {
  process.send(app.subject, Invalidate(installation_id:))
}

/// Mints a short-lived RS256 GitHub App JWT (`iat = now - 60s`, `exp = now + 540s`).
pub fn mint_app_jwt(
  cfg: GitHubAppConfig,
  now_sec: Int,
) -> Result(String, String) {
  let header =
    json.object([
      #("alg", json.string("RS256")),
      #("typ", json.string("JWT")),
    ])
    |> json.to_string
  let payload =
    json.object([
      #("iat", json.int(now_sec - 60)),
      #("exp", json.int(now_sec + 540)),
      #("iss", json.string(cfg.app_id)),
    ])
    |> json.to_string
  let header_b64 = bit_array.base64_url_encode(<<header:utf8>>, False)
  let payload_b64 = bit_array.base64_url_encode(<<payload:utf8>>, False)
  let signing_input = header_b64 <> "." <> payload_b64
  use sig <- result.try(
    rs256_sign_pem(<<cfg.private_key_pem:utf8>>, <<signing_input:utf8>>),
  )
  let sig_b64 = bit_array.base64_url_encode(sig, False)
  Ok(signing_input <> "." <> sig_b64)
}

/// Fetches authoritative metadata for a GitHub App installation using the App JWT.
pub fn fetch_installation(
  cfg: GitHubAppConfig,
  installation_id: Int,
) -> Result(InstallationInfo, String) {
  use jwt <- result.try(mint_app_jwt(cfg, now_ms() / 1000))
  let url =
    strip_trailing_slash(cfg.api_base)
    <> "/app/installations/"
    <> int.to_string(installation_id)
  use req0 <- result.try(
    request.to(url) |> result.replace_error("invalid GitHub installation URL"),
  )
  let req =
    req0
    |> request.set_method(http.Get)
    |> request.set_header("accept", "application/vnd.github+json")
    |> request.set_header("x-github-api-version", "2022-11-28")
    |> request.set_header("authorization", "Bearer " <> jwt)
    |> request.set_header("user-agent", "open-loop")
  use resp <- result.try(
    httpc.configure()
    |> httpc.timeout(15_000)
    |> httpc.dispatch(req)
    |> result.map_error(fn(e) {
      logging.log(
        logging.Warning,
        "github app fetch_installation transport error: " <> string.inspect(e),
      )
      "Unable to reach GitHub to verify the installation"
    }),
  )
  case resp.status == 200 {
    False ->
      Error(
        "GitHub App installation could not be verified (HTTP "
        <> int.to_string(resp.status)
        <> ")",
      )
    True -> parse_installation_info(resp.body)
  }
}

/// Verifies that the authenticated session user (`user_id = "gh:<numeric_id>"`)
/// actually has access to `installation_info` before binding it to a workspace.
///
/// - When GitHub sends an OAuth `code` during installation (recommended), we
///   exchange `code` for a user token, verify the token belongs to `user_id`,
///   and confirm `installation_id` appears in `GET /user/installations`.
/// - When no `code` is present, only personal User installations whose
///   `account_id` strictly matches `user_id` are permitted; Organization
///   installations require OAuth verification to prevent cross-tenant hijacking.
pub fn verify_user_installation_access(
  cfg: GitHubAppConfig,
  expected_user_id: String,
  installation: InstallationInfo,
  oauth_code: Option(String),
  redirect_uri: String,
) -> Result(Nil, String) {
  case installation.suspended {
    True -> Error("This GitHub App installation is currently suspended")
    False ->
      case oauth_code, cfg.client_id, cfg.client_secret {
        Some(code), Some(client_id), Some(client_secret) if code != "" -> {
          use access_token <- result.try(exchange_install_oauth_code(
            cfg.oauth_base,
            client_id,
            client_secret,
            code,
            redirect_uri,
          ))
          use token_user_id <- result.try(fetch_oauth_user_id(
            cfg.api_base,
            access_token,
          ))
          case token_user_id == expected_user_id {
            False ->
              Error("GitHub account mismatch during installation verification")
            True -> {
              use allowed_ids <- result.try(
                fetch_user_installation_ids(cfg.api_base, access_token, 1, []),
              )
              case list.contains(allowed_ids, installation.installation_id) {
                True -> Ok(Nil)
                False ->
                  Error(
                    "Your GitHub account does not have access to this installation",
                  )
              }
            }
          }
        }
        _, _, _ ->
          case installation.account_type {
            "User" -> {
              let owner_uid = "gh:" <> int.to_string(installation.account_id)
              case owner_uid == expected_user_id {
                True -> Ok(Nil)
                False ->
                  Error(
                    "This personal GitHub installation belongs to another account",
                  )
              }
            }
            _ ->
              Error(
                "GitHub user authorization is required to connect an organization installation (enable 'Request user authorization during installation' on the GitHub App)",
              )
          }
      }
  }
}

fn handle(state: State, msg: Message) -> actor.Next(State, Message) {
  case msg {
    Invalidate(installation_id) ->
      actor.continue(
        State(..state, tokens: dict.delete(state.tokens, installation_id)),
      )
    GetToken(installation_id, force_refresh, reply) -> {
      let now = now_ms()
      let cached_opt = case force_refresh {
        True -> None
        False ->
          case dict.get(state.tokens, installation_id) {
            Ok(c) if now + token_refresh_margin_ms < c.expires_at_ms -> Some(c)
            _ -> None
          }
      }
      case cached_opt {
        Some(c) -> {
          process.send(reply, Ok(c.token))
          actor.continue(state)
        }
        None ->
          case mint_installation_token(state.config, installation_id, now) {
            Ok(cached) -> {
              let next_tokens =
                dict.insert(state.tokens, installation_id, cached)
              process.send(reply, Ok(cached.token))
              actor.continue(State(..state, tokens: next_tokens))
            }
            Error(reason) -> {
              let next_tokens = dict.delete(state.tokens, installation_id)
              process.send(reply, Error(reason))
              actor.continue(State(..state, tokens: next_tokens))
            }
          }
      }
    }
  }
}

fn mint_installation_token(
  cfg: GitHubAppConfig,
  installation_id: Int,
  now: Int,
) -> Result(CachedToken, String) {
  use jwt <- result.try(mint_app_jwt(cfg, now / 1000))
  let url =
    strip_trailing_slash(cfg.api_base)
    <> "/app/installations/"
    <> int.to_string(installation_id)
    <> "/access_tokens"
  use req0 <- result.try(
    request.to(url) |> result.replace_error("invalid GitHub token URL"),
  )
  let req =
    req0
    |> request.set_method(http.Post)
    |> request.set_header("accept", "application/vnd.github+json")
    |> request.set_header("x-github-api-version", "2022-11-28")
    |> request.set_header("authorization", "Bearer " <> jwt)
    |> request.set_header("user-agent", "open-loop")
    |> request.set_header("content-type", "application/json")
    |> request.set_body("{}")
  use resp <- result.try(
    httpc.configure()
    |> httpc.timeout(15_000)
    |> httpc.dispatch(req)
    |> result.map_error(fn(e) {
      logging.log(
        logging.Warning,
        "github app access_tokens transport error: " <> string.inspect(e),
      )
      "Unable to reach GitHub to authorize repository access"
    }),
  )
  case resp.status == 201 || resp.status == 200 {
    False -> {
      logging.log(
        logging.Warning,
        "github app access_tokens HTTP "
          <> int.to_string(resp.status)
          <> " for installation "
          <> int.to_string(installation_id),
      )
      case resp.status == 404 || resp.status == 403 {
        True ->
          Error(
            "GitHub App installation is no longer active; reconnect GitHub in Workspace Settings",
          )
        False ->
          Error(
            "GitHub App authorization failed (HTTP "
            <> int.to_string(resp.status)
            <> ")",
          )
      }
    }
    True -> {
      let dec = {
        use token <- decode.field("token", decode.string)
        decode.success(token)
      }
      case json.parse(resp.body, dec) {
        Ok(token) if token != "" ->
          Ok(CachedToken(token:, expires_at_ms: now + default_token_ttl_ms))
        _ -> Error("Unexpected response from GitHub installation token API")
      }
    }
  }
}

fn parse_installation_info(body: String) -> Result(InstallationInfo, String) {
  let dec = {
    use installation_id <- decode.field("id", decode.int)
    use account_id <- decode.subfield(["account", "id"], decode.int)
    use account_login <- decode.subfield(["account", "login"], decode.string)
    use account_type <- decode.subfield(["account", "type"], decode.string)
    use suspended_at <- decode.optional_field(
      "suspended_at",
      None,
      decode.optional(decode.string),
    )
    decode.success(InstallationInfo(
      installation_id:,
      account_id:,
      account_login:,
      account_type:,
      suspended: option.is_some(suspended_at),
    ))
  }
  json.parse(body, dec)
  |> result.replace_error("Unexpected response from GitHub installation API")
}

fn exchange_install_oauth_code(
  oauth_base: String,
  client_id: String,
  client_secret: String,
  code: String,
  redirect_uri: String,
) -> Result(String, String) {
  let url = strip_trailing_slash(oauth_base) <> "/login/oauth/access_token"
  use req0 <- result.try(
    request.to(url) |> result.replace_error("invalid GitHub OAuth URL"),
  )
  let body =
    json.object([
      #("client_id", json.string(client_id)),
      #("client_secret", json.string(client_secret)),
      #("code", json.string(code)),
      #("redirect_uri", json.string(redirect_uri)),
    ])
    |> json.to_string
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
    |> result.replace_error("Unable to verify GitHub OAuth code"),
  )
  case resp.status == 200 {
    False -> Error("GitHub OAuth code exchange failed")
    True -> {
      let dec = {
        use tok <- decode.field("access_token", decode.string)
        decode.success(tok)
      }
      case json.parse(resp.body, dec) {
        Ok(tok) if tok != "" -> Ok(tok)
        _ -> Error("GitHub OAuth code exchange returned no access token")
      }
    }
  }
}

fn fetch_oauth_user_id(
  api_base: String,
  access_token: String,
) -> Result(String, String) {
  let url = strip_trailing_slash(api_base) <> "/user"
  use req0 <- result.try(
    request.to(url) |> result.replace_error("invalid GitHub user URL"),
  )
  let req =
    req0
    |> request.set_method(http.Get)
    |> request.set_header("accept", "application/vnd.github+json")
    |> request.set_header("authorization", "Bearer " <> access_token)
    |> request.set_header("user-agent", "open-loop")
  use resp <- result.try(
    httpc.configure()
    |> httpc.timeout(15_000)
    |> httpc.dispatch(req)
    |> result.replace_error("Unable to fetch GitHub user profile"),
  )
  case resp.status == 200 {
    False -> Error("Failed to verify GitHub account identity")
    True -> {
      let dec = {
        use id <- decode.field("id", decode.int)
        decode.success("gh:" <> int.to_string(id))
      }
      json.parse(resp.body, dec)
      |> result.replace_error("Unexpected GitHub user profile response")
    }
  }
}

fn fetch_user_installation_ids(
  api_base: String,
  access_token: String,
  page: Int,
  acc: List(Int),
) -> Result(List(Int), String) {
  case page > 10 {
    True -> Ok(acc)
    False -> {
      let url =
        strip_trailing_slash(api_base)
        <> "/user/installations?per_page=100&page="
        <> int.to_string(page)
      use req0 <- result.try(
        request.to(url)
        |> result.replace_error("invalid GitHub user installations URL"),
      )
      let req =
        req0
        |> request.set_method(http.Get)
        |> request.set_header("accept", "application/vnd.github+json")
        |> request.set_header("x-github-api-version", "2022-11-28")
        |> request.set_header("authorization", "Bearer " <> access_token)
        |> request.set_header("user-agent", "open-loop")
      use resp <- result.try(
        httpc.configure()
        |> httpc.timeout(15_000)
        |> httpc.dispatch(req)
        |> result.replace_error("Unable to verify user GitHub installations"),
      )
      case resp.status == 200 {
        False -> Error("Failed to list accessible GitHub installations")
        True -> {
          let id_dec = {
            use id <- decode.field("id", decode.int)
            decode.success(id)
          }
          let page_dec = {
            use ids <- decode.field("installations", decode.list(id_dec))
            decode.success(ids)
          }
          use ids <- result.try(
            json.parse(resp.body, page_dec)
            |> result.replace_error(
              "Unexpected response from GitHub user installations API",
            ),
          )
          let merged = list.append(acc, ids)
          case list.length(ids) == 100 {
            True ->
              fetch_user_installation_ids(
                api_base,
                access_token,
                page + 1,
                merged,
              )
            False -> Ok(merged)
          }
        }
      }
    }
  }
}

fn strip_trailing_slash(url: String) -> String {
  let trimmed = string.trim(url)
  case string.ends_with(trimmed, "/") {
    True -> strip_trailing_slash(string.drop_end(trimmed, 1))
    False -> trimmed
  }
}

@external(erlang, "open_loop_ffi", "now_ms")
fn now_ms() -> Int

@external(erlang, "open_loop_ffi", "validate_rsa_pem")
fn validate_rsa_pem(pem: BitArray) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "rs256_sign_pem")
fn rs256_sign_pem(pem: BitArray, input: BitArray) -> Result(BitArray, String)
