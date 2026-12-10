//// Global singleton GitHub App integration: RS256 App JWT minting,
//// supervised per-installation access token cache, short-lived verified
//// existing-installation candidate cache, and cryptographic installation
//// verification for per-workspace GitHub bindings.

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
import gleam/uri
import logging
import open_loop/broker/port as broker

/// Safety margin before installation token expiry to force a fresh mint (2 minutes).
const token_refresh_margin_ms = 120_000

/// Fallback installation token TTL when GitHub omits or formats expires_at unexpectedly (50 minutes).
const default_token_ttl_ms = 3_000_000

/// Short-lived TTL for verified existing-installation candidates returned by OAuth (5 minutes).
const candidate_ttl_ms = 300_000

pub type GitHubAppConfig {
  GitHubAppConfig(
    app_id: String,
    slug: String,
    private_key_pem: String,
    api_base: String,
    oauth_base: String,
    client_id: String,
    client_secret: String,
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

pub type RepoSummary {
  RepoSummary(full_name: String, default_branch: String, is_private: Bool)
}

pub opaque type GitHubApp {
  GitHubApp(
    config: GitHubAppConfig,
    subject: Subject(Message),
    broker: broker.Broker,
  )
}

type CachedToken {
  CachedToken(token: String, expires_at_ms: Int)
}

type CandidateEntry {
  CandidateEntry(installations: List(InstallationInfo), expires_at_ms: Int)
}

type State {
  State(
    config: GitHubAppConfig,
    tokens: Dict(Int, CachedToken),
    candidates: Dict(#(String, String), CandidateEntry),
  )
}

pub opaque type Message {
  GetToken(
    installation_id: Int,
    force_refresh: Bool,
    reply: Subject(Result(String, String)),
  )
  Invalidate(installation_id: Int)
  PutCandidates(
    workspace_id: String,
    user_id: String,
    installations: List(InstallationInfo),
    reply: Subject(Nil),
  )
  GetCandidates(
    workspace_id: String,
    user_id: String,
    reply: Subject(List(InstallationInfo)),
  )
  ConsumeCandidate(
    workspace_id: String,
    user_id: String,
    installation_id: Int,
    reply: Subject(Result(InstallationInfo, String)),
  )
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
  from_name_with_broker(config, name, broker.local())
}

pub fn from_name_with_broker(
  config: GitHubAppConfig,
  name: process.Name(Message),
  broker: broker.Broker,
) -> GitHubApp {
  GitHubApp(config:, subject: process.named_subject(name), broker:)
}

pub fn config(app: GitHubApp) -> GitHubAppConfig {
  app.config
}

pub fn install_url(cfg: GitHubAppConfig, state_token: String) -> String {
  strip_trailing_slash(cfg.oauth_base)
  <> "/apps/"
  <> cfg.slug
  <> "/installations/new?state="
  <> uri.percent_encode(state_token)
}

pub fn connect_oauth_url(
  cfg: GitHubAppConfig,
  redirect_uri: String,
  state_token: String,
) -> String {
  strip_trailing_slash(cfg.oauth_base)
  <> "/login/oauth/authorize?client_id="
  <> uri.percent_encode(cfg.client_id)
  <> "&redirect_uri="
  <> uri.percent_encode(redirect_uri)
  <> "&state="
  <> uri.percent_encode(state_token)
}

pub fn start_actor(
  config: GitHubAppConfig,
) -> Result(actor.Started(GitHubApp), actor.StartError) {
  start_with_broker(config, broker.local())
}

pub fn start_with_broker(
  config: GitHubAppConfig,
  broker: broker.Broker,
) -> Result(actor.Started(GitHubApp), actor.StartError) {
  start_with_name(config, None, broker)
}

pub fn supervised(
  config: GitHubAppConfig,
  name: process.Name(Message),
) -> supervision.ChildSpecification(GitHubApp) {
  supervised_with_broker(config, name, broker.local())
}

pub fn supervised_with_broker(
  config: GitHubAppConfig,
  name: process.Name(Message),
  broker: broker.Broker,
) -> supervision.ChildSpecification(GitHubApp) {
  supervision.worker(fn() { start_with_name(config, Some(name), broker) })
}

fn start_with_name(
  config: GitHubAppConfig,
  name: Option(process.Name(Message)),
  broker: broker.Broker,
) -> Result(actor.Started(GitHubApp), actor.StartError) {
  let builder =
    actor.new_with_initialiser(1000, fn(self) {
      let handle = case name {
        Some(n) -> from_name_with_broker(config, n, broker)
        None -> GitHubApp(config:, subject: self, broker:)
      }
      actor.initialised(State(
        config:,
        tokens: dict.new(),
        candidates: dict.new(),
      ))
      |> actor.returning(handle)
      |> Ok
    })
    |> actor.on_message(handle)
  case name {
    Some(n) -> builder |> actor.named(n) |> actor.start
    None -> builder |> actor.start
  }
}

pub const installation_token_timeout_ms = 20_000

const repository_http_timeout_ms = 15_000

const repository_page_limit = 2

/// The listing can refresh its token and repeat one page on HTTP 401.
pub fn repository_listing_timeout_ms() -> Int {
  2
  * installation_token_timeout_ms
  + { repository_page_limit + 1 }
  * repository_http_timeout_ms
}

/// Returns a valid installation access token (cached until 2 min before expiry).
/// Uses a non-crashing receive timeout so slow GitHub responses never crash callers.
pub fn get_installation_token(
  app: GitHubApp,
  installation_id: Int,
) -> Result(String, String) {
  let reply = process.new_subject()
  process.send(
    app.subject,
    GetToken(installation_id:, force_refresh: False, reply:),
  )
  case process.receive(reply, installation_token_timeout_ms) {
    Ok(res) -> res
    Error(_) ->
      Error("Timed out waiting for GitHub App installation authorization")
  }
}

/// Evicts a cached installation token (e.g. after a 401/403 from GitHub).
pub fn invalidate_installation_token(
  app: GitHubApp,
  installation_id: Int,
) -> Nil {
  process.send(app.subject, Invalidate(installation_id:))
}

/// Lists up to two pages using the installation's scoped, cached token.
pub fn list_installation_repositories(
  app: GitHubApp,
  installation_id: Int,
) -> Result(List(RepoSummary), String) {
  use token <- result.try(get_installation_token(app, installation_id))
  fetch_installation_repos(app, installation_id, token, 1, [], True)
}

fn fetch_installation_repos(
  app: GitHubApp,
  installation_id: Int,
  token: String,
  page: Int,
  acc: List(RepoSummary),
  can_retry: Bool,
) -> Result(List(RepoSummary), String) {
  let url =
    strip_trailing_slash(app.config.api_base)
    <> "/installation/repositories?per_page=100"
    <> case page {
      1 -> ""
      _ -> "&page=" <> int.to_string(page)
    }
  use req <- result.try(
    request.to(url) |> result.replace_error("invalid GitHub repositories URL"),
  )
  let req =
    req
    |> request.set_header("accept", "application/vnd.github+json")
    |> request.set_header("x-github-api-version", "2022-11-28")
    |> request.set_header("authorization", "Bearer " <> token)
    |> request.set_header("user-agent", "open-loop")
  use resp <- result.try(
    httpc.configure()
    |> httpc.timeout(repository_http_timeout_ms)
    |> httpc.dispatch(req)
    |> result.replace_error("Unable to list GitHub installation repositories"),
  )
  case resp.status {
    401 if can_retry -> {
      invalidate_installation_token(app, installation_id)
      use refreshed <- result.try(get_installation_token(app, installation_id))
      fetch_installation_repos(
        app,
        installation_id,
        refreshed,
        page,
        acc,
        False,
      )
    }
    200 -> {
      let repo_decoder = {
        use full_name <- decode.field("full_name", decode.string)
        use default_branch <- decode.field("default_branch", decode.string)
        use is_private <- decode.field("private", decode.bool)
        decode.success(RepoSummary(full_name:, default_branch:, is_private:))
      }
      let page_decoder = {
        use repos <- decode.field("repositories", decode.list(repo_decoder))
        use total <- decode.optional_field(
          "total_count",
          None,
          decode.optional(decode.int),
        )
        decode.success(#(list.take(repos, 100), total))
      }
      use #(repos, total) <- result.try(
        json.parse(resp.body, page_decoder)
        |> result.replace_error(
          "Unexpected response from GitHub repositories API",
        ),
      )
      let merged = list.append(acc, repos)
      let more = case total {
        Some(count) -> count > page * 100
        None -> list.length(repos) == 100
      }
      case page < repository_page_limit && more {
        True ->
          fetch_installation_repos(
            app,
            installation_id,
            token,
            page + 1,
            merged,
            can_retry,
          )
        False -> Ok(merged)
      }
    }
    status ->
      Error(
        "GitHub repository listing failed (HTTP "
        <> int.to_string(status)
        <> ")",
      )
  }
}

/// Stores OAuth-verified existing installations for a `(workspace_id, user_id)` pair
/// so the user can explicitly pick which organization(s) to connect to this workspace.
pub fn put_connect_candidates(
  app: GitHubApp,
  workspace_id: String,
  user_id: String,
  installations: List(InstallationInfo),
) -> Result(Nil, String) {
  case app.broker.mode {
    "redis" -> {
      let key = candidate_key(workspace_id, user_id)
      case installations {
        [] -> broker.kv_del(app.broker, key)
        _ ->
          broker.kv_set(
            app.broker,
            key,
            candidate_json(installations),
            candidate_ttl_ms,
          )
      }
    }
    _ -> {
      let reply = process.new_subject()
      process.send(
        app.subject,
        PutCandidates(workspace_id:, user_id:, installations:, reply:),
      )
      process.receive(reply, 5000) |> result.replace_error(candidate_timeout)
    }
  }
}

pub fn get_connect_candidates(
  app: GitHubApp,
  workspace_id: String,
  user_id: String,
) -> Result(List(InstallationInfo), String) {
  case app.broker.mode {
    "redis" -> {
      use stored <- result.try(broker.kv_get(
        app.broker,
        candidate_key(workspace_id, user_id),
      ))
      case stored {
        None -> Ok([])
        Some(raw) -> parse_candidates(raw)
      }
    }
    _ -> {
      let reply = process.new_subject()
      process.send(app.subject, GetCandidates(workspace_id:, user_id:, reply:))
      process.receive(reply, 5000) |> result.replace_error(candidate_timeout)
    }
  }
}

pub fn consume_connect_candidate(
  app: GitHubApp,
  workspace_id: String,
  user_id: String,
  installation_id: Int,
) -> Result(InstallationInfo, String) {
  case app.broker.mode {
    "redis" ->
      consume_shared_candidate(
        app.broker,
        candidate_key(workspace_id, user_id),
        installation_id,
        4,
      )
    _ -> {
      let reply = process.new_subject()
      process.send(
        app.subject,
        ConsumeCandidate(workspace_id:, user_id:, installation_id:, reply:),
      )
      case process.receive(reply, 5000) {
        Ok(res) -> res
        Error(_) -> Error(candidate_timeout)
      }
    }
  }
}

const candidate_timeout = "GitHub connection session timed out; please try again"

fn candidate_key(workspace_id: String, user_id: String) -> String {
  "gh_cand:"
  <> uri.percent_encode(workspace_id)
  <> ":"
  <> uri.percent_encode(user_id)
}

fn candidate_json(installations: List(InstallationInfo)) -> String {
  json.array(installations, fn(info) {
    json.object([
      #("id", json.int(info.installation_id)),
      #(
        "account",
        json.object([
          #("id", json.int(info.account_id)),
          #("login", json.string(info.account_login)),
          #("type", json.string(info.account_type)),
        ]),
      ),
      #("suspended_at", case info.suspended {
        True -> json.string("")
        False -> json.null()
      }),
    ])
  })
  |> json.to_string
}

fn parse_candidates(raw: String) -> Result(List(InstallationInfo), String) {
  json.parse(raw, decode.list(installation_info_decoder()))
  |> result.replace_error("Invalid shared GitHub connection session")
}

/// CAS preserves the original deadline and prevents a second replica from
/// consuming the same verified installation or overwriting a newer OAuth flow.
const consume_candidate_script =
  "
local previous = redis.call('GET', KEYS[1])
if previous ~= ARGV[1] then return 0 end
if ARGV[2] == '' then
  redis.call('DEL', KEYS[1])
else
  redis.call('SET', KEYS[1], ARGV[2], 'KEEPTTL')
end
return 1
"

fn consume_shared_candidate(
  broker: broker.Broker,
  key: String,
  installation_id: Int,
  attempts: Int,
) -> Result(InstallationInfo, String) {
  use found <- result.try(broker.kv_get(broker, key))
  use raw <- result.try(option.to_result(
    found,
    "GitHub connection session expired; click Connect Existing again",
  ))
  use candidates <- result.try(parse_candidates(raw))
  let #(chosen, remaining) =
    list.partition(candidates, fn(info) {
      info.installation_id == installation_id
    })
  use candidate <- result.try(
    list.first(chosen)
    |> result.replace_error(
      "GitHub installation was not found in your verified session; click Connect Existing again",
    ),
  )
  let replacement = case remaining {
    [] -> ""
    _ -> candidate_json(remaining)
  }
  use updated <- result.try(
    broker.eval_script(broker, consume_candidate_script, [key], [
      raw,
      replacement,
    ]),
  )
  case updated {
    broker.Number(1) -> Ok(candidate)
    broker.Number(0) if attempts > 1 ->
      consume_shared_candidate(broker, key, installation_id, attempts - 1)
    _ -> Error("GitHub connection session changed; please try again")
  }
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

/// Exchanges a GitHub App OAuth `code`, verifies it belongs to `expected_user_id`,
/// and returns all non-suspended installations of this GitHub App accessible to the user.
pub fn list_user_installations_by_code(
  cfg: GitHubAppConfig,
  expected_user_id: String,
  oauth_code: String,
  redirect_uri: String,
) -> Result(List(InstallationInfo), String) {
  use access_token <- result.try(exchange_install_oauth_code(
    cfg.oauth_base,
    cfg.client_id,
    cfg.client_secret,
    oauth_code,
    redirect_uri,
  ))
  use token_user_id <- result.try(fetch_oauth_user_id(
    cfg.api_base,
    access_token,
  ))
  case token_user_id == expected_user_id {
    False -> Error("GitHub account mismatch during installation verification")
    True -> {
      use all <- result.try(
        fetch_user_installations(cfg.api_base, access_token, 1, []),
      )
      Ok(list.filter(all, fn(inst) { !inst.suspended }))
    }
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
      case oauth_code {
        Some(code) if code != "" -> {
          use allowed <- result.try(list_user_installations_by_code(
            cfg,
            expected_user_id,
            code,
            redirect_uri,
          ))
          case
            list.any(allowed, fn(i) {
              i.installation_id == installation.installation_id
            })
          {
            True -> Ok(Nil)
            False ->
              Error(
                "Your GitHub account does not have access to this installation",
              )
          }
        }
        _ ->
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
    PutCandidates(workspace_id, user_id, installations, reply) -> {
      let now = now_ms()
      let pruned = prune_candidates(state.candidates, now)
      let next_candidates = case installations {
        [] -> dict.delete(pruned, #(workspace_id, user_id))
        _ ->
          dict.insert(
            pruned,
            #(workspace_id, user_id),
            CandidateEntry(
              installations:,
              expires_at_ms: now + candidate_ttl_ms,
            ),
          )
      }
      process.send(reply, Nil)
      actor.continue(State(..state, candidates: next_candidates))
    }
    GetCandidates(workspace_id, user_id, reply) -> {
      let now = now_ms()
      let pruned = prune_candidates(state.candidates, now)
      let found = case dict.get(pruned, #(workspace_id, user_id)) {
        Ok(entry) if entry.expires_at_ms > now -> entry.installations
        _ -> []
      }
      process.send(reply, found)
      actor.continue(State(..state, candidates: pruned))
    }
    ConsumeCandidate(workspace_id, user_id, installation_id, reply) -> {
      let now = now_ms()
      let pruned = prune_candidates(state.candidates, now)
      case dict.get(pruned, #(workspace_id, user_id)) {
        Ok(entry) if entry.expires_at_ms > now ->
          case
            list.find(entry.installations, fn(i) {
              i.installation_id == installation_id
            })
          {
            Ok(inst) -> {
              let rest =
                list.filter(entry.installations, fn(i) {
                  i.installation_id != installation_id
                })
              let next_candidates = case rest {
                [] -> dict.delete(pruned, #(workspace_id, user_id))
                _ ->
                  dict.insert(
                    pruned,
                    #(workspace_id, user_id),
                    CandidateEntry(..entry, installations: rest),
                  )
              }
              process.send(reply, Ok(inst))
              actor.continue(State(..state, candidates: next_candidates))
            }
            Error(_) -> {
              process.send(
                reply,
                Error(
                  "GitHub installation was not found in your verified session; click Connect Existing again",
                ),
              )
              actor.continue(State(..state, candidates: pruned))
            }
          }
        _ -> {
          process.send(
            reply,
            Error(
              "GitHub connection session expired; click Connect Existing again",
            ),
          )
          actor.continue(State(..state, candidates: pruned))
        }
      }
    }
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

fn prune_candidates(
  candidates: Dict(#(String, String), CandidateEntry),
  now: Int,
) -> Dict(#(String, String), CandidateEntry) {
  dict.filter(candidates, fn(_, entry) { entry.expires_at_ms > now })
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
        use expires_at <- decode.optional_field(
          "expires_at",
          None,
          decode.optional(decode.string),
        )
        decode.success(#(token, expires_at))
      }
      case json.parse(resp.body, dec) {
        Ok(#(token, expires_at_opt)) if token != "" -> {
          let expires_at_ms = case expires_at_opt {
            Some(ts) ->
              case parse_rfc3339_ms(ts) {
                Ok(ms) if ms > now -> ms
                _ -> now + default_token_ttl_ms
              }
            None -> now + default_token_ttl_ms
          }
          Ok(CachedToken(token:, expires_at_ms:))
        }
        _ -> Error("Unexpected response from GitHub installation token API")
      }
    }
  }
}

fn installation_info_decoder() -> decode.Decoder(InstallationInfo) {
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

fn parse_installation_info(body: String) -> Result(InstallationInfo, String) {
  json.parse(body, installation_info_decoder())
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
    |> result.map_error(fn(e) {
      logging.log(
        logging.Warning,
        "github app oauth exchange transport error: " <> string.inspect(e),
      )
      "Unable to verify GitHub OAuth code"
    }),
  )
  case resp.status == 200 {
    False -> {
      logging.log(
        logging.Warning,
        "github app oauth exchange HTTP " <> int.to_string(resp.status),
      )
      Error("GitHub OAuth code exchange failed")
    }
    True -> {
      let tok_dec = {
        use tok <- decode.field("access_token", decode.string)
        decode.success(tok)
      }
      case json.parse(resp.body, tok_dec) {
        Ok(tok) if tok != "" -> Ok(tok)
        _ -> {
          let err_dec = {
            use err_code <- decode.optional_field("error", "", decode.string)
            use err_desc <- decode.optional_field(
              "error_description",
              "",
              decode.string,
            )
            decode.success(#(err_code, err_desc))
          }
          let err_summary = case json.parse(resp.body, err_dec) {
            Ok(#(c, d)) if c != "" -> c <> " (" <> d <> ")"
            _ -> "missing access_token"
          }
          logging.log(
            logging.Warning,
            "github app oauth exchange rejected: " <> err_summary,
          )
          Error("GitHub OAuth code exchange returned no access token")
        }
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

fn fetch_user_installations(
  api_base: String,
  access_token: String,
  page: Int,
  acc: List(InstallationInfo),
) -> Result(List(InstallationInfo), String) {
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
          let page_dec = {
            use items <- decode.field(
              "installations",
              decode.list(installation_info_decoder()),
            )
            decode.success(items)
          }
          use items <- result.try(
            json.parse(resp.body, page_dec)
            |> result.replace_error(
              "Unexpected response from GitHub user installations API",
            ),
          )
          let merged = list.append(acc, items)
          case list.length(items) == 100 {
            True ->
              fetch_user_installations(api_base, access_token, page + 1, merged)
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

@external(erlang, "open_loop_ffi", "parse_rfc3339_ms")
fn parse_rfc3339_ms(raw: String) -> Result(Int, Nil)
