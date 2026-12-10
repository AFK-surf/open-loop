//// VcsProvider port: pull request creation, status observation, and automated PR merge.

import gleam/bit_array
import gleam/crypto
import gleam/dynamic/decode
import gleam/http
import gleam/http/request
import gleam/http/response.{type Response}
import gleam/httpc
import gleam/int
import gleam/json
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import gleam/uri
import logging
import open_loop/github_app.{type GitHubApp}
import open_loop/model.{type MergeMethod}
import open_loop/workspace.{type WorkspaceStore}

pub type OpenPrSpec {
  OpenPrSpec(
    repo: String,
    head_branch: String,
    base_branch: String,
    title: String,
    body: String,
  )
}

pub type OpenedPr {
  OpenedPr(url: String, number: Option(Int), dry_run: Bool)
}

pub type PrStatus {
  PrOpen(
    head_sha: Option(String),
    head_ref: Option(String),
    base_ref: Option(String),
    head_repo: Option(String),
    base_repo: Option(String),
    draft: Bool,
    mergeable: Option(Bool),
    mergeable_state: Option(String),
  )
  PrMerged(
    commit_sha: String,
    head_sha: Option(String),
    head_ref: Option(String),
    base_ref: Option(String),
    head_repo: Option(String),
    base_repo: Option(String),
  )
  PrClosed
}

pub type ChecksState {
  ChecksPassed
  ChecksPending(reason: String)
  ChecksFailed(reason: String)
}

pub type MergeOutcome {
  MergeSucceeded(commit_sha: String)
  MergePending(reason: String)
}

pub type VcsProvider {
  VcsProvider(
    name: String,
    web_origin: String,
    can_merge_repo: fn(String, String) -> Bool,
    open_pr: fn(String, OpenPrSpec) -> Result(OpenedPr, String),
    get_pr_status: fn(String, String, Int) -> Result(PrStatus, String),
    get_checks_status: fn(String, String, String) -> Result(ChecksState, String),
    merge_pr: fn(
      String,
      String,
      Option(Int),
      MergeMethod,
      String,
      Option(String),
    ) -> Result(MergeOutcome, String),
  )
}

pub fn is_github_provider(vcs: VcsProvider) -> Bool {
  vcs.name == "github" || vcs.name == "github_app"
}

pub fn web_origin_for_api_base(api_base: String) -> String {
  let trimmed = strip_trailing_slash(api_base)
  case uri.parse(trimmed) {
    Ok(u) ->
      case u.scheme, u.host {
        Some(scheme), Some(host) -> {
          let scheme_lc = string.lowercase(scheme)
          let host_lc = string.lowercase(host)
          case host_lc {
            "api.github.com" | "127.0.0.1" | "localhost" | "" ->
              "https://github.com"
            _ -> {
              let web_host = case string.starts_with(host_lc, "api.") {
                True -> string.drop_start(host_lc, 4)
                False -> host_lc
              }
              let port_suffix = case u.port {
                Some(p)
                  if !{
                    { scheme_lc == "https" && p == 443 }
                    || { scheme_lc == "http" && p == 80 }
                  }
                -> ":" <> int.to_string(p)
                _ -> ""
              }
              scheme_lc <> "://" <> web_host <> port_suffix
            }
          }
        }
        _, _ -> "https://github.com"
      }
    Error(_) -> "https://github.com"
  }
}

fn strip_trailing_slash(url: String) -> String {
  let trimmed = string.trim(url)
  case string.ends_with(trimmed, "/") {
    True -> strip_trailing_slash(string.drop_end(trimmed, 1))
    False -> trimmed
  }
}

const github_http_timeout_ms = 15_000

const check_run_page_limit = 10

pub fn github_request_timeout_ms() -> Int {
  github_app.installation_token_timeout_ms + github_http_timeout_ms
}

pub fn github_merge_timeout_ms() -> Int {
  // PR status, up to ten pages of check runs, commit status, then merge.
  { check_run_page_limit + 3 } * github_request_timeout_ms()
}

/// Real GitHub REST API v3 provider (open PR, poll status, paginated check-runs, and automated PR merge).
/// By default (`allow_no_ci = False`), requires at least 1 passing check-run or commit status before auto-merge.
pub fn github_provider(token: String, api_base: String) -> VcsProvider {
  github_provider_with_options(token, api_base, False)
}

pub fn github_provider_with_options(
  token: String,
  api_base: String,
  allow_no_ci: Bool,
) -> VcsProvider {
  github_provider_with_resolver(
    "github",
    api_base,
    allow_no_ci,
    fn(_ws_id, _repo) { True },
    fn(_ws_id, _repo) { Ok(token) },
    fn(_ws_id, _repo) { Nil },
  )
}

/// Workspace-isolated GitHub App VCS provider.
/// Each workspace binds its own GitHub App installation(s); tokens are minted
/// on demand with the global singleton GitHub App private key and cached.
pub fn github_app_provider(
  app: GitHubApp,
  ws_store: WorkspaceStore,
  api_base: String,
  allow_no_ci: Bool,
) -> VcsProvider {
  github_provider_with_resolver(
    "github_app",
    api_base,
    allow_no_ci,
    fn(ws_id, repo) {
      option.is_some(workspace.find_github_installation_for_repo(
        ws_store,
        ws_id,
        repo,
      ))
    },
    fn(ws_id, repo) {
      case workspace.find_github_installation_for_repo(ws_store, ws_id, repo) {
        Some(inst) ->
          github_app.get_installation_token(app, inst.installation_id)
        None -> {
          let owner = case string.split(string.trim(repo), "/") {
            [o, ..] if o != "" -> o
            _ -> repo
          }
          Error(
            "GitHub is not connected for '"
            <> owner
            <> "' in this workspace. Install the GitHub App in Workspace Settings.",
          )
        }
      }
    },
    fn(ws_id, repo) {
      case workspace.find_github_installation_for_repo(ws_store, ws_id, repo) {
        Some(inst) ->
          github_app.invalidate_installation_token(app, inst.installation_id)
        None -> Nil
      }
    },
  )
}

fn github_provider_with_resolver(
  provider_name: String,
  api_base: String,
  allow_no_ci: Bool,
  can_merge_repo: fn(String, String) -> Bool,
  resolve_token: fn(String, String) -> Result(String, String),
  on_unauthorized: fn(String, String) -> Nil,
) -> VcsProvider {
  let base = strip_trailing_slash(api_base)
  let web_origin = web_origin_for_api_base(base)
  let gh_get = fn(ws_id: String, repo: String, url: String, label: String) {
    use token <- result.try(resolve_token(ws_id, repo))
    use req0 <- result.try(
      request.to(url) |> result.replace_error("invalid GitHub URL"),
    )
    let req =
      req0
      |> request.set_method(http.Get)
      |> request.set_header("accept", "application/vnd.github+json")
      |> request.set_header("x-github-api-version", "2022-11-28")
      |> request.set_header("authorization", "Bearer " <> token)
      |> request.set_header("user-agent", "open-loop")
    use resp <- result.try(
      httpc.configure()
      |> httpc.timeout(github_http_timeout_ms)
      |> httpc.dispatch(req)
      |> result.map_error(fn(e) {
        logging.log(
          logging.Warning,
          "github " <> label <> " transport error: " <> string.inspect(e),
        )
        "GitHub " <> label <> " request failed"
      }),
    )
    case resp.status == 200 {
      True -> Nil
      False -> {
        case resp.status == 401 {
          True -> on_unauthorized(ws_id, repo)
          False -> Nil
        }
        logging.log(
          logging.Warning,
          "github " <> label <> " HTTP " <> int.to_string(resp.status),
        )
      }
    }
    Ok(resp)
  }
  let get_checks = fn(ws_id: String, repo: String, sha: String) {
    let scoped_get = fn(url, label) {
      use resp <- result.try(gh_get(ws_id, repo, url, label))
      case resp.status {
        200 -> Ok(resp.body)
        _ -> Error(format_github_http_error(label, resp))
      }
    }
    use all_runs <- result.try(
      fetch_all_check_runs(scoped_get, base, repo, sha, 1, []),
    )
    let runs_state = evaluate_check_runs(all_runs)
    case runs_state {
      ChecksFailed(reason) -> Ok(ChecksFailed(reason))
      ChecksPending(reason) -> Ok(ChecksPending(reason))
      ChecksPassed -> {
        let status_url =
          base <> "/repos/" <> repo <> "/commits/" <> sha <> "/status"
        let has_success_run =
          list.any(all_runs, fn(r) {
            r.status == "completed" && r.conclusion == Some("success")
          })
        use resp <- result.try(gh_get(ws_id, repo, status_url, "commit_status"))
        use #(status_state, status_count) <- result.try(read_commit_status(
          resp,
          has_success_run,
          list.is_empty(all_runs),
        ))
        case status_count > 0, status_state {
          True, "pending" ->
            Ok(ChecksPending("commit status checks are pending"))
          True, "success" -> Ok(ChecksPassed)
          True, other -> Ok(ChecksFailed("commit status is " <> other))
          False, _ -> {
            case has_success_run || allow_no_ci {
              True -> Ok(ChecksPassed)
              False ->
                Ok(ChecksPending(
                  "Waiting for required GitHub checks to pass before merging",
                ))
            }
          }
        }
      }
    }
  }
  let get_status = fn(ws_id: String, repo: String, pr_number: Int) {
    use token <- result.try(resolve_token(ws_id, repo))
    let url = base <> "/repos/" <> repo <> "/pulls/" <> int.to_string(pr_number)
    use req0 <- result.try(
      request.to(url) |> result.replace_error("invalid GitHub URL"),
    )
    let req =
      req0
      |> request.set_method(http.Get)
      |> request.set_header("accept", "application/vnd.github+json")
      |> request.set_header("x-github-api-version", "2022-11-28")
      |> request.set_header("authorization", "Bearer " <> token)
      |> request.set_header("user-agent", "open-loop")
    use resp <- result.try(
      httpc.configure()
      |> httpc.timeout(github_http_timeout_ms)
      |> httpc.dispatch(req)
      |> result.map_error(fn(e) {
        logging.log(
          logging.Warning,
          "github get_pr_status transport error: " <> string.inspect(e),
        )
        "GitHub API request failed"
      }),
    )
    case resp.status == 200 {
      False -> {
        case resp.status == 401 {
          True -> on_unauthorized(ws_id, repo)
          False -> Nil
        }
        logging.log(
          logging.Warning,
          "github get_pr_status HTTP " <> int.to_string(resp.status),
        )
        Error(format_github_http_error("get_pr_status", resp))
      }
      True -> parse_github_pr_status(resp.body)
    }
  }

  VcsProvider(
    name: provider_name,
    web_origin:,
    can_merge_repo:,
    open_pr: fn(ws_id, spec) {
      use token <- result.try(resolve_token(ws_id, spec.repo))
      let url = base <> "/repos/" <> spec.repo <> "/pulls"
      use req0 <- result.try(
        request.to(url) |> result.replace_error("invalid GitHub URL"),
      )
      let payload =
        json.to_string(
          json.object([
            #("title", json.string(spec.title)),
            #("head", json.string(spec.head_branch)),
            #("base", json.string(spec.base_branch)),
            #("body", json.string(spec.body)),
            #("draft", json.bool(False)),
          ]),
        )
      let req =
        req0
        |> request.set_method(http.Post)
        |> request.set_header("accept", "application/vnd.github+json")
        |> request.set_header("x-github-api-version", "2022-11-28")
        |> request.set_header("authorization", "Bearer " <> token)
        |> request.set_header("user-agent", "open-loop")
        |> request.set_header("content-type", "application/json")
        |> request.set_body(payload)
      use resp <- result.try(
        httpc.configure()
        |> httpc.timeout(github_http_timeout_ms)
        |> httpc.dispatch(req)
        |> result.map_error(fn(e) {
          logging.log(
            logging.Warning,
            "github open_pr transport error: " <> string.inspect(e),
          )
          "GitHub API request failed"
        }),
      )
      case resp.status >= 200 && resp.status < 300 {
        False -> {
          case resp.status == 401 {
            True -> on_unauthorized(ws_id, spec.repo)
            False -> Nil
          }
          logging.log(
            logging.Warning,
            "github open_pr HTTP "
              <> int.to_string(resp.status)
              <> ": "
              <> string.slice(resp.body, 0, 300),
          )
          Error(
            "GitHub open_pr rejected (HTTP "
            <> int.to_string(resp.status)
            <> ")",
          )
        }
        True -> {
          let dec = {
            use html_url <- decode.field("html_url", decode.string)
            use number <- decode.field("number", decode.int)
            decode.success(OpenedPr(
              url: html_url,
              number: Some(number),
              dry_run: False,
            ))
          }
          json.parse(resp.body, dec)
          |> result.map_error(fn(_) { "unexpected GitHub open_pr response" })
        }
      }
    },
    get_pr_status: get_status,
    get_checks_status: get_checks,
    merge_pr: fn(
      ws_id,
      repo,
      pr_number,
      merge_method,
      commit_title,
      expected_head_sha,
    ) {
      use pr_num <- result.try(case pr_number {
        Some(n) -> Ok(n)
        None -> Error("missing GitHub PR number for merge")
      })
      use token <- result.try(resolve_token(ws_id, repo))
      let url =
        base
        <> "/repos/"
        <> repo
        <> "/pulls/"
        <> int.to_string(pr_num)
        <> "/merge"
      use req0 <- result.try(
        request.to(url) |> result.replace_error("invalid GitHub URL"),
      )
      let method_field = #(
        "merge_method",
        json.string(model.merge_method_to_string(merge_method)),
      )
      let base_fields = case merge_method {
        model.Rebase -> [method_field]
        model.Squash | model.Merge -> [
          method_field,
          #("commit_title", json.string(commit_title)),
        ]
      }
      let fields = case expected_head_sha {
        Some(sha) if sha != "" -> [#("sha", json.string(sha)), ..base_fields]
        _ -> base_fields
      }
      let payload = json.to_string(json.object(fields))
      let req =
        req0
        |> request.set_method(http.Put)
        |> request.set_header("accept", "application/vnd.github+json")
        |> request.set_header("x-github-api-version", "2022-11-28")
        |> request.set_header("authorization", "Bearer " <> token)
        |> request.set_header("user-agent", "open-loop")
        |> request.set_header("content-type", "application/json")
        |> request.set_body(payload)
      use resp <- result.try(
        httpc.configure()
        |> httpc.timeout(github_http_timeout_ms)
        |> httpc.dispatch(req)
        |> result.map_error(fn(e) {
          logging.log(
            logging.Warning,
            "github merge_pr transport error: " <> string.inspect(e),
          )
          "GitHub merge request failed"
        }),
      )
      case resp.status {
        200 -> {
          let dec = {
            use sha <- decode.field("sha", decode.string)
            decode.success(sha)
          }
          use sha <- result.try(
            json.parse(resp.body, dec)
            |> result.map_error(fn(_) { "unexpected GitHub merge response" }),
          )
          Ok(MergeSucceeded(string.lowercase(sha)))
        }
        405 | 409 | 422 -> {
          let decoder = {
            use message <- decode.field("message", decode.string)
            decode.success(message)
          }
          let message = json.parse(resp.body, decoder) |> result.unwrap("")
          let lower = string.lowercase(message)
          let pr = "GitHub PR #" <> int.to_string(pr_num)
          // Ref movement invalidates this snapshot. Let the worker re-check
          // the head SHA and mergeability against the latest refs on its next poll.
          case
            resp.status == 409
            && {
              string.contains(lower, "head branch was modified")
              || string.contains(lower, "base branch was modified")
            },
            is_merge_conflict_message(message),
            resp.status
          {
            True, _, _ ->
              Ok(MergePending(pr <> ": " <> string.slice(message, 0, 300)))
            False, True, _ ->
              Error(
                pr
                <> " has a merge conflict and is not mergeable: "
                <> string.slice(message, 0, 300),
              )
            False, False, 422 ->
              Error(format_github_http_error("merge_pr", resp))
            False, False, _ ->
              Ok(MergePending(pr <> " checks or mergeability still pending"))
          }
        }
        other -> {
          case other == 401 {
            True -> on_unauthorized(ws_id, repo)
            False -> Nil
          }
          logging.log(
            logging.Warning,
            "github merge_pr HTTP "
              <> int.to_string(other)
              <> ": "
              <> string.slice(resp.body, 0, 300),
          )
          Error(format_github_http_error("merge_pr", resp))
        }
      }
    },
  )
}

pub fn is_merge_conflict_message(message: String) -> Bool {
  let lower = string.lowercase(message)
  string.contains(lower, "merge conflict")
  || string.contains(lower, "not mergeable")
  || string.contains(lower, "cannot be rebased")
  || string.contains(lower, "out of date")
  || string.contains(lower, "out-of-date")
  || string.contains(lower, "conflicts")
}

pub fn parse_github_pr_status(body: String) -> Result(PrStatus, String) {
  let opt_nested_str = fn(field: String) {
    decode.optional({
      use v <- decode.optional_field(
        field,
        None,
        decode.optional(decode.string),
      )
      decode.success(v)
    })
    |> decode.map(option.flatten)
  }
  let opt_nested_repo_full_name = fn() {
    decode.optional({
      use repo <- decode.optional_field(
        "repo",
        None,
        opt_nested_str("full_name"),
      )
      decode.success(repo)
    })
    |> decode.map(option.flatten)
  }
  let dec = {
    use state <- decode.field("state", decode.string)
    use merged <- decode.optional_field("merged", False, decode.bool)
    use draft <- decode.optional_field("draft", False, decode.bool)
    use sha <- decode.optional_field(
      "merge_commit_sha",
      None,
      decode.optional(decode.string),
    )
    use head_sha <- decode.optional_field("head", None, opt_nested_str("sha"))
    use head_ref <- decode.optional_field("head", None, opt_nested_str("ref"))
    use base_ref <- decode.optional_field("base", None, opt_nested_str("ref"))
    use head_repo <- decode.optional_field(
      "head",
      None,
      opt_nested_repo_full_name(),
    )
    use base_repo <- decode.optional_field(
      "base",
      None,
      opt_nested_repo_full_name(),
    )
    use mergeable <- decode.optional_field(
      "mergeable",
      None,
      decode.optional(decode.bool),
    )
    use mergeable_state <- decode.optional_field(
      "mergeable_state",
      None,
      decode.optional(decode.string),
    )
    decode.success(#(
      state,
      merged,
      draft,
      sha,
      head_sha,
      head_ref,
      base_ref,
      head_repo,
      base_repo,
      mergeable,
      mergeable_state,
    ))
  }
  use
    #(
      state,
      merged,
      draft,
      sha,
      head_sha,
      head_ref,
      base_ref,
      head_repo,
      base_repo,
      mergeable,
      mergeable_state,
    )
  <- result.try(
    json.parse(body, dec)
    |> result.map_error(fn(_) { "unexpected GitHub PR status JSON" }),
  )
  case merged, sha, string.lowercase(state) {
    True, Some(s), _ if s != "" ->
      Ok(PrMerged(
        commit_sha: string.lowercase(s),
        head_sha: option.map(head_sha, string.lowercase),
        head_ref:,
        base_ref:,
        head_repo:,
        base_repo:,
      ))
    False, _, "closed" -> Ok(PrClosed)
    _, _, _ ->
      Ok(PrOpen(
        head_sha: option.map(head_sha, string.lowercase),
        head_ref:,
        base_ref:,
        head_repo:,
        base_repo:,
        draft:,
        mergeable:,
        mergeable_state: option.map(mergeable_state, string.lowercase),
      ))
  }
}

type CheckRunItem {
  CheckRunItem(name: String, status: String, conclusion: Option(String))
}

fn fetch_all_check_runs(
  gh_get: fn(String, String) -> Result(String, String),
  base: String,
  repo: String,
  sha: String,
  page: Int,
  acc: List(CheckRunItem),
) -> Result(List(CheckRunItem), String) {
  let runs_url =
    base
    <> "/repos/"
    <> repo
    <> "/commits/"
    <> sha
    <> "/check-runs?per_page=100&page="
    <> int.to_string(page)
  use runs_body <- result.try(gh_get(runs_url, "check_runs"))
  use #(total_count, page_runs) <- result.try(parse_check_runs_page(runs_body))
  let combined = list.append(acc, page_runs)
  let page_len = list.length(page_runs)
  let combined_len = list.length(combined)
  // Distinguish exact completion (e.g. 1,000 items on page 10 when total_count == 1000) from truncation.
  let has_more = case total_count > 0 {
    True -> combined_len < total_count && page_len > 0
    False -> page_len >= 100
  }
  case has_more && page < check_run_page_limit {
    True -> fetch_all_check_runs(gh_get, base, repo, sha, page + 1, combined)
    False ->
      case has_more && page >= check_run_page_limit {
        True ->
          Error("GitHub check-runs exceeded 10-page pagination safety limit")
        False -> Ok(combined)
      }
  }
}

fn parse_check_runs_page(
  body: String,
) -> Result(#(Int, List(CheckRunItem)), String) {
  let run_dec = {
    use name <- decode.field("name", decode.string)
    use status <- decode.field("status", decode.string)
    use conclusion <- decode.optional_field(
      "conclusion",
      None,
      decode.optional(decode.string),
    )
    decode.success(CheckRunItem(
      name:,
      status: string.lowercase(status),
      conclusion: option.map(conclusion, string.lowercase),
    ))
  }
  let dec = {
    use total_count <- decode.optional_field("total_count", 0, decode.int)
    use runs <- decode.optional_field("check_runs", [], decode.list(run_dec))
    decode.success(#(total_count, runs))
  }
  json.parse(body, dec)
  |> result.map_error(fn(_) { "unexpected GitHub check-runs JSON" })
}

fn evaluate_check_runs(runs: List(CheckRunItem)) -> ChecksState {
  let failed =
    list.find(runs, fn(r) {
      r.status == "completed"
      && case r.conclusion {
        Some("success") | Some("neutral") | Some("skipped") -> False
        _ -> True
      }
    })
  case failed {
    Ok(r) ->
      ChecksFailed(
        "check '"
        <> r.name
        <> "' concluded with "
        <> option.unwrap(r.conclusion, "unknown"),
      )
    Error(_) ->
      case list.find(runs, fn(r) { r.status != "completed" }) {
        Ok(r) -> ChecksPending("check '" <> r.name <> "' is " <> r.status)
        Error(_) -> ChecksPassed
      }
  }
}

pub fn parse_github_check_runs(body: String) -> Result(ChecksState, String) {
  use #(_, runs) <- result.try(parse_check_runs_page(body))
  Ok(evaluate_check_runs(runs))
}

fn parse_github_commit_status_raw(
  body: String,
) -> Result(#(String, Int), String) {
  let dec = {
    use state <- decode.field("state", decode.string)
    use total_count <- decode.optional_field("total_count", 0, decode.int)
    decode.success(#(string.lowercase(state), total_count))
  }
  json.parse(body, dec)
  |> result.map_error(fn(_) { "unexpected GitHub commit status JSON" })
}

pub fn parse_github_commit_status(body: String) -> Result(ChecksState, String) {
  use #(state, total_count) <- result.try(parse_github_commit_status_raw(body))
  case total_count <= 0, state {
    True, _ -> Ok(ChecksPassed)
    False, "success" -> Ok(ChecksPassed)
    False, "pending" -> Ok(ChecksPending("commit status checks are pending"))
    False, other -> Ok(ChecksFailed("commit status is " <> other))
  }
}

/// Deterministic dry-run VCS provider used when OPEN_LOOP_GITHUB_TOKEN is unset.
/// Emits `dry-run://` refs and supports autonomous auto-merge ONLY for explicit `dry-run://` PRs.
/// Honest production VCS provider used when neither GitHub App nor a GitHub token is configured.
/// Never accepts `dry-run://` refs and never fabricates simulated merges.
pub fn unconfigured_vcs_provider() -> VcsProvider {
  VcsProvider(
    name: "unconfigured",
    web_origin: "https://github.com",
    can_merge_repo: fn(_ws_id, _repo) { False },
    open_pr: fn(_ws_id, _spec) {
      Error("GitHub integration is not configured on this server")
    },
    get_pr_status: fn(_ws_id, _repo, _pr_number) {
      Error("GitHub integration is not configured on this server")
    },
    get_checks_status: fn(_ws_id, _repo, _sha) {
      Error("GitHub integration is not configured on this server")
    },
    merge_pr: fn(
      _ws_id,
      _repo,
      _pr_number,
      _merge_method,
      _commit_title,
      _expected_sha,
    ) {
      Error("GitHub integration is not configured on this server")
    },
  )
}

/// Deterministic dry-run VCS provider used ONLY on loopback / explicit demo mode.
/// Emits `dry-run://` refs and supports autonomous auto-merge ONLY for explicit `dry-run://` PRs.
pub fn dry_run_vcs_provider() -> VcsProvider {
  VcsProvider(
    name: "dry_run",
    web_origin: "dry-run",
    can_merge_repo: fn(_ws_id, _repo) { False },
    open_pr: fn(_ws_id, spec) {
      Ok(OpenedPr(
        url: "dry-run://" <> spec.repo <> "/" <> spec.head_branch,
        number: None,
        dry_run: True,
      ))
    },
    get_pr_status: fn(_ws_id, _repo, _pr_number) {
      Ok(PrOpen(
        head_sha: None,
        head_ref: None,
        base_ref: None,
        head_repo: None,
        base_repo: None,
        draft: False,
        mergeable: Some(True),
        mergeable_state: Some("clean"),
      ))
    },
    get_checks_status: fn(_ws_id, _repo, _sha) { Ok(ChecksPassed) },
    merge_pr: fn(
      _ws_id,
      repo,
      _pr_number,
      _merge_method,
      commit_title,
      _expected_sha,
    ) {
      let digest =
        crypto.hash(crypto.Sha256, <<{ repo <> ":" <> commit_title }:utf8>>)
      let sha =
        bit_array.base16_encode(digest)
        |> string.lowercase
        |> string.slice(0, 12)
      Ok(MergeSucceeded(sha))
    },
  )
}

fn read_commit_status(
  resp: Response(String),
  has_success_run: Bool,
  no_check_runs: Bool,
) -> Result(#(String, Int), String) {
  case resp.status, github_rate_limited(resp), has_success_run, no_check_runs {
    200, _, _, _ -> parse_github_commit_status_raw(resp.body)
    403, False, True, _ -> {
      logging.log(
        logging.Warning,
        "github commit_status returned 403 (missing statuses:read); falling back to check-runs",
      )
      Ok(#("", 0))
    }
    403, False, False, True ->
      Error(
        "GitHub App lacks commit statuses:read permission and no check-runs were found",
      )
    403, False, False, False ->
      Error(
        "GitHub App lacks commit statuses:read permission and no check-runs succeeded",
      )
    _, _, _, _ -> Error(format_github_http_error("commit_status", resp))
  }
}

fn github_rate_limited(resp: Response(String)) -> Bool {
  resp.status == 429
  || {
    resp.status == 403
    && {
      result.is_ok(response.get_header(resp, "retry-after"))
      || response.get_header(resp, "x-ratelimit-remaining")
      |> result.map(fn(v) { string.trim(v) == "0" })
      |> result.unwrap(False)
      || string.contains(string.lowercase(resp.body), "rate limit")
    }
  }
}

fn format_github_http_error(label: String, resp: Response(String)) -> String {
  let retry_hdr =
    response.get_header(resp, "retry-after")
    |> result.try(fn(v) { int.parse(string.trim(v)) })
    |> option.from_result
  let reset_sec =
    response.get_header(resp, "x-ratelimit-reset")
    |> result.try(fn(v) { int.parse(string.trim(v)) })
    |> option.from_result
  case github_rate_limited(resp) {
    True -> {
      let raw_wait = case retry_hdr, reset_sec {
        Some(s), _ -> s
        None, Some(reset_ts) -> reset_ts - { now_ms() / 1000 }
        None, None -> 60
      }
      let wait_sec = int.clamp(raw_wait, min: 5, max: 3600)
      "GitHub rate limit exceeded; retry after "
      <> int.to_string(wait_sec)
      <> "s"
    }
    False ->
      "GitHub "
      <> label
      <> " rejected (HTTP "
      <> int.to_string(resp.status)
      <> ")"
  }
}

/// Extract retry-after seconds from a rate-limit error message emitted by `vcs`.
pub fn parse_rate_limit_retry_sec(msg: String) -> Option(Int) {
  let lower = string.lowercase(msg)
  case string.contains(lower, "github rate limit") {
    False -> None
    True ->
      case string.split(lower, "retry after ") {
        [_, tail] ->
          case string.split(tail, "s") {
            [digits, ..] ->
              int.parse(string.trim(digits))
              |> result.map(fn(v) { int.clamp(v, min: 5, max: 3600) })
              |> option.from_result
            _ -> None
          }
        _ -> None
      }
  }
}

@external(erlang, "open_loop_ffi", "now_ms")
fn now_ms() -> Int
