//// VcsProvider port: pull request creation, status observation, and automated squash merge.

import gleam/bit_array
import gleam/crypto
import gleam/dynamic/decode
import gleam/http
import gleam/http/request
import gleam/httpc
import gleam/int
import gleam/json
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import gleam/uri
import logging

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
    draft: Bool,
  )
  PrMerged(
    commit_sha: String,
    head_sha: Option(String),
    head_ref: Option(String),
    base_ref: Option(String),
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
    open_pr: fn(OpenPrSpec) -> Result(OpenedPr, String),
    get_pr_status: fn(String, Int) -> Result(PrStatus, String),
    get_checks_status: fn(String, String) -> Result(ChecksState, String),
    merge_pr: fn(String, Option(Int), String, Option(String)) ->
      Result(MergeOutcome, String),
  )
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

/// Real GitHub REST API v3 provider (open PR, poll status, paginated check-runs, and automated squash merge).
/// By default (`allow_no_ci = False`), requires at least 1 passing check-run or commit status before auto-merge.
pub fn github_provider(token: String, api_base: String) -> VcsProvider {
  github_provider_with_options(token, api_base, False)
}

pub fn github_provider_with_options(
  token: String,
  api_base: String,
  allow_no_ci: Bool,
) -> VcsProvider {
  let base = strip_trailing_slash(api_base)
  let web_origin = web_origin_for_api_base(base)
  let gh_get = fn(url: String, label: String) {
    use req0 <- result.try(
      request.to(url) |> result.replace_error("invalid GitHub URL"),
    )
    let req =
      req0
      |> request.set_method(http.Get)
      |> request.set_header("accept", "application/vnd.github+json")
      |> request.set_header("authorization", "Bearer " <> token)
      |> request.set_header("user-agent", "open-loop")
    use resp <- result.try(
      httpc.configure()
      |> httpc.timeout(15_000)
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
      True -> Ok(resp.body)
      False -> {
        logging.log(
          logging.Warning,
          "github " <> label <> " HTTP " <> int.to_string(resp.status),
        )
        Error("GitHub " <> label <> " HTTP " <> int.to_string(resp.status))
      }
    }
  }
  let get_checks = fn(repo: String, sha: String) {
    use all_runs <- result.try(
      fetch_all_check_runs(gh_get, base, repo, sha, 1, []),
    )
    let runs_state = evaluate_check_runs(all_runs)
    case runs_state {
      ChecksFailed(reason) -> Ok(ChecksFailed(reason))
      ChecksPending(reason) -> Ok(ChecksPending(reason))
      ChecksPassed -> {
        let status_url =
          base <> "/repos/" <> repo <> "/commits/" <> sha <> "/status"
        use status_body <- result.try(gh_get(status_url, "commit_status"))
        use #(status_state, status_count) <- result.try(
          parse_github_commit_status_raw(status_body),
        )
        case status_count > 0, status_state {
          True, "pending" ->
            Ok(ChecksPending("commit status checks are pending"))
          True, "success" -> Ok(ChecksPassed)
          True, other -> Ok(ChecksFailed("commit status is " <> other))
          False, _ -> {
            let has_success_run =
              list.any(all_runs, fn(r) {
                r.status == "completed" && r.conclusion == Some("success")
              })
            case has_success_run || allow_no_ci {
              True -> Ok(ChecksPassed)
              False ->
                Ok(ChecksPending(
                  "no successful CI check run or commit status reported yet (set OPEN_LOOP_ALLOW_NO_CI=true for repos without CI)",
                ))
            }
          }
        }
      }
    }
  }
  let get_status = fn(repo: String, pr_number: Int) {
    let url = base <> "/repos/" <> repo <> "/pulls/" <> int.to_string(pr_number)
    use req0 <- result.try(
      request.to(url) |> result.replace_error("invalid GitHub URL"),
    )
    let req =
      req0
      |> request.set_method(http.Get)
      |> request.set_header("accept", "application/vnd.github+json")
      |> request.set_header("authorization", "Bearer " <> token)
      |> request.set_header("user-agent", "open-loop")
    use resp <- result.try(
      httpc.configure()
      |> httpc.timeout(15_000)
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
        logging.log(
          logging.Warning,
          "github get_pr_status HTTP " <> int.to_string(resp.status),
        )
        Error(
          "GitHub get_pr_status failed (HTTP "
          <> int.to_string(resp.status)
          <> ")",
        )
      }
      True -> parse_github_pr_status(resp.body)
    }
  }

  VcsProvider(
    name: "github",
    web_origin:,
    open_pr: fn(spec) {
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
        |> request.set_header("authorization", "Bearer " <> token)
        |> request.set_header("user-agent", "open-loop")
        |> request.set_header("content-type", "application/json")
        |> request.set_body(payload)
      use resp <- result.try(
        httpc.configure()
        |> httpc.timeout(15_000)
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
    merge_pr: fn(repo, pr_number, commit_title, expected_head_sha) {
      use pr_num <- result.try(case pr_number {
        Some(n) -> Ok(n)
        None -> Error("missing GitHub PR number for merge")
      })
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
      let base_fields = [
        #("merge_method", json.string("squash")),
        #("commit_title", json.string(commit_title)),
      ]
      let fields = case expected_head_sha {
        Some(sha) if sha != "" -> [#("sha", json.string(sha)), ..base_fields]
        _ -> base_fields
      }
      let payload = json.to_string(json.object(fields))
      let req =
        req0
        |> request.set_method(http.Put)
        |> request.set_header("accept", "application/vnd.github+json")
        |> request.set_header("authorization", "Bearer " <> token)
        |> request.set_header("user-agent", "open-loop")
        |> request.set_header("content-type", "application/json")
        |> request.set_body(payload)
      use resp <- result.try(
        httpc.configure()
        |> httpc.timeout(15_000)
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
        405 | 409 ->
          // Never bypass PR head/branch verification inside merge_pr: return MergePending so
          // the unified verify_github_pr_for_merge path inspects live PR state on the next check.
          Ok(MergePending(
            "GitHub PR #"
            <> int.to_string(pr_num)
            <> " checks or mergeability still pending",
          ))
        other -> {
          logging.log(
            logging.Warning,
            "github merge_pr HTTP "
              <> int.to_string(other)
              <> ": "
              <> string.slice(resp.body, 0, 300),
          )
          Error(
            "GitHub merge_pr rejected (HTTP " <> int.to_string(other) <> ")",
          )
        }
      }
    },
  )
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
    decode.success(#(state, merged, draft, sha, head_sha, head_ref, base_ref))
  }
  use #(state, merged, draft, sha, head_sha, head_ref, base_ref) <- result.try(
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
      ))
    False, _, "closed" -> Ok(PrClosed)
    _, _, _ ->
      Ok(PrOpen(
        head_sha: option.map(head_sha, string.lowercase),
        head_ref:,
        base_ref:,
        draft:,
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
  case has_more && page < 10 {
    True -> fetch_all_check_runs(gh_get, base, repo, sha, page + 1, combined)
    False ->
      case has_more && page >= 10 {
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
pub fn dry_run_vcs_provider() -> VcsProvider {
  VcsProvider(
    name: "dry_run",
    web_origin: "dry-run",
    open_pr: fn(spec) {
      Ok(OpenedPr(
        url: "dry-run://" <> spec.repo <> "/" <> spec.head_branch,
        number: None,
        dry_run: True,
      ))
    },
    get_pr_status: fn(_repo, _pr_number) {
      Ok(PrOpen(head_sha: None, head_ref: None, base_ref: None, draft: False))
    },
    get_checks_status: fn(_repo, _sha) { Ok(ChecksPassed) },
    merge_pr: fn(repo, _pr_number, commit_title, _expected_sha) {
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
