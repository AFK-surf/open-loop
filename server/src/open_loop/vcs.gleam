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
  PrMerged(commit_sha: String)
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
    web_host: String,
    open_pr: fn(OpenPrSpec) -> Result(OpenedPr, String),
    get_pr_status: fn(String, Int) -> Result(PrStatus, String),
    get_checks_status: fn(String, String) -> Result(ChecksState, String),
    merge_pr: fn(String, Option(Int), String, Option(String)) ->
      Result(MergeOutcome, String),
  )
}

pub fn web_host_for_api_base(api_base: String) -> String {
  let trimmed = string.lowercase(strip_trailing_slash(api_base))
  let after_scheme = case string.split_once(trimmed, "://") {
    Ok(#(_, rest)) -> rest
    Error(_) -> trimmed
  }
  let host_port = case string.split_once(after_scheme, "/") {
    Ok(#(h, _)) -> h
    Error(_) -> after_scheme
  }
  let host = case string.split_once(host_port, ":") {
    Ok(#(h, _)) -> h
    Error(_) -> host_port
  }
  case host {
    "api.github.com" | "127.0.0.1" | "localhost" | "" -> "github.com"
    _ ->
      case string.starts_with(host, "api.") {
        True -> string.drop_start(host, 4)
        False -> host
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

/// Real GitHub REST API v3 provider (open PR, poll status, and automated squash merge).
pub fn github_provider(token: String, api_base: String) -> VcsProvider {
  let base = strip_trailing_slash(api_base)
  let web_host = web_host_for_api_base(base)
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
    let runs_url =
      base <> "/repos/" <> repo <> "/commits/" <> sha <> "/check-runs"
    use runs_body <- result.try(gh_get(runs_url, "check_runs"))
    use runs_state <- result.try(parse_github_check_runs(runs_body))
    case runs_state {
      ChecksPassed -> {
        let status_url =
          base <> "/repos/" <> repo <> "/commits/" <> sha <> "/status"
        use status_body <- result.try(gh_get(status_url, "commit_status"))
        parse_github_commit_status(status_body)
      }
      other -> Ok(other)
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
    web_host:,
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
          case get_status(repo, pr_num) {
            Ok(PrMerged(sha)) -> Ok(MergeSucceeded(string.lowercase(sha)))
            _ ->
              Ok(MergePending(
                "GitHub PR #"
                <> int.to_string(pr_num)
                <> " checks or mergeability still pending",
              ))
          }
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
    True, Some(s), _ if s != "" -> Ok(PrMerged(s))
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

pub fn parse_github_check_runs(body: String) -> Result(ChecksState, String) {
  let run_dec = {
    use name <- decode.field("name", decode.string)
    use status <- decode.field("status", decode.string)
    use conclusion <- decode.optional_field(
      "conclusion",
      None,
      decode.optional(decode.string),
    )
    decode.success(#(
      name,
      string.lowercase(status),
      option.map(conclusion, string.lowercase),
    ))
  }
  let dec =
    decode.optional_field(
      "check_runs",
      [],
      decode.list(run_dec),
      decode.success,
    )
  use runs <- result.try(
    json.parse(body, dec)
    |> result.map_error(fn(_) { "unexpected GitHub check-runs JSON" }),
  )
  let failed =
    list.find(runs, fn(r) {
      let #(_, st, conc) = r
      st == "completed"
      && case conc {
        Some("success") | Some("neutral") | Some("skipped") -> False
        _ -> True
      }
    })
  case failed {
    Ok(#(name, _, conc)) ->
      Ok(ChecksFailed(
        "check '"
        <> name
        <> "' concluded with "
        <> option.unwrap(conc, "unknown"),
      ))
    Error(_) ->
      case list.find(runs, fn(r) { r.1 != "completed" }) {
        Ok(#(name, st, _)) ->
          Ok(ChecksPending("check '" <> name <> "' is " <> st))
        Error(_) -> Ok(ChecksPassed)
      }
  }
}

pub fn parse_github_commit_status(body: String) -> Result(ChecksState, String) {
  let dec = {
    use state <- decode.field("state", decode.string)
    use total_count <- decode.optional_field("total_count", 0, decode.int)
    decode.success(#(string.lowercase(state), total_count))
  }
  use #(state, total_count) <- result.try(
    json.parse(body, dec)
    |> result.map_error(fn(_) { "unexpected GitHub commit status JSON" }),
  )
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
    web_host: "dry-run",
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
