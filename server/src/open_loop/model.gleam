//// Core domain model, 4-stage artifacts, L4ES sandbox config, input validation, and state-machine invariants.

import gleam/dynamic/decode.{type Decoder}
import gleam/int
import gleam/json.{type Json}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/string

pub type LoopStage {
  Observing
  Suggesting
  Planning
  Building
  AwaitingPrReview
  Reflecting
  Converged
  Exhausted
  Paused
}

pub type LoopEvent {
  SignalsReady
  SuggestionSelected
  SolutionApproved
  PrOpened(pr_url: String)
  BuildFailed(reason: String)
  HumanMergedPr(commit_sha: String)
  PrClosedWithoutMerge
  GoalConverged
  ContinueNextCycle
  MaxCyclesReached
  PauseRequested
  ResumeRequested
}

pub type LoopTemplate {
  Latency
  Security
  Accessibility
  Reliability
  Custom
}

pub type MetricVerdict {
  Improved
  Neutral
  Regressed
}

pub type SandboxConfig {
  SandboxConfig(
    driver: String,
    l4es_target: Option(String),
    l4es_size: Option(String),
    coding_agent: String,
  )
}

pub type Loop {
  Loop(
    id: String,
    name: String,
    repo: String,
    base_branch: String,
    template: LoopTemplate,
    stage: LoopStage,
    paused_from: Option(LoopStage),
    metric_name: String,
    target_value: Int,
    baseline_value: Int,
    current_value: Int,
    cycle: Int,
    max_cycles: Int,
    active_pr_url: Option(String),
    active_pr_number: Option(Int),
    pending_merge_sha: Option(String),
    post_merge_metric: Option(Int),
    cadence_ms: Int,
    probe_url: Option(String),
    sandbox: SandboxConfig,
    created_at_ms: Int,
    updated_at_ms: Int,
  )
}

pub type Signal {
  Signal(
    id: String,
    loop_id: String,
    source: String,
    summary: String,
    metric_value: Option(Int),
    severity: String,
    created_at_ms: Int,
  )
}

pub type Suggestion {
  Suggestion(
    id: String,
    loop_id: String,
    cycle: Int,
    title: String,
    rationale: String,
    expected_impact: String,
    confidence_pct: Int,
    signal_ids: List(String),
    status: String,
    created_at_ms: Int,
  )
}

pub type Solution {
  Solution(
    id: String,
    loop_id: String,
    suggestion_id: String,
    cycle: Int,
    title: String,
    summary: String,
    tradeoffs: String,
    files_scope: List(String),
    verification_plan: String,
    status: String,
    created_at_ms: Int,
  )
}

pub type BuildRun {
  BuildRun(
    id: String,
    loop_id: String,
    solution_id: String,
    cycle: Int,
    sandbox_driver: String,
    sandbox_name: String,
    branch: String,
    pr_url: Option(String),
    pr_number: Option(Int),
    metric_before: Int,
    test_summary: String,
    status: String,
    started_at_ms: Int,
    finished_at_ms: Option(Int),
    log_excerpt: String,
  )
}

pub type Reflection {
  Reflection(
    id: String,
    loop_id: String,
    build_run_id: String,
    cycle: Int,
    merge_commit_sha: String,
    metric_before: Int,
    metric_after: Int,
    target_value: Int,
    verdict: MetricVerdict,
    learning: String,
    next_action: String,
    created_at_ms: Int,
  )
}

pub type TemplateInfo {
  TemplateInfo(
    id: String,
    title: String,
    description: String,
    default_metric: String,
    goal_direction: String,
  )
}

pub fn builtin_templates() -> List(TemplateInfo) {
  [
    TemplateInfo(
      id: "latency",
      title: "Latency & Performance",
      description: "Monitor p95 latency and slow endpoints, propose optimizations, ship PRs, and verify latency drops.",
      default_metric: "http_p95_ms",
      goal_direction: "lower_is_better",
    ),
    TemplateInfo(
      id: "security",
      title: "Security Hygiene",
      description: "Continuously audit dependencies, headers, and auth paths, opening minimal fix PRs for review.",
      default_metric: "open_vulns_count",
      goal_direction: "lower_is_better",
    ),
    TemplateInfo(
      id: "accessibility",
      title: "Accessibility (a11y)",
      description: "Track contrast, keyboard navigation, and ARIA regressions and ship verified UI fixes.",
      default_metric: "a11y_violations",
      goal_direction: "lower_is_better",
    ),
    TemplateInfo(
      id: "reliability",
      title: "Error Rate & Reliability",
      description: "Ingest 5xx spikes and crash reports, isolate root causes, open fix PRs, and confirm error drop.",
      default_metric: "error_rate_bps",
      goal_direction: "lower_is_better",
    ),
    TemplateInfo(
      id: "custom",
      title: "Custom Product KPI",
      description: "Define any custom metric, signal source, and goal threshold for continuous improvement.",
      default_metric: "custom_kpi",
      goal_direction: "higher_is_better",
    ),
  ]
}

pub fn default_sandbox() -> SandboxConfig {
  SandboxConfig(
    driver: "l4es",
    l4es_target: None,
    l4es_size: Some("standard"),
    coding_agent: "claude",
  )
}

/// Evaluate whether `after` moved toward `target` compared to `before`.
pub fn evaluate_verdict(before: Int, after: Int, target: Int) -> MetricVerdict {
  let dist_before = int.absolute_value(before - target)
  let dist_after = int.absolute_value(after - target)
  case dist_after < dist_before, dist_after > dist_before {
    True, _ -> Improved
    False, True -> Regressed
    False, False -> Neutral
  }
}

/// Check whether `current` has reached or surpassed `target` starting from `baseline`.
pub fn goal_reached(baseline: Int, current: Int, target: Int) -> Bool {
  case baseline >= target {
    True -> current <= target
    False -> current >= target
  }
}

pub fn verdict_to_string(v: MetricVerdict) -> String {
  case v {
    Improved -> "improved"
    Neutral -> "neutral"
    Regressed -> "regressed"
  }
}

pub fn verdict_from_string(s: String) -> Result(MetricVerdict, String) {
  case string.lowercase(string.trim(s)) {
    "improved" -> Ok(Improved)
    "neutral" -> Ok(Neutral)
    "regressed" -> Ok(Regressed)
    other -> Error("unknown verdict: " <> other)
  }
}

/// Strictly validate `owner/name` repository format (no traversal, whitespace, or shell metacharacters).
pub fn validate_repo(raw: String) -> Result(String, String) {
  let trimmed = string.trim(raw)
  case string.split(trimmed, "/") {
    [owner, name] ->
      case
        is_safe_slug(owner, 64)
        && is_safe_slug(name, 100)
        && owner != "."
        && owner != ".."
        && name != "."
        && name != ".."
      {
        True -> Ok(trimmed)
        False -> Error("repo must match owner/name with [A-Za-z0-9._-] only")
      }
    _ -> Error("repo must be in owner/name format")
  }
}

/// Strictly validate L4ES SSH front-door target template `{name}.<workspace>@<host>`.
pub fn validate_l4es_target(raw: String) -> Result(String, String) {
  let trimmed = string.trim(raw)
  case string.length(trimmed) <= 160 && string.starts_with(trimmed, "{name}.") {
    False -> Error("l4es_target must start with '{name}.' and be <= 160 chars")
    True -> {
      let rest = string.drop_start(trimmed, 7)
      case string.split(rest, "@") {
        [workspace, host] ->
          case
            is_safe_slug(workspace, 64)
            && is_safe_hostname(host)
            && !string.contains(host, "..")
          {
            True -> Ok(trimmed)
            False ->
              Error(
                "l4es_target must match {name}.<workspace>@<host> with safe characters only",
              )
          }
        _ -> Error("l4es_target must match {name}.<workspace>@<host>")
      }
    }
  }
}

/// Strictly validate sandbox driver (`l4es` or `local`).
pub fn validate_sandbox_driver(raw: String) -> Result(String, String) {
  case string.lowercase(string.trim(raw)) {
    "l4es" -> Ok("l4es")
    "local" -> Ok("local")
    other -> Error("sandbox_driver must be 'l4es' or 'local', got: " <> other)
  }
}

/// Strictly validate an optional HTTP probe URL (`http://` or `https://`),
/// blocking loopback, RFC1918 private, and link-local metadata hosts (SSRF guard).
pub fn validate_probe_url(raw: String) -> Result(String, String) {
  let trimmed = string.trim(raw)
  let ok_scheme =
    string.starts_with(trimmed, "http://")
    || string.starts_with(trimmed, "https://")
  let no_bad_chars =
    list.all(string.to_utf_codepoints(trimmed), fn(cp) {
      let n = string.utf_codepoint_to_int(cp)
      n > 32 && n < 127
    })
  case ok_scheme && no_bad_chars && string.length(trimmed) <= 512 {
    False -> Error("probe_url must be a valid http:// or https:// URL")
    True -> {
      let host = extract_url_host(trimmed)
      case host != "" && !is_private_or_local_host(host) {
        True -> Ok(trimmed)
        False ->
          Error(
            "probe_url host must be a public address (loopback, link-local, and private RFC1918 hosts are blocked)",
          )
      }
    }
  }
}

fn extract_url_host(url: String) -> String {
  let after_scheme = case string.split_once(url, "://") {
    Ok(#(_, rest)) -> rest
    Error(_) -> ""
  }
  let authority = case string.split_once(after_scheme, "/") {
    Ok(#(auth, _)) -> auth
    Error(_) -> after_scheme
  }
  let host_port = case string.split_once(authority, "@") {
    Ok(#(_, hp)) -> hp
    Error(_) -> authority
  }
  let lc = string.lowercase(host_port)
  case string.starts_with(lc, "[") {
    True ->
      case string.split_once(lc, "]") {
        Ok(#(bracketed, _)) -> bracketed <> "]"
        Error(_) -> ""
      }
    False ->
      case string.split_once(lc, ":") {
        Ok(#(h, _)) -> h
        Error(_) -> lc
      }
  }
}

fn is_private_or_local_host(host: String) -> Bool {
  host == "localhost"
  || string.ends_with(host, ".localhost")
  || string.ends_with(host, ".local")
  || host == "0.0.0.0"
  || string.starts_with(host, "127.")
  || string.starts_with(host, "10.")
  || string.starts_with(host, "192.168.")
  || string.starts_with(host, "169.254.")
  || is_rfc1918_172(host)
  || host == "[::1]"
  || host == "[::]"
  || string.starts_with(host, "[fe80:")
  || string.starts_with(host, "[fc")
  || string.starts_with(host, "[fd")
}

fn is_rfc1918_172(host: String) -> Bool {
  case string.starts_with(host, "172.") {
    False -> False
    True ->
      case string.split(string.drop_start(host, 4), ".") {
        [second, ..] ->
          case int.parse(second) {
            Ok(n) -> n >= 16 && n <= 31
            Error(_) -> False
          }
        [] -> False
      }
  }
}

/// Strictly validate a Git commit SHA (7 to 40 hex characters).
pub fn validate_commit_sha(raw: String) -> Result(String, String) {
  let trimmed = string.trim(raw)
  let len = string.length(trimmed)
  let all_hex =
    list.all(string.to_utf_codepoints(trimmed), fn(cp) {
      let n = string.utf_codepoint_to_int(cp)
      { n >= 48 && n <= 57 }
      || { n >= 65 && n <= 70 }
      || { n >= 97 && n <= 102 }
    })
  case len >= 7 && len <= 40 && all_hex {
    True -> Ok(string.lowercase(trimmed))
    False -> Error("commit_sha must be 7-40 hexadecimal characters")
  }
}

/// Strictly validate a Git base branch name (no whitespace, `..`, or shell metacharacters).
pub fn validate_branch_name(raw: String) -> Result(String, String) {
  let trimmed = string.trim(raw)
  let len = string.length(trimmed)
  let safe_chars =
    list.all(string.to_utf_codepoints(trimmed), fn(cp) {
      let n = string.utf_codepoint_to_int(cp)
      { n >= 48 && n <= 57 }
      || { n >= 65 && n <= 90 }
      || { n >= 97 && n <= 122 }
      || n == 45
      || n == 46
      || n == 47
      || n == 95
    })
  case
    len > 0
    && len <= 120
    && safe_chars
    && !string.starts_with(trimmed, "-")
    && !string.starts_with(trimmed, "/")
    && !string.ends_with(trimmed, "/")
    && !string.contains(trimmed, "..")
  {
    True -> Ok(trimmed)
    False -> Error("base_branch must be a safe git branch name")
  }
}

fn is_safe_slug(s: String, max_len: Int) -> Bool {
  let len = string.length(s)
  len > 0
  && len <= max_len
  && list.all(string.to_utf_codepoints(s), fn(cp) {
    let n = string.utf_codepoint_to_int(cp)
    { n >= 48 && n <= 57 }
    || { n >= 65 && n <= 90 }
    || { n >= 97 && n <= 122 }
    || n == 45
    || n == 46
    || n == 95
  })
}

fn is_safe_hostname(s: String) -> Bool {
  let len = string.length(s)
  len > 0
  && len <= 128
  && !string.starts_with(s, "-")
  && !string.starts_with(s, ".")
  && !string.ends_with(s, ".")
  && list.all(string.to_utf_codepoints(s), fn(cp) {
    let n = string.utf_codepoint_to_int(cp)
    { n >= 48 && n <= 57 }
    || { n >= 65 && n <= 90 }
    || { n >= 97 && n <= 122 }
    || n == 45
    || n == 46
  })
}

pub fn stage_to_string(stage: LoopStage) -> String {
  case stage {
    Observing -> "observing"
    Suggesting -> "suggesting"
    Planning -> "planning"
    Building -> "building"
    AwaitingPrReview -> "awaiting_pr_review"
    Reflecting -> "reflecting"
    Converged -> "converged"
    Exhausted -> "exhausted"
    Paused -> "paused"
  }
}

pub fn stage_from_string(s: String) -> Result(LoopStage, String) {
  case string.lowercase(string.trim(s)) {
    "observing" -> Ok(Observing)
    "suggesting" -> Ok(Suggesting)
    "planning" -> Ok(Planning)
    "building" -> Ok(Building)
    "awaiting_pr_review" -> Ok(AwaitingPrReview)
    "reflecting" -> Ok(Reflecting)
    "converged" -> Ok(Converged)
    "exhausted" -> Ok(Exhausted)
    "paused" -> Ok(Paused)
    other -> Error("unknown stage: " <> other)
  }
}

pub fn template_to_string(t: LoopTemplate) -> String {
  case t {
    Latency -> "latency"
    Security -> "security"
    Accessibility -> "accessibility"
    Reliability -> "reliability"
    Custom -> "custom"
  }
}

pub fn template_from_string(s: String) -> Result(LoopTemplate, String) {
  case string.lowercase(string.trim(s)) {
    "latency" -> Ok(Latency)
    "security" -> Ok(Security)
    "accessibility" -> Ok(Accessibility)
    "reliability" -> Ok(Reliability)
    "custom" | "" -> Ok(Custom)
    other -> Error("unknown template: " <> other)
  }
}

/// Single source of truth for whether a loop should run on its autonomous cadence timer.
pub fn is_autonomous_active(loop: Loop) -> Bool {
  case loop.cadence_ms > 0, loop.stage {
    True, Paused | True, Converged | True, Exhausted -> False
    True, _ -> True
    False, _ -> False
  }
}

/// Core state transition enforcing the hard safety invariants:
///   1. Building NEVER transitions directly to Reflecting or Converged (no auto-merge).
///   2. AwaitingPrReview enters Reflecting ONLY on explicit HumanMergedPr.
///   3. Pause preserves `paused_from` and Resume restores the exact prior stage
///      (replaying any `pending_merge_sha` received while paused in AwaitingPrReview).
///   4. Cycle count never exceeds max_cycles.
pub fn transition(
  loop: Loop,
  event: LoopEvent,
  now_ms: Int,
) -> Result(Loop, String) {
  case loop.stage, event {
    _, PauseRequested ->
      case loop.stage {
        Paused -> Error("loop is already paused")
        Converged -> Error("cannot pause a converged loop")
        Exhausted -> Error("cannot pause an exhausted loop")
        prior ->
          Ok(
            Loop(
              ..loop,
              stage: Paused,
              paused_from: Some(prior),
              updated_at_ms: now_ms,
            ),
          )
      }
    Paused, ResumeRequested -> {
      let restored = option.unwrap(loop.paused_from, Observing)
      case restored, loop.pending_merge_sha {
        AwaitingPrReview, Some(sha) ->
          case string.trim(sha) {
            "" ->
              Ok(
                Loop(
                  ..loop,
                  stage: AwaitingPrReview,
                  paused_from: None,
                  pending_merge_sha: None,
                  updated_at_ms: now_ms,
                ),
              )
            trimmed ->
              Ok(
                Loop(
                  ..loop,
                  stage: Reflecting,
                  paused_from: None,
                  pending_merge_sha: Some(trimmed),
                  post_merge_metric: None,
                  updated_at_ms: now_ms,
                ),
              )
          }
        _, _ ->
          Ok(
            Loop(
              ..loop,
              stage: restored,
              paused_from: None,
              updated_at_ms: now_ms,
            ),
          )
      }
    }
    Paused, HumanMergedPr(commit_sha) ->
      case loop.paused_from, string.trim(commit_sha) {
        Some(AwaitingPrReview), trimmed if trimmed != "" ->
          Ok(
            Loop(
              ..loop,
              pending_merge_sha: Some(trimmed),
              updated_at_ms: now_ms,
            ),
          )
        Some(AwaitingPrReview), _ -> Error("commit_sha must not be empty")
        _, _ ->
          Error(
            "cannot record PR merge while paused outside awaiting_pr_review",
          )
      }
    Observing, SignalsReady ->
      Ok(Loop(..loop, stage: Suggesting, updated_at_ms: now_ms))
    Suggesting, SuggestionSelected ->
      Ok(Loop(..loop, stage: Planning, updated_at_ms: now_ms))
    Planning, SolutionApproved ->
      case loop.active_pr_url {
        Some(_) -> Error("loop already has an active pull request")
        None -> Ok(Loop(..loop, stage: Building, updated_at_ms: now_ms))
      }
    Building, PrOpened(pr_url) ->
      case string.trim(pr_url) {
        "" -> Error("pr_url must not be empty")
        url ->
          Ok(
            Loop(
              ..loop,
              stage: AwaitingPrReview,
              active_pr_url: Some(url),
              updated_at_ms: now_ms,
            ),
          )
      }
    Building, BuildFailed(_) ->
      Ok(
        Loop(
          ..loop,
          stage: Observing,
          active_pr_url: None,
          active_pr_number: None,
          updated_at_ms: now_ms,
        ),
      )
    AwaitingPrReview, HumanMergedPr(commit_sha) ->
      case string.trim(commit_sha) {
        "" -> Error("commit_sha must not be empty")
        trimmed ->
          Ok(
            Loop(
              ..loop,
              stage: Reflecting,
              pending_merge_sha: Some(trimmed),
              post_merge_metric: None,
              updated_at_ms: now_ms,
            ),
          )
      }
    AwaitingPrReview, PrClosedWithoutMerge ->
      Ok(
        Loop(
          ..loop,
          stage: Observing,
          active_pr_url: None,
          active_pr_number: None,
          pending_merge_sha: None,
          updated_at_ms: now_ms,
        ),
      )
    Reflecting, GoalConverged ->
      Ok(
        Loop(
          ..loop,
          stage: Converged,
          active_pr_url: None,
          active_pr_number: None,
          pending_merge_sha: None,
          post_merge_metric: None,
          updated_at_ms: now_ms,
        ),
      )
    Reflecting, MaxCyclesReached ->
      Ok(
        Loop(
          ..loop,
          stage: Exhausted,
          paused_from: None,
          active_pr_url: None,
          active_pr_number: None,
          pending_merge_sha: None,
          post_merge_metric: None,
          updated_at_ms: now_ms,
        ),
      )
    Reflecting, ContinueNextCycle ->
      case loop.cycle >= loop.max_cycles {
        True ->
          Error(
            "max_cycles limit reached ("
            <> int.to_string(loop.max_cycles)
            <> ")",
          )
        False ->
          Ok(
            Loop(
              ..loop,
              stage: Observing,
              cycle: loop.cycle + 1,
              active_pr_url: None,
              active_pr_number: None,
              pending_merge_sha: None,
              post_merge_metric: None,
              updated_at_ms: now_ms,
            ),
          )
      }
    stage, _ ->
      Error("invalid transition from stage " <> stage_to_string(stage))
  }
}

// --- JSON codecs -------------------------------------------------------------

pub fn sandbox_to_json(s: SandboxConfig) -> Json {
  json.object([
    #("driver", json.string(s.driver)),
    #("l4es_target", json.nullable(s.l4es_target, json.string)),
    #("l4es_size", json.nullable(s.l4es_size, json.string)),
    #("coding_agent", json.string(s.coding_agent)),
  ])
}

pub fn sandbox_decoder() -> Decoder(SandboxConfig) {
  use driver <- decode.field("driver", decode.string)
  use l4es_target <- decode.field("l4es_target", decode.optional(decode.string))
  use l4es_size <- decode.field("l4es_size", decode.optional(decode.string))
  use coding_agent <- decode.field("coding_agent", decode.string)
  decode.success(SandboxConfig(driver:, l4es_target:, l4es_size:, coding_agent:))
}

pub fn loop_to_json(l: Loop) -> Json {
  json.object([
    #("id", json.string(l.id)),
    #("name", json.string(l.name)),
    #("repo", json.string(l.repo)),
    #("base_branch", json.string(l.base_branch)),
    #("template", json.string(template_to_string(l.template))),
    #("stage", json.string(stage_to_string(l.stage))),
    #(
      "paused_from",
      json.nullable(l.paused_from, fn(s) { json.string(stage_to_string(s)) }),
    ),
    #("metric_name", json.string(l.metric_name)),
    #("target_value", json.int(l.target_value)),
    #("baseline_value", json.int(l.baseline_value)),
    #("current_value", json.int(l.current_value)),
    #("cycle", json.int(l.cycle)),
    #("max_cycles", json.int(l.max_cycles)),
    #("active_pr_url", json.nullable(l.active_pr_url, json.string)),
    #("active_pr_number", json.nullable(l.active_pr_number, json.int)),
    #("pending_merge_sha", json.nullable(l.pending_merge_sha, json.string)),
    #("post_merge_metric", json.nullable(l.post_merge_metric, json.int)),
    #("cadence_ms", json.int(l.cadence_ms)),
    #("probe_url", json.nullable(l.probe_url, json.string)),
    #("sandbox", sandbox_to_json(l.sandbox)),
    #("created_at_ms", json.int(l.created_at_ms)),
    #("updated_at_ms", json.int(l.updated_at_ms)),
  ])
}

pub fn loop_decoder() -> Decoder(Loop) {
  use id <- decode.field("id", decode.string)
  use name <- decode.field("name", decode.string)
  use repo <- decode.field("repo", decode.string)
  use base_branch <- decode.optional_field("base_branch", "main", decode.string)
  use template_raw <- decode.field("template", decode.string)
  use stage_raw <- decode.field("stage", decode.string)
  use paused_from_raw <- decode.optional_field(
    "paused_from",
    None,
    decode.optional(decode.string),
  )
  use metric_name <- decode.field("metric_name", decode.string)
  use target_value <- decode.field("target_value", decode.int)
  use baseline_value <- decode.field("baseline_value", decode.int)
  use current_value <- decode.field("current_value", decode.int)
  use cycle <- decode.field("cycle", decode.int)
  use max_cycles <- decode.field("max_cycles", decode.int)
  use active_pr_url <- decode.field(
    "active_pr_url",
    decode.optional(decode.string),
  )
  use active_pr_number <- decode.optional_field(
    "active_pr_number",
    None,
    decode.optional(decode.int),
  )
  use pending_merge_sha <- decode.optional_field(
    "pending_merge_sha",
    None,
    decode.optional(decode.string),
  )
  use post_merge_metric <- decode.optional_field(
    "post_merge_metric",
    None,
    decode.optional(decode.int),
  )
  use cadence_ms <- decode.optional_field("cadence_ms", 0, decode.int)
  use probe_url <- decode.optional_field(
    "probe_url",
    None,
    decode.optional(decode.string),
  )
  use sandbox <- decode.field("sandbox", sandbox_decoder())
  use created_at_ms <- decode.field("created_at_ms", decode.int)
  use updated_at_ms <- decode.field("updated_at_ms", decode.int)
  let paused_from_res = case paused_from_raw {
    None -> Ok(None)
    Some(s) ->
      case stage_from_string(s) {
        Ok(st) -> Ok(Some(st))
        Error(e) -> Error(e)
      }
  }
  case
    template_from_string(template_raw),
    stage_from_string(stage_raw),
    paused_from_res
  {
    Ok(template), Ok(stage), Ok(paused_from) ->
      decode.success(Loop(
        id:,
        name:,
        repo:,
        base_branch:,
        template:,
        stage:,
        paused_from:,
        metric_name:,
        target_value:,
        baseline_value:,
        current_value:,
        cycle:,
        max_cycles:,
        active_pr_url:,
        active_pr_number:,
        pending_merge_sha:,
        post_merge_metric:,
        cadence_ms:,
        probe_url:,
        sandbox:,
        created_at_ms:,
        updated_at_ms:,
      ))
    Error(e), _, _ -> decode.failure(placeholder_loop(), e)
    _, Error(e), _ -> decode.failure(placeholder_loop(), e)
    _, _, Error(e) -> decode.failure(placeholder_loop(), e)
  }
}

fn placeholder_loop() -> Loop {
  Loop(
    id: "",
    name: "",
    repo: "",
    base_branch: "main",
    template: Custom,
    stage: Observing,
    paused_from: None,
    metric_name: "",
    target_value: 0,
    baseline_value: 0,
    current_value: 0,
    cycle: 1,
    max_cycles: 10,
    active_pr_url: None,
    active_pr_number: None,
    pending_merge_sha: None,
    post_merge_metric: None,
    cadence_ms: 0,
    probe_url: None,
    sandbox: default_sandbox(),
    created_at_ms: 0,
    updated_at_ms: 0,
  )
}

pub fn signal_to_json(s: Signal) -> Json {
  json.object([
    #("id", json.string(s.id)),
    #("loop_id", json.string(s.loop_id)),
    #("source", json.string(s.source)),
    #("summary", json.string(s.summary)),
    #("metric_value", json.nullable(s.metric_value, json.int)),
    #("severity", json.string(s.severity)),
    #("created_at_ms", json.int(s.created_at_ms)),
  ])
}

pub fn signal_decoder() -> Decoder(Signal) {
  use id <- decode.field("id", decode.string)
  use loop_id <- decode.field("loop_id", decode.string)
  use source <- decode.field("source", decode.string)
  use summary <- decode.field("summary", decode.string)
  use metric_value <- decode.field("metric_value", decode.optional(decode.int))
  use severity <- decode.field("severity", decode.string)
  use created_at_ms <- decode.field("created_at_ms", decode.int)
  decode.success(Signal(
    id:,
    loop_id:,
    source:,
    summary:,
    metric_value:,
    severity:,
    created_at_ms:,
  ))
}

pub fn suggestion_to_json(s: Suggestion) -> Json {
  json.object([
    #("id", json.string(s.id)),
    #("loop_id", json.string(s.loop_id)),
    #("cycle", json.int(s.cycle)),
    #("title", json.string(s.title)),
    #("rationale", json.string(s.rationale)),
    #("expected_impact", json.string(s.expected_impact)),
    #("confidence_pct", json.int(s.confidence_pct)),
    #("signal_ids", json.array(s.signal_ids, json.string)),
    #("status", json.string(s.status)),
    #("created_at_ms", json.int(s.created_at_ms)),
  ])
}

pub fn suggestion_decoder() -> Decoder(Suggestion) {
  use id <- decode.field("id", decode.string)
  use loop_id <- decode.field("loop_id", decode.string)
  use cycle <- decode.field("cycle", decode.int)
  use title <- decode.field("title", decode.string)
  use rationale <- decode.field("rationale", decode.string)
  use expected_impact <- decode.field("expected_impact", decode.string)
  use confidence_pct <- decode.field("confidence_pct", decode.int)
  use signal_ids <- decode.field("signal_ids", decode.list(decode.string))
  use status <- decode.field("status", decode.string)
  use created_at_ms <- decode.field("created_at_ms", decode.int)
  decode.success(Suggestion(
    id:,
    loop_id:,
    cycle:,
    title:,
    rationale:,
    expected_impact:,
    confidence_pct:,
    signal_ids:,
    status:,
    created_at_ms:,
  ))
}

pub fn solution_to_json(s: Solution) -> Json {
  json.object([
    #("id", json.string(s.id)),
    #("loop_id", json.string(s.loop_id)),
    #("suggestion_id", json.string(s.suggestion_id)),
    #("cycle", json.int(s.cycle)),
    #("title", json.string(s.title)),
    #("summary", json.string(s.summary)),
    #("tradeoffs", json.string(s.tradeoffs)),
    #("files_scope", json.array(s.files_scope, json.string)),
    #("verification_plan", json.string(s.verification_plan)),
    #("status", json.string(s.status)),
    #("created_at_ms", json.int(s.created_at_ms)),
  ])
}

pub fn solution_decoder() -> Decoder(Solution) {
  use id <- decode.field("id", decode.string)
  use loop_id <- decode.field("loop_id", decode.string)
  use suggestion_id <- decode.field("suggestion_id", decode.string)
  use cycle <- decode.field("cycle", decode.int)
  use title <- decode.field("title", decode.string)
  use summary <- decode.field("summary", decode.string)
  use tradeoffs <- decode.field("tradeoffs", decode.string)
  use files_scope <- decode.field("files_scope", decode.list(decode.string))
  use verification_plan <- decode.field("verification_plan", decode.string)
  use status <- decode.field("status", decode.string)
  use created_at_ms <- decode.field("created_at_ms", decode.int)
  decode.success(Solution(
    id:,
    loop_id:,
    suggestion_id:,
    cycle:,
    title:,
    summary:,
    tradeoffs:,
    files_scope:,
    verification_plan:,
    status:,
    created_at_ms:,
  ))
}

pub fn build_run_to_json(r: BuildRun) -> Json {
  json.object([
    #("id", json.string(r.id)),
    #("loop_id", json.string(r.loop_id)),
    #("solution_id", json.string(r.solution_id)),
    #("cycle", json.int(r.cycle)),
    #("sandbox_driver", json.string(r.sandbox_driver)),
    #("sandbox_name", json.string(r.sandbox_name)),
    #("branch", json.string(r.branch)),
    #("pr_url", json.nullable(r.pr_url, json.string)),
    #("pr_number", json.nullable(r.pr_number, json.int)),
    #("metric_before", json.int(r.metric_before)),
    #("test_summary", json.string(r.test_summary)),
    #("status", json.string(r.status)),
    #("started_at_ms", json.int(r.started_at_ms)),
    #("finished_at_ms", json.nullable(r.finished_at_ms, json.int)),
    #("log_excerpt", json.string(r.log_excerpt)),
  ])
}

pub fn build_run_decoder() -> Decoder(BuildRun) {
  use id <- decode.field("id", decode.string)
  use loop_id <- decode.field("loop_id", decode.string)
  use solution_id <- decode.field("solution_id", decode.string)
  use cycle <- decode.field("cycle", decode.int)
  use sandbox_driver <- decode.field("sandbox_driver", decode.string)
  use sandbox_name <- decode.field("sandbox_name", decode.string)
  use branch <- decode.field("branch", decode.string)
  use pr_url <- decode.field("pr_url", decode.optional(decode.string))
  use pr_number <- decode.field("pr_number", decode.optional(decode.int))
  use metric_before <- decode.optional_field("metric_before", 0, decode.int)
  use test_summary <- decode.field("test_summary", decode.string)
  use status <- decode.field("status", decode.string)
  use started_at_ms <- decode.field("started_at_ms", decode.int)
  use finished_at_ms <- decode.field(
    "finished_at_ms",
    decode.optional(decode.int),
  )
  use log_excerpt <- decode.field("log_excerpt", decode.string)
  decode.success(BuildRun(
    id:,
    loop_id:,
    solution_id:,
    cycle:,
    sandbox_driver:,
    sandbox_name:,
    branch:,
    pr_url:,
    pr_number:,
    metric_before:,
    test_summary:,
    status:,
    started_at_ms:,
    finished_at_ms:,
    log_excerpt:,
  ))
}

pub fn reflection_to_json(r: Reflection) -> Json {
  json.object([
    #("id", json.string(r.id)),
    #("loop_id", json.string(r.loop_id)),
    #("build_run_id", json.string(r.build_run_id)),
    #("cycle", json.int(r.cycle)),
    #("merge_commit_sha", json.string(r.merge_commit_sha)),
    #("metric_before", json.int(r.metric_before)),
    #("metric_after", json.int(r.metric_after)),
    #("target_value", json.int(r.target_value)),
    #("verdict", json.string(verdict_to_string(r.verdict))),
    #("learning", json.string(r.learning)),
    #("next_action", json.string(r.next_action)),
    #("created_at_ms", json.int(r.created_at_ms)),
  ])
}

pub fn reflection_decoder() -> Decoder(Reflection) {
  use id <- decode.field("id", decode.string)
  use loop_id <- decode.field("loop_id", decode.string)
  use build_run_id <- decode.field("build_run_id", decode.string)
  use cycle <- decode.field("cycle", decode.int)
  use merge_commit_sha <- decode.field("merge_commit_sha", decode.string)
  use metric_before <- decode.field("metric_before", decode.int)
  use metric_after <- decode.field("metric_after", decode.int)
  use target_value <- decode.field("target_value", decode.int)
  use verdict_raw <- decode.field("verdict", decode.string)
  use learning <- decode.field("learning", decode.string)
  use next_action <- decode.field("next_action", decode.string)
  use created_at_ms <- decode.field("created_at_ms", decode.int)
  case verdict_from_string(verdict_raw) {
    Ok(verdict) ->
      decode.success(Reflection(
        id:,
        loop_id:,
        build_run_id:,
        cycle:,
        merge_commit_sha:,
        metric_before:,
        metric_after:,
        target_value:,
        verdict:,
        learning:,
        next_action:,
        created_at_ms:,
      ))
    Error(e) ->
      decode.failure(
        Reflection(
          id: "",
          loop_id: "",
          build_run_id: "",
          cycle: 1,
          merge_commit_sha: "",
          metric_before: 0,
          metric_after: 0,
          target_value: 0,
          verdict: Neutral,
          learning: "",
          next_action: "",
          created_at_ms: 0,
        ),
        e,
      )
  }
}

pub fn template_info_to_json(t: TemplateInfo) -> Json {
  json.object([
    #("id", json.string(t.id)),
    #("title", json.string(t.title)),
    #("description", json.string(t.description)),
    #("default_metric", json.string(t.default_metric)),
    #("goal_direction", json.string(t.goal_direction)),
  ])
}
