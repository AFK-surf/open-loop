//// Core domain model, L4ES sandbox configuration, input validation, and state-machine invariants.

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

/// Core state transition enforcing the hard safety invariants:
///   1. Building NEVER transitions directly to Reflecting or Converged (no auto-merge).
///   2. AwaitingPrReview enters Reflecting ONLY on explicit HumanMergedPr.
///   3. Pause preserves `paused_from` and Resume restores the exact prior stage (no orphaned PRs or duplicate builds).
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
      Ok(
        Loop(..loop, stage: restored, paused_from: None, updated_at_ms: now_ms),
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
          updated_at_ms: now_ms,
        ),
      )
    AwaitingPrReview, HumanMergedPr(commit_sha) ->
      case string.trim(commit_sha) {
        "" -> Error("commit_sha must not be empty")
        _ -> Ok(Loop(..loop, stage: Reflecting, updated_at_ms: now_ms))
      }
    AwaitingPrReview, PrClosedWithoutMerge ->
      Ok(
        Loop(
          ..loop,
          stage: Observing,
          active_pr_url: None,
          updated_at_ms: now_ms,
        ),
      )
    Reflecting, GoalConverged ->
      Ok(
        Loop(
          ..loop,
          stage: Converged,
          active_pr_url: None,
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
              updated_at_ms: now_ms,
            ),
          )
      }
    stage, _ ->
      Error("invalid transition from stage " <> stage_to_string(stage))
  }
}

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
    #("sandbox", sandbox_to_json(l.sandbox)),
    #("created_at_ms", json.int(l.created_at_ms)),
    #("updated_at_ms", json.int(l.updated_at_ms)),
  ])
}

pub fn loop_decoder() -> Decoder(Loop) {
  use id <- decode.field("id", decode.string)
  use name <- decode.field("name", decode.string)
  use repo <- decode.field("repo", decode.string)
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

pub fn template_info_to_json(t: TemplateInfo) -> Json {
  json.object([
    #("id", json.string(t.id)),
    #("title", json.string(t.title)),
    #("description", json.string(t.description)),
    #("default_metric", json.string(t.default_metric)),
    #("goal_direction", json.string(t.goal_direction)),
  ])
}
