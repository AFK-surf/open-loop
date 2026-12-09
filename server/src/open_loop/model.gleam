//// Core domain model, 4-stage artifacts, Monoid chat config, input validation, and state-machine invariants.

import gleam/dict.{type Dict}
import gleam/dynamic/decode.{type Decoder}
import gleam/int
import gleam/json.{type Json}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import gleam/uri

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
  PrMerged(commit_sha: String)
  PrClosedWithoutMerge
  GoalConverged
  ContinueNextCycle
  MaxCyclesReached
  PauseRequested
  ResumeRequested
}

pub type MergePolicy {
  AutoMerge
  ManualReview
}

pub type MergeMethod {
  Squash
  Rebase
  Merge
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

pub type MetricRole {
  Goal
  Guardrail
}

pub type MetricDirection {
  LowerIsBetter
  HigherIsBetter
}

pub type LoopMetric {
  LoopMetric(
    name: String,
    unit: String,
    baseline_value: Int,
    target_value: Int,
    current_value: Int,
    direction: MetricDirection,
    role: MetricRole,
  )
}

pub const current_schema_version = 2

pub type LoopWait {
  LoopWait(code: String, since_ms: Int, detail: String)
}

pub type MonoidChatConfig {
  MonoidChatConfig(
    station: Option(String),
    runtime: Option(String),
    model: Option(String),
    preset: Option(String),
  )
}

pub type Loop {
  Loop(
    schema_version: Int,
    id: String,
    workspace_id: String,
    name: String,
    instructions: String,
    repo: String,
    base_branch: String,
    template: LoopTemplate,
    stage: LoopStage,
    paused_from: Option(LoopStage),
    metric_name: String,
    metric_unit: String,
    target_value: Int,
    baseline_value: Int,
    current_value: Int,
    metrics: List(LoopMetric),
    cycle: Int,
    max_cycles: Int,
    active_pr_url: Option(String),
    active_pr_number: Option(Int),
    pending_merge_sha: Option(String),
    post_merge_metric: Option(Int),
    post_merge_metrics: Dict(String, Int),
    cadence_ms: Int,
    merge_policy: MergePolicy,
    merge_method: MergeMethod,
    monoid: MonoidChatConfig,
    monoid_chat: Option(String),
    monoid_chat_url: Option(String),
    wait: Option(LoopWait),
    last_prompt_at_ms: Option(Int),
    prompt_retry_count: Int,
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
    metrics: Dict(String, Int),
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
    monoid_chat: Option(String),
    branch: String,
    head_sha: Option(String),
    merge_commit_sha: Option(String),
    pr_url: Option(String),
    pr_number: Option(Int),
    metric_before: Int,
    metrics_before: Dict(String, Int),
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
    metrics_before: Dict(String, Int),
    metrics_after: Dict(String, Int),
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

pub fn default_monoid_config() -> MonoidChatConfig {
  MonoidChatConfig(station: None, runtime: None, model: None, preset: None)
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

pub fn metric_role_to_string(r: MetricRole) -> String {
  case r {
    Goal -> "goal"
    Guardrail -> "guardrail"
  }
}

pub fn metric_role_from_string(s: String) -> Result(MetricRole, String) {
  case string.lowercase(string.trim(s)) {
    "goal" | "" -> Ok(Goal)
    "guardrail" -> Ok(Guardrail)
    other -> Error("metric role must be 'goal' or 'guardrail', got: " <> other)
  }
}

pub fn metric_direction_to_string(d: MetricDirection) -> String {
  case d {
    LowerIsBetter -> "lower"
    HigherIsBetter -> "higher"
  }
}

pub fn metric_direction_from_string(
  s: String,
) -> Result(MetricDirection, String) {
  case string.lowercase(string.trim(s)) {
    "lower" | "lower_is_better" -> Ok(LowerIsBetter)
    "higher" | "higher_is_better" -> Ok(HigherIsBetter)
    other ->
      Error("metric direction must be 'lower' or 'higher', got: " <> other)
  }
}

/// Infer direction from baseline vs target (tie-breaking on template when equal).
pub fn infer_direction(
  baseline: Int,
  target: Int,
  template: LoopTemplate,
) -> MetricDirection {
  case baseline > target, baseline < target {
    True, _ -> LowerIsBetter
    False, True -> HigherIsBetter
    False, False ->
      case template {
        Custom -> HigherIsBetter
        _ -> LowerIsBetter
      }
  }
}

pub const max_metric_dimensions = 256

pub const max_metric_name_length = 256

pub const max_metric_unit_length = 64

/// Validate the dimension count, names, units, and presence of a goal.
pub fn validate_metrics(
  metrics: List(LoopMetric),
) -> Result(List(LoopMetric), String) {
  let count = list.length(metrics)
  case count < 1 || count > max_metric_dimensions {
    True ->
      Error(
        "metrics must contain between 1 and "
        <> int.to_string(max_metric_dimensions)
        <> " dimensions",
      )
    False -> validate_metrics_loop(metrics, [], False, [])
  }
}

fn validate_metrics_loop(
  rest: List(LoopMetric),
  seen_names: List(String),
  has_goal: Bool,
  acc: List(LoopMetric),
) -> Result(List(LoopMetric), String) {
  case rest {
    [] ->
      case has_goal {
        True -> Ok(list.reverse(acc))
        False -> Error("metrics must include at least one 'goal' dimension")
      }
    [m, ..tail] -> {
      let clean_name = string.trim(m.name)
      let clean_unit = string.trim(m.unit)
      let name_length = list.length(string.to_utf_codepoints(clean_name))
      let unit_length = list.length(string.to_utf_codepoints(clean_unit))
      case name_length, unit_length {
        0, _ -> Error("metric name must not be empty")
        n, _ if n > max_metric_name_length ->
          Error(
            "metric name exceeds max length ("
            <> int.to_string(max_metric_name_length)
            <> ")",
          )
        _, n if n > max_metric_unit_length ->
          Error(
            "metric unit exceeds max length ("
            <> int.to_string(max_metric_unit_length)
            <> "): "
            <> clean_name,
          )
        _, _ ->
          case list.contains(seen_names, clean_name) {
            True -> Error("duplicate metric name: " <> clean_name)
            False -> {
              let next_goal = has_goal || m.role == Goal
              let normalized =
                LoopMetric(..m, name: clean_name, unit: clean_unit)
              validate_metrics_loop(
                tail,
                [clean_name, ..seen_names],
                next_goal,
                [normalized, ..acc],
              )
            }
          }
      }
    }
  }
}

/// Primary metric for backward-compatible top-level summary fields: first Goal, else first metric.
pub fn primary_metric(loop: Loop) -> LoopMetric {
  case list.find(loop.metrics, fn(m) { m.role == Goal }) {
    Ok(m) -> m
    Error(_) ->
      case loop.metrics {
        [first, ..] -> first
        [] ->
          LoopMetric(
            name: loop.metric_name,
            unit: loop.metric_unit,
            baseline_value: loop.baseline_value,
            target_value: loop.target_value,
            current_value: loop.current_value,
            direction: infer_direction(
              loop.baseline_value,
              loop.target_value,
              loop.template,
            ),
            role: Goal,
          )
      }
  }
}

/// Synchronize legacy top-level primary metric fields from `loop.metrics` and `loop.post_merge_metrics`.
pub fn sync_primary_fields(loop: Loop) -> Loop {
  let primary = primary_metric(loop)
  let pm =
    dict.get(loop.post_merge_metrics, primary.name)
    |> option.from_result
    |> option.or(loop.post_merge_metric)
  Loop(
    ..loop,
    metric_name: primary.name,
    metric_unit: primary.unit,
    baseline_value: primary.baseline_value,
    target_value: primary.target_value,
    current_value: primary.current_value,
    post_merge_metric: pm,
  )
}

/// Apply observed dimension values onto `metrics`.
pub fn apply_metric_updates(
  metrics: List(LoopMetric),
  updates: Dict(String, Int),
) -> List(LoopMetric) {
  list.map(metrics, fn(m) {
    case dict.get(updates, m.name) {
      Ok(v) -> LoopMetric(..m, current_value: v)
      Error(_) -> m
    }
  })
}

/// Snapshot current value for every dimension in `metrics`.
pub fn metrics_snapshot(metrics: List(LoopMetric)) -> Dict(String, Int) {
  list.fold(metrics, dict.new(), fn(acc, m) {
    dict.insert(acc, m.name, m.current_value)
  })
}

/// Filter an incoming map to only keys defined in `metrics`.
pub fn filter_defined_metrics(
  metrics: List(LoopMetric),
  values: Dict(String, Int),
) -> Dict(String, Int) {
  list.fold(metrics, dict.new(), fn(acc, m) {
    case dict.get(values, m.name) {
      Ok(v) -> dict.insert(acc, m.name, v)
      Error(_) -> acc
    }
  })
}

/// Check whether `value` satisfies metric `m`'s threshold according to `m.direction`.
pub fn metric_satisfied(m: LoopMetric, value: Int) -> Bool {
  case m.direction {
    LowerIsBetter -> value <= m.target_value
    HigherIsBetter -> value >= m.target_value
  }
}

/// A multi-metric loop has converged iff there is at least one Goal, EVERY Goal meets its
/// target, AND ZERO Guardrails are breached.
pub fn all_goals_converged(metrics: List(LoopMetric)) -> Bool {
  let has_goal = list.any(metrics, fn(m) { m.role == Goal })
  has_goal && list.all(metrics, fn(m) { metric_satisfied(m, m.current_value) })
}

/// Directional single-metric delta verdict (before -> after).
pub fn evaluate_metric_delta(
  before: Int,
  after: Int,
  direction: MetricDirection,
) -> MetricVerdict {
  case direction {
    LowerIsBetter ->
      case after < before, after > before {
        True, _ -> Improved
        False, True -> Regressed
        False, False -> Neutral
      }
    HigherIsBetter ->
      case after > before, after < before {
        True, _ -> Improved
        False, True -> Regressed
        False, False -> Neutral
      }
  }
}

/// Multi-dimensional reflection verdict:
/// 1. Any Guardrail breached after -> `Regressed`
/// 2. Any Goal regressed AND unsatisfied after -> `Regressed`
/// 3. Any Goal improved OR any previously breached Guardrail recovered -> `Improved`
/// 4. Otherwise -> `Neutral`
pub fn evaluate_multi_verdict(
  metrics: List(LoopMetric),
  before: Dict(String, Int),
  after: Dict(String, Int),
) -> MetricVerdict {
  let guardrail_breached =
    list.any(metrics, fn(m) {
      case m.role {
        Guardrail -> {
          let a = case dict.get(after, m.name) {
            Ok(v) -> v
            Error(_) -> m.current_value
          }
          !metric_satisfied(m, a)
        }
        Goal -> False
      }
    })
  case guardrail_breached {
    True -> Regressed
    False -> {
      let goal_regressed =
        list.any(metrics, fn(m) {
          case m.role {
            Goal -> {
              let b = case dict.get(before, m.name) {
                Ok(v) -> v
                Error(_) -> m.baseline_value
              }
              let a = case dict.get(after, m.name) {
                Ok(v) -> v
                Error(_) -> m.current_value
              }
              evaluate_metric_delta(b, a, m.direction) == Regressed
              && !metric_satisfied(m, a)
            }
            Guardrail -> False
          }
        })
      case goal_regressed {
        True -> Regressed
        False -> {
          let any_improved =
            list.any(metrics, fn(m) {
              let b = case dict.get(before, m.name) {
                Ok(v) -> v
                Error(_) -> m.baseline_value
              }
              let a = case dict.get(after, m.name) {
                Ok(v) -> v
                Error(_) -> m.current_value
              }
              case m.role {
                Goal -> evaluate_metric_delta(b, a, m.direction) == Improved
                Guardrail -> !metric_satisfied(m, b) && metric_satisfied(m, a)
              }
            })
          case any_improved {
            True -> Improved
            False -> Neutral
          }
        }
      }
    }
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

/// Parse and bind a reported PR URL (and optional PR number) to `repo` using `gleam/uri`:
/// - `dry-run://<repo>/...` -> explicit dry-run PR (`dry_run = True`, origin = `"dry-run"`).
/// - `https://<host>[:port]/<owner>/<name>/pull/<num>` -> rejects userinfo, verifies `<owner>/<name>`
///   matches `repo`, extracts `<num>` and normalized origin (`scheme://host[:port]`), rejects mismatched
///   explicit `pr_number`, and returns a canonical display URL built from the validated origin, `repo`, and `<num>`.
pub fn parse_pr_ref(
  repo: String,
  raw_url: String,
  pr_number_opt: Option(Int),
) -> Result(#(String, Option(Int), Bool, String), String) {
  let trimmed = string.trim(raw_url)
  case string.starts_with(trimmed, "dry-run://") {
    True -> {
      let rest = string.drop_start(trimmed, 10)
      case
        string.starts_with(
          string.lowercase(rest),
          string.lowercase(repo) <> "/",
        )
      {
        True -> Ok(#(trimmed, pr_number_opt, True, "dry-run"))
        False -> Error("dry-run PR URL must belong to repo " <> repo)
      }
    }
    False ->
      case uri.parse(trimmed) {
        Error(_) -> Error("pr_url is not a valid URI")
        Ok(u) ->
          case u.scheme, u.userinfo, u.host {
            _, Some(_), _ -> Error("pr_url must not contain userinfo")
            Some(scheme), None, Some(host)
              if { scheme == "https" || scheme == "http" } && host != ""
            -> {
              let scheme_lc = string.lowercase(scheme)
              let host_lc = string.lowercase(host)
              let port_suffix = case u.port {
                Some(p)
                  if !{
                    { scheme_lc == "https" && p == 443 }
                    || { scheme_lc == "http" && p == 80 }
                  }
                -> ":" <> int.to_string(p)
                _ -> ""
              }
              let origin = scheme_lc <> "://" <> host_lc <> port_suffix
              let parts =
                string.split(u.path, "/")
                |> list.filter(fn(s) { s != "" })
              case parts {
                [owner, name, "pull", num_str] -> {
                  let url_repo = owner <> "/" <> name
                  case string.lowercase(url_repo) == string.lowercase(repo) {
                    False ->
                      Error(
                        "pr_url repository ("
                        <> url_repo
                        <> ") does not match loop repo ("
                        <> repo
                        <> ")",
                      )
                    True ->
                      case int.parse(num_str) {
                        Ok(parsed_num) if parsed_num > 0 ->
                          case pr_number_opt {
                            Some(explicit) if explicit != parsed_num ->
                              Error(
                                "pr_number ("
                                <> int.to_string(explicit)
                                <> ") does not match pr_url (#"
                                <> int.to_string(parsed_num)
                                <> ")",
                              )
                            _ -> {
                              let canonical_url =
                                origin
                                <> "/"
                                <> repo
                                <> "/pull/"
                                <> int.to_string(parsed_num)
                              Ok(#(
                                canonical_url,
                                Some(parsed_num),
                                False,
                                origin,
                              ))
                            }
                          }
                        _ ->
                          Error(
                            "pr_url must end with a positive pull request number",
                          )
                      }
                  }
                }
                _ ->
                  Error(
                    "pr_url must match https://<host>/<owner>/<repo>/pull/<number>",
                  )
              }
            }
            _, _, _ ->
              Error("pr_url must start with https://, http://, or dry-run://")
          }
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

pub fn merge_policy_to_string(p: MergePolicy) -> String {
  case p {
    AutoMerge -> "auto"
    ManualReview -> "manual"
  }
}

pub fn merge_policy_from_string(s: String) -> Result(MergePolicy, String) {
  case string.lowercase(string.trim(s)) {
    "auto" | "" -> Ok(AutoMerge)
    "manual" -> Ok(ManualReview)
    other -> Error("merge_policy must be 'auto' or 'manual', got: " <> other)
  }
}

pub fn merge_method_to_string(method: MergeMethod) -> String {
  case method {
    Squash -> "squash"
    Rebase -> "rebase"
    Merge -> "merge"
  }
}

pub fn merge_method_from_string(raw: String) -> Result(MergeMethod, String) {
  case string.trim(raw) {
    "" | "squash" -> Ok(Squash)
    "rebase" -> Ok(Rebase)
    "merge" -> Ok(Merge)
    _ -> Error("merge_method must be 'squash', 'rebase', or 'merge'")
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

pub fn template_from_string(s: String) -> LoopTemplate {
  case string.lowercase(string.trim(s)) {
    "latency" -> Latency
    "security" -> Security
    "accessibility" -> Accessibility
    "reliability" -> Reliability
    _ -> Custom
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

/// Core state transition enforcing loop lifecycle invariants:
///   1. Building transitions to AwaitingPrReview on PrOpened (then auto-merges or awaits manual merge).
///   2. AwaitingPrReview enters Reflecting on PrMerged (clearing post_merge_metric for fresh measurement).
///   3. Pause preserves `paused_from` and Resume restores the exact prior stage
///      (replaying any `pending_merge_sha` received while paused in AwaitingPrReview).
///   4. Cycle count never exceeds max_cycles.
pub fn transition(
  loop: Loop,
  event: LoopEvent,
  now_ms: Int,
) -> Result(Loop, String) {
  transition_raw(loop, event, now_ms)
  |> result.map(fn(next) {
    Loop(..next, wait: None, last_prompt_at_ms: None, prompt_retry_count: 0)
  })
}

fn transition_raw(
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
                  post_merge_metrics: dict.new(),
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
    Paused, PrMerged(commit_sha) ->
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
    AwaitingPrReview, PrMerged(commit_sha) ->
      case string.trim(commit_sha) {
        "" -> Error("commit_sha must not be empty")
        trimmed ->
          Ok(
            Loop(
              ..loop,
              stage: Reflecting,
              pending_merge_sha: Some(trimmed),
              post_merge_metric: None,
              post_merge_metrics: dict.new(),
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
          post_merge_metrics: dict.new(),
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
          post_merge_metrics: dict.new(),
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
              post_merge_metrics: dict.new(),
              updated_at_ms: now_ms,
            ),
          )
      }
    stage, _ ->
      Error("invalid transition from stage " <> stage_to_string(stage))
  }
}

// --- JSON codecs -------------------------------------------------------------

pub fn monoid_config_to_json(m: MonoidChatConfig) -> Json {
  json.object([
    #("station", json.nullable(m.station, json.string)),
    #("runtime", json.nullable(m.runtime, json.string)),
    #("model", json.nullable(m.model, json.string)),
    #("preset", json.nullable(m.preset, json.string)),
  ])
}

pub fn monoid_config_decoder() -> Decoder(MonoidChatConfig) {
  use station <- decode.optional_field(
    "station",
    None,
    decode.optional(decode.string),
  )
  use runtime <- decode.optional_field(
    "runtime",
    None,
    decode.optional(decode.string),
  )
  use model <- decode.optional_field(
    "model",
    None,
    decode.optional(decode.string),
  )
  use preset <- decode.optional_field(
    "preset",
    None,
    decode.optional(decode.string),
  )
  decode.success(MonoidChatConfig(station:, runtime:, model:, preset:))
}

pub fn loop_metric_to_json(m: LoopMetric) -> Json {
  json.object([
    #("name", json.string(m.name)),
    #("unit", json.string(m.unit)),
    #("baseline_value", json.int(m.baseline_value)),
    #("target_value", json.int(m.target_value)),
    #("current_value", json.int(m.current_value)),
    #("direction", json.string(metric_direction_to_string(m.direction))),
    #("role", json.string(metric_role_to_string(m.role))),
  ])
}

pub fn loop_metric_decoder() -> Decoder(LoopMetric) {
  use name <- decode.field("name", decode.string)
  use unit <- decode.optional_field("unit", "", decode.string)
  use baseline_value <- decode.field("baseline_value", decode.int)
  use target_value <- decode.field("target_value", decode.int)
  use current_value <- decode.optional_field(
    "current_value",
    baseline_value,
    decode.int,
  )
  use direction_raw <- decode.optional_field("direction", "", decode.string)
  use role_raw <- decode.optional_field("role", "goal", decode.string)
  let direction_res = case string.trim(direction_raw) {
    "" -> Ok(infer_direction(baseline_value, target_value, Custom))
    raw -> metric_direction_from_string(raw)
  }
  case direction_res, metric_role_from_string(role_raw) {
    Ok(direction), Ok(role) ->
      decode.success(LoopMetric(
        name:,
        unit:,
        baseline_value:,
        target_value:,
        current_value:,
        direction:,
        role:,
      ))
    Error(e), _ -> decode.failure(placeholder_metric(), e)
    _, Error(e) -> decode.failure(placeholder_metric(), e)
  }
}

fn placeholder_metric() -> LoopMetric {
  LoopMetric(
    name: "",
    unit: "",
    baseline_value: 0,
    target_value: 0,
    current_value: 0,
    direction: LowerIsBetter,
    role: Goal,
  )
}

pub fn loop_wait_to_json(w: LoopWait) -> Json {
  json.object([
    #("code", json.string(w.code)),
    #("since_ms", json.int(w.since_ms)),
    #("detail", json.string(w.detail)),
  ])
}

pub fn loop_wait_decoder() -> Decoder(LoopWait) {
  use code <- decode.field("code", decode.string)
  use since_ms <- decode.optional_field("since_ms", 0, decode.int)
  use detail <- decode.optional_field("detail", "", decode.string)
  decode.success(LoopWait(code:, since_ms:, detail:))
}

pub fn loop_to_json(l: Loop) -> Json {
  json.object(loop_fields(l))
}

pub fn loop_fields(l: Loop) -> List(#(String, Json)) {
  [
    #("schema_version", json.int(current_schema_version)),
    #("id", json.string(l.id)),
    #("workspace_id", json.string(l.workspace_id)),
    #("name", json.string(l.name)),
    #("instructions", json.string(l.instructions)),
    #("repo", json.string(l.repo)),
    #("base_branch", json.string(l.base_branch)),
    #("template", json.string(template_to_string(l.template))),
    #("stage", json.string(stage_to_string(l.stage))),
    #(
      "paused_from",
      json.nullable(l.paused_from, fn(s) { json.string(stage_to_string(s)) }),
    ),
    #("metric_name", json.string(l.metric_name)),
    #("metric_unit", json.string(l.metric_unit)),
    #("target_value", json.int(l.target_value)),
    #("baseline_value", json.int(l.baseline_value)),
    #("current_value", json.int(l.current_value)),
    #("metrics", json.array(l.metrics, loop_metric_to_json)),
    #("cycle", json.int(l.cycle)),
    #("max_cycles", json.int(l.max_cycles)),
    #("active_pr_url", json.nullable(l.active_pr_url, json.string)),
    #("active_pr_number", json.nullable(l.active_pr_number, json.int)),
    #("pending_merge_sha", json.nullable(l.pending_merge_sha, json.string)),
    #("post_merge_metric", json.nullable(l.post_merge_metric, json.int)),
    #(
      "post_merge_metrics",
      json.dict(l.post_merge_metrics, fn(k) { k }, json.int),
    ),
    #("cadence_ms", json.int(l.cadence_ms)),
    #("merge_policy", json.string(merge_policy_to_string(l.merge_policy))),
    #("merge_method", json.string(merge_method_to_string(l.merge_method))),
    #("monoid", monoid_config_to_json(l.monoid)),
    #("monoid_chat", json.nullable(l.monoid_chat, json.string)),
    #("monoid_chat_url", json.nullable(l.monoid_chat_url, json.string)),
    #("wait", json.nullable(l.wait, loop_wait_to_json)),
    #("last_prompt_at_ms", json.nullable(l.last_prompt_at_ms, json.int)),
    #("prompt_retry_count", json.int(l.prompt_retry_count)),
    #("created_at_ms", json.int(l.created_at_ms)),
    #("updated_at_ms", json.int(l.updated_at_ms)),
  ]
}

pub fn loop_decoder() -> Decoder(Loop) {
  loop_decoder_with_default_workspace(None)
}

/// Migration-only decoder for startup schema upgrades (defaults missing `workspace_id`
/// on pre-multi-tenant v1 records so legacy loops are migrated cleanly instead of dropped).
pub fn legacy_loop_decoder(default_workspace_id: String) -> Decoder(Loop) {
  loop_decoder_with_default_workspace(Some(default_workspace_id))
}

fn loop_decoder_with_default_workspace(
  default_workspace: Option(String),
) -> Decoder(Loop) {
  use schema_version <- decode.optional_field("schema_version", 1, decode.int)
  use id <- decode.field("id", decode.string)
  use workspace_id <-
    fn(next) {
      case default_workspace {
        None -> decode.field("workspace_id", decode.string, next)
        Some(def_ws) ->
          decode.optional_field("workspace_id", def_ws, decode.string, next)
      }
    }
  use name <- decode.field("name", decode.string)
  use instructions <- decode.optional_field("instructions", "", decode.string)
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
  use metric_unit <- decode.optional_field("metric_unit", "", decode.string)
  use target_value <- decode.field("target_value", decode.int)
  use baseline_value <- decode.field("baseline_value", decode.int)
  use current_value <- decode.field("current_value", decode.int)
  use metrics_raw <- decode.optional_field(
    "metrics",
    [],
    decode.list(loop_metric_decoder()),
  )
  use cycle <- decode.field("cycle", decode.int)
  use max_cycles <- decode.field("max_cycles", decode.int)
  use active_pr_url <- decode.optional_field(
    "active_pr_url",
    None,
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
  use post_merge_metrics_raw <- decode.optional_field(
    "post_merge_metrics",
    dict.new(),
    decode.dict(decode.string, decode.int),
  )
  use cadence_ms <- decode.optional_field("cadence_ms", 0, decode.int)
  use merge_policy_raw <- decode.optional_field(
    "merge_policy",
    "auto",
    decode.string,
  )
  use merge_method_raw <- decode.optional_field(
    "merge_method",
    "squash",
    decode.string,
  )
  use monoid <- decode.optional_field(
    "monoid",
    default_monoid_config(),
    monoid_config_decoder(),
  )
  use monoid_chat <- decode.optional_field(
    "monoid_chat",
    None,
    decode.optional(decode.string),
  )
  use monoid_chat_url_raw <- decode.optional_field(
    "monoid_chat_url",
    None,
    decode.optional(decode.string),
  )
  use wait <- decode.optional_field(
    "wait",
    None,
    decode.optional(loop_wait_decoder()),
  )
  use last_prompt_at_ms <- decode.optional_field(
    "last_prompt_at_ms",
    None,
    decode.optional(decode.int),
  )
  use prompt_retry_count <- decode.optional_field(
    "prompt_retry_count",
    0,
    decode.int,
  )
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
  let template = template_from_string(template_raw)
  case
    stage_from_string(stage_raw),
    paused_from_res,
    merge_policy_from_string(merge_policy_raw),
    merge_method_from_string(merge_method_raw)
  {
    Ok(stage), Ok(paused_from), Ok(merge_policy), Ok(merge_method) -> {
      let metrics = case metrics_raw {
        [] -> [
          LoopMetric(
            name: metric_name,
            unit: metric_unit,
            baseline_value:,
            target_value:,
            current_value:,
            direction: infer_direction(baseline_value, target_value, template),
            role: Goal,
          ),
        ]
        ms -> ms
      }
      let post_merge_metrics = case
        dict.size(post_merge_metrics_raw) == 0,
        post_merge_metric
      {
        True, Some(v) -> dict.from_list([#(metric_name, v)])
        _, _ -> post_merge_metrics_raw
      }
      let monoid_chat_url =
        option.or(
          sanitize_http_url(monoid_chat_url_raw),
          sanitize_http_url(monoid_chat),
        )
      decode.success(Loop(
        schema_version:,
        id:,
        workspace_id:,
        name:,
        instructions:,
        repo:,
        base_branch:,
        template:,
        stage:,
        paused_from:,
        metric_name:,
        metric_unit:,
        target_value:,
        baseline_value:,
        current_value:,
        metrics:,
        cycle:,
        max_cycles:,
        active_pr_url:,
        active_pr_number:,
        pending_merge_sha:,
        post_merge_metric:,
        post_merge_metrics:,
        cadence_ms:,
        merge_policy:,
        merge_method:,
        monoid:,
        monoid_chat:,
        monoid_chat_url:,
        wait:,
        last_prompt_at_ms:,
        prompt_retry_count:,
        created_at_ms:,
        updated_at_ms:,
      ))
    }
    Error(e), _, _, _ -> decode.failure(placeholder_loop(), e)
    _, Error(e), _, _ -> decode.failure(placeholder_loop(), e)
    _, _, Error(e), _ -> decode.failure(placeholder_loop(), e)
    _, _, _, Error(e) -> decode.failure(placeholder_loop(), e)
  }
}

fn placeholder_loop() -> Loop {
  Loop(
    schema_version: current_schema_version,
    id: "",
    workspace_id: "",
    name: "",
    instructions: "",
    repo: "",
    base_branch: "main",
    template: Custom,
    stage: Observing,
    paused_from: None,
    metric_name: "",
    metric_unit: "",
    target_value: 0,
    baseline_value: 0,
    current_value: 0,
    metrics: [],
    cycle: 1,
    max_cycles: 10,
    active_pr_url: None,
    active_pr_number: None,
    pending_merge_sha: None,
    post_merge_metric: None,
    post_merge_metrics: dict.new(),
    cadence_ms: 0,
    merge_policy: AutoMerge,
    merge_method: Squash,
    monoid: default_monoid_config(),
    monoid_chat: None,
    monoid_chat_url: None,
    wait: None,
    last_prompt_at_ms: None,
    prompt_retry_count: 0,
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
    #("metrics", json.dict(s.metrics, fn(k) { k }, json.int)),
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
  use metrics <- decode.optional_field(
    "metrics",
    dict.new(),
    decode.dict(decode.string, decode.int),
  )
  use severity <- decode.field("severity", decode.string)
  use created_at_ms <- decode.field("created_at_ms", decode.int)
  decode.success(Signal(
    id:,
    loop_id:,
    source:,
    summary:,
    metric_value:,
    metrics:,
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
    #("monoid_chat", json.nullable(r.monoid_chat, json.string)),
    #("branch", json.string(r.branch)),
    #("head_sha", json.nullable(r.head_sha, json.string)),
    #("merge_commit_sha", json.nullable(r.merge_commit_sha, json.string)),
    #("pr_url", json.nullable(r.pr_url, json.string)),
    #("pr_number", json.nullable(r.pr_number, json.int)),
    #("metric_before", json.int(r.metric_before)),
    #("metrics_before", json.dict(r.metrics_before, fn(k) { k }, json.int)),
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
  use monoid_chat <- decode.optional_field(
    "monoid_chat",
    None,
    decode.optional(decode.string),
  )
  use branch <- decode.field("branch", decode.string)
  use head_sha <- decode.optional_field(
    "head_sha",
    None,
    decode.optional(decode.string),
  )
  use merge_commit_sha <- decode.optional_field(
    "merge_commit_sha",
    None,
    decode.optional(decode.string),
  )
  use pr_url <- decode.field("pr_url", decode.optional(decode.string))
  use pr_number <- decode.field("pr_number", decode.optional(decode.int))
  use metric_before <- decode.optional_field("metric_before", 0, decode.int)
  use metrics_before <- decode.optional_field(
    "metrics_before",
    dict.new(),
    decode.dict(decode.string, decode.int),
  )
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
    monoid_chat:,
    branch:,
    head_sha:,
    merge_commit_sha:,
    pr_url:,
    pr_number:,
    metric_before:,
    metrics_before:,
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
    #("metrics_before", json.dict(r.metrics_before, fn(k) { k }, json.int)),
    #("metrics_after", json.dict(r.metrics_after, fn(k) { k }, json.int)),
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
  use metrics_before <- decode.optional_field(
    "metrics_before",
    dict.new(),
    decode.dict(decode.string, decode.int),
  )
  use metrics_after <- decode.optional_field(
    "metrics_after",
    dict.new(),
    decode.dict(decode.string, decode.int),
  )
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
        metrics_before:,
        metrics_after:,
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
          metrics_before: dict.new(),
          metrics_after: dict.new(),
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

/// Strictly validate an external HTTP(S) URL (used for Monoid chat links).
pub fn sanitize_http_url(raw: Option(String)) -> Option(String) {
  case raw {
    None -> None
    Some(s) -> {
      let trimmed = string.trim(s)
      let len = string.length(trimmed)
      let has_bad =
        len == 0
        || len > 2048
        || string.contains(trimmed, " ")
        || string.contains(trimmed, "\n")
        || string.contains(trimmed, "\r")
        || string.contains(trimmed, "\t")
      case has_bad {
        True -> None
        False ->
          case uri.parse(trimmed) {
            Ok(parsed) ->
              case parsed.scheme, parsed.userinfo, parsed.host {
                Some("https"), None, Some(host) if host != "" -> Some(trimmed)
                Some("http"), None, Some(host) if host != "" -> Some(trimmed)
                _, _, _ -> None
              }
            Error(_) -> None
          }
      }
    }
  }
}
