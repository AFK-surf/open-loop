//// Self-contained runtime smoke check (`open-loop smoke`).

import gleam/bit_array
import gleam/crypto
import gleam/dict
import gleam/io
import gleam/json
import gleam/option.{None}
import gleam/string
import open_loop/model.{
  AutoMerge, Building, Custom, GoalConverged, Loop, PrMerged, PrOpened,
}
import open_loop/monoid
import open_loop/ops

pub fn run(version: String) -> Bool {
  let hash = crypto.hash(crypto.Sha256, <<"open-loop":utf8>>)
  let crypto_ok = bit_array.byte_size(hash) == 32

  let base =
    Loop(
      schema_version: model.current_schema_version,
      id: "smoke_1",
      workspace_id: "ws_local",
      name: "Smoke Loop",
      instructions: "",
      repo: "acme/web",
      base_branch: "main",
      template: Custom,
      stage: Building,
      paused_from: None,
      metric_name: "conversion_bps",
      metric_unit: "bps",
      target_value: 450,
      baseline_value: 320,
      current_value: 320,
      metrics: [
        model.LoopMetric(
          name: "conversion_bps",
          unit: "bps",
          baseline_value: 320,
          target_value: 450,
          current_value: 320,
          direction: model.HigherIsBetter,
          role: model.Goal,
        ),
      ],
      cycle: 1,
      max_cycles: 5,
      active_pr_url: None,
      active_pr_number: None,
      pending_merge_sha: None,
      post_merge_metric: None,
      post_merge_metrics: dict.new(),
      cadence_ms: 0,
      merge_policy: AutoMerge,
      merge_method: model.Squash,
      monoid: model.default_monoid_config(),
      monoid_chat: None,
      monoid_chat_url: None,
      wait: None,
      last_prompt_at_ms: None,
      prompt_retry_count: 0,
      created_at_ms: 1000,
      updated_at_ms: 1000,
    )
  let lifecycle_ok = case
    model.transition(base, GoalConverged, 2000),
    model.transition(base, PrOpened("https://github.com/acme/web/pull/1"), 2000)
  {
    Error(_), Ok(opened) ->
      case model.transition(opened, PrMerged("abcdef123456"), 2001) {
        Ok(reflecting) -> reflecting.stage == model.Reflecting
        Error(_) -> False
      }
    _, _ -> False
  }

  let create_rpc = monoid.build_chat_create_rpc(base, "measure metric")
  let monoid_ok =
    string.contains(create_rpc, "\"chat_create\"")
    && string.contains(create_rpc, "\"open-loop-smoke_1\"")
    && monoid.local_client().ensure_chat(base, "hi")
    == Ok(#("monoid://local/smoke_1", None))

  let openapi = json.to_string(ops.openapi_json(version))
  let ops_ok =
    string.contains(openapi, "\"3.1.0\"")
    && string.contains(openapi, "/api/v1/loops/{id}/advance")
    && string.contains(openapi, "/api/v1/loops/{id}/runs/{run_id}/pr")
    && string.contains(json.to_string(ops.mcp_tools_json()), "run_report_pr")

  let ok = crypto_ok && lifecycle_ok && monoid_ok && ops_ok
  case ok {
    True -> io.println("open-loop smoke: ok (" <> version <> ")")
    False ->
      io.println_error(
        "open-loop smoke: failed (crypto="
        <> string.inspect(crypto_ok)
        <> ", lifecycle="
        <> string.inspect(lifecycle_ok)
        <> ", monoid="
        <> string.inspect(monoid_ok)
        <> ", ops="
        <> string.inspect(ops_ok)
        <> ")",
      )
  }
  ok
}
