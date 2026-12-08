//// Self-contained runtime smoke check (`open-loop smoke`).

import gleam/bit_array
import gleam/crypto
import gleam/io
import gleam/json
import gleam/option.{None}
import gleam/string
import open_loop/model.{
  Building, Custom, GoalConverged, HumanMergedPr, Loop, PrOpened,
}
import open_loop/ops
import open_loop/sandbox

pub fn run(version: String) -> Bool {
  let hash = crypto.hash(crypto.Sha256, <<"open-loop":utf8>>)
  let crypto_ok = bit_array.byte_size(hash) == 32

  let base =
    Loop(
      id: "smoke_1",
      name: "Smoke Loop",
      repo: "acme/web",
      base_branch: "main",
      template: Custom,
      stage: Building,
      paused_from: None,
      metric_name: "p95_ms",
      target_value: 200,
      baseline_value: 400,
      current_value: 400,
      cycle: 1,
      max_cycles: 5,
      active_pr_url: None,
      active_pr_number: None,
      pending_merge_sha: None,
      post_merge_metric: None,
      cadence_ms: 0,
      probe_url: None,
      sandbox: model.default_sandbox(),
      created_at_ms: 1000,
      updated_at_ms: 1000,
    )
  let no_auto_merge = case
    model.transition(base, GoalConverged, 2000),
    model.transition(base, HumanMergedPr("abc"), 2000),
    model.transition(base, PrOpened("https://github.com/acme/web/pull/1"), 2000)
  {
    Error(_), Error(_), Ok(awaiting) -> awaiting.stage == model.AwaitingPrReview
    _, _, _ -> False
  }

  let l4es_ok =
    sandbox.l4es_front_door("{name}.demo@l4es.example.com")
    == "_.demo@l4es.example.com"
    && sandbox.l4es_sandbox_dest("{name}.demo@l4es.example.com", "ol-1")
    == "ol-1.demo@l4es.example.com"

  let openapi = json.to_string(ops.openapi_json(version))
  let ops_ok =
    string.contains(openapi, "\"3.1.0\"")
    && string.contains(openapi, "/api/v1/loops/{id}/advance")
    && string.contains(json.to_string(ops.mcp_tools_json()), "solution_approve")

  let ok = crypto_ok && no_auto_merge && l4es_ok && ops_ok
  case ok {
    True -> io.println("open-loop smoke: ok (" <> version <> ")")
    False ->
      io.println_error(
        "open-loop smoke: failed (crypto="
        <> string.inspect(crypto_ok)
        <> ", no_auto_merge="
        <> string.inspect(no_auto_merge)
        <> ", l4es="
        <> string.inspect(l4es_ok)
        <> ", ops="
        <> string.inspect(ops_ok)
        <> ")",
      )
  }
  ok
}
