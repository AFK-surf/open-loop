import gleam/dict
import gleam/dynamic
import gleam/http.{Get, Post}
import gleam/json
import gleam/list
import gleam/option.{None, Some}
import gleam/string
import gleeunit
import open_loop/events
import open_loop/model.{
  type Loop, AwaitingPrReview, Building, ContinueNextCycle, Converged,
  GoalConverged, HumanMergedPr, Latency, Loop, Observing, PauseRequested, Paused,
  Planning, PrOpened, Reflecting, ResumeRequested, SignalsReady,
  SolutionApproved, Suggesting, SuggestionSelected,
}
import open_loop/ops
import open_loop/smoke
import open_loop/store

pub fn main() -> Nil {
  gleeunit.main()
}

fn sample_loop() -> Loop {
  Loop(
    id: "loop_test_1",
    name: "Checkout p95",
    repo: "acme/store",
    template: Latency,
    stage: Observing,
    metric_name: "checkout_p95_ms",
    target_value: 200,
    baseline_value: 450,
    current_value: 450,
    cycle: 1,
    max_cycles: 2,
    active_pr_url: None,
    sandbox: model.default_sandbox(),
    created_at_ms: 1000,
    updated_at_ms: 1000,
  )
}

pub fn state_machine_full_cycle_and_no_auto_merge_test() {
  let l0 = sample_loop()
  let assert Ok(l1) = model.transition(l0, SignalsReady, 1001)
  assert l1.stage == Suggesting

  let assert Ok(l2) = model.transition(l1, SuggestionSelected, 1002)
  assert l2.stage == Planning

  let assert Ok(l3) = model.transition(l2, SolutionApproved, 1003)
  assert l3.stage == Building

  // Hard invariant: Building cannot skip AwaitingPrReview (no auto-merge)
  let assert Error(_) = model.transition(l3, HumanMergedPr("deadbeef"), 1004)
  let assert Error(_) = model.transition(l3, GoalConverged, 1004)

  let assert Ok(l4) =
    model.transition(
      l3,
      PrOpened("https://github.com/acme/store/pull/42"),
      1005,
    )
  assert l4.stage == AwaitingPrReview
  assert l4.active_pr_url == Some("https://github.com/acme/store/pull/42")

  // Hard invariant: AwaitingPrReview requires non-empty commit SHA of human merge
  let assert Error(_) = model.transition(l4, HumanMergedPr(""), 1006)
  let assert Ok(l5) = model.transition(l4, HumanMergedPr("a1b2c3d"), 1007)
  assert l5.stage == Reflecting

  // Cycle 1 -> 2 allowed, Cycle 2 -> 3 blocked by max_cycles=2
  let assert Ok(l6) = model.transition(l5, ContinueNextCycle, 1008)
  assert l6.stage == Observing
  assert l6.cycle == 2
  assert l6.active_pr_url == None

  let l6_reflecting = Loop(..l6, stage: Reflecting)
  let assert Error(_) = model.transition(l6_reflecting, ContinueNextCycle, 1009)
  let assert Ok(l7) = model.transition(l6_reflecting, GoalConverged, 1010)
  assert l7.stage == Converged
}

pub fn pause_and_resume_test() {
  let l0 = sample_loop()
  let assert Ok(paused) = model.transition(l0, PauseRequested, 2000)
  assert paused.stage == Paused
  let assert Error(_) = model.transition(paused, PauseRequested, 2001)
  let assert Ok(resumed) = model.transition(paused, ResumeRequested, 2002)
  assert resumed.stage == Observing
}

pub fn store_and_ops_mcp_parity_test() {
  let tmp_dir = "/tmp/open-loop-test-" <> random_hex(6)
  let assert Ok(st) = store.open(tmp_dir)
  let assert Ok(hub_started) = events.start()
  let ctx = ops.Context(store: st, hub: hub_started.data, version: "v2026.12.1")

  // Every op has unique id, mcp_name, and valid /api/v1/ path
  let all_ops = ops.all()
  let ids = list.map(all_ops, fn(o) { o.id })
  let mcps = list.map(all_ops, fn(o) { o.mcp_name })
  assert list.length(ids) == list.length(list.unique(ids))
  assert list.length(mcps) == list.length(list.unique(mcps))
  assert list.all(all_ops, fn(o) { string.starts_with(o.path, "/api/v1/") })

  // Route matcher resolves parameterized paths
  let assert Some(#(op_get, params)) =
    ops.match_route(Get, ["api", "v1", "loops", "loop_abc"])
  assert op_get.id == "loop.get"
  assert dict.get(params, "id") == Ok("loop_abc")

  // Create loop via ops directly and query via MCP
  let assert Some(#(op_create, _)) =
    ops.match_route(Post, ["api", "v1", "loops"])
  let create_args =
    dict.from_list([
      #("name", dynamic.string("API Latency")),
      #("repo", dynamic.string("acme/api")),
      #("template", dynamic.string("latency")),
      #("metric_name", dynamic.string("api_p95_ms")),
      #("target_value", dynamic.int(120)),
      #("baseline_value", dynamic.int(340)),
      #("l4es_target", dynamic.string("{name}.demo@l4es.example.com")),
    ])
  let assert Ok(created) = op_create.run(ctx, create_args)
  assert created.status == 201
  let assert Ok([saved]) = store.list_loops(st)
  assert saved.sandbox.driver == "l4es"
  assert saved.sandbox.l4es_target == Some("{name}.demo@l4es.example.com")

  // MCP initialize + tools/list + tools/call
  let #(st1, r1) =
    ops.handle_mcp_request(
      ctx,
      "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{}}",
    )
  assert st1 == 200
  assert string.contains(json.to_string(r1), "open-loop")

  let #(st2, r2) =
    ops.handle_mcp_request(
      ctx,
      "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"signal_ingest\",\"arguments\":{\"id\":\""
        <> saved.id
        <> "\",\"source\":\"probe\",\"summary\":\"p95 spike\",\"metric_value\":410,\"severity\":\"warn\"}}}",
    )
  assert st2 == 200
  assert string.contains(json.to_string(r2), "\"isError\":false")

  let assert Ok(updated) = store.get_loop(st, saved.id)
  assert updated.current_value == 410
  let assert Ok([sig]) = store.list_signals(st, saved.id)
  assert sig.summary == "p95 spike"
  assert smoke.run("v2026.12.1")
}

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String
