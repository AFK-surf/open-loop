import gleam/dict
import gleam/dynamic/decode
import gleam/http.{Get, Post}
import gleam/json
import gleam/list
import gleam/option.{None, Some}
import gleam/string
import gleeunit
import open_loop/events
import open_loop/http as app_http
import open_loop/model.{
  type Loop, AwaitingPrReview, Building, ContinueNextCycle, Converged,
  GoalConverged, HumanMergedPr, Latency, Loop, Observing, PauseRequested, Paused,
  Planning, PrOpened, Reflecting, ResumeRequested, SignalsReady,
  SolutionApproved, Suggesting, SuggestionSelected,
}
import open_loop/ops
import open_loop/smoke
import open_loop/store
import wisp/simulate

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
    paused_from: None,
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

fn sim_get(path: String, headers: List(#(String, String))) {
  list.fold(headers, simulate.request(Get, path), fn(req, h) {
    simulate.header(req, h.0, h.1)
  })
}

fn sim_post(path: String, headers: List(#(String, String)), body: String) {
  let req = simulate.string_body(simulate.request(Post, path), body)
  list.fold(headers, req, fn(r, h) { simulate.header(r, h.0, h.1) })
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

  // Hard invariant: Pause from AwaitingPrReview preserves stage and active PR on Resume
  let assert Ok(l4_paused) = model.transition(l4, PauseRequested, 1005)
  assert l4_paused.stage == Paused
  assert l4_paused.paused_from == Some(AwaitingPrReview)
  let assert Ok(l4_resumed) = model.transition(l4_paused, ResumeRequested, 1006)
  assert l4_resumed.stage == AwaitingPrReview
  assert l4_resumed.paused_from == None
  assert l4_resumed.active_pr_url
    == Some("https://github.com/acme/store/pull/42")

  // Hard invariant: AwaitingPrReview requires non-empty commit SHA of human merge
  let assert Error(_) = model.transition(l4_resumed, HumanMergedPr(""), 1006)
  let assert Ok(l5) =
    model.transition(l4_resumed, HumanMergedPr("a1b2c3d"), 1007)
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

pub fn pause_from_building_preserves_single_build_invariant_test() {
  let building = Loop(..sample_loop(), stage: Building)
  let assert Ok(paused) = model.transition(building, PauseRequested, 2000)
  assert paused.stage == Paused
  assert paused.paused_from == Some(Building)
  let assert Ok(resumed) = model.transition(paused, ResumeRequested, 2001)
  assert resumed.stage == Building
  // Cannot re-enter Building via SolutionApproved while already Building
  let assert Error(_) = model.transition(resumed, SolutionApproved, 2002)
}

pub fn input_validation_rejects_injection_test() {
  let assert Ok("acme/web-app") = model.validate_repo("acme/web-app")
  let assert Error(_) = model.validate_repo("../etc/passwd")
  let assert Error(_) = model.validate_repo("acme/web;rm -rf /")
  let assert Error(_) = model.validate_repo("single-segment")

  let assert Ok("{name}.demo@l4es.example.com") =
    model.validate_l4es_target("{name}.demo@l4es.example.com")
  let assert Error(_) = model.validate_l4es_target("demo@l4es.example.com")
  let assert Error(_) =
    model.validate_l4es_target("{name}.demo@host -oProxyCommand=sh")
  let assert Error(_) = model.validate_l4es_target("{name}.demo@../bad")
}

pub fn http_security_mcp_and_three_way_parity_test() {
  let tmp_dir = "/tmp/open-loop-test-" <> random_hex(6)
  let assert Ok(st) = store.open(tmp_dir)
  let assert Ok(hub_started) = events.start()
  let ctx =
    ops.Context(
      store: st,
      hub: hub_started.data,
      version: "v2026.12.1",
      auth_token: None,
    )

  // 1. Three-way mechanical parity: ops.all() == OpenAPI paths+methods == MCP tools/list
  let all_ops = ops.all()
  let expected_op_routes =
    list.map(all_ops, fn(o) {
      let m = case o.method {
        Get -> "get"
        Post -> "post"
        other -> string.lowercase(http.method_to_string(other))
      }
      o.path <> ":" <> m
    })
    |> list.sort(string.compare)
  let expected_mcp_names =
    list.map(all_ops, fn(o) { o.mcp_name }) |> list.sort(string.compare)

  let oapi_resp = app_http.handle_wisp(sim_get("/openapi.json", []), ctx)
  assert oapi_resp.status == 200
  let oapi_body = simulate.read_body(oapi_resp)
  let assert Ok(oapi_paths) =
    json.parse(
      oapi_body,
      decode.at(
        ["paths"],
        decode.dict(decode.string, decode.dict(decode.string, decode.dynamic)),
      ),
    )
  let actual_oapi_routes =
    dict.to_list(oapi_paths)
    |> list.flat_map(fn(entry) {
      let #(path, methods_dict) = entry
      dict.keys(methods_dict) |> list.map(fn(m) { path <> ":" <> m })
    })
    |> list.sort(string.compare)
  assert actual_oapi_routes == expected_op_routes

  // 2. GET /mcp must return 405 (never SPA HTML fallback)
  let mcp_get = app_http.handle_wisp(sim_get("/mcp", []), ctx)
  assert mcp_get.status == 405

  // 3. Full Streamable HTTP MCP handshake: initialize -> notifications/initialized (202) -> ping -> tools/list
  let mcp_post = fn(body_str) {
    sim_post("/mcp", [#("content-type", "application/json")], body_str)
    |> app_http.handle_wisp(ctx)
  }
  let r_init =
    mcp_post(
      "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{}}",
    )
  assert r_init.status == 200
  assert string.contains(simulate.read_body(r_init), "open-loop")

  let r_notif =
    mcp_post("{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}")
  assert r_notif.status == 202
  assert simulate.read_body(r_notif) == ""

  let r_ping =
    mcp_post("{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\",\"params\":{}}")
  assert r_ping.status == 200
  assert string.contains(simulate.read_body(r_ping), "\"result\":{}")

  let r_list =
    mcp_post(
      "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/list\",\"params\":{}}",
    )
  assert r_list.status == 200
  let assert Ok(mcp_names) =
    json.parse(
      simulate.read_body(r_list),
      decode.at(
        ["result", "tools"],
        decode.list(decode.at(["name"], decode.string)),
      ),
    )
  assert list.sort(mcp_names, string.compare) == expected_mcp_names

  // 4. Write security: text/plain rejected (415), cross-origin rejected (403)
  let csrf_req =
    sim_post(
      "/api/v1/loops",
      [#("content-type", "text/plain")],
      "{\"name\":\"x\"}",
    )
  assert app_http.handle_wisp(csrf_req, ctx).status == 415

  let bad_origin_req =
    sim_post(
      "/api/v1/loops",
      [
        #("content-type", "application/json"),
        #("host", "127.0.0.1:8080"),
        #("origin", "https://evil.example.com"),
      ],
      "{\"name\":\"x\"}",
    )
  assert app_http.handle_wisp(bad_origin_req, ctx).status == 403

  // 5. Auth token enforcement when configured
  let authed_ctx = ops.Context(..ctx, auth_token: Some("secret-token-123"))
  assert app_http.handle_wisp(sim_get("/api/v1/loops", []), authed_ctx).status
    == 401
  assert app_http.handle_wisp(sim_get("/api/v1/health", []), authed_ctx).status
    == 200
  let ok_authed =
    sim_get("/api/v1/loops", [#("authorization", "Bearer secret-token-123")])
  assert app_http.handle_wisp(ok_authed, authed_ctx).status == 200

  // 6. Real REST create + MCP signal_ingest + pause/resume round-trip
  let create_req =
    sim_post(
      "/api/v1/loops",
      [
        #("content-type", "application/json"),
        #("host", "127.0.0.1:8080"),
        #("origin", "http://127.0.0.1:8080"),
      ],
      "{\"name\":\"API Latency\",\"repo\":\"acme/api\",\"template\":\"latency\",\"metric_name\":\"api_p95_ms\",\"target_value\":120,\"baseline_value\":340,\"l4es_target\":\"{name}.demo@l4es.example.com\"}",
    )
  let create_resp = app_http.handle_wisp(create_req, ctx)
  assert create_resp.status == 201
  let assert Ok([saved]) = store.list_loops(st)
  assert saved.sandbox.driver == "l4es"

  let r_call =
    mcp_post(
      "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{\"name\":\"signal_ingest\",\"arguments\":{\"id\":\""
      <> saved.id
      <> "\",\"source\":\"probe\",\"summary\":\"p95 spike\",\"metric_value\":410,\"severity\":\"warn\"}}}",
    )
  assert r_call.status == 200
  assert string.contains(simulate.read_body(r_call), "\"isError\":false")

  let assert Ok(updated) = store.get_loop(st, saved.id)
  assert updated.current_value == 410

  // 7. Embedded asset ETag 304 check
  let index_resp = app_http.handle_wisp(sim_get("/", []), ctx)
  assert index_resp.status == 200
  let assert Ok(etag) = list.key_find(index_resp.headers, "etag")
  let not_mod_req = sim_get("/", [#("if-none-match", etag)])
  assert app_http.handle_wisp(not_mod_req, ctx).status == 304

  assert smoke.run("v2026.12.1")
  let _ = remove_dir_recursive(tmp_dir)
  Nil
}

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String

@external(erlang, "open_loop_ffi", "remove_dir_recursive")
fn remove_dir_recursive(dir: String) -> Result(Nil, String)
