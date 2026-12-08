import gleam/bit_array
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
import open_loop/llm
import open_loop/model.{
  type Loop, AwaitingPrReview, Building, ContinueNextCycle, Converged,
  GoalConverged, HumanMergedPr, Improved, Latency, Loop, Neutral, Observing,
  PauseRequested, Paused, Planning, PrOpened, Reflecting, Regressed,
  ResumeRequested, SignalsReady, SolutionApproved, Suggesting,
  SuggestionSelected,
}
import open_loop/ops
import open_loop/registry
import open_loop/sandbox.{L4esConfig, SandboxSpec}
import open_loop/smoke
import open_loop/store
import open_loop/vcs.{PrClosed, PrMerged, PrOpen}
import open_loop/worker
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
    active_pr_number: None,
    pending_merge_sha: None,
    probe_url: None,
    sandbox: model.default_sandbox(),
    created_at_ms: 1000,
    updated_at_ms: 1000,
  )
}

fn sim_get(path: String, headers: List(#(String, String))) {
  let with_host = case list.key_find(headers, "host") {
    Ok(_) -> headers
    Error(_) -> [#("host", "127.0.0.1:8080"), ..headers]
  }
  list.fold(with_host, simulate.request(Get, path), fn(req, h) {
    simulate.header(req, h.0, h.1)
  })
}

fn sim_post(path: String, headers: List(#(String, String)), body: String) {
  let with_host = case list.key_find(headers, "host") {
    Ok(_) -> headers
    Error(_) -> [#("host", "127.0.0.1:8080"), ..headers]
  }
  let req = simulate.string_body(simulate.request(Post, path), body)
  list.fold(with_host, req, fn(r, h) { simulate.header(r, h.0, h.1) })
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

  // Human merge arriving while Paused in AwaitingPrReview replays into Reflecting on Resume
  let assert Ok(l4_paused2) = model.transition(l4_resumed, PauseRequested, 1006)
  let assert Ok(l4_queued) =
    model.transition(l4_paused2, HumanMergedPr("cafebabe"), 1007)
  assert l4_queued.stage == Paused
  assert l4_queued.pending_merge_sha == Some("cafebabe")
  let assert Ok(l5) = model.transition(l4_queued, ResumeRequested, 1008)
  assert l5.stage == Reflecting
  assert l5.pending_merge_sha == Some("cafebabe")

  // Cycle 1 -> 2 allowed, Cycle 2 -> 3 blocked by max_cycles=2
  let assert Ok(l6) = model.transition(l5, ContinueNextCycle, 1009)
  assert l6.stage == Observing
  assert l6.cycle == 2
  assert l6.active_pr_url == None
  assert l6.pending_merge_sha == None

  let l6_reflecting = Loop(..l6, stage: Reflecting)
  let assert Error(_) = model.transition(l6_reflecting, ContinueNextCycle, 1010)
  let assert Ok(l7) = model.transition(l6_reflecting, GoalConverged, 1011)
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

pub fn input_validation_verdict_and_host_allowlist_test() {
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

  let assert Ok("l4es") = model.validate_sandbox_driver("l4es")
  let assert Ok("local") = model.validate_sandbox_driver("local")
  let assert Error(_) = model.validate_sandbox_driver("docker")

  let assert Ok("https://api.example.com/health") =
    model.validate_probe_url("https://api.example.com/health")
  let assert Error(_) = model.validate_probe_url("file:///etc/passwd")
  let assert Error(_) = model.validate_probe_url("http://bad host/x")

  // Metric verdicts and convergence (both lower-is-better and higher-is-better)
  assert model.evaluate_verdict(450, 300, 200) == Improved
  assert model.evaluate_verdict(450, 450, 200) == Neutral
  assert model.evaluate_verdict(450, 520, 200) == Regressed
  assert model.goal_reached(450, 190, 200)
  assert !model.goal_reached(450, 210, 200)
  assert model.goal_reached(50, 95, 90)
  assert !model.goal_reached(50, 85, 90)

  // Anti-DNS-rebinding loopback host allowlist
  assert app_http.is_loopback_host("127.0.0.1")
  assert app_http.is_loopback_host("127.0.0.1:8080")
  assert app_http.is_loopback_host("localhost:3000")
  assert app_http.is_loopback_host("[::1]:8080")
  assert !app_http.is_loopback_host("evil.example.com")
  assert !app_http.is_loopback_host("127.0.0.1.evil.example.com")
  assert !app_http.is_loopback_host("127.0.0.1:0")
  assert !app_http.is_loopback_host("127.0.0.1:99999")

  // GitHub PR status JSON parser
  let assert Ok(PrMerged("deadbeef")) =
    vcs.parse_github_pr_status(
      "{\"state\":\"closed\",\"merged\":true,\"merge_commit_sha\":\"deadbeef\"}",
    )
  let assert Ok(PrClosed) =
    vcs.parse_github_pr_status(
      "{\"state\":\"closed\",\"merged\":false,\"merge_commit_sha\":null}",
    )
  let assert Ok(PrOpen) =
    vcs.parse_github_pr_status(
      "{\"state\":\"open\",\"merged\":false,\"merge_commit_sha\":null}",
    )
}

pub fn l4es_sandbox_front_door_retry_and_guaranteed_teardown_test() {
  let tmp_dir = "/tmp/open-loop-l4es-test-" <> random_hex(6)
  let assert Ok(_) = ensure_dir(tmp_dir)
  let fake_ssh = tmp_dir <> "/fake-ssh.sh"
  let call_log = tmp_dir <> "/calls.log"
  let flag_file = tmp_dir <> "/booted"
  let script =
    "#!/bin/sh\n"
    <> "printf '%s\\n' \"$*\" >> '"
    <> call_log
    <> "'\n"
    <> "case \"$*\" in\n"
    <> "  *\"_.demo@l4es.example.com create \"*) exit 0 ;;\n"
    <> "  *\"_.demo@l4es.example.com rm \"*) exit 0 ;;\n"
    <> "  *\"fail-cmd\"*) exit 7 ;;\n"
    <> "  *)\n"
    <> "    if [ ! -f '"
    <> flag_file
    <> "' ]; then\n"
    <> "      touch '"
    <> flag_file
    <> "'\n"
    <> "      exit 255\n"
    <> "    fi\n"
    <> "    echo 'sandbox-ok'\n"
    <> "    exit 0\n"
    <> "    ;;\n"
    <> "esac\n"
  let assert Ok(_) = write_atomic(fake_ssh, <<script:utf8>>)
  let assert Ok(_) = chmod_exec(fake_ssh)

  let provider =
    sandbox.l4es_provider(L4esConfig(
      target_template: "{name}.demo@l4es.example.com",
      identity_file: Some("/tmp/fake-key"),
      known_hosts_file: None,
      ssh_executable: fake_ssh,
      cold_boot_retries: 2,
      cold_boot_retry_delay_ms: 5,
    ))
  let spec =
    SandboxSpec(
      sandbox_name: "ol-test-c1-abc",
      size: Some("standard"),
      repo: "acme/api",
      branch: "open-loop/test-c1",
      coding_agent: "claude",
      solution_title: "Patch hot path",
      verification_plan: "gleam test",
    )

  // Cold-boot exit 255 retries cleanly, then teardown runs
  let assert Ok(out) =
    sandbox.with_sandbox(provider, spec, fn(handle) {
      assert handle.endpoint == "ol-test-c1-abc.demo@l4es.example.com"
      let assert Ok(res) = provider.exec(handle, ["uname", "-a"], 5000)
      assert res.exit_code == 0
      Ok(string.trim(res.output))
    })
  assert out == "sandbox-ok"

  // Even when work returns Error, guaranteed teardown runs `rm <name> --force`
  let assert Error("boom") =
    sandbox.with_sandbox(provider, spec, fn(_handle) { Error("boom") })

  let assert Ok(logged_bits) = read_file_raw(call_log)
  let assert Ok(logged) = bit_array.to_string(logged_bits)
  assert string.contains(
    logged,
    "_.demo@l4es.example.com create ol-test-c1-abc --size standard",
  )
  assert string.contains(
    logged,
    "ol-test-c1-abc.demo@l4es.example.com uname -a",
  )
  let rm_count =
    logged
    |> string.split("\n")
    |> list.count(fn(line) {
      string.contains(line, "_.demo@l4es.example.com rm ol-test-c1-abc --force")
    })
  assert rm_count == 2

  let _ = remove_dir_recursive(tmp_dir)
  Nil
}

pub fn http_security_mcp_parity_and_four_stage_e2e_test() {
  let tmp_dir = "/tmp/open-loop-test-" <> random_hex(6)
  let assert Ok(st) = store.open(tmp_dir)
  let assert Ok(hub_started) = events.start()
  let deps =
    worker.RuntimeDeps(
      store: st,
      hub: hub_started.data,
      resolve_sandbox: fn(_loop) {
        Ok(sandbox.local_provider(tmp_dir <> "/sandboxes"))
      },
      llm: llm.heuristic_provider(),
      vcs: vcs.local_vcs_provider(),
    )
  let assert Ok(reg_started) = registry.start(deps)
  let ctx =
    ops.Context(
      store: st,
      hub: hub_started.data,
      registry: reg_started.data,
      version: "v2026.12.1",
      auth_token: None,
      default_l4es_target: None,
      default_sandbox_driver: "local",
    )

  // 1. Three-way mechanical parity across all 17 ops:
  //    ops.all() == OpenAPI paths+methods == MCP tools/list
  let all_ops = ops.all()
  assert list.length(all_ops) == 17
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

  // 2. Anti-DNS-rebinding: non-loopback Host rejected with 403 on GET in tokenless mode
  let rebind_req = sim_get("/api/v1/loops", [#("host", "evil.example.com")])
  assert app_http.handle_wisp(rebind_req, ctx).status == 403
  let rebind_root = sim_get("/", [#("host", "evil.example.com")])
  assert app_http.handle_wisp(rebind_root, ctx).status == 403

  // 3. GET /mcp must return 405 (never SPA HTML fallback)
  let mcp_get = app_http.handle_wisp(sim_get("/mcp", []), ctx)
  assert mcp_get.status == 405

  // 4. Full Streamable HTTP MCP handshake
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

  // 5. Write security: text/plain rejected (415), cross-origin rejected (403)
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

  // 6. Auth token enforcement when configured
  let authed_ctx = ops.Context(..ctx, auth_token: Some("secret-token-123"))
  assert app_http.handle_wisp(sim_get("/api/v1/loops", []), authed_ctx).status
    == 401
  assert app_http.handle_wisp(sim_get("/api/v1/health", []), authed_ctx).status
    == 200
  let ok_authed =
    sim_get("/api/v1/loops", [#("authorization", "Bearer secret-token-123")])
  assert app_http.handle_wisp(ok_authed, authed_ctx).status == 200

  // 7. Full 4-stage E2E pipeline:
  //    create -> MCP signal_ingest -> advance (suggest) -> select (plan)
  //    -> approve (sandbox build + PR, never auto-merge)
  //    -> pause -> record_merge (queued) -> resume (replays to reflecting)
  //    -> post-merge signal -> advance (reflect -> converged with real SHA!)
  let create_req =
    sim_post(
      "/api/v1/loops",
      [
        #("content-type", "application/json"),
        #("origin", "http://127.0.0.1:8080"),
      ],
      "{\"name\":\"API Latency\",\"repo\":\"acme/api\",\"template\":\"latency\",\"metric_name\":\"api_p95_ms\",\"target_value\":200,\"baseline_value\":340,\"sandbox_driver\":\"local\"}",
    )
  let create_resp = app_http.handle_wisp(create_req, ctx)
  assert create_resp.status == 201
  let assert Ok([saved]) = store.list_loops(st)

  let r_sig =
    mcp_post(
      "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{\"name\":\"signal_ingest\",\"arguments\":{\"id\":\""
      <> saved.id
      <> "\",\"source\":\"probe\",\"summary\":\"p95 spike\",\"metric_value\":410,\"severity\":\"warn\"}}}",
    )
  assert r_sig.status == 200
  assert string.contains(simulate.read_body(r_sig), "\"isError\":false")

  // Stage 1: Observing -> Suggesting
  let adv1 =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> saved.id <> "/advance",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  assert adv1.status == 200
  let assert Ok(sug_id) =
    json.parse(
      simulate.read_body(adv1),
      decode.at(["suggestion", "id"], decode.string),
    )

  // Stage 2: Suggesting -> Planning
  let sel_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> saved.id <> "/suggestions/" <> sug_id <> "/select",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  assert sel_resp.status == 200
  let assert Ok(sol_id) =
    json.parse(
      simulate.read_body(sel_resp),
      decode.at(["solution", "id"], decode.string),
    )

  // Stage 3: Planning -> Building -> AwaitingPrReview (NEVER auto-merged)
  let app_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> saved.id <> "/solutions/" <> sol_id <> "/approve",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  assert app_resp.status == 200
  let app_body = simulate.read_body(app_resp)
  let assert Ok(run_id) =
    json.parse(app_body, decode.at(["run", "id"], decode.string))
  let assert Ok(after_build) = store.get_loop(st, saved.id)
  assert after_build.stage == AwaitingPrReview

  // Pause while awaiting review -> human merges -> Resume replays into Reflecting
  let pause_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> saved.id <> "/pause",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  assert pause_resp.status == 200

  let merge_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> saved.id <> "/runs/" <> run_id <> "/merged",
        [#("content-type", "application/json")],
        "{\"commit_sha\":\"deadbeef42\"}",
      ),
      ctx,
    )
  assert merge_resp.status == 200
  let assert Ok(still_paused) = store.get_loop(st, saved.id)
  assert still_paused.stage == Paused
  assert still_paused.pending_merge_sha == Some("deadbeef42")

  let resume_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> saved.id <> "/resume",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  assert resume_resp.status == 200
  let assert Ok(replayed) = store.get_loop(st, saved.id)
  assert replayed.stage == Reflecting

  // Post-merge metric meets target -> Reflect -> Converged with exact commit SHA
  let _ =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> saved.id <> "/signals",
        [#("content-type", "application/json")],
        "{\"source\":\"probe\",\"summary\":\"post-merge latency\",\"metric_value\":180,\"severity\":\"info\"}",
      ),
      ctx,
    )
  let ref_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> saved.id <> "/advance",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  assert ref_resp.status == 200
  let ref_body = simulate.read_body(ref_resp)
  assert string.contains(ref_body, "\"stage\":\"converged\"")
  assert string.contains(ref_body, "\"merge_commit_sha\":\"deadbeef42\"")
  assert string.contains(ref_body, "\"verdict\":\"improved\"")

  // 8. Embedded asset ETag 304 check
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

@external(erlang, "open_loop_ffi", "ensure_dir")
fn ensure_dir(dir: String) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "write_atomic")
fn write_atomic(path: String, content: BitArray) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "chmod_exec")
fn chmod_exec(path: String) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "read_file")
fn read_file_raw(path: String) -> Result(BitArray, dynamic)

@external(erlang, "open_loop_ffi", "remove_dir_recursive")
fn remove_dir_recursive(dir: String) -> Result(Nil, String)
