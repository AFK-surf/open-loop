import gleam/bit_array
import gleam/dict
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/http.{Get, Post}
import gleam/json
import gleam/list
import gleam/option.{None, Some}
import gleam/otp/factory_supervisor
import gleam/otp/supervision
import gleam/string
import gleeunit
import open_loop/events
import open_loop/http as app_http
import open_loop/llm
import open_loop/model.{
  type Loop, AwaitingPrReview, BuildRun, Building, ContinueNextCycle, Converged,
  Exhausted, GoalConverged, HumanMergedPr, Improved, Latency, Loop,
  MaxCyclesReached, Neutral, Observing, PauseRequested, Paused, Planning,
  PrOpened, Reflecting, Reflection, Regressed, ResumeRequested, Signal,
  SignalsReady, SolutionApproved, Suggesting, SuggestionSelected,
}
import open_loop/ops
import open_loop/registry
import open_loop/sandbox.{L4esConfig, SandboxSpec}
import open_loop/smoke
import open_loop/store
import open_loop/vcs.{OpenedPr, PrClosed, PrMerged, PrOpen, VcsProvider}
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
    base_branch: "main",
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
    post_merge_metric: None,
    cadence_ms: 0,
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

fn start_test_runtime(
  tmp_dir: String,
  build_command: option.Option(String),
  vcs_provider: vcs.VcsProvider,
) {
  let assert Ok(st) = store.open(tmp_dir)
  let assert Ok(hub_started) = events.start()
  let sup_name = process.new_name("test_workers_" <> random_hex(4))
  let assert Ok(_) =
    factory_supervisor.worker_child(worker.start_supervised)
    |> factory_supervisor.named(sup_name)
    |> factory_supervisor.restart_strategy(supervision.Temporary)
    |> factory_supervisor.start
  let deps =
    worker.RuntimeDeps(
      store: st,
      hub: hub_started.data,
      resolve_sandbox: fn(_loop) {
        Ok(sandbox.local_provider(tmp_dir <> "/sandboxes"))
      },
      build_command:,
      llm: llm.heuristic_provider(),
      vcs: vcs_provider,
    )
  let assert Ok(reg_started) = registry.start(deps, sup_name)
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
  #(st, deps, ctx)
}

fn wait_for_stage(
  st: store.Store,
  loop_id: String,
  target: model.LoopStage,
  attempts: Int,
) -> Loop {
  let assert Ok(l) = store.get_loop(st, loop_id)
  case l.stage == target || attempts <= 0 {
    True -> l
    False -> {
      process.sleep(25)
      wait_for_stage(st, loop_id, target, attempts - 1)
    }
  }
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

  // Pause from AwaitingPrReview preserves stage and active PR on Resume
  let assert Ok(l4_paused) = model.transition(l4, PauseRequested, 1005)
  assert l4_paused.stage == Paused
  assert l4_paused.paused_from == Some(AwaitingPrReview)
  let assert Ok(l4_resumed) = model.transition(l4_paused, ResumeRequested, 1006)
  assert l4_resumed.stage == AwaitingPrReview
  assert l4_resumed.paused_from == None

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

  // MaxCyclesReached transitions to terminal Exhausted (cannot be bypassed by Resume or Pause)
  let l6_reflecting =
    Loop(..l6, stage: Reflecting, pending_merge_sha: Some("1234567"))
  let assert Error(_) = model.transition(l6_reflecting, ContinueNextCycle, 1010)
  let assert Ok(l6_max) =
    model.transition(l6_reflecting, MaxCyclesReached, 1010)
  assert l6_max.stage == Exhausted
  assert l6_max.pending_merge_sha == None
  let assert Error(_) = model.transition(l6_max, ResumeRequested, 1011)
  let assert Error(_) = model.transition(l6_max, PauseRequested, 1011)

  let assert Ok(l7) = model.transition(l6_reflecting, GoalConverged, 1012)
  assert l7.stage == Converged
}

pub fn input_validation_ssrf_verdict_and_host_allowlist_test() {
  let assert Ok("acme/web-app") = model.validate_repo("acme/web-app")
  let assert Error(_) = model.validate_repo("../etc/passwd")
  let assert Error(_) = model.validate_repo("acme/web;rm -rf /")
  let assert Error(_) = model.validate_repo("single-segment")

  let assert Ok("main") = model.validate_branch_name("main")
  let assert Ok("release/v1.2") = model.validate_branch_name("release/v1.2")
  let assert Error(_) = model.validate_branch_name("-bad")
  let assert Error(_) = model.validate_branch_name("a..b")

  let assert Ok("a1b2c3d") = model.validate_commit_sha("A1B2C3D")
  let assert Error(_) = model.validate_commit_sha("short")
  let assert Error(_) = model.validate_commit_sha("not-a-hex-sha!")

  let assert Ok("{name}.demo@l4es.example.com") =
    model.validate_l4es_target("{name}.demo@l4es.example.com")
  let assert Error(_) = model.validate_l4es_target("demo@l4es.example.com")
  let assert Error(_) =
    model.validate_l4es_target("{name}.demo@host -oProxyCommand=sh")

  // SSRF guard on probe_url: allows public hosts, blocks loopback/private/metadata
  let assert Ok("https://api.example.com/health") =
    model.validate_probe_url("https://api.example.com/health")
  let assert Error(_) = model.validate_probe_url("file:///etc/passwd")
  let assert Error(_) =
    model.validate_probe_url("http://169.254.169.254/latest/meta-data/")
  let assert Error(_) =
    model.validate_probe_url("http://127.0.0.1:8080/healthz")
  let assert Error(_) = model.validate_probe_url("http://localhost:3000/")
  let assert Error(_) = model.validate_probe_url("http://10.0.0.1/metrics")
  let assert Error(_) = model.validate_probe_url("http://172.16.5.1/metrics")
  let assert Error(_) = model.validate_probe_url("http://192.168.1.1/")
  let assert Error(_) = model.validate_probe_url("http://[::1]:8080/")

  // Metric verdicts and convergence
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

  // LLM context formatting includes real signal summaries and reflection learnings
  let sig_ctx =
    llm.format_signals_context([
      Signal(
        id: "sig_1",
        loop_id: "l1",
        source: "probe",
        summary: "checkout DB lock contention",
        metric_value: Some(520),
        severity: "critical",
        created_at_ms: 1000,
      ),
    ])
  assert string.contains(sig_ctx, "checkout DB lock contention")
  assert string.contains(sig_ctx, "value=520")

  let mem_ctx =
    llm.format_memories_context([
      Reflection(
        id: "ref_1",
        loop_id: "l1",
        build_run_id: "run_1",
        cycle: 1,
        merge_commit_sha: "a1b2c3d",
        metric_before: 520,
        metric_after: 310,
        target_value: 200,
        verdict: Improved,
        learning: "Adding composite index cut p95 by 40%",
        next_action: "Continue",
        created_at_ms: 2000,
      ),
    ])
  assert string.contains(mem_ctx, "Adding composite index cut p95 by 40%")
}

pub fn l4es_sandbox_front_door_quoting_retry_and_teardown_test() {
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
    <> "  *\" true\")\n"
    <> "    if [ ! -f '"
    <> flag_file
    <> "' ]; then\n"
    <> "      touch '"
    <> flag_file
    <> "'\n"
    <> "      exit 255\n"
    <> "    fi\n"
    <> "    exit 0\n"
    <> "    ;;\n"
    <> "  *)\n"
    <> "    echo 'sandbox-ok'\n"
    <> "    exit 0\n"
    <> "    ;;\n"
    <> "esac\n"
  let assert Ok(_) = write_atomic(fake_ssh, <<script:utf8>>)
  let assert Ok(#(0, _)) = exec_argv("chmod", ["755", fake_ssh], "", [], 5000)

  let provider =
    sandbox.l4es_provider(L4esConfig(
      target_template: "{name}.demo@l4es.example.com",
      identity_file: Some("/tmp/fake-key"),
      known_hosts_file: Some("/tmp/fake-kh"),
      ssh_executable: fake_ssh,
      cold_boot_retries: 2,
      cold_boot_retry_delay_ms: 5,
    ))
  let spec =
    SandboxSpec(
      sandbox_name: "ol-test-c1-abc",
      size: Some("standard"),
      repo: "acme/api",
      base_branch: "main",
      branch: "open-loop/test-c1",
      coding_agent: "claude",
      solution_title: "Patch hot path",
      verification_plan: "gleam test",
    )

  // Cold-boot exit 255 retries cleanly, StrictHostKeyChecking=yes when known_hosts is set,
  // remote arguments are POSIX single-quoted, and teardown always runs.
  let assert Ok(out) =
    sandbox.with_sandbox(provider, spec, fn(handle) {
      assert handle.endpoint == "ol-test-c1-abc.demo@l4es.example.com"
      let assert Ok(res) =
        provider.exec(
          handle,
          ["echo", "hello world; rm -rf /"],
          [#("OPEN_LOOP_REPO", "acme/api")],
          5000,
        )
      assert res.exit_code == 0
      Ok(string.trim(res.output))
    })
  assert out == "sandbox-ok"

  let assert Error("boom") =
    sandbox.with_sandbox(provider, spec, fn(_handle) { Error("boom") })

  let assert Ok(logged_bits) = read_file_raw(call_log)
  let assert Ok(logged) = bit_array.to_string(logged_bits)
  assert string.contains(logged, "StrictHostKeyChecking=yes")
  assert string.contains(
    logged,
    "_.demo@l4es.example.com create ol-test-c1-abc --size standard",
  )
  assert string.contains(logged, "'hello world; rm -rf /'")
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

pub fn startup_reconciliation_and_pause_cancels_active_build_test() {
  let tmp_dir = "/tmp/open-loop-reconcile-" <> random_hex(6)
  let assert Ok(st0) = store.open(tmp_dir)

  // Seed a loop stuck in Building with a running BuildRun (simulating crash/SIGTERM)
  let stuck_loop = Loop(..sample_loop(), id: "loop_stuck", stage: Building)
  let assert Ok(_) = store.put_loop(st0, stuck_loop)
  let orphan_dir = tmp_dir <> "/sandboxes/ol-stuck-c1-aaa"
  let assert Ok(_) = ensure_dir(orphan_dir)
  let assert Ok(_) =
    store.put_run(
      st0,
      BuildRun(
        id: "run_stuck_1",
        loop_id: "loop_stuck",
        solution_id: "sol_1",
        cycle: 1,
        sandbox_driver: "local",
        sandbox_name: "ol-stuck-c1-aaa",
        branch: "open-loop/loop_stuck-c1",
        pr_url: None,
        pr_number: None,
        metric_before: 450,
        test_summary: "running",
        status: "running",
        started_at_ms: 1000,
        finished_at_ms: None,
        log_excerpt: "",
      ),
    )

  // Starting registry runs async startup reconciliation -> wait briefly and verify recovery
  let #(st, _deps, ctx) =
    start_test_runtime(tmp_dir, Some("sleep 5"), vcs.dry_run_vcs_provider())
  let recovered = wait_for_stage(st, "loop_stuck", Observing, 40)
  assert recovered.stage == Observing
  let assert Ok([reconciled_run]) = store.list_runs(st, "loop_stuck")
  assert reconciled_run.status == "interrupted"

  // Create a loop, drive to Building (running `/bin/sleep 5`), then Pause mid-build!
  let create_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops",
        [#("content-type", "application/json")],
        "{\"name\":\"Cancel Test\",\"repo\":\"acme/api\",\"metric_name\":\"p95\",\"target_value\":100,\"baseline_value\":300,\"sandbox_driver\":\"local\"}",
      ),
      ctx,
    )
  assert create_resp.status == 201
  let assert Ok(loop_id) =
    json.parse(
      simulate.read_body(create_resp),
      decode.at(["loop", "id"], decode.string),
    )
  let _ =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> loop_id <> "/signals",
        [#("content-type", "application/json")],
        "{\"source\":\"probe\",\"summary\":\"slow\",\"metric_value\":310}",
      ),
      ctx,
    )
  let adv1 =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> loop_id <> "/advance",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  let assert Ok(sug_id) =
    json.parse(
      simulate.read_body(adv1),
      decode.at(["suggestion", "id"], decode.string),
    )
  let sel =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> loop_id <> "/suggestions/" <> sug_id <> "/select",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  let assert Ok(sol_id) =
    json.parse(
      simulate.read_body(sel),
      decode.at(["solution", "id"], decode.string),
    )

  // Approve returns 202 immediately while `/bin/sleep 5` is running
  let app_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> loop_id <> "/solutions/" <> sol_id <> "/approve",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  assert app_resp.status == 202

  // Pause cancels the active build immediately without waiting 5s!
  let pause_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> loop_id <> "/pause",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  assert pause_resp.status == 200
  let assert Ok(paused_loop) = store.get_loop(st, loop_id)
  assert paused_loop.stage == Paused
  assert paused_loop.paused_from == Some(Observing)
  let assert Ok([cancelled_run]) = store.list_runs(st, loop_id)
  assert cancelled_run.status == "cancelled"

  let _ = remove_dir_recursive(tmp_dir)
  Nil
}

pub fn live_github_mode_verifies_merge_and_requires_build_command_test() {
  let tmp_dir = "/tmp/open-loop-gh-verify-" <> random_hex(6)
  // Simulated GitHub VCS that reports PR #77 as still OPEN (not merged)
  let open_gh_vcs =
    VcsProvider(
      name: "github",
      open_pr: fn(spec) {
        Ok(OpenedPr(
          url: "https://github.com/" <> spec.repo <> "/pull/77",
          number: Some(77),
          dry_run: False,
        ))
      },
      get_pr_status: fn(_repo, _num) { Ok(PrOpen) },
    )
  let #(st, _deps, ctx) =
    start_test_runtime(tmp_dir, Some("/bin/echo built"), open_gh_vcs)

  let create_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops",
        [#("content-type", "application/json")],
        "{\"name\":\"GH Gate\",\"repo\":\"acme/api\",\"metric_name\":\"p95\",\"target_value\":100,\"baseline_value\":300,\"sandbox_driver\":\"local\"}",
      ),
      ctx,
    )
  let assert Ok(loop_id) =
    json.parse(
      simulate.read_body(create_resp),
      decode.at(["loop", "id"], decode.string),
    )
  let _ =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> loop_id <> "/signals",
        [#("content-type", "application/json")],
        "{\"source\":\"probe\",\"summary\":\"slow\",\"metric_value\":310}",
      ),
      ctx,
    )
  let adv1 =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> loop_id <> "/advance",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  let assert Ok(sug_id) =
    json.parse(
      simulate.read_body(adv1),
      decode.at(["suggestion", "id"], decode.string),
    )
  let sel =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> loop_id <> "/suggestions/" <> sug_id <> "/select",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  let assert Ok(sol_id) =
    json.parse(
      simulate.read_body(sel),
      decode.at(["solution", "id"], decode.string),
    )
  let app_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> loop_id <> "/solutions/" <> sol_id <> "/approve",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  assert app_resp.status == 202
  let assert Ok(run_id) =
    json.parse(
      simulate.read_body(app_resp),
      decode.at(["run", "id"], decode.string),
    )
  let awaiting = wait_for_stage(st, loop_id, AwaitingPrReview, 80)
  assert awaiting.stage == AwaitingPrReview
  assert awaiting.active_pr_number == Some(77)

  // Spoofed record_merge MUST be rejected (409) when GitHub still reports PrOpen!
  let spoof_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/merged",
        [#("content-type", "application/json")],
        "{\"commit_sha\":\"deadbeef1234\"}",
      ),
      ctx,
    )
  assert spoof_resp.status == 409

  // Non-hex commit_sha MUST be rejected (400)
  let bad_sha_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/merged",
        [#("content-type", "application/json")],
        "{\"commit_sha\":\"not-hex!\"}",
      ),
      ctx,
    )
  assert bad_sha_resp.status == 400

  let _ = remove_dir_recursive(tmp_dir)
  Nil
}

pub fn http_security_mcp_parity_and_four_stage_e2e_test() {
  let tmp_dir = "/tmp/open-loop-test-" <> random_hex(6)
  let #(st, _deps, ctx) =
    start_test_runtime(tmp_dir, None, vcs.dry_run_vcs_provider())

  // 1. Three-way mechanical parity across all 17 ops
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
  assert app_http.handle_wisp(
      sim_get("/api/v1/loops", [#("host", "evil.example.com")]),
      ctx,
    ).status
    == 403
  assert app_http.handle_wisp(
      sim_get("/", [#("host", "evil.example.com")]),
      ctx,
    ).status
    == 403

  // 3. GET /mcp returns 405; full Streamable HTTP MCP handshake passes
  assert app_http.handle_wisp(sim_get("/mcp", []), ctx).status == 405
  let mcp_post = fn(body_str) {
    sim_post("/mcp", [#("content-type", "application/json")], body_str)
    |> app_http.handle_wisp(ctx)
  }
  assert mcp_post(
      "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{}}",
    ).status
    == 200
  let r_notif =
    mcp_post("{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}")
  assert r_notif.status == 202
  assert simulate.read_body(r_notif) == ""
  assert mcp_post(
      "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\",\"params\":{}}",
    ).status
    == 200
  let r_list =
    mcp_post(
      "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/list\",\"params\":{}}",
    )
  let assert Ok(mcp_names) =
    json.parse(
      simulate.read_body(r_list),
      decode.at(
        ["result", "tools"],
        decode.list(decode.at(["name"], decode.string)),
      ),
    )
  assert list.sort(mcp_names, string.compare) == expected_mcp_names

  // 4. Write security: text/plain (415), cross-origin (403), auth token (401/200)
  assert app_http.handle_wisp(
      sim_post("/api/v1/loops", [#("content-type", "text/plain")], "{}"),
      ctx,
    ).status
    == 415
  assert app_http.handle_wisp(
      sim_post(
        "/api/v1/loops",
        [
          #("content-type", "application/json"),
          #("host", "127.0.0.1:8080"),
          #("origin", "https://evil.example.com"),
        ],
        "{}",
      ),
      ctx,
    ).status
    == 403
  let authed_ctx = ops.Context(..ctx, auth_token: Some("secret-token-123"))
  assert app_http.handle_wisp(sim_get("/api/v1/loops", []), authed_ctx).status
    == 401
  assert app_http.handle_wisp(sim_get("/api/v1/health", []), authed_ctx).status
    == 200
  assert app_http.handle_wisp(
      sim_get("/api/v1/loops", [#("authorization", "Bearer secret-token-123")]),
      authed_ctx,
    ).status
    == 200

  // 5. Full 4-stage async E2E pipeline:
  //    advance with 0 signals rejected (409) -> signal -> suggest -> select -> approve (202)
  //    -> wait awaiting_pr_review (dry-run:// ref, never fake GitHub URL)
  //    -> pause -> record_merge -> resume (replays to reflecting) -> signal -> converge
  let create_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops",
        [
          #("content-type", "application/json"),
          #("origin", "http://127.0.0.1:8080"),
        ],
        "{\"name\":\"API Latency\",\"repo\":\"acme/api\",\"template\":\"latency\",\"metric_name\":\"api_p95_ms\",\"target_value\":200,\"baseline_value\":340,\"sandbox_driver\":\"local\"}",
      ),
      ctx,
    )
  assert create_resp.status == 201
  let assert Ok([saved]) = store.list_loops(st)

  // Cannot advance from Observing with 0 signals
  assert app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> saved.id <> "/advance",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    ).status
    == 409

  let r_sig =
    mcp_post(
      "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{\"name\":\"signal_ingest\",\"arguments\":{\"id\":\""
      <> saved.id
      <> "\",\"source\":\"probe\",\"summary\":\"p95 spike\",\"metric_value\":410,\"severity\":\"warn\"}}}",
    )
  assert r_sig.status == 200
  assert string.contains(simulate.read_body(r_sig), "\"isError\":false")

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

  let app_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> saved.id <> "/solutions/" <> sol_id <> "/approve",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  assert app_resp.status == 202
  let assert Ok(run_id) =
    json.parse(
      simulate.read_body(app_resp),
      decode.at(["run", "id"], decode.string),
    )
  let after_build = wait_for_stage(st, saved.id, AwaitingPrReview, 80)
  assert after_build.stage == AwaitingPrReview
  assert case after_build.active_pr_url {
    Some(u) -> string.starts_with(u, "dry-run://acme/api/")
    None -> False
  }

  assert app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> saved.id <> "/pause",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    ).status
    == 200

  assert app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> saved.id <> "/runs/" <> run_id <> "/merged",
        [#("content-type", "application/json")],
        "{\"commit_sha\":\"deadbeef42\"}",
      ),
      ctx,
    ).status
    == 200
  let assert Ok(still_paused) = store.get_loop(st, saved.id)
  assert still_paused.stage == Paused
  assert still_paused.pending_merge_sha == Some("deadbeef42")

  assert app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> saved.id <> "/resume",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    ).status
    == 200
  let assert Ok(replayed) = store.get_loop(st, saved.id)
  assert replayed.stage == Reflecting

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
  assert string.contains(ref_body, "\"metric_before\":410")
  assert string.contains(ref_body, "\"metric_after\":180")
  assert string.contains(ref_body, "\"verdict\":\"improved\"")

  // 6. Embedded asset ETag 304 check + smoke
  let index_resp = app_http.handle_wisp(sim_get("/", []), ctx)
  assert index_resp.status == 200
  let assert Ok(etag) = list.key_find(index_resp.headers, "etag")
  assert app_http.handle_wisp(sim_get("/", [#("if-none-match", etag)]), ctx).status
    == 304
  assert smoke.run("v2026.12.1")

  let _ = remove_dir_recursive(tmp_dir)
  Nil
}

pub fn l4es_pause_mid_build_tears_down_zero_leaked_instances_test() {
  let tmp_dir = "/tmp/open-loop-l4es-cancel-" <> random_hex(6)
  let live_dir = tmp_dir <> "/live_vms"
  let assert Ok(_) = ensure_dir(live_dir)
  let fake_ssh = tmp_dir <> "/stateful-ssh.sh"
  let script =
    "#!/bin/sh\n"
    <> "LIVE='"
    <> live_dir
    <> "'\n"
    <> "prev=''\n"
    <> "for arg in \"$@\"; do\n"
    <> "  if [ \"$prev\" = 'create' ]; then\n"
    <> "    touch \"$LIVE/$arg\"\n"
    <> "    exit 0\n"
    <> "  fi\n"
    <> "  if [ \"$prev\" = 'rm' ]; then\n"
    <> "    if [ -f \"$LIVE/fail_rm\" ]; then exit 9; fi\n"
    <> "    rm -f \"$LIVE/$arg\"\n"
    <> "    exit 0\n"
    <> "  fi\n"
    <> "  prev=\"$arg\"\n"
    <> "done\n"
    <> "case \"$*\" in\n"
    <> "  *\" true\") exit 0 ;;\n"
    <> "  *) sleep 5; exit 0 ;;\n"
    <> "esac\n"
  let assert Ok(_) = write_atomic(fake_ssh, <<script:utf8>>)
  let assert Ok(#(0, _)) = exec_argv("chmod", ["755", fake_ssh], "", [], 5000)

  let l4es_prov =
    sandbox.l4es_provider(L4esConfig(
      target_template: "{name}.demo@l4es.example.com",
      identity_file: None,
      known_hosts_file: None,
      ssh_executable: fake_ssh,
      cold_boot_retries: 1,
      cold_boot_retry_delay_ms: 5,
    ))
  let assert Ok(st) = store.open(tmp_dir)
  let assert Ok(hub_started) = events.start()
  let sup_name = process.new_name("test_l4es_cancel_" <> random_hex(4))
  let assert Ok(_) =
    factory_supervisor.worker_child(worker.start_supervised)
    |> factory_supervisor.named(sup_name)
    |> factory_supervisor.restart_strategy(supervision.Temporary)
    |> factory_supervisor.start
  let deps =
    worker.RuntimeDeps(
      store: st,
      hub: hub_started.data,
      resolve_sandbox: fn(_loop) { Ok(l4es_prov) },
      build_command: Some("sleep 5"),
      llm: llm.heuristic_provider(),
      vcs: vcs.dry_run_vcs_provider(),
    )
  let assert Ok(reg_started) = registry.start(deps, sup_name)
  let ctx =
    ops.Context(
      store: st,
      hub: hub_started.data,
      registry: reg_started.data,
      version: "v2026.12.1",
      auth_token: None,
      default_l4es_target: Some("{name}.demo@l4es.example.com"),
      default_sandbox_driver: "l4es",
    )

  let create_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops",
        [#("content-type", "application/json")],
        "{\"name\":\"L4ES Cancel\",\"repo\":\"acme/api\",\"metric_name\":\"p95\",\"target_value\":100,\"baseline_value\":300,\"sandbox_driver\":\"l4es\"}",
      ),
      ctx,
    )
  let assert Ok(loop_id) =
    json.parse(
      simulate.read_body(create_resp),
      decode.at(["loop", "id"], decode.string),
    )
  let _ =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> loop_id <> "/signals",
        [#("content-type", "application/json")],
        "{\"source\":\"probe\",\"summary\":\"slow\",\"metric_value\":310}",
      ),
      ctx,
    )
  let adv1 =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> loop_id <> "/advance",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  let assert Ok(sug_id) =
    json.parse(
      simulate.read_body(adv1),
      decode.at(["suggestion", "id"], decode.string),
    )
  let sel =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> loop_id <> "/suggestions/" <> sug_id <> "/select",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  let assert Ok(sol_id) =
    json.parse(
      simulate.read_body(sel),
      decode.at(["solution", "id"], decode.string),
    )
  let app_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> loop_id <> "/solutions/" <> sol_id <> "/approve",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  assert app_resp.status == 202

  // Wait until fake-SSH has provisioned the live L4ES microVM and entered exec
  process.sleep(150)

  // Pause mid-build: cooperative cancel kills SSH exec, then uncancellable rm --force tears down the VM!
  let pause_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/" <> loop_id <> "/pause",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    )
  assert pause_resp.status == 200
  let assert Ok(#(0, remaining_bits)) =
    exec_argv("ls", ["-A", live_dir], "", [], 5000)
  let assert Ok(remaining) = bit_array.to_string(remaining_bits)
  assert string.trim(remaining) == ""

  // Also verify teardown failure is surfaced (never silently swallowed) when work fails
  let assert Ok(_) = write_atomic(live_dir <> "/fail_rm", <<"1":utf8>>)
  let spec =
    SandboxSpec(
      sandbox_name: "ol-tdfail-c1-aaa",
      size: Some("standard"),
      repo: "acme/api",
      base_branch: "main",
      branch: "open-loop/tdfail-c1",
      coding_agent: "claude",
      solution_title: "Test teardown error",
      verification_plan: "true",
    )
  let assert Error(td_err) =
    sandbox.with_sandbox(l4es_prov, spec, fn(_h) { Error("work failed") })
  assert string.contains(td_err, "teardown failed")

  let _ = remove_dir_recursive(tmp_dir)
  Nil
}

pub fn autonomous_cadence_and_post_merge_fresh_sample_gate_test() {
  let tmp_dir = "/tmp/open-loop-cadence-" <> random_hex(6)

  // Seed an autonomous loop BEFORE starting registry -> registry init automatically boots it!
  let assert Ok(st0) = store.open(tmp_dir)
  let auto_loop =
    Loop(
      ..sample_loop(),
      id: "loop_auto_1",
      max_cycles: 1,
      cadence_ms: 40,
      sandbox: model.SandboxConfig(..model.default_sandbox(), driver: "local"),
    )
  let assert Ok(_) = store.put_loop(st0, auto_loop)
  let assert Ok(_) =
    store.put_signal(
      st0,
      Signal(
        id: "sig_auto_0",
        loop_id: "loop_auto_1",
        source: "probe",
        summary: "initial latency 460ms",
        metric_value: Some(460),
        severity: "warn",
        created_at_ms: 1001,
      ),
    )

  let #(st, _deps, ctx) =
    start_test_runtime(tmp_dir, None, vcs.dry_run_vcs_provider())

  // Calling Resume on an already-running autonomous loop returns 409 and MUST NOT break its tick chain!
  assert app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/loop_auto_1/resume",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    ).status
    == 409

  // Kill the running worker directly -> registry MUST respawn it automatically via RespawnLoop!
  let assert Ok(w0) = registry.worker_for(ctx.registry, "loop_auto_1")
  let assert Ok(w0_pid) = worker.owner_pid(w0)
  process.kill(w0_pid)

  // ZERO manual advance calls -> respawned worker autonomously drives Observing -> AwaitingPrReview!
  let awaiting = wait_for_stage(st, "loop_auto_1", AwaitingPrReview, 120)
  assert awaiting.stage == AwaitingPrReview
  let assert Ok([run]) = store.list_runs(st, "loop_auto_1")

  // Human merges PR -> enters Reflecting with post_merge_metric = None
  let mrg_resp =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/loop_auto_1/runs/" <> run.id <> "/merged",
        [#("content-type", "application/json")],
        "{\"commit_sha\":\"abcdef12\"}",
      ),
      ctx,
    )
  assert mrg_resp.status == 200

  // A signal WITHOUT a metric_value (e.g. HTTP 500 error spike) MUST NOT satisfy the post-merge gate
  let _ =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/loop_auto_1/signals",
        [#("content-type", "application/json")],
        "{\"source\":\"probe\",\"summary\":\"500 error spike\",\"severity\":\"critical\"}",
      ),
      ctx,
    )

  // Wait 120ms (3 ticks) WITHOUT a numeric post-merge signal: MUST hold in Reflecting with 0 reflections
  process.sleep(120)
  let assert Ok(held) = store.get_loop(st, "loop_auto_1")
  assert held.stage == Reflecting
  let assert Ok([]) = store.list_reflections(st, "loop_auto_1")

  // Ingest a fresh critical regression signal WITH metric_value (620 > 460 baseline toward 200 target)
  // on max_cycles=1 -> MUST satisfy Reflect, record Regressed verdict, and transition to terminal Exhausted!
  let _ =
    app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/loop_auto_1/signals",
        [#("content-type", "application/json")],
        "{\"source\":\"probe\",\"summary\":\"post-merge latency regression 620ms\",\"metric_value\":620,\"severity\":\"critical\"}",
      ),
      ctx,
    )
  let final_loop = wait_for_stage(st, "loop_auto_1", Exhausted, 80)
  assert final_loop.stage == Exhausted
  let assert Ok([ref]) = store.list_reflections(st, "loop_auto_1")
  assert ref.metric_after == 620
  assert ref.verdict == Regressed

  // Terminal Exhausted blocks both Resume and Pause (cannot bypass max_cycles!)
  assert app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/loop_auto_1/resume",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    ).status
    == 409
  assert app_http.handle_wisp(
      sim_post(
        "/api/v1/loops/loop_auto_1/pause",
        [#("content-type", "application/json")],
        "{}",
      ),
      ctx,
    ).status
    == 409

  let _ = remove_dir_recursive(tmp_dir)
  Nil
}

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String

@external(erlang, "open_loop_ffi", "ensure_dir")
fn ensure_dir(dir: String) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "write_atomic")
fn write_atomic(path: String, content: BitArray) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "read_file")
fn read_file_raw(path: String) -> Result(BitArray, dynamic)

@external(erlang, "open_loop_ffi", "remove_dir_recursive")
fn remove_dir_recursive(dir: String) -> Result(Nil, String)

@external(erlang, "open_loop_exec_ffi", "exec_argv")
fn exec_argv(
  executable: String,
  args: List(String),
  cwd: String,
  env: List(#(String, String)),
  timeout_ms: Int,
) -> Result(#(Int, BitArray), String)
