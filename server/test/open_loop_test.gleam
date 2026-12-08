import gleam/bytes_tree
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/http as ghttp
import gleam/http/request
import gleam/http/response
import gleam/int
import gleam/json
import gleam/list
import gleam/option.{None, Some}
import gleam/otp/static_supervisor as supervisor
import gleam/string
import gleeunit
import mist
import open_loop/events
import open_loop/http
import open_loop/model.{
  type Loop, AutoMerge, AwaitingPrReview, BuildFailed, Building,
  ContinueNextCycle, Converged, Custom, Exhausted, GoalConverged, Improved, Loop,
  ManualReview, MaxCyclesReached, Neutral, Observing, PauseRequested, Paused,
  Planning, PrClosedWithoutMerge, PrMerged, PrOpened, Reflecting, Regressed,
  ResumeRequested, SignalsReady, SolutionApproved, Suggesting,
  SuggestionSelected,
}
import open_loop/monoid
import open_loop/ops
import open_loop/registry
import open_loop/store
import open_loop/vcs
import open_loop/worker
import wisp/simulate

pub fn main() -> Nil {
  gleeunit.main()
}

fn sample_loop() -> Loop {
  Loop(
    id: "loop_test_1",
    name: "Checkout Conversion",
    repo: "acme/storefront",
    base_branch: "main",
    template: Custom,
    stage: Observing,
    paused_from: None,
    metric_name: "checkout_conversion_bps",
    metric_unit: "bps",
    target_value: 450,
    baseline_value: 320,
    current_value: 320,
    cycle: 1,
    max_cycles: 3,
    active_pr_url: None,
    active_pr_number: None,
    pending_merge_sha: None,
    post_merge_metric: None,
    cadence_ms: 0,
    merge_policy: AutoMerge,
    monoid: model.default_monoid_config(),
    monoid_chat: None,
    created_at_ms: 1000,
    updated_at_ms: 1000,
  )
}

fn start_test_ctx_full(
  auth_token: option.Option(String),
  allowed_hosts: List(String),
  monoid_client: monoid.MonoidClient,
  vcs_provider: vcs.VcsProvider,
) -> #(ops.Context, String) {
  let tmp_dir = "/tmp/open_loop_test_" <> random_hex(6)
  let store_name = process.new_name("ol_test_store_" <> random_hex(4))
  let hub_name = process.new_name("ol_test_hub_" <> random_hex(4))
  let sup_name = process.new_name("ol_test_sup_" <> random_hex(4))
  let reg_name = process.new_name("ol_test_reg_" <> random_hex(4))
  let st = store.from_name(store_name)
  let hub = events.from_name(hub_name)
  let reg = registry.from_name(reg_name)
  let deps =
    worker.RuntimeDeps(
      store: st,
      hub:,
      monoid: monoid_client,
      vcs: vcs_provider,
    )
  let assert Ok(_) =
    supervisor.new(supervisor.RestForOne)
    |> supervisor.add(store.supervised(tmp_dir, store_name))
    |> supervisor.add(events.supervised(hub_name))
    |> supervisor.add(registry.supervised(deps, sup_name, reg_name))
    |> supervisor.add(registry.worker_supervisor_spec(sup_name))
    |> supervisor.start
  let ctx =
    ops.Context(
      store: st,
      hub:,
      registry: reg,
      version: "0.2.0-test",
      auth_token:,
      allowed_hosts:,
      monoid_mode: monoid_client.name,
    )
  #(ctx, tmp_dir)
}

fn start_test_ctx_custom(
  auth_token: option.Option(String),
  monoid_client: monoid.MonoidClient,
  vcs_provider: vcs.VcsProvider,
) -> #(ops.Context, String) {
  start_test_ctx_full(auth_token, [], monoid_client, vcs_provider)
}

fn start_test_ctx(auth_token: option.Option(String)) -> #(ops.Context, String) {
  start_test_ctx_custom(
    auth_token,
    monoid.local_client(),
    vcs.dry_run_vcs_provider(),
  )
}

fn http_req(
  ctx: ops.Context,
  method: ghttp.Method,
  path: String,
  body: String,
  headers: List(#(String, String)),
) {
  let has_host = list.any(headers, fn(h) { string.lowercase(h.0) == "host" })
  let eff_headers = case has_host {
    True -> headers
    False -> [#("host", "127.0.0.1:8080"), ..headers]
  }
  let req =
    list.fold(
      eff_headers,
      simulate.request(method, path) |> simulate.string_body(body),
      fn(r, h) { request.set_header(r, h.0, h.1) },
    )
  http.handle_wisp(req, ctx)
}

fn json_headers() -> List(#(String, String)) {
  [#("content-type", "application/json")]
}

// --- 1. Domain invariants & validators ---------------------------------------

pub fn state_machine_lifecycle_and_pause_resume_test() {
  let l0 = sample_loop()
  assert model.merge_policy_from_string("") == Ok(AutoMerge)
  assert model.merge_policy_from_string("auto") == Ok(AutoMerge)
  assert model.merge_policy_from_string("manual") == Ok(ManualReview)
  assert model.merge_policy_from_string("bogus") != Ok(AutoMerge)

  let assert Ok(l1) = model.transition(l0, SignalsReady, 1001)
  assert l1.stage == Suggesting

  let assert Ok(l2) = model.transition(l1, SuggestionSelected, 1002)
  assert l2.stage == Planning

  let assert Ok(l3) = model.transition(l2, SolutionApproved, 1003)
  assert l3.stage == Building

  let assert Error(_) = model.transition(l3, GoalConverged, 1004)
  let assert Ok(l4) =
    model.transition(
      l3,
      PrOpened("https://github.com/acme/storefront/pull/9"),
      1005,
    )
  assert l4.stage == AwaitingPrReview

  // Pause preserves prior stage and records PR merge received while paused
  let assert Ok(paused) = model.transition(l4, PauseRequested, 1006)
  assert paused.stage == Paused
  assert paused.paused_from == Some(AwaitingPrReview)

  let assert Ok(paused_merged) =
    model.transition(paused, PrMerged("deadbeef1234"), 1007)
  let assert Ok(resumed) =
    model.transition(paused_merged, ResumeRequested, 1008)
  assert resumed.stage == Reflecting
  assert resumed.pending_merge_sha == Some("deadbeef1234")

  let assert Ok(next_cycle) = model.transition(resumed, ContinueNextCycle, 1009)
  assert next_cycle.stage == Observing
  assert next_cycle.cycle == 2

  // Exhausted & Converged cannot pause
  let assert Ok(ex) = model.transition(resumed, MaxCyclesReached, 1010)
  assert ex.stage == Exhausted
  let assert Error(_) = model.transition(ex, PauseRequested, 1011)

  let assert Ok(conv) = model.transition(resumed, GoalConverged, 1012)
  assert conv.stage == Converged
  let assert Error(_) = model.transition(conv, PauseRequested, 1013)

  // PrClosedWithoutMerge returns to Observing
  let assert Ok(reopened) = model.transition(l4, PrClosedWithoutMerge, 1014)
  assert reopened.stage == Observing
  assert reopened.active_pr_url == None

  // BuildFailed recovers to Observing
  let assert Ok(failed) =
    model.transition(l3, BuildFailed("dispatch error"), 1015)
  assert failed.stage == Observing
}

pub fn metric_verdict_and_validators_test() {
  assert model.evaluate_verdict(400, 280, 200) == Improved
  assert model.evaluate_verdict(400, 450, 200) == Regressed
  assert model.evaluate_verdict(400, 400, 200) == Neutral
  assert model.goal_reached(400, 200, 200) == True
  assert model.goal_reached(400, 210, 200) == False
  assert model.goal_reached(320, 460, 450) == True
  assert model.goal_reached(320, 410, 450) == False

  assert model.validate_repo("acme/storefront") == Ok("acme/storefront")
  assert model.validate_repo("../etc/passwd") != Ok("../etc/passwd")
  assert model.validate_branch_name("release/v1.2") == Ok("release/v1.2")
  assert model.validate_branch_name("-bad") != Ok("-bad")
  assert model.validate_commit_sha("A1B2c3d") == Ok("a1b2c3d")
  assert model.validate_commit_sha("not-hex!") != Ok("not-hex!")

  // PR URL / repo / number binding (P1-1)
  assert model.parse_pr_ref(
      "acme/storefront",
      "https://github.com/acme/storefront/pull/42",
      None,
    )
    == Ok(#("https://github.com/acme/storefront/pull/42", Some(42), False))
  assert model.parse_pr_ref(
      "acme/storefront",
      "https://github.com/other/repo/pull/42",
      Some(42),
    )
    != Ok(#("https://github.com/other/repo/pull/42", Some(42), False))
  assert model.parse_pr_ref(
      "acme/storefront",
      "https://github.com/acme/storefront/pull/42",
      Some(99),
    )
    != Ok(#("https://github.com/acme/storefront/pull/42", Some(99), False))
  assert model.parse_pr_ref(
      "acme/storefront",
      "dry-run://acme/storefront/pull/42",
      Some(42),
    )
    == Ok(#("dry-run://acme/storefront/pull/42", Some(42), True))
}

// --- 2. Monoid MCP client (1 Loop = 1 Chat, zero sandbox, zero LLM) ----------

pub fn monoid_mcp_client_live_http_roundtrip_test() {
  let recorder = process.new_subject()
  let handler = fn(req: request.Request(mist.Connection)) {
    let body = case mist.read_body(req, 65_536) {
      Ok(r) ->
        case string.inspect(r.body) {
          _ -> {
            let assert Ok(s) = bit_array_to_string(r.body)
            s
          }
        }
      Error(_) -> ""
    }
    let auth = request.get_header(req, "authorization")
    process.send(recorder, #(auth, body))
    let reply = case string.contains(body, "\"chat_create\"") {
      True ->
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"{\\\"chat\\\":\\\"https://monoid.example.com/chat/ol-42\\\"}\"}],\"isError\":false}}"
      False ->
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"ok\"}],\"isError\":false}}"
    }
    response.new(200)
    |> response.set_header("content-type", "application/json")
    |> response.set_body(mist.Bytes(bytes_tree.from_string(reply)))
  }

  let port = free_port()
  let assert Ok(_) =
    mist.new(handler)
    |> mist.bind("127.0.0.1")
    |> mist.port(port)
    |> mist.start

  let client =
    monoid.mcp_client(
      "http://127.0.0.1:" <> int.to_string(port) <> "/mcp",
      Some("monoid-secret"),
    )
  let loop =
    Loop(
      ..sample_loop(),
      monoid: model.MonoidChatConfig(
        station: Some("station-1"),
        runtime: Some("claude"),
        model: Some("claude-fable"),
        preset: Some("engineer"),
      ),
    )

  let assert Ok(chat_ref) =
    client.ensure_chat(loop, monoid.observe_prompt(loop))
  assert chat_ref == "https://monoid.example.com/chat/ol-42"

  let assert Ok(#(auth1, body1)) = process.receive(recorder, 2000)
  assert auth1 == Ok("Bearer monoid-secret")
  assert string.contains(body1, "\"chat_create\"")
  assert string.contains(body1, "\"open-loop-loop_test_1\"")
  assert string.contains(body1, "\"station\":\"station-1\"")
  assert string.contains(body1, "\"runtime\":\"claude\"")

  let assert Ok(Nil) = client.send_turn(chat_ref, "implement PR")
  let assert Ok(#(_, body2)) = process.receive(recorder, 2000)
  assert string.contains(body2, "\"session_send\"")
  assert string.contains(body2, "https://monoid.example.com/chat/ol-42")

  let assert Ok(Nil) = client.archive_chat(chat_ref)
  let assert Ok(#(_, body3)) = process.receive(recorder, 2000)
  assert string.contains(body3, "\"chat_archive\"")

  // Strict chat_ref parsing: empty/non-addressable responses must fail (P1-4)
  let assert Error(_) =
    monoid.parse_chat_ref(
      "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"\"}]}}",
    )
  let assert Error(_) =
    monoid.parse_chat_ref(
      "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"created\"}]}}",
    )
}

pub fn monoid_mcp_stateful_session_and_sse_test() {
  let handler = fn(req: request.Request(mist.Connection)) {
    let body = case mist.read_body(req, 65_536) {
      Ok(r) -> {
        let assert Ok(s) = bit_array_to_string(r.body)
        s
      }
      Error(_) -> ""
    }
    let sid = request.get_header(req, "mcp-session-id")
    case string.contains(body, "\"initialize\""), sid {
      True, _ ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_header("mcp-session-id", "sess-99")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"jsonrpc\":\"2.0\",\"id\":0,\"result\":{\"protocolVersion\":\"2025-03-26\"}}",
          )),
        )
      False, Ok("sess-99") ->
        case string.contains(body, "notifications/initialized") {
          True ->
            response.new(202)
            |> response.set_body(mist.Bytes(bytes_tree.new()))
          False -> {
            let sse =
              "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"{\\\"chat\\\":\\\"https://monoid.example.com/chat/sse-1\\\"}\"}]}}\n\n"
            response.new(200)
            |> response.set_header("content-type", "text/event-stream")
            |> response.set_body(mist.Bytes(bytes_tree.from_string(sse)))
          }
        }
      _, _ ->
        response.new(400)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string("{\"error\":\"missing session\"}")),
        )
    }
  }
  let port = free_port()
  let assert Ok(_) =
    mist.new(handler)
    |> mist.bind("127.0.0.1")
    |> mist.port(port)
    |> mist.start

  let client =
    monoid.mcp_client(
      "http://127.0.0.1:" <> int.to_string(port) <> "/mcp",
      None,
    )
  let loop = sample_loop()
  let assert Ok(chat_ref) = client.ensure_chat(loop, "hello")
  assert chat_ref == "https://monoid.example.com/chat/sse-1"
}

// --- 3. Full autonomous 1 Loop = 1 Monoid Chat pipeline + Auto-Merge ---------

pub fn full_autonomous_monoid_chat_and_auto_merge_test() {
  let events_sub = process.new_subject()
  let spy_monoid =
    monoid.MonoidClient(
      name: "monoid_mcp",
      ensure_chat: fn(loop, _prompt) {
        process.send(events_sub, "create:" <> loop.id)
        Ok("https://monoid.example.com/c/" <> loop.id)
      },
      send_turn: fn(chat_ref, prompt) {
        process.send(
          events_sub,
          "send:" <> chat_ref <> ":" <> string.slice(prompt, 0, 26),
        )
        Ok(Nil)
      },
      archive_chat: fn(chat_ref) {
        process.send(events_sub, "archive:" <> chat_ref)
        Ok(Nil)
      },
    )
  let #(ctx, _tmp) =
    start_test_ctx_custom(None, spy_monoid, vcs.dry_run_vcs_provider())

  // 1. Create loop (defaults to merge_policy="auto", zero sandbox, zero LLM)
  let c_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Checkout Conversion\",\"repo\":\"acme/storefront\",\"template\":\"custom\",\"metric_name\":\"checkout_conversion_bps\",\"metric_unit\":\"bps\",\"baseline_value\":320,\"target_value\":450,\"cadence_seconds\":1}",
      json_headers(),
    )
  assert c_resp.status == 201
  let c_body = simulate.read_body(c_resp)
  let assert Ok(loop_id) =
    json.parse(c_body, decode.at(["loop", "id"], decode.string))
  let assert Ok(policy) =
    json.parse(c_body, decode.at(["loop", "merge_policy"], decode.string))
  assert policy == "auto"

  // 2. First advance binds 1:1 Monoid chat and waits for agent signal/suggestion
  let adv0 =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert adv0.status == 200
  let adv0_body = simulate.read_body(adv0)
  assert string.contains(adv0_body, "awaiting_monoid_suggestion")
  assert string.contains(adv0_body, "https://monoid.example.com/c/" <> loop_id)
  let assert Ok(ev1) = process.receive(events_sub, 1000)
  assert ev1 == "create:" <> loop_id

  // 3. Monoid Agent ingests arbitrary multi-metric signal (extracts primary metric automatically)
  let sig1 =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/signals",
      "{\"summary\":\"Measured funnel conversion across 10k sessions\",\"metrics\":{\"checkout_conversion_bps\":325,\"cart_abandon_bps\":675,\"p95_ms\":210}}",
      json_headers(),
    )
  assert sig1.status == 201
  let sig1_body = simulate.read_body(sig1)
  let assert Ok(sig_val) =
    json.parse(sig1_body, decode.at(["signal", "metric_value"], decode.int))
  assert sig_val == 325
  let assert Ok(sig_src) =
    json.parse(sig1_body, decode.at(["signal", "source"], decode.string))
  assert sig_src == "agent"

  // 4. Monoid Agent submits root-cause Suggestion -> transitions Observing -> Suggesting
  let sug_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/suggestions",
      "{\"title\":\"Remove redundant shipping step on mobile checkout\",\"rationale\":\"31% drop-off occurs between address confirmation and payment method selection.\",\"expected_impact\":\"Lift conversion from 325 bps to 460+ bps\",\"confidence_pct\":88}",
      json_headers(),
    )
  assert sug_resp.status == 201
  let sug_body = simulate.read_body(sug_resp)
  let assert Ok(sug_stage) =
    json.parse(sug_body, decode.at(["loop", "stage"], decode.string))
  assert sug_stage == "suggesting"

  // 5. Monoid Agent submits concrete Solution Plan -> transitions Suggesting -> Planning
  let sol_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/solutions",
      "{\"title\":\"Inline express payment selector into checkout summary\",\"summary\":\"Collapse 2-step shipping/payment flow into single validated sheet.\",\"tradeoffs\":\"Requires feature-flag fallback for multi-address orders.\",\"files_scope\":[\"src/checkout/Summary.tsx\",\"tests/checkout.spec.ts\"],\"verification_plan\":\"Run checkout E2E suite and verify mobile funnel telemetry.\"}",
      json_headers(),
    )
  assert sol_resp.status == 201
  let sol_body = simulate.read_body(sol_resp)
  let assert Ok(sol_stage) =
    json.parse(sol_body, decode.at(["loop", "stage"], decode.string))
  assert sol_stage == "planning"

  // 6. Autonomous OTP advance (or tick) approves solution and dispatches BUILD to SAME Monoid Chat
  let adv_build =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert adv_build.status == 200
  let adv_build_body = simulate.read_body(adv_build)
  let assert Ok(run_id) =
    json.parse(adv_build_body, decode.at(["run", "id"], decode.string))
  let assert Ok(b_stage) =
    json.parse(adv_build_body, decode.at(["loop", "stage"], decode.string))
  assert b_stage == "building"

  // 7. Monoid Agent reports opened dry-run PR via `run_report_pr` -> transitions Building -> AwaitingPrReview
  let pr_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/pr",
      "{\"pr_url\":\"dry-run://acme/storefront/pull/42\",\"pr_number\":42,\"test_summary\":\"64 checkout E2E tests passed\"}",
      json_headers(),
    )
  assert pr_resp.status == 200
  let assert Ok(pr_stage) =
    json.parse(
      simulate.read_body(pr_resp),
      decode.at(["loop", "stage"], decode.string),
    )
  assert pr_stage == "awaiting_pr_review"

  // 8. Fully autonomous AUTO-MERGE: next advance squash-merges PR and enters Reflecting (0 manual merge!)
  let adv_merge =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert adv_merge.status == 200
  let merge_body = simulate.read_body(adv_merge)
  assert string.contains(merge_body, "pr_auto_merged")
  let assert Ok(ref_stage) =
    json.parse(merge_body, decode.at(["loop", "stage"], decode.string))
  assert ref_stage == "reflecting"

  // 9. Monoid Agent measures post-merge metric & submits Reflection -> Converged + chat_archive!
  let sig2 =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/signals",
      "{\"summary\":\"Post-merge conversion rose to 472 bps across 12k sessions\",\"metrics\":{\"checkout_conversion_bps\":472,\"cart_abandon_bps\":528}}",
      json_headers(),
    )
  assert sig2.status == 201

  let ref_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/reflections",
      "{\"learning\":\"Single-sheet checkout cut mobile drop-off by 147 bps with zero payment errors.\",\"next_action\":\"Target 450 bps exceeded (472 bps); loop converged.\"}",
      json_headers(),
    )
  assert ref_resp.status == 201
  let ref_body = simulate.read_body(ref_resp)
  let assert Ok(final_stage) =
    json.parse(ref_body, decode.at(["loop", "stage"], decode.string))
  assert final_stage == "converged"
  let assert Ok(verdict) =
    json.parse(ref_body, decode.at(["reflection", "verdict"], decode.string))
  assert verdict == "improved"

  // Confirm chat_archive was called once converged
  assert wait_for_event_prefix(
    events_sub,
    "archive:https://monoid.example.com/c/" <> loop_id,
    20,
  )
}

// --- 4. Opt-in manual merge + one-click merge (no SHA required) --------------

pub fn manual_merge_policy_and_one_click_merge_test() {
  let #(ctx, _tmp) = start_test_ctx(None)
  let c_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Security Audit\",\"repo\":\"acme/gateway\",\"template\":\"security\",\"metric_name\":\"open_vulns\",\"baseline_value\":5,\"target_value\":0,\"merge_policy\":\"manual\"}",
      json_headers(),
    )
  assert c_resp.status == 201
  let assert Ok(loop_id) =
    json.parse(
      simulate.read_body(c_resp),
      decode.at(["loop", "id"], decode.string),
    )

  let _ =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/suggestions",
      "{\"title\":\"Harden HSTS headers\",\"rationale\":\"5 missing HSTS routes\",\"expected_impact\":\"0 open findings\"}",
      json_headers(),
    )
  let _ =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/solutions",
      "{\"title\":\"Add HSTS middleware\",\"summary\":\"Enforce strict transport security\",\"verification_plan\":\"Run header audit\"}",
      json_headers(),
    )
  let adv =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  let assert Ok(run_id) =
    json.parse(simulate.read_body(adv), decode.at(["run", "id"], decode.string))
  let _ =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/pr",
      "{\"pr_url\":\"dry-run://acme/gateway/pull/7\",\"pr_number\":7}",
      json_headers(),
    )

  // Manual policy holds in AwaitingPrReview on advance
  let held =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert held.status == 200
  assert string.contains(simulate.read_body(held), "awaiting_manual_pr_merge")

  // One-click merge with EMPTY body and NO Content-Type header works!
  let mrg =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/merged",
      "",
      [],
    )
  assert mrg.status == 200
  let assert Ok(st) =
    json.parse(
      simulate.read_body(mrg),
      decode.at(["loop", "stage"], decode.string),
    )
  assert st == "reflecting"
}

// --- 5. HTTP ergonomics, CSRF/auth, OpenAPI 3.1, and MCP parity --------------

pub fn http_ergonomics_security_and_mcp_parity_test() {
  let #(ctx, _tmp) = start_test_ctx(Some("secret-tok"))

  // LAN / Tailscale / Docker Host headers are allowed (no over-defensive 403)
  let lan_ok =
    http_req(ctx, ghttp.Get, "/api/v1/health", "", [
      #("host", "open-loop.tailnet.ts.net:8080"),
      #("authorization", "Bearer secret-tok"),
    ])
  assert lan_ok.status == 200
  let h_body = simulate.read_body(lan_ok)
  assert string.contains(h_body, "\"auto_merge_default\":true")
  assert string.contains(h_body, "\"monoid_mode\":\"local\"")

  // Missing bearer token -> 401
  let unauth = http_req(ctx, ghttp.Get, "/api/v1/loops", "", [])
  assert unauth.status == 401

  // Non-empty text/plain POST -> 415 CSRF simple-request guard
  let csrf =
    http_req(ctx, ghttp.Post, "/api/v1/loops", "{\"name\":\"x\"}", [
      #("authorization", "Bearer secret-tok"),
      #("content-type", "text/plain"),
    ])
  assert csrf.status == 415

  // Cross-origin Origin header on mutation -> 403
  let xorig =
    http_req(ctx, ghttp.Post, "/api/v1/loops", "{}", [
      #("authorization", "Bearer secret-tok"),
      #("host", "127.0.0.1:8080"),
      #("origin", "https://evil.example.com"),
      #("content-type", "application/json"),
    ])
  assert xorig.status == 403

  // MCP tools/list exposes every agent callback tool projected from ops.gleam
  let mcp_tools =
    http_req(
      ctx,
      ghttp.Post,
      "/mcp",
      "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\",\"params\":{}}",
      [
        #("authorization", "Bearer secret-tok"),
        #("content-type", "application/json"),
      ],
    )
  assert mcp_tools.status == 200
  let tools_body = simulate.read_body(mcp_tools)
  assert string.contains(tools_body, "\"signal_ingest\"")
  assert string.contains(tools_body, "\"suggestion_create\"")
  assert string.contains(tools_body, "\"solution_create\"")
  assert string.contains(tools_body, "\"run_report_pr\"")
  assert string.contains(tools_body, "\"reflection_create\"")
  assert !string.contains(tools_body, "sandbox_driver")
  assert !string.contains(tools_body, "probe_url")

  // Strict optional parameter typing (P1-6): wrong types return 400 instead of silently becoming None
  let bad_opt =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Bad Opts\",\"repo\":\"acme/web\",\"merge_policy\":true}",
      [
        #("authorization", "Bearer secret-tok"),
        #("content-type", "application/json"),
      ],
    )
  assert bad_opt.status == 400

  // Exact 0-byte empty body exemption (P2-2): whitespace-only POST without JSON Content-Type returns 415
  let ws_csrf =
    http_req(ctx, ghttp.Post, "/api/v1/loops", "   ", [
      #("authorization", "Bearer secret-tok"),
      #("content-type", "text/plain"),
    ])
  assert ws_csrf.status == 415

  // Tokenless DNS-rebinding Host boundary + OPEN_LOOP_ALLOWED_HOSTS (P1-3)
  let #(local_ctx, _tmp2) =
    start_test_ctx_full(
      None,
      ["open-loop.lan"],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let evil_host =
    http_req(local_ctx, ghttp.Get, "/api/v1/health", "", [
      #("host", "evil.example.com:8080"),
    ])
  assert evil_host.status == 403
  let allowed_host =
    http_req(local_ctx, ghttp.Get, "/api/v1/health", "", [
      #("host", "open-loop.lan:8080"),
    ])
  assert allowed_host.status == 200
}

pub fn dry_run_vcs_refuses_fake_merge_on_real_pr_test() {
  let #(ctx, _tmp) = start_test_ctx(None)
  let c_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Real PR Guard\",\"repo\":\"acme/storefront\",\"metric_name\":\"p95_ms\",\"baseline_value\":100,\"target_value\":50}",
      json_headers(),
    )
  assert c_resp.status == 201
  let assert Ok(loop_id) =
    json.parse(
      simulate.read_body(c_resp),
      decode.at(["loop", "id"], decode.string),
    )
  let _ =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/suggestions",
      "{\"title\":\"Speed up query\",\"rationale\":\"missing index\",\"expected_impact\":\"-50ms\"}",
      json_headers(),
    )
  let _ =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/solutions",
      "{\"title\":\"Add index\",\"summary\":\"create index\",\"verification_plan\":\"bench\"}",
      json_headers(),
    )
  let adv =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  let assert Ok(run_id) =
    json.parse(simulate.read_body(adv), decode.at(["run", "id"], decode.string))

  // Mismatched repo PR URL is rejected with 400 (P1-1)
  let bad_pr =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/pr",
      "{\"pr_url\":\"https://github.com/other/repo/pull/42\"}",
      json_headers(),
    )
  assert bad_pr.status == 400

  // Real https:// PR URL without pr_number extracts #42 automatically
  let ok_pr =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/pr",
      "{\"pr_url\":\"https://github.com/acme/storefront/pull/42\"}",
      json_headers(),
    )
  assert ok_pr.status == 200

  // Without OPEN_LOOP_GITHUB_TOKEN, dry-run VCS MUST NOT fabricate a merge (P1-2)
  let adv_hold =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert adv_hold.status == 200
  assert string.contains(
    simulate.read_body(adv_hold),
    "awaiting_github_token_or_merge_sha",
  )

  // One-click merge without commit_sha returns 409 Conflict in dry-run mode on real PR
  let no_sha_merge =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/merged",
      "",
      [],
    )
  assert no_sha_merge.status == 409

  // Wrong-type commit_sha returns 400 (P1-6)
  let bad_sha_type =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/merged",
      "{\"commit_sha\":12345}",
      json_headers(),
    )
  assert bad_sha_type.status == 400
}

// --- 6. GitHub VCS auto-merge HTTP roundtrip ---------------------------------

pub fn github_vcs_auto_merge_roundtrip_test() {
  let req_sub = process.new_subject()
  let handler = fn(req: request.Request(mist.Connection)) {
    let body = case mist.read_body(req, 65_536) {
      Ok(r) -> {
        let assert Ok(s) = bit_array_to_string(r.body)
        s
      }
      Error(_) -> ""
    }
    process.send(req_sub, body)
    case req.method, request.path_segments(req) {
      ghttp.Put, ["repos", "acme", "web", "pulls", "11", "merge"] ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"merged\":true,\"sha\":\"0123456789abcdef0123456789abcdef01234567\"}",
          )),
        )
      ghttp.Put, ["repos", "acme", "web", "pulls", "12", "merge"] ->
        response.new(405)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"message\":\"Required status check is pending\"}",
          )),
        )
      _, _ ->
        response.new(404) |> response.set_body(mist.Bytes(bytes_tree.new()))
    }
  }
  let port = free_port()
  let assert Ok(_) =
    mist.new(handler)
    |> mist.bind("127.0.0.1")
    |> mist.port(port)
    |> mist.start

  let prov =
    vcs.github_provider("ghp_test", "http://127.0.0.1:" <> int.to_string(port))
  let assert Ok(vcs.MergeSucceeded(sha)) =
    prov.merge_pr("acme/web", Some(11), "Ship PR #11", Some("deadbeef1234"))
  assert sha == "0123456789abcdef0123456789abcdef01234567"
  let assert Ok(put_body) = process.receive(req_sub, 1000)
  assert string.contains(put_body, "\"sha\":\"deadbeef1234\"")

  let assert Ok(vcs.MergePending(reason)) =
    prov.merge_pr("acme/web", Some(12), "Ship PR #12", None)
  assert string.contains(reason, "pending")
}

fn wait_for_event_prefix(
  sub: process.Subject(String),
  prefix: String,
  tries: Int,
) -> Bool {
  case tries <= 0 {
    True -> False
    False ->
      case process.receive(sub, 500) {
        Ok(ev) ->
          case string.starts_with(ev, prefix) {
            True -> True
            False -> wait_for_event_prefix(sub, prefix, tries - 1)
          }
        Error(_) -> False
      }
  }
}

fn free_port() -> Int {
  let assert Ok(p) = free_port_erl()
  p
}

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String

@external(erlang, "gleam@bit_array", "to_string")
fn bit_array_to_string(bits: BitArray) -> Result(String, Nil)

@external(erlang, "open_loop_test_ffi", "free_port")
fn free_port_erl() -> Result(Int, Nil)
