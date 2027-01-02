import gleam/bit_array
import gleam/bytes_tree
import gleam/crypto
import gleam/dict
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/http as ghttp
import gleam/http/request
import gleam/http/response
import gleam/int
import gleam/json
import gleam/list
import gleam/option.{None, Some}
import gleam/otp/actor
import gleam/otp/static_supervisor as supervisor
import gleam/result
import gleam/string
import gleeunit
import mist
import open_loop/auth
import open_loop/broker/lease
import open_loop/broker/port as broker
import open_loop/connector
import open_loop/events
import open_loop/github_app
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
import open_loop/recommendations
import open_loop/registry
import open_loop/storage/local_fs
import open_loop/storage/loop_fence
import open_loop/storage/port as storage_port
import open_loop/storage/reclaimer
import open_loop/storage/s3
import open_loop/store
import open_loop/vcs
import open_loop/worker
import open_loop/workspace
import redis_mock
import s3_loopback
import wisp
import wisp/simulate

pub fn main() -> Nil {
  let assert Ok(_) = storage_port.start_cache()
  let assert Ok(_) = s3.start_transport()
  gleeunit.main()
}

pub fn exhausted_child_cas_returns_http_conflict_test() {
  let root = "/tmp/open_loop_test_" <> random_hex(6)
  let disk = local_fs.new(root)
  let contested =
    storage_port.Storage(..disk, put_if_match: fn(_, _, _) {
      Error(storage_port.PreconditionFailed)
    })
  let #(ctx, _) =
    start_test_replica(
      contested,
      broker.local(),
      5000,
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let loop = sample_loop()
  assert store.put_loop(ctx.store, loop) == Ok(loop)
  let response =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop.id <> "/suggestions",
      "{\"title\":\"Try A\",\"rationale\":\"r\",\"expected_impact\":\"-50\"}",
      json_headers(),
    )
  assert response.status == 409
  assert store.list_suggestions(ctx.store, loop.id) == Ok([])
  let _ = remove_dir_erl(root)
}

pub fn loop_api_responses_are_identical_after_reclamation_test() {
  let #(ctx, root) = start_test_ctx(None)
  let storage = local_fs.new(root)
  let loop = sample_loop()
  assert store.put_loop(ctx.store, loop) == Ok(loop)
  let old =
    model.Signal(
      "signal_gc",
      loop.id,
      "manual",
      "Observed",
      Some(1),
      dict.new(),
      "info",
      1,
    )
  let current = model.Signal(..old, metric_value: Some(2))
  assert store.put_signal(ctx.store, old) == Ok(old)
  assert store.put_signal(ctx.store, current) == Ok(current)

  let path = "/api/v1/loops/" <> loop.id
  let read = fn() {
    list.map(
      ["", "/signals", "/suggestions", "/solutions", "/runs", "/reflections"],
      fn(suffix) {
        let response = http_req(ctx, ghttp.Get, path <> suffix, "", [])
        assert response.status == 200
        simulate.read_body(response)
      },
    )
  }
  let before = read()
  let assert Ok([first, second]) =
    storage.list(loop_fence.version_directory(loop.id))
  let now =
    int.max(first.mtime_ms, second.mtime_ms)
    + loop_fence.reclamation_grace_ms()
    + 1
  let assert Ok(Some(plan)) = reclaimer.plan_loop(storage, loop.id, now)
  let assert Ok(#(_, 1)) = reclaimer.delete_batch(storage, plan)
  assert read() == before
  let _ = remove_dir_erl(root)
}

pub fn loop_reads_restart_after_snapshot_version_is_reclaimed_test() {
  list.each(["", "/signals"], fn(suffix) {
    let root = "/tmp/open_loop_test_" <> random_hex(6)
    let disk = local_fs.new(root)
    let assert Ok(writer) = store.start_with_storage(disk, None)
    let loop = sample_loop()
    let old =
      model.Signal(
        "signal_old",
        loop.id,
        "manual",
        "Observing",
        Some(1),
        dict.new(),
        "info",
        1,
      )
    let other = model.Signal(..old, id: "signal_other", summary: "Keep this")
    let current = model.Signal(..old, summary: "Refresh this")
    let updated = Loop(..loop, name: "Refreshed Loop")
    assert store.put_loop(writer, loop) == Ok(loop)
    assert store.put_signal(writer, old) == Ok(old)
    let dir = loop_fence.version_directory(loop.id)
    let assert Ok([old_version]) = disk.list(dir)
    assert store.put_signal(writer, other) == Ok(other)
    let reader = local_fs.new(root)
    let storage =
      storage_port.Storage(..reader, read_object: fn(path) {
        case path == old_version.path {
          True -> {
            // This callback runs after the request read the old root.
            assert store.replace_loop(writer, loop, updated, [
                store.signal_write(current),
              ])
              == Ok(updated)
            let now =
              old_version.mtime_ms + loop_fence.reclamation_grace_ms() + 1
            let assert Ok(Some(plan)) = reclaimer.plan_loop(disk, loop.id, now)
            let assert Ok(#(_, 1)) = reclaimer.delete_batch(disk, plan)
            Nil
          }
          False -> Nil
        }
        reader.read_object(path)
      })
    let #(ctx, pid) =
      start_test_replica(
        storage,
        broker.local(),
        5000,
        None,
        [],
        monoid.local_client(),
        vcs.dry_run_vcs_provider(),
      )
    let reply =
      http_req(ctx, ghttp.Get, "/api/v1/loops/" <> loop.id <> suffix, "", [])
    assert reply.status == 200
    let body = simulate.read_body(reply)
    assert json.parse(
        body,
        decode.at(["signals"], decode.list(model.signal_decoder())),
      )
      == Ok([current, other])
    case suffix {
      "" -> {
        assert json.parse(body, decode.at(["loop"], model.loop_decoder()))
          == Ok(updated)
      }
      _ -> Nil
    }
    stop_replica(pid)
    let _ = remove_dir_erl(root)
  })
}

pub fn signal_api_restages_after_reclamation_without_losing_lease_test() {
  let #(server, endpoint) = s3_loopback.start(100)
  let #(redis, port) = redis_mock.start(["fixture", "fixture:password"])
  let client = redis_mock.broker_on(port, "reclaim-write")
  let backend = s3_loopback.storage(endpoint, "reclaim-write")
  let loop = sample_loop()
  let dir = loop_fence.version_directory(loop.id)
  let old_path = dir <> "/orphan.json"
  let assert Ok(_) = backend.put_if_none_match(old_path, <<>>)
  let storage =
    storage_port.Storage(..backend, put_if_match: fn(path, etag, bytes) {
      let assert Ok(updated) = loop_fence.parse_root(bytes)
      case dict.is_empty(updated.children), updated.version_fence {
        False, None -> {
          let assert Ok([first, second]) = backend.list(dir)
          let now =
            int.max(first.mtime_ms, second.mtime_ms)
            + loop_fence.reclamation_grace_ms()
            + 1
          let assert Ok(Some(plan)) = reclaimer.plan_loop(backend, loop.id, now)
          let assert Ok(#(_, 2)) = reclaimer.delete_batch(backend, plan)
          Nil
        }
        _, _ -> Nil
      }
      backend.put_if_match(path, etag, bytes)
    })
  let #(ctx, pid) =
    start_test_replica(
      storage,
      client,
      5000,
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  assert store.put_loop(ctx.store, loop) == Ok(loop)
  let assert Ok(_) = registry.worker_for(ctx.registry, loop.id)
  let lease_key = "lease:loop:" <> loop.id
  let assert Ok(Some(token)) = broker.kv_get(client, lease_key)
  let response =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop.id <> "/signals",
      json.object([
        #("summary", json.string("Reported once")),
        #("metric_value", json.int(42)),
      ])
        |> json.to_string,
      json_headers(),
    )
  assert response.status == 201
  let assert Ok([signal]) = store.list_signals(ctx.store, loop.id)
  assert signal.summary == "Reported once"
  assert broker.kv_get(client, lease_key) == Ok(Some(token))
  let assert Ok([_]) = backend.list(dir)
  assert backend.read_object(old_path) == Error(storage_port.NotFound)
  stop_replica(pid)
  broker.stop(client)
  redis_mock.stop(redis)
  s3_loopback.stop(server)
}

fn sample_loop() -> Loop {
  Loop(
    schema_version: model.current_schema_version,
    id: "loop_test_1",
    workspace_id: workspace.local_workspace_id,
    name: "Checkout Conversion",
    instructions: "",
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
    metrics: [
      model.LoopMetric(
        name: "checkout_conversion_bps",
        unit: "bps",
        baseline_value: 320,
        target_value: 450,
        current_value: 320,
        direction: model.HigherIsBetter,
        role: model.Goal,
      ),
    ],
    cycle: 1,
    max_cycles: 3,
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
}

fn start_test_ctx_full(
  auth_token: option.Option(String),
  allowed_hosts: List(String),
  monoid_client: monoid.MonoidClient,
  vcs_provider: vcs.VcsProvider,
) -> #(ops.Context, String) {
  let tmp_dir = "/tmp/open_loop_test_" <> random_hex(6)
  let #(context, _) =
    start_test_replica(
      local_fs.new(tmp_dir),
      broker.local(),
      5000,
      auth_token,
      allowed_hosts,
      monoid_client,
      vcs_provider,
    )
  #(context, tmp_dir)
}

fn start_test_replica(
  storage: storage_port.Storage,
  broker: broker.Broker,
  scan_ms: Int,
  auth_token: option.Option(String),
  allowed_hosts: List(String),
  monoid_client: monoid.MonoidClient,
  vcs_provider: vcs.VcsProvider,
) -> #(ops.Context, process.Pid) {
  let ws_name = process.new_name("ol_test_ws_" <> random_hex(4))
  let hub_name = process.new_name("ol_test_hub_" <> random_hex(4))
  let conn_name = process.new_name("ol_test_conn_" <> random_hex(4))
  let sup_name = process.new_name("ol_test_sup_" <> random_hex(4))
  let reg_name = process.new_name("ol_test_reg_" <> random_hex(4))
  let rec_name = process.new_name("open_loop_recommendations" <> random_hex(4))
  let assert Ok(st) = store.start_with_storage(storage, None)
  let ws_store = workspace.from_name(ws_name)
  let hub = events.from_name(hub_name)
  let conn_hub = connector.from_name_with_broker(conn_name, broker)
  let reg = registry.from_name_with_broker(reg_name, broker)
  let deps =
    worker.RuntimeDeps(
      store: st,
      hub:,
      monoid: monoid_client,
      vcs: vcs_provider,
    )
  let assert Ok(root) =
    supervisor.new(supervisor.RestForOne)
    |> supervisor.add(workspace.supervised_with_storage(storage, ws_name))
    |> supervisor.add(events.supervised_with_broker(hub_name, broker))
    |> supervisor.add(connector.supervised_with_broker(
      storage,
      conn_name,
      broker,
    ))
    |> supervisor.add(recommendations.supervised(
      rec_name,
      storage,
      monoid_client.archive_chat,
    ))
    |> supervisor.add(registry.supervised_with_broker(
      deps,
      sup_name,
      reg_name,
      broker,
      scan_ms,
    ))
    |> supervisor.add(registry.worker_supervisor_spec(sup_name))
    |> supervisor.start
  let ctx =
    ops.Context(
      broker:,
      store: st,
      hub:,
      registry: reg,
      connector: conn_hub,
      workspaces: ws_store,
      version: "0.2.0-test",
      auth: auth.token_only(auth_token),
      allowed_hosts:,
      monoid_mode: monoid_client.name,
      monoid: monoid_client,
      recommendations: recommendations.from_name(rec_name),
      vcs_mode: vcs_provider.name,
      github_app: None,
      can_merge_repo: vcs_provider.can_merge_repo,
      actor: auth.LocalAdmin,
      active_workspace: None,
    )
  #(ctx, root.pid)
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

  // PR URL / origin / userinfo / repo / number binding (P1-1 & P2-1)
  assert model.parse_pr_ref(
      "acme/storefront",
      "https://github.com/acme/storefront/pull/42?tab=files#diff",
      None,
    )
    == Ok(#(
      "https://github.com/acme/storefront/pull/42",
      Some(42),
      False,
      "https://github.com",
    ))
  assert case
    model.parse_pr_ref(
      "acme/storefront",
      "https://evil@github.com/acme/storefront/pull/42",
      Some(42),
    )
  {
    Error(_) -> True
    Ok(_) -> False
  }
  assert model.parse_pr_ref(
      "acme/storefront",
      "https://github.com/other/repo/pull/42",
      Some(42),
    )
    != Ok(#(
      "https://github.com/other/repo/pull/42",
      Some(42),
      False,
      "https://github.com",
    ))
  assert model.parse_pr_ref(
      "acme/storefront",
      "https://github.com/acme/storefront/pull/42",
      Some(99),
    )
    != Ok(#(
      "https://github.com/acme/storefront/pull/42",
      Some(99),
      False,
      "https://github.com",
    ))
  assert model.parse_pr_ref(
      "acme/storefront",
      "dry-run://acme/storefront/pull/42",
      Some(42),
    )
    == Ok(#("dry-run://acme/storefront/pull/42", Some(42), True, "dry-run"))

  // Monoid chat title stays within Monoid's 120-character cap (P2-3)
  let long_name = string.repeat("a", 120)
  assert string.length(monoid.chat_title(long_name)) == 120
}

// --- 2. Monoid MCP client (1 Loop = 1 Chat, zero sandbox, zero LLM) ----------

pub fn monoid_mcp_client_live_http_roundtrip_test() {
  let recorder = process.new_subject()
  let handler = fn(req: request.Request(mist.Connection)) {
    let body = case mist.read_body(req, 65_536) {
      Ok(r) -> {
        let assert Ok(s) = bit_array_to_string(r.body)
        s
      }
      Error(_) -> ""
    }
    let auth = request.get_header(req, "authorization")
    let sid = request.get_header(req, "mcp-session-id")
    let req_id =
      json.parse(body, decode.at(["id"], decode.int))
      |> fn(res) {
        case res {
          Ok(n) -> n
          Error(_) -> 1
        }
      }
    case string.contains(body, "\"initialize\"") {
      True ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_header("mcp-session-id", "sess-live-1")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"jsonrpc\":\"2.0\",\"id\":"
            <> int.to_string(req_id)
            <> ",\"result\":{\"protocolVersion\":\"2025-03-26\"}}",
          )),
        )
      False ->
        case string.contains(body, "notifications/initialized") {
          True ->
            response.new(202)
            |> response.set_body(mist.Bytes(bytes_tree.new()))
          False -> {
            process.send(recorder, #(auth, sid, body))
            let reply = case string.contains(body, "\"chat_create\"") {
              True ->
                "{\"jsonrpc\":\"2.0\",\"id\":"
                <> int.to_string(req_id)
                <> ",\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"{\\\"chat\\\":\\\"https://monoid.example.com/chat/ol-42\\\"}\"}],\"isError\":false}}"
              False ->
                "{\"jsonrpc\":\"2.0\",\"id\":"
                <> int.to_string(req_id)
                <> ",\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"ok\"}],\"isError\":false}}"
            }
            response.new(200)
            |> response.set_header("content-type", "application/json")
            |> response.set_body(mist.Bytes(bytes_tree.from_string(reply)))
          }
        }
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

  let assert Ok(#(chat_ref, chat_url)) =
    client.ensure_chat(loop, monoid.observe_prompt(loop))
  assert chat_ref == "https://monoid.example.com/chat/ol-42"
  assert chat_url == Some("https://monoid.example.com/chat/ol-42")

  let assert Ok(#(auth1, sid1, body1)) = process.receive(recorder, 2000)
  assert auth1 == Ok("Bearer monoid-secret")
  assert sid1 == Ok("sess-live-1")
  assert string.contains(body1, "\"chat_create\"")
  assert string.contains(body1, "\"open-loop-loop_test_1\"")
  assert string.contains(body1, "\"station\":\"station-1\"")
  assert string.contains(body1, "\"runtime\":\"claude\"")

  // Reuses negotiated Mcp-Session-Id without re-initializing
  let assert Ok(Nil) = client.send_turn(chat_ref, "implement PR")
  let assert Ok(#(_, sid2, body2)) = process.receive(recorder, 2000)
  assert sid2 == Ok("sess-live-1")
  assert string.contains(body2, "\"session_send\"")
  assert string.contains(body2, "https://monoid.example.com/chat/ol-42")

  let assert Ok(Nil) = client.archive_chat(chat_ref)
  let assert Ok(#(_, sid3, body3)) = process.receive(recorder, 2000)
  assert sid3 == Ok("sess-live-1")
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
  // Verify: initialize-first, multi-event SSE matching request id (ignoring notifications & other ids),
  // AND automatic re-init recovery on HTTP 200 JSON-RPC "session not initialized" error (P1-4).
  let init_count_sub = process.new_subject()
  let handler = fn(req: request.Request(mist.Connection)) {
    let body = case mist.read_body(req, 65_536) {
      Ok(r) -> {
        let assert Ok(s) = bit_array_to_string(r.body)
        s
      }
      Error(_) -> ""
    }
    let sid = request.get_header(req, "mcp-session-id")
    let req_id = case json.parse(body, decode.at(["id"], decode.int)) {
      Ok(n) -> n
      Error(_) -> 1
    }
    case string.contains(body, "\"initialize\""), sid {
      True, _ -> {
        process.send(init_count_sub, req_id)
        let new_sid = case req_id == 1 {
          True -> "sess-old"
          False -> "sess-fresh"
        }
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_header("mcp-session-id", new_sid)
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"jsonrpc\":\"2.0\",\"id\":"
            <> int.to_string(req_id)
            <> ",\"result\":{\"protocolVersion\":\"2025-03-26\"}}",
          )),
        )
      }
      False, Ok("sess-old") ->
        case string.contains(body, "notifications/initialized") {
          True ->
            response.new(202)
            |> response.set_body(mist.Bytes(bytes_tree.new()))
          False ->
            // Simulate server returning HTTP 200 JSON-RPC error when session expired/not initialized
            response.new(200)
            |> response.set_header("content-type", "application/json")
            |> response.set_body(
              mist.Bytes(bytes_tree.from_string(
                "{\"jsonrpc\":\"2.0\",\"id\":"
                <> int.to_string(req_id)
                <> ",\"error\":{\"code\":-32000,\"message\":\"Session not initialized\"}}",
              )),
            )
        }
      False, Ok("sess-fresh") ->
        case string.contains(body, "notifications/initialized") {
          True ->
            response.new(202)
            |> response.set_body(mist.Bytes(bytes_tree.new()))
          False -> {
            // Multi-event SSE: notification + unrelated id + matching req_id
            let sse =
              "event: message\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{}}\n\n"
              <> "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":"
              <> int.to_string(req_id)
              <> ",\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"{\\\"chat\\\":\\\"https://monoid.example.com/chat/sse-1\\\"}\"}]}}\n\n"
              <> "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":9999,\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"wrong\"}]}}\n\n"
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
  let assert Ok(#(chat_ref, chat_url)) = client.ensure_chat(loop, "hello")
  assert chat_ref == "https://monoid.example.com/chat/sse-1"
  assert chat_url == Some("https://monoid.example.com/chat/sse-1")
  let assert Ok(1) = process.receive(init_count_sub, 1000)
  let assert Ok(_) = process.receive(init_count_sub, 1000)
}

// --- 3. Full autonomous 1 Loop = 1 Monoid Chat pipeline + Auto-Merge ---------

pub fn full_autonomous_monoid_chat_and_auto_merge_test() {
  let events_sub = process.new_subject()
  let spy_monoid =
    monoid.MonoidClient(
      name: "monoid_mcp",
      ensure_chat: fn(loop, _prompt) {
        process.send(events_sub, "create:" <> loop.id)
        let u = "https://monoid.example.com/c/" <> loop.id
        Ok(#(u, Some(u)))
      },
      create_chat: fn(_, _, _, _) { Error("offline") },
      resolve_chat_url: fn(loop) {
        Ok(model.sanitize_http_url(loop.monoid_chat))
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

  let long_text = string.repeat("Details from the benchmark. ", 100) <> "Done."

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
  assert json.parse(c_body, decode.at(["loop", "merge_method"], decode.string))
    == Ok("squash")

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
      "{\"summary\":\""
        <> long_text
        <> "\",\"metrics\":{\"checkout_conversion_bps\":325,\"cart_abandon_bps\":675,\"p95_ms\":210}}",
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
  assert json.parse(sig1_body, decode.at(["signal", "summary"], decode.string))
    == Ok(long_text)

  let over_limit =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/signals",
      "{\"summary\":\"" <> string.repeat("x", 65_537) <> "\"}",
      json_headers(),
    )
  assert over_limit.status == 400
  assert string.contains(
    simulate.read_body(over_limit),
    "field exceeds max length (actual 65537, max 65536): summary",
  )

  // 4. Monoid Agent submits root-cause Suggestion -> transitions Observing -> Suggesting
  let sug_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/suggestions",
      "{\"title\":\"Remove redundant shipping step on mobile checkout\",\"rationale\":\""
        <> long_text
        <> "\",\"expected_impact\":\""
        <> long_text
        <> "\",\"confidence_pct\":88}",
      json_headers(),
    )
  assert sug_resp.status == 201
  let sug_body = simulate.read_body(sug_resp)
  let assert Ok(sug_stage) =
    json.parse(sug_body, decode.at(["loop", "stage"], decode.string))
  assert sug_stage == "suggesting"
  assert json.parse(
      sug_body,
      decode.at(["suggestion", "rationale"], decode.string),
    )
    == Ok(long_text)
  assert json.parse(
      sug_body,
      decode.at(["suggestion", "expected_impact"], decode.string),
    )
    == Ok(long_text)

  // 5. Monoid Agent submits concrete Solution Plan -> transitions Suggesting -> Planning
  let sol_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/solutions",
      "{\"title\":\"Inline express payment selector into checkout summary\",\"summary\":\""
        <> long_text
        <> "\",\"tradeoffs\":\""
        <> long_text
        <> "\",\"files_scope\":[\"src/checkout/Summary.tsx\",\"tests/checkout.spec.ts\"],\"verification_plan\":\""
        <> long_text
        <> "\"}",
      json_headers(),
    )
  assert sol_resp.status == 201
  let sol_body = simulate.read_body(sol_resp)
  let assert Ok(sol_stage) =
    json.parse(sol_body, decode.at(["loop", "stage"], decode.string))
  assert sol_stage == "planning"
  assert json.parse(sol_body, decode.at(["solution", "summary"], decode.string))
    == Ok(long_text)
  assert json.parse(
      sol_body,
      decode.at(["solution", "tradeoffs"], decode.string),
    )
    == Ok(long_text)
  assert json.parse(
      sol_body,
      decode.at(["solution", "verification_plan"], decode.string),
    )
    == Ok(long_text)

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
      "{\"pr_url\":\"dry-run://acme/storefront/pull/42\",\"pr_number\":42,\"test_summary\":\""
        <> long_text
        <> "\",\"log_excerpt\":\""
        <> string.repeat("x", 16_385)
        <> "\"}",
      json_headers(),
    )
  assert pr_resp.status == 200
  let assert Ok(pr_stage) =
    json.parse(
      simulate.read_body(pr_resp),
      decode.at(["loop", "stage"], decode.string),
    )
  assert pr_stage == "awaiting_pr_review"
  let pr_body = simulate.read_body(pr_resp)
  assert json.parse(pr_body, decode.at(["run", "test_summary"], decode.string))
    == Ok(long_text)
  assert json.parse(pr_body, decode.at(["run", "log_excerpt"], decode.string))
    == Ok(string.repeat("x", 16_384))

  // 8. A scheduled tick or advance auto-merges the PR and enters Reflecting.
  let adv_merge =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert adv_merge.status == 200
  let merge_body = simulate.read_body(adv_merge)
  let assert Ok(ref_stage) =
    json.parse(merge_body, decode.at(["loop", "stage"], decode.string))
  assert ref_stage == "reflecting"
  let assert Ok([merged]) = store.list_runs(ctx.store, loop_id)
  assert merged.id == run_id
  assert merged.status == "merged"
  let assert Some(_) = merged.merge_commit_sha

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
      "{\"learning\":\""
        <> long_text
        <> "\",\"next_action\":\""
        <> long_text
        <> "\"}",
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
  assert json.parse(
      ref_body,
      decode.at(["reflection", "learning"], decode.string),
    )
    == Ok(long_text)
  assert json.parse(
      ref_body,
      decode.at(["reflection", "next_action"], decode.string),
    )
    == Ok(long_text)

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

  // Manual policy holds in AwaitingPrReview on advance and persists awaiting_human_review wait (P1-1)
  let held =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert held.status == 200
  let held_body = simulate.read_body(held)
  assert string.contains(held_body, "awaiting_manual_pr_merge")
  assert json.parse(
      held_body,
      decode.at(["loop", "wait", "code"], decode.string),
    )
    == Ok("awaiting_human_review")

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

  // Reflecting advance sets awaiting_post_merge_signal wait; ingesting required metric clears it (P2-1)
  let refl_adv =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert refl_adv.status == 200
  assert json.parse(
      simulate.read_body(refl_adv),
      decode.at(["loop", "wait", "code"], decode.string),
    )
    == Ok("awaiting_post_merge_signal")
  let post_sig =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/signals",
      "{\"summary\":\"Post-merge scan\",\"metrics\":{\"open_vulns\":0}}",
      json_headers(),
    )
  assert post_sig.status == 201
  let assert Ok(after_sig) = store.get_loop(ctx.store, loop_id)
  assert after_sig.wait == None
}

// --- 5. HTTP ergonomics, CSRF/auth, OpenAPI 3.1, and MCP parity --------------

pub fn mcp_single_request_contract_test() {
  let #(ctx, _) = start_test_ctx(None)
  let call =
    "{\"jsonrpc\":\"2.0\",\"method\":\"tools/call\",\"params\":{\"name\":\"loop_create\"}}"
  assert ops.handle_mcp_request(ctx, call) == ops.McpAccepted
  let assert ops.McpJson(400, _) =
    ops.handle_mcp_request(ctx, "[" <> call <> "]")
  let assert ops.McpJson(200, init) =
    ops.handle_mcp_request(
      ctx,
      "{\"jsonrpc\":\"2.0\",\"method\":\"initialize\",\"id\":\"abc\"}",
    )
  assert json.parse(
      json.to_string(init),
      decode.at(["result", "protocolVersion"], decode.string),
    )
    == Ok("2025-03-26")
  let assert ops.McpJson(200, unknown) =
    ops.handle_mcp_request(
      ctx,
      "{\"jsonrpc\":\"2.0\",\"method\":\"tools/call\",\"params\":{\"name\":\"unknown\"},\"id\":1}",
    )
  assert json.parse(
      json.to_string(unknown),
      decode.at(["error", "code"], decode.int),
    )
    == Ok(-32_601)
}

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
  assert string.contains(h_body, "\"vcs_mode\":\"dry_run\"")
  assert string.contains(h_body, "\"auto_merge_default\":false")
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

  // Strict optional parameter typing (P1-6 & P2-2): include all required fields so merge_policy is actually tested
  let bad_opt =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Bad Opts\",\"repo\":\"acme/web\",\"metric_name\":\"p95_ms\",\"baseline_value\":200,\"target_value\":100,\"merge_policy\":true}",
      [
        #("authorization", "Bearer secret-tok"),
        #("content-type", "application/json"),
      ],
    )
  assert bad_opt.status == 400
  assert string.contains(simulate.read_body(bad_opt), "merge_policy")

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
    "awaiting_github_integration",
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

  // Wrong-type AND explicit null commit_sha both return 400 (P1-6 & P2-2)
  let bad_sha_type =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/merged",
      "{\"commit_sha\":12345}",
      json_headers(),
    )
  assert bad_sha_type.status == 400

  let null_sha =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/merged",
      "{\"commit_sha\":null}",
      json_headers(),
    )
  assert null_sha.status == 400
}

pub fn github_pr_binding_checks_and_reentrant_approval_test() {
  let verified_sha = "abc1234deadbeef0000000000000000000000000"
  let drifted_sha = "fffffffffffffff1111111111111111111111111"
  let state_actor_res = process.new_subject()
  let _ = state_actor_res
  // Start a mock GitHub VCS that enforces head_ref, base_ref, head_sha, check-runs, and pinned sha on merge.
  let gh_handler = fn(req: request.Request(mist.Connection)) {
    case req.method, request.path_segments(req) {
      ghttp.Get, ["repos", "acme", "storefront", "pulls", "42"] ->
        // Head branch matches open-loop/<loop_id>-c1; check header/query not needed — read loop branch from PR 42 vs 43
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"state\":\"open\",\"merged\":false,\"draft\":false,\"mergeable\":true,\"head\":{\"sha\":\""
            <> verified_sha
            <> "\",\"ref\":\"wrong-branch\",\"repo\":{\"full_name\":\"acme/storefront\"}},\"base\":{\"ref\":\"main\",\"repo\":{\"full_name\":\"acme/storefront\"}}}",
          )),
        )
      ghttp.Get, ["repos", "acme", "storefront", "commits", sha, "check-runs"]
      ->
        case sha == verified_sha {
          True ->
            response.new(200)
            |> response.set_header("content-type", "application/json")
            |> response.set_body(
              mist.Bytes(bytes_tree.from_string(
                "{\"check_runs\":[{\"name\":\"ci\",\"status\":\"completed\",\"conclusion\":\"success\"}]}",
              )),
            )
          False ->
            response.new(200)
            |> response.set_header("content-type", "application/json")
            |> response.set_body(
              mist.Bytes(bytes_tree.from_string(
                "{\"check_runs\":[{\"name\":\"ci\",\"status\":\"in_progress\",\"conclusion\":null}]}",
              )),
            )
        }
      ghttp.Get, ["repos", "acme", "storefront", "commits", _, "status"] ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"state\":\"success\",\"total_count\":1}",
          )),
        )
      _, _ ->
        response.new(404) |> response.set_body(mist.Bytes(bytes_tree.new()))
    }
  }
  let gh_port = free_port()
  let assert Ok(_) =
    mist.new(gh_handler)
    |> mist.bind("127.0.0.1")
    |> mist.port(gh_port)
    |> mist.start
  let gh_prov =
    vcs.github_provider(
      "ghp_test",
      "http://127.0.0.1:" <> int.to_string(gh_port),
    )

  // Verify GitHub check-runs parser handles passed, pending, and failed checks (P1-1)
  assert gh_prov.get_checks_status("ws_local", "acme/storefront", verified_sha)
    == Ok(vcs.ChecksPassed)
  assert case
    gh_prov.get_checks_status("ws_local", "acme/storefront", drifted_sha)
  {
    Ok(vcs.ChecksPending(_)) -> True
    _ -> False
  }
  assert case
    vcs.parse_github_check_runs(
      "{\"check_runs\":[{\"name\":\"test\",\"status\":\"completed\",\"conclusion\":\"failure\"}]}",
    )
  {
    Ok(vcs.ChecksFailed(_)) -> True
    _ -> False
  }

  let #(ctx, _tmp) = start_test_ctx_custom(None, monoid.local_client(), gh_prov)
  let c_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"GH Guard\",\"repo\":\"acme/storefront\",\"metric_name\":\"p95_ms\",\"baseline_value\":200,\"target_value\":100}",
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
      "{\"title\":\"Opt\",\"rationale\":\"slow\",\"expected_impact\":\"-100ms\"}",
      json_headers(),
    )
  let sol_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/solutions",
      "{\"title\":\"Cache\",\"summary\":\"add cache\",\"verification_plan\":\"bench\"}",
      json_headers(),
    )
  assert sol_resp.status == 201
  let assert Ok(sol_id) =
    json.parse(
      simulate.read_body(sol_resp),
      decode.at(["solution", "id"], decode.string),
    )

  // Simulate crash right after marking solution "approved" while loop is still in Planning (P1-3)
  let assert Ok(sols) = store.list_solutions(ctx.store, loop_id)
  let assert Ok(sol0) = list.find(sols, fn(s) { s.id == sol_id })
  let assert Ok(_) =
    store.put_solution(ctx.store, model.Solution(..sol0, status: "approved"))

  // Autonomous advance MUST recover re-entrantly instead of deadlocking in Planning!
  let adv =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert adv.status == 200
  let assert Ok(run_id) =
    json.parse(simulate.read_body(adv), decode.at(["run", "id"], decode.string))

  // Live GitHub mode rejects: (1) missing head_sha (400), (2) wrong host (400), (3) wrong head branch (409)
  let missing_sha =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/pr",
      "{\"pr_url\":\"https://github.com/acme/storefront/pull/42\"}",
      json_headers(),
    )
  assert missing_sha.status == 400

  let wrong_host =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/pr",
      "{\"pr_url\":\"https://evil.example.com/acme/storefront/pull/42\",\"head_sha\":\""
        <> verified_sha
        <> "\"}",
      json_headers(),
    )
  assert wrong_host.status == 400

  let wrong_branch =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/pr",
      "{\"pr_url\":\"https://github.com/acme/storefront/pull/42\",\"head_sha\":\""
        <> verified_sha
        <> "\"}",
      json_headers(),
    )
  assert wrong_branch.status == 409
}

pub fn paginated_checks_empty_ci_guard_and_crash_recovery_test() {
  // 1. Paginated GitHub check-runs: page 1 green, page 2 failed MUST return ChecksFailed (P1-1)
  //    AND empty check-runs + 0 statuses MUST return ChecksPending unless allow_no_ci=True!
  let sha_paged = "1111111222222233333334444444555555566666"
  let sha_empty = "aaaaaaa1111111bbbbbbb2222222ccccccc33333"
  let gh_handler = fn(req: request.Request(mist.Connection)) {
    let q = option.unwrap(req.query, "")
    case req.method, request.path_segments(req) {
      ghttp.Get, ["repos", "acme", "web", "commits", sha, "check-runs"]
        if sha == sha_paged
      ->
        case string.contains(q, "page=2") {
          False ->
            response.new(200)
            |> response.set_header("content-type", "application/json")
            |> response.set_body(
              mist.Bytes(bytes_tree.from_string(
                "{\"total_count\":2,\"check_runs\":[{\"name\":\"lint\",\"status\":\"completed\",\"conclusion\":\"success\"}]}",
              )),
            )
          True ->
            response.new(200)
            |> response.set_header("content-type", "application/json")
            |> response.set_body(
              mist.Bytes(bytes_tree.from_string(
                "{\"total_count\":2,\"check_runs\":[{\"name\":\"e2e\",\"status\":\"completed\",\"conclusion\":\"failure\"}]}",
              )),
            )
        }
      ghttp.Get, ["repos", "acme", "web", "commits", sha, "check-runs"]
        if sha == sha_empty
      ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"total_count\":0,\"check_runs\":[]}",
          )),
        )
      ghttp.Get, ["repos", "acme", "web", "commits", _, "status"] ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"state\":\"pending\",\"total_count\":0}",
          )),
        )
      _, _ ->
        response.new(404) |> response.set_body(mist.Bytes(bytes_tree.new()))
    }
  }
  let port = free_port()
  let assert Ok(_) =
    mist.new(gh_handler)
    |> mist.bind("127.0.0.1")
    |> mist.port(port)
    |> mist.start
  let base = "http://127.0.0.1:" <> int.to_string(port)
  let strict_prov = vcs.github_provider("ghp_t", base)
  let no_ci_prov = vcs.github_provider_with_options("ghp_t", base, True)

  assert case strict_prov.get_checks_status("ws_local", "acme/web", sha_paged) {
    Ok(vcs.ChecksFailed(msg)) -> string.contains(msg, "e2e")
    _ -> False
  }
  assert case strict_prov.get_checks_status("ws_local", "acme/web", sha_empty) {
    Ok(vcs.ChecksPending(_)) -> True
    _ -> False
  }
  assert no_ci_prov.get_checks_status("ws_local", "acme/web", sha_empty)
    == Ok(vcs.ChecksPassed)

  // 2. Crash recovery + closed-PR retired solution + AwaitingPrReview reconfirm (P1-2, P1-3, P1-4)
  let #(ctx, _tmp) = start_test_ctx(None)
  let c_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Recovery Test\",\"repo\":\"acme/web\",\"metric_name\":\"p95_ms\",\"baseline_value\":200,\"target_value\":100}",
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
      "{\"title\":\"Try A\",\"rationale\":\"r\",\"expected_impact\":\"-50\"}",
      json_headers(),
    )
  let _ =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/solutions",
      "{\"title\":\"Plan A\",\"summary\":\"s\",\"verification_plan\":\"v\"}",
      json_headers(),
    )
  let adv1 =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  let assert Ok(run_id) =
    json.parse(
      simulate.read_body(adv1),
      decode.at(["run", "id"], decode.string),
    )

  // Wait for the dispatch acknowledgement to persist before staging the crash.
  let assert Ok(r0) = wait_for_dispatched_run(ctx.store, loop_id, run_id, 200)
  let assert Ok(_) =
    store.put_run(
      ctx.store,
      model.BuildRun(
        ..r0,
        status: "dry_run_ready",
        pr_url: Some("dry-run://acme/web/pull/9"),
        pr_number: Some(9),
      ),
    )
  let rec_pr =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert rec_pr.status == 200
  assert string.contains(simulate.read_body(rec_pr), "recovered_reported_pr")

  // Re-confirm head_sha on the SAME PR while in AwaitingPrReview succeeds (P1-4)
  let reconfirm =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/pr",
      "{\"pr_url\":\"dry-run://acme/web/pull/9\",\"pr_number\":9,\"head_sha\":\"abcdef1234567\",\"test_summary\":\"CI fixed\"}",
      json_headers(),
    )
  assert reconfirm.status == 200

  // Simulate crash right after `put_run(merged)` while loop is still AwaitingPrReview (P1-3 & P2-3)
  // Notice `log_excerpt` is preserved untouched because merge_commit_sha has its own field!
  let assert Ok(runs1) = store.list_runs(ctx.store, loop_id)
  let assert Ok(r1) = list.find(runs1, fn(r) { r.id == run_id })
  let assert Ok(_) =
    store.put_run(
      ctx.store,
      model.BuildRun(
        ..r1,
        status: "merged",
        merge_commit_sha: Some("abcdef1234567"),
        log_excerpt: "agent build log preserved",
      ),
    )
  let rec_merge =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert rec_merge.status == 200
  let rec_merge_body = simulate.read_body(rec_merge)
  assert string.contains(rec_merge_body, "recovered_pr_merge")
  assert string.contains(rec_merge_body, "\"reflecting\"")
  assert string.contains(rec_merge_body, "agent build log preserved")
}

fn wait_for_dispatched_run(
  store: store.Store,
  loop_id: String,
  run_id: String,
  attempts: Int,
) -> Result(model.BuildRun, Nil) {
  let found =
    store.list_runs(store, loop_id)
    |> result.unwrap([])
    |> list.find(fn(run) { run.id == run_id && run.log_excerpt == "dispatched" })
  case found, attempts > 1 {
    Ok(run), _ -> Ok(run)
    Error(_), True -> {
      process.sleep(10)
      wait_for_dispatched_run(store, loop_id, run_id, attempts - 1)
    }
    Error(_), False -> Error(Nil)
  }
}

pub fn local_placeholder_chat_upgrades_to_remote_monoid_test() {
  let created_sub = process.new_subject()
  let remote_monoid =
    monoid.MonoidClient(
      name: "monoid_mcp",
      ensure_chat: fn(loop, _prompt) {
        process.send(created_sub, loop.id)
        let u = "https://monoid.example.com/c/upgraded-" <> loop.id
        Ok(#(u, Some(u)))
      },
      create_chat: fn(_, _, _, _) { Error("offline") },
      resolve_chat_url: fn(loop) {
        Ok(model.sanitize_http_url(loop.monoid_chat))
      },
      send_turn: fn(_chat_ref, _prompt) { Ok(Nil) },
      archive_chat: fn(_chat_ref) { Ok(Nil) },
    )
  let #(ctx, _tmp) =
    start_test_ctx_custom(None, remote_monoid, vcs.dry_run_vcs_provider())
  let c_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Upgrade Chat\",\"repo\":\"acme/web\",\"metric_name\":\"p95_ms\",\"baseline_value\":200,\"target_value\":100}",
      json_headers(),
    )
  assert c_resp.status == 201
  let assert Ok(loop_id) =
    json.parse(
      simulate.read_body(c_resp),
      decode.at(["loop", "id"], decode.string),
    )

  // Simulate a loop previously persisted in zero-config local mode with `monoid://local/<id>`
  let assert Ok(loop0) = store.get_loop(ctx.store, loop_id)
  let assert Ok(_) =
    store.put_loop(
      ctx.store,
      Loop(..loop0, monoid_chat: Some("monoid://local/" <> loop_id)),
    )

  // Advancing with remote Monoid MCP configured upgrades the placeholder to a real remote chat!
  let adv =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert adv.status == 200
  let adv_body = simulate.read_body(adv)
  assert string.contains(
    adv_body,
    "https://monoid.example.com/c/upgraded-" <> loop_id,
  )
  let assert Ok(got_id) = process.receive(created_sub, 1000)
  assert got_id == loop_id
}

pub fn expanded_loop_config_and_signal_source_test() {
  let #(ctx, _) = start_test_ctx(None)
  let unit = string.repeat("u", 64)
  let metrics =
    list.repeat(Nil, 25)
    |> list.index_map(fn(_, i) {
      json.object([
        #("name", json.string(string.repeat("m", 254) <> int.to_string(i))),
        #("unit", json.string(unit)),
        #("baseline_value", json.int(100)),
        #("target_value", json.int(80)),
      ])
    })
  let args = [
    #("name", json.string(string.repeat("n", 300))),
    #("repo", json.string("acme/web")),
    #("template", json.string("performance")),
    #("metrics", json.array(metrics, fn(metric) { metric })),
    #("max_cycles", json.int(5000)),
    #("cadence_seconds", json.int(604_800)),
  ]
  let create = fn(method) {
    let body =
      json.to_string(
        json.object([#("merge_method", json.string(method)), ..args]),
      )
    http_req(ctx, ghttp.Post, "/api/v1/loops", body, json_headers())
  }
  assert create("fast_forward").status == 400
  let created = create("rebase")
  assert created.status == 201
  let assert Ok(loop) =
    json.parse(
      simulate.read_body(created),
      decode.at(["loop"], model.loop_decoder()),
    )
  assert loop.merge_method == model.Rebase
  assert loop.template == Custom
  assert loop.max_cycles == 5000
  assert loop.cadence_ms == 604_800_000
  assert list.length(loop.metrics) == 25
  assert list.all(loop.metrics, fn(metric) { metric.unit == unit })
  let assert [metric, ..] = loop.metrics
  assert model.validate_metrics([model.LoopMetric(..metric, unit: unit <> "u")])
    == Error("metric unit exceeds max length (64): " <> metric.name)

  let signal_path = "/api/v1/loops/" <> loop.id <> "/signals"
  let signal = fn(source) {
    let body =
      json.to_string(
        json.object([
          #("source", json.string(source)),
          #("summary", json.string("Measured performance")),
        ]),
      )
    http_req(ctx, ghttp.Post, signal_path, body, json_headers())
  }
  let ingested = signal("  Benchmark  ")
  assert ingested.status == 201
  assert json.parse(
      simulate.read_body(ingested),
      decode.at(["signal", "source"], decode.string),
    )
    == Ok("Benchmark")
  assert signal("").status == 400
  assert signal("\tbenchmark").status == 400
  assert signal("bench\u{0085}mark").status == 400
  assert signal(string.repeat("x", 65)).status == 400
}

pub fn loop_update_in_place_and_auto_merge_wake_test() {
  let prompts = process.new_subject()
  let monoid_client =
    monoid.MonoidClient(
      ..monoid.local_client(),
      ensure_chat: fn(loop: Loop, prompt) {
        case string.starts_with(prompt, "Open Loop stage:") {
          True -> process.send(prompts, prompt)
          False -> Nil
        }
        Ok(#("https://monoid.example.com/c/" <> loop.id, None))
      },
      send_turn: fn(_, prompt) {
        process.send(prompts, prompt)
        Ok(Nil)
      },
    )
  let port = free_port()
  let github =
    vcs.github_provider("ghp_test", "http://127.0.0.1:" <> int.to_string(port))
  let #(ctx, tmp) =
    start_test_ctx_custom(Some("test-global-token"), monoid_client, github)
  let assert Ok(ws) =
    workspace.create(ctx.workspaces, "Optimization", "gh:1", "alex")
  let assert Ok(other) =
    workspace.create(ctx.workspaces, "Other", "gh:2", "sam")
  let assert Ok(#(_, token)) =
    workspace.create_token(
      ctx.workspaces,
      ws.id,
      workspace.McpToken,
      "Agent",
      "gh:1",
    )
  let assert Ok(#(_, connector_token)) =
    workspace.create_token(
      ctx.workspaces,
      ws.id,
      workspace.ConnectorToken,
      "Station",
      "gh:1",
    )
  let assert Ok(#(_, other_token)) =
    workspace.create_token(
      ctx.workspaces,
      other.id,
      workspace.McpToken,
      "Agent",
      "gh:2",
    )
  let headers = [
    #("authorization", "Bearer test-global-token"),
    ..json_headers()
  ]
  let created =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Latency\",\"repo\":\"acme/web\",\"metric_name\":\"p95\",\"metric_unit\":\"ms\",\"baseline_value\":200,\"target_value\":100,\"merge_policy\":\"manual\",\"merge_method\":\"squash\",\"cadence_seconds\":0,\"instructions\":\"  Measure p95 on the reference dataset.  \",\"monoid_station\":\"station-a\"}",
      [#("x-open-loop-workspace", ws.id), ..headers],
    )
  assert created.status == 201
  let assert Ok(initial) =
    json.parse(
      simulate.read_body(created),
      decode.at(["loop"], model.loop_decoder()),
    )
  assert initial.instructions == "Measure p95 on the reference dataset."
  // Start in cycle two so an otherwise valid positive budget can be below the current cycle.
  let assert Ok(_) = store.put_loop(ctx.store, Loop(..initial, cycle: 2))
  let id = initial.id
  let path = "/api/v1/loops/" <> id
  let post = fn(suffix, body) {
    http_req(ctx, ghttp.Post, path <> suffix, body, headers)
  }
  let patch = fn(body) { http_req(ctx, ghttp.Patch, path, body, headers) }

  let assert 200 = post("/advance", "").status
  let assert Ok(observe) = process.receive(prompts, 1000)
  assert string.contains(observe, "OBSERVE")
  assert string.contains(
    observe,
    "Base every metric on actual execution or rendering",
  )
  assert string.contains(
    observe,
    "rendered screenshots or executed flow results",
  )
  assert string.contains(observe, "Instructions:\n" <> initial.instructions)
  let assert 201 =
    post("/signals", "{\"summary\":\"Baseline verified\",\"metric_value\":180}").status
  let suggestion =
    post(
      "/suggestions",
      "{\"title\":\"Improve caching\",\"rationale\":\"Repeated lookups\",\"expected_impact\":\"Lower p95\"}",
    )
  assert suggestion.status == 201
  let assert Ok(sid) =
    json.parse(
      simulate.read_body(suggestion),
      decode.at(["suggestion", "id"], decode.string),
    )
  let assert 200 = post("/suggestions/" <> sid <> "/select", "").status
  let assert Ok(plan) = process.receive(prompts, 1000)
  assert string.contains(plan, "PLAN")
  assert string.contains(plan, "plan rendering and interaction checks")
  assert string.contains(plan, "Instructions:\n" <> initial.instructions)
  let assert 201 =
    post(
      "/solutions",
      "{\"title\":\"Cache lookups\",\"summary\":\"Add a bounded cache\",\"verification_plan\":\"Measure p95\"}",
    ).status
  let build = post("/advance", "")
  assert build.status == 200
  let assert Ok(run) =
    json.parse(
      simulate.read_body(build),
      decode.at(["run"], model.build_run_decoder()),
    )
  let assert Ok(build_prompt) = process.receive(prompts, 1000)
  assert string.contains(build_prompt, "BUILD")
  assert string.contains(build_prompt, "real rendering or interaction checks")
  assert string.contains(
    build_prompt,
    "clipping, contrast, and interaction regressions",
  )
  assert string.contains(
    build_prompt,
    "Instructions:\n" <> initial.instructions,
  )

  let head_sha = "0123456789abcdef0123456789abcdef01234567"
  let merge_sha = "1111111111111111111111111111111111111111"
  let merge_requests = process.new_subject()
  let github_handler = fn(req: request.Request(mist.Connection)) {
    let #(status, body) = case req.method, request.path_segments(req) {
      ghttp.Get, ["repos", "acme", "web", "pulls", "11"] -> #(
        200,
        "{\"state\":\"open\",\"merged\":false,\"draft\":false,\"mergeable\":true,\"head\":{\"sha\":\""
          <> head_sha
          <> "\",\"ref\":\""
          <> run.branch
          <> "\",\"repo\":{\"full_name\":\"acme/web\"}},\"base\":{\"ref\":\"main\",\"repo\":{\"full_name\":\"acme/web\"}}}",
      )
      ghttp.Get, ["repos", "acme", "web", "commits", sha, "check-runs"]
        if sha == head_sha
      -> #(
        200,
        "{\"total_count\":1,\"check_runs\":[{\"name\":\"ci\",\"status\":\"completed\",\"conclusion\":\"success\"}]}",
      )
      ghttp.Get, ["repos", "acme", "web", "commits", sha, "status"]
        if sha == head_sha
      -> #(200, "{\"state\":\"success\",\"total_count\":1}")
      ghttp.Put, ["repos", "acme", "web", "pulls", "11", "merge"] -> {
        let assert Ok(payload) = mist.read_body(req, 65_536)
        process.send(merge_requests, payload.body)
        #(200, "{\"merged\":true,\"sha\":\"" <> merge_sha <> "\"}")
      }
      _, _ -> #(404, "{}")
    }
    response.new(status)
    |> response.set_header("content-type", "application/json")
    |> response.set_body(mist.Bytes(bytes_tree.from_string(body)))
  }
  let assert Ok(_) =
    mist.new(github_handler)
    |> mist.bind("127.0.0.1")
    |> mist.port(port)
    |> mist.start

  let report =
    post(
      "/runs/" <> run.id <> "/pr",
      "{\"pr_url\":\"https://github.com/acme/web/pull/11\",\"pr_number\":11,\"head_sha\":\""
        <> head_sha
        <> "\",\"test_summary\":\"CI green\"}",
    )
  assert report.status == 200
  let held = post("/advance", "")
  assert held.status == 200
  let assert Ok(before) =
    json.parse(
      simulate.read_body(held),
      decode.at(["loop"], model.loop_decoder()),
    )
  assert before.stage == AwaitingPrReview
  let assert Some(model.LoopWait(code: "awaiting_human_review", ..)) =
    before.wait
  let history = #(
    store.list_signals(ctx.store, id),
    store.list_suggestions(ctx.store, id),
    store.list_solutions(ctx.store, id),
    store.list_reflections(ctx.store, id),
  )
  let assert Ok([before_run]) = store.list_runs(ctx.store, id)

  let empty = patch("{}")
  assert empty.status == 400
  assert string.contains(
    simulate.read_body(empty),
    "at least one updatable field is required",
  )
  assert patch("").status == 400
  assert patch("{\"max_cycles\":1}").status == 400
  assert patch("{\"cadence_seconds\":29}").status == 400
  assert patch("{\"base_branch\":\"bad branch\"}").status == 400
  let denied =
    http_req(ctx, ghttp.Patch, path, "{\"name\":\"Wrong workspace\"}", [
      #("authorization", "Bearer " <> other_token),
      ..json_headers()
    ])
  assert denied.status == 403

  let change_policy = "{\"merge_policy\":\"auto\"}"
  let token_patch =
    http_req(ctx, ghttp.Patch, path, change_policy, [
      #("authorization", "Bearer " <> token),
      ..json_headers()
    ])
  assert token_patch.status == 403
  let mcp_change_policy =
    "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"loop_update\",\"arguments\":{\"id\":\""
    <> id
    <> "\",\"merge_policy\":\"auto\"}}}"
  list.each([token, connector_token], fn(scoped) {
    let res =
      http_req(ctx, ghttp.Post, "/mcp", mcp_change_policy, [
        #("authorization", "Bearer " <> scoped),
        ..json_headers()
      ])
    let body = simulate.read_body(res)
    assert res.status == 200
    assert json.parse(body, decode.at(["result", "isError"], decode.bool))
      == Ok(True)
    assert string.contains(body, "scoped MCP tokens cannot change merge_policy")
  })
  assert store.get_loop(ctx.store, id) == Ok(before)

  let updates = process.new_subject()
  let merges = process.new_subject()
  events.subscribe(ctx.hub, process.self(), fn(delivery) {
    let event = delivery.event
    case event.kind {
      "loop.updated" -> process.send(updates, event)
      "loop.pr_merged" -> process.send(merges, event)
      _ -> Nil
    }
  })
  let updated_instructions = "Use the reference dataset. Verify cache hit rate."
  let updated =
    patch(
      "{\"name\":\"Updated Loop\",\"merge_policy\":\"auto\",\"merge_method\":\"rebase\",\"cadence_seconds\":60,\"max_cycles\":25,\"instructions\":\""
      <> updated_instructions
      <> "\"}",
    )
  assert updated.status == 200
  let assert Ok(saved) =
    json.parse(
      simulate.read_body(updated),
      decode.at(["loop"], model.loop_decoder()),
    )
  assert saved.id == id
  assert saved.stage == AwaitingPrReview
  assert saved.wait == None
  assert saved.monoid_chat == before.monoid_chat
  assert saved.created_at_ms == initial.created_at_ms
  assert saved.updated_at_ms >= before.updated_at_ms
  assert saved.name == "Updated Loop"
  assert saved.merge_policy == AutoMerge
  assert saved.merge_method == model.Rebase
  assert saved.cadence_ms == 60_000
  assert saved.max_cycles == 25
  assert saved.instructions == updated_instructions
  assert string.contains(
    monoid.pr_feedback_prompt(
      saved,
      11,
      before_run,
      "checks_failed",
      "CI retry",
    ),
    "Instructions:\n" <> updated_instructions,
  )
  let assert Ok(update_event) = process.receive(updates, 2000)
  assert update_event.workspace_id == ws.id
  assert update_event.loop_id == id
  assert json.parse(json.to_string(update_event.payload), model.loop_decoder())
    == Ok(saved)

  let assert Ok(merge_body) = process.receive(merge_requests, 2000)
  let assert Ok(raw) = bit_array_to_string(merge_body)
  assert json.parse(raw, decode.dict(decode.string, decode.string))
    == Ok(dict.from_list([#("merge_method", "rebase"), #("sha", head_sha)]))
  let assert Ok(merge_event) = process.receive(merges, 2000)
  assert merge_event.workspace_id == ws.id
  let assert Ok(reflecting) = store.get_loop(ctx.store, id)
  assert reflecting.stage == Reflecting
  assert reflecting.monoid_chat == before.monoid_chat
  assert history
    == #(
      store.list_signals(ctx.store, id),
      store.list_suggestions(ctx.store, id),
      store.list_solutions(ctx.store, id),
      store.list_reflections(ctx.store, id),
    )
  let assert Ok([merged_run]) = store.list_runs(ctx.store, id)
  assert merged_run.id == before_run.id
  assert merged_run.head_sha == before_run.head_sha
  assert merged_run.test_summary == before_run.test_summary
  assert merged_run.merge_commit_sha == Some(merge_sha)
  let assert Ok(reflect) = process.receive(prompts, 1000)
  assert string.contains(reflect, "REFLECT")
  assert string.contains(
    reflect,
    "Base every metric on actual execution or rendering",
  )
  assert string.contains(
    reflect,
    "rendered screenshots or executed flow results",
  )
  assert string.contains(
    reflect,
    "reuse the baseline procedure and scoring criteria",
  )
  assert string.contains(reflect, "Instructions:\n" <> updated_instructions)
  let assert 200 = post("/rebind", "").status
  let assert Ok(rebound) = process.receive(prompts, 1000)
  assert string.contains(rebound, "Instructions:\n" <> updated_instructions)

  let assert 201 =
    post("/signals", "{\"summary\":\"After merge\",\"metric_value\":160}").status
  let mcp_body =
    "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"loop_update\",\"arguments\":{\"id\":\""
    <> id
    <> "\",\"metrics\":[{\"name\":\"p95\",\"unit\":\"milliseconds\",\"baseline_value\":195,\"target_value\":90},{\"name\":\"error_bps\",\"baseline_value\":5,\"target_value\":10,\"role\":\"guardrail\",\"direction\":\"lower\"}],\"monoid_station\":\"\",\"instructions\":\"   \",\"cadence_seconds\":0}}}"
  let mcp =
    http_req(ctx, ghttp.Post, "/mcp", mcp_body, [
      #("authorization", "Bearer " <> token),
      ..json_headers()
    ])
  assert mcp.status == 200
  assert json.parse(
      simulate.read_body(mcp),
      decode.at(["result", "isError"], decode.bool),
    )
    == Ok(False)
  let assert Ok(revised) = store.get_loop(ctx.store, id)
  assert revised.instructions == ""
  assert revised.monoid.station == None
  assert revised.cadence_ms == 0
  let assert [p95, errors] = revised.metrics
  assert p95.current_value == 160
  assert errors.current_value == 5
  assert revised.metric_name == "p95"
  assert revised.metric_unit == "milliseconds"
  assert revised.baseline_value == 195
  assert revised.target_value == 90
  assert revised.current_value == 160
  assert revised.post_merge_metrics == dict.from_list([#("p95", 160)])
  assert revised.post_merge_metric == Some(160)
  assert !string.contains(monoid.observe_prompt(revised), "Instructions:")
  let _ = remove_dir_erl(tmp)
}

pub fn loop_update_cadence_and_terminal_state_test() {
  let observed = process.new_subject()
  let monoid_client =
    monoid.MonoidClient(..monoid.local_client(), ensure_chat: fn(loop: Loop, _) {
      process.send(observed, loop.id)
      Ok(#("monoid://local/" <> loop.id, None))
    })
  let #(ctx, tmp) =
    start_test_ctx_custom(None, monoid_client, vcs.dry_run_vcs_provider())
  let assert Ok(_) = workspace.ensure_local(ctx.workspaces)
  let loop = sample_loop()
  let assert Ok(_) = store.put_loop(ctx.store, loop)
  let patch = fn(id, body) {
    http_req(ctx, ghttp.Patch, "/api/v1/loops/" <> id, body, json_headers())
  }

  // An older tick must be ignored after resetting the cadence to zero.
  assert patch(loop.id, "{\"cadence_seconds\":1}").status == 200
  assert patch(loop.id, "{\"cadence_seconds\":0}").status == 200
  assert process.receive(observed, 1100) == Error(Nil)
  assert patch(loop.id, "{\"cadence_seconds\":1}").status == 200
  assert process.receive(observed, 2000) == Ok(loop.id)
  assert patch(loop.id, "{\"cadence_seconds\":0}").status == 200

  let pr = Loop(..loop, id: "loop_pr", stage: AwaitingPrReview)
  let assert Ok(_) = store.put_loop(ctx.store, pr)
  let manual = patch(pr.id, "{\"merge_policy\":\"manual\"}")
  assert manual.status == 200
  assert json.parse(
      simulate.read_body(manual),
      decode.at(["loop", "wait", "code"], decode.string),
    )
    == Ok("awaiting_human_review")
  assert patch(pr.id, "{\"merge_policy\":\"\"}").status == 400
  assert patch(pr.id, "{\"merge_method\":\"\"}").status == 400

  let active_states = [
    Loop(..loop, id: "loop_build", stage: Building),
    pr,
    Loop(
      ..loop,
      id: "loop_paused_build",
      stage: Paused,
      paused_from: Some(Building),
    ),
    Loop(
      ..loop,
      id: "loop_paused_pr",
      stage: Paused,
      paused_from: Some(AwaitingPrReview),
      merge_policy: ManualReview,
      wait: Some(model.LoopWait("awaiting_human_review", 1, "")),
    ),
    Loop(
      ..loop,
      id: "loop_reflect",
      stage: Reflecting,
      active_pr_url: Some("https://github.com/acme/storefront/pull/11"),
    ),
  ]
  list.each(active_states, fn(active) {
    case active.id == pr.id {
      True -> Nil
      False -> {
        let assert Ok(_) = store.put_loop(ctx.store, active)
        Nil
      }
    }
    let conflict = patch(active.id, "{\"base_branch\":\"trunk\"}")
    assert conflict.status == 409
    assert string.contains(
      simulate.read_body(conflict),
      "cannot change base_branch while a build or pull request is active",
    )
  })
  assert patch(loop.id, "{\"base_branch\":\"trunk\"}").status == 200
  assert patch(pr.id, "{\"base_branch\":\"main\"}").status == 200
  let resumed_policy = patch("loop_paused_pr", "{\"merge_policy\":\"auto\"}")
  assert resumed_policy.status == 200
  let assert Ok(paused) =
    json.parse(
      simulate.read_body(resumed_policy),
      decode.at(["loop"], model.loop_decoder()),
    )
  assert paused.stage == Paused
  assert paused.paused_from == Some(AwaitingPrReview)
  assert paused.wait == None

  list.each(
    ["monoid_station", "monoid_runtime", "monoid_model", "monoid_preset"],
    fn(field) {
      let body = fn(size) {
        json.object([#(field, json.string(string.repeat("x", size)))])
        |> json.to_string
      }
      assert patch(loop.id, body(256)).status == 200
      assert patch(loop.id, body(257)).status == 400
    },
  )
  list.each([Converged, model.Exhausted], fn(stage) {
    let id = "loop_" <> model.stage_to_string(stage)
    let assert Ok(finished) =
      store.put_loop(ctx.store, Loop(..loop, id:, stage:, cycle: 3))
    assert patch(id, "{\"cadence_seconds\":60,\"max_cycles\":12}").status == 409
    assert store.get_loop(ctx.store, id) == Ok(finished)
  })
  let _ = remove_dir_erl(tmp)
}

pub fn openapi_and_mcp_project_string_constraints_test() {
  let decode_methods = decode.list(decode.string)
  let methods = ["squash", "rebase", "merge"]
  let tools_json = json.to_string(ops.mcp_tools_json())
  let tool = {
    use name <- decode.field("name", decode.string)
    use schema <- decode.field("inputSchema", decode.dynamic)
    decode.success(#(name, schema))
  }
  let assert Ok(tools) = json.parse(tools_json, decode.list(tool))
  let tools = dict.from_list(tools)
  let assert Ok(create) = dict.get(tools, "loop_create")
  let assert Ok(update) = dict.get(tools, "loop_update")
  let assert Ok(signal) = dict.get(tools, "signal_ingest")
  assert decode.run(
      create,
      decode.at(["properties", "merge_method", "enum"], decode_methods),
    )
    == Ok(methods)
  assert decode.run(
      signal,
      decode.at(["properties", "summary", "maxLength"], decode.int),
    )
    == Ok(65_536)

  list.each([create, update], fn(schema) {
    assert decode.run(
        schema,
        decode.at(["properties", "merge_policy", "enum"], decode_methods),
      )
      == Ok(["auto", "manual"])
    assert decode.run(
        schema,
        decode.at(["properties", "instructions", "maxLength"], decode.int),
      )
      == Ok(65_536)
  })
  assert decode.run(update, decode.at(["required"], decode_methods))
    == Ok(["id"])
  let assert Some(#(route, path_args)) =
    ops.match_route(ghttp.Patch, ["api", "v1", "loops", "loop_example"])
  assert route.id == "loop.update"
  assert dict.get(path_args, "id") == Ok("loop_example")
  let openapi = json.to_string(ops.openapi_json("test"))
  assert json.parse(
      openapi,
      decode.at(
        ["paths", "/api/v1/loops/{id}", "patch", "operationId"],
        decode.string,
      ),
    )
    == Ok("loop.update")

  assert json.parse(
      openapi,
      decode.at(
        [
          "paths", "/api/v1/loops", "post", "requestBody", "content",
          "application/json", "schema", "properties", "merge_method", "enum",
        ],
        decode_methods,
      ),
    )
    == Ok(methods)
}

// --- 6. GitHub VCS auto-merge HTTP roundtrip ---------------------------------

pub fn private_repo_commit_status_403_falls_back_to_check_runs_test() {
  let head_sha = string.repeat("a", 40)
  let merge_sha = string.repeat("b", 40)
  let branch = "open-loop/checkout-c1"
  let green_runs =
    "{\"total_count\":1,\"check_runs\":[{\"name\":\"ci\",\"status\":\"completed\",\"conclusion\":\"success\"}]}"
  let forbidden = "{\"message\":\"Resource not accessible by integration\"}"
  let no_runs = "{\"total_count\":0,\"check_runs\":[]}"
  let assert Ok(actor.Started(data: outage, ..)) =
    actor.new(True)
    |> actor.on_message(fn(failing, reply) {
      process.send(reply, failing)
      actor.continue(False)
    })
    |> actor.start
  let attempted_merge = process.new_subject()
  let handler = fn(req: request.Request(mist.Connection)) {
    let #(code, body, headers) = case req.method, request.path_segments(req) {
      ghttp.Get, ["repos", "acme", "storefront", "pulls", "44"] -> #(
        200,
        "{\"state\":\"open\",\"head\":{\"sha\":\""
          <> head_sha
          <> "\",\"ref\":\""
          <> branch
          <> "\",\"repo\":{\"full_name\":\"acme/storefront\"}},\"base\":{\"ref\":\"main\",\"repo\":{\"full_name\":\"acme/storefront\"}},\"mergeable\":true}",
        [],
      )
      ghttp.Get,
        ["repos", "acme", "storefront", "commits", "empty", "check-runs"]
      -> #(200, no_runs, [])
      ghttp.Get, ["repos", "acme", "storefront", "commits", _, "check-runs"] -> #(
        200,
        green_runs,
        [],
      )
      ghttp.Get,
        ["repos", "acme", "storefront", "commits", "rate-limited", "status"]
      -> #(403, forbidden, [#("X-RateLimit-Remaining", "0")])
      ghttp.Get,
        ["repos", "acme", "storefront", "commits", "retry-after", "status"]
      -> #(403, forbidden, [#("Retry-After", "Wed, 09 Dec 2026 16:50:00 GMT")])
      ghttp.Get,
        ["repos", "acme", "storefront", "commits", "body-limit", "status"]
      -> #(403, "{\"message\":\"Secondary RATE LIMIT\"}", [])
      ghttp.Get, ["repos", "acme", "storefront", "commits", sha, "status"]
        if sha == head_sha
      ->
        case process.call(outage, 1000, fn(reply) { reply }) {
          True -> #(
            503,
            "{\"message\":\"Authorization: Bearer ghs_test_secret\"}",
            [],
          )
          False -> #(403, forbidden, [])
        }
      ghttp.Get, ["repos", "acme", "storefront", "commits", "pending", "status"]
      -> #(200, "{\"state\":\"pending\",\"total_count\":1}", [])
      ghttp.Get, ["repos", "acme", "storefront", "commits", _, "status"] -> #(
        403,
        forbidden,
        [],
      )
      ghttp.Put, ["repos", "acme", "storefront", "pulls", "44", "merge"] -> {
        let assert Ok(request) = mist.read_body(req, 4096)
        process.send(attempted_merge, request.body)
        #(200, "{\"merged\":true,\"sha\":\"" <> merge_sha <> "\"}", [])
      }
      _, _ -> #(404, "{}", [])
    }
    list.fold(headers, response.new(code), fn(res, header) {
      response.set_header(res, header.0, header.1)
    })
    |> response.set_header("content-type", "application/json")
    |> response.set_body(mist.Bytes(bytes_tree.from_string(body)))
  }
  let port = free_port()
  let assert Ok(_) =
    mist.new(handler)
    |> mist.bind("127.0.0.1")
    |> mist.port(port)
    |> mist.start
  let provider =
    vcs.github_provider("ghs_test", "http://127.0.0.1:" <> int.to_string(port))
  let get_checks = fn(sha) {
    provider.get_checks_status("ws_local", "acme/storefront", sha)
  }
  assert get_checks("empty")
    == Error(
      "GitHub App lacks commit statuses:read permission and no check-runs were found",
    )
  list.each(["rate-limited", "retry-after", "body-limit"], fn(sha) {
    let assert Error(err) = get_checks(sha)
    assert vcs.parse_rate_limit_retry_sec(err) == Some(60)
  })
  assert get_checks("pending")
    == Ok(vcs.ChecksPending("commit status checks are pending"))

  let #(ctx, data_dir) =
    start_test_ctx_custom(None, monoid.local_client(), provider)
  let pr_url = "https://github.com/acme/storefront/pull/44"
  let loop =
    Loop(
      ..sample_loop(),
      stage: AwaitingPrReview,
      active_pr_url: Some(pr_url),
      active_pr_number: Some(44),
    )
  let assert Ok(_) = store.put_loop(ctx.store, loop)
  let assert Ok(_) =
    store.put_run(
      ctx.store,
      model.BuildRun(
        id: "run_private_repo",
        loop_id: loop.id,
        solution_id: "sol_private_repo",
        cycle: loop.cycle,
        branch:,
        status: "pr_opened",
        monoid_chat: None,
        head_sha: Some(head_sha),
        pr_url: Some(pr_url),
        pr_number: Some(44),
        merge_commit_sha: None,
        test_summary: "passed",
        metric_before: loop.current_value,
        metrics_before: dict.new(),
        log_excerpt: "",
        started_at_ms: auth.now_ms(),
        finished_at_ms: None,
      ),
    )
  let advance = fn() {
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop.id <> "/advance", "", [])
  }
  assert advance().status == 500
  assert process.receive(attempted_merge, 0) == Error(Nil)
  let assert Ok(Loop(wait: Some(wait), ..)) = store.get_loop(ctx.store, loop.id)
  assert wait.code == "external_error"
  assert wait.detail
    == "External service issue (GitHub commit_status rejected (HTTP 503)); retrying automatically."
  assert get_checks(head_sha) == Ok(vcs.ChecksPassed)
  let merged = advance()
  assert merged.status == 200
  assert json.parse(
      simulate.read_body(merged),
      decode.at(["action"], decode.string),
    )
    == Ok("pr_auto_merged")
  let assert Ok(body) = process.receive(attempted_merge, 1000)
  let assert Ok(body) = bit_array.to_string(body)
  assert json.parse(body, decode.at(["sha"], decode.string)) == Ok(head_sha)
  let assert Ok([persisted_run]) = store.list_runs(ctx.store, loop.id)
  assert persisted_run.merge_commit_sha == Some(merge_sha)
  let _ = remove_dir_erl(data_dir)
}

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
  let head_sha = "deadbeef1234"
  let methods = [
    #(model.Squash, "squash"),
    #(model.Rebase, "rebase"),
    #(model.Merge, "merge"),
  ]
  list.each(methods, fn(pair) {
    let #(method, name) = pair
    let assert Ok(vcs.MergeSucceeded(sha)) =
      prov.merge_pr(
        "ws_local",
        "acme/web",
        Some(11),
        method,
        "Ship PR #11",
        Some(head_sha),
      )
    assert sha == "0123456789abcdef0123456789abcdef01234567"
    let assert Ok(put_body) = process.receive(req_sub, 1000)
    let assert Ok(fields) =
      json.parse(put_body, decode.dict(decode.string, decode.string))
    let required = [#("sha", head_sha), #("merge_method", name)]
    let expected = case method {
      model.Rebase -> required
      _ -> [#("commit_title", "Ship PR #11"), ..required]
    }
    assert fields == dict.from_list(expected)
  })

  let assert Ok(vcs.MergePending(reason)) =
    prov.merge_pr(
      "ws_local",
      "acme/web",
      Some(12),
      model.Squash,
      "Ship PR #12",
      None,
    )
  assert string.contains(reason, "pending")
}

pub fn web_asset_compression_and_etag_negotiation_test() {
  let tmp_dir = "/tmp/open_loop_assets_" <> random_hex(6)
  let assert Ok(Nil) = ensure_dir_erl(tmp_dir)
  let raw_wasm = string.repeat("open-loop-wasm-payload-0123456789", 16)
  let assert Ok(Nil) = write_atomic_erl(tmp_dir <> "/app.wasm", raw_wasm)
  let assert Ok(Nil) = write_atomic_erl(tmp_dir <> "/tiny.js", "v2();")
  let assert Ok(Nil) = write_atomic_erl(tmp_dir <> "/inter.woff2", "font-bytes")

  // Compressible >= 256B asset serves on-demand gzip derived directly from canonical raw bytes
  let assert Ok(#(ct_gz, etag_gz, cc_gz, enc_gz, body_gz)) =
    web_asset_from_dir_erl(tmp_dir, "/app.wasm", "gzip, deflate, br")
  assert ct_gz == "application/wasm"
  assert enc_gz == "gzip"
  assert cc_gz == "no-cache"
  assert string.ends_with(etag_gz, "-gz\"")
  assert bit_array_size_erl(body_gz) < bit_array_size_erl(<<raw_wasm:utf8>>)
  assert gunzip_erl(body_gz) == <<raw_wasm:utf8>>

  // gzip;q=0 falls back to identity with distinct ETag
  let assert Ok(#(_, etag_id, _, enc_id, body_id)) =
    web_asset_from_dir_erl(tmp_dir, "/app.wasm", "gzip;q=0")
  assert enc_id == ""
  assert etag_id != etag_gz
  assert body_id == <<raw_wasm:utf8>>

  // higher explicit identity q selects identity over lower-q gzip (RFC 9110 §12.5.3)
  let assert Ok(#(_, _, _, enc_id_pref, body_id_pref)) =
    web_asset_from_dir_erl(tmp_dir, "/app.wasm", "gzip;q=0.1, identity;q=1")
  assert enc_id_pref == ""
  assert body_id_pref == <<raw_wasm:utf8>>

  // wildcard with identity;q=0 selects gzip for compressible assets and 406 when only raw exists
  let assert Ok(#(_, _, _, enc_star, _)) =
    web_asset_from_dir_erl(tmp_dir, "/app.wasm", "*;q=1, identity;q=0")
  assert enc_star == "gzip"
  assert web_asset_from_dir_erl(tmp_dir, "/tiny.js", "*;q=1, identity;q=0")
    == Error(http.NotAcceptable)
  assert web_asset_from_dir_erl(tmp_dir, "/inter.woff2", "*;q=1, identity;q=0")
    == Error(http.NotAcceptable)
  assert web_asset_from_dir_erl(tmp_dir, "/app.wasm", "*;q=0")
    == Error(http.NotAcceptable)
  assert web_asset_from_dir_erl(tmp_dir, "/missing.wasm", "*;q=0")
    == Error(http.NotFound)

  // Dotfiles are blocked with NotFound; sibling .gz on disk is never served as a stale version
  let assert Ok(Nil) = write_atomic_erl(tmp_dir <> "/tiny.js.gz", "stale-v1")
  let assert Ok(#(_, _, _, enc_tiny, body_tiny)) =
    web_asset_from_dir_erl(tmp_dir, "/tiny.js", "gzip")
  assert enc_tiny == ""
  assert body_tiny == <<"v2();":utf8>>
  let assert Ok(Nil) = write_atomic_erl(tmp_dir <> "/.hidden.json", "{}")
  assert web_asset_from_dir_erl(tmp_dir, "/.hidden.json", "")
    == Error(http.NotFound)

  // Unfingerprinted inter.woff2 uses no-cache for safe revalidation across upgrades
  let assert Ok(#(ct_font, _, cc_font, enc_font, _)) =
    web_asset_from_dir_erl(tmp_dir, "/inter.woff2", "br, gzip")
  assert ct_font == "font/woff2"
  assert enc_font == ""
  assert cc_font == "no-cache"

  // HTTP handler emits Vary: accept-encoding, parses quoted If-None-Match & *, and returns 406 on *;q=0
  let #(ctx, data_dir) = start_test_ctx(None)
  let r1 =
    simulate.request(ghttp.Get, "/")
    |> request.set_header("host", "127.0.0.1")
    |> http.handle_wisp(ctx)
  assert r1.status == 200
  let assert Ok(vary) = response.get_header(r1, "vary")
  assert vary == "accept-encoding"
  let assert Ok(etag) = response.get_header(r1, "etag")
  let r_quoted_star =
    simulate.request(ghttp.Get, "/")
    |> request.set_header("host", "127.0.0.1")
    |> request.set_header("if-none-match", "\"a,*,b\"")
    |> http.handle_wisp(ctx)
  assert r_quoted_star.status == 200
  let r2 =
    simulate.request(ghttp.Get, "/")
    |> request.set_header("host", "127.0.0.1")
    |> request.set_header("if-none-match", "\"a,b\", \"end\\\", W/" <> etag)
    |> http.handle_wisp(ctx)
  assert r2.status == 304
  let assert Ok(vary304) = response.get_header(r2, "vary")
  assert vary304 == "accept-encoding"
  let r_star =
    simulate.request(ghttp.Get, "/")
    |> request.set_header("host", "127.0.0.1")
    |> request.set_header("if-none-match", "*")
    |> http.handle_wisp(ctx)
  assert r_star.status == 304
  let r_406 =
    simulate.request(ghttp.Get, "/")
    |> request.set_header("host", "127.0.0.1")
    |> request.set_header("accept-encoding", "*;q=0")
    |> http.handle_wisp(ctx)
  assert r_406.status == 406
  let assert Ok(vary406) = response.get_header(r_406, "vary")
  assert vary406 == "accept-encoding"

  let _ = remove_dir_erl(tmp_dir)
  let _ = remove_dir_erl(data_dir)
}

pub fn auth_session_cookie_and_github_oauth_test() {
  let mock_port = free_port()
  let mock_base = "http://127.0.0.1:" <> int.to_string(mock_port)
  let mock_handler = fn(req: request.Request(mist.Connection)) {
    let segs = request.path_segments(req)
    let auth_hdr = request.get_header(req, "authorization")
    case req.method, segs {
      ghttp.Post, ["login", "oauth", "access_token"] -> {
        let body = case mist.read_body(req, 65_536) {
          Ok(r) ->
            bit_array_to_string(r.body)
            |> fn(x) {
              case x {
                Ok(s) -> s
                Error(_) -> ""
              }
            }
          Error(_) -> ""
        }
        let tok = case string.contains(body, "good_code") {
          True -> "gho_alice_token"
          False -> "gho_mallory_token"
        }
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"access_token\":\"" <> tok <> "\"}",
          )),
        )
      }
      ghttp.Get, ["user"] -> {
        let #(uid, login) = case auth_hdr {
          Ok("Bearer gho_alice_token") -> #(1001, "Alice")
          _ -> #(2002, "mallory")
        }
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"id\":"
            <> int.to_string(uid)
            <> ",\"login\":\""
            <> login
            <> "\"}",
          )),
        )
      }
      _, _ ->
        response.new(404)
        |> response.set_body(mist.Bytes(bytes_tree.from_string("not found")))
    }
  }
  let assert Ok(_) =
    mist.new(mock_handler)
    |> mist.bind("127.0.0.1")
    |> mist.port(mock_port)
    |> mist.start

  let #(base_ctx, data_dir) = start_test_ctx(Some("top-secret-token"))
  let gh_cfg =
    auth.AuthConfig(
      token: Some("top-secret-token"),
      github_client_id: Some("gh_client_123"),
      github_client_secret: Some("gh_secret_456"),
      github_allowed_users: ["alice"],
      github_allow_any: False,
      public_url: Some("https://loop.example.com"),
      session_key: auth.derive_session_key(None, Some("gh_secret_456"), None),
      github_oauth_base: mock_base,
      github_api_base: mock_base,
    )
  let ctx = ops.Context(..base_ctx, auth: gh_cfg)

  // 0. Fail-closed: empty GitHub allowlist disables GitHub sign-in unless github_allow_any=True
  let closed_gh_cfg =
    auth.AuthConfig(..gh_cfg, github_allowed_users: [], github_allow_any: False)
  assert !auth.has_github(closed_gh_cfg)
  assert !auth.is_github_user_allowed(closed_gh_cfg, "alice")
  assert http.handle_wisp(
      simulate.request(ghttp.Get, "/api/v1/auth/github"),
      ops.Context(..base_ctx, auth: closed_gh_cfg),
    ).status
    == 404
  let open_gh_cfg = auth.AuthConfig(..closed_gh_cfg, github_allow_any: True)
  assert auth.has_github(open_gh_cfg)
  assert auth.is_github_user_allowed(open_gh_cfg, "anyone")

  // 1. Unauthenticated /api/v1/auth/status reports providers without 401
  let st_resp =
    http.handle_wisp(simulate.request(ghttp.Get, "/api/v1/auth/status"), ctx)
  assert st_resp.status == 200
  let st_body = simulate.read_body(st_resp)
  assert string.contains(st_body, "\"auth_required\":true")
  assert string.contains(st_body, "\"authenticated\":false")
  assert string.contains(st_body, "\"github\"")
  assert string.contains(st_body, "\"token\"")

  // 2. Cross-site POST /api/v1/auth/session rejected with 403
  let csrf_req =
    simulate.request(ghttp.Post, "/api/v1/auth/session")
    |> simulate.string_body("{\"token\":\"top-secret-token\"}")
    |> request.set_header("content-type", "application/json")
    |> request.set_header("sec-fetch-site", "cross-site")
  assert http.handle_wisp(csrf_req, ctx).status == 403

  // 3. Wrong token rejected with 401
  let bad_req =
    simulate.request(ghttp.Post, "/api/v1/auth/session")
    |> simulate.string_body("{\"token\":\"wrong\"}")
    |> request.set_header("content-type", "application/json")
  assert http.handle_wisp(bad_req, ctx).status == 401

  // 4. Valid token mints HttpOnly Secure session cookie and unlocks /api/v1/loops
  let ok_req =
    simulate.request(ghttp.Post, "/api/v1/auth/session")
    |> simulate.string_body("{\"token\":\"top-secret-token\"}")
    |> request.set_header("content-type", "application/json")
  let ok_resp = http.handle_wisp(ok_req, ctx)
  assert ok_resp.status == 200
  let assert Ok(set_cookie) = response.get_header(ok_resp, "set-cookie")
  assert string.contains(set_cookie, "open_loop_session=")
  assert string.contains(set_cookie, "HttpOnly")
  assert string.contains(set_cookie, "SameSite=Lax")
  assert string.contains(set_cookie, "Secure")
  let cookie_pair =
    set_cookie
    |> string.split(";")
    |> list.first
    |> fn(r) {
      case r {
        Ok(v) -> v
        Error(_) -> ""
      }
    }

  let loops_with_cookie =
    simulate.request(ghttp.Get, "/api/v1/loops")
    |> request.set_header("cookie", cookie_pair)
  assert http.handle_wisp(loops_with_cookie, ctx).status == 200

  // Tampered cookie rejected
  let loops_tampered =
    simulate.request(ghttp.Get, "/api/v1/loops")
    |> request.set_header("cookie", cookie_pair <> "x")
  assert http.handle_wisp(loops_tampered, ctx).status == 401

  // Explicit invalid Bearer header never falls back to valid cookie
  let bad_bearer =
    simulate.request(ghttp.Get, "/api/v1/loops")
    |> request.set_header("cookie", cookie_pair)
    |> request.set_header("authorization", "Bearer wrong")
  assert http.handle_wisp(bad_bearer, ctx).status == 401

  // Rotating OPEN_LOOP_TOKEN immediately revokes existing token cookies even if session_key is unchanged
  let rotated_ctx =
    ops.Context(
      ..ctx,
      auth: auth.AuthConfig(..gh_cfg, token: Some("rotated-token")),
    )
  assert http.handle_wisp(loops_with_cookie, rotated_ctx).status == 401

  // OAuth state verification enforces server-side expiry and purpose separation
  let expired_state = auth.mint_oauth_state_cookie(gh_cfg, "abc", None, 1000)
  assert auth.verify_oauth_state_cookie(gh_cfg, expired_state, "abc", 2000)
    == Error(Nil)
  let raw_session_val = string.drop_start(cookie_pair, 18)
  assert auth.verify_oauth_state_cookie(gh_cfg, raw_session_val, "abc", 1000)
    == Error(Nil)

  // 5. Logout clears session cookie
  let out_resp =
    http.handle_wisp(simulate.request(ghttp.Post, "/api/v1/auth/logout"), ctx)
  assert out_resp.status == 200
  let assert Ok(clear_hdr) = response.get_header(out_resp, "set-cookie")
  assert string.contains(clear_hdr, "Max-Age=0")

  // 6. GitHub OAuth start -> redirect with callback URL + signed state cookie
  let gh_start =
    http.handle_wisp(simulate.request(ghttp.Get, "/api/v1/auth/github"), ctx)
  assert gh_start.status == 302
  let assert Ok(loc) = response.get_header(gh_start, "location")
  assert string.contains(loc, "/login/oauth/authorize?")
  assert string.contains(loc, "client_id=gh_client_123")
  assert string.contains(loc, "api%2Fv1%2Fauth%2Fgithub%2Fcallback")
  let assert Ok(state_cookie_hdr) = response.get_header(gh_start, "set-cookie")
  let state_cookie_pair =
    state_cookie_hdr
    |> string.split(";")
    |> list.first
    |> fn(r) {
      case r {
        Ok(v) -> v
        Error(_) -> ""
      }
    }
  let state_param =
    loc
    |> string.split("state=")
    |> list.last
    |> fn(r) {
      case r {
        Ok(v) -> v
        Error(_) -> ""
      }
    }

  // Mismatched state rejected
  let bad_cb =
    simulate.request(
      ghttp.Get,
      "/api/v1/auth/github/callback?code=good_code&state=wrong",
    )
    |> request.set_header("cookie", state_cookie_pair)
  let bad_cb_resp = http.handle_wisp(bad_cb, ctx)
  assert bad_cb_resp.status == 302
  assert response.get_header(bad_cb_resp, "location")
    == Ok("/?auth_error=invalid_state")

  // Non-allowlisted GitHub user rejected with not_allowed
  let denied_cb =
    simulate.request(
      ghttp.Get,
      "/api/v1/auth/github/callback?code=denied_code&state=" <> state_param,
    )
    |> request.set_header("cookie", state_cookie_pair)
  let denied_resp = http.handle_wisp(denied_cb, ctx)
  assert denied_resp.status == 302
  assert response.get_header(denied_resp, "location")
    == Ok("/?auth_error=not_allowed")

  // Allowlisted GitHub user succeeds and receives valid session cookie
  let ok_cb =
    simulate.request(
      ghttp.Get,
      "/api/v1/auth/github/callback?code=good_code&state=" <> state_param,
    )
    |> request.set_header("cookie", state_cookie_pair)
  let ok_cb_resp = http.handle_wisp(ok_cb, ctx)
  assert ok_cb_resp.status == 302
  assert response.get_header(ok_cb_resp, "location") == Ok("/")
  let gh_session_pair =
    ok_cb_resp.headers
    |> list.find_map(fn(h) {
      case
        string.lowercase(h.0) == "set-cookie"
        && string.starts_with(h.1, "open_loop_session=")
      {
        True ->
          h.1
          |> string.split(";")
          |> list.first
        False -> Error(Nil)
      }
    })
  let assert Ok(gh_cookie) = gh_session_pair
  let authed_status =
    http.handle_wisp(
      simulate.request(ghttp.Get, "/api/v1/auth/status")
        |> request.set_header("cookie", gh_cookie),
      ctx,
    )
  assert authed_status.status == 200
  let authed_body = simulate.read_body(authed_status)
  assert string.contains(authed_body, "\"authenticated\":true")
  assert string.contains(authed_body, "\"user\":\"Alice\"")

  let _ = remove_dir_erl(data_dir)
}

pub fn s3_session_auth_and_workspace_list_report_storage_outage_test() {
  let #(bucket, endpoint) = s3_loopback.start(10)
  let storage = s3_loopback.storage(endpoint, "session-memberships")
  let assert Ok(started) = workspace.start_with_storage(storage)
  let assert Ok(_) = workspace.create(started.data, "Invited", "gh:42", "lin")
  let #(base, data_dir) =
    start_test_ctx_full(
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let cfg =
    auth.AuthConfig(
      ..base.auth,
      github_client_id: Some("client"),
      github_client_secret: Some("secret"),
      github_allowed_users: ["admin"],
    )
  let ctx = ops.Context(..base, auth: cfg, workspaces: started.data)
  let cookie = fn(login) {
    #(
      "cookie",
      auth.session_cookie_name
        <> "="
        <> auth.mint_session_cookie(
        cfg,
        "gh:42",
        login,
        "github",
        auth.now_ms() / 1000,
      ),
    )
  }
  let member_headers = [cookie("lin")]
  assert http_req(ctx, ghttp.Get, "/api/v1/workspaces", "", member_headers).status
    == 200
  s3_loopback.fail_next(bucket, 4, 503)
  let auth_error =
    http_req(ctx, ghttp.Get, "/api/v1/workspaces", "", member_headers)
  assert auth_error.status == 503
  assert string.contains(simulate.read_body(auth_error), "\"unavailable\"")
  s3_loopback.fail_next(bucket, 4, 503)
  assert http_req(ctx, ghttp.Get, "/api/v1/auth/status", "", member_headers).status
    == 503
  // Allowlisted sessions skip membership validation, so this exercises the
  // failure in the workspace directory lookup after auth already succeeded.
  s3_loopback.fail_next(bucket, 4, 503)
  assert http_req(ctx, ghttp.Get, "/api/v1/workspaces", "", [cookie("admin")]).status
    == 503
  assert http_req(ctx, ghttp.Get, "/api/v1/workspaces", "", [
      #("cookie", "invalid"),
    ]).status
    == 401
  let _ = remove_dir_erl(data_dir)
  s3_loopback.stop(bucket)
}

pub fn cross_replica_connector_revocation_closes_active_socket_test() {
  let #(bucket, endpoint) = s3_loopback.start(10)
  let assert Ok(a) =
    workspace.start_with_storage(s3_loopback.storage(endpoint, "revocation"))
  let assert Ok(b) =
    workspace.start_with_storage(s3_loopback.storage(endpoint, "revocation"))
  let assert Ok(w) = workspace.create(a.data, "Shared workspace", "gh:1", "ada")
  let assert Ok(#(token, plaintext)) =
    workspace.create_token(
      a.data,
      w.id,
      workspace.ConnectorToken,
      "station",
      "gh:1",
    )
  let #(base, data_dir) =
    start_test_ctx_full(
      Some("test-admin"),
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let ctx = ops.Context(..base, workspaces: b.data)
  let port = free_port()
  let assert Ok(_) =
    mist.new(http.serve(_, ctx, string.repeat("s", 64)))
    |> mist.bind("127.0.0.1")
    |> mist.port(port)
    |> mist.start
  let assert Ok(sock) =
    ws_connect_erl(port, "/v1/connect", "Bearer " <> plaintext)
  let assert Ok(connected) = ws_recv_text_erl(sock, 2000)
  assert string.contains(connected, "\"type\":\"connected\"")
  assert workspace.revoke_token(a.data, w.id, token.id)
    == Ok(workspace.ConnectorToken)
  let assert Ok(_) =
    ws_send_text_erl(
      sock,
      "{\"id\":\"post-revocation\",\"type\":\"request\",\"method\":\"task.index\"}",
    )
  assert ws_recv_text_erl(sock, 2000) == Error("closed")
  ws_close_erl(sock)
  let _ = remove_dir_erl(data_dir)
  s3_loopback.stop(bucket)
}

pub fn redis_replicas_discover_route_and_revoke_station_test() {
  let #(mock, redis_port) = redis_mock.start(["fixture", "fixture:password"])
  let broker_a = redis_mock.broker_on(redis_port, "connector")
  let broker_b = redis_mock.broker_on(redis_port, "connector")
  let #(s3, endpoint) = s3_loopback.start(10)
  let storage = s3_loopback.storage(endpoint, "redis-replicas")
  let assert Ok(ws_a) = workspace.start_with_storage(storage)
  let assert Ok(ws_b) = workspace.start_with_storage(storage)
  let assert Ok(conn_a) = connector.start_with_broker(Some(storage), broker_a)
  let assert Ok(conn_b) = connector.start_with_broker(Some(storage), broker_b)
  let assert Ok(w) =
    workspace.create(ws_a.data, "Shared workspace", "gh:1", "ada")
  let assert Ok(other) =
    workspace.create(ws_a.data, "Other workspace", "gh:2", "lin")
  let assert Ok(#(token, plaintext)) =
    workspace.create_token(
      ws_a.data,
      w.id,
      workspace.ConnectorToken,
      "Remote station",
      "gh:1",
    )
  let monoid_a = connector.monoid_client(conn_a.data, None)
  let #(base, data_dir) =
    start_test_ctx_custom(
      Some("test-admin"),
      monoid_a,
      vcs.dry_run_vcs_provider(),
    )
  let ctx_a =
    ops.Context(
      ..base,
      broker: broker_a,
      connector: conn_a.data,
      workspaces: ws_a.data,
    )
  let ctx_b =
    ops.Context(
      ..base,
      broker: broker_b,
      connector: conn_b.data,
      workspaces: ws_b.data,
    )
  let port = free_port()
  let assert Ok(_) =
    mist.new(http.serve(_, ctx_b, string.repeat("s", 64)))
    |> mist.bind("127.0.0.1")
    |> mist.port(port)
    |> mist.start
  let assert Ok(socket) =
    ws_connect_erl(
      port,
      "/v1/connect?name=remote&os=linux&arch=x86_64",
      "Bearer " <> plaintext,
    )
  let assert Ok(connected) = ws_recv_text_erl(socket, 2000)
  assert string.contains(connected, "\"type\":\"connected\"")
  let assert Ok(_) =
    ws_send_text_erl(
      socket,
      "{\"type\":\"metadata\",\"capabilities\":{\"task_models\":{\"demo\":[\"model\"]}}}",
    )
  let auth_headers = [#("authorization", "Bearer test-admin")]
  let status = fn(ctx, id) {
    http_req(
      ctx,
      ghttp.Get,
      "/api/v1/monoid?workspace_id=" <> id,
      "",
      auth_headers,
    )
  }
  assert redis_mock.eventually(
    fn() {
      let response = status(ctx_a, w.id)
      response.status == 200
      && string.contains(simulate.read_body(response), "demo/model")
    },
    100,
  )
  let other_status = status(ctx_a, other.id)
  assert other_status.status == 200
  assert json.parse(
      simulate.read_body(other_status),
      decode.at(["stations"], decode.list(decode.dynamic)),
    )
    == Ok([])

  let created = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      process.send(
        created,
        monoid_a.create_chat(
          w.id,
          "rec_demo",
          "Demo recommendation",
          "Measure traces",
        ),
      )
    })
  let invite =
    ack_station_rpc(
      socket,
      "task.invite",
      json.object([
        #("chat_url", json.string("https://example.com/chats/demo")),
      ]),
    )
  assert string.contains(invite, "Demo recommendation")
  let put = ack_station_rpc(socket, "task.put", json.object([]))
  assert string.contains(put, "Measure traces")
  let assert Ok(Ok(#(created_chat, Some("https://example.com/chats/demo")))) =
    process.receive(created, 3000)

  // Persistent sequence allocation happens on A while the WebSocket is on B.
  let loop = Loop(..sample_loop(), workspace_id: w.id)
  let ensured = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      process.send(ensured, monoid_a.ensure_chat(loop, "First turn"))
    })
  let _ = ack_station_rpc(socket, "task.invite", json.object([]))
  let first = ack_station_rpc(socket, "task.put", json.object([]))
  assert json.parse(first, decode.at(["params", "through"], decode.int))
    == Ok(1)
  let assert Ok(Ok(#(loop_chat, _))) = process.receive(ensured, 3000)
  let result = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      process.send(result, monoid_a.send_turn(loop_chat, "Second turn"))
    })
  let second = ack_station_rpc(socket, "task.put", json.object([]))
  assert json.parse(second, decode.at(["params", "through"], decode.int))
    == Ok(2)
  assert process.receive(result, 3000) == Ok(Ok(Nil))
  let _ =
    process.spawn_unlinked(fn() {
      process.send(result, monoid_a.archive_chat(created_chat))
    })
  let leave = ack_station_rpc(socket, "task.leave", json.object([]))
  assert string.contains(leave, "open-loop-rec_demo")
  assert process.receive(result, 3000) == Ok(Ok(Nil))

  let _ =
    process.spawn_unlinked(fn() {
      process.send(
        result,
        monoid_a.resolve_chat_url(Loop(..loop, monoid_chat: Some(loop_chat)))
          |> result.replace(Nil),
      )
    })
  let _ = ack_station_rpc(socket, "task.invite", json.object([]))
  assert process.receive(result, 3000) == Ok(Ok(Nil))

  let revoked =
    http_req(
      ctx_a,
      ghttp.Post,
      "/api/v1/workspaces/" <> w.id <> "/tokens/" <> token.id <> "/revoke",
      "",
      auth_headers,
    )
  assert revoked.status == 200
  // No subsequent frame is sent. Frame authorization alone cannot pass this.
  assert ws_recv_text_erl(socket, 2000) == Error("closed")
  assert redis_mock.eventually(
    fn() { connector.list_stations_for_workspace(conn_a.data, w.id) == [] },
    100,
  )
  let readiness = fn() { http_req(ctx_a, ghttp.Get, "/readyz", "", []) }
  assert readiness().status == 200
  redis_mock.available(mock, False)
  redis_mock.drop_clients(mock)
  assert redis_mock.eventually(fn() { readiness().status == 503 }, 100)
  assert json.parse(
      simulate.read_body(readiness()),
      decode.at(["broker_healthy"], decode.bool),
    )
    == Ok(False)
  redis_mock.available(mock, True)
  assert redis_mock.eventually(fn() { readiness().status == 200 }, 160)
  ws_close_erl(socket)
  let _ = remove_dir_erl(data_dir)
  s3_loopback.stop(s3)
  broker.stop(broker_b)
  broker.stop(broker_a)
  redis_mock.stop(mock)
}

fn ack_station_rpc(
  socket: WsSock,
  method: String,
  response: json.Json,
) -> String {
  let assert Ok(raw) = ws_recv_text_erl(socket, 3000)
  assert json.parse(raw, decode.at(["method"], decode.string)) == Ok(method)
  let assert Ok(rpc_id) = json.parse(raw, decode.at(["id"], decode.string))
  let assert Ok(_) =
    ws_send_text_erl(
      socket,
      json.to_string(
        json.object([
          #("id", json.string(rpc_id)),
          #("type", json.string("response")),
          #("result", response),
        ]),
      ),
    )
  raw
}

pub fn monoid_connector_websocket_and_rpc_test() {
  let conn_dir = "/tmp/open_loop_conn_test_" <> random_hex(6)
  let storage = local_fs.new(conn_dir)
  let sequence_writing = process.new_subject()
  let post_writing = process.new_subject()
  let storage =
    storage_port.Storage(..storage, put_if_none_match: fn(path, body) {
      case path {
        "connector_seqs.json" -> {
          let release = process.new_subject()
          process.send(sequence_writing, #(process.self(), release))
          let assert Ok(Nil) = process.receive(release, 4000)
          Nil
        }
        _ -> Nil
      }
      storage.put_if_none_match(path, body)
    })
  let storage =
    storage_port.Storage(..storage, put_if_match: fn(path, etag, body) {
      let is_post = case bit_array.to_string(body) {
        Ok(json) ->
          json.parse(json, decode.at(["open-loop-loop_test_1"], decode.int))
          == Ok(6)
        Error(_) -> False
      }
      case path == "connector_seqs.json" && is_post {
        True -> {
          let release = process.new_subject()
          process.send(post_writing, #(process.self(), release))
          let assert Ok(Nil) = process.receive(release, 4000)
          Nil
        }
        False -> Nil
      }
      storage.put_if_match(path, etag, body)
    })
  let assert Ok(started_conn) = connector.start_with_storage(storage)
  let conn_hub = started_conn.data
  let client =
    connector.monoid_client(conn_hub, Some("https://loop.example.com"))
  let #(base_ctx, data_dir) =
    start_test_ctx_full(
      Some("global-admin-secret"),
      [],
      client,
      vcs.dry_run_vcs_provider(),
    )
  let ctx =
    ops.Context(
      ..base_ctx,
      connector: conn_hub,
      monoid_mode: "monoid_connector",
    )

  // Mint a dedicated per-workspace connector token (`ol_conn_*`)
  let assert Ok(ws) =
    workspace.create(ctx.workspaces, "Team Alpha", "gh:1001", "Alice")
  let assert Ok(#(conn_tok_info, conn_tok)) =
    workspace.create_token(
      ctx.workspaces,
      ws.id,
      workspace.ConnectorToken,
      "Office Mac",
      "gh:1001",
    )
  assert string.starts_with(conn_tok, "ol_conn_")

  // 0. Fail-closed: missing auth when auth_required=True rejects /v1/connect
  let no_auth_req = simulate.request(ghttp.Get, "/v1/connect?name=attacker")
  let verify_conn = fn(t) {
    workspace.verify_token(ctx.workspaces, t, workspace.ConnectorToken)
  }
  assert connector.verify_connector_auth(no_auth_req, True, verify_conn)
    == Error("missing Authorization: Bearer <ol_conn_...> workspace token")

  let port = free_port()
  let assert Ok(_) =
    mist.new(http.serve(_, ctx, "test-secret-key-base-0123456789abcdef"))
    |> mist.bind("127.0.0.1")
    |> mist.port(port)
    |> mist.start

  // 1. Global OPEN_LOOP_TOKEN and wrong tokens are rejected on /v1/connect
  let assert Error(denied_global) =
    ws_connect_erl(
      port,
      "/v1/connect?name=office-mac",
      "Bearer global-admin-secret",
    )
  assert string.contains(denied_global, "401")
  let assert Error(denied_hdr) =
    ws_connect_erl(port, "/v1/connect?name=office-mac", "Bearer wrong")
  assert string.contains(denied_hdr, "401")

  // 2. Valid workspace `ol_conn_*` token upgrades and sends `connected` frame
  let assert Ok(sock) =
    ws_connect_erl(
      port,
      "/v1/connect?name=office-mac&stillfail_workspace=ws_demo&os=darwin&arch=arm64",
      "Bearer " <> conn_tok,
    )
  let assert Ok(connected_raw) = ws_recv_text_erl(sock, 3000)
  assert string.contains(connected_raw, "\"type\":\"connected\"")
  assert string.contains(connected_raw, "\"tenant_name\":\"Open Loop\"")
  assert string.contains(connected_raw, "\"mcp\":{")
  assert string.contains(connected_raw, "\"url\":\"/mcp\"")
  assert string.contains(connected_raw, "\"workspace_id\":\"" <> ws.id <> "\"")

  // 3. Station sends metadata (including stillfail_workspace stations) + task.hello (fetched=4)
  let assert Ok(_) =
    ws_send_text_erl(
      sock,
      "{\"type\":\"metadata\",\"capabilities\":{\"tasks\":2,\"task_models\":{\"claude\":[\"opus\"]},\"stillfail_workspace\":{\"id\":\"ws_demo\",\"name\":\"Office\",\"station\":\"office-mac\",\"stations\":[{\"id\":\"st_peer\",\"name\":\"peer-mac\"},{\"id\":\"st_office_64hex\",\"name\":\"office-mac\"}]}},\"system_info\":{\"os\":\"darwin\",\"arch\":\"arm64\",\"hostname\":\"office-mac\"}}",
    )
  let assert Ok(_) =
    ws_send_text_erl(
      sock,
      "{\"id\":\"h1\",\"type\":\"request\",\"method\":\"task.hello\",\"params\":{\"tasks\":[{\"task\":\"open-loop-loop_test_1\",\"fetched\":4}]}}",
    )
  let assert Ok(hello_resp) = ws_recv_text_erl(sock, 3000)
  assert string.contains(hello_resp, "\"id\":\"h1\"")
  assert string.contains(hello_resp, "\"type\":\"response\"")

  let assert Ok(#(sequence_writer, _)) = process.receive(sequence_writing, 1500)
  let station_list = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      process.send(station_list, connector.list_stations(conn_hub))
    })
  let assert Ok([_]) = process.receive(station_list, 1000)
  process.kill(sequence_writer)

  let monoid_resp =
    http_req(ctx, ghttp.Get, "/api/v1/monoid", "", [
      #("authorization", "Bearer global-admin-secret"),
      #("x-open-loop-workspace", ws.id),
    ])
  assert monoid_resp.status == 200
  let monoid_body = simulate.read_body(monoid_resp)
  assert string.contains(monoid_body, "\"connected\":true")
  assert string.contains(monoid_body, "\"station_count\":1")
  assert string.contains(monoid_body, "office-mac")
  assert string.contains(monoid_body, "st_office_64hex")
  assert string.contains(monoid_body, "claude/opus")

  // 4. ensure_chat sends task.invite then task.put (seq 5 > fetched 4) and builds clickable still.fail URL
  let ws_loop = Loop(..sample_loop(), workspace_id: ws.id)
  let res_sub = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      process.send(res_sub, client.ensure_chat(ws_loop, "measure metric"))
    })
  let assert Ok(invite_raw) = ws_recv_text_erl(sock, 3000)
  assert string.contains(invite_raw, "\"method\":\"task.invite\"")
  assert string.contains(invite_raw, "\"open-loop-loop_test_1\"")
  let assert Ok(invite_id) =
    json.parse(invite_raw, decode.at(["id"], decode.string))
  let assert Ok(_) =
    ws_send_text_erl(
      sock,
      "{\"id\":\""
        <> invite_id
        <> "\",\"type\":\"response\",\"result\":{\"session\":\"comma-1:TASK:1796800001.000001\",\"thread\":\"TASK/1796800001.000001\"}}",
    )

  let assert Ok(#(_, release_seq)) = process.receive(sequence_writing, 1500)
  process.send(release_seq, Nil)
  let assert Ok(put1_raw) = ws_recv_text_erl(sock, 3000)
  assert string.contains(put1_raw, "\"method\":\"task.put\"")
  assert string.contains(put1_raw, "\"seq\":5")
  assert string.contains(put1_raw, "https://loop.example.com/mcp")
  let assert Ok(put1_id) =
    json.parse(put1_raw, decode.at(["id"], decode.string))
  let assert Ok(_) =
    ws_send_text_erl(
      sock,
      "{\"id\":\""
        <> put1_id
        <> "\",\"type\":\"response\",\"result\":{\"through\":5}}",
    )
  let assert Ok(Ok(#(chat_ref, chat_url))) = process.receive(res_sub, 3000)
  assert chat_ref
    == "monoid://connector/" <> ws.id <> "/office-mac/open-loop-loop_test_1"
  assert chat_url
    == Some(
      "https://app.still.fail/o/ws_demo/st_office_64hex/comma-1%3ATASK%3A1796800001.000001",
    )

  // 4b. resolve_chat_url idempotently backfills URL for legacy connector loops
  let resolve_sub = process.new_subject()
  let legacy_loop =
    Loop(..ws_loop, monoid_chat: Some(chat_ref), monoid_chat_url: None)
  let _ =
    process.spawn_unlinked(fn() {
      process.send(resolve_sub, client.resolve_chat_url(legacy_loop))
    })
  let assert Ok(inv2_raw) = ws_recv_text_erl(sock, 3000)
  assert string.contains(inv2_raw, "\"method\":\"task.invite\"")
  let assert Ok(inv2_id) =
    json.parse(inv2_raw, decode.at(["id"], decode.string))
  let assert Ok(_) =
    ws_send_text_erl(
      sock,
      "{\"id\":\""
        <> inv2_id
        <> "\",\"type\":\"response\",\"result\":{\"session\":\"comma-1:TASK:1796800001.000001\",\"thread\":\"TASK/1796800001.000001\"}}",
    )
  let assert Ok(Ok(resolved_url)) = process.receive(resolve_sub, 3000)
  assert resolved_url == chat_url

  // 4c. P1-1 negative test: resolve_chat_url NEVER falls back to another online station when target station is offline
  let offline_ref =
    "monoid://connector/" <> ws.id <> "/offline-station/open-loop-loop_test_1"
  let offline_loop =
    Loop(..ws_loop, monoid_chat: Some(offline_ref), monoid_chat_url: None)
  let assert Error(offline_err) = client.resolve_chat_url(offline_loop)
  assert string.contains(offline_err, "offline-station")
  // Confirm the other online station (`office-mac`) received zero stray task.invite frames
  let assert Error(_) = ws_recv_text_erl(sock, 150)

  // 5. A killed sequence writer answers the pending post with an error.
  let post =
    "{\"id\":\"p1\",\"type\":\"request\",\"method\":\"task.post\",\"params\":{\"task\":\"open-loop-loop_test_1\",\"session\":\"sess_1\",\"text\":\"Measured 340 bps\",\"key\":\"k1\",\"declared\":null}}"
  let assert Ok(_) = ws_send_text_erl(sock, post)
  let assert Ok(#(post_writer, _)) = process.receive(post_writing, 1500)
  process.kill(post_writer)
  let assert Ok(post_failed) = ws_recv_text_erl(sock, 3000)
  assert string.contains(post_failed, "\"id\":\"p1\"")
  assert string.contains(post_failed, "\"type\":\"error\"")

  // Retrying the same key allocates sequence 6 once.
  let assert Ok(_) = ws_send_text_erl(sock, post)
  let assert Ok(#(_, release_post)) = process.receive(post_writing, 1500)
  process.send(release_post, Nil)
  let assert Ok(post_resp) = ws_recv_text_erl(sock, 3000)
  assert string.contains(post_resp, "\"id\":\"p1\"")
  assert string.contains(post_resp, "\"seq\":6")

  let assert Ok(_) =
    ws_send_text_erl(
      sock,
      "{\"id\":\"p1-dup\",\"type\":\"request\",\"method\":\"task.post\",\"params\":{\"task\":\"open-loop-loop_test_1\",\"session\":\"sess_1\",\"text\":\"Measured 340 bps\",\"key\":\"k1\",\"declared\":null}}",
    )
  let assert Ok(post_dup_resp) = ws_recv_text_erl(sock, 3000)
  assert string.contains(post_dup_resp, "\"id\":\"p1-dup\"")
  assert string.contains(post_dup_resp, "\"seq\":6")

  // 6. send_turn -> seq 7, archive_chat -> task.leave
  let turn_sub = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      process.send(turn_sub, client.send_turn(chat_ref, "plan fix"))
    })
  let assert Ok(put2_raw) = ws_recv_text_erl(sock, 3000)
  assert string.contains(put2_raw, "\"seq\":7")
  let assert Ok(put2_id) =
    json.parse(put2_raw, decode.at(["id"], decode.string))
  let assert Ok(_) =
    ws_send_text_erl(
      sock,
      "{\"id\":\""
        <> put2_id
        <> "\",\"type\":\"response\",\"result\":{\"through\":7}}",
    )
  assert process.receive(turn_sub, 3000) == Ok(Ok(Nil))

  let arch_sub = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      process.send(arch_sub, client.archive_chat(chat_ref))
    })
  let assert Ok(leave_raw) = ws_recv_text_erl(sock, 3000)
  assert string.contains(leave_raw, "\"method\":\"task.leave\"")
  let assert Ok(leave_id) =
    json.parse(leave_raw, decode.at(["id"], decode.string))
  let assert Ok(_) =
    ws_send_text_erl(
      sock,
      "{\"id\":\"" <> leave_id <> "\",\"type\":\"response\",\"result\":{}}",
    )
  assert process.receive(arch_sub, 3000) == Ok(Ok(Nil))

  // 7. Revoking connector token immediately disconnects live WebSocket
  let rev_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/workspaces/"
        <> ws.id
        <> "/tokens/"
        <> conn_tok_info.id
        <> "/revoke",
      "",
      [#("authorization", "Bearer global-admin-secret")],
    )
  assert rev_resp.status == 200
  process.sleep(100)
  assert connector.list_stations_for_workspace(conn_hub, ws.id) == []
  ws_close_erl(sock)
  let assert Error(revoked_hdr) =
    ws_connect_erl(port, "/v1/connect?name=office-mac", "Bearer " <> conn_tok)
  assert string.contains(revoked_hdr, "401")

  // 8. Mint fresh token and verify restarting hub preserves persisted seq (> 7)
  let assert Ok(#(_, conn_tok2)) =
    workspace.create_token(
      ctx.workspaces,
      ws.id,
      workspace.ConnectorToken,
      "Office Mac 2",
      "gh:1001",
    )
  let assert Ok(restarted_conn) = connector.start_with_dir(conn_dir)
  let restarted_hub = restarted_conn.data
  let restarted_client =
    connector.monoid_client(restarted_hub, Some("https://loop.example.com"))
  let port2 = free_port()
  let ctx2 = ops.Context(..ctx, connector: restarted_hub)
  let assert Ok(_) =
    mist.new(http.serve(_, ctx2, "test-secret-key-base-0123456789abcdef"))
    |> mist.bind("127.0.0.1")
    |> mist.port(port2)
    |> mist.start
  let assert Ok(sock2) =
    ws_connect_erl(port2, "/v1/connect?name=office-mac", "Bearer " <> conn_tok2)
  let assert Ok(_) = ws_recv_text_erl(sock2, 3000)
  let turn2_sub = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      process.send(
        turn2_sub,
        restarted_client.send_turn(chat_ref, "after restart"),
      )
    })
  let assert Ok(put_after_restart) = ws_recv_text_erl(sock2, 3000)
  assert string.contains(put_after_restart, "\"seq\":8")
  ws_close_erl(sock2)

  let _ = remove_dir_erl(conn_dir)
  let _ = remove_dir_erl(data_dir)
}

pub fn workspace_equal_members_isolation_and_tokens_test() {
  let #(base_ctx, data_dir) = start_test_ctx(None)
  let gh_cfg =
    auth.AuthConfig(
      token: None,
      github_client_id: Some("gh_cid"),
      github_client_secret: Some("gh_sec"),
      github_allowed_users: ["alice"],
      github_allow_any: False,
      public_url: Some("https://loop.example.com"),
      session_key: auth.derive_session_key(None, Some("gh_sec"), None),
      github_oauth_base: "https://github.com",
      github_api_base: "https://api.github.com",
    )
  let ctx = ops.Context(..base_ctx, auth: gh_cfg)

  // Alice (allowlisted) gets personal workspace `ws_a`
  let assert Ok(alice_ws_list) =
    workspace.ensure_user(ctx.workspaces, "gh:1001", "alice")
  let assert [ws_a] = alice_ws_list
  let now_sec = auth.now_ms() / 1000
  let alice_cookie =
    "open_loop_session="
    <> auth.mint_session_cookie(gh_cfg, "gh:1001", "alice", "github", now_sec)

  // Alice creates a shared workspace `ws_team`
  let team_resp =
    http_req(ctx, ghttp.Post, "/api/v1/workspaces", "{\"name\":\"Core Team\"}", [
      #("cookie", alice_cookie),
      #("content-type", "application/json"),
    ])
  assert team_resp.status == 201
  let assert Ok(ws_team_id) =
    json.parse(
      simulate.read_body(team_resp),
      decode.at(["workspace", "id"], decode.string),
    )

  // Alice creates a reusable invite for `ws_team`
  let inv_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/workspaces/" <> ws_team_id <> "/invites",
      "",
      [#("cookie", alice_cookie)],
    )
  assert inv_resp.status == 201
  let inv_body = simulate.read_body(inv_resp)
  let assert Ok(inv_tok) =
    json.parse(inv_body, decode.at(["token"], decode.string))
  assert string.starts_with(inv_tok, "ol_inv_")
  assert string.contains(inv_body, "https://loop.example.com/?invite=")

  // Non-allowlisted Bob and Carol both join via the same reusable invite; re-accepting is idempotent
  let assert Ok(inv_id) =
    json.parse(inv_body, decode.at(["invite", "id"], decode.string))
  let assert Ok(joined_bob) =
    workspace.accept_invite(ctx.workspaces, inv_tok, "gh:3003", "bob")
  assert joined_bob.id == ws_team_id
  let assert Ok(joined_carol) =
    workspace.accept_invite(ctx.workspaces, inv_tok, "gh:4004", "carol")
  assert joined_carol.id == ws_team_id
  let assert Ok(rejoined_bob) =
    workspace.accept_invite(ctx.workspaces, inv_tok, "gh:3003", "bob")
  assert list.length(rejoined_bob.members) == 3
  let assert Ok(inv_after_reuse) =
    list.find(rejoined_bob.invites, fn(i) { i.id == inv_id })
  assert inv_after_reuse.used_by == ["gh:3003", "gh:4004"]

  // Revoking the reusable invite immediately stops further joins
  let rev_inv_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/workspaces/" <> ws_team_id <> "/invites/" <> inv_id <> "/revoke",
      "",
      [#("cookie", alice_cookie)],
    )
  assert rev_inv_resp.status == 200
  assert workspace.accept_invite(ctx.workspaces, inv_tok, "gh:5005", "dave")
    == Error(workspace.WsNotFound(
      "invite token is invalid, expired, or revoked",
    ))
  // Remove Carol so subsequent last-member checks stay on Alice + Bob
  let assert Ok(_) =
    workspace.remove_member(ctx.workspaces, ws_team_id, "gh:4004")

  // Bob's GitHub cookie is now valid because Bob is a workspace member
  let bob_cookie =
    "open_loop_session="
    <> auth.mint_session_cookie(gh_cfg, "gh:3003", "bob", "github", now_sec)

  // Alice creates loop in her private workspace `ws_a`
  let la_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Alice Private\",\"repo\":\"acme/a\",\"metric_name\":\"p95\",\"target_value\":100,\"baseline_value\":200}",
      [
        #("cookie", alice_cookie),
        #("content-type", "application/json"),
        #("x-open-loop-workspace", ws_a.id),
      ],
    )
  assert la_resp.status == 201
  let assert Ok(la_id) =
    json.parse(
      simulate.read_body(la_resp),
      decode.at(["loop", "id"], decode.string),
    )

  // Bob cannot see Alice's private loop (404) or query `ws_a` (403)
  let bob_get_la =
    http_req(ctx, ghttp.Get, "/api/v1/loops/" <> la_id, "", [
      #("cookie", bob_cookie),
    ])
  assert bob_get_la.status == 404
  let bob_patch_la =
    http_req(
      ctx,
      ghttp.Patch,
      "/api/v1/loops/" <> la_id,
      "{\"name\":\"Wrong workspace\"}",
      [#("cookie", bob_cookie), ..json_headers()],
    )
  assert bob_patch_la.status == 404
  assert string.contains(simulate.read_body(bob_patch_la), "resource not found")

  let bob_list_wsa =
    http_req(ctx, ghttp.Get, "/api/v1/loops", "", [
      #("cookie", bob_cookie),
      #("x-open-loop-workspace", ws_a.id),
    ])
  assert bob_list_wsa.status == 403

  // SSE event isolation: subscriber scoped to `ws_team` ignores `ws_a` events
  let ev_sub = process.new_subject()
  events.subscribe(ctx.hub, process.self(), fn(d) {
    case d.event.workspace_id == ws_team_id {
      True -> process.send(ev_sub, d.event.workspace_id <> ":" <> d.event.kind)
      False -> Nil
    }
  })
  let _ =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Alice Second\",\"repo\":\"acme/a\",\"metric_name\":\"p95\",\"target_value\":90,\"baseline_value\":180}",
      [
        #("cookie", alice_cookie),
        #("content-type", "application/json"),
        #("x-open-loop-workspace", ws_a.id),
      ],
    )
  assert process.receive(ev_sub, 150) == Error(Nil)

  // Equal member Bob can rename `ws_team`, create loops, and mint scoped tokens
  let rename_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/workspaces/" <> ws_team_id <> "/rename",
      "{\"name\":\"Platform Team\"}",
      [
        #("cookie", bob_cookie),
        #("content-type", "application/json"),
      ],
    )
  assert rename_resp.status == 200
  assert string.contains(simulate.read_body(rename_resp), "Platform Team")

  let lb_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Team Loop\",\"repo\":\"acme/t\",\"metric_name\":\"p95\",\"target_value\":80,\"baseline_value\":150}",
      [
        #("cookie", bob_cookie),
        #("content-type", "application/json"),
        #("x-open-loop-workspace", ws_team_id),
      ],
    )
  assert lb_resp.status == 201
  assert process.receive(ev_sub, 500) == Ok(ws_team_id <> ":loop.created")

  // Mint scoped MCP token `ol_mcp_*` for `ws_team`
  let mcp_tok_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/workspaces/" <> ws_team_id <> "/tokens",
      "{\"kind\":\"mcp\",\"label\":\"CI Agent\"}",
      [
        #("cookie", bob_cookie),
        #("content-type", "application/json"),
      ],
    )
  assert mcp_tok_resp.status == 201
  let assert Ok(mcp_tok) =
    json.parse(
      simulate.read_body(mcp_tok_resp),
      decode.at(["token"], decode.string),
    )
  assert string.starts_with(mcp_tok, "ol_mcp_")

  // Scoped MCP token can read `ws_team` loops, cannot read `ws_a` (404), cannot manage workspace (403)
  let mcp_list =
    http_req(ctx, ghttp.Get, "/api/v1/loops", "", [
      #("authorization", "Bearer " <> mcp_tok),
    ])
  assert mcp_list.status == 200
  assert string.contains(simulate.read_body(mcp_list), "Team Loop")
  assert !string.contains(simulate.read_body(mcp_list), "Alice Private")

  let mcp_get_la =
    http_req(ctx, ghttp.Get, "/api/v1/loops/" <> la_id, "", [
      #("authorization", "Bearer " <> mcp_tok),
    ])
  assert mcp_get_la.status == 404

  let mcp_admin_blocked =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/workspaces/" <> ws_team_id <> "/rename",
      "{\"name\":\"Hacked\"}",
      [
        #("authorization", "Bearer " <> mcp_tok),
        #("content-type", "application/json"),
      ],
    )
  assert mcp_admin_blocked.status == 403

  // Alice mints an MCP token + reusable invite in `ws_team` before being removed
  let alice_mcp_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/workspaces/" <> ws_team_id <> "/tokens",
      "{\"kind\":\"mcp\",\"label\":\"Alice CLI\"}",
      [
        #("cookie", alice_cookie),
        #("content-type", "application/json"),
      ],
    )
  assert alice_mcp_resp.status == 201
  let assert Ok(alice_mcp_tok) =
    json.parse(
      simulate.read_body(alice_mcp_resp),
      decode.at(["token"], decode.string),
    )
  let alice_inv2_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/workspaces/" <> ws_team_id <> "/invites",
      "",
      [#("cookie", alice_cookie)],
    )
  assert alice_inv2_resp.status == 201
  let assert Ok(alice_inv2_tok) =
    json.parse(
      simulate.read_body(alice_inv2_resp),
      decode.at(["token"], decode.string),
    )

  // P1-2: Erin joins via Alice's reusable invite and is removed -> invite is automatically revoked
  // so Erin cannot immediately re-join using the same link!
  let assert Ok(_) =
    workspace.accept_invite(ctx.workspaces, alice_inv2_tok, "gh:6006", "erin")
  let assert Ok(_) =
    workspace.remove_member(ctx.workspaces, ws_team_id, "gh:6006")
  assert workspace.accept_invite(
      ctx.workspaces,
      alice_inv2_tok,
      "gh:6006",
      "erin",
    )
    == Error(workspace.WsNotFound(
      "invite token is invalid, expired, or revoked",
    ))

  // Alice creates another active reusable invite before being removed; removing Alice revokes it too
  let alice_inv3_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/workspaces/" <> ws_team_id <> "/invites",
      "",
      [#("cookie", alice_cookie)],
    )
  assert alice_inv3_resp.status == 201
  let assert Ok(alice_inv3_tok) =
    json.parse(
      simulate.read_body(alice_inv3_resp),
      decode.at(["token"], decode.string),
    )

  // Equal member Bob can remove creator Alice; revokes Alice's tokens & active invites
  let rem_alice =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/workspaces/" <> ws_team_id <> "/members/remove",
      "{\"user_id\":\"gh:1001\"}",
      [
        #("cookie", bob_cookie),
        #("content-type", "application/json"),
      ],
    )
  assert rem_alice.status == 200
  let alice_revoked_mcp =
    http_req(ctx, ghttp.Get, "/api/v1/loops", "", [
      #("authorization", "Bearer " <> alice_mcp_tok),
    ])
  assert alice_revoked_mcp.status == 401
  assert workspace.accept_invite(
      ctx.workspaces,
      alice_inv3_tok,
      "gh:1001",
      "alice",
    )
    == Error(workspace.WsNotFound(
      "invite token is invalid, expired, or revoked",
    ))

  // P1-1: Legacy workspaces.json migration — already-consumed single-use invite ("used_by": "gh:999")
  // NEVER resurrects as reusable, while unused legacy invite ("used_by": null) remains reusable.
  let legacy_dir = "/tmp/open_loop_legacy_inv_" <> random_hex(6)
  let assert Ok(_) = ensure_dir_erl(legacy_dir)
  let consumed_hash =
    crypto.hash(crypto.Sha256, <<"ol_inv_legacy_consumed":utf8>>)
    |> bit_array.base16_encode
    |> string.lowercase
  let unused_hash =
    crypto.hash(crypto.Sha256, <<"ol_inv_legacy_unused":utf8>>)
    |> bit_array.base16_encode
    |> string.lowercase
  let future_exp = int.to_string(now_sec * 1000 + 600_000_000)
  let legacy_json =
    "[{\"id\":\"ws_leg\",\"name\":\"Legacy\",\"created_by\":\"gh:1\",\"created_at_ms\":1,\"updated_at_ms\":1,\"members\":[{\"user_id\":\"gh:1\",\"login\":\"a\",\"added_at_ms\":1}],\"invites\":[{\"id\":\"inv_used\",\"workspace_id\":\"ws_leg\",\"token_hash\":\""
    <> consumed_hash
    <> "\",\"created_by\":\"gh:1\",\"created_at_ms\":1,\"expires_at_ms\":"
    <> future_exp
    <> ",\"revoked_at_ms\":null,\"used_by\":\"gh:999\"},{\"id\":\"inv_open\",\"workspace_id\":\"ws_leg\",\"token_hash\":\""
    <> unused_hash
    <> "\",\"created_by\":\"gh:1\",\"created_at_ms\":1,\"expires_at_ms\":"
    <> future_exp
    <> ",\"revoked_at_ms\":null,\"used_by\":null}],\"tokens\":[]}]"
  let assert Ok(_) =
    write_atomic_erl(legacy_dir <> "/workspaces.json", legacy_json)
  let assert Ok(started_leg) = workspace.start_with_dir(legacy_dir)
  let leg_ws = started_leg.data
  assert workspace.accept_invite(
      leg_ws,
      "ol_inv_legacy_consumed",
      "gh:7007",
      "mallory",
    )
    == Error(workspace.WsNotFound(
      "invite token is invalid, expired, or revoked",
    ))
  let assert Ok(_) =
    workspace.accept_invite(leg_ws, "ol_inv_legacy_unused", "gh:7008", "frank")
  let assert Ok(_) =
    workspace.accept_invite(leg_ws, "ol_inv_legacy_unused", "gh:7009", "grace")
  let _ = remove_dir_erl(legacy_dir)

  // Fail-closed: corrupt workspaces.json refuses actor startup without overwriting
  let bad_ws_dir = "/tmp/open_loop_bad_ws_" <> random_hex(6)
  let assert Ok(_) = ensure_dir_erl(bad_ws_dir)
  let assert Ok(_) = write_atomic_erl(bad_ws_dir <> "/workspaces.json", "{bad")
  assert case workspace.start_with_dir(bad_ws_dir) {
    Error(_) -> True
    Ok(_) -> False
  }
  let _ = remove_dir_erl(bad_ws_dir)

  // Incompatible legacy loop JSON file is skipped in list_loops without breaking valid loops
  let assert Ok(_) =
    write_atomic_erl(
      data_dir <> "/loops/loop_legacy_broken.json",
      "{\"id\":\"loop_legacy_broken\",\"name\":\"Legacy\"}",
    )
  let bob_list_after_legacy =
    http_req(ctx, ghttp.Get, "/api/v1/loops", "", [
      #("cookie", bob_cookie),
      #("x-open-loop-workspace", ws_team_id),
    ])
  assert bob_list_after_legacy.status == 200
  assert string.contains(simulate.read_body(bob_list_after_legacy), "Team Loop")

  let rem_last =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/workspaces/" <> ws_team_id <> "/members/remove",
      "{\"user_id\":\"gh:3003\"}",
      [
        #("cookie", bob_cookie),
        #("content-type", "application/json"),
      ],
    )
  assert rem_last.status == 409

  // Cannot delete workspace while loops exist (409); deleting an empty workspace succeeds
  let del_nonempty =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/workspaces/" <> ws_team_id <> "/delete",
      "",
      [#("cookie", bob_cookie)],
    )
  assert del_nonempty.status == 409

  let empty_ws_resp =
    http_req(ctx, ghttp.Post, "/api/v1/workspaces", "{\"name\":\"Temp\"}", [
      #("cookie", bob_cookie),
      #("content-type", "application/json"),
    ])
  assert empty_ws_resp.status == 201
  let assert Ok(empty_ws_id) =
    json.parse(
      simulate.read_body(empty_ws_resp),
      decode.at(["workspace", "id"], decode.string),
    )
  let del_empty =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/workspaces/" <> empty_ws_id <> "/delete",
      "",
      [#("cookie", bob_cookie)],
    )
  assert del_empty.status == 200

  let _ = remove_dir_erl(data_dir)
}

pub fn mcp_scoped_filtering_connector_mcp_and_workspace_arg_test() {
  let #(base_ctx, data_dir) = start_test_ctx(Some("global-mcp-secret"))
  let auth_cfg =
    auth.AuthConfig(
      ..base_ctx.auth,
      public_url: Some("https://loop.example.com"),
    )
  let ctx = ops.Context(..base_ctx, auth: auth_cfg)

  let assert Ok(ws_a) = workspace.create(ctx.workspaces, "Alpha", "gh:1", "a")
  let assert Ok(ws_b) = workspace.create(ctx.workspaces, "Beta", "gh:2", "b")

  // Mint MCP token via API and verify mcp_url + auth_header fields
  let mint_mcp_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/workspaces/" <> ws_a.id <> "/tokens",
      "{\"kind\":\"mcp\",\"label\":\"CLI\"}",
      [
        #("authorization", "Bearer global-mcp-secret"),
        #("content-type", "application/json"),
      ],
    )
  assert mint_mcp_resp.status == 201
  let mint_mcp_body = simulate.read_body(mint_mcp_resp)
  let assert Ok(mcp_tok) =
    json.parse(mint_mcp_body, decode.at(["token"], decode.string))
  let assert Ok(mcp_url) =
    json.parse(mint_mcp_body, decode.at(["mcp_url"], decode.string))
  let assert Ok(auth_hdr) =
    json.parse(mint_mcp_body, decode.at(["auth_header"], decode.string))
  assert mcp_url == "https://loop.example.com/mcp"
  assert auth_hdr == "Authorization: Bearer " <> mcp_tok

  // Mint connector token for ws_a
  let assert Ok(#(conn_tok_meta, conn_tok)) =
    workspace.create_token(
      ctx.workspaces,
      ws_a.id,
      workspace.ConnectorToken,
      "Station",
      "gh:1",
    )

  // Check the complete tool list and the restricted lists for both scoped token types.
  let list_body =
    "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\",\"params\":{}}"
  let g_list_resp =
    http_req(ctx, ghttp.Post, "/mcp", list_body, [
      #("authorization", "Bearer global-mcp-secret"),
      #("content-type", "application/json"),
    ])
  assert g_list_resp.status == 200
  let assert Ok(g_tools) =
    json.parse(
      simulate.read_body(g_list_resp),
      decode.at(
        ["result", "tools"],
        decode.list(decode.at(["name"], decode.string)),
      ),
    )
  assert list.length(g_tools) == 41
  assert list.contains(g_tools, "workspace_create")
  assert list.contains(g_tools, "workspace_invite_preview")
  assert list.contains(g_tools, "loop_rebind_chat")
  assert list.contains(g_tools, "loop_recommend_metrics")

  let m_list_resp =
    http_req(ctx, ghttp.Post, "/mcp", list_body, [
      #("authorization", "Bearer " <> mcp_tok),
      #("content-type", "application/json"),
    ])
  assert m_list_resp.status == 200
  let assert Ok(m_tools) =
    json.parse(
      simulate.read_body(m_list_resp),
      decode.at(
        ["result", "tools"],
        decode.list(decode.at(["name"], decode.string)),
      ),
    )
  assert list.length(m_tools) == 28
  assert !list.contains(m_tools, "loop_recommend_metrics")
  assert list.contains(m_tools, "loop_recommendation_get")
  assert list.contains(m_tools, "loop_recommendation_submit")
  assert !list.contains(m_tools, "workspace_create")
  assert !list.contains(m_tools, "workspace_token_create")
  assert list.contains(m_tools, "workspace_list")
  assert list.contains(m_tools, "workspace_get")
  assert list.contains(m_tools, "loop_list")
  assert list.contains(m_tools, "loop_update")

  // Connector token (ol_conn_*) works on POST /mcp as ScopedMcp(ws_a), blocked on REST /api/v1/loops (401)
  let c_list_resp =
    http_req(ctx, ghttp.Post, "/mcp", list_body, [
      #("authorization", "Bearer " <> conn_tok),
      #("content-type", "application/json"),
    ])
  assert c_list_resp.status == 200
  let assert Ok(c_tools) =
    json.parse(
      simulate.read_body(c_list_resp),
      decode.at(
        ["result", "tools"],
        decode.list(decode.at(["name"], decode.string)),
      ),
    )
  assert c_tools == m_tools
  let c_rest_denied =
    http_req(ctx, ghttp.Get, "/api/v1/loops", "", [
      #("authorization", "Bearer " <> conn_tok),
    ])
  assert c_rest_denied.status == 401

  // GlobalToken can pass explicit `workspace_id` argument to loop_create, loop_list, monoid_status
  let create_ws_b_mcp =
    "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"loop_create\",\"arguments\":{\"workspace_id\":\""
    <> ws_b.id
    <> "\",\"name\":\"Beta Loop\",\"repo\":\"acme/beta\",\"metric_name\":\"p95\",\"target_value\":100,\"baseline_value\":250}}}"
  let create_b_resp =
    http_req(ctx, ghttp.Post, "/mcp", create_ws_b_mcp, [
      #("authorization", "Bearer global-mcp-secret"),
      #("content-type", "application/json"),
    ])
  assert create_b_resp.status == 200
  assert string.contains(simulate.read_body(create_b_resp), "\"isError\":false")

  let list_b_mcp =
    "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"loop_list\",\"arguments\":{\"workspace_id\":\""
    <> ws_b.id
    <> "\"}}}"
  let list_b_resp =
    http_req(ctx, ghttp.Post, "/mcp", list_b_mcp, [
      #("authorization", "Bearer global-mcp-secret"),
      #("content-type", "application/json"),
    ])
  assert list_b_resp.status == 200
  assert string.contains(simulate.read_body(list_b_resp), "Beta Loop")

  // REST query parameter `?workspace_id=...` parity
  let rest_b_resp =
    http_req(ctx, ghttp.Get, "/api/v1/loops?workspace_id=" <> ws_b.id, "", [
      #("authorization", "Bearer global-mcp-secret"),
    ])
  assert rest_b_resp.status == 200
  assert string.contains(simulate.read_body(rest_b_resp), "Beta Loop")

  // Conflicting header + workspace_id argument fails closed
  let conflict_resp =
    http_req(ctx, ghttp.Post, "/mcp", list_b_mcp, [
      #("authorization", "Bearer global-mcp-secret"),
      #("x-open-loop-workspace", ws_a.id),
      #("content-type", "application/json"),
    ])
  assert conflict_resp.status == 200
  assert string.contains(simulate.read_body(conflict_resp), "\"isError\":true")
  assert string.contains(simulate.read_body(conflict_resp), "invalid_argument")

  // ScopedMcp (ol_conn_*) cannot pass another workspace_id -> isError:true forbidden
  let conn_cross_resp =
    http_req(ctx, ghttp.Post, "/mcp", list_b_mcp, [
      #("authorization", "Bearer " <> conn_tok),
      #("content-type", "application/json"),
    ])
  assert conn_cross_resp.status == 200
  assert string.contains(
    simulate.read_body(conn_cross_resp),
    "\"isError\":true",
  )
  assert string.contains(simulate.read_body(conn_cross_resp), "forbidden")

  // Revoking ol_conn_* immediately invalidates POST /mcp access (401)
  let assert Ok(_) =
    workspace.revoke_token(ctx.workspaces, ws_a.id, conn_tok_meta.id)
  let c_revoked_resp =
    http_req(ctx, ghttp.Post, "/mcp", list_body, [
      #("authorization", "Bearer " <> conn_tok),
      #("content-type", "application/json"),
    ])
  assert c_revoked_resp.status == 401

  let _ = remove_dir_erl(data_dir)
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

pub fn multi_dimensional_metrics_goals_and_guardrails_test() {
  let #(ctx, _tmp) = start_test_ctx(None)

  // Validation: reject empty metrics, duplicate names, guardrail-only (0 goals), and mixed shorthand+metrics
  let bad_empty =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Bad Empty\",\"repo\":\"acme/api\",\"metrics\":[]}",
      json_headers(),
    )
  assert bad_empty.status == 400

  let bad_dup =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Bad Dup\",\"repo\":\"acme/api\",\"metrics\":[{\"name\":\"p95\",\"baseline_value\":300,\"target_value\":150},{\"name\":\"p95\",\"baseline_value\":300,\"target_value\":100}]}",
      json_headers(),
    )
  assert bad_dup.status == 400

  let bad_guardrail_only =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Guardrail Only\",\"repo\":\"acme/api\",\"metrics\":[{\"name\":\"err_bps\",\"baseline_value\":5,\"target_value\":10,\"direction\":\"lower\",\"role\":\"guardrail\"}]}",
      json_headers(),
    )
  assert bad_guardrail_only.status == 400

  let bad_mixed =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Mixed\",\"repo\":\"acme/api\",\"metric_name\":\"p95\",\"baseline_value\":300,\"target_value\":150,\"metrics\":[{\"name\":\"p95\",\"baseline_value\":300,\"target_value\":150}]}",
      json_headers(),
    )
  assert bad_mixed.status == 400

  let bad_guardrail_no_dir =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Guardrail Missing Dir\",\"repo\":\"acme/api\",\"metrics\":[{\"name\":\"p95\",\"baseline_value\":300,\"target_value\":150},{\"name\":\"coverage_pct\",\"baseline_value\":90,\"target_value\":80,\"role\":\"guardrail\"}]}",
      json_headers(),
    )
  assert bad_guardrail_no_dir.status == 400

  // Create a 3-dimensional loop: 2 goals (lower p95, higher rps) + 1 guardrail (error rate <= 10 bps)
  let create_body =
    "{\"name\":\"API Multi-Metric\",\"repo\":\"acme/api\",\"max_cycles\":4,\"metrics\":["
    <> "{\"name\":\"http_p95_ms\",\"unit\":\"ms\",\"baseline_value\":400,\"target_value\":200,\"direction\":\"lower\",\"role\":\"goal\"},"
    <> "{\"name\":\"throughput_rps\",\"unit\":\"rps\",\"baseline_value\":800,\"target_value\":1200,\"direction\":\"higher\",\"role\":\"goal\"},"
    <> "{\"name\":\"error_rate_bps\",\"unit\":\"bps\",\"baseline_value\":5,\"target_value\":10,\"direction\":\"lower\",\"role\":\"guardrail\"}"
    <> "]}"
  let created =
    http_req(ctx, ghttp.Post, "/api/v1/loops", create_body, json_headers())
  assert created.status == 201
  let created_txt = simulate.read_body(created)
  let assert Ok(loop_id) =
    json.parse(created_txt, decode.at(["loop", "id"], decode.string))
  assert string.contains(created_txt, "\"metric_name\":\"http_p95_ms\"")
  assert string.contains(created_txt, "\"throughput_rps\"")
  assert string.contains(created_txt, "\"guardrail\"")

  let run_cycle = fn(cycle_tag: String, post_metrics_json: String) -> #(
    String,
    String,
  ) {
    let sug =
      http_req(
        ctx,
        ghttp.Post,
        "/api/v1/loops/" <> loop_id <> "/suggestions",
        "{\"title\":\"Opt "
          <> cycle_tag
          <> "\",\"rationale\":\"Profiled hotspot\",\"expected_impact\":\"Improve p95 & rps\",\"confidence_pct\":85}",
        json_headers(),
      )
    assert sug.status == 201
    let sol =
      http_req(
        ctx,
        ghttp.Post,
        "/api/v1/loops/" <> loop_id <> "/solutions",
        "{\"title\":\"Plan "
          <> cycle_tag
          <> "\",\"summary\":\"Optimize pool\",\"tradeoffs\":\"None\",\"files_scope\":[\"src/pool.gleam\"],\"verification_plan\":\"bench\"}",
        json_headers(),
      )
    assert sol.status == 201
    let assert Ok(sol_id) =
      json.parse(
        simulate.read_body(sol),
        decode.at(["solution", "id"], decode.string),
      )
    let app =
      http_req(
        ctx,
        ghttp.Post,
        "/api/v1/loops/" <> loop_id <> "/solutions/" <> sol_id <> "/approve",
        "{}",
        json_headers(),
      )
    assert app.status == 202
    let assert Ok(run_id) =
      json.parse(
        simulate.read_body(app),
        decode.at(["run", "id"], decode.string),
      )
    let pr =
      http_req(
        ctx,
        ghttp.Post,
        "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/pr",
        "{\"pr_url\":\"dry-run://acme/api/pull/"
          <> cycle_tag
          <> "\",\"pr_number\":"
          <> cycle_tag
          <> ",\"test_summary\":\"ok\"}",
        json_headers(),
      )
    assert pr.status == 200
    let mg =
      http_req(
        ctx,
        ghttp.Post,
        "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/merged",
        "{}",
        json_headers(),
      )
    assert mg.status == 200
    // Partial reflection omitting guardrail/secondary dimensions must be rejected (409) so guardrails cannot be bypassed with stale pre-merge values
    case cycle_tag == "1" {
      True -> {
        let partial_ref =
          http_req(
            ctx,
            ghttp.Post,
            "/api/v1/loops/" <> loop_id <> "/reflections",
            "{\"learning\":\"Partial\",\"next_action\":\"next\",\"metric_after\":190}",
            json_headers(),
          )
        assert partial_ref.status == 409
        let partial_body = simulate.read_body(partial_ref)
        assert string.contains(partial_body, "throughput_rps")
        assert string.contains(partial_body, "error_rate_bps")
      }
      False -> Nil
    }
    let ref =
      http_req(
        ctx,
        ghttp.Post,
        "/api/v1/loops/" <> loop_id <> "/reflections",
        "{\"learning\":\"Measured "
          <> cycle_tag
          <> "\",\"next_action\":\"next\",\"metrics_after\":"
          <> post_metrics_json
          <> "}",
        json_headers(),
      )
    assert ref.status == 201
    let ref_body = simulate.read_body(ref)
    let assert Ok(stage) =
      json.parse(ref_body, decode.at(["loop", "stage"], decode.string))
    let assert Ok(verdict) =
      json.parse(ref_body, decode.at(["reflection", "verdict"], decode.string))
    #(stage, verdict)
  }

  // Cycle 1: primary goal http_p95_ms hits target (190 <= 200), but secondary goal throughput_rps is 1050 < 1200 -> NOT converged yet!
  let #(st1, v1) =
    run_cycle(
      "1",
      "{\"http_p95_ms\":190,\"throughput_rps\":1050,\"error_rate_bps\":6}",
    )
  assert v1 == "improved"
  assert st1 == "observing"

  // Cycle 2: BOTH goals hit target (180 <= 200, 1250 >= 1200), BUT guardrail error_rate_bps breaches (25 > 10) -> Regressed & blocks convergence!
  let #(st2, v2) =
    run_cycle(
      "2",
      "{\"http_p95_ms\":180,\"throughput_rps\":1250,\"error_rate_bps\":25}",
    )
  assert v2 == "regressed"
  assert st2 == "observing"

  // Cycle 3: BOTH goals meet targets AND guardrail back within bound (4 <= 10) -> Converged!
  let #(st3, v3) =
    run_cycle(
      "3",
      "{\"http_p95_ms\":185,\"throughput_rps\":1260,\"error_rate_bps\":4}",
    )
  assert v3 == "improved"
  assert st3 == "converged"
}

fn free_port() -> Int {
  let assert Ok(p) = free_port_erl()
  p
}

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String

@external(erlang, "open_loop_ffi", "ensure_dir")
fn ensure_dir_erl(dir: String) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "write_atomic")
fn write_atomic_erl(path: String, content: String) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "remove_dir_recursive")
fn remove_dir_erl(dir: String) -> Result(Nil, String)

pub fn monoid_chat_url_sanitization_and_legacy_backfill_test() {
  // 1. Strict HTTP(S) sanitization rejects non-HTTP schemes, userinfo, whitespace, and non-HTTPS origins
  assert model.sanitize_http_url(Some("javascript:alert(1)")) == None
  assert model.sanitize_http_url(Some("monoid://local/loop_1")) == None
  assert model.sanitize_http_url(Some(
      "https://app.still.fail@evil.example/o/ws/st/k",
    ))
    == None
  assert model.sanitize_http_url(Some("https://app.still.fail/o/ws/st/k\n"))
    == Some("https://app.still.fail/o/ws/st/k")
  assert model.sanitize_http_url(Some("https://app.still.fail/o/ws/st/bad key"))
    == None
  assert connector.build_monoid_chat_url(
      "https://app.still.fail/",
      Some("ws_1"),
      Some("st_1"),
      Some("comma:TASK:1796800001.1"),
    )
    == Some("https://app.still.fail/o/ws_1/st_1/comma%3ATASK%3A1796800001.1")
  assert connector.build_monoid_chat_url(
      "http://app.still.fail",
      Some("ws_1"),
      Some("st_1"),
      Some("comma:TASK:1"),
    )
    == None
  assert connector.build_monoid_chat_url(
      "https://app.still.fail?bad=1",
      Some("ws_1"),
      Some("st_1"),
      Some("comma:TASK:1"),
    )
    == None

  // 2. Worker asynchronously backfills monoid_chat_url on advance for active legacy connector loops
  let backfill_done = process.new_subject()
  let expected_url =
    "https://app.still.fail/o/01WS/02ST/comma%3ATASK%3A1796810957.726000"
  let backfill_client =
    monoid.MonoidClient(
      name: "monoid_connector",
      ensure_chat: fn(loop, _prompt) {
        Ok(#("monoid://connector/ws_local/st/open-loop-" <> loop.id, None))
      },
      create_chat: fn(_, _, _, _) { Error("offline") },
      resolve_chat_url: fn(loop) {
        process.send(backfill_done, loop.id)
        Ok(Some(expected_url))
      },
      send_turn: fn(_ref, _prompt) { Ok(Nil) },
      archive_chat: fn(_ref) { Ok(Nil) },
    )
  let #(ctx, _tmp) =
    start_test_ctx_custom(None, backfill_client, vcs.dry_run_vcs_provider())
  let c_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Backfill Test\",\"repo\":\"acme/web\",\"metric_name\":\"p95_ms\",\"baseline_value\":200,\"target_value\":100}",
      json_headers(),
    )
  assert c_resp.status == 201
  let assert Ok(loop_id) =
    json.parse(
      simulate.read_body(c_resp),
      decode.at(["loop", "id"], decode.string),
    )
  let assert Ok(loop0) = store.get_loop(ctx.store, loop_id)
  let assert Ok(_) =
    store.put_loop(
      ctx.store,
      Loop(
        ..loop0,
        monoid_chat: Some(
          "monoid://connector/ws_local/st/open-loop-" <> loop_id,
        ),
        monoid_chat_url: None,
      ),
    )

  let updated_ev = process.new_subject()
  events.subscribe(ctx.hub, process.self(), fn(d) {
    case d.event.kind == "loop.updated" && d.event.loop_id == loop_id {
      True ->
        case
          json.parse(
            json.to_string(d.event.payload),
            decode.at(["monoid_chat_url"], decode.string),
          )
        {
          Ok(url) if url == expected_url -> process.send(updated_ev, True)
          _ -> Nil
        }
      False -> Nil
    }
  })
  let adv =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert adv.status == 200
  let assert Ok(got_backfill_id) = process.receive(backfill_done, 2000)
  assert got_backfill_id == loop_id
  let assert Ok(True) = process.receive(updated_ev, 2000)
  let get_resp = http_req(ctx, ghttp.Get, "/api/v1/loops/" <> loop_id, "", [])
  assert get_resp.status == 200
  let assert Ok(got_url) =
    json.parse(
      simulate.read_body(get_resp),
      decode.at(["loop", "monoid_chat_url"], decode.string),
    )
  assert got_url == expected_url

  // 3. P1-2 negative test: Converged (archived) loop NEVER triggers resolve_chat_url on advance
  let c2_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Archived Loop\",\"repo\":\"acme/web\",\"metric_name\":\"p95_ms\",\"baseline_value\":200,\"target_value\":100}",
      json_headers(),
    )
  assert c2_resp.status == 201
  let assert Ok(conv_id) =
    json.parse(
      simulate.read_body(c2_resp),
      decode.at(["loop", "id"], decode.string),
    )
  let assert Ok(conv0) = store.get_loop(ctx.store, conv_id)
  let assert Ok(_) =
    store.put_loop(
      ctx.store,
      Loop(
        ..conv0,
        stage: model.Converged,
        monoid_chat: Some(
          "monoid://connector/ws_local/st/open-loop-" <> conv_id,
        ),
        monoid_chat_url: None,
      ),
    )
  let conv_adv =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> conv_id <> "/advance", "", [])
  assert conv_adv.status == 200
  assert string.contains(simulate.read_body(conv_adv), "already_converged")
  let assert Error(_) = process.receive(backfill_done, 150)
}

@external(erlang, "open_loop_ffi", "web_asset_from_dir")
fn web_asset_from_dir_erl(
  dir: String,
  path: String,
  accept_encoding: String,
) -> Result(#(String, String, String, String, BitArray), http.AssetError)

@external(erlang, "erlang", "byte_size")
fn bit_array_size_erl(bits: BitArray) -> Int

@external(erlang, "zlib", "gunzip")
fn gunzip_erl(bits: BitArray) -> BitArray

@external(erlang, "gleam@bit_array", "to_string")
fn bit_array_to_string(bits: BitArray) -> Result(String, Nil)

@external(erlang, "open_loop_test_ffi", "free_port")
fn free_port_erl() -> Result(Int, Nil)

pub type WsSock

@external(erlang, "open_loop_test_ffi", "ws_connect")
fn ws_connect_erl(
  port: Int,
  path: String,
  auth_header: String,
) -> Result(WsSock, String)

@external(erlang, "open_loop_test_ffi", "ws_send_text")
fn ws_send_text_erl(sock: WsSock, payload: String) -> Result(Nil, String)

@external(erlang, "open_loop_test_ffi", "ws_recv_text")
fn ws_recv_text_erl(sock: WsSock, timeout_ms: Int) -> Result(String, String)

@external(erlang, "open_loop_test_ffi", "ws_close")
fn ws_close_erl(sock: WsSock) -> Nil

@external(erlang, "open_loop_test_ffi", "generate_test_rsa_pem")
fn generate_test_rsa_pem_erl() -> String

pub fn github_app_workspace_isolation_fork_guard_and_manual_policy_test() {
  // 1. Generate a real 2048-bit RSA private key at test runtime & validate PEM normalization + RS256 JWT minting.
  let raw_pem = generate_test_rsa_pem_erl()
  let escaped_pem = string.replace(raw_pem, "\n", "\\n")
  let assert Ok(norm_pem) = github_app.normalize_private_key_pem(escaped_pem)
  assert github_app.normalize_private_key_pem("not-a-key")
    |> fn(r) {
      case r {
        Error(_) -> True
        Ok(_) -> False
      }
    }

  let verified_sha = "1234567890abcdef1234567890abcdef12345678"
  let merge_sha = "fedcba0987654321fedcba0987654321fedcba09"
  let branch_ref_holder = process.new_subject()
  let _ = branch_ref_holder

  // Start mock GitHub App + REST API server serving installation #777 (org "acme")
  let gh_handler = fn(req: request.Request(mist.Connection)) {
    case req.method, request.path_segments(req) {
      ghttp.Get, ["app", "installations", "777"] ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"id\":777,\"account\":{\"id\":9001,\"login\":\"acme\",\"type\":\"Organization\"},\"suspended_at\":null}",
          )),
        )
      ghttp.Post, ["login", "oauth", "access_token"] ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"access_token\":\"ghu_test_user\"}",
          )),
        )
      ghttp.Get, ["user"] ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string("{\"id\":1001,\"login\":\"alice\"}")),
        )
      ghttp.Get, ["user", "installations"] ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"total_count\":2,\"installations\":[{\"id\":777,\"account\":{\"id\":9001,\"login\":\"acme\",\"type\":\"Organization\"},\"suspended_at\":null},{\"id\":778,\"account\":{\"id\":9002,\"login\":\"beta\",\"type\":\"Organization\"},\"suspended_at\":null}]}",
          )),
        )
      ghttp.Post, ["app", "installations", "777", "access_tokens"] ->
        response.new(201)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"token\":\"ghs_inst_777_token\",\"expires_at\":\"2099-01-01T00:00:00Z\"}",
          )),
        )
      // PR #55 is from an external fork ("attacker/app") — MUST be rejected even if branch name matches!
      ghttp.Get, ["repos", "acme", "app", "pulls", "55"] ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"state\":\"open\",\"merged\":false,\"draft\":false,\"mergeable\":true,\"head\":{\"sha\":\""
            <> verified_sha
            <> "\",\"ref\":\"any\",\"repo\":{\"full_name\":\"attacker/app\"}},\"base\":{\"ref\":\"main\",\"repo\":{\"full_name\":\"acme/app\"}}}",
          )),
        )
      // PR #56 is same-repo and ready to squash-merge
      ghttp.Get, ["repos", "acme", "app", "pulls", "56"] ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"state\":\"open\",\"merged\":false,\"draft\":false,\"mergeable\":true,\"head\":{\"sha\":\""
            <> verified_sha
            <> "\",\"ref\":\"same\",\"repo\":{\"full_name\":\"acme/app\"}},\"base\":{\"ref\":\"main\",\"repo\":{\"full_name\":\"acme/app\"}}}",
          )),
        )
      ghttp.Get, ["repos", "acme", "app", "commits", _, "check-runs"] ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"total_count\":1,\"check_runs\":[{\"name\":\"ci\",\"status\":\"completed\",\"conclusion\":\"success\"}]}",
          )),
        )
      ghttp.Get, ["repos", "acme", "app", "commits", _, "status"] ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"state\":\"success\",\"total_count\":1}",
          )),
        )
      ghttp.Put, ["repos", "acme", "app", "pulls", "56", "merge"] ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string("{\"sha\":\"" <> merge_sha <> "\"}")),
        )
      _, _ ->
        response.new(404) |> response.set_body(mist.Bytes(bytes_tree.new()))
    }
  }
  let gh_port = free_port()
  let assert Ok(_) =
    mist.new(gh_handler)
    |> mist.bind("127.0.0.1")
    |> mist.port(gh_port)
    |> mist.start
  let gh_base = "http://127.0.0.1:" <> int.to_string(gh_port)

  let app_cfg =
    github_app.GitHubAppConfig(
      app_id: "12345",
      slug: "open-loop-test",
      private_key_pem: norm_pem,
      api_base: gh_base,
      oauth_base: gh_base,
      client_id: "Iv1.test",
      client_secret: "secret_test",
    )
  let assert Ok(jwt) = github_app.mint_app_jwt(app_cfg, 1_700_000_000)
  assert list.length(string.split(jwt, ".")) == 3

  let assert Ok(started_app) = github_app.start_actor(app_cfg)
  let gh_app = started_app.data

  // Boot test context using workspace-scoped GitHub App VCS provider
  let tmp_dir = "/tmp/open_loop_gh_app_test_" <> int.to_string(auth.now_ms())
  let ws_name = process.new_name("test_gh_ws")
  let hub_name = process.new_name("test_gh_hub")
  let conn_name = process.new_name("test_gh_conn")
  let sup_name = process.new_name("test_gh_sup")
  let reg_name = process.new_name("test_gh_reg")
  let rec_name = process.new_name("open_loop_recommendations" <> random_hex(4))
  let assert Ok(st) = store.start(tmp_dir)
  let ws_store = workspace.from_name(ws_name)
  let hub = events.from_name(hub_name)
  let conn_hub = connector.from_name(conn_name)
  let reg = registry.from_name(reg_name)
  let vcs_prov = vcs.github_app_provider(gh_app, ws_store, gh_base, False)
  let deps =
    worker.RuntimeDeps(
      store: st,
      hub:,
      monoid: monoid.local_client(),
      vcs: vcs_prov,
    )
  let assert Ok(_) =
    supervisor.new(supervisor.RestForOne)
    |> supervisor.add(workspace.supervised(tmp_dir, ws_name))
    |> supervisor.add(events.supervised(hub_name))
    |> supervisor.add(connector.supervised(tmp_dir, conn_name))
    |> supervisor.add(recommendations.supervised(
      rec_name,
      local_fs.new(tmp_dir),
      monoid.local_client().archive_chat,
    ))
    |> supervisor.add(registry.supervised(deps, sup_name, reg_name))
    |> supervisor.add(registry.worker_supervisor_spec(sup_name))
    |> supervisor.start

  let auth_cfg =
    auth.AuthConfig(
      token: None,
      github_client_id: Some("Iv1.test"),
      github_client_secret: Some("secret_test"),
      github_allowed_users: ["alice", "bob"],
      github_allow_any: False,
      public_url: Some("https://loop.example.com"),
      session_key: auth.derive_session_key(Some("test-key"), None, None),
      github_oauth_base: gh_base,
      github_api_base: gh_base,
    )
  let ctx =
    ops.Context(
      broker: broker.local(),
      store: st,
      hub:,
      registry: reg,
      connector: conn_hub,
      workspaces: ws_store,
      version: "0.2.0-test",
      auth: auth_cfg,
      allowed_hosts: [],
      monoid_mode: "local",
      monoid: monoid.local_client(),
      recommendations: recommendations.from_name(rec_name),
      vcs_mode: vcs_prov.name,
      github_app: Some(gh_app),
      can_merge_repo: vcs_prov.can_merge_repo,
      actor: auth.LocalAdmin,
      active_workspace: None,
    )

  // Two isolated workspaces: ws_a (alice) and ws_b (bob)
  let assert Ok(ws_a) =
    workspace.create(ws_store, "Acme Team", "gh:1001", "alice")
  let assert Ok(ws_b) =
    workspace.create(ws_store, "Other Team", "gh:2002", "bob")
  let alice_cookie =
    auth.session_cookie_name
    <> "="
    <> auth.mint_session_cookie(
      auth_cfg,
      "gh:1001",
      "alice",
      "github",
      auth.now_ms() / 1000,
    )

  // 2. Start GitHub App install flow for ws_a and complete callback with OAuth proof
  let start_req =
    simulate.request(
      ghttp.Get,
      "/api/v1/auth/github-app/install?workspace=" <> ws_a.id,
    )
    |> request.set_header("cookie", alice_cookie)
  let start_resp = http.handle_wisp(start_req, ctx)
  assert start_resp.status == 302
  let assert Ok(loc) = response.get_header(start_resp, "location")
  assert string.contains(loc, "/apps/open-loop-test/installations/new?state=")
  let assert Ok(state_cookie_hdr) =
    response.get_header(start_resp, "set-cookie")
  let assert Some(state_pair) =
    list.first(string.split(state_cookie_hdr, ";")) |> option.from_result
  let assert [_, state_val] = string.split(loc, "?state=")

  let cb_req =
    simulate.request(
      ghttp.Get,
      "/api/v1/auth/github-app/callback?installation_id=777&state="
        <> state_val
        <> "&code=valid_code",
    )
    |> request.set_header("cookie", alice_cookie <> "; " <> state_pair)
  let cb_resp = http.handle_wisp(cb_req, ctx)
  assert cb_resp.status == 302
  let assert Ok(cb_loc) = response.get_header(cb_resp, "location")
  assert cb_loc
    == "/w/" <> ws_a.id <> "/settings/github?github_notice=connected"

  // 3. Strict per-workspace isolation: ws_a can merge acme/app, ws_b CANNOT!
  assert vcs_prov.can_merge_repo(ws_a.id, "acme/app") == True
  assert vcs_prov.can_merge_repo(ws_b.id, "acme/app") == False

  // 4. Fork PR (#55 from attacker/app) MUST be rejected by parse + worker verification (P0-3)
  let assert Ok(vcs.PrOpen(head_repo:, base_repo:, ..)) =
    vcs_prov.get_pr_status(ws_a.id, "acme/app", 55)
  assert head_repo == Some("attacker/app")
  assert base_repo == Some("acme/app")

  // 5. Manual merge policy MUST block ScopedMcp agent tokens from calling run_record_merge (P1-5)
  let create_manual =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Manual Guard\",\"repo\":\"acme/app\",\"metric_name\":\"ms\",\"baseline_value\":100,\"target_value\":50,\"merge_policy\":\"manual\",\"cadence_seconds\":0}",
      [
        #("content-type", "application/json"),
        #("cookie", alice_cookie),
        #("x-open-loop-workspace", ws_a.id),
      ],
    )
  assert create_manual.status == 201
  let assert Ok(manual_loop_id) =
    json.parse(
      simulate.read_body(create_manual),
      decode.at(["loop", "id"], decode.string),
    )
  let assert Ok(#(_, mcp_tok)) =
    workspace.create_token(
      ws_store,
      ws_a.id,
      workspace.McpToken,
      "agent",
      "gh:1001",
    )
  let agent_merge =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> manual_loop_id <> "/runs/run_any/merged",
      "{}",
      [
        #("content-type", "application/json"),
        #("authorization", "Bearer " <> mcp_tok),
      ],
    )
  assert agent_merge.status == 403

  // 6. Unconfigured VCS mode MUST reject dry-run:// PRs and unverified commit_sha merges (P0-1)
  let #(unconf_ctx, _) =
    start_test_ctx_custom(
      None,
      monoid.local_client(),
      vcs.unconfigured_vcs_provider(),
    )
  let u_create =
    http_req(
      unconf_ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Prod Unconf\",\"repo\":\"acme/app\",\"metric_name\":\"ms\",\"baseline_value\":100,\"target_value\":50,\"cadence_seconds\":0}",
      json_headers(),
    )
  assert u_create.status == 201
  let assert Ok(u_id) =
    json.parse(
      simulate.read_body(u_create),
      decode.at(["loop", "id"], decode.string),
    )
  // Verify GET /api/v1/loops/{id} honestly reports github_connected: false
  let u_get = http_req(unconf_ctx, ghttp.Get, "/api/v1/loops/" <> u_id, "", [])
  assert u_get.status == 200
  assert json.parse(
      simulate.read_body(u_get),
      decode.at(["github_connected"], decode.bool),
    )
    == Ok(False)
  // Disconnect GitHub installation from ws_a -> can_merge_repo immediately becomes False
  let disc_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/workspaces/" <> ws_a.id <> "/github-installations/777/disconnect",
      "{}",
      [
        #("content-type", "application/json"),
        #("cookie", alice_cookie),
      ],
    )
  assert disc_resp.status == 200
  assert vcs_prov.can_merge_repo(ws_a.id, "acme/app") == False

  // 7. Reconnect an already-installed org via Connect Existing OAuth flow (P1-1) without uninstalling on GitHub,
  //    picking ONLY #777 (@acme) so #778 (@beta) is NOT leaked into ws_a.
  let conn_start =
    simulate.request(
      ghttp.Get,
      "/api/v1/auth/github-app/connect?workspace=" <> ws_a.id,
    )
    |> request.set_header("cookie", alice_cookie)
  let conn_resp = http.handle_wisp(conn_start, ctx)
  assert conn_resp.status == 302
  let assert Ok(conn_loc) = response.get_header(conn_resp, "location")
  assert string.contains(conn_loc, "/login/oauth/authorize?client_id=Iv1.test")
  let assert Ok(conn_cookie_hdr) = response.get_header(conn_resp, "set-cookie")
  let assert Some(conn_state_pair) =
    list.first(string.split(conn_cookie_hdr, ";")) |> option.from_result
  let assert [_, conn_state_val] = string.split(conn_loc, "&state=")

  let conn_cb =
    simulate.request(
      ghttp.Get,
      "/api/v1/auth/github-app/callback?code=valid_code&state="
        <> conn_state_val,
    )
    |> request.set_header("cookie", alice_cookie <> "; " <> conn_state_pair)
  let conn_cb_resp = http.handle_wisp(conn_cb, ctx)
  assert conn_cb_resp.status == 302
  let assert Ok(conn_cb_loc) = response.get_header(conn_cb_resp, "location")
  assert conn_cb_loc
    == "/w/" <> ws_a.id <> "/settings/github?github_notice=pick_account"

  let cand_resp =
    http_req(
      ctx,
      ghttp.Get,
      "/api/v1/auth/github-app/candidates?workspace=" <> ws_a.id,
      "",
      [#("cookie", alice_cookie)],
    )
  assert cand_resp.status == 200
  let cand_body = simulate.read_body(cand_resp)
  assert string.contains(cand_body, "\"acme\"")
  assert string.contains(cand_body, "\"beta\"")

  let bind_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/auth/github-app/connect",
      "{\"workspace_id\":\"" <> ws_a.id <> "\",\"installation_id\":777}",
      [
        #("content-type", "application/json"),
        #("cookie", alice_cookie),
      ],
    )
  assert bind_resp.status == 200
  assert vcs_prov.can_merge_repo(ws_a.id, "acme/app") == True
  assert vcs_prov.can_merge_repo(ws_a.id, "beta/app") == False

  // 8. setup_action=request redirects cleanly with install_requested notice (not invalid_state)
  let req_start =
    simulate.request(
      ghttp.Get,
      "/api/v1/auth/github-app/install?workspace=" <> ws_a.id,
    )
    |> request.set_header("cookie", alice_cookie)
  let req_resp = http.handle_wisp(req_start, ctx)
  let assert Ok(req_loc) = response.get_header(req_resp, "location")
  let assert Ok(req_cookie_hdr) = response.get_header(req_resp, "set-cookie")
  let assert Some(req_state_pair) =
    list.first(string.split(req_cookie_hdr, ";")) |> option.from_result
  let assert [_, req_state_val] = string.split(req_loc, "?state=")
  let req_cb =
    simulate.request(
      ghttp.Get,
      "/api/v1/auth/github-app/callback?setup_action=request&state="
        <> req_state_val,
    )
    |> request.set_header("cookie", alice_cookie <> "; " <> req_state_pair)
  let req_cb_resp = http.handle_wisp(req_cb, ctx)
  assert req_cb_resp.status == 302
  let assert Ok(req_cb_loc) = response.get_header(req_cb_resp, "location")
  assert req_cb_loc
    == "/w/" <> ws_a.id <> "/settings/github?github_notice=install_requested"
}

pub fn storage_migration_quarantine_readyz_and_persistent_wait_test() {
  // 1. P0-2: Startup schema migration recovers legacy v1 loop missing workspace_id and quarantines corrupt JSON
  let tmp_dir = "/tmp/open_loop_mig_test_" <> int.to_string(auth.now_ms())
  let assert Ok(_) = store.prepare_dirs(tmp_dir)
  let legacy_json =
    "{\"id\":\"loop_legacy_v1\",\"name\":\"Legacy Loop\",\"repo\":\"acme/web\",\"template\":\"custom\",\"stage\":\"observing\",\"metric_name\":\"ms\",\"target_value\":50,\"baseline_value\":100,\"current_value\":100,\"cycle\":1,\"max_cycles\":5,\"active_pr_url\":null,\"created_at_ms\":1000,\"updated_at_ms\":1000}"
  let assert Ok(_) =
    write_atomic_erl(tmp_dir <> "/loops/loop_legacy_v1.json", legacy_json)
  let assert Ok(_) =
    write_atomic_erl(tmp_dir <> "/loops/loop_corrupt.json", "{not-valid-json")

  let assert Ok(st) = store.open(tmp_dir)
  let h = store.health(st)
  assert h.writable == True
  assert h.migrated_records == 1
  assert h.active_skipped_records == 0
  assert h.quarantined_records == 1

  let assert Ok(migrated) = store.get_loop(st, "loop_legacy_v1")
  assert migrated.workspace_id == "ws_local"
  assert migrated.merge_method == model.Squash
  assert migrated.instructions == ""
  assert migrated.schema_version == model.current_schema_version
  // P1-3: Active legacy loops falling back to ws_local are paused so they don't spawn ghost workers
  assert migrated.stage == Paused
  assert migrated.paused_from == Some(Observing)
  let assert Ok(loops) = store.list_loops(st)
  assert list.length(loops) == 1

  // P1-2: Quarantined count persists across restart without breaking readiness
  let assert Ok(st2) = store.open(tmp_dir)
  let h2 = store.health(st2)
  assert h2.writable == True
  assert h2.active_skipped_records == 0
  assert h2.quarantined_records == 1
  assert h2.migrated_records == 0
  let _ = remove_dir_erl(tmp_dir)

  // 2. P1-8 + P2-13: /readyz returns 200 on healthy store with security headers, and /api/v1/health exposes sanitized storage summary
  let #(ctx, _) =
    start_test_ctx_custom(
      None,
      monoid.local_client(),
      vcs.unconfigured_vcs_provider(),
    )
  let ready_resp = http_req(ctx, ghttp.Get, "/readyz", "", [])
  assert ready_resp.status == 200
  assert response.get_header(ready_resp, "x-content-type-options")
    == Ok("nosniff")
  assert response.get_header(ready_resp, "x-frame-options") == Ok("DENY")
  let ready_body = simulate.read_body(ready_resp)
  assert string.contains(ready_body, "\"ready\":true")
  assert string.contains(ready_body, "\"active_skipped_records\":0")
  assert !string.contains(ready_body, "quarantined_files")

  let health_resp = http_req(ctx, ghttp.Get, "/api/v1/health", "", [])
  assert health_resp.status == 200
  let health_body = simulate.read_body(health_resp)
  assert string.contains(health_body, "\"active_skipped_records\":0")
  assert !string.contains(health_body, "quarantined_files")

  // 3. P1-1: Persistent Loop.wait saved on advance and automatically cleared on forward transition
  let create_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Wait Test\",\"repo\":\"acme/web\",\"metric_name\":\"ms\",\"baseline_value\":100,\"target_value\":50}",
      json_headers(),
    )
  assert create_resp.status == 201
  let assert Ok(loop_id) =
    json.parse(
      simulate.read_body(create_resp),
      decode.at(["loop", "id"], decode.string),
    )
  let adv_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/advance",
      "{}",
      json_headers(),
    )
  assert adv_resp.status == 200
  let get1 = http_req(ctx, ghttp.Get, "/api/v1/loops/" <> loop_id, "", [])
  assert get1.status == 200
  assert json.parse(
      simulate.read_body(get1),
      decode.at(["loop", "wait", "code"], decode.string),
    )
    == Ok("awaiting_agent")

  // Transitioning forward via suggestion_create clears persisted wait automatically
  let sug_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/suggestions",
      "{\"title\":\"Optimize query\",\"rationale\":\"Slow scan\",\"expected_impact\":\"-50ms\",\"confidence_pct\":90}",
      json_headers(),
    )
  assert sug_resp.status == 201
  let assert Ok(after_loop) = store.get_loop(ctx.store, loop_id)
  assert after_loop.wait == None
}

pub fn pr_merge_conflict_notifies_monoid_chat_and_retries_test() {
  let initial_sha = string.repeat("1", 40)
  let updated_sha = string.repeat("2", 40)
  let pr_url = "https://github.com/acme/storefront/pull/44"
  let branch = "open-loop/checkout-c1"
  let chat_ref = "https://monoid.example.com/c/pr-conflict"
  let pr_response = fn(sha, mergeable, state) {
    "{\"state\":\"open\",\"head\":{\"sha\":\""
    <> sha
    <> "\",\"ref\":\""
    <> branch
    <> "\",\"repo\":{\"full_name\":\"acme/storefront\"}},\"base\":{\"ref\":\"main\",\"repo\":{\"full_name\":\"acme/storefront\"}},\"mergeable\":"
    <> mergeable
    <> ",\"mergeable_state\":\""
    <> state
    <> "\"}"
  }
  let dirty = pr_response(initial_sha, "false", "dirty")
  let unexpected_merge = #(500, "Unexpected merge request")
  let assert Ok(actor.Started(data: github_state, ..)) =
    actor.new(#(dirty, unexpected_merge))
    |> actor.on_message(fn(current, message) {
      let #(update, reply) = message
      let next = option.unwrap(update, current)
      process.send(reply, next)
      actor.continue(next)
    })
    |> actor.start
  let set_github = fn(pr, merge) {
    let _ =
      process.call(github_state, 1000, fn(reply) {
        #(Some(#(pr, merge)), reply)
      })
    Nil
  }
  let merges = process.new_subject()
  let github_handler = fn(req: request.Request(mist.Connection)) {
    let #(status, body) = case req.method, request.path_segments(req) {
      ghttp.Get, ["repos", "acme", "storefront", "pulls", "44"] -> {
        let #(body, _) =
          process.call(github_state, 1000, fn(reply) { #(None, reply) })
        #(200, body)
      }
      ghttp.Get, ["repos", "acme", "storefront", "commits", _, "check-runs"] -> #(
        200,
        "{\"total_count\":1,\"check_runs\":[{\"name\":\"ci\",\"status\":\"completed\",\"conclusion\":\"success\"}]}",
      )
      ghttp.Get, ["repos", "acme", "storefront", "commits", _, "status"] -> #(
        200,
        "{\"state\":\"success\",\"total_count\":1}",
      )
      ghttp.Put, ["repos", "acme", "storefront", "pulls", "44", "merge"] -> {
        let assert Ok(req) = mist.read_body(req, 65_536)
        let assert Ok(body) = bit_array_to_string(req.body)
        process.send(merges, body)
        let #(_, #(status, message)) =
          process.call(github_state, 1000, fn(reply) { #(None, reply) })
        #(
          status,
          json.object([#("message", json.string(message))]) |> json.to_string,
        )
      }
      _, _ -> #(404, "{}")
    }
    response.new(status)
    |> response.set_header("content-type", "application/json")
    |> response.set_body(mist.Bytes(bytes_tree.from_string(body)))
  }
  let port = free_port()
  let assert Ok(_) =
    mist.new(github_handler)
    |> mist.bind("127.0.0.1")
    |> mist.port(port)
    |> mist.start
  let github =
    vcs.github_provider(
      "test-token",
      "http://127.0.0.1:" <> int.to_string(port),
    )

  let attempts = process.new_subject()
  let monoid_client =
    monoid.MonoidClient(..monoid.local_client(), send_turn: fn(ref, prompt) {
      process.call(attempts, 2000, fn(reply) {
        #(ref, prompt, process.self(), reply)
      })
    })
  let receive_feedback = fn(detail, outcome) {
    let assert Ok(#(ref, prompt, pid, reply)) = process.receive(attempts, 1000)
    assert ref == chat_ref
    assert string.contains(prompt, "PR FEEDBACK")
    assert string.contains(prompt, "Issue (merge_conflict)")
    assert string.contains(prompt, detail)
    assert string.contains(
      prompt,
      "rebase `"
        <> branch
        <> "` onto the latest `origin/main` without creating a merge commit",
    )
    assert string.contains(prompt, "`git push --force-with-lease`")
    assert string.contains(
      prompt,
      "`run_report_pr` with the new verified `head_sha`",
    )
    let selector =
      process.new_selector()
      |> process.select_specific_monitor(process.monitor(pid), fn(down) { down })
    process.send(reply, outcome)
    // The sender posts PromptFinished to the worker before exiting.
    let assert Ok(_) = process.selector_receive(selector, 1000)
    Nil
  }

  let #(ctx, _) = start_test_ctx_custom(None, monoid_client, github)
  let loop =
    Loop(
      ..sample_loop(),
      stage: Building,
      merge_policy: ManualReview,
      merge_method: model.Rebase,
      cadence_ms: 0,
      monoid_chat: Some(chat_ref),
      monoid_chat_url: Some(chat_ref),
    )
  let run_id = "run_pr_conflict"
  let assert Ok(_) = store.put_loop(ctx.store, loop)
  let assert Ok(_) =
    store.put_run(
      ctx.store,
      model.BuildRun(
        id: run_id,
        loop_id: loop.id,
        solution_id: "sol_pr_conflict",
        cycle: loop.cycle,
        branch:,
        status: "running",
        monoid_chat: loop.monoid_chat,
        head_sha: None,
        pr_url: None,
        pr_number: None,
        merge_commit_sha: None,
        test_summary: "",
        metric_before: loop.current_value,
        metrics_before: dict.new(),
        log_excerpt: "",
        started_at_ms: auth.now_ms(),
        finished_at_ms: None,
      ),
    )
  let path = "/api/v1/loops/" <> loop.id
  let post = fn(suffix, body) {
    http_req(ctx, ghttp.Post, path <> suffix, body, json_headers())
  }
  let report = fn(sha) {
    post(
      "/runs/" <> run_id <> "/pr",
      "{\"pr_url\":\""
        <> pr_url
        <> "\",\"pr_number\":44,\"head_sha\":\""
        <> sha
        <> "\",\"test_summary\":\"verified\"}",
    )
  }
  let check_wait = fn(code) {
    let assert Ok(saved) = store.get_loop(ctx.store, loop.id)
    let assert Some(wait) = saved.wait
    assert wait.code == code
  }
  let offline = process.new_subject()
  let conflict_wait = process.new_subject()
  events.subscribe(ctx.hub, process.self(), fn(delivery) {
    let event = delivery.event
    case event.loop_id == loop.id && event.kind == "loop.updated" {
      True ->
        case
          json.parse(
            json.to_string(event.payload),
            decode.at(["wait", "code"], decode.string),
          )
        {
          Ok("station_offline") -> process.send(offline, Nil)
          Ok("pr_merge_conflict") -> process.send(conflict_wait, Nil)
          _ -> Nil
        }
      False -> Nil
    }
  })

  assert report(initial_sha).status == 200
  assert post("/advance", "").status == 409
  assert process.receive(conflict_wait, 1000) == Ok(Nil)
  check_wait("pr_merge_conflict")
  receive_feedback(
    "has a merge conflict against 'main'",
    Error("No Monoid Station connected"),
  )
  let assert Ok(Nil) = process.receive(offline, 1000)
  assert process.receive(merges, 0) == Error(Nil)

  // Enabling auto-merge schedules a real Tick immediately. It retries the same
  // conflict feedback, while the dirty PR still never reaches the merge endpoint.
  let switched =
    http_req(
      ctx,
      ghttp.Patch,
      path,
      "{\"merge_policy\":\"auto\"}",
      json_headers(),
    )
  assert switched.status == 200
  receive_feedback("has a merge conflict against 'main'", Ok(Nil))
  // The Tick starts the feedback send before persisting its wait state.
  assert process.receive(conflict_wait, 1000) == Ok(Nil)
  check_wait("pr_merge_conflict")
  assert process.receive(merges, 0) == Error(Nil)

  // Two more distinct conflicts exhaust the successful-feedback budget for this SHA.
  list.each(
    [
      #(405, "Pull Request is not mergeable"),
      #(422, "This branch cannot be rebased due to conflicts"),
    ],
    fn(merge_result) {
      set_github(pr_response(initial_sha, "true", "behind"), merge_result)
      let poll = post("/advance", "")
      assert poll.status == 409
      assert string.contains(simulate.read_body(poll), merge_result.1)
      check_wait("pr_merge_conflict")
      let assert Ok(payload) = process.receive(merges, 1000)
      assert json.parse(payload, decode.at(["sha"], decode.string))
        == Ok(initial_sha)
      receive_feedback(merge_result.1, Ok(Nil))
    },
  )
  assert post("/advance", "").status == 409
  let assert Ok(_) = process.receive(merges, 1000)
  assert process.receive(attempts, 50) == Error(Nil)

  set_github(pr_response(updated_sha, "null", "unknown"), unexpected_merge)
  assert report(updated_sha).status == 200
  let pending = post("/advance", "")
  assert pending.status == 200
  check_wait("awaiting_pr_checks")
  assert process.receive(merges, 0) == Error(Nil)

  // A 409 reporting ref movement requests another GET rather than prompting
  // from a stale snapshot. When the base has moved, that GET can report a conflict.
  list.each(
    ["Head branch was modified", "Base branch was modified"],
    fn(message) {
      set_github(pr_response(updated_sha, "true", "behind"), #(409, message))
      assert post("/advance", "").status == 200
      check_wait("awaiting_pr_checks")
      let assert Ok(_) = process.receive(merges, 1000)
    },
  )

  set_github(pr_response(updated_sha, "false", "dirty"), unexpected_merge)
  assert post("/advance", "").status == 409
  check_wait("pr_merge_conflict")
  receive_feedback("has a merge conflict against 'main'", Ok(Nil))
  assert process.receive(merges, 0) == Error(Nil)
}

pub fn watchdogs_pr_feedback_rebind_rate_limit_and_invite_preview_test() {
  // 1. P1-9: Rate-limit Retry-After parsing and production cadence floor (>= 30s)
  assert vcs.parse_rate_limit_retry_sec(
      "GitHub rate limit exceeded; retry after 42s",
    )
    == Some(42)
  assert vcs.parse_rate_limit_retry_sec("GitHub merge_pr rejected (HTTP 500)")
    == None
  assert vcs.parse_rate_limit_retry_sec(
      "unrelated transport error; retry after 15s",
    )
    == None

  let spy_sub = process.new_subject()
  let spy_monoid =
    monoid.MonoidClient(
      name: "spy_mcp",
      ensure_chat: fn(loop, _prompt) {
        let ref_id = "monoid://spy/" <> loop.id <> "/" <> random_hex(6)
        process.send(spy_sub, "ensure:" <> ref_id)
        Ok(#(ref_id, None))
      },
      send_turn: fn(chat_ref, prompt) {
        process.send(spy_sub, "turn:" <> chat_ref <> "|" <> prompt)
        Ok(Nil)
      },
      create_chat: fn(_, _, _, _) { Error("offline") },
      resolve_chat_url: fn(_loop) { Ok(None) },
      archive_chat: fn(_ref) { Ok(Nil) },
    )
  let conflict_vcs =
    vcs.VcsProvider(
      name: "github",
      web_origin: "https://github.com",
      can_merge_repo: fn(_ws, _repo) { True },
      open_pr: fn(_ws, _spec) { Error("unused") },
      get_pr_status: fn(_ws, _repo, _pr_num) {
        Ok(vcs.PrOpen(
          head_sha: Some("1111111111111111111111111111111111111111"),
          head_ref: Some("open-loop/branch-1"),
          base_ref: Some("main"),
          head_repo: Some("acme/web"),
          base_repo: Some("acme/web"),
          draft: False,
          mergeable: Some(False),
          mergeable_state: Some("dirty"),
        ))
      },
      get_checks_status: fn(_ws, _repo, _sha) { Ok(vcs.ChecksPassed) },
      merge_pr: fn(_ws, _repo, _num, _method, _title, _sha) {
        Error("GitHub rate limit exceeded; retry after 90s")
      },
    )
  let #(ctx, _) = start_test_ctx_custom(None, spy_monoid, conflict_vcs)

  // Non-dry-run mode rejects cadence_seconds < 30 (except 0 = manual)
  let bad_cad =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Fast Poll\",\"repo\":\"acme/web\",\"metric_name\":\"ms\",\"baseline_value\":100,\"target_value\":50,\"cadence_seconds\":5}",
      json_headers(),
    )
  assert bad_cad.status == 400

  let create_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops",
      "{\"name\":\"Hardening Loop\",\"repo\":\"acme/web\",\"metric_name\":\"ms\",\"baseline_value\":100,\"target_value\":50,\"cadence_seconds\":30}",
      json_headers(),
    )
  assert create_resp.status == 201
  let assert Ok(loop_id) =
    json.parse(
      simulate.read_body(create_resp),
      decode.at(["loop", "id"], decode.string),
    )

  // 2. P1-2: Initial advance binds chat & stamps last_prompt_at_ms; overdue SLA triggers watchdog reminder then agent_unresponsive
  let adv0 =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert adv0.status == 200
  let assert Ok(ensure_ev) = process.receive(spy_sub, 1000)
  assert string.starts_with(ensure_ev, "ensure:")
  let assert Ok(l0) = store.get_loop(ctx.store, loop_id)
  assert option.is_some(l0.last_prompt_at_ms)

  // Simulate SLA expiry (> 30 min ago) via real autonomous OTP Tick:
  // (a) retry_count=0 -> sends [Reminder #1] and increments prompt_retry_count to 1
  let stale_ts = auth.now_ms() - 2_000_000
  let wd_loop_1 =
    Loop(
      ..l0,
      id: "loop_wd_retry",
      cadence_ms: 40,
      monoid_chat: Some("monoid://spy/wd/1"),
      last_prompt_at_ms: Some(stale_ts),
      prompt_retry_count: 0,
      wait: None,
    )
  let assert Ok(_) = store.put_loop(ctx.store, wd_loop_1)
  let assert Ok(_) = registry.worker_for(ctx.registry, "loop_wd_retry")
  let assert Ok(rem_msg) = process.receive(spy_sub, 1000)
  assert string.contains(rem_msg, "[Reminder #1]")
  let assert Ok(wd_after_1) = store.get_loop(ctx.store, "loop_wd_retry")
  assert wd_after_1.prompt_retry_count == 1
  let _ = http_req(ctx, ghttp.Post, "/api/v1/loops/loop_wd_retry/pause", "", [])

  // (b) retry_count=2 (budget exhausted) -> autonomous Tick marks wait.code == "agent_unresponsive" without spamming chat
  let wd_loop_2 =
    Loop(
      ..l0,
      id: "loop_wd_unresp",
      cadence_ms: 40,
      monoid_chat: Some("monoid://spy/wd/2"),
      last_prompt_at_ms: Some(stale_ts),
      prompt_retry_count: 2,
      wait: None,
    )
  let assert Ok(_) = store.put_loop(ctx.store, wd_loop_2)
  let assert Ok(_) = registry.worker_for(ctx.registry, "loop_wd_unresp")
  assert redis_mock.eventually(
    fn() {
      case store.get_loop(ctx.store, "loop_wd_unresp") {
        Ok(Loop(wait: Some(w), ..)) -> w.code == "agent_unresponsive"
        _ -> False
      }
    },
    100,
  )
  let _ =
    http_req(ctx, ghttp.Post, "/api/v1/loops/loop_wd_unresp/pause", "", [])
  assert process.receive(spy_sub, 50) == Error(Nil)

  // Manual rebind_chat (P1-4 & P1-A): rebinding in Suggesting immediately dispatches PLAN prompt to fresh session!
  let sug_resp =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/suggestions",
      "{\"title\":\"Speed up render\",\"rationale\":\"Hot loop\",\"expected_impact\":\"-25ms\",\"confidence_pct\":85}",
      json_headers(),
    )
  assert sug_resp.status == 201
  let old_chat = l0.monoid_chat
  let rebind_resp =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/rebind", "", [])
  assert rebind_resp.status == 200
  let assert Ok(rebind_ev) = process.receive(spy_sub, 1000)
  assert string.starts_with(rebind_ev, "ensure:")
  let assert Ok(rebind_plan) = process.receive(spy_sub, 1000)
  assert string.contains(rebind_plan, "PLAN")
  let assert Ok(l_rebound) = store.get_loop(ctx.store, loop_id)
  assert l_rebound.monoid_chat != old_chat
  assert l_rebound.prompt_retry_count == 0

  // 3. P1-3: Merge conflict in AwaitingPrReview notifies Monoid chat with PR FEEDBACK prompt (deduped)
  let sha1 = "1111111111111111111111111111111111111111"
  let run_id = "run_conflict_test"
  let assert Ok(_) =
    store.put_run(
      ctx.store,
      model.BuildRun(
        id: run_id,
        loop_id:,
        solution_id: "sol_1",
        cycle: 1,
        branch: "open-loop/branch-1",
        status: "pr_opened",
        monoid_chat: l_rebound.monoid_chat,
        head_sha: Some(sha1),
        pr_url: Some("https://github.com/acme/web/pull/44"),
        pr_number: Some(44),
        merge_commit_sha: None,
        test_summary: "opened",
        metric_before: 100,
        metrics_before: dict.new(),
        log_excerpt: "",
        started_at_ms: 1000,
        finished_at_ms: Some(2000),
      ),
    )
  let assert Ok(_) =
    store.put_loop(
      ctx.store,
      Loop(
        ..l_rebound,
        stage: AwaitingPrReview,
        active_pr_url: Some("https://github.com/acme/web/pull/44"),
        active_pr_number: Some(44),
      ),
    )
  let poll1 =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert poll1.status == 409
  assert string.contains(simulate.read_body(poll1), "merge conflict")
  let assert Ok(fb_msg) = process.receive(spy_sub, 1000)
  assert string.contains(fb_msg, "PR FEEDBACK")
  assert string.contains(fb_msg, "merge_conflict")
  let assert Ok(l_conf) = store.get_loop(ctx.store, loop_id)
  assert case l_conf.wait {
    Some(w) -> w.code == "pr_merge_conflict"
    None -> False
  }
  // Second poll with identical conflict & same head SHA does NOT spam Monoid chat again
  let poll2 =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert poll2.status == 409
  assert process.receive(spy_sub, 150) == Error(Nil)

  // P1-B: Re-confirming PR with updated SHA resets pr_feedback_key & clears wait,
  // so if the new commit still conflicts/fails, Monoid chat IS notified again!
  let reconf =
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/" <> loop_id <> "/runs/" <> run_id <> "/pr",
      "{\"pr_url\":\"https://github.com/acme/web/pull/44\",\"pr_number\":44,\"head_sha\":\""
        <> sha1
        <> "\",\"test_summary\":\"re-tested\"}",
      json_headers(),
    )
  assert reconf.status == 200
  let assert Ok(l_after_reconf) = store.get_loop(ctx.store, loop_id)
  assert l_after_reconf.wait == None
  let poll3 =
    http_req(ctx, ghttp.Post, "/api/v1/loops/" <> loop_id <> "/advance", "", [])
  assert poll3.status == 409
  let assert Ok(fb_msg2) = process.receive(spy_sub, 1000)
  assert string.contains(fb_msg2, "PR FEEDBACK")
  assert string.contains(fb_msg2, "merge_conflict")

  // 4. P1-10: Invite preview returns workspace metadata without joining, then accept joins
  let assert Ok(ws_team) =
    workspace.create(ctx.workspaces, "Platform Core", "gh:101", "alice")
  let assert Ok(#(_inv, inv_tok)) =
    workspace.create_invite(ctx.workspaces, ws_team.id, "gh:101")
  let assert Ok(prev1) =
    workspace.preview_invite(ctx.workspaces, inv_tok, "gh:202")
  assert prev1.workspace_id == ws_team.id
  assert prev1.workspace_name == "Platform Core"
  assert prev1.member_count == 1
  assert prev1.already_member == False
  assert workspace.is_member(ctx.workspaces, ws_team.id, "gh:202") == False

  let assert Ok(_) =
    workspace.accept_invite(ctx.workspaces, inv_tok, "gh:202", "bob")
  let assert Ok(prev2) =
    workspace.preview_invite(ctx.workspaces, inv_tok, "gh:202")
  assert prev2.already_member == True
  assert prev2.member_count == 2
}

pub fn github_app_install_without_code_chains_oauth_test() {
  let raw_pem = generate_test_rsa_pem_erl()
  let assert Ok(norm_pem) = github_app.normalize_private_key_pem(raw_pem)

  // Mock GitHub API with:
  // - org installation #777 (active, accessible to alice gh:1001, NOT bob gh:2002)
  // - org installation #888 (suspended)
  let gh_handler = fn(req: request.Request(mist.Connection)) {
    case req.method, request.path_segments(req) {
      ghttp.Get, ["app", "installations", "777"] ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"id\":777,\"account\":{\"id\":9001,\"login\":\"acme\",\"type\":\"Organization\"},\"suspended_at\":null}",
          )),
        )
      ghttp.Get, ["app", "installations", "888"] ->
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"id\":888,\"account\":{\"id\":9002,\"login\":\"paused-org\",\"type\":\"Organization\"},\"suspended_at\":\"2026-12-01T00:00:00Z\"}",
          )),
        )
      ghttp.Post, ["login", "oauth", "access_token"] -> {
        let body_str = case mist.read_body(req, 4096) {
          Ok(r) ->
            case bit_array.to_string(r.body) {
              Ok(s) -> s
              Error(_) -> ""
            }
          Error(_) -> ""
        }
        let tok = case string.contains(body_str, "bob_code") {
          True -> "ghu_bob"
          False -> "ghu_alice"
        }
        response.new(200)
        |> response.set_header("content-type", "application/json")
        |> response.set_body(
          mist.Bytes(bytes_tree.from_string(
            "{\"access_token\":\"" <> tok <> "\"}",
          )),
        )
      }
      ghttp.Get, ["user"] ->
        case request.get_header(req, "authorization") {
          Ok("Bearer ghu_bob") ->
            response.new(200)
            |> response.set_header("content-type", "application/json")
            |> response.set_body(
              mist.Bytes(bytes_tree.from_string(
                "{\"id\":2002,\"login\":\"bob\"}",
              )),
            )
          _ ->
            response.new(200)
            |> response.set_header("content-type", "application/json")
            |> response.set_body(
              mist.Bytes(bytes_tree.from_string(
                "{\"id\":1001,\"login\":\"alice\"}",
              )),
            )
        }
      ghttp.Get, ["user", "installations"] ->
        case request.get_header(req, "authorization") {
          Ok("Bearer ghu_bob") ->
            // Bob has access to org #779 only, NOT #777
            response.new(200)
            |> response.set_header("content-type", "application/json")
            |> response.set_body(
              mist.Bytes(bytes_tree.from_string(
                "{\"total_count\":1,\"installations\":[{\"id\":779,\"account\":{\"id\":9003,\"login\":\"other\",\"type\":\"Organization\"},\"suspended_at\":null}]}",
              )),
            )
          _ ->
            response.new(200)
            |> response.set_header("content-type", "application/json")
            |> response.set_body(
              mist.Bytes(bytes_tree.from_string(
                "{\"total_count\":2,\"installations\":[{\"id\":777,\"account\":{\"id\":9001,\"login\":\"acme\",\"type\":\"Organization\"},\"suspended_at\":null},{\"id\":778,\"account\":{\"id\":9004,\"login\":\"beta\",\"type\":\"Organization\"},\"suspended_at\":null}]}",
              )),
            )
        }
      _, _ ->
        response.new(404) |> response.set_body(mist.Bytes(bytes_tree.new()))
    }
  }
  let gh_port = free_port()
  let assert Ok(_) =
    mist.new(gh_handler)
    |> mist.bind("127.0.0.1")
    |> mist.port(gh_port)
    |> mist.start
  let gh_base = "http://127.0.0.1:" <> int.to_string(gh_port)

  let app_cfg =
    github_app.GitHubAppConfig(
      app_id: "12345",
      slug: "open-loop-test",
      private_key_pem: norm_pem,
      api_base: gh_base,
      oauth_base: gh_base,
      client_id: "Iv1.test",
      client_secret: "secret_test",
    )
  let assert Ok(started_app) = github_app.start_actor(app_cfg)
  let gh_app = started_app.data

  let tmp_dir =
    "/tmp/open_loop_gh_oauth_chain_test_" <> int.to_string(auth.now_ms())
  let ws_name = process.new_name("test_gh_chain_ws")
  let hub_name = process.new_name("test_gh_chain_hub")
  let conn_name = process.new_name("test_gh_chain_conn")
  let sup_name = process.new_name("test_gh_chain_sup")
  let reg_name = process.new_name("test_gh_chain_reg")
  let rec_name = process.new_name("open_loop_recommendations" <> random_hex(4))
  let assert Ok(st) = store.start(tmp_dir)
  let ws_store = workspace.from_name(ws_name)
  let hub = events.from_name(hub_name)
  let conn_hub = connector.from_name(conn_name)
  let reg = registry.from_name(reg_name)
  let vcs_prov = vcs.github_app_provider(gh_app, ws_store, gh_base, False)
  let deps =
    worker.RuntimeDeps(
      store: st,
      hub:,
      monoid: monoid.local_client(),
      vcs: vcs_prov,
    )
  let assert Ok(_) =
    supervisor.new(supervisor.RestForOne)
    |> supervisor.add(workspace.supervised(tmp_dir, ws_name))
    |> supervisor.add(events.supervised(hub_name))
    |> supervisor.add(connector.supervised(tmp_dir, conn_name))
    |> supervisor.add(recommendations.supervised(
      rec_name,
      local_fs.new(tmp_dir),
      monoid.local_client().archive_chat,
    ))
    |> supervisor.add(registry.supervised(deps, sup_name, reg_name))
    |> supervisor.add(registry.worker_supervisor_spec(sup_name))
    |> supervisor.start

  let auth_cfg =
    auth.AuthConfig(
      token: None,
      github_client_id: Some("Iv1.test"),
      github_client_secret: Some("secret_test"),
      github_allowed_users: ["alice", "bob"],
      github_allow_any: False,
      public_url: Some("https://loop.example.com"),
      session_key: auth.derive_session_key(Some("test-key"), None, None),
      github_oauth_base: gh_base,
      github_api_base: gh_base,
    )
  let ctx =
    ops.Context(
      broker: broker.local(),
      store: st,
      hub:,
      registry: reg,
      connector: conn_hub,
      workspaces: ws_store,
      version: "0.2.0-test",
      auth: auth_cfg,
      allowed_hosts: [],
      monoid_mode: "local",
      monoid: monoid.local_client(),
      recommendations: recommendations.from_name(rec_name),
      vcs_mode: vcs_prov.name,
      github_app: Some(gh_app),
      can_merge_repo: vcs_prov.can_merge_repo,
      actor: auth.LocalAdmin,
      active_workspace: None,
    )

  let assert Ok(ws_a) =
    workspace.create(ws_store, "Acme Team", "gh:1001", "alice")
  let assert Ok(ws_b) =
    workspace.create(ws_store, "Other Team", "gh:2002", "bob")
  let alice_cookie =
    auth.session_cookie_name
    <> "="
    <> auth.mint_session_cookie(
      auth_cfg,
      "gh:1001",
      "alice",
      "github",
      auth.now_ms() / 1000,
    )
  let bob_cookie =
    auth.session_cookie_name
    <> "="
    <> auth.mint_session_cookie(
      auth_cfg,
      "gh:2002",
      "bob",
      "github",
      auth.now_ms() / 1000,
    )

  // 1. Alice starts Install GitHub App -> GitHub redirects back with installation_id=777 & NO code
  let start_a =
    http.handle_wisp(
      simulate.request(
        ghttp.Get,
        "/api/v1/auth/github-app/install?workspace=" <> ws_a.id,
      )
        |> request.set_header("cookie", alice_cookie),
      ctx,
    )
  assert start_a.status == 302
  let assert Ok(loc_a1) = response.get_header(start_a, "location")
  let assert [_, state_a1] = string.split(loc_a1, "?state=")
  let assert Ok(cookie_a1_hdr) = response.get_header(start_a, "set-cookie")
  let assert Some(cookie_a1) =
    list.first(string.split(cookie_a1_hdr, ";")) |> option.from_result

  // Callback WITHOUT code -> server chains 302 into GitHub OAuth authorize with pending installation_id
  let cb_a1 =
    http.handle_wisp(
      simulate.request(
        ghttp.Get,
        "/api/v1/auth/github-app/callback?installation_id=777&setup_action=install&state="
          <> state_a1,
      )
        |> request.set_header("cookie", alice_cookie <> "; " <> cookie_a1),
      ctx,
    )
  assert cb_a1.status == 302
  let assert Ok(loc_a2) = response.get_header(cb_a1, "location")
  assert string.contains(loc_a2, "/login/oauth/authorize?")
  assert string.contains(loc_a2, "&state=")
  let assert [_, state_a2] = string.split(loc_a2, "&state=")
  let assert Ok(cookie_a2_hdr) = response.get_header(cb_a1, "set-cookie")
  let assert Some(cookie_a2) =
    list.first(string.split(cookie_a2_hdr, ";")) |> option.from_result

  // Anti-loop guard: replaying installation_id without code using chained cookie fails closed
  let loop_guard =
    http.handle_wisp(
      simulate.request(
        ghttp.Get,
        "/api/v1/auth/github-app/callback?installation_id=777&setup_action=install&state="
          <> state_a2,
      )
        |> request.set_header("cookie", alice_cookie <> "; " <> cookie_a2),
      ctx,
    )
  assert loop_guard.status == 302
  let assert Ok(loop_guard_loc) = response.get_header(loop_guard, "location")
  assert loop_guard_loc
    == "/w/" <> ws_a.id <> "/settings/github?github_error=access_denied"

  // Follow OAuth callback with code=alice_code (no installation_id in query) -> binds #777 directly!
  let cb_a2 =
    http.handle_wisp(
      simulate.request(
        ghttp.Get,
        "/api/v1/auth/github-app/callback?code=alice_code&state=" <> state_a2,
      )
        |> request.set_header("cookie", alice_cookie <> "; " <> cookie_a2),
      ctx,
    )
  assert cb_a2.status == 302
  let assert Ok(loc_a3) = response.get_header(cb_a2, "location")
  assert loc_a3
    == "/w/" <> ws_a.id <> "/settings/github?github_notice=connected"
  let assert Ok(ws_a_after) = workspace.get(ws_store, ws_a.id)
  assert list.any(ws_a_after.github_installations, fn(i) {
    i.installation_id == 777 && i.account_login == "acme"
  })

  // 2. Security anti-hijack: Bob tries to bind #777 via install callback without code -> OAuth rejects!
  let start_b =
    http.handle_wisp(
      simulate.request(
        ghttp.Get,
        "/api/v1/auth/github-app/install?workspace=" <> ws_b.id,
      )
        |> request.set_header("cookie", bob_cookie),
      ctx,
    )
  let assert Ok(loc_b1) = response.get_header(start_b, "location")
  let assert [_, state_b1] = string.split(loc_b1, "?state=")
  let assert Ok(cookie_b1_hdr) = response.get_header(start_b, "set-cookie")
  let assert Some(cookie_b1) =
    list.first(string.split(cookie_b1_hdr, ";")) |> option.from_result

  let cb_b1 =
    http.handle_wisp(
      simulate.request(
        ghttp.Get,
        "/api/v1/auth/github-app/callback?installation_id=777&setup_action=install&state="
          <> state_b1,
      )
        |> request.set_header("cookie", bob_cookie <> "; " <> cookie_b1),
      ctx,
    )
  assert cb_b1.status == 302
  let assert Ok(loc_b2) = response.get_header(cb_b1, "location")
  let assert [_, state_b2] = string.split(loc_b2, "&state=")
  let assert Ok(cookie_b2_hdr) = response.get_header(cb_b1, "set-cookie")
  let assert Some(cookie_b2) =
    list.first(string.split(cookie_b2_hdr, ";")) |> option.from_result

  let cb_b2 =
    http.handle_wisp(
      simulate.request(
        ghttp.Get,
        "/api/v1/auth/github-app/callback?code=bob_code&state=" <> state_b2,
      )
        |> request.set_header("cookie", bob_cookie <> "; " <> cookie_b2),
      ctx,
    )
  assert cb_b2.status == 302
  let assert Ok(loc_b3) = response.get_header(cb_b2, "location")
  assert loc_b3
    == "/w/" <> ws_b.id <> "/settings/github?github_error=access_denied"
  let assert Ok(ws_b_after) = workspace.get(ws_store, ws_b.id)
  assert ws_b_after.github_installations == []

  // 3. Suspended installation (#888) fails closed immediately without chaining OAuth
  let cb_susp =
    http.handle_wisp(
      simulate.request(
        ghttp.Get,
        "/api/v1/auth/github-app/callback?installation_id=888&setup_action=install&state="
          <> state_b1,
      )
        |> request.set_header("cookie", bob_cookie <> "; " <> cookie_b1),
      ctx,
    )
  assert cb_susp.status == 302
  let assert Ok(loc_susp) = response.get_header(cb_susp, "location")
  assert loc_susp
    == "/w/" <> ws_b.id <> "/settings/github?github_error=access_denied"
}

pub fn agent_metric_recommendation_roundtrip_test() {
  let assert Ok(conn) = connector.start()
  let monoid =
    connector.monoid_client(conn.data, Some("https://loop.example.com"))
  let #(base_ctx, data_dir) =
    start_test_ctx_custom(
      Some("admin-test"),
      monoid,
      vcs.dry_run_vcs_provider(),
    )
  let auth_config =
    auth.AuthConfig(
      ..base_ctx.auth,
      github_client_id: Some("test-client-id"),
      github_client_secret: Some("test-client-secret"),
      github_allow_any: True,
    )
  let ctx = ops.Context(..base_ctx, connector: conn.data, auth: auth_config)
  let assert Ok(ws) = workspace.create(ctx.workspaces, "Acme", "gh:1", "alex")
  let assert Ok(other) =
    workspace.create(ctx.workspaces, "Other", "gh:2", "sam")
  let assert Ok(#(_, connector_token)) =
    workspace.create_token(
      ctx.workspaces,
      ws.id,
      workspace.ConnectorToken,
      "Station",
      "gh:1",
    )
  let assert Ok(#(_, scoped_token)) =
    workspace.create_token(
      ctx.workspaces,
      ws.id,
      workspace.McpToken,
      "Agent MCP",
      "gh:1",
    )
  let assert Ok(#(_, cross_token)) =
    workspace.create_token(
      ctx.workspaces,
      other.id,
      workspace.McpToken,
      "Other MCP",
      "gh:2",
    )
  let creator_headers = [
    #("authorization", "Bearer admin-test"),
    ..json_headers()
  ]
  let headers = [
    #("authorization", "Bearer " <> scoped_token),
    ..json_headers()
  ]
  let cross_headers = [
    #("authorization", "Bearer " <> cross_token),
    ..json_headers()
  ]
  let path = "/api/v1/loops/recommendations"
  let body =
    "{\"workspace_id\":\""
    <> ws.id
    <> "\",\"repo\":\"acme/editor\",\"base_branch\":\"trunk\",\"goal\":\"Reduce 200-block frame latency\"}"
  assert http_req(ctx, ghttp.Post, path, body, headers).status == 403
  let call =
    "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"loop_recommend_metrics\",\"arguments\":"
    <> body
    <> "}}"
  list.each([scoped_token, connector_token], fn(token) {
    let denied =
      http_req(ctx, ghttp.Post, "/mcp", call, [
        #("authorization", "Bearer " <> token),
        ..json_headers()
      ])
    assert denied.status == 200
    let denied_body = simulate.read_body(denied)
    assert json.parse(
        denied_body,
        decode.at(["result", "isError"], decode.bool),
      )
      == Ok(True)
    assert string.contains(denied_body, "forbidden")
  })
  let offline = http_req(ctx, ghttp.Post, path, body, creator_headers)
  assert offline.status == 503
  assert string.contains(
    simulate.read_body(offline),
    "No online workspace station available",
  )

  let port = free_port()
  let assert Ok(_) =
    mist.new(http.serve(_, ctx, "test-secret-key-base-0123456789abcdef"))
    |> mist.bind("127.0.0.1")
    |> mist.port(port)
    |> mist.start
  let assert Ok(sock) =
    ws_connect_erl(
      port,
      "/v1/connect?name=analyzer",
      "Bearer " <> connector_token,
    )
  let assert Ok(_) = ws_recv_text_erl(sock, 3000)

  let events_sub = process.new_subject()
  events.subscribe(ctx.hub, process.self(), fn(ev) {
    case string.starts_with(ev.event.kind, "recommendation.") {
      True -> process.send(events_sub, ev)
      False -> Nil
    }
  })
  let dispatch = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let accepted = http_req(ctx, ghttp.Post, path, body, creator_headers)
      process.send(dispatch, #(accepted.status, simulate.read_body(accepted)))
    })
  let assert Ok(invite) = ws_recv_text_erl(sock, 3000)
  assert string.contains(invite, "\"method\":\"task.invite\"")
  assert string.contains(invite, "Recommend Open Loop metrics · acme/editor")
  let assert Ok(invite_id) =
    json.parse(invite, decode.at(["id"], decode.string))
  let assert Ok(task_id) =
    json.parse(invite, decode.at(["params", "task"], decode.string))
  let rec_id = string.drop_start(task_id, 10)
  assert string.starts_with(rec_id, "rec_")
  assert string.length(rec_id) == 16
  let assert Ok(_) =
    ws_send_text_erl(
      sock,
      "{\"id\":\""
        <> invite_id
        <> "\",\"type\":\"response\",\"result\":{\"chat_url\":\"https://monoid.example.com/chats/demo\"}}",
    )
  let assert Ok(put) = ws_recv_text_erl(sock, 3000)
  assert string.contains(put, "\"method\":\"task.put\"")
  assert string.contains(put, "loop_recommendation_submit")
  assert string.contains(put, "read-only analysis")
  assert string.contains(put, "measure integer baselines")
  assert string.contains(put, "anti-Goodhart check")
  assert string.contains(
    put,
    "For UI, UX, design, visual, or interaction goals only",
  )
  assert string.contains(put, "real rendered screenshots")
  assert string.contains(put, "real end-to-end interaction flows")
  assert string.contains(put, "fixed design rubric")
  assert string.contains(put, "supported merge_method")
  assert string.contains(put, rec_id)
  assert string.contains(put, "acme/editor")
  assert string.contains(put, "trunk")
  assert string.contains(put, "Reduce 200-block frame latency")
  let assert Ok(put_id) = json.parse(put, decode.at(["id"], decode.string))
  let assert Ok(_) =
    ws_send_text_erl(
      sock,
      "{\"id\":\""
        <> put_id
        <> "\",\"type\":\"response\",\"result\":{\"through\":1}}",
    )
  let assert Ok(#(202, pending)) = process.receive(dispatch, 3000)
  assert json.parse(
      pending,
      decode.at(["recommendation", "status"], decode.string),
    )
    == Ok("pending")
  assert json.parse(
      pending,
      decode.at(["recommendation", "monoid_chat_url"], decode.string),
    )
    == Ok("https://monoid.example.com/chats/demo")

  let item_path = path <> "/" <> rec_id
  let other_user_headers = [
    #(
      "cookie",
      auth.session_cookie_name
        <> "="
        <> auth.mint_session_cookie(
        auth_config,
        "gh:2",
        "sam",
        "github",
        auth.now_ms() / 1000,
      ),
    ),
  ]
  let hidden = http_req(ctx, ghttp.Get, item_path, "", other_user_headers)
  let missing =
    http_req(ctx, ghttp.Get, path <> "/rec_missing", "", other_user_headers)
  assert hidden.status == 404
  assert missing.status == 404
  assert simulate.read_body(hidden) == simulate.read_body(missing)
  let recommendation =
    "{\"name\":\"Editor latency\",\"metrics\":["
    <> "{\"name\":\"frame_p95\",\"unit\":\"us\",\"baseline_value\":12000,\"target_value\":9000,\"direction\":\"lower\",\"role\":\"goal\"},"
    <> "{\"name\":\"frames_per_second\",\"baseline_value\":50,\"target_value\":60,\"direction\":\"higher\",\"role\":\"goal\"},"
    <> "{\"name\":\"test_failures\",\"baseline_value\":0,\"target_value\":0,\"direction\":\"lower\",\"role\":\"guardrail\"}"
    <> "],\"cadence_seconds\":300,\"merge_method\":\"rebase\",\"rationale\":\"Use frame benchmark and preserve the single-commit history.\"}"
  assert http_req(ctx, ghttp.Get, item_path, "", cross_headers).status == 403
  assert http_req(ctx, ghttp.Post, item_path, recommendation, cross_headers).status
    == 403
  assert http_req(
      ctx,
      ghttp.Post,
      item_path,
      "{\"name\":\"Editor\",\"metrics\":[]}",
      headers,
    ).status
    == 400
  let submit_call =
    "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"loop_recommendation_submit\",\"arguments\":{\"rec_id\":\""
    <> rec_id
    <> "\","
    <> string.drop_start(recommendation, 1)
    <> "}}"
  let submitted = http_req(ctx, ghttp.Post, "/mcp", submit_call, headers)
  assert submitted.status == 200
  assert json.parse(
      simulate.read_body(submitted),
      decode.at(["result", "isError"], decode.bool),
    )
    == Ok(False)

  let loaded = http_req(ctx, ghttp.Get, item_path, "", headers)
  assert loaded.status == 200
  let ready = simulate.read_body(loaded)
  assert json.parse(
      ready,
      decode.at(["recommendation", "status"], decode.string),
    )
    == Ok("ready")
  assert json.parse(
      ready,
      decode.at(["recommendation", "merge_method"], decode.string),
    )
    == Ok("rebase")
  assert json.parse(
      ready,
      decode.at(["recommendation", "rationale"], decode.string),
    )
    == Ok("Use frame benchmark and preserve the single-commit history.")
  assert json.parse(
      ready,
      decode.at(
        ["recommendation", "metrics"],
        decode.list(decode.at(["role"], decode.string)),
      ),
    )
    == Ok(["goal", "goal", "guardrail"])

  let assert Ok(event) = process.receive(events_sub, 2000)
  assert event.event.kind == "recommendation.ready"
  assert event.event.workspace_id == ws.id
  assert event.event.loop_id == rec_id
  assert string.contains(
    events.frame(event),
    "\"recommendation_id\":\"" <> rec_id <> "\"",
  )
  let assert Ok(leave) = ws_recv_text_erl(sock, 3000)
  assert string.contains(leave, "\"method\":\"task.leave\"")
  assert string.contains(leave, task_id)
  let assert Ok(leave_id) = json.parse(leave, decode.at(["id"], decode.string))
  let assert Ok(_) =
    ws_send_text_erl(
      sock,
      "{\"id\":\"" <> leave_id <> "\",\"type\":\"response\",\"result\":{}}",
    )
  assert http_req(ctx, ghttp.Post, item_path, recommendation, headers).status
    == 200
  assert process.receive(events_sub, 50) == Error(Nil)
  ws_close_erl(sock)
  let _ = remove_dir_erl(data_dir)
}

pub fn recommendation_persists_across_restart_and_404_message_test() {
  let archived = process.new_subject()
  let client =
    monoid.MonoidClient(
      ..monoid.local_client(),
      create_chat: fn(_, id, _, _) {
        Ok(#(
          "monoid://test/" <> id,
          Some("https://monoid.example.com/chats/demo"),
        ))
      },
      archive_chat: fn(chat) {
        process.send(archived, chat)
        Ok(Nil)
      },
    )
  let #(base_ctx, data_dir) =
    start_test_ctx_custom(
      Some("admin-test"),
      client,
      vcs.dry_run_vcs_provider(),
    )
  let auth_config =
    auth.AuthConfig(
      ..base_ctx.auth,
      github_client_id: Some("test-client-id"),
      github_client_secret: Some("test-client-secret"),
      github_allow_any: True,
    )
  let ctx = ops.Context(..base_ctx, auth: auth_config)
  let assert Ok(ws) = workspace.create(ctx.workspaces, "Acme", "gh:1", "alex")
  let headers = [#("authorization", "Bearer admin-test"), ..json_headers()]
  let path = "/api/v1/loops/recommendations"
  let storage = local_fs.new(data_dir)
  let restart = fn() {
    let store = start_recommendation_store(storage, client.archive_chat)
    ops.Context(..ctx, recommendations: store)
  }
  let cache_reader = restart()
  let response =
    http_req(
      ctx,
      ghttp.Post,
      path,
      "{\"workspace_id\":\""
        <> ws.id
        <> "\",\"repo\":\"acme/editor\",\"goal\":\"Reduce latency\"}",
      headers,
    )
  assert response.status == 202
  let initial = simulate.read_body(response)
  let assert Ok(id) =
    json.parse(initial, decode.at(["recommendation", "id"], decode.string))
  let item_path = path <> "/" <> id
  let fetched_on_miss =
    http_req(cache_reader, ghttp.Get, item_path, "", headers)
  assert fetched_on_miss.status == 200
  assert simulate.read_body(fetched_on_miss) == initial

  // A new actor with an empty heap sees the same durable draft.
  let restarted = restart()
  let pending = http_req(restarted, ghttp.Get, item_path, "", headers)
  assert pending.status == 200
  assert simulate.read_body(pending) == initial
  let submit =
    http_req(
      restarted,
      ghttp.Post,
      item_path,
      "{\"name\":\"Editor latency\",\"metrics\":[{\"name\":\"p95\",\"unit\":\"ms\",\"baseline_value\":20,\"target_value\":10}],\"cadence_seconds\":300,\"merge_method\":\"rebase\",\"rationale\":\"Use the frame benchmark\"}",
      headers,
    )
  assert submit.status == 200
  let ready = simulate.read_body(submit)
  assert json.parse(
      ready,
      decode.at(["recommendation", "status"], decode.string),
    )
    == Ok("ready")
  assert process.receive(archived, 1000) == Ok("monoid://test/" <> id)
  let after_submit = http_req(restart(), ghttp.Get, item_path, "", headers)
  assert after_submit.status == 200
  assert simulate.read_body(after_submit) == ready

  let other_headers = [
    #(
      "cookie",
      auth.session_cookie_name
        <> "="
        <> auth.mint_session_cookie(
        auth_config,
        "gh:2",
        "sam",
        "github",
        auth.now_ms() / 1000,
      ),
    ),
  ]
  let hidden = http_req(restarted, ghttp.Get, item_path, "", other_headers)
  let missing =
    http_req(restarted, ghttp.Get, path <> "/rec_missing", "", other_headers)
  assert hidden.status == 404
  assert missing.status == 404
  let body = simulate.read_body(missing)
  assert simulate.read_body(hidden) == body
  assert string.contains(
    body,
    "Recommendation not found or expired. Run analysis again.",
  )
  let _ = remove_dir_erl(data_dir)
}

fn start_recommendation_store(
  storage: storage_port.Storage,
  archive_chat: fn(String) -> Result(Nil, String),
) -> recommendations.RecommendationsStore {
  let name = process.new_name("restarted_recommendations" <> random_hex(4))
  let assert Ok(_) =
    supervisor.new(supervisor.OneForOne)
    |> supervisor.add(recommendations.supervised(name, storage, archive_chat))
    |> supervisor.start
  recommendations.from_name(name)
}

pub fn recommendation_startup_retries_expired_chat_cleanup_test() {
  let data_dir = "/tmp/open_loop_rec_cleanup_" <> random_hex(6)
  let storage = local_fs.new(data_dir)
  let store = start_recommendation_store(storage, fn(_) { Ok(Nil) })
  let expired_id = "rec_expired"
  let draft =
    recommendation_draft(
      expired_id,
      "ws_acme",
      recommendations.Pending,
      auth.now_ms() - 1_800_001,
    )
  assert recommendations.insert(store, draft) == Ok(Nil)
  let corrupt = "recommendations/rec_corrupt.json"
  let assert Ok(_) = storage.write_atomic(corrupt, <<"{":utf8>>)

  let attempted = process.new_subject()
  let _ =
    start_recommendation_store(storage, fn(chat) {
      process.send(attempted, chat)
      Error("Station offline")
    })
  assert process.receive(attempted, 1000) == Ok(expired_id)
  assert storage.read_object("recommendations/" <> expired_id <> ".json")
    == Error(storage_port.NotFound)
  assert storage.read_object(corrupt) == Error(storage_port.NotFound)

  let completed = process.new_subject()
  let recovered =
    start_recommendation_store(storage, fn(chat) {
      process.send(completed, chat)
      Ok(Nil)
    })
  assert recommendations.get(recovered, expired_id) == Ok(None)
  assert process.receive(completed, 1000) == Ok(expired_id)
  let _ = remove_dir_erl(data_dir)
}

pub fn recommendation_pending_quota_test() {
  let started = process.new_subject()
  let client =
    monoid.MonoidClient(..monoid.local_client(), create_chat: fn(ws, id, _, _) {
      process.send(started, ws)
      Ok(#("monoid://test/" <> id, None))
    })
  let #(ctx, data_dir) =
    start_test_ctx_custom(
      Some("admin-test"),
      client,
      vcs.dry_run_vcs_provider(),
    )
  let assert Ok(first) =
    workspace.create(ctx.workspaces, "Acme", "gh:1", "alex")
  let assert Ok(second) =
    workspace.create(ctx.workspaces, "Other", "gh:2", "sam")
  let recommend = fn(ws_id) {
    http_req(
      ctx,
      ghttp.Post,
      "/api/v1/loops/recommendations",
      "{\"workspace_id\":\""
        <> ws_id
        <> "\",\"repo\":\"acme/editor\",\"goal\":\"Reduce latency\"}",
      [#("authorization", "Bearer admin-test"), ..json_headers()],
    ).status
  }
  let results = process.new_subject()
  let requests = list.repeat(Nil, 8)
  list.each(requests, fn(_) {
    let _ =
      process.spawn_unlinked(fn() { process.send(results, recommend(first.id)) })
  })
  let statuses =
    list.map(requests, fn(_) {
      let assert Ok(status) = process.receive(results, 3000)
      status
    })
  assert list.count(statuses, fn(status) { status == 202 }) == 5
  assert list.count(statuses, fn(status) { status == 409 }) == 3
  list.each(list.repeat(Nil, 5), fn(_) {
    assert process.receive(started, 1000) == Ok(first.id)
  })
  // Rejections never start another Station chat or spend the other tenant's quota.
  assert recommend(second.id) == 202
  assert process.receive(started, 1000) == Ok(second.id)
  let _ = remove_dir_erl(data_dir)
}

fn recommendation_draft(
  id: String,
  workspace_id: String,
  status: recommendations.Status,
  at: Int,
) -> recommendations.Recommendation {
  recommendations.Recommendation(
    id:,
    workspace_id:,
    repo: "acme/editor",
    base_branch: "main",
    goal: "Reduce latency",
    status:,
    suggested_name: "",
    metrics: [],
    cadence_seconds: None,
    merge_method: None,
    rationale: "",
    error: "",
    monoid_chat: Some(id),
    monoid_chat_url: None,
    chat_archived: False,
    created_at_ms: at,
    updated_at_ms: at,
  )
}

pub fn recommendation_eviction_and_expiry_test() {
  let archived = process.new_subject()
  let client =
    monoid.MonoidClient(..monoid.local_client(), archive_chat: fn(chat) {
      process.send(archived, chat)
      Ok(Nil)
    })
  let #(ctx, data_dir) =
    start_test_ctx_custom(None, client, vcs.dry_run_vcs_provider())
  let store = ctx.recommendations
  let now = auth.now_ms()
  let insert = fn(id, workspace_id, status, at) {
    assert recommendations.insert(
        store,
        recommendation_draft(id, workspace_id, status, at),
      )
      == Ok(Nil)
  }
  insert("other_older", "ws_other", recommendations.Ready, now - 3000)
  insert("acme_pending", "ws_acme", recommendations.Pending, now - 2000)
  insert("acme_oldest_completed", "ws_acme", recommendations.Ready, now - 1000)
  let newer =
    list.index_map(list.repeat(Nil, 18), fn(_, index) {
      let id = "acme_ready_" <> int.to_string(index)
      insert(id, "ws_acme", recommendations.Ready, now)
      id
    })
  insert("acme_new", "ws_acme", recommendations.Pending, now)
  assert recommendations.get(store, "acme_oldest_completed") == Ok(None)
  assert process.receive(archived, 1000) == Ok("acme_oldest_completed")
  list.each(["other_older", "acme_pending", "acme_new", ..newer], fn(id) {
    let assert Ok(Some(_)) = recommendations.get(store, id)
  })
  insert("expired", "ws_other", recommendations.Pending, now - 1_800_001)
  assert recommendations.get(store, "expired") == Ok(None)
  assert process.receive(archived, 1000) == Ok("expired")
  let _ = remove_dir_erl(data_dir)
}

pub fn workspace_github_repos_test() {
  let requests = process.new_subject()
  let gh_handler = fn(req: request.Request(mist.Connection)) {
    let assert Ok(query) = request.get_query(req)
    let #(status, body) = case req.method, request.path_segments(req) {
      ghttp.Post, ["app", "installations", "777", "access_tokens"] -> {
        process.send(requests, "mint")
        #(
          201,
          "{\"token\":\"ghs_test\",\"expires_at\":\"2099-01-01T00:00:00Z\"}",
        )
      }
      ghttp.Get, ["installation", "repositories"] ->
        case request.get_header(req, "authorization"), query {
          Ok("Bearer ghs_test"), [#("per_page", "100"), #("page", "2")] -> {
            process.send(requests, "page 2")
            #(
              200,
              "{\"total_count\":101,\"repositories\":[{\"full_name\":\"acme/alpha\",\"default_branch\":\"trunk\",\"private\":true}]}",
            )
          }
          Ok("Bearer ghs_test"), [#("per_page", "100")] -> {
            process.send(requests, "page 1")
            #(
              200,
              "{\"total_count\":101,\"repositories\":[{\"full_name\":\"acme/zulu\",\"default_branch\":\"main\",\"private\":false}]}",
            )
          }
          _, _ -> #(400, "{}")
        }
      _, _ -> #(404, "{}")
    }
    response.new(status)
    |> response.set_header("content-type", "application/json")
    |> response.set_body(mist.Bytes(bytes_tree.from_string(body)))
  }
  let gh_port = free_port()
  let assert Ok(_) =
    mist.new(gh_handler)
    |> mist.bind("127.0.0.1")
    |> mist.port(gh_port)
    |> mist.start
  let base = "http://127.0.0.1:" <> int.to_string(gh_port)
  let assert Ok(app) =
    github_app.start_actor(github_app.GitHubAppConfig(
      app_id: "123",
      slug: "open-loop-test",
      private_key_pem: generate_test_rsa_pem_erl(),
      api_base: base,
      oauth_base: base,
      client_id: "test-client",
      client_secret: "test-secret",
    ))
  let #(base_ctx, data_dir) = start_test_ctx(None)
  let ctx = ops.Context(..base_ctx, github_app: Some(app.data))
  let assert Ok(ws) = workspace.create(ctx.workspaces, "Acme", "gh:1", "alex")
  let path = "/api/v1/workspaces/" <> ws.id <> "/github-repos"
  let empty = http_req(ctx, ghttp.Get, path, "", [])
  assert empty.status == 200
  assert simulate.read_body(empty) == "{\"repos\":[]}"
  let assert Ok(_) =
    workspace.bind_github_installation(
      ctx.workspaces,
      ws.id,
      777,
      "acme",
      "Organization",
      "gh:1",
    )
  let assert Ok(_) =
    workspace.bind_github_installation(
      ctx.workspaces,
      ws.id,
      778,
      "other",
      "Organization",
      "gh:1",
    )
  let repos = http_req(ctx, ghttp.Get, path, "", [])
  assert repos.status == 200
  assert simulate.read_body(repos)
    == "{\"repos\":[{\"full_name\":\"acme/alpha\",\"default_branch\":\"trunk\",\"private\":true},{\"full_name\":\"acme/zulu\",\"default_branch\":\"main\",\"private\":false}]}"
  assert process.receive(requests, 1000) == Ok("mint")
  assert process.receive(requests, 1000) == Ok("page 1")
  assert process.receive(requests, 1000) == Ok("page 2")
  let _ = remove_dir_erl(data_dir)
}

pub fn ha_replica_discovery_handoff_and_flushall_test() {
  let #(s3, endpoint) = s3_loopback.start(100)
  let #(redis, port) = redis_mock.start(["fixture", "fixture:password"])
  let client_a = redis_mock.broker_on(port, "ha")
  let client_b = redis_mock.broker_on(port, "ha")
  let prompts = process.new_subject()
  let monoid = monoid.local_client()
  let #(a, pid_a) =
    start_test_replica(
      s3_loopback.storage(endpoint, "ha"),
      client_a,
      50,
      None,
      [],
      monoid.MonoidClient(..monoid, send_turn: fn(_, _) {
        process.send(prompts, "a")
        Ok(Nil)
      }),
      vcs.dry_run_vcs_provider(),
    )
  let #(b, pid_b) =
    start_test_replica(
      s3_loopback.storage(endpoint, "ha"),
      client_b,
      50,
      None,
      [],
      monoid.MonoidClient(..monoid, send_turn: fn(_, _) {
        process.send(prompts, "b")
        Ok(Nil)
      }),
      vcs.dry_run_vcs_provider(),
    )
  let assert Ok(team) = workspace.create(a.workspaces, "Demo", "gh:1", "dev")
  let loop =
    Loop(
      ..sample_loop(),
      workspace_id: team.id,
      cadence_ms: 50,
      monoid_chat: Some("monoid://local/fixture"),
    )
  assert store.put_loop(a.store, loop) == Ok(loop)
  let assert Ok(sender) = process.receive(prompts, 4000)
  let #(leader, follower) = case sender {
    "a" -> #(a, b)
    _ -> #(b, a)
  }
  assert has_loop_lease(leader.broker, loop.id)
  assert !has_loop_lease(follower.broker, loop.id)
  let path = "/api/v1/loops/" <> loop.id

  // The API call starts on the non-owner, then runs under a new lease on that replica.
  let patch =
    http_req(
      follower,
      ghttp.Patch,
      path,
      "{\"name\":\"Edited by follower\"}",
      json_headers(),
    )
  assert patch.status == 200
  assert has_loop_lease(follower.broker, loop.id)
  let assert Ok(patched) = store.get_loop(leader.store, loop.id)
  assert patched.name == "Edited by follower"
  assert process.receive(prompts, 150) == Error(Nil)

  let signal =
    http_req(
      leader,
      ghttp.Post,
      path <> "/signals",
      "{\"summary\":\"Shared observation\",\"metric_value\":321}",
      json_headers(),
    )
  assert signal.status == 201
  let assert Ok(signals) = store.list_signals(follower.store, loop.id)
  assert list.length(signals) == 1
  let assert Ok(before_flush) =
    broker.kv_get(leader.broker, "lease:loop:" <> loop.id)

  redis_mock.flush_all(redis)
  assert redis_mock.eventually(
    fn() {
      case broker.kv_get(leader.broker, "lease:loop:" <> loop.id) {
        Ok(Some(token)) -> Some(token) != before_flush
        _ -> False
      }
    },
    180,
  )
  assert workspace.get(follower.workspaces, team.id) == Ok(team)
  assert store.list_signals(follower.store, loop.id) == Ok(signals)
  let assert Ok(after_flush) = store.get_loop(follower.store, loop.id)
  assert after_flush.name == "Edited by follower"
  assert after_flush.current_value == 321

  // Change to Planning via a cross-replica API call and exercise resumed execution.
  let created =
    http_req(
      follower,
      ghttp.Post,
      path <> "/suggestions",
      "{\"title\":\"Cache\",\"rationale\":\"Reduce work\",\"expected_impact\":\"Faster\"}",
      json_headers(),
    )
  assert created.status == 201
  let assert Ok(_) = process.receive(prompts, 3000)
  stop_replica(pid_a)
  stop_replica(pid_b)
  broker.stop(client_a)
  broker.stop(client_b)
  redis_mock.stop(redis)
  s3_loopback.stop(s3)
}

pub fn ha_expired_owner_cannot_commit_against_new_s3_etag_test() {
  let #(s3, endpoint) = s3_loopback.start(100)
  let #(redis, port) = redis_mock.start(["fixture", "fixture:password"])
  let client_a = redis_mock.broker_on(port, "fence")
  let client_b = redis_mock.broker_on(port, "fence")
  let storage = s3_loopback.storage(endpoint, "fence")
  let blocked = process.new_subject()
  let a_result = process.new_subject()
  let pause_a_write = fn(path, etag, bytes) {
    let raw = result.unwrap(bit_array.to_string(bytes), "")
    case string.contains(raw, "signals/loop_test_1/") {
      True -> {
        let release = process.new_subject()
        process.send(blocked, release)
        let assert Ok(_) = process.receive(release, 5000)
        let res = storage.put_if_match(path, etag, bytes)
        process.send(a_result, res)
        res
      }
      False -> storage.put_if_match(path, etag, bytes)
    }
  }
  let #(a, pid_a) =
    start_test_replica(
      storage_port.Storage(..storage, put_if_match: pause_a_write),
      client_a,
      100,
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let loop =
    Loop(
      ..sample_loop(),
      cadence_ms: 100,
      monoid_chat: Some("monoid://local/fence"),
    )
  assert store.put_loop(a.store, loop) == Ok(loop)
  let path = "/api/v1/loops/" <> loop.id
  let reply = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let patched =
        http_req(
          a,
          ghttp.Post,
          path <> "/signals",
          "{\"summary\":\"Stale observation\",\"metric_value\":999}",
          json_headers(),
        )
      process.send(reply, patched.status)
    })
  let assert Ok(release) = process.receive(blocked, 2500)
  let assert Ok(Some(a_token)) =
    broker.kv_get(client_a, "lease:loop:" <> loop.id)
  assert string.starts_with(a_token, client_a.instance_id <> ":")
  let #(b, pid_b) =
    start_test_replica(
      s3_loopback.storage(endpoint, "fence"),
      client_b,
      50,
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  redis_mock.advance(redis, lease.ttl_ms)
  assert redis_mock.eventually(fn() { has_loop_lease(client_b, loop.id) }, 200)
  let patched =
    http_req(b, ghttp.Patch, path, "{\"name\":\"Winner B\"}", json_headers())
  assert patched.status == 200
  assert store.list_signals(b.store, loop.id) == Ok([])
  process.send(release, Nil)
  assert process.receive(a_result, 1500)
    == Ok(Error(storage_port.PreconditionFailed))
  assert process.receive(reply, 1500) == Ok(409)
  let assert Ok(after) = store.get_loop(a.store, loop.id)
  assert after.name == "Winner B"
  assert after.current_value == loop.current_value
  assert store.list_signals(b.store, loop.id) == Ok([])
  let assert Ok(#(record, _)) =
    loop_fence.read(storage, "loops/" <> loop.id <> ".json")
  assert record.owner
    == result.unwrap(broker.kv_get(client_b, "lease:loop:" <> loop.id), None)
  assert has_loop_lease(client_b, loop.id)
  stop_replica(pid_a)
  stop_replica(pid_b)
  broker.stop(client_a)
  broker.stop(client_b)
  redis_mock.stop(redis)
  s3_loopback.stop(s3)
}

fn has_loop_lease(broker: broker.Broker, loop_id: String) -> Bool {
  case broker.kv_get(broker, "lease:loop:" <> loop_id) {
    Ok(Some(token)) -> string.starts_with(token, broker.instance_id <> ":")
    _ -> False
  }
}

@external(erlang, "open_loop_s3_loopback", "stop")
fn stop_replica(pid: process.Pid) -> Nil

pub fn ha_merge_attempt_is_reserved_and_reconciled_after_takeover_test() {
  let #(s3, endpoint) = s3_loopback.start(100)
  let #(redis, port) = redis_mock.start(["fixture", "fixture:password"])
  let client_a = redis_mock.broker_on(port, "merge")
  let client_b = redis_mock.broker_on(port, "merge")
  let merging = process.new_subject()
  let unexpected_merge = process.new_subject()
  let head = string.repeat("a", 40)
  let commit = string.repeat("b", 40)
  let branch = "open-loop/build"
  let repo = "acme/storefront"
  let url = "https://github.com/" <> repo <> "/pull/42"
  let open =
    vcs.PrOpen(
      head_sha: Some(head),
      head_ref: Some(branch),
      base_ref: Some("main"),
      head_repo: Some(repo),
      base_repo: Some(repo),
      draft: False,
      mergeable: Some(True),
      mergeable_state: Some("clean"),
    )
  let merged =
    vcs.PrMerged(
      commit_sha: commit,
      head_sha: Some(head),
      head_ref: Some(branch),
      base_ref: Some("main"),
      head_repo: Some(repo),
      base_repo: Some(repo),
    )
  let fixture =
    vcs.VcsProvider(
      ..vcs.dry_run_vcs_provider(),
      name: "github",
      web_origin: "https://github.com",
      can_merge_repo: fn(_, _) { True },
      get_pr_status: fn(_, _, _) { Ok(open) },
      get_checks_status: fn(_, _, _) { Ok(vcs.ChecksPassed) },
      merge_pr: fn(_, _, _, _, _, _) {
        let release = process.new_subject()
        process.send(merging, release)
        let assert Ok(_) = process.receive(release, 5000)
        Ok(vcs.MergeSucceeded(commit))
      },
    )
  let #(a, pid_a) =
    start_test_replica(
      s3_loopback.storage(endpoint, "merge"),
      client_a,
      50,
      None,
      [],
      monoid.local_client(),
      fixture,
    )
  let loop =
    Loop(
      ..sample_loop(),
      stage: AwaitingPrReview,
      cadence_ms: 30_000,
      active_pr_url: Some(url),
      active_pr_number: Some(42),
      monoid_chat: Some("monoid://local/merge"),
    )
  assert store.put_loop(a.store, loop) == Ok(loop)
  let run =
    model.BuildRun(
      id: "run_ha_merge",
      loop_id: loop.id,
      solution_id: "sol_ha_merge",
      cycle: loop.cycle,
      branch:,
      status: "pr_opened",
      monoid_chat: loop.monoid_chat,
      head_sha: Some(head),
      pr_url: Some(url),
      pr_number: Some(42),
      merge_commit_sha: None,
      test_summary: "Verified",
      metric_before: 320,
      metrics_before: dict.new(),
      log_excerpt: "",
      started_at_ms: 1000,
      finished_at_ms: Some(2000),
    )
  assert store.put_run(a.store, run) == Ok(run)
  let path = "/api/v1/loops/" <> loop.id <> "/advance"
  let old_response = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let response = http_req(a, ghttp.Post, path, "", [])
      process.send(old_response, response.status)
    })
  let assert Ok(release) = process.receive(merging, 2500)
  let #(b, pid_b) =
    start_test_replica(
      s3_loopback.storage(endpoint, "merge"),
      client_b,
      50,
      None,
      [],
      monoid.local_client(),
      vcs.VcsProvider(
        ..fixture,
        get_pr_status: fn(_, _, _) {
          case broker.kv_get(client_b, "fixture:merge-visible") {
            Ok(Some(_)) -> Ok(merged)
            _ -> Ok(open)
          }
        },
        merge_pr: fn(_, _, _, _, _, _) {
          process.send(unexpected_merge, Nil)
          Ok(vcs.MergeSucceeded(commit))
        },
      ),
    )
  redis_mock.advance(redis, lease.ttl_ms)
  assert redis_mock.eventually(fn() { has_loop_lease(client_b, loop.id) }, 150)
  let stale_provider = http_req(b, ghttp.Post, path, "", [])
  assert stale_provider.status == 200
  assert string.contains(
    simulate.read_body(stale_provider),
    "awaiting_pr_checks",
  )
  assert process.receive(unexpected_merge, 0) == Error(Nil)
  assert broker.kv_set(client_b, "fixture:merge-visible", "yes", 2000)
    == Ok(Nil)
  let reconciled = http_req(b, ghttp.Post, path, "", [])
  assert reconciled.status == 200
  assert string.contains(simulate.read_body(reconciled), "pr_merge_detected")
  process.send(release, Nil)
  assert process.receive(old_response, 1500) == Ok(409)
  redis_mock.flush_all(redis)
  let assert Ok([saved_run]) = store.list_runs(a.store, loop.id)
  assert saved_run.status == "merged"
  assert saved_run.merge_commit_sha == Some(commit)
  let assert Ok(saved_loop) = store.get_loop(b.store, loop.id)
  assert saved_loop.stage == Reflecting
  assert process.receive(unexpected_merge, 0) == Error(Nil)
  stop_replica(pid_a)
  stop_replica(pid_b)
  broker.stop(client_a)
  broker.stop(client_b)
  redis_mock.stop(redis)
  s3_loopback.stop(s3)
}

pub fn registry_routes_hot_worker_while_another_start_is_blocked_test() {
  let #(s3, endpoint) = s3_loopback.start(100)
  let storage = s3_loopback.storage(endpoint, "blocked-start")
  let entered = process.new_subject()
  let blocked_id = "loop_blocked"
  let storage =
    storage_port.Storage(
      ..storage,
      list: fn(prefix) {
        case prefix {
          "loops" -> Ok([])
          _ -> storage.list(prefix)
        }
      },
      read_object: fn(path) {
        case path == "loops/" <> blocked_id <> ".json" {
          True -> {
            let release = process.new_subject()
            process.send(entered, release)
            let assert Ok(Nil) = process.receive(release, 4000)
            Nil
          }
          False -> Nil
        }
        storage.read_object(path)
      },
    )
  let #(ctx, root) =
    start_test_replica(
      storage,
      broker.local(),
      5000,
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let hot = sample_loop()
  let blocked = Loop(..hot, id: blocked_id)
  let assert Ok(_) = store.put_loop(ctx.store, hot)
  let assert Ok(_) = store.put_loop(ctx.store, blocked)
  let assert Ok(w) = registry.worker_for(ctx.registry, hot.id)
  let started = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      process.send(started, registry.worker_for(ctx.registry, blocked_id))
    })
  let assert Ok(release) = process.receive(entered, 2000)
  // Use a separate caller so the fixture remains blocked until hot lookup finishes.
  let hot_lookup = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      process.send(hot_lookup, registry.worker_for(ctx.registry, hot.id))
    })
  assert process.receive(hot_lookup, 1000) == Ok(Ok(w))
  let limited =
    registry.with_deadline(ctx.registry, broker.monotonic_ms() + 250)
  let assert Error(worker.WorkerUnavailable(_)) =
    registry.worker_for(limited, blocked_id)
  process.send(release, Nil)
  let assert Ok(Ok(_)) = process.receive(started, 2000)
  stop_replica(root)
  s3_loopback.stop(s3)
}

pub fn ha_concurrent_alternating_signal_writes_test() {
  let #(s3, endpoint) = s3_loopback.start(100)
  let #(redis, port) = redis_mock.start(["fixture", "fixture:password"])
  let a_broker = redis_mock.broker_on(port, "alternate")
  let b_broker = redis_mock.broker_on(port, "alternate")
  let storage = s3_loopback.storage(endpoint, "alternate")
  let #(a, root_a) =
    start_test_replica(
      storage,
      a_broker,
      50,
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let #(b, root_b) =
    start_test_replica(
      storage,
      b_broker,
      50,
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let loop = sample_loop()
  let assert Ok(_) = store.put_loop(a.store, loop)
  let assert Ok(_) = registry.worker_for(a.registry, loop.id)
  let path = "/api/v1/loops/" <> loop.id <> "/signals"
  let replies = process.new_subject()
  let _ =
    list.index_map(list.repeat(Nil, 16), fn(_, i) {
      let ctx = case i % 2 {
        0 -> a
        _ -> b
      }
      let _ =
        process.spawn_unlinked(fn() {
          let body = "{\"summary\":\"Observation " <> int.to_string(i) <> "\"}"
          process.send(
            replies,
            http_req(ctx, ghttp.Post, path, body, json_headers()).status,
          )
        })
      Nil
    })
  list.each(list.repeat(Nil, 16), fn(_) {
    assert process.receive(replies, 4000) == Ok(201)
  })
  let assert Ok(signals) = store.list_signals(b.store, loop.id)
  assert list.length(signals) == 16
  stop_replica(root_a)
  stop_replica(root_b)
  broker.stop(a_broker)
  broker.stop(b_broker)
  redis_mock.stop(redis)
  s3_loopback.stop(s3)
}

pub fn ha_discovery_skips_foreign_leases_and_idle_loop_puts_test() {
  let #(s3, endpoint) = s3_loopback.start(100)
  let #(redis, port) = redis_mock.start(["fixture", "fixture:password"])
  let owner = redis_mock.broker_on(port, "idle")
  let follower = redis_mock.broker_on(port, "idle")
  let storage = s3_loopback.storage(endpoint, "idle")
  let assert Ok(seed) = store.start_with_storage(storage, None)
  let ids =
    list.index_map(list.repeat(Nil, 6), fn(_, i) {
      "loop_idle_" <> int.to_string(i)
    })
  list.each(ids, fn(id) {
    let loop = Loop(..sample_loop(), id:, cadence_ms: 60_000)
    assert store.put_loop(seed, loop) == Ok(loop)
    let assert Ok(lease.Acquired(_)) = lease.acquire(owner, id, lease.ttl_ms)
  })
  let #(_, root) =
    start_test_replica(
      storage,
      follower,
      50,
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let #(scans, attempts) = redis_mock.lease_requests(redis)
  let #(lists, gets, puts, _) = s3_loopback.loop_requests(s3)
  assert redis_mock.eventually(
    fn() { redis_mock.lease_requests(redis).0 >= scans + 4 },
    150,
  )
  let #(next_lists, next_gets, next_puts, _) = s3_loopback.loop_requests(s3)
  // LIST calls can straddle a counter sample. Warm roots use their LIST ETags.
  assert next_lists >= lists + 3
  assert next_gets == gets
  assert redis_mock.lease_requests(redis).1 == attempts
  assert next_puts == puts

  // After one lease really disappears, exactly that Loop is fenced once.
  let assert Ok(id) = list.first(ids)
  let assert Ok(Nil) = broker.kv_del(owner, "lease:loop:" <> id)
  assert redis_mock.eventually(fn() { has_loop_lease(follower, id) }, 100)
  assert redis_mock.eventually(
    fn() { s3_loopback.loop_requests(s3).3 == 1 },
    100,
  )
  let #(scans, attempts) = redis_mock.lease_requests(redis)
  assert redis_mock.eventually(
    fn() { redis_mock.lease_requests(redis).0 >= scans + 4 },
    150,
  )
  assert redis_mock.lease_requests(redis).1 == attempts
  assert s3_loopback.loop_requests(s3).2 == next_puts + 1
  stop_replica(root)
  broker.stop(owner)
  broker.stop(follower)
  redis_mock.stop(redis)
  s3_loopback.stop(s3)
}

pub fn worker_timeout_reports_unknown_and_does_not_replay_committed_signal_test() {
  let #(s3, endpoint) = s3_loopback.start(100)
  let storage = s3_loopback.storage(endpoint, "timeout")
  let writing = process.new_subject()
  let committed = process.new_subject()
  let storage =
    storage_port.Storage(..storage, put_if_match: fn(path, etag, body) {
      let release = process.new_subject()
      process.send(writing, release)
      let assert Ok(Nil) = process.receive(release, 4000)
      let outcome = storage.put_if_match(path, etag, body)
      process.send(committed, outcome)
      outcome
    })
  let #(ctx, root) =
    start_test_replica(
      storage,
      broker.local(),
      5000,
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let loop = sample_loop()
  let assert Ok(_) = store.put_loop(ctx.store, loop)
  let assert Ok(_) = registry.worker_for(ctx.registry, loop.id)
  let reply = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let ctx =
        ops.Context(
          ..ctx,
          registry: registry.with_deadline(
            ctx.registry,
            broker.monotonic_ms() + 650,
          ),
        )
      process.send(
        reply,
        http_req(
          ctx,
          ghttp.Post,
          "/api/v1/loops/" <> loop.id <> "/signals",
          "{\"summary\":\"Delayed commit\"}",
          json_headers(),
        ),
      )
    })
  let assert Ok(release) = process.receive(writing, 1500)
  let assert Ok(resp) = process.receive(reply, 2000)
  assert resp.status == 504
  assert string.contains(
    simulate.read_body(resp),
    "\"code\":\"outcome_unknown\"",
  )
  process.send(release, Nil)
  let assert Ok(Ok(_)) = process.receive(committed, 2000)
  let assert Ok(signals) = store.list_signals(ctx.store, loop.id)
  assert list.length(signals) == 1
  stop_replica(root)
  s3_loopback.stop(s3)
}

pub fn readiness_reports_unresponsive_registry_test() {
  let #(ctx, _) =
    start_test_ctx_full(
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let assert Ok(started) =
    registry.start(
      worker.RuntimeDeps(
        ctx.store,
        ctx.hub,
        monoid.local_client(),
        vcs.dry_run_vcs_provider(),
      ),
      process.new_name("unused_worker_supervisor"),
    )
  let ctx = ops.Context(..ctx, registry: started.data)
  assert http_req(ctx, ghttp.Get, "/readyz", "", []).status == 200
  assert suspend_process(started.pid)
  let reply = http_req(ctx, ghttp.Get, "/readyz", "", [])
  assert resume_process(started.pid)
  assert reply.status == 503
  assert string.contains(
    simulate.read_body(reply),
    "\"registry_responsive\":false",
  )
  assert http_req(ctx, ghttp.Get, "/readyz", "", []).status == 200
}

@external(erlang, "erlang", "suspend_process")
fn suspend_process(pid: process.Pid) -> Bool

@external(erlang, "erlang", "resume_process")
fn resume_process(pid: process.Pid) -> Bool

pub fn ha_dependency_failure_and_handoff_deadline_are_retryable_test() {
  let #(s3, endpoint) = s3_loopback.start(100)
  let #(redis, port) = redis_mock.start(["fixture", "fixture:password"])
  let peer = redis_mock.broker_on(port, "unavailable")
  let broker = redis_mock.broker_on(port, "unavailable")
  let #(ctx, root) =
    start_test_replica(
      s3_loopback.storage(endpoint, "unavailable"),
      broker,
      5000,
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let loop = sample_loop()
  let assert Ok(_) = store.put_loop(ctx.store, loop)
  let path = "/api/v1/loops/" <> loop.id <> "/signals"
  let body = "{\"summary\":\"Failed before dispatch\"}"
  let post = fn(ctx) { http_req(ctx, ghttp.Post, path, body, json_headers()) }
  let assert_unavailable = fn(reply: wisp.Response) {
    assert reply.status == 503
    assert response.get_header(reply, "retry-after") == Ok("1")
    assert string.contains(
      simulate.read_body(reply),
      "\"code\":\"unavailable\"",
    )
  }

  s3_loopback.fail_next_loop_get(s3, 4, 503)
  assert_unavailable(post(ctx))

  let assert Ok(lease.Acquired(held)) =
    lease.acquire(peer, loop.id, lease.ttl_ms)
  let limited =
    ops.Context(
      ..ctx,
      registry: registry.with_deadline(
        ctx.registry,
        broker.monotonic_ms() + 400,
      ),
    )
  assert_unavailable(post(limited))
  assert lease.release(peer, held) == Ok(True)

  redis_mock.available(redis, False)
  assert_unavailable(post(ctx))
  let mcp_body =
    "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"signal_ingest\",\"arguments\":{\"id\":\""
    <> loop.id
    <> "\",\"summary\":\"Failed before dispatch\"}}}"
  let mcp = http_req(ctx, ghttp.Post, "/mcp", mcp_body, json_headers())
  assert mcp.status == 200
  assert string.contains(simulate.read_body(mcp), "\"isError\":true")
  assert string.contains(simulate.read_body(mcp), "unavailable")

  let openapi = http_req(ctx, ghttp.Get, "/openapi.json", "", [])
  let documented = simulate.read_body(openapi)
  assert string.contains(documented, "\"const\":\"unavailable\"")
  assert string.contains(documented, "\"const\":\"outcome_unknown\"")
  assert string.contains(documented, "\"Retry-After\"")
  assert store.list_signals(ctx.store, loop.id) == Ok([])
  stop_replica(root)
  broker.stop(peer)
  broker.stop(broker)
  redis_mock.stop(redis)
  s3_loopback.stop(s3)
}

pub fn ha_yield_keeps_owner_writable_until_prompt_finishes_test() {
  let #(s3, endpoint) = s3_loopback.start(100)
  let #(redis, port) = redis_mock.start(["fixture", "fixture:password"])
  let a_broker = redis_mock.broker_on(port, "prompt-yield")
  let b_broker = redis_mock.broker_on(port, "prompt-yield")
  let storage = s3_loopback.storage(endpoint, "prompt-yield")
  let prompting = process.new_subject()
  let monoid = monoid.local_client()
  let #(a, root_a) =
    start_test_replica(
      storage,
      a_broker,
      5000,
      None,
      [],
      monoid.MonoidClient(..monoid, send_turn: fn(_, _) {
        let release = process.new_subject()
        process.send(prompting, release)
        let assert Ok(Nil) = process.receive(release, 4000)
        Ok(Nil)
      }),
      vcs.dry_run_vcs_provider(),
    )
  let #(b, root_b) =
    start_test_replica(
      storage,
      b_broker,
      5000,
      None,
      [],
      monoid,
      vcs.dry_run_vcs_provider(),
    )
  let loop = Loop(..sample_loop(), monoid_chat: Some("monoid://local/fixture"))
  let assert Ok(_) = store.put_loop(a.store, loop)
  let assert Ok(w) = registry.worker_for(a.registry, loop.id)
  let assert Ok(pid) = worker.owner_pid(w)
  let assert Ok(_) = worker.advance(w)
  let assert Ok(release) = process.receive(prompting, 2000)
  trace_receive(pid)
  let path = "/api/v1/loops/" <> loop.id <> "/signals"
  let remote = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      process.send(
        remote,
        http_req(
          b,
          ghttp.Post,
          path,
          "{\"summary\":\"Follower write\"}",
          json_headers(),
        ).status,
      )
    })
  assert await_worker_yield(pid, 2000)

  let a =
    ops.Context(
      ..a,
      registry: registry.with_deadline(a.registry, broker.monotonic_ms() + 1000),
    )
  assert http_req(
      a,
      ghttp.Post,
      path,
      "{\"summary\":\"Owner write\"}",
      json_headers(),
    ).status
    == 201
  assert has_loop_lease(a_broker, loop.id)
  process.send(release, Nil)
  assert process.receive(remote, 3000) == Ok(201)
  let assert Ok(signals) = store.list_signals(b.store, loop.id)
  assert list.length(signals) == 2
  stop_replica(root_a)
  stop_replica(root_b)
  broker.stop(a_broker)
  broker.stop(b_broker)
  redis_mock.stop(redis)
  s3_loopback.stop(s3)
}

@external(erlang, "open_loop_test_ffi", "trace_receive")
fn trace_receive(pid: process.Pid) -> Nil

@external(erlang, "open_loop_test_ffi", "await_worker_yield")
fn await_worker_yield(pid: process.Pid, timeout: Int) -> Bool

pub fn interrupted_starter_fails_retryably_and_releases_lease_test() {
  let #(s3, endpoint) = s3_loopback.start(100)
  let #(redis, port) = redis_mock.start(["fixture", "fixture:password"])
  let broker = redis_mock.broker_on(port, "starter-exit")
  let peer = redis_mock.broker_on(port, "starter-exit")
  let reading = process.new_subject()
  let loop = sample_loop()
  let storage = s3_loopback.storage(endpoint, "starter-exit")
  let storage =
    storage_port.Storage(
      ..storage,
      list: fn(path) {
        case path {
          "loops" -> Ok([])
          _ -> storage.list(path)
        }
      },
      read_object: fn(path) {
        case path == "loops/" <> loop.id <> ".json" {
          True -> {
            let release = process.new_subject()
            process.send(reading, #(process.self(), release))
            let assert Ok(Nil) = process.receive(release, 4000)
            exit_noproc()
          }
          False -> storage.read_object(path)
        }
      },
    )
  let #(ctx, root) =
    start_test_replica(
      storage,
      broker,
      60_000,
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let assert Ok(_) = store.put_loop(ctx.store, loop)

  // Hide the record from automatic discovery by keeping its cadence disabled.
  // The first lookup simulates a backend client exit. The second takes the
  // uncatchable kill path used by the startup watchdog.
  list.each([True, False], fn(client_exit) {
    let reply = process.new_subject()
    let _ =
      process.spawn_unlinked(fn() {
        process.send(reply, registry.worker_for(ctx.registry, loop.id))
      })
    let assert Ok(#(starter, release)) = process.receive(reading, 1500)
    assert has_loop_lease(broker, loop.id)
    case client_exit {
      True -> process.send(release, Nil)
      False -> process.kill(starter)
    }
    let assert Ok(Error(worker.WorkerUnavailable(_))) =
      process.receive(reply, 2000)
    assert redis_mock.eventually(
      fn() { broker.kv_get(peer, "lease:loop:" <> loop.id) == Ok(None) },
      100,
    )
    let assert Ok(lease.Acquired(held)) =
      lease.acquire(peer, loop.id, lease.ttl_ms)
    assert lease.release(peer, held) == Ok(True)
  })
  stop_replica(root)
  broker.stop(broker)
  broker.stop(peer)
  redis_mock.stop(redis)
  s3_loopback.stop(s3)
}

@external(erlang, "open_loop_test_ffi", "exit_noproc")
fn exit_noproc() -> a

pub fn rest_and_mcp_expire_before_worker_dispatch_test() {
  let #(s3, endpoint) = s3_loopback.start(100)
  let reading = process.new_subject()
  let read_finished = process.new_subject()
  let observer = process.self()
  let loop = sample_loop()
  let storage = s3_loopback.storage(endpoint, "request-deadline")
  let storage =
    storage_port.Storage(
      ..storage,
      list: fn(path) {
        case path {
          "loops" -> Ok([])
          _ -> storage.list(path)
        }
      },
      read_object: fn(path) {
        case
          path == "loops/" <> loop.id <> ".json" && process.self() != observer
        {
          True -> {
            let gate = process.new_subject()
            process.send(reading, gate)
            let assert Ok(Nil) = process.receive(gate, 4000)
            let outcome = storage.read_object(path)
            process.send(read_finished, Nil)
            outcome
          }
          False -> storage.read_object(path)
        }
      },
    )
  let #(ctx, root) =
    start_test_replica(
      storage,
      broker.local(),
      5000,
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let assert Ok(_) = store.put_loop(ctx.store, loop)
  let mcp =
    "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"signal_ingest\",\"arguments\":{\"id\":\""
    <> loop.id
    <> "\",\"summary\":\"MCP blocked\"}}}"
  let path = "/api/v1/loops/" <> loop.id <> "/signals"
  list.each(
    [
      #(path, "{\"summary\":\"REST blocked\"}", 503),
      #("/mcp", mcp, 200),
    ],
    fn(call) {
      let #(path, body, status) = call
      let response = process.new_subject()
      let _ =
        process.spawn_unlinked(fn() {
          let ctx =
            ops.Context(
              ..ctx,
              registry: registry.with_deadline(
                ctx.registry,
                broker.monotonic_ms() + 350,
              ),
            )
          process.send(
            response,
            http_req(ctx, ghttp.Post, path, body, json_headers()),
          )
        })
      let assert Ok(gate) = process.receive(reading, 1500)
      let assert Ok(reply) = process.receive(response, 1500)
      assert reply.status == status
      assert string.contains(simulate.read_body(reply), "unavailable")
      case status {
        503 -> {
          assert response.get_header(reply, "retry-after") == Ok("1")
        }
        _ -> {
          assert string.contains(simulate.read_body(reply), "\"isError\":true")
        }
      }
      process.send(gate, Nil)
      assert process.receive(read_finished, 1500) == Ok(Nil)
    },
  )
  assert store.list_signals(ctx.store, loop.id) == Ok([])
  stop_replica(root)
  s3_loopback.stop(s3)
}

pub fn worker_read_client_exit_is_retryable_without_restarting_worker_test() {
  let loop = sample_loop()
  let storage = local_fs.new("/tmp/open_loop_client_exit_" <> random_hex(6))
  let storage =
    storage_port.Storage(..storage, read_object: fn(path) {
      case path == "loops/" <> loop.id <> ".json" {
        // The worker first loads the Loop. Listing its signals reads the
        // root again to locate its committed child versions.
        True -> exit_on_second_loop_read()
        False -> Nil
      }
      storage.read_object(path)
    })
  let #(ctx, root) =
    start_test_replica(
      storage,
      broker.local(),
      5000,
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let assert Ok(_) = store.put_loop(ctx.store, loop)
  let assert Ok(w) = registry.worker_for(ctx.registry, loop.id)
  let assert Error(worker.WorkerUnavailable(_)) =
    worker.create_suggestion(
      w,
      "Retryable",
      "Read signals",
      "Check availability",
      80,
      [],
    )
  assert registry.worker_for(ctx.registry, loop.id) == Ok(w)
  assert store.list_suggestions(ctx.store, loop.id) == Ok([])
  stop_replica(root)
}

@external(erlang, "open_loop_test_ffi", "exit_on_second_loop_read")
fn exit_on_second_loop_read() -> Nil

pub fn socket_upload_uses_the_same_request_deadline_test() {
  let #(ctx, _) =
    start_test_ctx_full(
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let port = free_port()
  let assert Ok(_) =
    mist.new(fn(req) {
      let limited =
        ops.Context(
          ..ctx,
          registry: registry.with_deadline(
            ctx.registry,
            broker.monotonic_ms() + 750,
          ),
        )
      http.serve(req, limited, "test-secret-key-base-0123456789abcdef")
    })
    |> mist.bind("127.0.0.1")
    |> mist.port(port)
    |> mist.start
  let body = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}"
  assert string.contains(partial_post(port, "/mcp", body, True), " 200 ")
  let expired = partial_post(port, "/mcp", body, False)
  assert string.contains(expired, " 503 ")
  assert string.contains(string.lowercase(expired), "connection: close")
  assert string.contains(string.lowercase(expired), "retry-after: 1")
}

@external(erlang, "open_loop_test_ffi", "partial_post")
fn partial_post(port: Int, path: String, body: String, complete: Bool) -> String

pub fn operation_contracts_match_rest_and_openapi_and_cover_dependencies_test() {
  let read_only = [
    "health.get", "monoid.status", "workspace.get", "workspace.github_repos",
    "template.list", "loop.list", "loop.get", "signal.list", "suggestion.list",
    "solution.list", "run.list", "reflection.list",
  ]
  let loop_writes = [
    "loop.update", "loop.pause", "loop.resume", "loop.advance",
    "loop.rebind_chat", "signal.ingest", "suggestion.create",
    "suggestion.select", "solution.create", "solution.approve", "run.report_pr",
    "run.record_merge", "reflection.create",
  ]
  let station = ops.station_chat_timeout_ms()
  let github_merge = vcs.github_merge_timeout_ms()
  let external =
    dict.from_list([
      #("workspace.github_repos", github_app.repository_listing_timeout_ms()),
      #("loop.recommend_metrics", ops.recommendation_chat_timeout_ms()),
      #("loop.advance", station + github_merge),
      #("loop.rebind_chat", 2 * station),
      #("suggestion.select", station),
      #("solution.approve", station),
      #("run.report_pr", vcs.github_request_timeout_ms()),
      #("run.record_merge", station + github_merge),
    ])
  let contract = {
    use timeout <- decode.field("x-request-timeout-ms", decode.int)
    use read_only <- decode.field("x-read-only", decode.bool)
    use loop_worker <- decode.field("x-loop-worker", decode.bool)
    decode.success(#(timeout, read_only, loop_worker))
  }
  let assert Ok(paths) =
    json.parse(
      json.to_string(ops.openapi_json("test")),
      decode.at(
        ["paths"],
        decode.dict(decode.string, decode.dict(decode.string, contract)),
      ),
    )
  let table = ops.all()
  let ids = list.map(table, fn(op) { op.id })
  assert list.all(list.append(read_only, loop_writes), list.contains(ids, _))
  assert list.all(dict.keys(external), list.contains(ids, _))
  list.each(table, fn(op) {
    let expected = case
      list.contains(read_only, op.id),
      list.contains(loop_writes, op.id)
    {
      True, _ -> ops.ReadOnly
      False, True -> ops.LoopWrite
      False, False -> ops.DirectWrite
    }
    assert op.execution == expected
    case dict.get(external, op.id) {
      Ok(bound) -> {
        assert op.timeout_ms > bound + ops.external_storage_margin_ms
      }
      Error(_) -> {
        assert op.timeout_ms == ops.request_timeout_ms
      }
    }
    let assert Ok(methods) = dict.get(paths, op.path)
    assert dict.get(
        methods,
        ghttp.method_to_string(op.method) |> string.lowercase,
      )
      == Ok(#(
        op.timeout_ms,
        expected == ops.ReadOnly,
        expected == ops.LoopWrite,
      ))
    let segments =
      op.path
      |> string.drop_start(1)
      |> string.split("/")
      |> list.map(fn(part) {
        case string.starts_with(part, "{") {
          True -> "example"
          False -> part
        }
      })
    let assert Some(#(matched, _)) = ops.match_route(op.method, segments)
    assert matched.id == op.id
  })
}

pub fn operation_runner_logs_crashes_and_cancels_only_read_timeout_test() {
  let #(ctx, _) =
    start_test_ctx_full(
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let assert Ok(base) = list.find(ops.all(), fn(op) { op.id == "health.get" })
  let crashed = ops.Op(..base, run: fn(_, _) { panic as "fixture crash" })
  let assert Error(ops.InternalError(_)) = ops.execute(ctx, crashed, dict.new())
  let assert Error(ops.OutcomeUnknown(_)) =
    ops.execute(ctx, ops.Op(..crashed, execution: ops.DirectWrite), dict.new())

  let started = process.new_subject()
  let slow =
    ops.Op(..base, timeout_ms: 250, run: fn(_, _) {
      process.send(started, process.self())
      process.sleep_forever()
      Error(ops.Unavailable("fixture interrupted"))
    })
  let assert Error(ops.Unavailable(_)) = ops.execute(ctx, slow, dict.new())
  let assert Ok(pid) = process.receive(started, 1000)
  assert redis_mock.eventually(fn() { !process.is_alive(pid) }, 80)
}

pub fn recommendation_recovers_durable_draft_after_io_task_is_killed_test() {
  let storage = local_fs.new("/tmp/open_loop_rec_recovery_" <> random_hex(6))
  let staged = process.new_subject()
  let draft =
    recommendation_draft(
      "rec_interrupted",
      workspace.local_workspace_id,
      recommendations.Pending,
      auth.now_ms(),
    )
  let storage =
    storage_port.Storage(..storage, put_if_none_match: fn(path, body) {
      let outcome = storage.put_if_none_match(path, body)
      case path {
        "recommendations/rec_interrupted.json" -> {
          process.send(staged, process.self())
          process.sleep_forever()
          outcome
        }
        _ -> outcome
      }
    })
  let #(ctx, root) =
    start_test_replica(
      storage,
      broker.local(),
      5000,
      None,
      [],
      monoid.local_client(),
      vcs.dry_run_vcs_provider(),
    )
  let replied = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      process.send(replied, recommendations.insert(ctx.recommendations, draft))
    })
  let assert Ok(writer) = process.receive(staged, 1500)
  process.kill(writer)
  assert process.receive(replied, 1500)
    == Ok(Error(recommendations.StorageUnavailable))
  assert redis_mock.eventually(
    fn() {
      recommendations.get(ctx.recommendations, draft.id) == Ok(Some(draft))
    },
    80,
  )
  stop_replica(root)
}
