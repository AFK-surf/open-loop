import gleam/erlang/process
import gleam/int
import gleam/json
import gleam/list
import gleam/option.{None, Some}
import open_loop/broker/config
import open_loop/broker/lease
import open_loop/broker/port as broker
import open_loop/events
import open_loop/github_app
import redis_mock

pub fn resp2_codec_test() {
  assert redis_mock.verify_resp()
}

pub fn redis_config_and_auth_redaction_test() {
  assert config.parse(None, "ignored namespace") == Ok(config.Local)
  assert config.parse(Some("invalid://secret@localhost"), "test")
    == Error("invalid OPEN_LOOP_REDIS_URL")
  list.each(
    [
      "redis://",
      "redis://localhost:0",
      "redis://localhost:65536",
      "redis://localhost/-1",
      "redis://localhost/?q=1",
      "redis://localhost/#fragment",
      "redis://localhost/1/2",
      "redis://user:p%ZZ@localhost",
    ],
    fn(url) {
      assert config.parse(Some(url), "test")
        == Error("invalid OPEN_LOOP_REDIS_URL")
    },
  )
  let assert Ok(config.Redis(..)) =
    config.parse(Some("rediss://user:password@[::1]:6380/2"), "test_2")
  let assert Error(_) =
    config.parse(Some("redis://localhost"), "bad:namespace*")
  let #(mock, port) = redis_mock.start(["fixture", "fixture:password"])
  let instance = redis_mock.broker_on(port, "config")
  assert redis_mock.command_status_redacted(instance, "fixture:password")
  // Even if a command error echoes its arguments, the broker never returns it.
  assert broker.eval_script(instance, "fixture error", [], [])
    == Error("Redis rejected command")
  let assert Ok(wrong) =
    config.parse(
      Some(
        "redis://fixture:rejected-redis-password@127.0.0.1:"
        <> int.to_string(port),
      ),
      "config",
    )
  assert broker.start(wrong)
    == Error("Redis startup connection or authentication failed")
  broker.stop(instance)
  redis_mock.stop(mock)
}

pub fn tls_verifies_the_ca_and_hostname_test() {
  assert redis_mock.verify_tls()
}

pub fn command_reconnect_pubsub_resubscribe_and_ttl_test() {
  let #(mock, port) = redis_mock.start(["fixture", "fixture:password"])
  let a = redis_mock.broker_on(port, "integration")
  let b = redis_mock.broker_on(port, "integration")
  let other = redis_mock.broker_on(port, "other")
  assert a.instance_id != b.instance_id
  let self = process.new_subject()
  assert broker.subscribe(b, "updates", process.send(self, _)) == Ok(Nil)
  assert broker.publish(a, "updates", "before") == Ok(1)
  assert process.receive(self, 1000) == Ok("before")
  assert broker.publish(other, "updates", "different namespace") == Ok(0)
  assert broker.kv_set_nx(a, "ephemeral", "first", 5000) == Ok(True)
  assert broker.kv_set_nx(b, "ephemeral", "second", 5000) == Ok(False)
  assert broker.eval_script(
      a,
      "return redis.call('GET', KEYS[1])",
      ["ephemeral"],
      [],
    )
    == Ok(broker.Text("first"))
  assert broker.kv_get(other, "ephemeral") == Ok(None)

  redis_mock.available(mock, False)
  redis_mock.drop_clients(mock)
  assert redis_mock.eventually(fn() { broker.health(b) != Ok(Nil) }, 100)
  redis_mock.available(mock, True)
  assert redis_mock.eventually(
    fn() { broker.kv_get(a, "ephemeral") == Ok(Some("first")) },
    160,
  )
  assert redis_mock.eventually(
    fn() { broker.publish(a, "updates", "after") == Ok(1) },
    160,
  )
  assert process.receive(self, 1000) == Ok("after")
  broker.unsubscribe(b, "updates")
  assert redis_mock.eventually(
    fn() { broker.publish(a, "updates", "unsubscribed") == Ok(0) },
    100,
  )
  redis_mock.advance(mock, 5000)
  assert redis_mock.eventually(
    fn() { broker.kv_get(b, "ephemeral") == Ok(None) },
    100,
  )
  broker.stop(other)
  broker.stop(b)
  broker.stop(a)
  redis_mock.stop(mock)
}

pub fn events_fan_out_once_and_keep_workspace_and_payload_test() {
  let #(mock, port) = redis_mock.start(["fixture", "fixture:password"])
  let a = redis_mock.broker_on(port, "events")
  let b = redis_mock.broker_on(port, "events")
  let assert Ok(hub_a) = events.start_with_broker(a)
  let assert Ok(hub_b) = events.start_with_broker(b)
  let local = process.new_subject()
  let remote = process.new_subject()
  events.subscribe(hub_a.data, process.self(), process.send(local, _))
  events.subscribe(hub_b.data, process.self(), process.send(remote, _))
  let payload = json.object([#("recommendation_id", json.string("rec_demo"))])
  events.publish(
    hub_a.data,
    events.Event("recommendation.ready", "ws_demo", "rec_demo", payload, 42),
  )
  let assert Ok(local_delivery) = process.receive(local, 1000)
  let assert Ok(remote_delivery) = process.receive(remote, 1000)
  assert local_delivery.event.workspace_id == remote_delivery.event.workspace_id
  assert remote_delivery.event.workspace_id == "ws_demo"
  assert remote_delivery.event.kind == "recommendation.ready"
  assert remote_delivery.event.loop_id == "rec_demo"
  assert remote_delivery.event.at_ms == 42
  assert json.to_string(remote_delivery.event.payload)
    == json.to_string(payload)
  assert process.receive(local, 75) == Error(Nil)
  assert process.receive(remote, 75) == Error(Nil)
  broker.stop(b)
  broker.stop(a)
  redis_mock.stop(mock)
}

pub fn github_candidates_shared_and_atomically_consumed_test() {
  let #(mock, port) = redis_mock.start(["fixture", "fixture:password"])
  let a = redis_mock.broker_on(port, "oauth")
  let b = redis_mock.broker_on(port, "oauth")
  let cfg =
    github_app.GitHubAppConfig(
      "1",
      "app",
      "",
      "https://api.example.com",
      "https://example.com",
      "client",
      "secret",
    )
  let assert Ok(app_a) = github_app.start_with_broker(cfg, a)
  let assert Ok(app_b) = github_app.start_with_broker(cfg, b)
  let first = github_app.InstallationInfo(42, 12, "acme", "Organization", False)
  let second =
    github_app.InstallationInfo(43, 13, "beta", "Organization", False)
  let ws = "ws_demo"
  let user = "gh:42"
  assert github_app.put_connect_candidates(app_a.data, ws, user, [first, second])
    == Ok(Nil)
  assert github_app.get_connect_candidates(app_b.data, ws, user)
    == Ok([first, second])
  assert github_app.get_connect_candidates(app_b.data, "ws_other", user)
    == Ok([])
  assert github_app.get_connect_candidates(app_b.data, ws, "gh:43") == Ok([])

  let results = process.new_subject()
  list.each([app_a.data, app_b.data], fn(app) {
    let _ =
      process.spawn_unlinked(fn() {
        process.send(
          results,
          github_app.consume_connect_candidate(app, ws, user, 42),
        )
      })
    Nil
  })
  let assert Ok(result_1) = process.receive(results, 1000)
  let assert Ok(result_2) = process.receive(results, 1000)
  assert list.count([result_1, result_2], fn(result) { result == Ok(first) })
    == 1
  assert github_app.get_connect_candidates(app_a.data, ws, user) == Ok([second])
  redis_mock.advance(mock, 300_000)
  assert github_app.get_connect_candidates(app_b.data, ws, user) == Ok([])
  assert github_app.put_connect_candidates(app_a.data, ws, user, [second])
    == Ok(Nil)
  assert github_app.consume_connect_candidate(app_b.data, ws, user, 43)
    == Ok(second)
  assert github_app.get_connect_candidates(app_a.data, ws, user) == Ok([])
  broker.stop(b)
  broker.stop(a)
  redis_mock.stop(mock)
}

pub fn loop_lease_renewal_takeover_and_release_over_resp_test() {
  let #(mock, port) = redis_mock.start(["fixture", "fixture:password"])
  let a = redis_mock.broker_on(port, "leases")
  let b = redis_mock.broker_on(port, "leases")
  let assert Ok(lease.Acquired(first)) = lease.acquire(a, "loop_demo", 30_000)
  assert lease.acquire(b, "loop_demo", 30_000) == Ok(lease.Busy)
  redis_mock.advance(mock, 10_000)
  let assert Ok(lease.Renewed(first)) = lease.renew(a, first)
  redis_mock.advance(mock, 20_000)
  assert lease.acquire(b, "loop_demo", 30_000) == Ok(lease.Busy)
  redis_mock.advance(mock, 10_000)
  let assert Ok(lease.Acquired(second)) = lease.acquire(b, "loop_demo", 30_000)
  assert lease.renew(a, first) == Ok(lease.Lost)
  assert lease.release(a, first) == Ok(False)
  assert lease.acquire(a, "loop_demo", 30_000) == Ok(lease.Busy)
  assert lease.release(b, second) == Ok(True)
  let assert Ok(lease.Acquired(third)) = lease.acquire(a, "loop_demo", 30_000)
  assert lease.release(a, first) == Ok(False)
  assert lease.release(a, third) == Ok(True)
  broker.stop(b)
  broker.stop(a)
  redis_mock.stop(mock)
}

pub fn flushall_retires_previous_lease_token_over_resp_test() {
  let #(mock, port) = redis_mock.start(["fixture", "fixture:password"])
  let a = redis_mock.broker_on(port, "leases")
  let b = redis_mock.broker_on(port, "leases")
  let assert Ok(lease.Acquired(previous)) =
    lease.acquire(a, "loop_demo", 30_000)
  redis_mock.flush_all(mock)
  let assert Ok(lease.Acquired(next)) = lease.acquire(b, "loop_demo", 30_000)
  assert lease.renew(a, previous) == Ok(lease.Lost)
  assert lease.release(a, previous) == Ok(False)
  assert lease.release(b, next) == Ok(True)
  broker.stop(b)
  broker.stop(a)
  redis_mock.stop(mock)
}

pub fn discovery_batches_at_resp_array_limit_test() {
  let #(redis, port) = redis_mock.start(["fixture", "fixture:password"])
  let client = redis_mock.broker_on(port, "discovery")
  let ids =
    list.index_map(list.repeat(Nil, 16_385), fn(_, id) {
      "loop_" <> int.to_string(id)
    })
  let assert Ok(lease.Acquired(_)) =
    lease.acquire(client, "loop_16384", lease.ttl_ms)
  let assert Ok(missing) = lease.unleased(client, ids)
  assert list.length(missing) == 16_384
  assert !list.contains(missing, "loop_16384")
  assert redis_mock.lease_requests(redis) == #(2, 1)
  broker.stop(client)
  redis_mock.stop(redis)
}
