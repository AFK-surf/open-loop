//// Renewable, token-checked ownership in the volatile broker.

import gleam/erlang/process.{type Pid}
import gleam/int
import gleam/list
import gleam/option
import gleam/result
import gleam/string
import open_loop/broker/port as broker

pub const ttl_ms = 30_000

pub const renew_interval_ms = 10_000

const renew_script =
  "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('PEXPIRE', KEYS[1], ARGV[2]) else return 0 end"

const release_script =
  "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end"

pub opaque type Lease {
  Lease(key: String, token: String, duration_ms: Int, deadline_ms: Int)
}

pub type Acquire {
  Acquired(Lease)
  Busy
}

pub type Renewal {
  Renewed(Lease)
  Lost
}

const loop_key_prefix = "lease:loop:"

pub fn unleased(
  broker: broker.Broker,
  loop_ids: List(String),
) -> Result(List(String), String) {
  broker.missing_keys(
    broker,
    list.map(loop_ids, fn(id) { loop_key_prefix <> id }),
  )
  |> result.map(
    list.map(_, string.drop_start(_, string.length(loop_key_prefix))),
  )
}

pub fn acquire(
  broker: broker.Broker,
  loop_id: String,
  duration_ms: Int,
) -> Result(Acquire, String) {
  acquire_prepared(broker, prepare(broker, loop_id, duration_ms))
}

/// Generate the token before sending SET so its owner can arrange cleanup.
pub fn prepare(
  broker: broker.Broker,
  loop_id: String,
  duration_ms: Int,
) -> Lease {
  Lease(
    key: loop_key_prefix <> loop_id,
    token: broker.instance_id <> ":" <> random_hex(16),
    duration_ms:,
    deadline_ms: broker.monotonic_ms() + duration_ms,
  )
}

pub fn acquire_prepared(
  broker: broker.Broker,
  lease: Lease,
) -> Result(Acquire, String) {
  use acquired <- result.try(broker.kv_set_nx(
    broker,
    lease.key,
    lease.token,
    lease.duration_ms,
  ))
  case acquired {
    False -> Ok(Busy)
    True -> {
      case valid(lease) {
        True -> Ok(Acquired(lease))
        False -> {
          let _ = release(broker, lease)
          Error("Redis lease expired during acquisition")
        }
      }
    }
  }
}

pub fn token(lease: Lease) -> String {
  lease.token
}

pub fn valid(lease: Lease) -> Bool {
  broker.monotonic_ms() < lease.deadline_ms
}

/// Check both the local deadline and the current Redis token.
pub fn owns(broker: broker.Broker, lease: Lease) -> Bool {
  valid(lease)
  && broker.kv_get(broker, lease.key) == Ok(option.Some(lease.token))
  && valid(lease)
}

pub fn token_status(
  broker: broker.Broker,
  lease: Lease,
) -> Result(Bool, String) {
  broker.kv_get(broker, lease.key)
  |> result.map(fn(value) { value == option.Some(lease.token) })
}

/// The heartbeat keeps running while the worker waits on S3 or a provider.
pub fn keep_alive(
  broker: broker.Broker,
  lease: Lease,
  owner: Pid,
  on_lost: fn() -> Nil,
) -> Nil {
  let _ =
    process.spawn_unlinked(fn() {
      heartbeat(broker, lease, owner, on_lost, renew_interval_ms)
    })
  Nil
}

fn heartbeat(
  broker: broker.Broker,
  lease: Lease,
  owner: Pid,
  on_lost: fn() -> Nil,
  delay: Int,
) -> Nil {
  case owner_alive_after(owner, delay) {
    False -> {
      let _ = release(broker, lease)
      Nil
    }
    True ->
      case renew(broker, lease) {
        Ok(Renewed(next)) ->
          heartbeat(broker, next, owner, on_lost, renew_interval_ms)
        Ok(Lost) -> on_lost()
        Error(_) ->
          case valid(lease) {
            True -> heartbeat(broker, lease, owner, on_lost, 500)
            False -> on_lost()
          }
      }
  }
}

@external(erlang, "open_loop_redis_ffi", "owner_alive_after")
fn owner_alive_after(owner: Pid, delay: Int) -> Bool

pub fn renew(broker: broker.Broker, lease: Lease) -> Result(Renewal, String) {
  case valid(lease) {
    False -> Ok(Lost)
    True -> {
      let deadline = broker.monotonic_ms() + lease.duration_ms
      use reply <- result.try(
        broker.eval_script(
          broker,
          renew_script,
          [
            lease.key,
          ],
          [lease.token, int.to_string(lease.duration_ms)],
        ),
      )
      case reply {
        broker.Number(1) -> {
          let updated = Lease(..lease, deadline_ms: deadline)
          case valid(lease), valid(updated) {
            True, True -> Ok(Renewed(updated))
            _, _ -> Ok(Lost)
          }
        }
        broker.Number(0) -> Ok(Lost)
        _ -> Error("Unexpected Redis lease renewal reply")
      }
    }
  }
}

pub fn release(broker: broker.Broker, lease: Lease) -> Result(Bool, String) {
  use reply <- result.try(
    broker.eval_script(
      broker,
      release_script,
      [
        lease.key,
      ],
      [lease.token],
    ),
  )
  case reply {
    broker.Number(1) -> Ok(True)
    broker.Number(0) -> Ok(False)
    _ -> Error("Unexpected Redis lease release reply")
  }
}

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String
