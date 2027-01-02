//// Volatile replica coordination. All durable records belong to Storage.

import gleam/bit_array
import gleam/dynamic.{type Dynamic}
import gleam/erlang/process
import gleam/int
import gleam/json.{type Json}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/otp/supervision
import gleam/result
import open_loop/broker/config.{type Config, type Connection}
import redis_resp
import redis_resp/lease as redis_lease
import utc_time

pub type Client =
  redis_resp.Client

pub type Broker {
  Broker(
    mode: String,
    instance_id: String,
    prefix: String,
    client: Option(Client),
  )
}

pub type Reply {
  Null
  Text(String)
  Number(Int)
  Items(List(Reply))
  RedisError
}

pub fn local() -> Broker {
  Broker("local", "", "", None)
}

/// Only one broker is registered in a release. Tests can start independent ones.
pub fn named(config: Config) -> Broker {
  case config {
    config.Local -> Broker(..local(), instance_id: random_hex(16))
    config.Redis(_, prefix) ->
      Broker("redis", random_hex(16), prefix, Some(named_client()))
  }
}

pub fn supervised(
  connection: Connection,
) -> supervision.ChildSpecification(Client) {
  supervision.worker(fn() {
    start_client(connection, True) |> result.map_error(actor.InitFailed)
  })
}

pub fn start(config: Config) -> Result(actor.Started(Broker), String) {
  case config {
    config.Local -> Ok(actor.Started(process.self(), named(config)))
    config.Redis(connection, prefix) -> {
      use started <- result.map(start_client(connection, False))
      actor.Started(
        started.pid,
        Broker("redis", random_hex(16), prefix, Some(started.data)),
      )
    }
  }
}

pub fn stop(broker: Broker) -> Nil {
  case broker.client {
    None -> Nil
    Some(client) -> redis_resp.stop(client)
  }
}

pub fn health(broker: Broker) -> Result(Nil, String) {
  case broker.client {
    None -> Ok(Nil)
    Some(client) ->
      redis_resp.health(client)
      |> result.replace_error("Redis broker unavailable")
  }
}

pub fn publish(
  broker: Broker,
  channel: String,
  payload: String,
) -> Result(Int, String) {
  use reply <- result.try(
    command(broker, ["PUBLISH", key(broker, channel), payload]),
  )
  case reply {
    Number(delivered) -> Ok(delivered)
    Null -> Ok(0)
    _ -> unexpected_reply()
  }
}

/// The command process handles best-effort updates in sender order.
pub fn publish_async(broker: Broker, channel: String, payload: String) -> Nil {
  cast(broker, ["PUBLISH", key(broker, channel), payload])
}

/// Callbacks run in the subscriber process. They must only enqueue work.
pub fn subscribe(
  broker: Broker,
  channel: String,
  on_message: fn(String) -> Nil,
) -> Result(Nil, String) {
  case broker.client {
    None -> Ok(Nil)
    Some(client) ->
      redis_resp.subscribe(
        client,
        bit_array.from_string(key(broker, channel)),
        fn(bytes) {
          case bit_array.to_string(bytes) {
            Ok(message) -> on_message(message)
            Error(_) -> Nil
          }
        },
      )
      |> result.replace_error("Redis broker unavailable")
  }
}

pub fn unsubscribe(broker: Broker, channel: String) -> Nil {
  case broker.client {
    None -> Nil
    Some(client) ->
      redis_resp.unsubscribe(
        client,
        bit_array.from_string(key(broker, channel)),
      )
  }
}

pub fn kv_get(broker: Broker, name: String) -> Result(Option(String), String) {
  case broker.client {
    None -> Ok(None)
    Some(client) -> redis_lease.owner(client, key(broker, name)) |> redact
  }
}

/// The requested keys absent from Redis. Split at the RESP array limit,
/// accounting for the command verb. Callers use this for small lease tokens.
pub fn missing_keys(
  broker: Broker,
  keys: List(String),
) -> Result(List(String), String) {
  keys
  |> list.sized_chunk(into: redis_resp.max_array_items() - 1)
  |> list.try_map(missing_batch(broker, _))
  |> result.map(list.flatten)
}

fn missing_batch(
  broker: Broker,
  keys: List(String),
) -> Result(List(String), String) {
  use reply <- result.try(
    command(broker, ["MGET", ..list.map(keys, key(broker, _))]),
  )
  case reply {
    Items(values) ->
      Ok(
        list.zip(keys, values)
        |> list.filter_map(fn(entry) {
          case entry {
            #(name, Null) -> Ok(name)
            _ -> Error(Nil)
          }
        }),
      )
    _ -> unexpected_reply()
  }
}

pub fn kv_set(
  broker: Broker,
  name: String,
  value: String,
  ttl_ms: Int,
) -> Result(Nil, String) {
  command(broker, set_args(broker, name, value, ttl_ms)) |> result.replace(Nil)
}

pub fn kv_set_async(
  broker: Broker,
  name: String,
  value: String,
  ttl_ms: Int,
) -> Nil {
  cast(broker, set_args(broker, name, value, ttl_ms))
}

pub fn kv_set_nx(
  broker: Broker,
  name: String,
  value: String,
  ttl_ms: Int,
) -> Result(Bool, String) {
  case broker.client {
    None -> Ok(False)
    Some(client) ->
      redis_lease.acquire(client, key(broker, name), value, ttl_ms) |> redact
  }
}

pub fn kv_del(broker: Broker, name: String) -> Result(Nil, String) {
  command(broker, ["DEL", key(broker, name)]) |> result.replace(Nil)
}

pub fn kv_del_async(broker: Broker, name: String) -> Nil {
  cast(broker, ["DEL", key(broker, name)])
}

fn set_args(
  broker: Broker,
  name: String,
  value: String,
  ttl_ms: Int,
) -> List(String) {
  ["SET", key(broker, name), value, "PX", int.to_string(ttl_ms)]
}

pub fn eval_script(
  broker: Broker,
  script: String,
  keys: List(String),
  args: List(String),
) -> Result(Reply, String) {
  let keys = list.map(keys, key(broker, _))
  command(broker, [
    "EVAL",
    script,
    int.to_string(list.length(keys)),
    ..list.append(keys, args)
  ])
}

/// Redis SCAN may return duplicates or empty nonterminal pages. Use MGET to
/// read one page and ignore keys that expired between SCAN and MGET.
pub fn scan_values(
  broker: Broker,
  prefix: String,
) -> Result(List(String), String) {
  scan_values_loop(
    broker,
    key(broker, prefix) <> "*",
    "0",
    [],
    monotonic_ms() + 2500,
  )
}

fn scan_values_loop(
  broker: Broker,
  pattern: String,
  cursor: String,
  values: List(String),
  deadline: Int,
) -> Result(List(String), String) {
  case broker.client, monotonic_ms() >= deadline {
    None, _ -> Ok([])
    _, True -> Error("Redis scan timed out")
    Some(client), False -> {
      use page <- result.try(
        client_command(client, [
          "SCAN",
          cursor,
          "MATCH",
          pattern,
          "COUNT",
          "128",
        ]),
      )
      case page {
        Items([Text(next), Items(raw_keys)]) -> {
          let keys = strings(raw_keys)
          use new_values <- result.try(case keys {
            [] -> Ok([])
            _ ->
              case client_command(client, ["MGET", ..keys]) {
                Ok(Items(items)) -> Ok(strings(items))
                Error(error) -> Error(error)
                _ -> unexpected_reply()
              }
          })
          let values = list.append(new_values, values)
          case next {
            "0" -> Ok(values)
            _ -> scan_values_loop(broker, pattern, next, values, deadline)
          }
        }
        _ -> unexpected_reply()
      }
    }
  }
}

pub fn strings(replies: List(Reply)) -> List(String) {
  list.filter_map(replies, fn(reply) {
    case reply {
      Text(value) -> Ok(value)
      _ -> Error(Nil)
    }
  })
}

fn command(broker: Broker, parts: List(String)) -> Result(Reply, String) {
  case broker.client {
    None -> Ok(Null)
    Some(client) -> client_command(client, parts)
  }
}

fn cast(broker: Broker, parts: List(String)) -> Nil {
  case broker.client {
    None -> Nil
    Some(client) ->
      redis_resp.cast_command(client, list.map(parts, bit_array.from_string))
  }
}

pub fn key(broker: Broker, name: String) -> String {
  broker.prefix <> ":" <> name
}

fn unexpected_reply() -> Result(a, String) {
  Error("Unexpected Redis reply")
}

/// Re-encode a decoded JSON value for forwarding through an envelope.
@external(erlang, "open_loop_redis_ffi", "json_value")
pub fn json_value(value: Dynamic) -> Json

@external(erlang, "open_loop_redis_ffi", "named")
fn named_client() -> Client

@external(erlang, "open_loop_redis_ffi", "start")
fn start_client(
  connection: Connection,
  named: Bool,
) -> Result(actor.Started(Client), String)

fn client_command(
  client: Client,
  parts: List(String),
) -> Result(Reply, String) {
  redis_resp.command(client, list.map(parts, bit_array.from_string))
  |> redact
  |> result.try(reply)
}

// A server's error text may echo credentials or command arguments.
pub fn redact(outcome: Result(a, String)) -> Result(a, String) {
  case outcome {
    Ok(value) -> Ok(value)
    Error("redis unavailable") -> Error("Redis broker unavailable")
    Error(_) -> Error("Redis rejected command")
  }
}

fn reply(value: redis_resp.Reply) -> Result(Reply, String) {
  case value {
    redis_resp.Null -> Ok(Null)
    redis_resp.Integer(n) -> Ok(Number(n))
    redis_resp.Simple(bytes) | redis_resp.Bulk(bytes) ->
      bit_array.to_string(bytes)
      |> result.map(Text)
      |> result.replace_error("Unexpected Redis reply")
    redis_resp.Array(values) -> list.try_map(values, reply) |> result.map(Items)
    redis_resp.RedisError(_) -> Ok(RedisError)
  }
}

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String

pub fn monotonic_ms() -> Int {
  utc_time.monotonic_ms()
}
