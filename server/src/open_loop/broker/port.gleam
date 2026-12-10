//// Volatile replica coordination. All durable records belong to Storage.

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

pub type Client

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
    Some(client) -> stop_client(client)
  }
}

pub fn health(broker: Broker) -> Result(Nil, String) {
  case broker.client {
    None -> Ok(Nil)
    Some(client) -> client_health(client)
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
    Some(client) -> client_subscribe(client, key(broker, channel), on_message)
  }
}

pub fn unsubscribe(broker: Broker, channel: String) -> Nil {
  case broker.client {
    None -> Nil
    Some(client) -> client_unsubscribe(client, key(broker, channel))
  }
}

pub fn kv_get(broker: Broker, name: String) -> Result(Option(String), String) {
  use reply <- result.try(command(broker, ["GET", key(broker, name)]))
  case reply {
    Text(value) -> Ok(Some(value))
    Null -> Ok(None)
    _ -> unexpected_reply()
  }
}

/// The requested keys absent from Redis. Split at the RESP array limit,
/// accounting for the command verb. Callers use this for small lease tokens.
pub fn missing_keys(
  broker: Broker,
  keys: List(String),
) -> Result(List(String), String) {
  keys
  |> list.sized_chunk(into: max_array_items() - 1)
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

@external(erlang, "open_loop_redis_ffi", "max_array_items")
fn max_array_items() -> Int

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
  use reply <- result.try(command(
    broker,
    list.append(set_args(broker, name, value, ttl_ms), ["NX"]),
  ))
  case reply {
    Text("OK") -> Ok(True)
    Null -> Ok(False)
    _ -> unexpected_reply()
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
    Some(client) -> client_cast(client, parts)
  }
}

fn key(broker: Broker, name: String) -> String {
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

@external(erlang, "open_loop_redis_ffi", "stop")
fn stop_client(client: Client) -> Nil

@external(erlang, "open_loop_redis_ffi", "health")
fn client_health(client: Client) -> Result(Nil, String)

@external(erlang, "open_loop_redis_ffi", "command")
fn client_command(
  client: Client,
  command: List(String),
) -> Result(Reply, String)

@external(erlang, "open_loop_redis_ffi", "cast_command")
fn client_cast(client: Client, command: List(String)) -> Nil

@external(erlang, "open_loop_redis_ffi", "subscribe")
fn client_subscribe(
  client: Client,
  channel: String,
  handler: fn(String) -> Nil,
) -> Result(Nil, String)

@external(erlang, "open_loop_redis_ffi", "unsubscribe")
fn client_unsubscribe(client: Client, channel: String) -> Nil

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String

@external(erlang, "open_loop_redis_ffi", "now_ms")
pub fn monotonic_ms() -> Int
