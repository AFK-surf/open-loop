import gleam/erlang/process.{type Pid}
import gleam/int
import gleam/option.{Some}
import open_loop/broker/config
import open_loop/broker/port as broker

pub fn broker_on(port: Int, prefix: String) -> broker.Broker {
  let assert Ok(config) =
    config.parse(
      Some(
        "redis://fixture:fixture%3Apassword@127.0.0.1:"
        <> int.to_string(port)
        <> "/2",
      ),
      prefix,
    )
  let assert Ok(started) = broker.start(config)
  started.data
}

pub fn eventually(check: fn() -> Bool, attempts: Int) -> Bool {
  case check(), attempts > 1 {
    True, _ -> True
    False, True -> {
      process.sleep(15)
      eventually(check, attempts - 1)
    }
    False, False -> False
  }
}

@external(erlang, "open_loop_redis_mock", "start")
pub fn start(auth: List(String)) -> #(Pid, Int)

@external(erlang, "open_loop_redis_mock", "stop")
pub fn stop(mock: Pid) -> Nil

@external(erlang, "open_loop_redis_mock", "drop_clients")
pub fn drop_clients(mock: Pid) -> Nil

@external(erlang, "open_loop_redis_mock", "available")
pub fn available(mock: Pid, available: Bool) -> Nil

@external(erlang, "open_loop_redis_mock", "advance")
pub fn advance(mock: Pid, milliseconds: Int) -> Nil

@external(erlang, "open_loop_redis_mock", "command_status_redacted")
pub fn command_status_redacted(broker: broker.Broker, sensitive: String) -> Bool

@external(erlang, "open_loop_redis_mock", "verify_resp")
pub fn verify_resp() -> Bool

@external(erlang, "open_loop_redis_mock", "verify_tls")
pub fn verify_tls() -> Bool

@external(erlang, "open_loop_redis_mock", "flush_all")
pub fn flush_all(mock: Pid) -> Nil

@external(erlang, "open_loop_redis_mock", "lease_requests")
pub fn lease_requests(mock: Pid) -> #(Int, Int)
