//// CLI entry point: `open-loop [serve | smoke | version]`.

import envoy
import gleam/bit_array
import gleam/crypto
import gleam/erlang/process
import gleam/int
import gleam/io
import gleam/option.{None, Some}
import gleam/otp/static_supervisor as supervisor
import gleam/result
import gleam/string
import logging
import mist
import open_loop/events
import open_loop/http
import open_loop/ops
import open_loop/smoke
import open_loop/store
import wisp

pub fn main() -> Nil {
  case plain_arguments() {
    [] | ["serve"] -> start_server()
    ["smoke"] ->
      case smoke.run(version()) {
        True -> halt(0)
        False -> halt(1)
      }
    ["version"] -> {
      io.println("open-loop " <> version())
      halt(0)
    }
    other -> fail("unknown arguments: " <> string.join(other, " "))
  }
}

fn start_server() -> Nil {
  wisp.configure_logger()
  let bind = envoy.get("OPEN_LOOP_BIND") |> result.unwrap("127.0.0.1")
  let port = case envoy.get("OPEN_LOOP_PORT") {
    Error(_) -> 8080
    Ok(raw) ->
      case int.parse(string.trim(raw)) {
        Ok(p) if p > 0 && p <= 65_535 -> p
        _ -> fail("invalid OPEN_LOOP_PORT: " <> raw)
      }
  }
  let auth_token = case envoy.get("OPEN_LOOP_TOKEN") {
    Ok(raw) ->
      case string.trim(raw) {
        "" -> None
        t -> Some(t)
      }
    Error(_) -> None
  }
  let is_loopback = bind == "127.0.0.1" || bind == "localhost" || bind == "::1"
  case !is_loopback && auth_token == None {
    True ->
      fail(
        "refusing to bind non-loopback address "
        <> bind
        <> " without OPEN_LOOP_TOKEN",
      )
    False -> Nil
  }
  let data_dir =
    envoy.get("OPEN_LOOP_DATA_DIR") |> result.unwrap(".open-loop/data")

  case store.open(data_dir), events.start() {
    Error(err), _ -> fail("cannot open store: " <> string.inspect(err))
    _, Error(err) -> fail("cannot start event hub: " <> string.inspect(err))
    Ok(st), Ok(hub_started) -> {
      let ctx =
        ops.Context(
          store: st,
          hub: hub_started.data,
          version: version(),
          auth_token:,
        )
      let secret_key_base =
        crypto.strong_random_bytes(48) |> bit_array.base64_url_encode(False)
      case
        supervisor.new(supervisor.OneForOne)
        |> supervisor.add(
          mist.new(http.serve(_, ctx, secret_key_base))
          |> mist.bind(bind)
          |> mist.port(port)
          |> mist.supervised,
        )
        |> supervisor.start
      {
        Ok(_) -> {
          logging.log(
            logging.Info,
            "open-loop "
              <> version()
              <> " listening on "
              <> bind
              <> ":"
              <> int.to_string(port)
              <> " (data: "
              <> data_dir
              <> ")",
          )
          process.sleep_forever()
        }
        Error(err) -> fail("cannot start HTTP server: " <> string.inspect(err))
      }
    }
  }
}

fn fail(msg: String) -> a {
  io.println_error("open-loop: " <> msg)
  halt(1)
  panic as msg
}

@external(erlang, "open_loop_ffi", "plain_arguments")
fn plain_arguments() -> List(String)

@external(erlang, "open_loop_ffi", "version")
fn version() -> String

@external(erlang, "erlang", "halt")
fn halt(status: Int) -> Nil
