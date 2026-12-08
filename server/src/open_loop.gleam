//// CLI entry point: `open-loop [serve | smoke | version]`.

import envoy
import gleam/bit_array
import gleam/crypto
import gleam/erlang/process
import gleam/int
import gleam/io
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
  let port =
    envoy.get("OPEN_LOOP_PORT")
    |> result.try(int.parse)
    |> result.unwrap(8080)
  let data_dir =
    envoy.get("OPEN_LOOP_DATA_DIR") |> result.unwrap(".open-loop/data")

  case store.open(data_dir), events.start() {
    Error(err), _ -> fail("cannot open store: " <> string.inspect(err))
    _, Error(err) -> fail("cannot start event hub: " <> string.inspect(err))
    Ok(st), Ok(hub_started) -> {
      let ctx =
        ops.Context(store: st, hub: hub_started.data, version: version())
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

fn fail(msg: String) -> Nil {
  io.println_error("open-loop: " <> msg)
  halt(1)
}

@external(erlang, "open_loop_ffi", "plain_arguments")
fn plain_arguments() -> List(String)

@external(erlang, "open_loop_ffi", "version")
fn version() -> String

@external(erlang, "erlang", "halt")
fn halt(status: Int) -> Nil
