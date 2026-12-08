//// CLI entry point and single-root OTP RestForOne supervision tree (`open-loop [serve | smoke | version]`).

import envoy
import gleam/bit_array
import gleam/crypto
import gleam/erlang/process
import gleam/int
import gleam/io
import gleam/option.{type Option, None, Some}
import gleam/otp/static_supervisor as supervisor
import gleam/result
import gleam/string
import logging
import mist
import open_loop/events
import open_loop/http
import open_loop/llm
import open_loop/model.{type Loop}
import open_loop/ops
import open_loop/registry
import open_loop/sandbox.{type SandboxProvider, L4esConfig}
import open_loop/smoke
import open_loop/store
import open_loop/vcs
import open_loop/worker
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

fn opt_env(key: String) -> Option(String) {
  case envoy.get(key) {
    Ok(raw) ->
      case string.trim(raw) {
        "" -> None
        v -> Some(v)
      }
    Error(_) -> None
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
  let auth_token = opt_env("OPEN_LOOP_TOKEN")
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

  let default_l4es_target = case opt_env("OPEN_LOOP_L4ES_TARGET") {
    None -> None
    Some(raw) ->
      case model.validate_l4es_target(raw) {
        Ok(valid) -> Some(valid)
        Error(e) -> fail("invalid OPEN_LOOP_L4ES_TARGET: " <> e)
      }
  }
  let l4es_key = opt_env("OPEN_LOOP_L4ES_KEY_FILE")
  let l4es_kh = opt_env("OPEN_LOOP_L4ES_KNOWN_HOSTS")
  let build_command = opt_env("OPEN_LOOP_BUILD_COMMAND")
  let default_sandbox_driver = case opt_env("OPEN_LOOP_SANDBOX_DRIVER") {
    None -> "l4es"
    Some(raw) ->
      case model.validate_sandbox_driver(raw) {
        Ok(d) -> d
        Error(e) -> fail("invalid OPEN_LOOP_SANDBOX_DRIVER: " <> e)
      }
  }

  let llm_provider = case
    opt_env("OPEN_LOOP_LLM_BASE_URL"),
    opt_env("OPEN_LOOP_LLM_API_KEY"),
    opt_env("OPEN_LOOP_LLM_MODEL")
  {
    Some(base_url), Some(api_key), Some(model_name) ->
      llm.openai_compat_provider(base_url, api_key, model_name)
    _, _, _ -> llm.heuristic_provider()
  }

  let vcs_provider = case opt_env("OPEN_LOOP_GITHUB_TOKEN") {
    Some(tok) ->
      vcs.github_provider(
        tok,
        opt_env("OPEN_LOOP_GITHUB_API_BASE")
          |> option.unwrap("https://api.github.com"),
      )
    None -> vcs.dry_run_vcs_provider()
  }

  let resolve_sandbox = fn(loop: Loop) -> Result(SandboxProvider, String) {
    case loop.sandbox.driver {
      "local" -> Ok(sandbox.local_provider(data_dir <> "/sandboxes"))
      _ ->
        case loop.sandbox.l4es_target |> option.or(default_l4es_target) {
          Some(target) ->
            Ok(
              sandbox.l4es_provider(L4esConfig(
                target_template: target,
                identity_file: l4es_key,
                known_hosts_file: l4es_kh,
                ssh_executable: "ssh",
                cold_boot_retries: 2,
                cold_boot_retry_delay_ms: 1500,
              )),
            )
          None ->
            Error(
              "l4es sandbox requires OPEN_LOOP_L4ES_TARGET or loop.l4es_target (or set sandbox_driver='local')",
            )
        }
    }
  }

  let store_name = process.new_name("open_loop_store")
  let hub_name = process.new_name("open_loop_events")
  let worker_sup_name = process.new_name("open_loop_workers")
  let reg_name = process.new_name("open_loop_registry")

  let st = store.from_name(store_name)
  let hub = events.from_name(hub_name)
  let reg = registry.from_name(reg_name)

  let deps =
    worker.RuntimeDeps(
      store: st,
      hub:,
      resolve_sandbox:,
      build_command:,
      llm: llm_provider,
      vcs: vcs_provider,
    )
  let ctx =
    ops.Context(
      store: st,
      hub:,
      registry: reg,
      version: version(),
      auth_token:,
      default_l4es_target:,
      default_sandbox_driver:,
    )
  let secret_key_base =
    crypto.strong_random_bytes(48) |> bit_array.base64_url_encode(False)

  // Single-root OTP RestForOne supervision tree:
  //   store -> events -> registry -> worker_factory_supervisor -> mist
  // Placing registry ahead of worker_factory_supervisor guarantees that even a
  // standalone registry crash terminates all old workers before restarting registry,
  // eliminating dual-writer races.
  case
    supervisor.new(supervisor.RestForOne)
    |> supervisor.add(store.supervised(data_dir, store_name))
    |> supervisor.add(events.supervised(hub_name))
    |> supervisor.add(registry.supervised(deps, worker_sup_name, reg_name))
    |> supervisor.add(registry.worker_supervisor_spec(worker_sup_name))
    |> supervisor.add(
      mist.new(http.serve(_, ctx, secret_key_base))
      |> mist.bind(bind)
      |> mist.port(port)
      |> mist.supervised,
    )
    |> supervisor.start
  {
    Ok(_) -> {
      registry.boot_autonomous_loops(reg, st)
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
          <> ", sandbox: "
          <> default_sandbox_driver
          <> ", llm: "
          <> llm_provider.name
          <> ", vcs: "
          <> vcs_provider.name
          <> ")",
      )
      process.sleep_forever()
    }
    Error(err) -> fail("cannot start supervision tree: " <> string.inspect(err))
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
