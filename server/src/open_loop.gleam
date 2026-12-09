//// CLI entry point and single-root OTP RestForOne supervision tree (`open-loop [serve | smoke | version]`).

import envoy
import gleam/bit_array
import gleam/crypto
import gleam/erlang/process
import gleam/int
import gleam/io
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/static_supervisor as supervisor
import gleam/result
import gleam/string
import logging
import mist
import open_loop/auth
import open_loop/connector
import open_loop/events
import open_loop/http
import open_loop/monoid
import open_loop/ops
import open_loop/registry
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
  let github_client_id = opt_env("OPEN_LOOP_GITHUB_CLIENT_ID")
  let github_client_secret = opt_env("OPEN_LOOP_GITHUB_CLIENT_SECRET")
  let github_allowed_users = case opt_env("OPEN_LOOP_GITHUB_ALLOWED_USERS") {
    None -> []
    Some(raw) ->
      raw
      |> string.split(",")
      |> list.map(fn(s) { string.lowercase(string.trim(s)) })
      |> list.filter(fn(s) { s != "" })
  }
  let github_allow_any = case opt_env("OPEN_LOOP_GITHUB_ALLOW_ANY") {
    Some("true") | Some("1") | Some("TRUE") -> True
    _ -> False
  }
  case
    option.is_some(github_client_id)
    && option.is_some(github_client_secret)
    && github_allowed_users == []
    && !github_allow_any
  {
    True ->
      logging.log(
        logging.Warning,
        "GitHub OAuth credentials are set without OPEN_LOOP_GITHUB_ALLOWED_USERS (or OPEN_LOOP_GITHUB_ALLOW_ANY=true); GitHub sign-in is disabled (fail-closed)",
      )
    False -> Nil
  }
  let auth_cfg =
    auth.AuthConfig(
      token: auth_token,
      github_client_id:,
      github_client_secret:,
      github_allowed_users:,
      github_allow_any:,
      public_url: opt_env("OPEN_LOOP_PUBLIC_URL"),
      session_key: auth.derive_session_key(
        opt_env("OPEN_LOOP_SESSION_SECRET"),
        github_client_secret,
        auth_token,
      ),
      github_oauth_base: opt_env("OPEN_LOOP_GITHUB_OAUTH_BASE")
        |> option.unwrap("https://github.com"),
      github_api_base: opt_env("OPEN_LOOP_GITHUB_API_BASE")
        |> option.unwrap("https://api.github.com"),
    )
  let is_loopback = bind == "127.0.0.1" || bind == "localhost" || bind == "::1"
  case !is_loopback && !auth.is_required(auth_cfg) {
    True ->
      fail(
        "refusing to bind non-loopback address "
        <> bind
        <> " without OPEN_LOOP_TOKEN or GitHub OAuth (with OPEN_LOOP_GITHUB_ALLOWED_USERS or OPEN_LOOP_GITHUB_ALLOW_ANY=true)",
      )
    False -> Nil
  }
  let data_dir =
    envoy.get("OPEN_LOOP_DATA_DIR") |> result.unwrap(".open-loop/data")

  let store_name = process.new_name("open_loop_store")
  let hub_name = process.new_name("open_loop_events")
  let connector_name = process.new_name("open_loop_connector")
  let worker_sup_name = process.new_name("open_loop_workers")
  let reg_name = process.new_name("open_loop_registry")

  let st = store.from_name(store_name)
  let hub = events.from_name(hub_name)
  let conn_hub = connector.from_name(connector_name)
  let reg = registry.from_name(reg_name)

  let connector_token = case opt_env("OPEN_LOOP_CONNECTOR_TOKEN") {
    Some(tok) -> Some(tok)
    None -> auth_token
  }
  let connector_enabled = case opt_env("OPEN_LOOP_MONOID_CONNECTOR") {
    Some("false") | Some("0") | Some("FALSE") -> False
    Some("true") | Some("1") | Some("TRUE") -> True
    _ -> option.is_some(opt_env("OPEN_LOOP_CONNECTOR_TOKEN")) || !is_loopback
  }
  case connector_enabled && option.is_none(connector_token) && !is_loopback {
    True ->
      logging.log(
        logging.Warning,
        "Monoid connector enabled without OPEN_LOOP_CONNECTOR_TOKEN or OPEN_LOOP_TOKEN; /v1/connect will reject all stations (fail-closed)",
      )
    False -> Nil
  }
  let monoid_client = case opt_env("OPEN_LOOP_MONOID_MCP_URL") {
    Some(url) -> monoid.mcp_client(url, opt_env("OPEN_LOOP_MONOID_TOKEN"))
    None ->
      case connector_enabled {
        True -> connector.monoid_client(conn_hub, auth_cfg.public_url)
        False -> monoid.local_client()
      }
  }

  let allow_no_ci = case opt_env("OPEN_LOOP_ALLOW_NO_CI") {
    Some("true") | Some("1") | Some("TRUE") -> True
    _ -> False
  }
  let vcs_provider = case opt_env("OPEN_LOOP_GITHUB_TOKEN") {
    Some(tok) ->
      vcs.github_provider_with_options(
        tok,
        opt_env("OPEN_LOOP_GITHUB_API_BASE")
          |> option.unwrap("https://api.github.com"),
        allow_no_ci,
      )
    None -> vcs.dry_run_vcs_provider()
  }

  let deps =
    worker.RuntimeDeps(
      store: st,
      hub:,
      monoid: monoid_client,
      vcs: vcs_provider,
    )
  let allowed_hosts = case opt_env("OPEN_LOOP_ALLOWED_HOSTS") {
    None -> []
    Some(raw) ->
      raw
      |> string.split(",")
      |> list.map(fn(s) { string.lowercase(string.trim(s)) })
      |> list.filter(fn(s) { s != "" })
  }
  let ctx =
    ops.Context(
      store: st,
      hub:,
      registry: reg,
      connector: conn_hub,
      connector_token:,
      version: version(),
      auth: auth_cfg,
      allowed_hosts:,
      monoid_mode: monoid_client.name,
    )
  let secret_key_base =
    crypto.strong_random_bytes(48) |> bit_array.base64_url_encode(False)

  // Single-root OTP RestForOne supervision tree:
  //   store -> events -> connector -> registry -> worker_factory_supervisor -> mist
  // Placing registry ahead of worker_factory_supervisor guarantees that even a
  // standalone registry crash terminates all old workers before restarting registry,
  // eliminating dual-writer races.
  case
    supervisor.new(supervisor.RestForOne)
    |> supervisor.add(store.supervised(data_dir, store_name))
    |> supervisor.add(events.supervised(hub_name))
    |> supervisor.add(connector.supervised(data_dir, connector_name))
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
          <> ", monoid: "
          <> monoid_client.name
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
