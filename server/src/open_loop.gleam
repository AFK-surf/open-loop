//// CLI entry point and single-root OTP RestForOne supervision tree
//// (`open-loop [serve | smoke | version]`).

import envoy
import gleam/bit_array
import gleam/crypto
import gleam/erlang/process
import gleam/int
import gleam/io
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/otp/static_supervisor as supervisor
import gleam/otp/supervision
import gleam/result
import gleam/string
import logging
import mist
import open_loop/auth
import open_loop/broker/config as broker_config
import open_loop/broker/port as broker
import open_loop/connector
import open_loop/events
import open_loop/github_app
import open_loop/http
import open_loop/monoid
import open_loop/ops
import open_loop/recommendations
import open_loop/registry
import open_loop/smoke
import open_loop/storage/config as storage_config
import open_loop/storage/port as storage_port
import open_loop/storage/reclaimer
import open_loop/storage/s3
import open_loop/store
import open_loop/vcs
import open_loop/worker
import open_loop/workspace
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
  let broker_config = case broker_config.from_env() {
    Ok(config) -> config
    Error(error) -> fail(error)
  }
  let storage = case storage_config.from_env(data_dir) {
    Ok(storage) -> storage
    Error(error) -> fail("invalid storage configuration: " <> error)
  }
  let application =
    supervision.supervisor(fn() {
      // This root child is temporary. Its startup check runs once per server,
      // before its own supervised children can start or restart.
      check_storage_at_startup(storage)
      start_application(
        bind,
        port,
        is_loopback,
        auth_cfg,
        broker_config,
        storage,
      )
    })
    |> supervision.restart(supervision.Temporary)
    |> supervision.significant(True)
  case
    supervisor.new(supervisor.OneForOne)
    |> supervisor.auto_shutdown(supervisor.AnySignificant)
    // The application's migration reads can fill the cache immediately.
    // Restarting the cache leaves the application subtree running.
    |> supervisor.add(storage_port.cache_supervised())
    |> supervisor.add(s3.transport_supervised())
    |> supervisor.add(application)
    |> supervisor.start
  {
    Ok(started) -> {
      let mon = process.monitor(started.pid)
      let down =
        process.new_selector()
        |> process.select_specific_monitor(mon, fn(d) { d })
        |> process.selector_receive_forever
      logging.log(
        logging.Error,
        "root supervision tree exited unexpectedly: " <> string.inspect(down),
      )
      halt(1)
    }
    Error(err) -> fail("cannot start supervision tree: " <> string.inspect(err))
  }
}

fn check_storage_at_startup(storage: storage_port.Storage) -> Nil {
  case storage.mode {
    "s3" ->
      case storage.test_connection() {
        Ok(_) -> Nil
        Error(error) ->
          fail("S3 storage startup check failed: " <> string.inspect(error))
      }
    _ -> Nil
  }
}

fn start_application(
  bind: String,
  port: Int,
  is_loopback: Bool,
  auth_cfg: auth.AuthConfig,
  broker_config: broker_config.Config,
  storage: storage_port.Storage,
) -> actor.StartResult(supervisor.Supervisor) {
  let broker = broker.named(broker_config)
  let ws_name = process.new_name("open_loop_workspaces")
  let hub_name = process.new_name("open_loop_events")
  let connector_name = process.new_name("open_loop_connector")
  let worker_sup_name = process.new_name("open_loop_workers")
  let rec_name = process.new_name("open_loop_recommendations")
  let reg_name = process.new_name("open_loop_registry")

  let st = case
    store.start_with_storage(storage, opt_env("OPEN_LOOP_LEGACY_WORKSPACE_ID"))
  {
    Ok(store) -> store
    Error(error) -> fail("could not prepare storage: " <> string.inspect(error))
  }
  let ws_store = workspace.from_name(ws_name)
  let hub = events.from_name(hub_name)
  let conn_hub = connector.from_name_with_broker(connector_name, broker)
  let reg = registry.from_name_with_broker(reg_name, broker)

  let allow_no_ci = case opt_env("OPEN_LOOP_ALLOW_NO_CI") {
    Some("true") | Some("1") | Some("TRUE") -> True
    _ -> False
  }
  let allow_dry_run = case opt_env("OPEN_LOOP_ALLOW_DRY_RUN") {
    Some("true") | Some("1") | Some("TRUE") -> True
    _ -> False
  }
  let connector_enabled = case opt_env("OPEN_LOOP_MONOID_CONNECTOR") {
    Some("false") | Some("0") | Some("FALSE") -> False
    Some("true") | Some("1") | Some("TRUE") -> True
    _ -> !is_loopback
  }
  let monoid_client = case opt_env("OPEN_LOOP_MONOID_MCP_URL") {
    Some(url) -> monoid.mcp_client(url, opt_env("OPEN_LOOP_MONOID_TOKEN"))
    None ->
      case connector_enabled {
        True ->
          connector.monoid_client_with_app_url(
            conn_hub,
            auth_cfg.public_url,
            opt_env("OPEN_LOOP_MONOID_APP_URL"),
          )
        False ->
          case is_loopback || allow_dry_run {
            True -> monoid.local_client()
            False ->
              fail(
                "refusing to run local stub Monoid client on non-loopback bind; enable OPEN_LOOP_MONOID_CONNECTOR, set OPEN_LOOP_MONOID_MCP_URL, or explicitly set OPEN_LOOP_ALLOW_DRY_RUN=true",
              )
          }
      }
  }
  let gh_app_id = opt_env("OPEN_LOOP_GITHUB_APP_ID")
  let gh_app_slug = opt_env("OPEN_LOOP_GITHUB_APP_SLUG")
  let gh_app_key_raw = opt_env("OPEN_LOOP_GITHUB_APP_PRIVATE_KEY")
  let gh_app_client_id = opt_env("OPEN_LOOP_GITHUB_APP_CLIENT_ID")
  let gh_app_client_secret = opt_env("OPEN_LOOP_GITHUB_APP_CLIENT_SECRET")
  let gh_app_cfg = case
    gh_app_id,
    gh_app_slug,
    gh_app_key_raw,
    gh_app_client_id,
    gh_app_client_secret
  {
    None, None, None, None, None -> None
    Some(app_id),
      Some(slug),
      Some(key_raw),
      Some(client_id),
      Some(client_secret)
    ->
      case github_app.normalize_private_key_pem(key_raw) {
        Ok(private_key_pem) ->
          Some(github_app.GitHubAppConfig(
            app_id:,
            slug:,
            private_key_pem:,
            api_base: auth_cfg.github_api_base,
            oauth_base: auth_cfg.github_oauth_base,
            client_id:,
            client_secret:,
          ))
        Error(reason) ->
          fail("invalid OPEN_LOOP_GITHUB_APP_PRIVATE_KEY: " <> reason)
      }
    _, _, _, _, _ ->
      fail(
        "partial GitHub App configuration: set OPEN_LOOP_GITHUB_APP_ID, OPEN_LOOP_GITHUB_APP_SLUG, OPEN_LOOP_GITHUB_APP_PRIVATE_KEY, OPEN_LOOP_GITHUB_APP_CLIENT_ID, and OPEN_LOOP_GITHUB_APP_CLIENT_SECRET together (do not share login OAuth App credentials implicitly)",
      )
  }
  let gh_app_name = process.new_name("open_loop_github_app")
  let gh_app_handle =
    option.map(gh_app_cfg, fn(cfg) {
      github_app.from_name_with_broker(cfg, gh_app_name, broker)
    })
  let vcs_provider = case gh_app_handle, opt_env("OPEN_LOOP_GITHUB_TOKEN") {
    Some(app), _ ->
      vcs.github_app_provider(
        app,
        ws_store,
        auth_cfg.github_api_base,
        allow_no_ci,
      )
    None, Some(tok) ->
      vcs.github_provider_with_options(
        tok,
        auth_cfg.github_api_base,
        allow_no_ci,
      )
    None, None ->
      case is_loopback || allow_dry_run {
        True -> vcs.dry_run_vcs_provider()
        False -> vcs.unconfigured_vcs_provider()
      }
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
      broker:,
      registry: reg,
      connector: conn_hub,
      workspaces: ws_store,
      version: version(),
      auth: auth_cfg,
      allowed_hosts:,
      monoid_mode: monoid_client.name,
      monoid: monoid_client,
      recommendations: recommendations.from_name(rec_name),
      vcs_mode: vcs_provider.name,
      github_app: gh_app_handle,
      can_merge_repo: vcs_provider.can_merge_repo,
      actor: auth.LocalAdmin,
      active_workspace: None,
    )
  let secret_key_base =
    crypto.strong_random_bytes(48) |> bit_array.base64_url_encode(False)

  // Dependent application services retain their RestForOne startup order.
  //   [broker] -> workspaces -> [github_app] -> events -> connector -> recommendations -> registry -> workers -> mist
  let root = supervisor.new(supervisor.RestForOne)
  let root = case broker_config {
    broker_config.Local -> root
    broker_config.Redis(connection:, ..) ->
      supervisor.add(root, broker.supervised(connection))
  }
  let sup0 =
    supervisor.add(root, workspace.supervised_with_storage(storage, ws_name))
  let sup1 = case gh_app_cfg {
    Some(cfg) ->
      supervisor.add(
        sup0,
        github_app.supervised_with_broker(cfg, gh_app_name, broker),
      )
    None -> sup0
  }
  use started <- result.map(
    sup1
    |> supervisor.add(events.supervised_with_broker(hub_name, broker))
    |> supervisor.add(connector.supervised_with_broker(
      storage,
      connector_name,
      broker,
    ))
    |> supervisor.add(recommendations.supervised(
      rec_name,
      storage,
      monoid_client.archive_chat,
    ))
    |> supervisor.add(registry.supervised_with_broker(
      deps,
      worker_sup_name,
      reg_name,
      broker,
      5000,
    ))
    |> supervisor.add(registry.worker_supervisor_spec(worker_sup_name))
    |> supervisor.add(
      mist.new(http.serve(_, ctx, secret_key_base))
      |> mist.bind(bind)
      |> mist.port(port)
      |> mist.supervised,
    )
    |> supervisor.add(reclaimer.supervised(storage))
    |> supervisor.start,
  )
  logging.log(
    logging.Info,
    "open-loop "
      <> version()
      <> " listening on "
      <> bind
      <> ":"
      <> int.to_string(port)
      <> " (storage: "
      <> storage.mode
      <> ", broker: "
      <> broker.mode
      <> ", monoid: "
      <> monoid_client.name
      <> ", vcs: "
      <> vcs_provider.name
      <> ")",
  )
  started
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
