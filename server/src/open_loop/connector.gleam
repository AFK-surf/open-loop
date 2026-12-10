//// Outbound Monoid Station Connector Hub (`GET /v1/connect`, WebSocket).
////
//// Each station authenticates with a per-workspace `ol_conn_*` token and is
//// strictly isolated to that workspace (both for task routing and live SSE).
//// Revoking a connector token immediately terminates its live WebSocket(s).

import gleam/bit_array
import gleam/dict.{type Dict}
import gleam/dynamic/decode
import gleam/erlang/process.{type Pid, type Subject}
import gleam/erlang/reference.{type Reference}
import gleam/http/request.{type Request}
import gleam/http/response.{type Response}
import gleam/int
import gleam/json.{type Json}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/otp/supervision
import gleam/result
import gleam/string
import gleam/uri
import logging
import mist
import open_loop/actor_call
import open_loop/broker/port as broker
import open_loop/events.{type Hub as EventsHub, Event}
import open_loop/model.{type Loop}
import open_loop/monoid.{type MonoidClient, MonoidClient}
import open_loop/serial_io
import open_loop/storage/local_fs
import open_loop/storage/port.{type Storage}
import open_loop/workspace

const heartbeat_interval_ms = 15_000

const stale_timeout_ms = 45_000

pub const rpc_timeout_ms = 25_000

pub const station_lookup_timeout_ms = 3000

pub fn sequence_timeout_ms() -> Int {
  port.operation_timeout_ms + 25_000
}

pub fn station_call_timeout_ms() -> Int {
  station_lookup_timeout_ms + rpc_timeout_ms
}

pub const default_monoid_app_url = "https://app.still.fail"

pub type StationInfo {
  StationInfo(
    conn_id: String,
    workspace_id: String,
    name: String,
    workspace: Option(String),
    workspace_name: Option(String),
    stillfail_station_id: Option(String),
    stillfail_origin: Option(String),
    os: String,
    arch: String,
    models: List(String),
    connected_at_ms: Int,
    last_seen_ms: Int,
  )
}

pub opaque type ConnectorHub {
  ConnectorHub(subject: Subject(Message), broker: broker.Broker)
}

pub opaque type Message {
  Register(
    info: StationInfo,
    token_id: Option(String),
    pid: Pid,
    send: fn(String) -> Nil,
    close: fn() -> Nil,
    done: Subject(Nil),
  )
  Unregister(conn_id: String)
  DisconnectToken(token_id: String)
  DisconnectWorkspace(workspace_id: String)
  Touch(conn_id: String, at_ms: Int)
  UpdateMetadata(
    conn_id: String,
    workspace: Option(String),
    workspace_name: Option(String),
    stillfail_station_id: Option(String),
    stillfail_origin: Option(String),
    models: List(String),
    os: Option(String),
    arch: Option(String),
    hostname: Option(String),
    at_ms: Int,
  )
  SyncTaskSeqs(conn_id: String, pairs: List(#(String, Int)))
  NextTaskSeq(task_id: String, reply: Subject(Result(Int, String)))
  RecordPost(
    conn_id: String,
    task_id: String,
    post_key: String,
    reply: fn(Result(Int, String)) -> Nil,
  )
  SeqCompleted(pid: Pid, job: SeqJob, outcome: SeqOutcome)
  ListStations(workspace_id: Option(String), reply: Subject(List(StationInfo)))
  CallStation(
    rpc_id: String,
    workspace_id: String,
    preferred_station: Option(String),
    exact_station: Bool,
    task_id: Option(String),
    method: String,
    params: Json,
    reply: Subject(Result(#(StationInfo, String), String)),
  )
  PickStation(
    workspace_id: String,
    preferred_station: Option(String),
    exact_station: Bool,
    task_id: Option(String),
    reply: Subject(Option(StationInfo)),
  )
  CallConnected(
    request: StationRequest,
    reply: Subject(Result(#(StationInfo, String), String)),
  )
  WaitRemote(
    rpc_id: String,
    reply: Subject(Result(#(StationInfo, String), String)),
    registered: Subject(Nil),
  )
  ResolveRemote(rpc_id: String, outcome: Result(#(StationInfo, String), String))
  ResolveRpc(conn_id: String, rpc_id: String, outcome: Result(String, String))
  CancelRpc(rpc_id: String)
  Gone(process.Down)
}

type SeqJob {
  PersistObserved(List(#(String, Int)))
  Allocate(String, Subject(Result(Int, String)))
  Post(String, String, String, fn(Result(Int, String)) -> Nil)
}

type SeqOutcome =
  Result(#(Dict(String, Int), Int), String)

type ActiveSeq {
  ActiveSeq(Pid, process.Monitor, SeqJob)
}

type StationRequest {
  StationRequest(
    rpc_id: String,
    reply_instance: String,
    workspace_id: String,
    conn_id: String,
    task_id: Option(String),
    method: String,
    params: Json,
    timeout_ms: Int,
  )
}

type RemoteStation {
  RemoteStation(instance_id: String, info: StationInfo)
}

type StationEntry {
  StationEntry(
    info: StationInfo,
    token_id: Option(String),
    pid: Pid,
    monitor: process.Monitor,
    send: fn(String) -> Nil,
    close: fn() -> Nil,
  )
}

type PendingRpc {
  PendingRpc(
    conn_id: String,
    station_info: StationInfo,
    reply: Subject(Result(#(StationInfo, String), String)),
  )
}

type State {
  State(
    storage: Option(Storage),
    self: Subject(Message),
    seq_io: serial_io.Queue(SeqJob),
    seq_active: Option(ActiveSeq),
    broker: broker.Broker,
    remote_pending: Dict(
      String,
      Subject(Result(#(StationInfo, String), String)),
    ),
    stations: Dict(String, StationEntry),
    pending: Dict(String, PendingRpc),
    task_seqs: Dict(String, Int),
    task_routes: Dict(String, String),
    task_workspaces: Dict(String, String),
    post_keys: Dict(String, #(String, Int)),
  )
}

pub fn from_name(name: process.Name(Message)) -> ConnectorHub {
  from_name_with_broker(name, broker.local())
}

pub fn from_name_with_broker(
  name: process.Name(Message),
  broker: broker.Broker,
) -> ConnectorHub {
  ConnectorHub(subject: process.named_subject(name), broker:)
}

pub fn start() -> Result(actor.Started(ConnectorHub), actor.StartError) {
  start_with_options(None, None, broker.local())
}

pub fn start_with_dir(
  data_dir: String,
) -> Result(actor.Started(ConnectorHub), actor.StartError) {
  start_with_storage(local_fs.new(data_dir))
}

pub fn start_with_storage(
  storage: Storage,
) -> Result(actor.Started(ConnectorHub), actor.StartError) {
  start_with_broker(Some(storage), broker.local())
}

pub fn start_with_broker(
  storage: Option(Storage),
  broker: broker.Broker,
) -> Result(actor.Started(ConnectorHub), actor.StartError) {
  start_with_options(storage, None, broker)
}

pub fn supervised(
  data_dir: String,
  name: process.Name(Message),
) -> supervision.ChildSpecification(ConnectorHub) {
  supervised_with_storage(local_fs.new(data_dir), name)
}

pub fn supervised_with_storage(
  storage: Storage,
  name: process.Name(Message),
) -> supervision.ChildSpecification(ConnectorHub) {
  supervised_with_broker(storage, name, broker.local())
}

pub fn supervised_with_broker(
  storage: Storage,
  name: process.Name(Message),
  broker: broker.Broker,
) -> supervision.ChildSpecification(ConnectorHub) {
  supervision.worker(fn() {
    start_with_options(Some(storage), Some(name), broker)
  })
}

fn start_with_options(
  storage: Option(Storage),
  name: Option(process.Name(Message)),
  broker: broker.Broker,
) -> Result(actor.Started(ConnectorHub), actor.StartError) {
  use initial_seqs <- result.try(case storage {
    Some(storage) ->
      load_seqs(storage)
      |> result.map(fn(pair) { pair.0 })
      |> result.map_error(actor.InitFailed)
    None -> Ok(dict.new())
  })
  let builder =
    actor.new_with_initialiser(7000, fn(self) {
      let selector =
        process.new_selector()
        |> process.select(self)
        |> process.select_monitors(Gone)
      let handle = case name {
        Some(n) -> from_name_with_broker(n, broker)
        None -> ConnectorHub(self, broker)
      }
      subscribe_cluster(ConnectorHub(self, broker))
      actor.initialised(State(
        storage:,
        self:,
        seq_io: serial_io.new(),
        seq_active: None,
        broker:,
        remote_pending: dict.new(),
        stations: dict.new(),
        pending: dict.new(),
        task_seqs: initial_seqs,
        task_routes: dict.new(),
        task_workspaces: dict.new(),
        post_keys: dict.new(),
      ))
      |> actor.selecting(selector)
      |> actor.returning(handle)
      |> Ok
    })
    |> actor.on_message(handle_hub)
  case name {
    Some(n) -> builder |> actor.named(n) |> actor.start
    None -> builder |> actor.start
  }
}

pub fn list_stations(hub: ConnectorHub) -> List(StationInfo) {
  cluster_stations(hub, None)
}

pub fn list_stations_for_workspace(
  hub: ConnectorHub,
  workspace_id: String,
) -> List(StationInfo) {
  cluster_stations(hub, Some(workspace_id))
}

fn cluster_stations(
  hub: ConnectorHub,
  workspace_id: Option(String),
) -> List(StationInfo) {
  let reply = process.new_subject()
  process.send(hub.subject, ListStations(workspace_id, reply))
  let local =
    process.receive(reply, station_lookup_timeout_ms) |> result.unwrap([])
  case hub.broker.mode {
    "redis" -> {
      let remote = remote_stations(hub, workspace_id)
      list.append(
        list.map(remote, fn(remote) { #(remote.info.conn_id, remote.info) }),
        list.map(local, fn(info) { #(info.conn_id, info) }),
      )
      |> dict.from_list
      |> dict.values
      |> list.sort(fn(a, b) { string.compare(a.name, b.name) })
    }
    _ -> local
  }
}

pub fn disconnect_token(hub: ConnectorHub, token_id: String) -> Nil {
  process.send(hub.subject, DisconnectToken(token_id))
  broadcast_kick(hub, "token_id", token_id)
}

pub fn disconnect_workspace(hub: ConnectorHub, workspace_id: String) -> Nil {
  process.send(hub.subject, DisconnectWorkspace(workspace_id))
  broadcast_kick(hub, "workspace_id", workspace_id)
}

fn broadcast_kick(hub: ConnectorHub, field: String, value: String) -> Nil {
  case hub.broker.mode {
    "redis" ->
      broker.publish_async(
        hub.broker,
        "conn_kick",
        json.to_string(
          json.object([
            #("origin", json.string(hub.broker.instance_id)),
            #(field, json.string(value)),
          ]),
        ),
      )
    _ -> Nil
  }
}

pub fn station_info_to_json(st: StationInfo) -> Json {
  json.object([
    #("workspace_id", json.string(st.workspace_id)),
    #("name", json.string(st.name)),
    #("workspace", json.nullable(st.workspace, json.string)),
    #("workspace_name", json.nullable(st.workspace_name, json.string)),
    #(
      "stillfail_station_id",
      json.nullable(st.stillfail_station_id, json.string),
    ),
    #("os", json.string(st.os)),
    #("arch", json.string(st.arch)),
    #("models", json.array(st.models, json.string)),
    #("connected_at_ms", json.int(st.connected_at_ms)),
    #("last_seen_ms", json.int(st.last_seen_ms)),
  ])
}

/// Fail-closed per-workspace connector auth:
///   - When auth is enabled, `/v1/connect` REQUIRES a valid non-revoked
///     workspace `ol_conn_*` Bearer token and binds to its workspace.
///   - In tokenless local loopback mode, an `ol_conn_*` token binds to its
///     workspace if supplied; omitting Authorization binds to `ws_local`.
pub fn verify_connector_auth(
  req: Request(body),
  auth_required: Bool,
  verify_conn_token: fn(String) -> Option(#(String, String)),
) -> Result(#(String, Option(String)), String) {
  case request.get_header(req, "authorization") {
    Ok(hdr) -> {
      let trimmed = string.trim(hdr)
      case string.starts_with(trimmed, "Bearer ") {
        True -> {
          let given = string.drop_start(trimmed, 7)
          case verify_conn_token(given) {
            Some(#(ws_id, tok_id)) -> Ok(#(ws_id, Some(tok_id)))
            None -> Error("invalid or revoked workspace connector token")
          }
        }
        False -> Error("expected Authorization: Bearer <token>")
      }
    }
    Error(_) ->
      case auth_required {
        True ->
          Error("missing Authorization: Bearer <ol_conn_...> workspace token")
        False -> Ok(#(workspace.local_workspace_id, None))
      }
  }
}

type WsMsg {
  PostTimedOut(Reference)
  PostRecorded(Reference, Result(Int, String))
  SendText(String)
  HeartbeatTick
  CloseNow
}

type PendingPost {
  PendingPost(
    id: String,
    task: String,
    text: String,
    declared: Option(String),
    timer: process.Timer,
  )
}

type WsState {
  WsState(
    conn_id: String,
    workspace_id: String,
    station_name: String,
    hub: ConnectorHub,
    events: EventsHub,
    self: Subject(WsMsg),
    last_rx_ms: Int,
    pending_posts: Dict(Reference, PendingPost),
  )
}

pub fn handle_ws(
  req: Request(mist.Connection),
  hub: ConnectorHub,
  events: EventsHub,
  workspace_id: String,
  workspace_name: Option(String),
  token_id: Option(String),
  authorized: fn() -> Bool,
) -> Response(mist.ResponseData) {
  let query = case req.query {
    Some(q) -> uri.parse_query(q) |> result.unwrap([])
    None -> []
  }
  let q_get = fn(k: String) {
    list.key_find(query, k)
    |> result.map(string.trim)
    |> result.try(fn(s) {
      case s {
        "" -> Error(Nil)
        v -> Ok(v)
      }
    })
    |> option.from_result
  }
  let station_name = q_get("name") |> option.unwrap("monoid-station")
  let sf_workspace = q_get("stillfail_workspace")
  let os = q_get("os") |> option.unwrap("")
  let arch = q_get("arch") |> option.unwrap("")
  let conn_id = "conn_" <> random_hex(8)
  let device_id = "open_loop_" <> random_hex(6)
  let run_id = "run_" <> random_hex(6)

  mist.websocket(
    request: req,
    on_init: fn(conn) {
      let self = process.new_subject()
      let selector = process.new_selector() |> process.select(self)
      let now = now_ms()
      let info =
        StationInfo(
          conn_id:,
          workspace_id:,
          name: station_name,
          workspace: sf_workspace,
          workspace_name: None,
          stillfail_station_id: None,
          stillfail_origin: None,
          os:,
          arch:,
          models: [],
          connected_at_ms: now,
          last_seen_ms: now,
        )
      let done = process.new_subject()
      process.send(
        hub.subject,
        Register(
          info:,
          token_id:,
          pid: process.self(),
          send: fn(frame) { process.send(self, SendText(frame)) },
          close: fn() { process.send(self, CloseNow) },
          done:,
        ),
      )
      let _ = process.receive(done, 2000)

      let connected_frame =
        json.to_string(
          json.object([
            #("type", json.string("connected")),
            #("device_id", json.string(device_id)),
            #("connector_run_id", json.string(run_id)),
            #("product", json.string("comma")),
            #("tenant_name", json.string("Open Loop")),
            #("group_name", json.string("Open Loop")),
            #(
              "mcp",
              json.object([
                #("name", json.string("open-loop")),
                #("type", json.string("http")),
                #("url", json.string("/mcp")),
                #("shared", json.bool(True)),
                #("workspace_id", json.string(workspace_id)),
                #("workspace_name", case workspace_name {
                  Some(n) -> json.string(n)
                  None -> json.null()
                }),
              ]),
            ),
          ]),
        )
      let _ = mist.send_text_frame(conn, connected_frame)
      let _ = process.send_after(self, heartbeat_interval_ms, HeartbeatTick)

      logging.log(
        logging.Info,
        "monoid connector online: "
          <> station_name
          <> " (ws="
          <> workspace_id
          <> ", "
          <> conn_id
          <> ")",
      )
      events.publish(
        events,
        Event(
          kind: "monoid.connected",
          workspace_id:,
          loop_id: "",
          payload: station_info_to_json(info),
          at_ms: now,
        ),
      )
      #(
        WsState(
          conn_id:,
          workspace_id:,
          station_name:,
          hub:,
          events:,
          self:,
          last_rx_ms: now,
          pending_posts: dict.new(),
        ),
        Some(selector),
      )
    },
    on_close: fn(st: WsState) {
      send_hub(st.hub, Unregister(st.conn_id))
      logging.log(
        logging.Info,
        "monoid connector offline: "
          <> st.station_name
          <> " (ws="
          <> st.workspace_id
          <> ", "
          <> st.conn_id
          <> ")",
      )
      events.publish(
        st.events,
        Event(
          kind: "monoid.disconnected",
          workspace_id: st.workspace_id,
          loop_id: "",
          payload: json.object([
            #("workspace_id", json.string(st.workspace_id)),
            #("name", json.string(st.station_name)),
          ]),
          at_ms: now_ms(),
        ),
      )
    },
    handler: fn(st: WsState, msg, conn) {
      case msg {
        mist.Custom(CloseNow) -> mist.stop()
        mist.Custom(SendText(frame)) ->
          case authorized() {
            False -> mist.stop()
            True ->
              case mist.send_text_frame(conn, frame) {
                Ok(_) -> mist.continue(st)
                Error(_) -> mist.stop()
              }
          }
        mist.Custom(PostTimedOut(post)) ->
          case authorized() {
            False -> mist.stop()
            True ->
              mist.continue(finish_ws_post(
                st,
                conn,
                post,
                Error("timed out recording task post"),
              ))
          }
        mist.Custom(PostRecorded(post, outcome)) ->
          case authorized() {
            False -> mist.stop()
            True -> mist.continue(finish_ws_post(st, conn, post, outcome))
          }
        mist.Custom(HeartbeatTick) -> {
          let now = now_ms()
          case authorized(), now - st.last_rx_ms > stale_timeout_ms {
            False, _ -> mist.stop()
            True, True -> {
              logging.log(
                logging.Warning,
                "monoid connector stale (>45s silent): " <> st.station_name,
              )
              mist.stop()
            }
            True, False -> {
              case st.hub.broker.mode {
                "redis" -> send_hub(st.hub, Touch(st.conn_id, st.last_rx_ms))
                _ -> Nil
              }
              let delay = heartbeat_interval_ms
              let _ = process.send_after(st.self, delay, HeartbeatTick)
              case mist.send_text_frame(conn, "{\"type\":\"heartbeat\"}") {
                Ok(_) -> mist.continue(st)
                Error(_) -> mist.stop()
              }
            }
          }
        }
        mist.Text(raw) ->
          case authorized() {
            False -> mist.stop()
            True -> {
              let now = now_ms()
              let updated = handle_ws_text(st, raw, now, conn)
              mist.continue(WsState(..updated, last_rx_ms: now))
            }
          }
        mist.Binary(_) -> mist.continue(st)
        mist.Closed | mist.Shutdown -> mist.stop()
      }
    },
  )
}

fn handle_ws_text(
  st: WsState,
  raw: String,
  now: Int,
  conn: mist.WebsocketConnection,
) -> WsState {
  let frame_type =
    json.parse(raw, decode.at(["type"], decode.string)) |> result.unwrap("")
  case frame_type {
    "request" -> handle_station_request(st, raw, conn)
    _ -> {
      handle_station_event(st, frame_type, raw, now)
      st
    }
  }
}

fn handle_station_event(
  st: WsState,
  frame_type: String,
  raw: String,
  now: Int,
) -> Nil {
  case frame_type {
    "heartbeat" -> send_hub(st.hub, Touch(st.conn_id, now))
    "metadata" -> {
      let #(sf_ws_id, ws_name, sf_station_id, sf_origin) =
        parse_stillfail_workspace_meta(raw)
      let models = parse_task_models(raw)
      let os =
        json.parse(raw, decode.at(["system_info", "os"], decode.string))
        |> option.from_result
      let arch =
        json.parse(raw, decode.at(["system_info", "arch"], decode.string))
        |> option.from_result
      let hostname =
        json.parse(raw, decode.at(["system_info", "hostname"], decode.string))
        |> option.from_result
      send_hub(
        st.hub,
        UpdateMetadata(
          conn_id: st.conn_id,
          workspace: sf_ws_id,
          workspace_name: ws_name,
          stillfail_station_id: sf_station_id,
          stillfail_origin: sf_origin,
          models:,
          os:,
          arch:,
          hostname:,
          at_ms: now,
        ),
      )
      events.publish(
        st.events,
        Event(
          kind: "monoid.updated",
          workspace_id: st.workspace_id,
          loop_id: "",
          payload: json.object([
            #("workspace_id", json.string(st.workspace_id)),
            #("name", json.string(st.station_name)),
            #("models", json.array(models, json.string)),
          ]),
          at_ms: now,
        ),
      )
    }
    "response" ->
      case json.parse(raw, decode.at(["id"], decode.string)) {
        Ok(rpc_id) -> send_hub(st.hub, ResolveRpc(st.conn_id, rpc_id, Ok(raw)))
        Error(_) -> Nil
      }
    "error" ->
      case json.parse(raw, decode.at(["id"], decode.string)) {
        Ok(rpc_id) -> {
          let err_msg =
            json.parse(raw, decode.at(["error"], decode.string))
            |> result.unwrap("Monoid station rejected request")
          send_hub(st.hub, ResolveRpc(st.conn_id, rpc_id, Error(err_msg)))
        }
        Error(_) -> Nil
      }
    _ -> Nil
  }
}

fn handle_station_request(
  st: WsState,
  raw: String,
  conn: mist.WebsocketConnection,
) -> WsState {
  let req_id =
    json.parse(raw, decode.at(["id"], decode.string)) |> result.unwrap("")
  let method =
    json.parse(raw, decode.at(["method"], decode.string)) |> result.unwrap("")
  case req_id, method {
    "", _ -> st
    id, "task.hello" -> {
      let pairs = parse_hello_tasks(raw)
      send_hub(st.hub, SyncTaskSeqs(st.conn_id, pairs))
      send_rpc_response(conn, id, json.object([]))
      st
    }
    id, "task.post" -> {
      let task_id =
        json.parse(raw, decode.at(["params", "task"], decode.string))
        |> result.unwrap("")
        |> string.trim
      let post_key =
        json.parse(raw, decode.at(["params", "key"], decode.string))
        |> result.unwrap("")
        |> string.trim
      case string.starts_with(task_id, "open-loop-") {
        False -> {
          send_rpc_error(conn, id, "unknown Open Loop task id")
          st
        }
        True -> {
          let text =
            json.parse(raw, decode.at(["params", "text"], decode.string))
            |> result.unwrap("")
            |> string.slice(0, 4000)
          let declared =
            json.parse(raw, decode.at(["params", "declared"], decode.string))
            |> option.from_result
          let WsState(self:, hub:, conn_id:, ..) = st
          let post = reference.new()
          let timer =
            process.send_after(self, sequence_timeout_ms(), PostTimedOut(post))
          let reply = fn(result) {
            process.send(self, PostRecorded(post, result))
          }
          safe_call(
            fn() {
              process.send(
                hub.subject,
                RecordPost(conn_id:, task_id:, post_key:, reply:),
              )
            },
            fn(_) { reply(Error("connector hub unavailable")) },
          )
          let pending = PendingPost(id, task_id, text, declared, timer)
          WsState(
            ..st,
            pending_posts: dict.insert(st.pending_posts, post, pending),
          )
        }
      }
    }
    id, "stats.index" | id, "task.index" -> {
      send_rpc_response(conn, id, json.object([]))
      st
    }
    id, other -> {
      send_rpc_error(conn, id, other <> " is not handled by Open Loop")
      st
    }
  }
}

fn send_hub(hub: ConnectorHub, message: Message) -> Nil {
  safe_call(fn() { process.send(hub.subject, message) }, fn(_) { Nil })
}

// The socket owner decides which response wins. The hub can exit before or
// after sending a completion without disabling the socket's timer.
fn finish_ws_post(
  st: WsState,
  conn: mist.WebsocketConnection,
  post: Reference,
  outcome: Result(Int, String),
) -> WsState {
  case dict.get(st.pending_posts, post) {
    Error(_) -> st
    Ok(PendingPost(id, task, text, declared, timer)) -> {
      let _ = process.cancel_timer(timer)
      complete_post(st, conn, id, task, text, declared, outcome)
      WsState(..st, pending_posts: dict.delete(st.pending_posts, post))
    }
  }
}

fn complete_post(
  st: WsState,
  conn: mist.WebsocketConnection,
  id: String,
  task: String,
  text: String,
  declared: Option(String),
  outcome: Result(Int, String),
) -> Nil {
  case outcome {
    Error(error) -> send_rpc_error(conn, id, error)
    Ok(seq) -> {
      events.publish(
        st.events,
        Event(
          kind: "monoid.post",
          workspace_id: st.workspace_id,
          loop_id: string.drop_start(task, 10),
          payload: json.object([
            #("task", json.string(task)),
            #("seq", json.int(seq)),
            #("text", json.string(text)),
            #("declared", json.nullable(declared, json.string)),
          ]),
          at_ms: now_ms(),
        ),
      )
      send_rpc_response(conn, id, json.object([#("seq", json.int(seq))]))
    }
  }
}

fn send_rpc_response(
  conn: mist.WebsocketConnection,
  id: String,
  result_json: Json,
) -> Nil {
  let frame =
    json.to_string(
      json.object([
        #("id", json.string(id)),
        #("type", json.string("response")),
        #("result", result_json),
      ]),
    )
  let _ = mist.send_text_frame(conn, frame)
  Nil
}

fn send_rpc_error(
  conn: mist.WebsocketConnection,
  id: String,
  message: String,
) -> Nil {
  let frame =
    json.to_string(
      json.object([
        #("id", json.string(id)),
        #("type", json.string("error")),
        #("error", json.string(message)),
      ]),
    )
  let _ = mist.send_text_frame(conn, frame)
  Nil
}

fn parse_stillfail_workspace_meta(
  raw: String,
) -> #(Option(String), Option(String), Option(String), Option(String)) {
  let trim_opt = fn(res: Result(String, json.DecodeError)) {
    case res {
      Ok(s) ->
        case string.trim(s) {
          "" -> None
          v -> Some(v)
        }
      Error(_) -> None
    }
  }
  let sf_ws_id =
    json.parse(
      raw,
      decode.at(["capabilities", "stillfail_workspace", "id"], decode.string),
    )
    |> trim_opt
  let ws_name =
    json.parse(
      raw,
      decode.at(["capabilities", "stillfail_workspace", "name"], decode.string),
    )
    |> trim_opt
  let direct_station_id =
    json.parse(
      raw,
      decode.at(
        ["capabilities", "stillfail_workspace", "station_id"],
        decode.string,
      ),
    )
    |> trim_opt
  let self_station_name =
    json.parse(
      raw,
      decode.at(
        ["capabilities", "stillfail_workspace", "station"],
        decode.string,
      ),
    )
    |> trim_opt
  let station_entry_dec = {
    use id <- decode.field("id", decode.string)
    use name <- decode.optional_field("name", "", decode.string)
    decode.success(#(string.trim(id), string.trim(name)))
  }
  let stations =
    json.parse(
      raw,
      decode.at(
        ["capabilities", "stillfail_workspace", "stations"],
        decode.list(station_entry_dec),
      ),
    )
    |> result.unwrap([])
    |> list.filter(fn(pair) { pair.0 != "" })
  let resolved_station_id = case direct_station_id {
    Some(id) -> Some(id)
    None ->
      case self_station_name {
        Some(target_name) -> {
          let matches =
            stations
            |> list.filter(fn(pair) { pair.1 == target_name })
          case list.last(matches) {
            Ok(#(id, _)) -> Some(id)
            Error(_) ->
              case stations {
                [#(only_id, _)] -> Some(only_id)
                _ -> None
              }
          }
        }
        None ->
          case stations {
            [#(only_id, _)] -> Some(only_id)
            _ -> None
          }
      }
  }
  let sf_origin =
    json.parse(
      raw,
      decode.at(
        ["capabilities", "stillfail_workspace", "origin"],
        decode.string,
      ),
    )
    |> trim_opt
    |> sanitize_origin
  #(sf_ws_id, ws_name, resolved_station_id, sf_origin)
}

fn sanitize_origin(raw: Option(String)) -> Option(String) {
  case model.sanitize_http_url(raw) {
    None -> None
    Some(url) ->
      case
        string.starts_with(string.lowercase(url), "https://")
        && !string.contains(url, "?")
        && !string.contains(url, "#")
      {
        False -> None
        True -> Some(strip_trailing_slashes(url))
      }
  }
}

fn strip_trailing_slashes(s: String) -> String {
  case string.ends_with(s, "/") {
    True -> strip_trailing_slashes(string.drop_end(s, 1))
    False -> s
  }
}

fn build_invite_params(
  title: String,
  config: model.MonoidChatConfig,
  task_id: String,
  public_url: Option(String),
) -> Json {
  let start_fields =
    [
      #("requester", json.string("open-loop")),
      #("title", json.string(string.slice(title, 0, 120))),
    ]
    |> append_opt_str("runtime", config.runtime)
    |> append_opt_str("model", config.model)
  let invite_fields = [
    #("task", json.string(task_id)),
    #("start", json.object(start_fields)),
  ]
  let invite_fields_with_links = case public_url {
    Some(url) ->
      case string.starts_with(string.lowercase(url), "https://") {
        True ->
          list.append(invite_fields, [
            #("links", json.object([#("web", json.string(url))])),
          ])
        False -> invite_fields
      }
    None -> invite_fields
  }
  json.object(invite_fields_with_links)
}

/// Construct the clickable Monoid/still.fail chat URL (`<origin>/o/<ws>/<station>/<encoded_session>`).
pub fn build_monoid_chat_url(
  origin: String,
  sf_workspace: Option(String),
  sf_station_id: Option(String),
  session_key: Option(String),
) -> Option(String) {
  case sanitize_origin(Some(origin)), sf_workspace, sf_station_id, session_key {
    Some(clean_origin), Some(ws), Some(st_id), Some(sess) -> {
      let w = string.trim(ws)
      let st = string.trim(st_id)
      let sk = string.trim(sess)
      case w != "" && st != "" && sk != "" {
        True ->
          model.sanitize_http_url(Some(
            clean_origin
            <> "/o/"
            <> uri.percent_encode(w)
            <> "/"
            <> uri.percent_encode(st)
            <> "/"
            <> uri.percent_encode(sk),
          ))
        False -> None
      }
    }
    _, _, _, _ -> None
  }
}

fn extract_invite_chat_url(
  raw: String,
  st_info: StationInfo,
  default_origin: String,
) -> Option(String) {
  let direct_url =
    json.parse(raw, decode.at(["result", "url"], decode.string))
    |> option.from_result
    |> model.sanitize_http_url
  let direct_chat_url =
    json.parse(raw, decode.at(["result", "chat_url"], decode.string))
    |> option.from_result
    |> model.sanitize_http_url
  case option.or(direct_url, direct_chat_url) {
    Some(u) -> Some(u)
    None -> {
      let session_key =
        json.parse(raw, decode.at(["result", "session"], decode.string))
        |> option.from_result
      let origin = option.unwrap(st_info.stillfail_origin, default_origin)
      build_monoid_chat_url(
        origin,
        st_info.workspace,
        st_info.stillfail_station_id,
        session_key,
      )
    }
  }
}

fn parse_task_models(raw: String) -> List(String) {
  let dec =
    decode.at(
      ["capabilities", "task_models"],
      decode.dict(decode.string, decode.list(decode.string)),
    )
  case json.parse(raw, dec) {
    Error(_) -> []
    Ok(by_runtime) ->
      dict.fold(by_runtime, [], fn(acc, runtime, models) {
        case models {
          [] -> [runtime, ..acc]
          ms ->
            list.fold(ms, acc, fn(inner, m) { [runtime <> "/" <> m, ..inner] })
        }
      })
      |> list.sort(string.compare)
  }
}

fn parse_hello_tasks(raw: String) -> List(#(String, Int)) {
  let item_dec = {
    use task <- decode.field("task", decode.string)
    use fetched <- decode.optional_field("fetched", 0, decode.int)
    use given <- decode.optional_field("given", 0, decode.int)
    use answered <- decode.optional_field("answered", 0, decode.int)
    decode.success(#(task, int.max(fetched, int.max(given, answered))))
  }
  json.parse(raw, decode.at(["params", "tasks"], decode.list(item_dec)))
  |> result.unwrap([])
}

fn next_task_seq(hub: ConnectorHub, task_id: String) -> Result(Int, String) {
  let reply = process.new_subject()
  process.send(hub.subject, NextTaskSeq(task_id, reply))
  case process.receive(reply, sequence_timeout_ms()) {
    Ok(seq) -> seq
    Error(_) -> Error("connector hub timed out allocating task sequence")
  }
}

fn call_station_rpc(
  hub: ConnectorHub,
  workspace_id: String,
  preferred_station: Option(String),
  exact_station: Bool,
  task_id: Option(String),
  method: String,
  params: Json,
) -> Result(#(StationInfo, String), String) {
  let rpc_id = "rpc_" <> random_hex(16)
  case hub.broker.mode {
    "redis" ->
      call_cluster_rpc(
        hub,
        rpc_id,
        workspace_id,
        preferred_station,
        exact_station,
        task_id,
        method,
        params,
      )
    _ -> {
      let reply = process.new_subject()
      process.send(
        hub.subject,
        CallStation(
          rpc_id:,
          workspace_id:,
          preferred_station:,
          exact_station:,
          task_id:,
          method:,
          params:,
          reply:,
        ),
      )
      await_rpc(hub, rpc_id, method, reply, rpc_timeout_ms)
    }
  }
}

fn await_rpc(
  hub: ConnectorHub,
  rpc_id: String,
  method: String,
  reply: Subject(Result(#(StationInfo, String), String)),
  timeout: Int,
) -> Result(#(StationInfo, String), String) {
  case process.receive(reply, int.max(timeout, 0)) {
    Ok(res) -> res
    Error(_) -> {
      process.send(hub.subject, CancelRpc(rpc_id))
      Error("Monoid station RPC " <> method <> " timed out")
    }
  }
}

/// Build a MonoidClient backed by workspace-isolated outbound station WebSockets.
pub fn monoid_client(
  hub: ConnectorHub,
  public_url: Option(String),
) -> MonoidClient {
  monoid_client_with_app_url(hub, public_url, None)
}

/// Build a MonoidClient with an optional Monoid/still.fail web origin override
/// (defaults to `https://app.still.fail`).
pub fn monoid_client_with_app_url(
  hub: ConnectorHub,
  public_url: Option(String),
  monoid_app_url: Option(String),
) -> MonoidClient {
  let default_origin =
    sanitize_origin(monoid_app_url)
    |> option.unwrap(default_monoid_app_url)
  MonoidClient(
    name: "monoid_connector",
    ensure_chat: fn(loop: Loop, initial_prompt: String) {
      let task_id = monoid.chat_key(loop.id)
      let invite_params =
        build_invite_params(
          monoid.chat_title(loop.name),
          loop.monoid,
          task_id,
          public_url,
        )
      use #(st_info, invite_raw) <- result.try(call_station_rpc(
        hub,
        loop.workspace_id,
        loop.monoid.station,
        False,
        Some(task_id),
        "task.invite",
        invite_params,
      ))
      let chat_url =
        extract_invite_chat_url(invite_raw, st_info, default_origin)
      use seq <- result.try(next_task_seq(hub, task_id))
      let full_prompt = enrich_prompt(initial_prompt, public_url)
      let put_params = build_task_put_params(task_id, seq, full_prompt)
      use #(_st, put_raw) <- result.try(call_station_rpc(
        hub,
        loop.workspace_id,
        Some(station_target(hub, st_info)),
        hub.broker.mode == "redis",
        Some(task_id),
        "task.put",
        put_params,
      ))
      use _ <- result.try(check_put_accepted(task_id, put_raw))
      Ok(#(
        "monoid://connector/"
          <> loop.workspace_id
          <> "/"
          <> st_info.name
          <> "/"
          <> task_id,
        chat_url,
      ))
    },
    create_chat: fn(workspace_id, key, title, prompt) {
      let task_id = monoid.chat_key(key)
      let cfg = model.MonoidChatConfig(None, None, None, None)
      let invite = build_invite_params(title, cfg, task_id, public_url)
      use #(station, raw) <- result.try(call_station_rpc(
        hub,
        workspace_id,
        None,
        False,
        None,
        "task.invite",
        invite,
      ))
      let chat_url = extract_invite_chat_url(raw, station, default_origin)
      // A recommendation has one initial turn and needs no durable sequence.
      let put =
        build_task_put_params(task_id, 1, enrich_prompt(prompt, public_url))
      let sent =
        call_station_rpc(
          hub,
          workspace_id,
          Some(station_target(hub, station)),
          True,
          None,
          "task.put",
          put,
        )
        |> result.try(fn(response) { check_put_accepted(task_id, response.1) })
      case sent {
        Ok(Nil) ->
          Ok(#(
            "monoid://connector/"
              <> workspace_id
              <> "/"
              <> station.name
              <> "/"
              <> task_id,
            chat_url,
          ))
        Error(e) -> {
          let _ =
            process.spawn_unlinked(fn() {
              let _ =
                call_station_rpc(
                  hub,
                  workspace_id,
                  Some(station_target(hub, station)),
                  True,
                  None,
                  "task.leave",
                  json.object([#("task", json.string(task_id))]),
                )
              Nil
            })
          Error(e)
        }
      }
    },
    resolve_chat_url: fn(loop: Loop) {
      case loop.monoid_chat {
        None -> Ok(None)
        Some(chat_ref) ->
          case model.sanitize_http_url(Some(chat_ref)) {
            Some(u) -> Ok(Some(u))
            None ->
              case parse_connector_ref(chat_ref) {
                Error(_) -> Ok(None)
                Ok(#(ws_id, station_name, task_id)) ->
                  case ws_id == loop.workspace_id {
                    False -> Ok(None)
                    True -> {
                      let invite_params =
                        build_invite_params(
                          monoid.chat_title(loop.name),
                          loop.monoid,
                          task_id,
                          public_url,
                        )
                      use #(st_info, invite_raw) <- result.try(call_station_rpc(
                        hub,
                        ws_id,
                        Some(station_name),
                        True,
                        None,
                        "task.invite",
                        invite_params,
                      ))
                      case
                        string.lowercase(st_info.name)
                        == string.lowercase(string.trim(station_name))
                      {
                        True ->
                          Ok(extract_invite_chat_url(
                            invite_raw,
                            st_info,
                            default_origin,
                          ))
                        False -> Ok(None)
                      }
                    }
                  }
              }
          }
      }
    },
    send_turn: fn(chat_ref: String, prompt: String) {
      use #(ws_id, station_name, task_id) <- result.try(parse_connector_ref(
        chat_ref,
      ))
      use seq <- result.try(next_task_seq(hub, task_id))
      let full_prompt = enrich_prompt(prompt, public_url)
      let put_params = build_task_put_params(task_id, seq, full_prompt)
      use #(_station, raw) <- result.try(call_station_rpc(
        hub,
        ws_id,
        Some(station_name),
        False,
        Some(task_id),
        "task.put",
        put_params,
      ))
      check_put_accepted(task_id, raw)
    },
    archive_chat: fn(chat_ref: String) {
      use #(ws_id, station_name, task_id) <- result.try(parse_connector_ref(
        chat_ref,
      ))
      use _ <- result.try(call_station_rpc(
        hub,
        ws_id,
        Some(station_name),
        False,
        Some(task_id),
        "task.leave",
        json.object([#("task", json.string(task_id))]),
      ))
      Ok(Nil)
    },
  )
}

fn check_put_accepted(task_id: String, raw: String) -> Result(Nil, String) {
  let is_gone =
    json.parse(raw, decode.at(["result", "gone"], decode.bool))
    |> result.unwrap(False)
  let is_unknown =
    json.parse(raw, decode.at(["result", "unknown"], decode.bool))
    |> result.unwrap(False)
  case is_gone || is_unknown {
    True ->
      Error("Monoid task " <> task_id <> " is no longer active on station")
    False -> Ok(Nil)
  }
}

fn build_task_put_params(task_id: String, seq: Int, text: String) -> Json {
  json.object([
    #("task", json.string(task_id)),
    #("through", json.int(seq)),
    #(
      "messages",
      json.array(
        [
          json.object([
            #("seq", json.int(seq)),
            #(
              "author",
              json.object([
                #("kind", json.string("agent")),
                #("id", json.string("open-loop")),
                #("name", json.string("Open Loop")),
              ]),
            ),
            #("text", json.string(text)),
          ]),
        ],
        fn(x) { x },
      ),
    ),
  ])
}

fn enrich_prompt(prompt: String, public_url: Option(String)) -> String {
  case public_url {
    None -> prompt
    Some(url) -> {
      let clean = case string.ends_with(url, "/") {
        True -> string.drop_end(url, 1)
        False -> url
      }
      prompt
      <> "\n\nOpen Loop MCP endpoint: "
      <> clean
      <> "/mcp\nOpen Loop control plane: "
      <> clean
    }
  }
}

/// Strictly parse canonical `monoid://connector/<workspace_id>/<station>/<task_id>`.
pub fn parse_connector_ref(
  chat_ref: String,
) -> Result(#(String, String, String), String) {
  case string.starts_with(chat_ref, "monoid://connector/") {
    False -> Error("invalid connector chat reference: " <> chat_ref)
    True -> {
      let rest = string.drop_start(chat_ref, 19)
      case string.split_once(rest, "/") {
        Ok(#(ws_id, after_ws)) if ws_id != "" ->
          case string.split_once(after_ws, "/") {
            Ok(#(station, task_id)) if station != "" && task_id != "" ->
              Ok(#(ws_id, station, task_id))
            _ -> Error("invalid connector chat reference: " <> chat_ref)
          }
        _ -> Error("invalid connector chat reference: " <> chat_ref)
      }
    }
  }
}

fn append_opt_str(
  fields: List(#(String, Json)),
  key: String,
  val: Option(String),
) -> List(#(String, Json)) {
  case val {
    Some(s) ->
      case string.trim(s) {
        "" -> fields
        trimmed -> list.append(fields, [#(key, json.string(trimmed))])
      }
    None -> fields
  }
}

fn handle_hub(state: State, msg: Message) -> actor.Next(State, Message) {
  case msg {
    Register(info, token_id, pid, send, close, done) -> {
      let entry =
        StationEntry(
          info:,
          token_id:,
          pid:,
          monitor: process.monitor(pid),
          send:,
          close:,
        )
      advertise(state.broker, info)
      process.send(done, Nil)
      actor.continue(
        State(
          ..state,
          stations: dict.insert(state.stations, info.conn_id, entry),
        ),
      )
    }
    Unregister(conn_id) -> actor.continue(remove_station(state, conn_id))
    DisconnectToken(target_token_id) -> {
      let matching =
        dict.values(state.stations)
        |> list.filter(fn(e) { e.token_id == Some(target_token_id) })
      list.each(matching, fn(e) { e.close() })
      let next_state =
        list.fold(matching, state, fn(acc, e) {
          remove_station(acc, e.info.conn_id)
        })
      actor.continue(next_state)
    }
    DisconnectWorkspace(target_ws_id) -> {
      let matching =
        dict.values(state.stations)
        |> list.filter(fn(e) { e.info.workspace_id == target_ws_id })
      list.each(matching, fn(e) { e.close() })
      let next_state =
        list.fold(matching, state, fn(acc, e) {
          remove_station(acc, e.info.conn_id)
        })
      actor.continue(next_state)
    }
    Gone(process.ProcessDown(pid:, ..)) ->
      case state.seq_active {
        Some(ActiveSeq(active, monitor, job)) if pid == active -> {
          process.demonitor_process(monitor)
          actor.continue(finish_sequence(
            state,
            job,
            Error("connector sequence storage task exited"),
          ))
        }
        _ -> {
          let matching =
            dict.values(state.stations)
            |> list.filter(fn(e) { e.pid == pid })
            |> list.map(fn(e) { e.info.conn_id })
          actor.continue(list.fold(matching, state, remove_station))
        }
      }
    Gone(process.PortDown(..)) -> actor.continue(state)
    Touch(conn_id, at_ms) ->
      case dict.get(state.stations, conn_id) {
        Error(_) -> actor.continue(state)
        Ok(entry) -> {
          let updated =
            StationEntry(
              ..entry,
              info: StationInfo(..entry.info, last_seen_ms: at_ms),
            )
          advertise(state.broker, updated.info)
          actor.continue(
            State(
              ..state,
              stations: dict.insert(state.stations, conn_id, updated),
            ),
          )
        }
      }
    UpdateMetadata(
      conn_id,
      sf_workspace,
      ws_name,
      sf_station_id,
      sf_origin,
      models,
      os,
      arch,
      hostname,
      at_ms,
    ) ->
      case dict.get(state.stations, conn_id) {
        Error(_) -> actor.continue(state)
        Ok(entry) -> {
          let next_name = case entry.info.name == "monoid-station", hostname {
            True, Some(h) if h != "" -> h
            _, _ -> entry.info.name
          }
          let next_info =
            StationInfo(
              ..entry.info,
              name: next_name,
              workspace: option.or(sf_workspace, entry.info.workspace),
              workspace_name: option.or(ws_name, entry.info.workspace_name),
              stillfail_station_id: option.or(
                sf_station_id,
                entry.info.stillfail_station_id,
              ),
              stillfail_origin: option.or(
                sf_origin,
                entry.info.stillfail_origin,
              ),
              models:,
              os: option.unwrap(os, entry.info.os),
              arch: option.unwrap(arch, entry.info.arch),
              last_seen_ms: at_ms,
            )
          let updated = StationEntry(..entry, info: next_info)
          advertise(state.broker, updated.info)
          actor.continue(
            State(
              ..state,
              stations: dict.insert(state.stations, conn_id, updated),
            ),
          )
        }
      }
    SyncTaskSeqs(conn_id, pairs) ->
      case dict.get(state.stations, conn_id) {
        Error(_) -> actor.continue(state)
        Ok(entry) -> {
          let ws_id = entry.info.workspace_id
          let filtered =
            list.filter(pairs, fn(p) {
              string.starts_with(p.0, "open-loop-")
              && case dict.get(state.task_workspaces, p.0) {
                Ok(owner_ws) -> owner_ws == ws_id
                Error(_) -> True
              }
            })
          let next_routes =
            list.fold(filtered, state.task_routes, fn(acc, pair) {
              dict.insert(acc, pair.0, conn_id)
            })
          let next_ws =
            list.fold(filtered, state.task_workspaces, fn(acc, pair) {
              dict.insert(acc, pair.0, ws_id)
            })
          let updated =
            State(..state, task_routes: next_routes, task_workspaces: next_ws)
          case filtered {
            [] -> actor.continue(updated)
            _ ->
              actor.continue(enqueue_sequence(
                updated,
                PersistObserved(filtered),
              ))
          }
        }
      }
    NextTaskSeq(task_id, reply) ->
      actor.continue(enqueue_sequence(state, Allocate(task_id, reply)))
    RecordPost(conn_id, task_id, post_key, reply) ->
      actor.continue(enqueue_sequence(
        state,
        Post(conn_id, task_id, post_key, reply),
      ))
    SeqCompleted(pid, job, outcome) ->
      case state.seq_active {
        Some(ActiveSeq(active, monitor, _)) if pid == active -> {
          process.demonitor_process(monitor)
          actor.continue(finish_sequence(state, job, outcome))
        }
        None ->
          // Validation and deduplicated posts complete through the same
          // message path without spawning a storage task.
          case pid == process.self() {
            True -> actor.continue(finish_sequence(state, job, outcome))
            False -> actor.continue(state)
          }
        _ -> actor.continue(state)
      }
    ListStations(ws_filter, reply) -> {
      let items =
        dict.values(state.stations)
        |> list.filter(fn(e) {
          case ws_filter {
            None -> True
            Some(ws_id) -> e.info.workspace_id == ws_id
          }
        })
        |> list.map(fn(e) { e.info })
        |> list.sort(fn(a, b) { string.compare(a.name, b.name) })
      process.send(reply, items)
      actor.continue(state)
    }
    CallStation(
      rpc_id,
      workspace_id,
      preferred_station,
      exact_station,
      task_id,
      method,
      params,
      reply,
    ) ->
      case
        pick_station(
          state,
          workspace_id,
          preferred_station,
          exact_station,
          task_id,
        )
      {
        None -> {
          process.send(
            reply,
            Error(offline(workspace_id, preferred_station, exact_station)),
          )
          actor.continue(state)
        }
        Some(entry) ->
          actor.continue(send_station_rpc(
            state,
            entry,
            rpc_id,
            task_id,
            method,
            params,
            reply,
          ))
      }
    PickStation(workspace_id, preferred_station, exact_station, task_id, reply) -> {
      let station =
        pick_station(
          state,
          workspace_id,
          preferred_station,
          exact_station,
          task_id,
        )
      process.send(reply, option.map(station, fn(entry) { entry.info }))
      actor.continue(state)
    }
    CallConnected(request, reply) ->
      case dict.get(state.stations, request.conn_id) {
        Ok(entry) if entry.info.workspace_id == request.workspace_id ->
          actor.continue(send_station_rpc(
            state,
            entry,
            request.rpc_id,
            request.task_id,
            request.method,
            request.params,
            reply,
          ))
        _ -> {
          process.send(reply, Error("Target Monoid station disconnected"))
          actor.continue(state)
        }
      }
    WaitRemote(rpc_id, reply, registered) -> {
      process.send(registered, Nil)
      actor.continue(
        State(
          ..state,
          remote_pending: dict.insert(state.remote_pending, rpc_id, reply),
        ),
      )
    }
    ResolveRemote(rpc_id, outcome) ->
      case dict.get(state.remote_pending, rpc_id) {
        Ok(reply) -> {
          process.send(reply, outcome)
          actor.continue(
            State(
              ..state,
              remote_pending: dict.delete(state.remote_pending, rpc_id),
            ),
          )
        }
        Error(_) -> actor.continue(state)
      }
    ResolveRpc(conn_id, rpc_id, outcome) ->
      case dict.get(state.pending, rpc_id) {
        Ok(pending_item) if pending_item.conn_id == conn_id -> {
          let latest_info = case dict.get(state.stations, conn_id) {
            Ok(entry) -> entry.info
            Error(_) -> pending_item.station_info
          }
          let res = case outcome {
            Ok(raw) -> Ok(#(latest_info, raw))
            Error(err) -> Error(err)
          }
          process.send(pending_item.reply, res)
          actor.continue(
            State(..state, pending: dict.delete(state.pending, rpc_id)),
          )
        }
        _ -> actor.continue(state)
      }
    CancelRpc(rpc_id) ->
      actor.continue(
        State(
          ..state,
          pending: dict.delete(state.pending, rpc_id),
          remote_pending: dict.delete(state.remote_pending, rpc_id),
        ),
      )
  }
}

fn remove_station(state: State, conn_id: String) -> State {
  let next_stations = case dict.get(state.stations, conn_id) {
    Ok(entry) -> {
      process.demonitor_process(entry.monitor)
      case state.broker.mode {
        "redis" -> broker.kv_del_async(state.broker, station_key(entry.info))
        _ -> Nil
      }
      dict.delete(state.stations, conn_id)
    }
    Error(_) -> state.stations
  }
  let next_pending =
    dict.fold(state.pending, dict.new(), fn(acc, rpc_id, item) {
      case item.conn_id == conn_id {
        True -> {
          process.send(item.reply, Error("Monoid station disconnected"))
          acc
        }
        False -> dict.insert(acc, rpc_id, item)
      }
    })
  State(..state, stations: next_stations, pending: next_pending)
}

fn pick_station(
  state: State,
  workspace_id: String,
  preferred_station: Option(String),
  exact_station: Bool,
  task_id: Option(String),
) -> Option(StationEntry) {
  let entries =
    dict.values(state.stations)
    |> list.filter(fn(e) { e.info.workspace_id == workspace_id })
  let by_name = case preferred_station {
    Some(want) -> {
      entries
      |> list.filter(fn(e) { station_matches(e.info, want) })
      |> list.sort(fn(a, b) {
        int.compare(b.info.last_seen_ms, a.info.last_seen_ms)
      })
      |> list.first
      |> option.from_result
    }
    None -> None
  }
  case exact_station {
    True -> by_name
    False -> {
      let by_route = case task_id {
        Some(tid) ->
          dict.get(state.task_routes, tid)
          |> result.try(fn(cid) {
            case dict.get(state.stations, cid) {
              Ok(e) if e.info.workspace_id == workspace_id -> Ok(e)
              _ -> Error(Nil)
            }
          })
          |> option.from_result
        None -> None
      }
      let fallback =
        entries
        |> list.sort(fn(a, b) {
          int.compare(b.info.last_seen_ms, a.info.last_seen_ms)
        })
        |> list.first
        |> option.from_result
      option.or(by_name, option.or(by_route, fallback))
    }
  }
}

fn send_station_rpc(
  state: State,
  entry: StationEntry,
  rpc_id: String,
  task_id: Option(String),
  method: String,
  params: Json,
  reply: Subject(Result(#(StationInfo, String), String)),
) -> State {
  entry.send(
    json.to_string(
      json.object([
        #("id", json.string(rpc_id)),
        #("type", json.string("request")),
        #("method", json.string(method)),
        #("params", params),
      ]),
    ),
  )
  let #(task_routes, task_workspaces) = case task_id {
    Some(id) -> #(
      dict.insert(state.task_routes, id, entry.info.conn_id),
      dict.insert(state.task_workspaces, id, entry.info.workspace_id),
    )
    None -> #(state.task_routes, state.task_workspaces)
  }
  let pending = PendingRpc(entry.info.conn_id, entry.info, reply)
  State(
    ..state,
    pending: dict.insert(state.pending, rpc_id, pending),
    task_routes:,
    task_workspaces:,
  )
}

fn offline(
  workspace_id: String,
  preferred_station: Option(String),
  exact: Bool,
) -> String {
  case exact, preferred_station {
    True, Some(name) ->
      "target Monoid station "
      <> name
      <> " is offline in workspace "
      <> workspace_id
    _, _ -> "no Monoid station connected for workspace " <> workspace_id
  }
}

fn station_target(hub: ConnectorHub, station: StationInfo) -> String {
  case hub.broker.mode {
    "redis" -> station.conn_id
    _ -> station.name
  }
}

fn station_matches(info: StationInfo, want: String) -> Bool {
  info.conn_id == want
  || string.lowercase(info.name) == string.lowercase(string.trim(want))
}

fn station_prefix(workspace_id: Option(String)) -> String {
  "stations:"
  <> case workspace_id {
    Some(id) -> uri.percent_encode(id) <> ":"
    None -> ""
  }
}

fn station_key(info: StationInfo) -> String {
  station_prefix(Some(info.workspace_id)) <> info.conn_id
}

fn station_record(info: StationInfo) -> Json {
  json.object([
    #("conn_id", json.string(info.conn_id)),
    #("origin", json.nullable(info.stillfail_origin, json.string)),
    #("station", station_info_to_json(info)),
  ])
}

fn station_decoder() -> decode.Decoder(StationInfo) {
  use conn_id <- decode.field("conn_id", decode.string)
  use origin <- decode.field("origin", decode.optional(decode.string))
  use station <- decode.field("station", {
    use workspace_id <- decode.field("workspace_id", decode.string)
    use name <- decode.field("name", decode.string)
    use ws <- decode.field("workspace", decode.optional(decode.string))
    use workspace_name <- decode.field(
      "workspace_name",
      decode.optional(decode.string),
    )
    use station_id <- decode.field(
      "stillfail_station_id",
      decode.optional(decode.string),
    )
    use os <- decode.field("os", decode.string)
    use arch <- decode.field("arch", decode.string)
    use models <- decode.field("models", decode.list(decode.string))
    use connected_at_ms <- decode.field("connected_at_ms", decode.int)
    use last_seen_ms <- decode.field("last_seen_ms", decode.int)
    decode.success(StationInfo(
      conn_id:,
      workspace_id:,
      name:,
      workspace: ws,
      workspace_name:,
      stillfail_station_id: station_id,
      stillfail_origin: origin,
      os:,
      arch:,
      models:,
      connected_at_ms:,
      last_seen_ms:,
    ))
  })
  decode.success(station)
}

fn advertise(broker: broker.Broker, info: StationInfo) -> Nil {
  case broker.mode {
    "redis" ->
      broker.kv_set_async(
        broker,
        station_key(info),
        json.to_string(
          json.object([
            #("instance_id", json.string(broker.instance_id)),
            #("registration", station_record(info)),
          ]),
        ),
        stale_timeout_ms,
      )
    _ -> Nil
  }
}

fn remote_stations(
  hub: ConnectorHub,
  workspace_id: Option(String),
) -> List(RemoteStation) {
  let decoder = {
    use instance_id <- decode.field("instance_id", decode.string)
    use info <- decode.field("registration", station_decoder())
    decode.success(RemoteStation(instance_id:, info:))
  }
  broker.scan_values(hub.broker, station_prefix(workspace_id))
  |> result.unwrap([])
  |> list.filter_map(fn(raw) {
    use station <- result.try(
      json.parse(raw, decoder) |> result.replace_error(Nil),
    )
    case
      station.instance_id != hub.broker.instance_id
      && option.unwrap(
        option.map(workspace_id, fn(id) { id == station.info.workspace_id }),
        True,
      )
    {
      True -> Ok(station)
      False -> Error(Nil)
    }
  })
}

fn route_station(
  hub: ConnectorHub,
  workspace_id: String,
  preferred_station: Option(String),
  exact_station: Bool,
  task_id: Option(String),
) -> Option(RemoteStation) {
  let reply = process.new_subject()
  process.send(
    hub.subject,
    PickStation(workspace_id, preferred_station, exact_station, task_id, reply),
  )
  let local =
    process.receive(reply, station_lookup_timeout_ms) |> result.unwrap(None)
  let local =
    option.map(local, fn(info) { RemoteStation(hub.broker.instance_id, info) })
  let local_matches = case local, preferred_station {
    Some(_), None -> True
    Some(station), Some(want) -> station_matches(station.info, want)
    None, _ -> False
  }
  case local_matches {
    True -> local
    False -> {
      let others =
        remote_stations(hub, Some(workspace_id))
        |> list.sort(fn(a, b) {
          int.compare(b.info.last_seen_ms, a.info.last_seen_ms)
        })
      let preferred =
        option.then(preferred_station, fn(want) {
          list.find(others, fn(station) { station_matches(station.info, want) })
          |> option.from_result
        })
      case exact_station {
        True -> preferred
        False ->
          option.or(
            preferred,
            option.or(local, list.first(others) |> option.from_result),
          )
      }
    }
  }
}

fn call_cluster_rpc(
  hub: ConnectorHub,
  rpc_id: String,
  workspace_id: String,
  preferred_station: Option(String),
  exact_station: Bool,
  task_id: Option(String),
  method: String,
  params: Json,
) -> Result(#(StationInfo, String), String) {
  let deadline = broker.monotonic_ms() + rpc_timeout_ms
  use target <- result.try(
    route_station(hub, workspace_id, preferred_station, exact_station, task_id)
    |> option.to_result(offline(workspace_id, preferred_station, exact_station)),
  )
  let reply = process.new_subject()
  let request =
    StationRequest(
      rpc_id:,
      reply_instance: hub.broker.instance_id,
      workspace_id:,
      conn_id: target.info.conn_id,
      task_id:,
      method:,
      params:,
      timeout_ms: deadline - broker.monotonic_ms(),
    )
  let sent = case target.instance_id == hub.broker.instance_id {
    True -> {
      process.send(hub.subject, CallConnected(request, reply))
      Ok(Nil)
    }
    False -> publish_station_request(hub, target.instance_id, request, reply)
  }
  case sent {
    Ok(_) ->
      await_rpc(hub, rpc_id, method, reply, deadline - broker.monotonic_ms())
    Error(error) -> {
      process.send(hub.subject, CancelRpc(rpc_id))
      Error(error)
    }
  }
}

fn publish_station_request(
  hub: ConnectorHub,
  target: String,
  request: StationRequest,
  reply: Subject(Result(#(StationInfo, String), String)),
) -> Result(Nil, String) {
  let registered = process.new_subject()
  process.send(hub.subject, WaitRemote(request.rpc_id, reply, registered))
  use _ <- result.try(
    process.receive(registered, 1000)
    |> result.replace_error("Connector hub unavailable"),
  )
  let payload =
    json.object([
      #("rpc_id", json.string(request.rpc_id)),
      #("reply_instance_id", json.string(request.reply_instance)),
      #("workspace_id", json.string(request.workspace_id)),
      #("target_conn_id", json.string(request.conn_id)),
      #("task_id", json.nullable(request.task_id, json.string)),
      #("op", json.string(request.method)),
      #("args", request.params),
      #("timeout_ms", json.int(request.timeout_ms)),
    ])
  use delivered <- result.try(broker.publish(
    hub.broker,
    "conn_rpc:" <> target,
    json.to_string(payload),
  ))
  case delivered {
    0 -> Error("Target Monoid station replica unavailable")
    _ -> Ok(Nil)
  }
}

fn station_request_decoder() -> decode.Decoder(StationRequest) {
  use rpc_id <- decode.field("rpc_id", decode.string)
  use reply_instance <- decode.field("reply_instance_id", decode.string)
  use workspace_id <- decode.field("workspace_id", decode.string)
  use conn_id <- decode.field("target_conn_id", decode.string)
  use task_id <- decode.field("task_id", decode.optional(decode.string))
  use method <- decode.field("op", decode.string)
  use args <- decode.field("args", decode.dynamic)
  use timeout_ms <- decode.field("timeout_ms", decode.int)
  decode.success(StationRequest(
    rpc_id:,
    reply_instance:,
    workspace_id:,
    conn_id:,
    task_id:,
    method:,
    params: broker.json_value(args),
    timeout_ms:,
  ))
}

fn run_remote_request(hub: ConnectorHub, raw: String) -> Nil {
  case json.parse(raw, station_request_decoder()) {
    Ok(request) if request.timeout_ms > 0 -> {
      let reply = process.new_subject()
      process.send(hub.subject, CallConnected(request, reply))
      let outcome =
        await_rpc(
          hub,
          request.rpc_id,
          request.method,
          reply,
          int.min(request.timeout_ms, rpc_timeout_ms) - 2000,
        )
      let fields = case outcome {
        Ok(#(station, value)) -> [
          #("station", station_record(station)),
          #("response", json.string(value)),
        ]
        Error(error) -> [#("error", json.string(error))]
      }
      broker.publish_async(
        hub.broker,
        "rpc_reply:" <> request.reply_instance,
        json.to_string(
          json.object([#("rpc_id", json.string(request.rpc_id)), ..fields]),
        ),
      )
    }
    _ -> Nil
  }
}

fn receive_remote_reply(hub: ConnectorHub, raw: String) -> Nil {
  let decoder = {
    use rpc_id <- decode.field("rpc_id", decode.string)
    use error <- decode.optional_field(
      "error",
      None,
      decode.optional(decode.string),
    )
    case error {
      Some(error) -> decode.success(#(rpc_id, Error(error)))
      None -> {
        use station <- decode.field("station", station_decoder())
        use response <- decode.field("response", decode.string)
        decode.success(#(rpc_id, Ok(#(station, response))))
      }
    }
  }
  case json.parse(raw, decoder) {
    Ok(#(rpc_id, outcome)) ->
      process.send(hub.subject, ResolveRemote(rpc_id, outcome))
    Error(_) -> Nil
  }
}

fn subscribe_cluster(hub: ConnectorHub) -> Nil {
  case hub.broker.mode {
    "redis" -> {
      let id = hub.broker.instance_id
      let _ =
        broker.subscribe(hub.broker, "rpc_reply:" <> id, receive_remote_reply(
          hub,
          _,
        ))
      let _ =
        broker.subscribe(hub.broker, "conn_rpc:" <> id, fn(raw) {
          let _ = process.spawn_unlinked(fn() { run_remote_request(hub, raw) })
          Nil
        })
      let _ =
        broker.subscribe(hub.broker, "conn_kick", fn(raw) {
          let origin = json.parse(raw, decode.at(["origin"], decode.string))
          let token = json.parse(raw, decode.at(["token_id"], decode.string))
          let workspace_id =
            json.parse(raw, decode.at(["workspace_id"], decode.string))
          case origin, token, workspace_id {
            Ok(origin), Ok(token_id), _ if origin != id ->
              process.send(hub.subject, DisconnectToken(token_id))
            Ok(origin), _, Ok(workspace_id) if origin != id ->
              process.send(hub.subject, DisconnectWorkspace(workspace_id))
            _, _, _ -> Nil
          }
        })
      Nil
    }
    _ -> Nil
  }
}

// Keep the existing object key so volume deployments retain allocated numbers.
const seqs_key = "connector_seqs.json"

fn load_seqs(
  storage: Storage,
) -> Result(#(Dict(String, Int), Option(String)), String) {
  case storage.read_object(seqs_key) {
    Error(port.NotFound) -> Ok(#(dict.new(), None))
    Error(_) -> Error("could not load connector sequences")
    Ok(object) -> {
      use raw <- result.try(
        bit_array.to_string(object.bytes)
        |> result.replace_error("invalid connector sequences"),
      )
      use seqs <- result.map(
        json.parse(raw, decode.dict(decode.string, decode.int))
        |> result.replace_error("invalid connector sequences"),
      )
      #(seqs, Some(object.etag))
    }
  }
}

fn finish_sequence(state: State, job: SeqJob, outcome: SeqOutcome) -> State {
  let state = apply_sequence(state, job, outcome)
  let #(queue, next) = serial_io.complete(state.seq_io)
  launch_sequence(State(..state, seq_io: queue, seq_active: None), next)
}

fn enqueue_sequence(state: State, job: SeqJob) -> State {
  let #(queue, next) = serial_io.enqueue(state.seq_io, job)
  launch_sequence(State(..state, seq_io: queue), next)
}

fn launch_sequence(state: State, job: Option(SeqJob)) -> State {
  let old_seqs = state.task_seqs
  let state = case job {
    Some(PersistObserved(floors)) -> {
      let observed =
        list.fold(floors, old_seqs, fn(seqs, pair) {
          let #(task, floor) = pair
          dict.insert(
            seqs,
            task,
            int.max(floor, result.unwrap(dict.get(seqs, task), 0)),
          )
        })
      State(..state, task_seqs: observed)
    }
    _ -> state
  }
  let seqs = state.task_seqs
  case job {
    None -> state
    Some(job) -> {
      let plan = case job {
        PersistObserved(_) if seqs == old_seqs -> Error(Ok(#(old_seqs, 0)))
        PersistObserved(_) -> Ok(None)
        Allocate(task_id, _) -> Ok(Some(task_id))
        Post(conn_id, task_id, post_key, _) ->
          case
            post_workspace(state, conn_id, task_id),
            dict.get(state.post_keys, task_id)
          {
            Error(error), _ -> Error(Error(error))
            Ok(_), Ok(#(last_key, seq))
              if post_key != "" && post_key == last_key
            -> Error(Ok(#(state.task_seqs, seq)))
            Ok(_), _ -> Ok(Some(task_id))
          }
      }
      case plan {
        Error(outcome) -> {
          process.send(state.self, SeqCompleted(process.self(), job, outcome))
          state
        }
        Ok(task) -> {
          let State(storage:, self:, task_seqs:, ..) = state
          let #(pid, monitor) =
            actor_call.spawn_monitored(fn() {
              let outcome =
                safe_call(
                  fn() {
                    update_seqs(storage, task_seqs, fn(seqs) {
                      case task {
                        None -> #(seqs, 0)
                        Some(task_id) -> {
                          let seq =
                            result.unwrap(dict.get(seqs, task_id), 0) + 1
                          #(dict.insert(seqs, task_id, seq), seq)
                        }
                      }
                    })
                  },
                  fn(_) { Error("connector sequence storage unavailable") },
                )
              process.send(self, SeqCompleted(process.self(), job, outcome))
            })
          State(..state, seq_active: Some(ActiveSeq(pid, monitor, job)))
        }
      }
    }
  }
}

fn post_workspace(
  state: State,
  conn_id: String,
  task_id: String,
) -> Result(String, String) {
  use entry <- result.try(
    dict.get(state.stations, conn_id)
    |> result.replace_error("station is not registered"),
  )
  let ws_id = entry.info.workspace_id
  case
    dict.get(state.task_workspaces, task_id),
    dict.get(state.task_routes, task_id)
  {
    Ok(owner), _ if owner != ws_id -> Error("task belongs to another workspace")
    _, Ok(owner) if owner != conn_id ->
      case dict.has_key(state.stations, owner) {
        True -> Error("task is owned by another station")
        False -> Ok(ws_id)
      }
    _, _ -> Ok(ws_id)
  }
}

fn apply_sequence(
  state: State,
  job: SeqJob,
  outcome: Result(#(Dict(String, Int), Int), String),
) -> State {
  let state = case outcome {
    Ok(#(persisted, _)) -> State(..state, task_seqs: persisted)
    Error(_) -> state
  }
  case job, outcome {
    PersistObserved(_), Ok(_) -> state
    PersistObserved(_), Error(_) -> {
      logging.log(logging.Warning, "could not persist connector sequence sync")
      state
    }
    Allocate(_, reply), _ -> {
      process.send(reply, result.map(outcome, fn(pair) { pair.1 }))
      state
    }
    Post(_, _, _, reply), Error(error) -> {
      reply(Error(error))
      state
    }
    Post(conn_id, task_id, post_key, reply), Ok(#(_, seq)) ->
      case post_workspace(state, conn_id, task_id) {
        Error(error) -> {
          reply(Error(error))
          state
        }
        Ok(ws_id) -> {
          reply(Ok(seq))
          let keys = case post_key {
            "" -> state.post_keys
            key -> dict.insert(state.post_keys, task_id, #(key, seq))
          }
          State(
            ..state,
            post_keys: keys,
            task_workspaces: dict.insert(state.task_workspaces, task_id, ws_id),
            task_routes: dict.insert(state.task_routes, task_id, conn_id),
          )
        }
      }
  }
}

fn merge_seqs(
  observed: Dict(String, Int),
  stored: Dict(String, Int),
) -> Dict(String, Int) {
  dict.fold(observed, stored, fn(all, key, seq) {
    dict.insert(all, key, int.max(seq, result.unwrap(dict.get(all, key), 0)))
  })
}

@external(erlang, "open_loop_ffi", "safe_call")
fn safe_call(fun: fn() -> a, on_error: fn(String) -> a) -> a

fn update_seqs(
  storage: Option(Storage),
  observed: Dict(String, Int),
  update: fn(Dict(String, Int)) -> #(Dict(String, Int), a),
) -> Result(#(Dict(String, Int), a), String) {
  case storage {
    None -> Ok(update(observed))
    Some(storage) -> persist_seqs(storage, observed, update, 4)
  }
}

fn persist_seqs(
  storage: Storage,
  observed: Dict(String, Int),
  update: fn(Dict(String, Int)) -> #(Dict(String, Int), a),
  attempts: Int,
) -> Result(#(Dict(String, Int), a), String) {
  use #(stored, etag) <- result.try(load_seqs(storage))
  let merged = merge_seqs(observed, stored)
  let #(next, value) = update(merged)
  let write = case next == stored, etag {
    True, Some(etag) -> Ok(etag)
    _, etag -> {
      let payload =
        dict.to_list(next)
        |> list.map(fn(pair) { #(pair.0, json.int(pair.1)) })
        |> json.object
        |> json.to_string
      case etag {
        Some(etag) -> storage.put_if_match(seqs_key, etag, <<payload:utf8>>)
        None -> storage.put_if_none_match(seqs_key, <<payload:utf8>>)
      }
    }
  }
  case write {
    Ok(_) -> Ok(#(next, value))
    Error(port.PreconditionFailed) if attempts > 1 ->
      persist_seqs(storage, observed, update, attempts - 1)
    Error(_) -> Error("could not persist connector sequences")
  }
}

@external(erlang, "open_loop_ffi", "now_ms")
fn now_ms() -> Int

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String
