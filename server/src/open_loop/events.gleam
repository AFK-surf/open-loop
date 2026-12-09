//// Live SSE event hub backed by an OTP actor.
////
//// Design rule: Hub fan-out is strictly non-blocking (never calls other actors
//// inside `Publish`); workspace access filtering runs inside each subscriber's
//// own SSE connection process on `Deliver`.

import gleam/erlang/process.{type Pid, type Subject}
import gleam/http/request.{type Request}
import gleam/http/response.{type Response}
import gleam/int
import gleam/json.{type Json}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/otp/supervision
import mist

pub type Event {
  Event(
    kind: String,
    workspace_id: String,
    loop_id: String,
    payload: Json,
    at_ms: Int,
  )
}

pub type Delivery {
  Delivery(id: String, event: Event)
}

pub opaque type Hub {
  Hub(subject: Subject(Message))
}

pub opaque type Message {
  Publish(event: Event)
  Subscribe(pid: Pid, send: fn(Delivery) -> Nil, done: Subject(Nil))
  Gone(process.Down)
}

type Subscriber {
  Subscriber(pid: Pid, send: fn(Delivery) -> Nil, monitor: process.Monitor)
}

type State {
  State(epoch: String, seq: Int, subscribers: List(Subscriber))
}

pub fn from_name(name: process.Name(Message)) -> Hub {
  Hub(subject: process.named_subject(name))
}

fn start_with_name(
  name: Option(process.Name(Message)),
) -> Result(actor.Started(Hub), actor.StartError) {
  let epoch = random_hex(6)
  let builder =
    actor.new_with_initialiser(1000, fn(self) {
      let selector =
        process.new_selector()
        |> process.select(self)
        |> process.select_monitors(Gone)
      let handle = case name {
        Some(n) -> from_name(n)
        None -> Hub(self)
      }
      actor.initialised(State(epoch:, seq: 0, subscribers: []))
      |> actor.selecting(selector)
      |> actor.returning(handle)
      |> Ok
    })
    |> actor.on_message(handle)
  case name {
    Some(n) -> builder |> actor.named(n) |> actor.start
    None -> builder |> actor.start
  }
}

pub fn start() -> Result(actor.Started(Hub), actor.StartError) {
  start_with_name(None)
}

pub fn supervised(
  name: process.Name(Message),
) -> supervision.ChildSpecification(Hub) {
  supervision.worker(fn() { start_with_name(Some(name)) })
}

pub fn publish(hub: Hub, event: Event) -> Nil {
  process.send(hub.subject, Publish(event))
}

pub fn subscribe(hub: Hub, pid: Pid, send: fn(Delivery) -> Nil) -> Nil {
  let done = process.new_subject()
  process.send(hub.subject, Subscribe(pid:, send:, done:))
  let _ = process.receive(done, 5000)
  Nil
}

fn handle(state: State, msg: Message) -> actor.Next(State, Message) {
  case msg {
    Publish(event) -> {
      let seq = state.seq + 1
      let delivery =
        Delivery(id: state.epoch <> "-" <> int.to_string(seq), event:)
      list.each(state.subscribers, fn(s) { s.send(delivery) })
      actor.continue(State(..state, seq:))
    }
    Subscribe(pid, send, done) -> {
      let sub = Subscriber(pid:, send:, monitor: process.monitor(pid))
      process.send(done, Nil)
      actor.continue(State(..state, subscribers: [sub, ..state.subscribers]))
    }
    Gone(process.ProcessDown(pid:, ..)) -> {
      let #(gone, kept) =
        list.partition(state.subscribers, fn(s) { s.pid == pid })
      list.each(gone, fn(s) { process.demonitor_process(s.monitor) })
      actor.continue(State(..state, subscribers: kept))
    }
    Gone(process.PortDown(..)) -> actor.continue(state)
  }
}

pub fn frame(delivery: Delivery) -> String {
  let data =
    json.object([
      #("kind", json.string(delivery.event.kind)),
      #("workspace_id", json.string(delivery.event.workspace_id)),
      #("loop_id", json.string(delivery.event.loop_id)),
      #("at_ms", json.int(delivery.event.at_ms)),
      #("payload", delivery.event.payload),
    ])
  "id: "
  <> delivery.id
  <> "\nevent: "
  <> delivery.event.kind
  <> "\ndata: "
  <> json.to_string(data)
  <> "\n\n"
}

type SseMsg {
  Deliver(Delivery)
  Tick
}

type SseState {
  SseState(
    self: Subject(SseMsg),
    keepalive_ms: Int,
    allow_workspace: fn(String) -> Bool,
  )
}

pub fn stream(
  req: Request(mist.Connection),
  hub: Hub,
  keepalive_ms: Int,
  allow_workspace: fn(String) -> Bool,
) -> Response(mist.ResponseData) {
  let headers =
    response.new(200)
    |> response.set_header("content-type", "text/event-stream")
    |> response.set_header("cache-control", "no-cache, no-transform")
    |> response.set_header("x-accel-buffering", "no")
  mist.chunked(
    request: req,
    response: headers,
    init: fn(self) {
      subscribe(hub, process.self(), fn(d) { process.send(self, Deliver(d)) })
      process.send(self, Tick)
      SseState(self:, keepalive_ms:, allow_workspace:)
    },
    loop: fn(state: SseState, msg, conn) {
      let sent = case msg {
        Deliver(delivery) ->
          case state.allow_workspace(delivery.event.workspace_id) {
            True -> mist.send_chunk(conn, <<frame(delivery):utf8>>)
            False -> Ok(Nil)
          }
        Tick -> {
          process.send_after(state.self, state.keepalive_ms, Tick)
          mist.send_chunk(conn, <<": keepalive\n\n":utf8>>)
        }
      }
      case sent {
        Ok(_) -> mist.ChunkContinue(state)
        Error(_) -> mist.ChunkStop
      }
    },
  )
}

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String
