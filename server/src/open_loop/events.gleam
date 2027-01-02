//// Live SSE event hub backed by an OTP actor.
////
//// Design rule: Hub fan-out is strictly non-blocking (never calls other actors
//// inside `Publish`); workspace access filtering runs inside each subscriber's
//// own SSE connection process on `Deliver`.

import gleam/dynamic/decode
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
import open_loop/broker/port as broker
import sse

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
  Replicate(event: Event)
  Subscribe(pid: Pid, send: fn(Delivery) -> Nil, done: Subject(Nil))
  Gone(process.Down)
}

type Subscriber {
  Subscriber(pid: Pid, send: fn(Delivery) -> Nil, monitor: process.Monitor)
}

type State {
  State(
    epoch: String,
    seq: Int,
    subscribers: List(Subscriber),
    broker: broker.Broker,
  )
}

pub fn from_name(name: process.Name(Message)) -> Hub {
  Hub(subject: process.named_subject(name))
}

fn start_with_name(
  name: Option(process.Name(Message)),
  broker: broker.Broker,
) -> Result(actor.Started(Hub), actor.StartError) {
  let epoch = random_hex(6)
  let builder =
    actor.new_with_initialiser(3000, fn(self) {
      let selector =
        process.new_selector()
        |> process.select(self)
        |> process.select_monitors(Gone)
      let handle = case name {
        Some(n) -> from_name(n)
        None -> Hub(self)
      }
      let _ =
        broker.subscribe(broker, "events", fn(raw) {
          case json.parse(raw, envelope_decoder()) {
            Ok(#(origin, event)) if origin != broker.instance_id ->
              process.send(self, Replicate(event))
            _ -> Nil
          }
        })
      actor.initialised(State(epoch:, seq: 0, subscribers: [], broker:))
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
  start_with_broker(broker.local())
}

pub fn start_with_broker(
  broker: broker.Broker,
) -> Result(actor.Started(Hub), actor.StartError) {
  start_with_name(None, broker)
}

pub fn supervised(
  name: process.Name(Message),
) -> supervision.ChildSpecification(Hub) {
  supervised_with_broker(name, broker.local())
}

pub fn supervised_with_broker(
  name: process.Name(Message),
  broker: broker.Broker,
) -> supervision.ChildSpecification(Hub) {
  supervision.worker(fn() { start_with_name(Some(name), broker) })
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
      let next = deliver(state, event)
      case state.broker.mode {
        "redis" ->
          broker.publish_async(
            state.broker,
            "events",
            json.to_string(
              json.object([
                #("origin", json.string(state.broker.instance_id)),
                #("event", event_json(event)),
              ]),
            ),
          )
        _ -> Nil
      }
      actor.continue(next)
    }
    Replicate(event) -> actor.continue(deliver(state, event))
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

fn deliver(state: State, event: Event) -> State {
  let seq = state.seq + 1
  let delivery = Delivery(id: state.epoch <> "-" <> int.to_string(seq), event:)
  list.each(state.subscribers, fn(s) { s.send(delivery) })
  State(..state, seq:)
}

fn envelope_decoder() -> decode.Decoder(#(String, Event)) {
  let event_decoder = {
    use kind <- decode.field("kind", decode.string)
    use workspace_id <- decode.field("workspace_id", decode.string)
    use loop_id <- decode.field("loop_id", decode.string)
    use at_ms <- decode.field("at_ms", decode.int)
    use payload <- decode.field("payload", decode.dynamic)
    decode.success(Event(
      kind:,
      workspace_id:,
      loop_id:,
      at_ms:,
      payload: broker.json_value(payload),
    ))
  }
  use origin <- decode.field("origin", decode.string)
  use event <- decode.field("event", event_decoder)
  decode.success(#(origin, event))
}

fn event_json(event: Event) -> Json {
  json.object([
    #("kind", json.string(event.kind)),
    #("workspace_id", json.string(event.workspace_id)),
    #("loop_id", json.string(event.loop_id)),
    #("at_ms", json.int(event.at_ms)),
    #("payload", event.payload),
  ])
}

pub fn frame(delivery: Delivery) -> String {
  sse.format_event(sse.Event(
    id: Some(delivery.id),
    event: Some(delivery.event.kind),
    data: json.to_string(event_json(delivery.event)),
    retry_ms: None,
  ))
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
          mist.send_chunk(conn, <<sse.format_comment("keepalive"):utf8>>)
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
