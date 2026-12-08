//// Serialized OTP-actor atomic file-backed durable store (zero external database required).
////
//// All mutations execute sequentially through the store actor so concurrent
//// read-modify-write operations (e.g. signal.ingest vs loop.pause) never lose updates.

import gleam/bit_array
import gleam/erlang/process.{type Subject}
import gleam/json
import gleam/list
import gleam/otp/actor
import gleam/result
import gleam/string
import open_loop/model.{type Loop, type Signal}

pub opaque type Store {
  Store(subject: Subject(Message))
}

pub type StoreError {
  NotFound
  InvalidId(String)
  Conflict(String)
  IoError(String)
  DecodeError(String)
}

type ReadError {
  ReadNotFound
  ReadIoError(String)
}

type Message {
  PutLoop(loop: Loop, reply: Subject(Result(Loop, StoreError)))
  UpdateLoop(
    id: String,
    updater: fn(Loop) -> Result(Loop, String),
    reply: Subject(Result(Loop, StoreError)),
  )
  GetLoop(id: String, reply: Subject(Result(Loop, StoreError)))
  ListLoops(reply: Subject(Result(List(Loop), StoreError)))
  IngestSignal(
    signal: Signal,
    updater: fn(Loop) -> Loop,
    reply: Subject(Result(#(Signal, Loop), StoreError)),
  )
  ListSignals(loop_id: String, reply: Subject(Result(List(Signal), StoreError)))
}

pub fn open(data_dir: String) -> Result(Store, StoreError) {
  use _ <- result.try(
    ensure_dir(data_dir <> "/loops") |> result.map_error(IoError),
  )
  use _ <- result.try(
    ensure_dir(data_dir <> "/signals") |> result.map_error(IoError),
  )
  case actor.new(data_dir) |> actor.on_message(handle) |> actor.start {
    Ok(started) -> Ok(Store(subject: started.data))
    Error(err) ->
      Error(IoError("store actor start failed: " <> string.inspect(err)))
  }
}

pub fn valid_id(id: String) -> Bool {
  id != ""
  && string.length(id) <= 96
  && !string.contains(id, "/")
  && !string.contains(id, "\\")
  && !string.contains(id, "..")
}

fn check_id(id: String) -> Result(String, StoreError) {
  case valid_id(id) {
    True -> Ok(id)
    False -> Error(InvalidId(id))
  }
}

pub fn put_loop(store: Store, loop: Loop) -> Result(Loop, StoreError) {
  process.call(store.subject, 5000, PutLoop(loop:, reply: _))
}

pub fn update_loop(
  store: Store,
  id: String,
  updater: fn(Loop) -> Result(Loop, String),
) -> Result(Loop, StoreError) {
  process.call(store.subject, 5000, UpdateLoop(id:, updater:, reply: _))
}

pub fn get_loop(store: Store, id: String) -> Result(Loop, StoreError) {
  process.call(store.subject, 5000, GetLoop(id:, reply: _))
}

pub fn list_loops(store: Store) -> Result(List(Loop), StoreError) {
  process.call(store.subject, 5000, ListLoops(reply: _))
}

pub fn ingest_signal(
  store: Store,
  signal: Signal,
  updater: fn(Loop) -> Loop,
) -> Result(#(Signal, Loop), StoreError) {
  process.call(store.subject, 5000, IngestSignal(signal:, updater:, reply: _))
}

pub fn list_signals(
  store: Store,
  loop_id: String,
) -> Result(List(Signal), StoreError) {
  process.call(store.subject, 5000, ListSignals(loop_id:, reply: _))
}

fn handle(data_dir: String, msg: Message) -> actor.Next(String, Message) {
  case msg {
    PutLoop(loop, reply) -> {
      process.send(reply, do_put_loop(data_dir, loop))
      actor.continue(data_dir)
    }
    UpdateLoop(id, updater, reply) -> {
      let res = {
        use current <- result.try(do_get_loop(data_dir, id))
        use next <- result.try(updater(current) |> result.map_error(Conflict))
        do_put_loop(data_dir, next)
      }
      process.send(reply, res)
      actor.continue(data_dir)
    }
    GetLoop(id, reply) -> {
      process.send(reply, do_get_loop(data_dir, id))
      actor.continue(data_dir)
    }
    ListLoops(reply) -> {
      process.send(reply, do_list_loops(data_dir))
      actor.continue(data_dir)
    }
    IngestSignal(signal, updater, reply) -> {
      let res = {
        use current <- result.try(do_get_loop(data_dir, signal.loop_id))
        use saved_sig <- result.try(do_put_signal(data_dir, signal))
        let next_loop = updater(current)
        use saved_loop <- result.try(do_put_loop(data_dir, next_loop))
        Ok(#(saved_sig, saved_loop))
      }
      process.send(reply, res)
      actor.continue(data_dir)
    }
    ListSignals(loop_id, reply) -> {
      process.send(reply, do_list_signals(data_dir, loop_id))
      actor.continue(data_dir)
    }
  }
}

fn do_put_loop(data_dir: String, loop: Loop) -> Result(Loop, StoreError) {
  use id <- result.try(check_id(loop.id))
  let path = data_dir <> "/loops/" <> id <> ".json"
  let payload = json.to_string(model.loop_to_json(loop))
  use _ <- result.try(
    write_atomic(path, <<payload:utf8>>) |> result.map_error(IoError),
  )
  Ok(loop)
}

fn do_get_loop(data_dir: String, id: String) -> Result(Loop, StoreError) {
  use safe_id <- result.try(check_id(id))
  let path = data_dir <> "/loops/" <> safe_id <> ".json"
  use raw <- result.try(read_text(path))
  json.parse(raw, model.loop_decoder())
  |> result.map_error(fn(e) { DecodeError(string.inspect(e)) })
}

fn do_list_loops(data_dir: String) -> Result(List(Loop), StoreError) {
  let dir = data_dir <> "/loops"
  use files <- result.try(list_json_files(dir) |> result.map_error(IoError))
  files
  |> list.try_map(fn(file) {
    use raw <- result.try(read_text(dir <> "/" <> file))
    json.parse(raw, model.loop_decoder())
    |> result.map_error(fn(e) { DecodeError(string.inspect(e)) })
  })
}

fn do_put_signal(
  data_dir: String,
  signal: Signal,
) -> Result(Signal, StoreError) {
  use loop_id <- result.try(check_id(signal.loop_id))
  use sig_id <- result.try(check_id(signal.id))
  let path = data_dir <> "/signals/" <> loop_id <> "/" <> sig_id <> ".json"
  let payload = json.to_string(model.signal_to_json(signal))
  use _ <- result.try(
    write_atomic(path, <<payload:utf8>>) |> result.map_error(IoError),
  )
  Ok(signal)
}

fn do_list_signals(
  data_dir: String,
  loop_id: String,
) -> Result(List(Signal), StoreError) {
  use safe_loop_id <- result.try(check_id(loop_id))
  let dir = data_dir <> "/signals/" <> safe_loop_id
  use files <- result.try(list_json_files(dir) |> result.map_error(IoError))
  files
  |> list.try_map(fn(file) {
    use raw <- result.try(read_text(dir <> "/" <> file))
    json.parse(raw, model.signal_decoder())
    |> result.map_error(fn(e) { DecodeError(string.inspect(e)) })
  })
}

fn read_text(path: String) -> Result(String, StoreError) {
  case read_file(path) {
    Ok(bits) ->
      bit_array.to_string(bits)
      |> result.replace_error(DecodeError("non-utf8 file: " <> path))
    Error(ReadNotFound) -> Error(NotFound)
    Error(ReadIoError(msg)) -> Error(IoError(msg))
  }
}

@external(erlang, "open_loop_ffi", "ensure_dir")
fn ensure_dir(dir: String) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "read_file")
fn read_file(path: String) -> Result(BitArray, ReadError)

@external(erlang, "open_loop_ffi", "write_atomic")
fn write_atomic(path: String, content: BitArray) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "list_json_files")
fn list_json_files(dir: String) -> Result(List(String), String)
