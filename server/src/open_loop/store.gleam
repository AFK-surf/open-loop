//// Atomic file-backed durable store (zero external database required).

import gleam/bit_array
import gleam/json
import gleam/list
import gleam/result
import gleam/string
import open_loop/model.{type Loop, type Signal}

pub type Store {
  Store(data_dir: String)
}

pub type StoreError {
  NotFound
  InvalidId(String)
  IoError(String)
  DecodeError(String)
}

type ReadError {
  ReadNotFound
  ReadIoError(String)
}

pub fn open(data_dir: String) -> Result(Store, StoreError) {
  use _ <- result.try(
    ensure_dir(data_dir <> "/loops") |> result.map_error(IoError),
  )
  use _ <- result.try(
    ensure_dir(data_dir <> "/signals") |> result.map_error(IoError),
  )
  Ok(Store(data_dir:))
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
  use id <- result.try(check_id(loop.id))
  let path = store.data_dir <> "/loops/" <> id <> ".json"
  let payload = json.to_string(model.loop_to_json(loop))
  use _ <- result.try(
    write_atomic(path, <<payload:utf8>>) |> result.map_error(IoError),
  )
  Ok(loop)
}

pub fn get_loop(store: Store, id: String) -> Result(Loop, StoreError) {
  use safe_id <- result.try(check_id(id))
  let path = store.data_dir <> "/loops/" <> safe_id <> ".json"
  use raw <- result.try(read_text(path))
  json.parse(raw, model.loop_decoder())
  |> result.map_error(fn(e) { DecodeError(string.inspect(e)) })
}

pub fn list_loops(store: Store) -> Result(List(Loop), StoreError) {
  let dir = store.data_dir <> "/loops"
  use files <- result.try(list_json_files(dir) |> result.map_error(IoError))
  files
  |> list.try_map(fn(file) {
    use raw <- result.try(read_text(dir <> "/" <> file))
    json.parse(raw, model.loop_decoder())
    |> result.map_error(fn(e) { DecodeError(string.inspect(e)) })
  })
}

pub fn put_signal(store: Store, signal: Signal) -> Result(Signal, StoreError) {
  use loop_id <- result.try(check_id(signal.loop_id))
  use sig_id <- result.try(check_id(signal.id))
  let path =
    store.data_dir <> "/signals/" <> loop_id <> "/" <> sig_id <> ".json"
  let payload = json.to_string(model.signal_to_json(signal))
  use _ <- result.try(
    write_atomic(path, <<payload:utf8>>) |> result.map_error(IoError),
  )
  Ok(signal)
}

pub fn list_signals(
  store: Store,
  loop_id: String,
) -> Result(List(Signal), StoreError) {
  use safe_loop_id <- result.try(check_id(loop_id))
  let dir = store.data_dir <> "/signals/" <> safe_loop_id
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
