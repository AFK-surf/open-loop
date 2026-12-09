//// Serialized OTP-actor atomic file-backed durable store (zero external database required).

import gleam/bit_array
import gleam/dynamic/decode.{type Decoder}
import gleam/erlang/process.{type Subject}
import gleam/json.{type Json}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/otp/supervision
import gleam/result
import gleam/string
import logging
import open_loop/model.{
  type BuildRun, type Loop, type Reflection, type Signal, type Solution,
  type Suggestion,
}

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

pub opaque type Message {
  PutLoop(loop: Loop, reply: Subject(Result(Loop, StoreError)))
  GetLoop(id: String, reply: Subject(Result(Loop, StoreError)))
  ListLoops(reply: Subject(Result(List(Loop), StoreError)))
  PutSignal(signal: Signal, reply: Subject(Result(Signal, StoreError)))
  ListSignals(loop_id: String, reply: Subject(Result(List(Signal), StoreError)))
  PutSuggestion(
    suggestion: Suggestion,
    reply: Subject(Result(Suggestion, StoreError)),
  )
  ListSuggestions(
    loop_id: String,
    reply: Subject(Result(List(Suggestion), StoreError)),
  )
  PutSolution(solution: Solution, reply: Subject(Result(Solution, StoreError)))
  ListSolutions(
    loop_id: String,
    reply: Subject(Result(List(Solution), StoreError)),
  )
  PutRun(run: BuildRun, reply: Subject(Result(BuildRun, StoreError)))
  ListRuns(loop_id: String, reply: Subject(Result(List(BuildRun), StoreError)))
  PutReflection(
    reflection: Reflection,
    reply: Subject(Result(Reflection, StoreError)),
  )
  ListReflections(
    loop_id: String,
    reply: Subject(Result(List(Reflection), StoreError)),
  )
}

pub fn prepare_dirs(data_dir: String) -> Result(Nil, StoreError) {
  let dirs = [
    data_dir <> "/loops",
    data_dir <> "/signals",
    data_dir <> "/suggestions",
    data_dir <> "/solutions",
    data_dir <> "/runs",
    data_dir <> "/reflections",
  ]
  list.try_each(dirs, fn(d) { ensure_dir(d) |> result.map_error(IoError) })
}

pub fn from_name(name: process.Name(Message)) -> Store {
  Store(subject: process.named_subject(name))
}

fn start_with_name(
  data_dir: String,
  name: Option(process.Name(Message)),
) -> Result(actor.Started(Store), actor.StartError) {
  let builder =
    actor.new_with_initialiser(1000, fn(self) {
      let handle = case name {
        Some(n) -> from_name(n)
        None -> Store(subject: self)
      }
      actor.initialised(data_dir)
      |> actor.returning(handle)
      |> Ok
    })
    |> actor.on_message(handle)
  case name {
    Some(n) -> builder |> actor.named(n) |> actor.start
    None -> builder |> actor.start
  }
}

pub fn start_actor(
  data_dir: String,
) -> Result(actor.Started(Store), actor.StartError) {
  start_with_name(data_dir, None)
}

pub fn supervised(
  data_dir: String,
  name: process.Name(Message),
) -> supervision.ChildSpecification(Store) {
  supervision.worker(fn() {
    case prepare_dirs(data_dir) {
      Error(e) -> Error(actor.InitFailed(string.inspect(e)))
      Ok(_) -> start_with_name(data_dir, Some(name))
    }
  })
}

pub fn open(data_dir: String) -> Result(Store, StoreError) {
  use _ <- result.try(prepare_dirs(data_dir))
  case start_actor(data_dir) {
    Ok(started) -> Ok(started.data)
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

pub fn get_loop(store: Store, id: String) -> Result(Loop, StoreError) {
  process.call(store.subject, 5000, GetLoop(id:, reply: _))
}

pub fn list_loops(store: Store) -> Result(List(Loop), StoreError) {
  process.call(store.subject, 5000, ListLoops(reply: _))
}

pub fn put_signal(store: Store, signal: Signal) -> Result(Signal, StoreError) {
  process.call(store.subject, 5000, PutSignal(signal:, reply: _))
}

pub fn list_signals(
  store: Store,
  loop_id: String,
) -> Result(List(Signal), StoreError) {
  process.call(store.subject, 5000, ListSignals(loop_id:, reply: _))
}

pub fn put_suggestion(
  store: Store,
  suggestion: Suggestion,
) -> Result(Suggestion, StoreError) {
  process.call(store.subject, 5000, PutSuggestion(suggestion:, reply: _))
}

pub fn list_suggestions(
  store: Store,
  loop_id: String,
) -> Result(List(Suggestion), StoreError) {
  process.call(store.subject, 5000, ListSuggestions(loop_id:, reply: _))
}

pub fn put_solution(
  store: Store,
  solution: Solution,
) -> Result(Solution, StoreError) {
  process.call(store.subject, 5000, PutSolution(solution:, reply: _))
}

pub fn list_solutions(
  store: Store,
  loop_id: String,
) -> Result(List(Solution), StoreError) {
  process.call(store.subject, 5000, ListSolutions(loop_id:, reply: _))
}

pub fn put_run(store: Store, run: BuildRun) -> Result(BuildRun, StoreError) {
  process.call(store.subject, 5000, PutRun(run:, reply: _))
}

pub fn list_runs(
  store: Store,
  loop_id: String,
) -> Result(List(BuildRun), StoreError) {
  process.call(store.subject, 5000, ListRuns(loop_id:, reply: _))
}

pub fn put_reflection(
  store: Store,
  reflection: Reflection,
) -> Result(Reflection, StoreError) {
  process.call(store.subject, 5000, PutReflection(reflection:, reply: _))
}

pub fn list_reflections(
  store: Store,
  loop_id: String,
) -> Result(List(Reflection), StoreError) {
  process.call(store.subject, 5000, ListReflections(loop_id:, reply: _))
}

fn handle(data_dir: String, msg: Message) -> actor.Next(String, Message) {
  case msg {
    PutLoop(loop, reply) -> {
      process.send(
        reply,
        write_entity(data_dir <> "/loops", loop.id, loop, model.loop_to_json),
      )
      actor.continue(data_dir)
    }
    GetLoop(id, reply) -> {
      process.send(
        reply,
        read_entity(data_dir <> "/loops", id, model.loop_decoder()),
      )
      actor.continue(data_dir)
    }
    ListLoops(reply) -> {
      process.send(
        reply,
        list_entities(data_dir <> "/loops", model.loop_decoder()),
      )
      actor.continue(data_dir)
    }
    PutSignal(s, reply) -> {
      process.send(
        reply,
        write_child(
          data_dir <> "/signals",
          s.loop_id,
          s.id,
          s,
          model.signal_to_json,
        ),
      )
      actor.continue(data_dir)
    }
    ListSignals(loop_id, reply) -> {
      process.send(
        reply,
        list_children(data_dir <> "/signals", loop_id, model.signal_decoder()),
      )
      actor.continue(data_dir)
    }
    PutSuggestion(s, reply) -> {
      process.send(
        reply,
        write_child(
          data_dir <> "/suggestions",
          s.loop_id,
          s.id,
          s,
          model.suggestion_to_json,
        ),
      )
      actor.continue(data_dir)
    }
    ListSuggestions(loop_id, reply) -> {
      process.send(
        reply,
        list_children(
          data_dir <> "/suggestions",
          loop_id,
          model.suggestion_decoder(),
        ),
      )
      actor.continue(data_dir)
    }
    PutSolution(s, reply) -> {
      process.send(
        reply,
        write_child(
          data_dir <> "/solutions",
          s.loop_id,
          s.id,
          s,
          model.solution_to_json,
        ),
      )
      actor.continue(data_dir)
    }
    ListSolutions(loop_id, reply) -> {
      process.send(
        reply,
        list_children(
          data_dir <> "/solutions",
          loop_id,
          model.solution_decoder(),
        ),
      )
      actor.continue(data_dir)
    }
    PutRun(r, reply) -> {
      process.send(
        reply,
        write_child(
          data_dir <> "/runs",
          r.loop_id,
          r.id,
          r,
          model.build_run_to_json,
        ),
      )
      actor.continue(data_dir)
    }
    ListRuns(loop_id, reply) -> {
      process.send(
        reply,
        list_children(data_dir <> "/runs", loop_id, model.build_run_decoder()),
      )
      actor.continue(data_dir)
    }
    PutReflection(r, reply) -> {
      process.send(
        reply,
        write_child(
          data_dir <> "/reflections",
          r.loop_id,
          r.id,
          r,
          model.reflection_to_json,
        ),
      )
      actor.continue(data_dir)
    }
    ListReflections(loop_id, reply) -> {
      process.send(
        reply,
        list_children(
          data_dir <> "/reflections",
          loop_id,
          model.reflection_decoder(),
        ),
      )
      actor.continue(data_dir)
    }
  }
}

fn write_entity(
  dir: String,
  id: String,
  value: a,
  encode: fn(a) -> Json,
) -> Result(a, StoreError) {
  use safe_id <- result.try(check_id(id))
  let payload = json.to_string(encode(value))
  use _ <- result.try(
    write_atomic(dir <> "/" <> safe_id <> ".json", <<payload:utf8>>)
    |> result.map_error(IoError),
  )
  Ok(value)
}

fn write_child(
  root: String,
  loop_id: String,
  id: String,
  value: a,
  encode: fn(a) -> Json,
) -> Result(a, StoreError) {
  use safe_loop <- result.try(check_id(loop_id))
  write_entity(root <> "/" <> safe_loop, id, value, encode)
}

fn read_entity(
  dir: String,
  id: String,
  decoder: Decoder(a),
) -> Result(a, StoreError) {
  use safe_id <- result.try(check_id(id))
  use raw <- result.try(read_text(dir <> "/" <> safe_id <> ".json"))
  json.parse(raw, decoder)
  |> result.map_error(fn(e) { DecodeError(string.inspect(e)) })
}

fn list_entities(
  dir: String,
  decoder: Decoder(a),
) -> Result(List(a), StoreError) {
  use files <- result.try(list_json_files(dir) |> result.map_error(IoError))
  files
  |> list.try_fold([], fn(acc, file) {
    let path = dir <> "/" <> file
    case read_text(path) {
      Error(IoError(msg)) -> Error(IoError(msg))
      Error(NotFound) -> Ok(acc)
      Error(DecodeError(msg)) -> {
        logging.log(
          logging.Warning,
          "skipping unreadable store file " <> path <> ": " <> msg,
        )
        Ok(acc)
      }
      Error(_) -> Ok(acc)
      Ok(raw) ->
        case json.parse(raw, decoder) {
          Ok(item) -> Ok([item, ..acc])
          Error(e) -> {
            logging.log(
              logging.Warning,
              "skipping incompatible store file "
                <> path
                <> ": "
                <> string.inspect(e),
            )
            Ok(acc)
          }
        }
    }
  })
  |> result.map(list.reverse)
}

fn list_children(
  root: String,
  loop_id: String,
  decoder: Decoder(a),
) -> Result(List(a), StoreError) {
  use safe_loop <- result.try(check_id(loop_id))
  list_entities(root <> "/" <> safe_loop, decoder)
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
