//// Serialized OTP actor for durable JSON entities.
//// Includes startup schema migration (v1 -> v2), quarantine of unrecoverable records,
//// single-file IO fault isolation, non-crashing timeouts, and TTL-cached readiness probing.

import gleam/bit_array
import gleam/dynamic/decode.{type Decoder}
import gleam/erlang/process.{type Subject}
import gleam/int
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
  type Suggestion, Converged, Exhausted, Loop, Paused,
}
import open_loop/storage/local_fs
import open_loop/storage/port.{type Storage, type StorageError}

/// Minimum interval between disk-write readiness probes inside the serialized store actor.
const health_probe_ttl_ms = 5000

pub opaque type Store {
  Store(subject: Subject(Message), storage_mode: String)
}

pub type StoreHealth {
  StoreHealth(
    writable: Bool,
    storage_mode: String,
    active_skipped_records: Int,
    quarantined_records: Int,
    migrated_records: Int,
  )
}

pub type StoreError {
  NotFound
  InvalidId(String)
  Conflict(String)
  IoError(String)
  DecodeError(String)
}

type StoreState {
  StoreState(
    storage: Storage,
    active_skipped_records: Int,
    quarantined_records: Int,
    migrated_records: Int,
    last_probe_ms: Int,
    last_writable: Bool,
  )
}

pub opaque type Message {
  PutLoop(loop: Loop, reply: Subject(Result(Loop, StoreError)))
  PutLoopIfMatch(
    loop: Loop,
    etag: String,
    reply: Subject(Result(Loop, StoreError)),
  )
  GetLoop(id: String, reply: Subject(Result(#(Loop, String), StoreError)))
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
  CheckHealth(reply: Subject(StoreHealth))
}

pub fn prepare_dirs(data_dir: String) -> Result(Nil, StoreError) {
  prepare_storage(local_fs.new(data_dir))
}

fn prepare_storage(storage: Storage) -> Result(Nil, StoreError) {
  list.try_each(
    [
      "loops",
      "signals",
      "suggestions",
      "solutions",
      "runs",
      "reflections",
      "quarantine/loops",
    ],
    fn(dir) { storage.mkdir_p(dir) |> result.map_error(storage_error) },
  )
}

fn migrate_loops_on_boot(
  storage: Storage,
  legacy_workspace: Option(String),
) -> StoreState {
  let #(migrated, skipped) = case json_keys(storage, "loops") {
    Error(error) -> {
      logging.log(
        logging.Warning,
        "store startup scan failed: " <> string.inspect(error),
      )
      #(0, 1)
    }
    Ok(paths) ->
      list.fold(paths, #(0, 0), fn(counts, path) {
        case migrate_loop(storage, path, legacy_workspace) {
          Ok(True) -> #(counts.0 + 1, counts.1)
          Ok(False) | Error(NotFound) | Error(Conflict(_)) -> counts
          Error(error) -> {
            logging.log(
              logging.Warning,
              "store startup could not recover "
                <> path
                <> ": "
                <> string.inspect(error),
            )
            #(counts.0, counts.1 + 1)
          }
        }
      })
  }
  let quarantined =
    json_keys(storage, "quarantine/loops")
    |> result.map(list.length)
    |> result.unwrap(0)
  StoreState(
    storage:,
    active_skipped_records: skipped,
    quarantined_records: quarantined,
    migrated_records: migrated,
    last_probe_ms: 0,
    last_writable: False,
  )
}

fn migrate_loop(
  storage: Storage,
  path: String,
  legacy_workspace: Option(String),
) -> Result(Bool, StoreError) {
  use object <- result.try(
    storage.read_object(path) |> result.map_error(storage_error),
  )
  case decode_object(object.bytes, model.loop_decoder()) {
    Ok(loop) if loop.schema_version >= model.current_schema_version -> Ok(False)
    Ok(loop) -> upgrade_loop(storage, path, object.etag, loop)
    Error(_) -> {
      let target = case legacy_workspace {
        Some(workspace_id) if workspace_id != "" -> workspace_id
        _ -> "ws_local"
      }
      case decode_object(object.bytes, model.legacy_loop_decoder(target)) {
        Ok(loop) -> {
          // A pre-workspace active loop in the unowned local workspace
          // must not start an invisible worker in an OAuth deployment.
          let loop = case legacy_workspace, loop.stage {
            Some(workspace_id), _ if workspace_id != "" -> loop
            _, Paused | _, Converged | _, Exhausted -> loop
            _, stage -> Loop(..loop, stage: Paused, paused_from: Some(stage))
          }
          upgrade_loop(storage, path, object.etag, loop)
        }
        Error(_) -> {
          use _ <- result.try(
            storage.write_atomic("quarantine/" <> path, object.bytes)
            |> result.map_error(storage_error),
          )
          use current <- result.try(
            storage.read_object(path) |> result.map_error(storage_error),
          )
          case current.etag == object.etag {
            False -> Ok(False)
            True -> {
              use _ <- result.try(
                storage.delete(path) |> result.map_error(storage_error),
              )
              logging.log(
                logging.Warning,
                "quarantined corrupt store file " <> path,
              )
              Ok(False)
            }
          }
        }
      }
    }
  }
}

fn upgrade_loop(
  storage: Storage,
  path: String,
  etag: String,
  loop: Loop,
) -> Result(Bool, StoreError) {
  let upgraded = Loop(..loop, schema_version: model.current_schema_version)
  let payload = json.to_string(model.loop_to_json(upgraded))
  use _ <- result.map(
    storage.put_if_match(path, etag, <<payload:utf8>>)
    |> result.map_error(storage_error),
  )
  True
}

pub fn from_name(name: process.Name(Message)) -> Store {
  from_name_with_mode(name, "local")
}

pub fn from_name_with_mode(
  name: process.Name(Message),
  storage_mode: String,
) -> Store {
  Store(subject: process.named_subject(name), storage_mode:)
}

fn start_with_name(
  storage: Storage,
  legacy_workspace: Option(String),
  name: Option(process.Name(Message)),
) -> Result(actor.Started(Store), actor.StartError) {
  use _ <- result.try(
    prepare_storage(storage)
    |> result.map_error(fn(e) { actor.InitFailed(string.inspect(e)) }),
  )
  let builder =
    actor.new_with_initialiser(port.operation_timeout_ms + 15_000, fn(self) {
      let store = Store(subject: self, storage_mode: storage.mode)
      actor.initialised(migrate_loops_on_boot(storage, legacy_workspace))
      |> actor.returning(store)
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
  start_with_storage(local_fs.new(data_dir), None)
}

pub fn start_with_storage(
  storage: Storage,
  legacy_workspace: Option(String),
) -> Result(actor.Started(Store), actor.StartError) {
  start_with_name(storage, legacy_workspace, None)
}

pub fn supervised(
  data_dir: String,
  name: process.Name(Message),
) -> supervision.ChildSpecification(Store) {
  supervised_with_legacy_workspace(data_dir, name, None)
}

pub fn supervised_with_legacy_workspace(
  data_dir: String,
  name: process.Name(Message),
  legacy_workspace: Option(String),
) -> supervision.ChildSpecification(Store) {
  supervised_with_storage(local_fs.new(data_dir), legacy_workspace, name)
}

pub fn supervised_with_storage(
  storage: Storage,
  legacy_workspace: Option(String),
  name: process.Name(Message),
) -> supervision.ChildSpecification(Store) {
  supervision.worker(fn() {
    start_with_name(storage, legacy_workspace, Some(name))
  })
}

pub fn open(data_dir: String) -> Result(Store, StoreError) {
  start(data_dir)
}

pub fn start(data_dir: String) -> Result(Store, StoreError) {
  start_actor(data_dir)
  |> result.map(fn(started) { started.data })
  |> result.map_error(fn(err) {
    IoError("store actor start failed: " <> string.inspect(err))
  })
}

pub fn valid_id(id: String) -> Bool {
  id != ""
  && string.length(id) <= 96
  && !string.contains(id, "/")
  && !string.contains(id, "\\")
  && !string.contains(id, "..")
  && !string.contains(id, "\u{0000}")
}

fn check_id(id: String) -> Result(String, StoreError) {
  case valid_id(id) {
    True -> Ok(id)
    False -> Error(InvalidId(id))
  }
}

fn store_call(
  store: Store,
  build: fn(Subject(Result(a, StoreError))) -> Message,
) -> Result(a, StoreError) {
  let reply = process.new_subject()
  process.send(store.subject, build(reply))
  case process.receive(reply, port.operation_timeout_ms) {
    Ok(res) -> res
    Error(_) -> Error(IoError("storage request timed out"))
  }
}

pub fn health(store: Store) -> StoreHealth {
  let reply = process.new_subject()
  process.send(store.subject, CheckHealth(reply:))
  case process.receive(reply, port.operation_timeout_ms) {
    Ok(h) -> h
    Error(_) ->
      StoreHealth(
        writable: False,
        storage_mode: store.storage_mode,
        active_skipped_records: 0,
        quarantined_records: 0,
        migrated_records: 0,
      )
  }
}

pub fn put_loop(store: Store, loop: Loop) -> Result(Loop, StoreError) {
  store_call(store, PutLoop(loop:, reply: _))
}

pub fn get_loop(store: Store, id: String) -> Result(Loop, StoreError) {
  get_loop_with_etag(store, id) |> result.map(fn(record) { record.0 })
}

pub fn get_loop_with_etag(
  store: Store,
  id: String,
) -> Result(#(Loop, String), StoreError) {
  store_call(store, GetLoop(id:, reply: _))
}

pub fn put_loop_if_match(
  store: Store,
  loop: Loop,
  etag: String,
) -> Result(Loop, StoreError) {
  store_call(store, PutLoopIfMatch(loop:, etag:, reply: _))
}

pub fn update_loop_cas(
  store: Store,
  id: String,
  update: fn(Loop) -> Result(Loop, StoreError),
) -> Result(Loop, StoreError) {
  use #(current, etag) <- result.try(get_loop_with_etag(store, id))
  use next <- result.try(update(current))
  case next.id == id {
    True -> put_loop_if_match(store, next, etag)
    False -> Error(InvalidId(next.id))
  }
}

pub fn list_loops(store: Store) -> Result(List(Loop), StoreError) {
  store_call(store, ListLoops(reply: _))
}

pub fn put_signal(store: Store, signal: Signal) -> Result(Signal, StoreError) {
  store_call(store, PutSignal(signal:, reply: _))
}

pub fn list_signals(
  store: Store,
  loop_id: String,
) -> Result(List(Signal), StoreError) {
  store_call(store, ListSignals(loop_id:, reply: _))
}

pub fn put_suggestion(
  store: Store,
  suggestion: Suggestion,
) -> Result(Suggestion, StoreError) {
  store_call(store, PutSuggestion(suggestion:, reply: _))
}

pub fn list_suggestions(
  store: Store,
  loop_id: String,
) -> Result(List(Suggestion), StoreError) {
  store_call(store, ListSuggestions(loop_id:, reply: _))
}

pub fn put_solution(
  store: Store,
  solution: Solution,
) -> Result(Solution, StoreError) {
  store_call(store, PutSolution(solution:, reply: _))
}

pub fn list_solutions(
  store: Store,
  loop_id: String,
) -> Result(List(Solution), StoreError) {
  store_call(store, ListSolutions(loop_id:, reply: _))
}

pub fn put_run(store: Store, run: BuildRun) -> Result(BuildRun, StoreError) {
  store_call(store, PutRun(run:, reply: _))
}

pub fn list_runs(
  store: Store,
  loop_id: String,
) -> Result(List(BuildRun), StoreError) {
  store_call(store, ListRuns(loop_id:, reply: _))
}

pub fn put_reflection(
  store: Store,
  reflection: Reflection,
) -> Result(Reflection, StoreError) {
  store_call(store, PutReflection(reflection:, reply: _))
}

pub fn list_reflections(
  store: Store,
  loop_id: String,
) -> Result(List(Reflection), StoreError) {
  store_call(store, ListReflections(loop_id:, reply: _))
}

fn handle(state: StoreState, msg: Message) -> actor.Next(StoreState, Message) {
  let storage = state.storage
  case msg {
    CheckHealth(reply) -> {
      let now = now_ms()
      let #(writable, next_probe_ms) = case
        state.last_probe_ms > 0
        && now - state.last_probe_ms < health_probe_ttl_ms
      {
        True -> #(state.last_writable, state.last_probe_ms)
        False -> {
          let ok = result.is_ok(storage.test_connection())
          #(ok, now)
        }
      }
      let next_state =
        StoreState(
          ..state,
          last_probe_ms: next_probe_ms,
          last_writable: writable,
        )
      process.send(
        reply,
        StoreHealth(
          writable:,
          storage_mode: storage.mode,
          active_skipped_records: next_state.active_skipped_records,
          quarantined_records: next_state.quarantined_records,
          migrated_records: next_state.migrated_records,
        ),
      )
      actor.continue(next_state)
    }
    PutLoop(loop, reply) -> {
      process.send(
        reply,
        write_entity(storage, "loops", loop.id, loop, model.loop_to_json),
      )
      actor.continue(state)
    }
    PutLoopIfMatch(loop, etag, reply) -> {
      process.send(reply, write_loop_if_match(storage, loop, etag))
      actor.continue(state)
    }
    GetLoop(id, reply) -> {
      process.send(
        reply,
        read_entity(storage, "loops", id, model.loop_decoder()),
      )
      actor.continue(state)
    }
    ListLoops(reply) -> {
      let #(res, skipped) =
        list_entities(storage, "loops", model.loop_decoder())
      process.send(reply, res)
      let next_skipped = case res {
        Ok(_) -> skipped
        Error(_) -> int.max(1, state.active_skipped_records)
      }
      actor.continue(StoreState(..state, active_skipped_records: next_skipped))
    }
    PutSignal(s, reply) -> {
      process.send(
        reply,
        write_child(
          storage,
          "signals",
          s.loop_id,
          s.id,
          s,
          model.signal_to_json,
        ),
      )
      actor.continue(state)
    }
    ListSignals(loop_id, reply) -> {
      let #(res, _) =
        list_children(storage, "signals", loop_id, model.signal_decoder())
      process.send(reply, res)
      actor.continue(state)
    }
    PutSuggestion(s, reply) -> {
      process.send(
        reply,
        write_child(
          storage,
          "suggestions",
          s.loop_id,
          s.id,
          s,
          model.suggestion_to_json,
        ),
      )
      actor.continue(state)
    }
    ListSuggestions(loop_id, reply) -> {
      let #(res, _) =
        list_children(
          storage,
          "suggestions",
          loop_id,
          model.suggestion_decoder(),
        )
      process.send(reply, res)
      actor.continue(state)
    }
    PutSolution(s, reply) -> {
      process.send(
        reply,
        write_child(
          storage,
          "solutions",
          s.loop_id,
          s.id,
          s,
          model.solution_to_json,
        ),
      )
      actor.continue(state)
    }
    ListSolutions(loop_id, reply) -> {
      let #(res, _) =
        list_children(storage, "solutions", loop_id, model.solution_decoder())
      process.send(reply, res)
      actor.continue(state)
    }
    PutRun(r, reply) -> {
      process.send(
        reply,
        write_child(
          storage,
          "runs",
          r.loop_id,
          r.id,
          r,
          model.build_run_to_json,
        ),
      )
      actor.continue(state)
    }
    ListRuns(loop_id, reply) -> {
      let #(res, _) =
        list_children(storage, "runs", loop_id, model.build_run_decoder())
      process.send(reply, res)
      actor.continue(state)
    }
    PutReflection(r, reply) -> {
      process.send(
        reply,
        write_child(
          storage,
          "reflections",
          r.loop_id,
          r.id,
          r,
          model.reflection_to_json,
        ),
      )
      actor.continue(state)
    }
    ListReflections(loop_id, reply) -> {
      let #(res, _) =
        list_children(
          storage,
          "reflections",
          loop_id,
          model.reflection_decoder(),
        )
      process.send(reply, res)
      actor.continue(state)
    }
  }
}

fn write_entity(
  storage: Storage,
  dir: String,
  id: String,
  value: a,
  encode: fn(a) -> Json,
) -> Result(a, StoreError) {
  use safe_id <- result.try(check_id(id))
  let payload = json.to_string(encode(value))
  use _ <- result.try(
    storage.write_atomic(dir <> "/" <> safe_id <> ".json", <<payload:utf8>>)
    |> result.map_error(storage_error),
  )
  Ok(value)
}

fn write_loop_if_match(
  storage: Storage,
  loop: Loop,
  etag: String,
) -> Result(Loop, StoreError) {
  use id <- result.try(check_id(loop.id))
  let payload = json.to_string(model.loop_to_json(loop))
  use _ <- result.map(
    storage.put_if_match("loops/" <> id <> ".json", etag, <<payload:utf8>>)
    |> result.map_error(storage_error),
  )
  loop
}

fn write_child(
  storage: Storage,
  root: String,
  loop_id: String,
  id: String,
  value: a,
  encode: fn(a) -> Json,
) -> Result(a, StoreError) {
  use safe_loop <- result.try(check_id(loop_id))
  write_entity(storage, root <> "/" <> safe_loop, id, value, encode)
}

fn read_entity(
  storage: Storage,
  dir: String,
  id: String,
  decoder: Decoder(a),
) -> Result(#(a, String), StoreError) {
  use safe_id <- result.try(check_id(id))
  use object <- result.try(
    storage.read_object(dir <> "/" <> safe_id <> ".json")
    |> result.map_error(storage_error),
  )
  use value <- result.map(decode_object(object.bytes, decoder))
  #(value, object.etag)
}

fn decode_object(
  bytes: BitArray,
  decoder: Decoder(a),
) -> Result(a, StoreError) {
  use raw <- result.try(
    bit_array.to_string(bytes)
    |> result.replace_error(DecodeError("non-UTF-8 stored record")),
  )
  json.parse(raw, decoder)
  |> result.map_error(fn(e) { DecodeError(string.inspect(e)) })
}

fn json_keys(
  storage: Storage,
  dir: String,
) -> Result(List(String), StoreError) {
  use entries <- result.map(
    storage.list(dir) |> result.map_error(storage_error),
  )
  list.filter_map(entries, fn(entry) {
    case !entry.is_dir && string.ends_with(entry.path, ".json") {
      True -> Ok(entry.path)
      False -> Error(Nil)
    }
  })
}

fn list_entities(
  storage: Storage,
  dir: String,
  decoder: Decoder(a),
) -> #(Result(List(a), StoreError), Int) {
  case json_keys(storage, dir) {
    Error(error) -> #(Error(error), 0)
    Ok(paths) -> {
      let #(items, skipped) =
        list.fold(paths, #([], 0), fn(acc, path) {
          let decoded =
            storage.read_object(path)
            |> result.map_error(storage_error)
            |> result.try(fn(object) { decode_object(object.bytes, decoder) })
          case decoded {
            Ok(item) -> #([item, ..acc.0], acc.1)
            Error(NotFound) -> acc
            Error(error) -> {
              logging.log(
                logging.Warning,
                "skipping unreadable store file "
                  <> path
                  <> ": "
                  <> string.inspect(error),
              )
              #(acc.0, acc.1 + 1)
            }
          }
        })
      #(Ok(list.reverse(items)), skipped)
    }
  }
}

fn list_children(
  storage: Storage,
  root: String,
  loop_id: String,
  decoder: Decoder(a),
) -> #(Result(List(a), StoreError), Int) {
  case check_id(loop_id) {
    Error(e) -> #(Error(e), 0)
    Ok(safe_loop) -> list_entities(storage, root <> "/" <> safe_loop, decoder)
  }
}

fn storage_error(error: StorageError) -> StoreError {
  case error {
    port.NotFound -> NotFound
    port.InvalidPath(path) -> InvalidId(path)
    port.PreconditionFailed -> Conflict("stored record has changed")
    port.PermissionDenied -> IoError("storage permission denied")
    port.ConnectionFailed(reason) | port.IoError(reason) -> IoError(reason)
  }
}

@external(erlang, "open_loop_ffi", "now_ms")
fn now_ms() -> Int
