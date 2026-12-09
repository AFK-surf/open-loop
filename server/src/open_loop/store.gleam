//// Serialized OTP-actor atomic file-backed durable store (zero external database required).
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

/// Minimum interval between disk-write readiness probes inside the serialized store actor.
const health_probe_ttl_ms = 5000

pub opaque type Store {
  Store(subject: Subject(Message))
}

pub type StoreHealth {
  StoreHealth(
    writable: Bool,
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

type ReadError {
  ReadNotFound
  ReadIoError(String)
}

type StoreState {
  StoreState(
    data_dir: String,
    active_skipped_records: Int,
    quarantined_records: Int,
    migrated_records: Int,
    last_probe_ms: Int,
    last_writable: Bool,
  )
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
  CheckHealth(reply: Subject(StoreHealth))
}

pub fn prepare_dirs(data_dir: String) -> Result(Nil, StoreError) {
  let dirs = [
    data_dir <> "/loops",
    data_dir <> "/signals",
    data_dir <> "/suggestions",
    data_dir <> "/solutions",
    data_dir <> "/runs",
    data_dir <> "/reflections",
    data_dir <> "/quarantine/loops",
  ]
  use _ <- result.try(
    list.try_each(dirs, fn(d) { ensure_dir(d) |> result.map_error(IoError) }),
  )
  list.each(dirs, cleanup_tmp_files)
  Ok(Nil)
}

fn migrate_loops_on_boot(
  data_dir: String,
  legacy_workspace_opt: Option(String),
) -> StoreState {
  let loops_dir = data_dir <> "/loops"
  let quarantine_dir = data_dir <> "/quarantine/loops"
  let existing_quarantined = case list_json_files(quarantine_dir) {
    Ok(files) -> list.length(files)
    Error(_) -> 0
  }
  let target_legacy_ws = case legacy_workspace_opt {
    Some(ws) if ws != "" -> ws
    _ -> "ws_local"
  }
  let pause_fallback_legacy = case legacy_workspace_opt {
    Some(ws) if ws != "" -> False
    _ -> True
  }
  case list_json_files(loops_dir) {
    Error(reason) -> {
      logging.log(
        logging.Warning,
        "store startup scan failed for " <> loops_dir <> ": " <> reason,
      )
      StoreState(
        data_dir:,
        active_skipped_records: 1,
        quarantined_records: existing_quarantined,
        migrated_records: 0,
        last_probe_ms: 0,
        last_writable: False,
      )
    }
    Ok(files) -> {
      let #(migrated, newly_quarantined, active_skipped) =
        list.fold(files, #(0, 0, 0), fn(acc, file) {
          let #(mig_count, q_count, skip_count) = acc
          let path = loops_dir <> "/" <> file
          let try_quarantine = fn(reason_label: String) {
            let dst = quarantine_dir <> "/" <> file
            case rename_file(path, dst) {
              Ok(_) -> {
                logging.log(
                  logging.Warning,
                  "quarantined "
                    <> reason_label
                    <> " store file "
                    <> path
                    <> " -> "
                    <> dst,
                )
                #(mig_count, q_count + 1, skip_count)
              }
              Error(mv_err) -> {
                logging.log(
                  logging.Warning,
                  "failed to quarantine "
                    <> reason_label
                    <> " store file "
                    <> path
                    <> ": "
                    <> mv_err,
                )
                #(mig_count, q_count, skip_count + 1)
              }
            }
          }
          case read_text(path) {
            Error(NotFound) -> acc
            Error(_) -> try_quarantine("unreadable")
            Ok(raw) ->
              case json.parse(raw, model.loop_decoder()) {
                Ok(loop)
                  if loop.schema_version >= model.current_schema_version
                -> acc
                Ok(loop) -> {
                  let upgraded =
                    Loop(..loop, schema_version: model.current_schema_version)
                  let payload = json.to_string(model.loop_to_json(upgraded))
                  case write_atomic(path, <<payload:utf8>>) {
                    Ok(_) -> {
                      logging.log(
                        logging.Info,
                        "migrated loop "
                          <> loop.id
                          <> " to schema v"
                          <> int.to_string(model.current_schema_version),
                      )
                      #(mig_count + 1, q_count, skip_count)
                    }
                    Error(reason) -> {
                      logging.log(
                        logging.Warning,
                        "failed to write migrated loop "
                          <> path
                          <> ": "
                          <> reason,
                      )
                      #(mig_count, q_count, skip_count + 1)
                    }
                  }
                }
                Error(_) ->
                  case
                    json.parse(raw, model.legacy_loop_decoder(target_legacy_ws))
                  {
                    Ok(legacy) -> {
                      // When a pre-multi-tenant loop without workspace_id falls back into the
                      // unowned "ws_local" workspace, pause active stages so BootAutonomous does
                      // not spawn an invisible ghost background worker in OAuth deployments.
                      let safe_stage_loop = case
                        pause_fallback_legacy,
                        legacy.stage
                      {
                        True, Paused | True, Converged | True, Exhausted ->
                          legacy
                        True, active_stage ->
                          Loop(
                            ..legacy,
                            stage: Paused,
                            paused_from: Some(active_stage),
                          )
                        False, _ -> legacy
                      }
                      let upgraded =
                        Loop(
                          ..safe_stage_loop,
                          schema_version: model.current_schema_version,
                        )
                      let payload = json.to_string(model.loop_to_json(upgraded))
                      case write_atomic(path, <<payload:utf8>>) {
                        Ok(_) -> {
                          logging.log(
                            logging.Info,
                            "migrated legacy loop "
                              <> legacy.id
                              <> " into workspace "
                              <> upgraded.workspace_id
                              <> " (schema v"
                              <> int.to_string(model.current_schema_version)
                              <> ", paused_fallback="
                              <> case pause_fallback_legacy {
                              True -> "true"
                              False -> "false"
                            }
                              <> ")",
                          )
                          #(mig_count + 1, q_count, skip_count)
                        }
                        Error(reason) -> {
                          logging.log(
                            logging.Warning,
                            "failed to persist legacy loop migration "
                              <> path
                              <> ": "
                              <> reason,
                          )
                          #(mig_count, q_count, skip_count + 1)
                        }
                      }
                    }
                    Error(e) ->
                      try_quarantine("corrupt (" <> string.inspect(e) <> ")")
                  }
              }
          }
        })
      StoreState(
        data_dir:,
        active_skipped_records: active_skipped,
        quarantined_records: existing_quarantined + newly_quarantined,
        migrated_records: migrated,
        last_probe_ms: 0,
        last_writable: False,
      )
    }
  }
}

pub fn from_name(name: process.Name(Message)) -> Store {
  Store(subject: process.named_subject(name))
}

fn start_with_name(
  data_dir: String,
  name: Option(process.Name(Message)),
  legacy_workspace_opt: Option(String),
) -> Result(actor.Started(Store), actor.StartError) {
  let builder =
    actor.new_with_initialiser(5000, fn(self) {
      let handle = case name {
        Some(n) -> from_name(n)
        None -> Store(subject: self)
      }
      let init_state = migrate_loops_on_boot(data_dir, legacy_workspace_opt)
      actor.initialised(init_state)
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
  start_with_name(data_dir, None, None)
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
  legacy_workspace_opt: Option(String),
) -> supervision.ChildSpecification(Store) {
  supervision.worker(fn() {
    case prepare_dirs(data_dir) {
      Error(e) -> Error(actor.InitFailed(string.inspect(e)))
      Ok(_) -> start_with_name(data_dir, Some(name), legacy_workspace_opt)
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

fn store_call(
  store: Store,
  build: fn(Subject(Result(a, StoreError))) -> Message,
) -> Result(a, StoreError) {
  let reply = process.new_subject()
  process.send(store.subject, build(reply))
  case process.receive(reply, 10_000) {
    Ok(res) -> res
    Error(_) -> Error(IoError("storage request timed out"))
  }
}

pub fn health(store: Store) -> StoreHealth {
  let reply = process.new_subject()
  process.send(store.subject, CheckHealth(reply:))
  case process.receive(reply, 5000) {
    Ok(h) -> h
    Error(_) ->
      StoreHealth(
        writable: False,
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
  store_call(store, GetLoop(id:, reply: _))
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
  let data_dir = state.data_dir
  case msg {
    CheckHealth(reply) -> {
      let now = now_ms()
      let #(writable, next_probe_ms) = case
        state.last_probe_ms > 0
        && now - state.last_probe_ms < health_probe_ttl_ms
      {
        True -> #(state.last_writable, state.last_probe_ms)
        False -> {
          let probe = data_dir <> "/.health_probe"
          let ok = case write_atomic(probe, <<"ok":utf8>>) {
            Ok(_) -> {
              let _ = delete_file(probe)
              True
            }
            Error(_) -> False
          }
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
        write_entity(data_dir <> "/loops", loop.id, loop, model.loop_to_json),
      )
      actor.continue(state)
    }
    GetLoop(id, reply) -> {
      process.send(
        reply,
        read_entity(data_dir <> "/loops", id, model.loop_decoder()),
      )
      actor.continue(state)
    }
    ListLoops(reply) -> {
      let #(res, skipped) =
        list_entities(data_dir <> "/loops", model.loop_decoder())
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
          data_dir <> "/signals",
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
        list_children(data_dir <> "/signals", loop_id, model.signal_decoder())
      process.send(reply, res)
      actor.continue(state)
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
      actor.continue(state)
    }
    ListSuggestions(loop_id, reply) -> {
      let #(res, _) =
        list_children(
          data_dir <> "/suggestions",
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
          data_dir <> "/solutions",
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
        list_children(
          data_dir <> "/solutions",
          loop_id,
          model.solution_decoder(),
        )
      process.send(reply, res)
      actor.continue(state)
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
      actor.continue(state)
    }
    ListRuns(loop_id, reply) -> {
      let #(res, _) =
        list_children(data_dir <> "/runs", loop_id, model.build_run_decoder())
      process.send(reply, res)
      actor.continue(state)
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
      actor.continue(state)
    }
    ListReflections(loop_id, reply) -> {
      let #(res, _) =
        list_children(
          data_dir <> "/reflections",
          loop_id,
          model.reflection_decoder(),
        )
      process.send(reply, res)
      actor.continue(state)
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
) -> #(Result(List(a), StoreError), Int) {
  case list_json_files(dir) |> result.map_error(IoError) {
    Error(e) -> #(Error(e), 0)
    Ok(files) -> {
      let #(items, skipped) =
        list.fold(files, #([], 0), fn(acc, file) {
          let #(ok_items, skip_count) = acc
          let path = dir <> "/" <> file
          case read_text(path) {
            Error(NotFound) -> acc
            Error(IoError(msg)) -> {
              logging.log(
                logging.Warning,
                "skipping unreadable store file " <> path <> ": " <> msg,
              )
              #(ok_items, skip_count + 1)
            }
            Error(DecodeError(msg)) -> {
              logging.log(
                logging.Warning,
                "skipping unreadable store file " <> path <> ": " <> msg,
              )
              #(ok_items, skip_count + 1)
            }
            Error(_) -> #(ok_items, skip_count + 1)
            Ok(raw) ->
              case json.parse(raw, decoder) {
                Ok(item) -> #([item, ..ok_items], skip_count)
                Error(e) -> {
                  logging.log(
                    logging.Warning,
                    "skipping incompatible store file "
                      <> path
                      <> ": "
                      <> string.inspect(e),
                  )
                  #(ok_items, skip_count + 1)
                }
              }
          }
        })
      #(Ok(list.reverse(items)), skipped)
    }
  }
}

fn list_children(
  root: String,
  loop_id: String,
  decoder: Decoder(a),
) -> #(Result(List(a), StoreError), Int) {
  case check_id(loop_id) {
    Error(e) -> #(Error(e), 0)
    Ok(safe_loop) -> list_entities(root <> "/" <> safe_loop, decoder)
  }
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

@external(erlang, "open_loop_ffi", "now_ms")
fn now_ms() -> Int

@external(erlang, "open_loop_ffi", "ensure_dir")
fn ensure_dir(dir: String) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "read_file")
fn read_file(path: String) -> Result(BitArray, ReadError)

@external(erlang, "open_loop_ffi", "write_atomic")
fn write_atomic(path: String, content: BitArray) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "list_json_files")
fn list_json_files(dir: String) -> Result(List(String), String)

@external(erlang, "open_loop_ffi", "delete_file")
fn delete_file(path: String) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "rename_file")
fn rename_file(src: String, dst: String) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "cleanup_tmp_files")
fn cleanup_tmp_files(dir: String) -> Nil
