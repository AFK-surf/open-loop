//// Durable JSON records, with I/O performed by each caller.

import gleam/bit_array
import gleam/dict
import gleam/dynamic/decode.{type Decoder}
import gleam/json.{type Json}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import logging
import open_loop/model.{
  type BuildRun, type Loop, type Reflection, type Signal, type Solution,
  type Suggestion, Converged, Exhausted, Loop, Paused,
}
import open_loop/storage/local_fs
import open_loop/storage/loop_fence
import open_loop/storage/port.{type Entry, type Storage, type StorageError}

/// Minimum interval between readiness probes.
const health_probe_ttl_ms = 5000

// Keep contention retries within the shortest worker request budget.
const child_write_budget_ms = 3000

const snapshot_retries = 2

const missing_version_error = "Loop snapshot version is unavailable"

pub const child_directories = [
  "signals",
  "suggestions",
  "solutions",
  "runs",
  "reflections",
]

pub opaque type Store {
  Store(
    storage: Storage,
    state: SharedState,
    migrated_records: Int,
    quarantined_records: Int,
    owner: Option(String),
  )
}

pub opaque type ChildWrite {
  ChildWrite(directory: String, loop_id: String, id: String, payload: Json)
}

pub fn signal_write(signal: Signal) -> ChildWrite {
  ChildWrite("signals", signal.loop_id, signal.id, model.signal_to_json(signal))
}

pub fn run_write(run: BuildRun) -> ChildWrite {
  ChildWrite("runs", run.loop_id, run.id, model.build_run_to_json(run))
}

pub fn reflection_write(reflection: Reflection) -> ChildWrite {
  ChildWrite(
    "reflections",
    reflection.loop_id,
    reflection.id,
    model.reflection_to_json(reflection),
  )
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

type SharedState

pub opaque type LoopSnapshot {
  LoopSnapshot(id: String, root: loop_fence.Root)
}

pub type LoopChildren {
  LoopChildren(
    signals: List(Signal),
    suggestions: List(Suggestion),
    solutions: List(Solution),
    runs: List(BuildRun),
    reflections: List(Reflection),
  )
}

type ReadTarget {
  Listed(Entry)
  Version(String)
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
) -> #(Int, Int, Int) {
  let #(migrated, skipped) = case json_entries(storage, "loops") {
    Error(error) -> {
      logging.log(
        logging.Warning,
        "store startup scan failed: " <> string.inspect(error),
      )
      #(0, 1)
    }
    Ok(entries) ->
      entries
      |> port.map_reads(fn(entry) {
        #(entry.path, migrate_loop(storage, entry, legacy_workspace))
      })
      |> list.fold(#(0, 0), fn(counts, item) {
        let #(path, migrated) = item
        case migrated {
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
    json_entries(storage, "quarantine/loops")
    |> result.map(list.length)
    |> result.unwrap(0)
  #(migrated, skipped, quarantined)
}

fn migrate_loop(
  storage: Storage,
  entry: Entry,
  legacy_workspace: Option(String),
) -> Result(Bool, StoreError) {
  let path = entry.path
  use object <- result.try(
    storage.read_listed(entry) |> result.map_error(storage_error),
  )
  case decode_object(object.bytes, model.loop_decoder()) {
    Ok(loop) -> upgrade_loop(storage, path, object, loop)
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
          upgrade_loop(storage, path, object, loop)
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
  object: port.StoredObject,
  loop: Loop,
) -> Result(Bool, StoreError) {
  use root <- result.try(decode_object(
    object.bytes,
    loop_fence.decoder_for(decode.success(loop)),
  ))
  let migrated = loop.schema_version < model.current_schema_version
  case root.legacy_children_imported && !migrated {
    True -> Ok(False)
    False -> {
      let deadline = loop_fence.publication_deadline()
      let upgraded = case migrated {
        True -> Loop(..loop, schema_version: model.current_schema_version)
        False -> loop
      }
      use _ <- result.map(loop_fence.publish(
        storage,
        path,
        root,
        object.etag,
        deadline,
        fn(root) {
          use root <- result.map(import_legacy_children(
            storage,
            path,
            root,
            deadline,
          ))
          loop_fence.Root(..root, loop: upgraded)
        },
        storage_error,
      ))
      migrated
    }
  }
}

fn import_legacy_children(
  storage: Storage,
  path: String,
  root: loop_fence.Root,
  deadline_ms: Int,
) -> Result(loop_fence.Root, StoreError) {
  use expected_path <- result.try(loop_path(root.loop.id))
  use _ <- result.try(case expected_path == path {
    True -> Ok(Nil)
    False -> Error(DecodeError("Loop identifier does not match its key"))
  })
  case root.legacy_children_imported {
    True -> Ok(root)
    False -> {
      use children <- result.map(
        list.try_fold(child_directories, root.children, fn(children, directory) {
          use files <- result.try(json_entries(
            storage,
            directory <> "/" <> root.loop.id,
          ))
          list.try_fold(files, children, fn(children, entry) {
            case dict.has_key(children, entry.path) {
              True -> Ok(children)
              False -> {
                use object <- result.try(
                  storage.read_listed(entry) |> result.map_error(storage_error),
                )
                use version <- result.map(
                  loop_fence.stage_version(
                    storage,
                    root.loop.id,
                    object.bytes,
                    deadline_ms,
                  )
                  |> result.map_error(storage_error),
                )
                dict.insert(children, entry.path, version)
              }
            }
          })
        }),
      )
      loop_fence.Root(..root, children:, legacy_children_imported: True)
    }
  }
}

pub fn start_with_storage(
  storage: Storage,
  legacy_workspace: Option(String),
) -> Result(Store, StoreError) {
  use _ <- result.try(prepare_storage(storage))
  let #(migrated, skipped, quarantined) =
    migrate_loops_on_boot(storage, legacy_workspace)
  Ok(Store(
    storage:,
    state: new_shared_state(skipped),
    migrated_records: migrated,
    quarantined_records: quarantined,
    owner: None,
  ))
}

pub fn open(data_dir: String) -> Result(Store, StoreError) {
  start(data_dir)
}

pub fn start(data_dir: String) -> Result(Store, StoreError) {
  start_with_storage(local_fs.new(data_dir), None)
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

pub fn health(store: Store) -> StoreHealth {
  StoreHealth(
    writable: probe(store.state, health_probe_ttl_ms, fn() {
      result.is_ok(store.storage.test_connection())
    }),
    storage_mode: store.storage.mode,
    active_skipped_records: skipped_records(store.state),
    quarantined_records: store.quarantined_records,
    migrated_records: store.migrated_records,
  )
}

/// Associate subsequent worker writes with a CAS-persisted lease generation.
pub fn claim_loop(
  store: Store,
  id: String,
  owner: String,
  current: fn() -> Bool,
) -> Result(Store, StoreError) {
  case store.storage.mode {
    "local" -> Ok(store)
    _ -> {
      use path <- result.try(loop_path(id))
      use #(root, etag) <- result.try(read_root(store.storage, path))
      loop_fence.publish(
        store.storage,
        path,
        root,
        etag,
        loop_fence.publication_deadline(),
        fn(root) {
          case current() {
            True -> Ok(loop_fence.Root(..root, owner: Some(owner)))
            False -> Error(Conflict("loop ownership changed"))
          }
        },
        storage_error,
      )
      |> result.replace(Store(..store, owner: Some(owner)))
    }
  }
}

pub fn reserve_effect(
  store: Store,
  loop: Loop,
  key: String,
  now: Int,
  duration_ms: Int,
) -> Result(Bool, StoreError) {
  case store.owner {
    None -> Ok(True)
    Some(owner) -> {
      use path <- result.try(loop_path(loop.id))
      loop_fence.reserve_effect(
        store.storage,
        path,
        owner,
        loop,
        key,
        now,
        duration_ms,
      )
      |> result.map_error(storage_error)
    }
  }
}

pub fn put_loop(store: Store, loop: Loop) -> Result(Loop, StoreError) {
  create_loop(store.storage, loop)
}

pub fn get_loop(store: Store, id: String) -> Result(Loop, StoreError) {
  get_loop_with_etag(store, id) |> result.map(fn(record) { record.0 })
}

pub fn get_loop_with_etag(
  store: Store,
  id: String,
) -> Result(#(Loop, String), StoreError) {
  use path <- result.try(loop_path(id))
  use object <- result.try(
    store.storage.read_object(path) |> result.map_error(storage_error),
  )
  use loop <- result.map(decode_object(object.bytes, model.loop_decoder()))
  #(loop, object.etag)
}

pub fn put_loop_if_match(
  store: Store,
  loop: Loop,
  etag: String,
) -> Result(Loop, StoreError) {
  use path <- result.try(loop_path(loop.id))
  use #(root, current_etag) <- result.try(read_root(store.storage, path))
  case etag == current_etag {
    False -> Error(Conflict("stored record has changed"))
    True ->
      commit_loop(store.storage, path, root, etag, loop)
      |> result.replace(loop)
  }
}

/// Publish the new Loop and all of its staged children in one CAS.
pub fn replace_loop(
  store: Store,
  previous: Loop,
  next: Loop,
  children: List(ChildWrite),
) -> Result(Loop, StoreError) {
  let storage = store.storage
  use path <- result.try(loop_path(previous.id))
  use #(root, etag) <- result.try(
    loop_fence.read(storage, path) |> result.map_error(storage_error),
  )
  use _ <- result.try(case store.owner {
    Some(owner) ->
      loop_fence.check(root, owner) |> result.map_error(storage_error)
    None -> Ok(Nil)
  })
  case root.loop == previous && previous.id == next.id {
    False -> Error(Conflict("stored record has changed"))
    True if storage.mode == "local" && previous == next && children == [] ->
      Ok(next)
    True -> {
      let deadline = loop_fence.publication_deadline()
      loop_fence.publish(
        storage,
        path,
        root,
        etag,
        deadline,
        fn(root) {
          use root <- result.map(
            list.try_fold(children, root, fn(root, child) {
              use id <- result.try(check_id(child.id))
              use _ <- result.try(case child.loop_id == previous.id {
                True -> Ok(Nil)
                False -> Error(InvalidId(child.loop_id))
              })
              let key =
                child.directory <> "/" <> previous.id <> "/" <> id <> ".json"
              loop_fence.stage_child(
                storage,
                root,
                key,
                json.to_string(child.payload),
                deadline,
              )
              |> result.map_error(storage_error)
            }),
          )
          loop_fence.update_loop(root, next)
        },
        storage_error,
      )
      |> result.replace(next)
    }
  }
}

pub fn update_loop_cas(
  store: Store,
  id: String,
  update: fn(Loop) -> Result(Loop, StoreError),
) -> Result(Loop, StoreError) {
  use path <- result.try(loop_path(id))
  use #(root, etag) <- result.try(read_root(store.storage, path))
  use next <- result.try(update(root.loop))
  case next.id == id {
    True ->
      commit_loop(store.storage, path, root, etag, next)
      |> result.replace(next)
    False -> Error(InvalidId(next.id))
  }
}

fn commit_loop(
  storage: Storage,
  path: String,
  root: loop_fence.Root,
  etag: String,
  next: Loop,
) -> Result(Nil, StoreError) {
  loop_fence.publish(
    storage,
    path,
    root,
    etag,
    loop_fence.publication_deadline(),
    fn(root) { Ok(loop_fence.update_loop(root, next)) },
    storage_error,
  )
}

pub fn list_loops(store: Store) -> Result(List(Loop), StoreError) {
  let storage = store.storage
  let #(loops, skipped) =
    list_paths(
      storage,
      json_entries(storage, "loops") |> result.map(list.map(_, Listed)),
      model.loop_decoder(),
    )
  case loops {
    Ok(_) -> set_skipped_records(store.state, skipped)
    Error(_) -> mark_scan_failed(store.state)
  }
  loops
}

fn create_loop(storage: Storage, loop: Loop) -> Result(Loop, StoreError) {
  use path <- result.try(loop_path(loop.id))
  let payload = loop_fence.new(loop) |> loop_fence.encode
  case storage.put_if_none_match(path, payload), storage.mode {
    Error(port.PreconditionFailed), "local" -> {
      // Local callers historically use put_loop to replace an existing Loop.
      use #(root, etag) <- result.try(read_root(storage, path))
      commit_loop(storage, path, root, etag, loop)
      |> result.replace(loop)
    }
    written, _ ->
      written |> result.map_error(storage_error) |> result.replace(loop)
  }
}

fn loop_path(loop_id: String) -> Result(String, StoreError) {
  use id <- result.map(check_id(loop_id))
  "loops/" <> id <> ".json"
}

fn read_root(
  storage: Storage,
  path: String,
) -> Result(#(loop_fence.Root, String), StoreError) {
  loop_fence.read(storage, path) |> result.map_error(storage_error)
}

fn write_child(
  store: Store,
  directory: String,
  loop_id: String,
  id: String,
  value: a,
  encode: fn(a) -> Json,
) -> Result(a, StoreError) {
  use safe_id <- result.try(check_id(id))
  use path <- result.try(loop_path(loop_id))
  loop_fence.write_child(
    store.storage,
    path,
    store.owner,
    directory <> "/" <> loop_id <> "/" <> safe_id <> ".json",
    encode(value),
    loop_fence.monotonic_ms() + child_write_budget_ms,
  )
  |> result.map_error(storage_error)
  |> result.replace(value)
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

fn json_entries(
  storage: Storage,
  dir: String,
) -> Result(List(Entry), StoreError) {
  use entries <- result.map(
    storage.list(dir) |> result.map_error(storage_error),
  )
  list.filter(entries, fn(entry) {
    !entry.is_dir && string.ends_with(entry.path, ".json")
  })
}

fn list_paths(
  storage: Storage,
  paths: Result(List(ReadTarget), StoreError),
  decoder: Decoder(a),
) -> #(Result(List(a), StoreError), Int) {
  case paths {
    Error(error) -> #(Error(error), 0)
    Ok(paths) -> {
      let #(items, skipped, missing_version) =
        paths
        |> port.map_reads(fn(target) {
          let #(path, object, version) = case target {
            Listed(entry) -> #(entry.path, storage.read_listed(entry), False)
            Version(path) -> #(path, storage.read_object(path), True)
          }
          let decoded =
            object
            |> result.map_error(storage_error)
            |> result.try(fn(object) { decode_object(object.bytes, decoder) })
          #(path, decoded, version)
        })
        |> list.fold(#([], 0, False), fn(acc, item) {
          case item {
            #(_, Ok(item), _) -> #([item, ..acc.0], acc.1, acc.2)
            #(_, Error(NotFound), False) -> acc
            #(_, Error(NotFound), True) -> #(acc.0, acc.1, True)
            #(path, Error(error), _) -> {
              logging.log(
                logging.Warning,
                "skipping unreadable store file "
                  <> path
                  <> ": "
                  <> string.inspect(error),
              )
              #(acc.0, acc.1 + 1, acc.2)
            }
          }
        })
      case missing_version {
        True -> #(Error(IoError(missing_version_error)), skipped)
        False -> #(Ok(list.reverse(items)), skipped)
      }
    }
  }
}

fn list_children(
  storage: Storage,
  directory: String,
  loop_id: String,
  decoder: Decoder(a),
) -> Result(List(a), StoreError) {
  use path <- result.try(loop_path(loop_id))
  let refresh = fn() {
    case read_root(storage, path) {
      Ok(#(root, _)) -> Ok(Some(root))
      Error(NotFound) -> Ok(None)
      Error(error) -> Error(error)
    }
  }
  use root <- result.try(refresh())
  retry_missing_version(root, refresh, snapshot_retries, fn(root) {
    read_children(storage, directory <> "/" <> loop_id, root, decoder)
  })
}

fn read_children(
  storage: Storage,
  directory: String,
  root: Option(loop_fence.Root),
  decoder: Decoder(a),
) -> Result(List(a), StoreError) {
  let paths = {
    let from_root = case root {
      Some(root) ->
        dict.filter(root.children, fn(path, _) {
          string.starts_with(path, directory <> "/")
        })
        |> dict.map_values(fn(_, version) { Version(version) })
      None -> dict.new()
    }
    use children <- result.map(case root {
      Some(root) if root.legacy_children_imported -> Ok(from_root)
      _ -> {
        use legacy <- result.map(json_entries(storage, directory))
        let legacy =
          list.map(legacy, fn(entry) { #(entry.path, Listed(entry)) })
          |> dict.from_list
        dict.merge(legacy, from_root)
      }
    })
    children
    |> dict.to_list
    |> list.sort(fn(a, b) { string.compare(a.0, b.0) })
    |> list.map(fn(entry) { entry.1 })
  }
  list_paths(storage, paths, decoder).0
}

pub fn get_loop_snapshot(
  store: Store,
  id: String,
) -> Result(LoopSnapshot, StoreError) {
  use path <- result.try(loop_path(id))
  use object <- result.try(
    store.storage.read_object(path) |> result.map_error(storage_error),
  )
  use root <- result.map(decode_object(object.bytes, loop_fence.decoder()))
  LoopSnapshot(id, root)
}

pub fn snapshot_loop(snapshot: LoopSnapshot) -> Loop {
  snapshot.root.loop
}

/// Return the snapshot that supplied every child, since a reclaimed version
/// can require restarting the read with a newer root.
pub fn snapshot_children(
  store: Store,
  snapshot: LoopSnapshot,
) -> Result(#(LoopSnapshot, LoopChildren), StoreError) {
  retry_missing_version(
    snapshot,
    fn() { get_loop_snapshot(store, snapshot.id) },
    snapshot_retries,
    fn(snapshot) {
      read_snapshot_children(store, snapshot)
      |> result.map(fn(children) { #(snapshot, children) })
    },
  )
}

fn retry_missing_version(
  snapshot: a,
  refresh: fn() -> Result(a, StoreError),
  remaining: Int,
  read: fn(a) -> Result(b, StoreError),
) -> Result(b, StoreError) {
  case read(snapshot) {
    Error(IoError(reason)) if reason == missing_version_error && remaining > 0 -> {
      use fresh <- result.try(refresh())
      case fresh == snapshot {
        True -> Error(IoError(reason))
        False -> retry_missing_version(fresh, refresh, remaining - 1, read)
      }
    }
    outcome -> outcome
  }
}

fn read_snapshot_children(
  store: Store,
  snapshot: LoopSnapshot,
) -> Result(LoopChildren, StoreError) {
  let id = snapshot.id
  let root = Some(snapshot.root)
  let storage = store.storage
  use signals <- result.try(read_children(
    storage,
    "signals/" <> id,
    root,
    model.signal_decoder(),
  ))
  use suggestions <- result.try(read_children(
    storage,
    "suggestions/" <> id,
    root,
    model.suggestion_decoder(),
  ))
  use solutions <- result.try(read_children(
    storage,
    "solutions/" <> id,
    root,
    model.solution_decoder(),
  ))
  use runs <- result.try(read_children(
    storage,
    "runs/" <> id,
    root,
    model.build_run_decoder(),
  ))
  use reflections <- result.map(read_children(
    storage,
    "reflections/" <> id,
    root,
    model.reflection_decoder(),
  ))
  LoopChildren(signals:, suggestions:, solutions:, runs:, reflections:)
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

@external(erlang, "open_loop_store_ffi", "new")
fn new_shared_state(skipped: Int) -> SharedState

@external(erlang, "open_loop_store_ffi", "probe")
fn probe(state: SharedState, ttl_ms: Int, check: fn() -> Bool) -> Bool

@external(erlang, "open_loop_store_ffi", "skipped")
fn skipped_records(state: SharedState) -> Int

@external(erlang, "open_loop_store_ffi", "set_skipped")
fn set_skipped_records(state: SharedState, skipped: Int) -> Nil

@external(erlang, "open_loop_store_ffi", "mark_scan_failed")
fn mark_scan_failed(state: SharedState) -> Nil

pub fn put_signal(store: Store, signal: Signal) -> Result(Signal, StoreError) {
  write_child(
    store,
    "signals",
    signal.loop_id,
    signal.id,
    signal,
    model.signal_to_json,
  )
}

pub fn list_signals(
  store: Store,
  loop_id: String,
) -> Result(List(Signal), StoreError) {
  list_children(store.storage, "signals", loop_id, model.signal_decoder())
}

pub fn put_suggestion(
  store: Store,
  suggestion: Suggestion,
) -> Result(Suggestion, StoreError) {
  write_child(
    store,
    "suggestions",
    suggestion.loop_id,
    suggestion.id,
    suggestion,
    model.suggestion_to_json,
  )
}

pub fn list_suggestions(
  store: Store,
  loop_id: String,
) -> Result(List(Suggestion), StoreError) {
  list_children(
    store.storage,
    "suggestions",
    loop_id,
    model.suggestion_decoder(),
  )
}

pub fn put_solution(
  store: Store,
  solution: Solution,
) -> Result(Solution, StoreError) {
  write_child(
    store,
    "solutions",
    solution.loop_id,
    solution.id,
    solution,
    model.solution_to_json,
  )
}

pub fn list_solutions(
  store: Store,
  loop_id: String,
) -> Result(List(Solution), StoreError) {
  list_children(store.storage, "solutions", loop_id, model.solution_decoder())
}

pub fn put_run(store: Store, run: BuildRun) -> Result(BuildRun, StoreError) {
  write_child(store, "runs", run.loop_id, run.id, run, model.build_run_to_json)
}

pub fn list_runs(
  store: Store,
  loop_id: String,
) -> Result(List(BuildRun), StoreError) {
  list_children(store.storage, "runs", loop_id, model.build_run_decoder())
}

pub fn put_reflection(
  store: Store,
  reflection: Reflection,
) -> Result(Reflection, StoreError) {
  write_child(
    store,
    "reflections",
    reflection.loop_id,
    reflection.id,
    reflection,
    model.reflection_to_json,
  )
}

pub fn list_reflections(
  store: Store,
  loop_id: String,
) -> Result(List(Reflection), StoreError) {
  list_children(
    store.storage,
    "reflections",
    loop_id,
    model.reflection_decoder(),
  )
}
