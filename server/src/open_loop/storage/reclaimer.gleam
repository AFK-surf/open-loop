//// Reclaim only old, unreachable objects owned by one Loop. The Loop CAS
//// fences deletion from every publisher, including one that timed out.

import gleam/dict.{type Dict}
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/order
import gleam/otp/actor
import gleam/otp/supervision
import gleam/result
import gleam/set
import gleam/string
import logging
import open_loop/storage/loop_fence
import open_loop/storage/port.{type Entry, type Storage, type StorageError}
import open_loop/store

const sweep_interval_ms = 60_000

const work_interval_ms = 250

const delete_batch_size = 32

const audit_per_sweep = 16

type Stamp {
  Etag(String)
  Local(mtime: Int, size: Int)
  Missing
}

type Candidate {
  Candidate(id: String, stamp: Stamp)
}

type Checked {
  Checked(stamp: Stamp, next_due: Option(Int), legacy_done: Bool)
}

pub opaque type Plan {
  Plan(id: String, checked: Checked, paths: List(String))
}

type State {
  State(
    checked: Dict(String, Checked),
    candidates: List(Candidate),
    pending: Option(Plan),
    audit_after: String,
    reported_missing: Bool,
    scan_after: Int,
  )
}

pub fn supervised(storage: Storage) -> supervision.ChildSpecification(Nil) {
  supervision.worker(fn() {
    start_worker(fn() {
      process.sleep(sweep_interval_ms)
      worker(
        storage,
        State(dict.new(), [], None, "", False, loop_fence.monotonic_ms()),
        sweep_interval_ms,
      )
    })
  })
}

@external(erlang, "open_loop_reclaimer_ffi", "start")
fn start_worker(run: fn() -> Nil) -> actor.StartResult(Nil)

@external(erlang, "open_loop_ffi", "now_ms")
fn now_ms() -> Int

fn worker(storage: Storage, state: State, backoff: Int) -> Nil {
  case step(storage, state, now_ms()) {
    #(next, Ok(delay)) -> {
      process.sleep(delay)
      worker(storage, next, sweep_interval_ms)
    }
    #(next, Error(_)) -> {
      process.sleep(backoff)
      worker(storage, next, int.min(backoff * 2, 15 * sweep_interval_ms))
    }
  }
}

fn step(
  storage: Storage,
  state: State,
  now: Int,
) -> #(State, Result(Int, StorageError)) {
  case state.pending, state.candidates {
    Some(plan), _ -> {
      case delete_batch(storage, plan) {
        Ok(#(Plan(paths: [], ..), _)) -> #(
          State(
            ..state,
            pending: None,
            checked: dict.insert(state.checked, plan.id, plan.checked),
          ),
          Ok(work_interval_ms),
        )
        Ok(#(remaining, _)) -> #(
          State(..state, pending: Some(remaining)),
          Ok(work_interval_ms),
        )
        Error(error) -> #(state, Error(error))
      }
    }
    None, [candidate, ..rest] -> {
      let next = State(..state, candidates: rest)
      let legacy_done = case dict.get(state.checked, candidate.id) {
        Ok(checked) -> checked.legacy_done
        Error(_) -> False
      }
      case prepare(storage, candidate, now, legacy_done) {
        Ok(Some(plan)) -> #(
          State(..next, pending: Some(plan)),
          Ok(work_interval_ms),
        )
        Ok(None) -> {
          case state.reported_missing {
            True -> Nil
            False ->
              logging.log(
                logging.Warning,
                "storage reclamation skipped a version directory without a Loop root",
              )
          }
          #(
            State(
              ..next,
              reported_missing: True,
              checked: dict.insert(
                next.checked,
                candidate.id,
                Checked(Missing, None, False),
              ),
            ),
            Ok(work_interval_ms),
          )
        }
        Error(port.PreconditionFailed) -> #(next, Ok(work_interval_ms))
        Error(error) -> #(next, Error(error))
      }
    }
    None, [] -> {
      let until_scan = state.scan_after - loop_fence.monotonic_ms()
      case until_scan > 0 {
        True -> #(state, Ok(until_scan))
        False ->
          case discover(storage, state, now) {
            Ok(next) -> {
              let delay = case next.candidates {
                [] -> sweep_interval_ms
                _ -> work_interval_ms
              }
              #(next, Ok(delay))
            }
            Error(error) -> #(state, Error(error))
          }
      }
    }
  }
}

fn discover(
  storage: Storage,
  state: State,
  now: Int,
) -> Result(State, StorageError) {
  use roots <- result.try(storage.list("loops"))
  use versions <- result.map(storage.list("loop_versions"))
  let roots =
    dict.from_list(list.map(roots, fn(entry) { #(entry.path, stamp(entry)) }))
  let all =
    list.filter_map(versions, fn(entry) {
      let id = string.remove_prefix(entry.path, "loop_versions/")
      case entry.is_dir && store.valid_id(id) {
        True ->
          Ok(Candidate(
            id:,
            stamp: dict.get(roots, root_path(id)) |> result.unwrap(Missing),
          ))
        False -> Error(Nil)
      }
    })
    |> list.sort(fn(a, b) { string.compare(a.id, b.id) })
  let #(dirty, clean) =
    list.partition(all, fn(candidate) {
      case dict.get(state.checked, candidate.id) {
        Ok(Checked(stamp, due, _)) if stamp == candidate.stamp ->
          case due {
            Some(deadline) -> now >= deadline
            None -> False
          }
        _ -> True
      }
    })
  // A failed CAS can create an orphan without changing the root ETag.
  // A small rotating audit covers these writes without rescanning every Loop.
  let #(past, upcoming) =
    list.partition(clean, fn(candidate) {
      string.compare(candidate.id, state.audit_after) != order.Gt
    })
  let audited = list.take(list.append(upcoming, past), audit_per_sweep)
  let audit_after = case list.last(audited) {
    Ok(last) -> last.id
    Error(_) -> state.audit_after
  }
  let ids = set.from_list(list.map(all, fn(candidate) { candidate.id }))
  State(
    checked: dict.filter(state.checked, fn(id, _) { set.contains(ids, id) }),
    candidates: list.append(dirty, audited),
    pending: None,
    audit_after:,
    reported_missing: False,
    scan_after: loop_fence.monotonic_ms() + sweep_interval_ms,
  )
}

fn stamp(entry: Entry) -> Stamp {
  case entry.etag {
    Some(etag) -> Etag(etag)
    // Local timestamps are only a hint for skipping work. The rotating audit
    // also covers writes of the same size in the same filesystem clock tick.
    None -> Local(entry.mtime_ms, entry.size)
  }
}

fn root_path(id: String) -> String {
  "loops/" <> id <> ".json"
}

/// Begin one Loop's sweep using an explicit wall-clock time for object age.
pub fn plan_loop(
  storage: Storage,
  id: String,
  now: Int,
) -> Result(Option(Plan), StorageError) {
  prepare(storage, Candidate(id, Missing), now, False)
}

fn prepare(
  storage: Storage,
  candidate: Candidate,
  now: Int,
  legacy_done: Bool,
) -> Result(Option(Plan), StorageError) {
  let id = candidate.id
  use _ <- result.try(case store.valid_id(id) {
    True -> Ok(Nil)
    False -> Error(port.InvalidPath(id))
  })
  // Read the root after the listing. read() uses the validated GET path,
  // never the root listing's snapshot or an unvalidated cache hit.
  use versions <- result.try(storage.list(loop_fence.version_directory(id)))
  case loop_fence.read(storage, root_path(id)) {
    Error(port.NotFound) -> Ok(None)
    Error(error) -> Error(error)
    Ok(#(root, etag)) -> {
      use _ <- result.try(case root.loop.id == id {
        True -> Ok(Nil)
        False -> Error(port.IoError("Loop identifier does not match its key"))
      })
      let reachable = set.from_list(dict.values(root.children))
      let orphans =
        list.filter(versions, fn(entry) {
          !entry.is_dir
          && string.ends_with(entry.path, ".json")
          && entry.mtime_ms > 0
          && !set.contains(reachable, entry.path)
        })
      let grace = loop_fence.reclamation_grace_ms()
      let #(expired, young) =
        list.partition(orphans, fn(entry) { entry.mtime_ms < now - grace })
      let next_due =
        list.fold(young, None, fn(due, entry) {
          let expires = entry.mtime_ms + grace + 1
          Some(case due {
            Some(prior) -> int.min(prior, expires)
            None -> expires
          })
        })
      use #(legacy, legacy_done) <- result.try(legacy_plan(
        storage,
        id,
        root,
        versions,
        legacy_done,
      ))
      use etag <- result.map(case expired {
        [] -> Ok(etag)
        _ -> loop_fence.fence_reclamation(storage, root_path(id), root, etag)
      })
      let current_stamp = case storage.mode {
        "local" -> candidate.stamp
        _ -> Etag(etag)
      }
      Some(Plan(
        id:,
        checked: Checked(current_stamp, next_due, legacy_done),
        paths: list.append(list.map(expired, fn(entry) { entry.path }), legacy),
      ))
    }
  }
}

fn legacy_plan(
  storage: Storage,
  id: String,
  root: loop_fence.Root,
  versions: List(Entry),
  legacy_done: Bool,
) -> Result(#(List(String), Bool), StorageError) {
  case root.legacy_children_imported, legacy_done {
    False, _ -> Ok(#([], False))
    True, True -> Ok(#([], True))
    True, False -> {
      let existing =
        versions
        |> list.filter(fn(entry) { !entry.is_dir })
        |> list.map(fn(entry) { entry.path })
        |> set.from_list
      use entries <- result.map(
        list.try_map(store.child_directories, fn(directory) {
          storage.list(directory <> "/" <> id)
        }),
      )
      entries
      |> list.flatten
      |> list.fold(#([], True), fn(acc, entry) {
        case entry.is_dir, dict.get(root.children, entry.path) {
          False, Ok(version) ->
            case set.contains(existing, version) {
              True -> #([entry.path, ..acc.0], acc.1)
              False -> #(acc.0, False)
            }
          _, _ -> acc
        }
      })
    }
  }
}

/// Continue this Loop's fenced plan with a bounded number of deletes.
pub fn delete_batch(
  storage: Storage,
  plan: Plan,
) -> Result(#(Plan, Int), StorageError) {
  let #(batch, remaining) = list.split(plan.paths, delete_batch_size)
  use _ <- result.map(
    list.try_each(batch, fn(path) {
      case storage.delete(path) {
        Ok(_) | Error(port.NotFound) -> Ok(Nil)
        Error(error) -> Error(error)
      }
    }),
  )
  #(Plan(..plan, paths: remaining), list.length(batch))
}
