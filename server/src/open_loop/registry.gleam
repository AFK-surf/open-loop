//// Supervised OTP registry managing per-loop Worker actors via `factory_supervisor`.
////
//// Responsibilities:
////   1. Startup/restart reconciliation & autonomous loop boot: any loop left in `Building`
////      is recovered cleanly, and all persisted active loops with `cadence_ms > 0` are
////      automatically started (both on initial server boot and after a `RestForOne` restart).
////   2. On-demand worker lookup/spawn under `factory_supervisor` (only for loops that
////      actually exist in `store`, never spawning unbounded actors for bogus IDs).
////   3. Supervised crash recovery for autonomous workers: if a worker exits abnormally
////      for an active autonomous loop, schedules a delayed respawn so 24/7 loops never stop.

import gleam/dict.{type Dict}
import gleam/erlang/process.{type Pid, type Subject}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/otp/factory_supervisor
import gleam/otp/supervision
import gleam/string
import logging
import open_loop/model.{Building, Loop}
import open_loop/store
import open_loop/worker.{type RuntimeDeps, type Worker, type WorkerError}

pub type WorkerSupName =
  process.Name(factory_supervisor.Message(#(String, RuntimeDeps), Worker))

pub opaque type Registry {
  Registry(subject: Subject(Message))
}

pub opaque type Message {
  GetOrStart(loop_id: String, reply: Subject(Result(Worker, WorkerError)))
  BootAutonomous
  RespawnLoop(loop_id: String)
  WorkerDown(process.Down)
}

type State {
  State(
    deps: RuntimeDeps,
    worker_sup: WorkerSupName,
    self: Subject(Message),
    workers: Dict(String, #(Pid, Worker)),
    by_pid: Dict(Pid, String),
  )
}

pub fn from_name(name: process.Name(Message)) -> Registry {
  Registry(subject: process.named_subject(name))
}

pub fn worker_supervisor_spec(
  name: WorkerSupName,
) -> supervision.ChildSpecification(
  factory_supervisor.Supervisor(#(String, RuntimeDeps), Worker),
) {
  factory_supervisor.worker_child(worker.start_supervised)
  |> factory_supervisor.named(name)
  |> factory_supervisor.restart_strategy(supervision.Temporary)
  |> factory_supervisor.supervised
}

fn start_with_name(
  deps: RuntimeDeps,
  worker_sup: WorkerSupName,
  name: Option(process.Name(Message)),
) -> Result(actor.Started(Registry), actor.StartError) {
  let builder =
    actor.new_with_initialiser(5000, fn(self) {
      // Reconcile interrupted builds off the init critical path, then wake autonomous loops
      // once the sibling worker_factory_supervisor has started under RestForOne.
      let _ =
        process.spawn_unlinked(fn() {
          reconcile_interrupted_builds(deps)
          let _ = process.send_after(self, 50, BootAutonomous)
          Nil
        })
      let selector =
        process.new_selector()
        |> process.select(self)
        |> process.select_monitors(WorkerDown)
      let handle = case name {
        Some(n) -> from_name(n)
        None -> Registry(subject: self)
      }
      actor.initialised(State(
        deps:,
        worker_sup:,
        self:,
        workers: dict.new(),
        by_pid: dict.new(),
      ))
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

pub fn start(
  deps: RuntimeDeps,
  worker_sup: WorkerSupName,
) -> Result(actor.Started(Registry), actor.StartError) {
  start_with_name(deps, worker_sup, None)
}

pub fn supervised(
  deps: RuntimeDeps,
  worker_sup: WorkerSupName,
  name: process.Name(Message),
) -> supervision.ChildSpecification(Registry) {
  supervision.worker(fn() { start_with_name(deps, worker_sup, Some(name)) })
}

pub fn worker_for(
  registry: Registry,
  loop_id: String,
) -> Result(Worker, WorkerError) {
  process.call(registry.subject, 5000, GetOrStart(loop_id:, reply: _))
}

fn handle(state: State, msg: Message) -> actor.Next(State, Message) {
  case msg {
    GetOrStart(loop_id, reply) -> {
      let #(next_state, res) = ensure_worker(state, loop_id)
      process.send(reply, res)
      actor.continue(next_state)
    }
    BootAutonomous -> {
      let next_state = case store.list_loops(state.deps.store) {
        Ok(loops) ->
          list.fold(loops, state, fn(acc, loop) {
            case model.is_autonomous_active(loop) {
              True -> {
                let #(st1, res) = ensure_worker(acc, loop.id)
                case res {
                  Ok(_) -> Nil
                  Error(err) ->
                    logging.log(
                      logging.Warning,
                      "boot_autonomous failed for "
                        <> loop.id
                        <> ": "
                        <> string.inspect(err),
                    )
                }
                st1
              }
              False -> acc
            }
          })
        Error(err) -> {
          logging.log(
            logging.Warning,
            "boot_autonomous skipped: " <> string.inspect(err),
          )
          state
        }
      }
      actor.continue(next_state)
    }
    RespawnLoop(loop_id) -> {
      let next_state = case store.get_loop(state.deps.store, loop_id) {
        Ok(loop) ->
          case model.is_autonomous_active(loop) {
            True -> {
              let #(st1, res) = ensure_worker(state, loop_id)
              case res {
                Ok(_) -> Nil
                Error(err) ->
                  logging.log(
                    logging.Warning,
                    "respawn_loop failed for "
                      <> loop_id
                      <> ": "
                      <> string.inspect(err),
                  )
              }
              st1
            }
            False -> state
          }
        Error(_) -> state
      }
      actor.continue(next_state)
    }
    WorkerDown(process.ProcessDown(pid:, reason:, ..)) ->
      case dict.get(state.by_pid, pid) {
        Ok(loop_id) -> {
          let cleaned =
            State(
              ..state,
              workers: dict.delete(state.workers, loop_id),
              by_pid: dict.delete(state.by_pid, pid),
            )
          case reason {
            process.Normal -> Nil
            other -> {
              logging.log(
                logging.Warning,
                "loop worker exited abnormally for "
                  <> loop_id
                  <> " ("
                  <> string.inspect(other)
                  <> "); scheduling respawn check",
              )
              let _ = process.send_after(state.self, 200, RespawnLoop(loop_id))
              Nil
            }
          }
          actor.continue(cleaned)
        }
        Error(_) -> actor.continue(state)
      }
    WorkerDown(process.PortDown(..)) -> actor.continue(state)
  }
}

fn ensure_worker(
  state: State,
  loop_id: String,
) -> #(State, Result(Worker, WorkerError)) {
  case dict.get(state.workers, loop_id) {
    Ok(#(_, w)) -> #(state, Ok(w))
    Error(_) ->
      case store.get_loop(state.deps.store, loop_id) {
        Error(store.NotFound) -> #(
          state,
          Error(worker.WorkerNotFound("loop not found")),
        )
        Error(store.InvalidId(id)) -> #(
          state,
          Error(worker.WorkerInvalid("invalid identifier: " <> id)),
        )
        Error(err) -> #(
          state,
          Error(worker.WorkerInternal("storage error: " <> string.inspect(err))),
        )
        Ok(_) -> {
          let sup = factory_supervisor.get_by_name(state.worker_sup)
          case factory_supervisor.start_child(sup, #(loop_id, state.deps)) {
            Ok(started) -> {
              let _ = process.monitor(started.pid)
              let next_workers =
                dict.insert(state.workers, loop_id, #(started.pid, started.data))
              let next_by_pid = dict.insert(state.by_pid, started.pid, loop_id)
              #(
                State(..state, workers: next_workers, by_pid: next_by_pid),
                Ok(started.data),
              )
            }
            Error(err) -> #(
              state,
              Error(worker.WorkerInternal(
                "failed to start loop worker: " <> string.inspect(err),
              )),
            )
          }
        }
      }
  }
}

/// Reconcile any loops left in `Building` on disk after a server restart or crash:
/// tear down orphaned sandboxes best-effort, mark running BuildRuns as `interrupted`,
/// and transition the loop cleanly back to `Observing` via `BuildFailed`.
pub fn reconcile_interrupted_builds(deps: RuntimeDeps) -> Nil {
  case store.list_loops(deps.store) {
    Error(err) ->
      logging.log(
        logging.Warning,
        "startup reconciliation skipped (list_loops error): "
          <> string.inspect(err),
      )
    Ok(loops) ->
      list.each(loops, fn(loop) {
        case loop {
          Loop(stage: Building, ..) ->
            worker.reconcile_building_loop(
              loop,
              deps,
              "interrupted by server restart",
            )
          _ -> Nil
        }
      })
  }
}
