//// Supervised OTP registry managing per-loop Worker actors via `factory_supervisor`.
////
//// Responsibilities:
////   1. Startup reconciliation: any loop left in `Building` from a prior crash/SIGTERM
////      has its interrupted sandbox torn down and transitions cleanly via `BuildFailed`.
////   2. On-demand worker lookup/spawn under `factory_supervisor` (only for loops that
////      actually exist in `store`, never spawning unbounded actors for bogus IDs).
////   3. Automatic cleanup when a worker stops (e.g. on `Converged`) or crashes.

import gleam/dict.{type Dict}
import gleam/erlang/process.{type Pid, type Subject}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/otp/factory_supervisor
import gleam/otp/supervision
import gleam/string
import logging
import open_loop/model.{BuildFailed, BuildRun, Building, Loop}
import open_loop/store
import open_loop/worker.{type RuntimeDeps, type Worker, type WorkerError}

pub type WorkerSupName =
  process.Name(factory_supervisor.Message(#(String, RuntimeDeps), Worker))

pub opaque type Registry {
  Registry(subject: Subject(Message))
}

pub opaque type Message {
  GetOrStart(loop_id: String, reply: Subject(Result(Worker, WorkerError)))
  WorkerDown(process.Down)
}

type State {
  State(
    deps: RuntimeDeps,
    worker_sup: WorkerSupName,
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
      let _ =
        process.spawn_unlinked(fn() { reconcile_interrupted_builds(deps) })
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
    GetOrStart(loop_id, reply) ->
      case dict.get(state.workers, loop_id) {
        Ok(#(_, w)) -> {
          process.send(reply, Ok(w))
          actor.continue(state)
        }
        Error(_) ->
          case store.get_loop(state.deps.store, loop_id) {
            Error(store.NotFound) -> {
              process.send(
                reply,
                Error(worker.WorkerNotFound("loop not found")),
              )
              actor.continue(state)
            }
            Error(store.InvalidId(id)) -> {
              process.send(
                reply,
                Error(worker.WorkerInvalid("invalid identifier: " <> id)),
              )
              actor.continue(state)
            }
            Error(err) -> {
              process.send(
                reply,
                Error(worker.WorkerInternal(
                  "storage error: " <> string.inspect(err),
                )),
              )
              actor.continue(state)
            }
            Ok(_) -> {
              let sup = factory_supervisor.get_by_name(state.worker_sup)
              case factory_supervisor.start_child(sup, #(loop_id, state.deps)) {
                Ok(started) -> {
                  let _ = process.monitor(started.pid)
                  let next_workers =
                    dict.insert(state.workers, loop_id, #(
                      started.pid,
                      started.data,
                    ))
                  let next_by_pid =
                    dict.insert(state.by_pid, started.pid, loop_id)
                  process.send(reply, Ok(started.data))
                  actor.continue(
                    State(..state, workers: next_workers, by_pid: next_by_pid),
                  )
                }
                Error(err) -> {
                  process.send(
                    reply,
                    Error(worker.WorkerInternal(
                      "failed to start loop worker: " <> string.inspect(err),
                    )),
                  )
                  actor.continue(state)
                }
              }
            }
          }
      }
    WorkerDown(process.ProcessDown(pid:, ..)) ->
      case dict.get(state.by_pid, pid) {
        Ok(loop_id) ->
          actor.continue(
            State(
              ..state,
              workers: dict.delete(state.workers, loop_id),
              by_pid: dict.delete(state.by_pid, pid),
            ),
          )
        Error(_) -> actor.continue(state)
      }
    WorkerDown(process.PortDown(..)) -> actor.continue(state)
  }
}

/// Reconcile any loops left in `Building` on disk after a server restart or crash:
/// tear down orphaned sandboxes best-effort, mark running BuildRuns as `interrupted`,
/// and transition the loop cleanly back to `Observing` via `BuildFailed`.
pub fn reconcile_interrupted_builds(deps: RuntimeDeps) -> Nil {
  let now = now_ms()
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
          Loop(stage: Building, ..) -> {
            case store.list_runs(deps.store, loop.id) {
              Ok(runs) ->
                runs
                |> list.filter(fn(r) { r.status == "running" })
                |> list.each(fn(r) {
                  let interrupted =
                    BuildRun(
                      ..r,
                      status: "interrupted",
                      test_summary: "interrupted by server restart",
                      finished_at_ms: Some(now),
                    )
                  case store.put_run(deps.store, interrupted) {
                    Ok(_) -> Nil
                    Error(err) ->
                      logging.log(
                        logging.Warning,
                        "reconcile put_run failed for "
                          <> r.id
                          <> ": "
                          <> string.inspect(err),
                      )
                  }
                  case deps.resolve_sandbox(loop) {
                    Ok(provider) -> {
                      let handle = provider.handle_for_name(r.sandbox_name)
                      let _ =
                        process.spawn_unlinked(fn() {
                          let _ = provider.teardown(handle)
                          Nil
                        })
                      Nil
                    }
                    Error(_) -> Nil
                  }
                })
              Error(_) -> Nil
            }
            case
              model.transition(
                loop,
                BuildFailed("interrupted by server restart"),
                now,
              )
            {
              Ok(recovered) ->
                case store.put_loop(deps.store, recovered) {
                  Ok(_) ->
                    logging.log(
                      logging.Info,
                      "reconciled interrupted Building loop " <> loop.id,
                    )
                  Error(err) ->
                    logging.log(
                      logging.Warning,
                      "reconcile put_loop failed for "
                        <> loop.id
                        <> ": "
                        <> string.inspect(err),
                    )
                }
              Error(_) -> Nil
            }
          }
          _ -> Nil
        }
      })
  }
}

@external(erlang, "open_loop_ffi", "now_ms")
fn now_ms() -> Int
