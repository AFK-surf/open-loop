//// Supervised OTP registry managing per-loop Worker actors via `factory_supervisor`.
////
//// Responsibilities:
////   1. Autonomous loop boot: all persisted active loops with `cadence_ms > 0` are
////      automatically started (both on initial server boot and after a `RestForOne` restart).
////      Persistent Monoid Chats survive restarts, so `Building` loops remain ready for `run_report_pr`.
////   2. On-demand worker lookup/spawn under `factory_supervisor` (only for loops that
////      actually exist in `store`, never spawning unbounded actors for bogus IDs).
////   3. Supervised crash recovery for autonomous workers: if a worker exits abnormally
////      for an active autonomous loop, schedules a delayed respawn so 24/7 loops never stop.

import gleam/dict.{type Dict}
import gleam/erlang/process.{type Pid, type Subject}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/otp/factory_supervisor
import gleam/otp/supervision
import gleam/result
import gleam/string
import logging
import open_loop/broker/lease
import open_loop/broker/port as broker
import open_loop/events
import open_loop/model
import open_loop/store
import open_loop/worker.{type RuntimeDeps, type Worker, type WorkerError}

pub type WorkerSupName =
  process.Name(factory_supervisor.Message(worker.StartArgs, Worker))

pub opaque type Registry {
  Registry(subject: Subject(Message), broker: broker.Broker)
}

pub opaque type Message {
  GetOrStart(loop_id: String, reply: Subject(Result(Worker, WorkerError)))
  BootAutonomous
  Discover(loop_id: String)
  YieldLease(loop_id: String)
  RespawnLoop(loop_id: String)
  WorkerDown(process.Down)
}

type State {
  State(
    deps: RuntimeDeps,
    broker: broker.Broker,
    scan_ms: Int,
    yielded: Dict(String, Int),
    worker_sup: WorkerSupName,
    self: Subject(Message),
    workers: Dict(String, #(Pid, Worker, Option(lease.Lease))),
    by_pid: Dict(Pid, String),
  )
}

pub fn from_name(name: process.Name(Message)) -> Registry {
  from_name_with_broker(name, broker.local())
}

pub fn from_name_with_broker(
  name: process.Name(Message),
  broker: broker.Broker,
) -> Registry {
  Registry(subject: process.named_subject(name), broker:)
}

pub fn worker_supervisor_spec(
  name: WorkerSupName,
) -> supervision.ChildSpecification(
  factory_supervisor.Supervisor(worker.StartArgs, Worker),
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
  broker: broker.Broker,
  scan_ms: Int,
) -> Result(actor.Started(Registry), actor.StartError) {
  let builder =
    actor.new_with_initialiser(5000, fn(self) {
      // Wake autonomous loops once the sibling worker_factory_supervisor has started under RestForOne.
      let _ = process.send_after(self, 50, BootAutonomous)
      case broker.mode {
        "redis" -> {
          let _ =
            broker.subscribe(broker, "loop.lease.yield", fn(payload) {
              case string.split_once(payload, ":") {
                Ok(#(sender, loop_id)) if sender != broker.instance_id ->
                  process.send(self, YieldLease(loop_id))
                _ -> Nil
              }
            })
          events.subscribe(deps.hub, process.self(), fn(delivery) {
            let event = delivery.event
            case event.kind {
              "loop.created" | "loop.updated" | "loop.resumed" ->
                process.send(self, Discover(event.loop_id))
              _ -> Nil
            }
          })
        }
        _ -> Nil
      }
      let selector =
        process.new_selector()
        |> process.select(self)
        |> process.select_monitors(WorkerDown)
      let handle = case name {
        Some(n) -> from_name_with_broker(n, broker)
        None -> Registry(subject: self, broker:)
      }
      actor.initialised(State(
        deps:,
        broker:,
        scan_ms:,
        yielded: dict.new(),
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
  start_with_name(deps, worker_sup, None, broker.local(), 5000)
}

pub fn supervised(
  deps: RuntimeDeps,
  worker_sup: WorkerSupName,
  name: process.Name(Message),
) -> supervision.ChildSpecification(Registry) {
  supervised_with_broker(deps, worker_sup, name, broker.local(), 5000)
}

pub fn supervised_with_broker(
  deps: RuntimeDeps,
  worker_sup: WorkerSupName,
  name: process.Name(Message),
  broker: broker.Broker,
  scan_ms: Int,
) -> supervision.ChildSpecification(Registry) {
  supervision.worker(fn() {
    start_with_name(deps, worker_sup, Some(name), broker, scan_ms)
  })
}

pub fn discover(registry: Registry, loop_id: String) -> Nil {
  case registry.broker.mode {
    "redis" -> process.send(registry.subject, Discover(loop_id))
    _ -> {
      let _ = worker_for(registry, loop_id)
      Nil
    }
  }
}

pub fn worker_for(
  registry: Registry,
  loop_id: String,
) -> Result(Worker, WorkerError) {
  case registry.broker.mode {
    "redis" ->
      request_worker(
        registry,
        loop_id,
        broker.monotonic_ms() + lease.ttl_ms + 2000,
      )
    _ -> process.call(registry.subject, 5000, GetOrStart(loop_id:, reply: _))
  }
}

/// The owner finishes its current actor message and releases before another
/// replica runs the request. Redis pub/sub accelerates handoff; TTL bounds it
/// when the incumbent has crashed.
fn request_worker(
  registry: Registry,
  loop_id: String,
  deadline: Int,
) -> Result(Worker, WorkerError) {
  let reply = process.new_subject()
  process.send(registry.subject, GetOrStart(loop_id:, reply:))
  case process.receive(reply, 5000) {
    Ok(Error(worker.WorkerBusy)) ->
      case broker.monotonic_ms() < deadline {
        True -> {
          broker.publish_async(
            registry.broker,
            "loop.lease.yield",
            registry.broker.instance_id <> ":" <> loop_id,
          )
          process.sleep(125)
          request_worker(registry, loop_id, deadline)
        }
        False -> Error(worker.WorkerBusy)
      }
    Ok(result) -> result
    Error(_) -> Error(worker.WorkerInternal("loop registry timed out"))
  }
}

fn handle(state: State, msg: Message) -> actor.Next(State, Message) {
  case msg {
    GetOrStart(loop_id, reply) -> {
      let #(next_state, res) = ensure_worker(state, loop_id)
      process.send(reply, res)
      actor.continue(next_state)
    }
    BootAutonomous -> {
      case state.broker.mode {
        "redis" -> {
          // List outside the registry so S3 discovery cannot block API lookup.
          let self = state.self
          let deps = state.deps
          let interval = state.scan_ms
          let _ =
            process.spawn_unlinked(fn() {
              case store.list_loops(deps.store) {
                Ok(loops) ->
                  list.each(loops, fn(loop) {
                    case model.is_autonomous_active(loop) {
                      True -> process.send(self, Discover(loop.id))
                      False -> Nil
                    }
                  })
                Error(err) -> log_discovery_error(err)
              }
              let _ = process.send_after(self, interval, BootAutonomous)
              Nil
            })
          let now = broker.monotonic_ms()
          actor.continue(
            State(
              ..state,
              yielded: dict.filter(state.yielded, fn(_, until) { until > now }),
            ),
          )
        }
        _ -> {
          let next = case store.list_loops(state.deps.store) {
            Ok(loops) ->
              list.fold(loops, state, fn(acc, loop) {
                case model.is_autonomous_active(loop) {
                  True -> ensure_worker(acc, loop.id).0
                  False -> acc
                }
              })
            Error(err) -> {
              log_discovery_error(err)
              state
            }
          }
          actor.continue(next)
        }
      }
    }
    YieldLease(loop_id) -> {
      case dict.get(state.workers, loop_id) {
        Ok(#(_, w, Some(_))) -> {
          worker.yield_lease(w)
          let yielded =
            dict.insert(
              state.yielded,
              loop_id,
              broker.monotonic_ms() + int.max(state.scan_ms, 1000),
            )
          actor.continue(State(..state, yielded:))
        }
        _ -> actor.continue(state)
      }
    }
    Discover(loop_id) | RespawnLoop(loop_id) ->
      case
        dict.has_key(state.workers, loop_id)
        || dict.has_key(state.yielded, loop_id)
      {
        True -> actor.continue(state)
        False ->
          case store.get_loop(state.deps.store, loop_id) {
            Ok(loop) ->
              case model.is_autonomous_active(loop) {
                True -> actor.continue(start_worker(state, loop_id).0)
                False -> actor.continue(state)
              }
            Error(_) -> actor.continue(state)
          }
      }
    WorkerDown(process.ProcessDown(pid:, reason:, ..)) ->
      case dict.get(state.by_pid, pid) {
        Ok(loop_id) -> {
          case dict.get(state.workers, loop_id) {
            Ok(#(_, _, Some(held))) -> {
              let _ = lease.release(state.broker, held)
              Nil
            }
            _ -> Nil
          }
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

fn log_discovery_error(err: store.StoreError) -> Nil {
  logging.log(
    logging.Warning,
    "boot_autonomous skipped: " <> string.inspect(err),
  )
}

fn ensure_worker(
  state: State,
  loop_id: String,
) -> #(State, Result(Worker, WorkerError)) {
  case dict.get(state.workers, loop_id) {
    Ok(#(_, w, _)) -> #(state, Ok(w))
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
        Ok(_) -> start_worker(state, loop_id)
      }
  }
}

fn start_worker(
  state: State,
  loop_id: String,
) -> #(State, Result(Worker, WorkerError)) {
  let acquired = case state.broker.mode {
    "redis" ->
      case lease.acquire(state.broker, loop_id, lease.ttl_ms) {
        Ok(lease.Acquired(held)) -> Ok(Some(held))
        Ok(lease.Busy) -> Error(worker.WorkerBusy)
        Error(err) -> Error(worker.WorkerInternal(err))
      }
    _ -> Ok(None)
  }
  case acquired {
    Error(err) -> #(state, Error(err))
    Ok(held) -> {
      let sup = factory_supervisor.get_by_name(state.worker_sup)
      let coordination = option.map(held, fn(held) { #(state.broker, held) })
      let claimed = case coordination {
        None -> Ok(state.deps.store)
        Some(#(broker, held)) ->
          store.claim_loop(state.deps.store, loop_id, lease.token(held), fn() {
            lease.owns(broker, held)
          })
          |> result.map_error(fn(error) {
            worker.WorkerInternal(
              "failed to fence loop ownership: " <> string.inspect(error),
            )
          })
      }
      let started = {
        use scoped <- result.try(claimed)
        factory_supervisor.start_child(
          sup,
          worker.StartArgs(
            loop_id,
            worker.RuntimeDeps(..state.deps, store: scoped),
            coordination,
          ),
        )
        |> result.map_error(fn(error) {
          worker.WorkerInternal(
            "failed to start loop worker: " <> string.inspect(error),
          )
        })
      }
      case started {
        Ok(started) -> {
          let _ = process.monitor(started.pid)
          let workers =
            dict.insert(state.workers, loop_id, #(
              started.pid,
              started.data,
              held,
            ))
          let by_pid = dict.insert(state.by_pid, started.pid, loop_id)
          #(State(..state, workers:, by_pid:), Ok(started.data))
        }
        Error(err) -> {
          let _ = option.map(held, lease.release(state.broker, _))
          #(state, Error(err))
        }
      }
    }
  }
}
