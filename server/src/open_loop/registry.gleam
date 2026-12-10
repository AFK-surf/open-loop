//// Routes Loop requests and coalesces starts. Discovery and all I/O run outside the registry.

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
import open_loop/actor_call
import open_loop/broker/lease
import open_loop/broker/port as broker
import open_loop/events
import open_loop/model
import open_loop/storage/port as storage
import open_loop/store
import open_loop/worker.{type RuntimeDeps, type Worker, type WorkerError}

pub type WorkerSupName =
  process.Name(factory_supervisor.Message(worker.StartArgs, Worker))

pub opaque type Registry {
  Registry(subject: Subject(Message), deadline: Option(Int))
}

pub opaque type Message {
  GetOrStart(loop_id: String, demand: Bool, reply: Option(Reply))
  StartComplete(loop_id: String, pid: Pid, result: StartResult)
  BootAutonomous
  YieldLease(loop_id: String)
  ProcessDown(process.Down)
  Ping(Subject(Nil))
}

type Reply =
  Subject(Result(Worker, WorkerError))

type StartResult {
  Started(Pid, Worker)
  Skipped
  Failed(WorkerError)
}

type Entry {
  Starting(Pid, demand: Bool, waiters: List(Reply))
  Running(Pid, Worker)
  Yielding(Pid)
}

type State {
  State(
    deps: RuntimeDeps,
    broker: broker.Broker,
    scan_ms: Int,
    yielded: Dict(String, Int),
    worker_sup: WorkerSupName,
    self: Subject(Message),
    workers: Dict(String, Entry),
    by_pid: Dict(Pid, String),
  )
}

const retry_delay_ms = 125

// Lookup, fence and load the claimed snapshot, including the Redis round trips.
fn start_timeout_ms() -> Int {
  3 * storage.operation_timeout_ms + 8000
}

pub fn from_name(name: process.Name(Message)) -> Registry {
  from_name_with_broker(name, broker.local())
}

pub fn from_name_with_broker(
  name: process.Name(Message),
  _broker: broker.Broker,
) -> Registry {
  Registry(subject: process.named_subject(name), deadline: None)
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
                process.send(self, GetOrStart(event.loop_id, False, None))
              _ -> Nil
            }
          })
        }
        _ -> Nil
      }
      let selector =
        process.new_selector()
        |> process.select(self)
        |> process.select_monitors(ProcessDown)
      let handle = case name {
        Some(n) -> from_name_with_broker(n, broker)
        None -> Registry(subject: self, deadline: None)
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
  process.send(registry.subject, GetOrStart(loop_id, False, None))
}

/// Limit routing and worker execution to the caller's end-to-end deadline.
pub fn with_deadline(registry: Registry, deadline: Int) -> Registry {
  Registry(..registry, deadline: Some(deadline))
}

pub fn responsive(registry: Registry) -> Bool {
  actor_call.call(registry.subject, 250, Ping) == Ok(Nil)
}

pub fn worker_for(
  registry: Registry,
  loop_id: String,
) -> Result(Worker, WorkerError) {
  with_worker(registry, loop_id, Ok)
}

/// A busy reply or normal lease exit tells the caller it can reroute. A
/// missing reply after dispatch can hide a committed write, so never replay it.
pub fn with_worker(
  registry: Registry,
  loop_id: String,
  run: fn(Worker) -> Result(a, WorkerError),
) -> Result(a, WorkerError) {
  request_worker(
    registry,
    loop_id,
    broker.monotonic_ms() + lease.ttl_ms + 2000,
    run,
  )
}

fn request_worker(
  registry: Registry,
  loop_id: String,
  handoff_deadline: Int,
  run: fn(Worker) -> Result(a, WorkerError),
) -> Result(a, WorkerError) {
  let now = broker.monotonic_ms()
  let timeout = case registry.deadline {
    None -> start_timeout_ms()
    Some(deadline) -> int.clamp(deadline - now, min: 0, max: start_timeout_ms())
  }
  case timeout {
    0 -> Error(worker.WorkerBusy)
    _ -> {
      let outcome = {
        use worker <- result.try(lookup(
          registry.subject,
          loop_id,
          True,
          timeout,
        ))
        let worker = case registry.deadline {
          Some(deadline) -> worker.with_deadline(worker, deadline)
          None -> worker
        }
        run(worker)
      }
      let deadline = case registry.deadline {
        Some(deadline) -> int.min(handoff_deadline, deadline)
        None -> handoff_deadline
      }
      case outcome, deadline - broker.monotonic_ms() {
        Error(worker.WorkerBusy), remaining if remaining > 0 -> {
          process.sleep(int.min(retry_delay_ms, remaining))
          request_worker(registry, loop_id, handoff_deadline, run)
        }
        _, _ -> outcome
      }
    }
  }
}

fn lookup(
  subject: Subject(Message),
  loop_id: String,
  demand: Bool,
  timeout: Int,
) -> Result(Worker, WorkerError) {
  case
    actor_call.call(subject, timeout, fn(reply) {
      GetOrStart(loop_id, demand, Some(reply))
    })
  {
    Ok(outcome) -> outcome
    Error(actor_call.TimedOut) ->
      Error(worker.WorkerOutcomeUnknown(
        "timed out waiting for the loop registry",
      ))
    Error(_) -> Error(worker.WorkerBusy)
  }
}

fn handle(state: State, msg: Message) -> actor.Next(State, Message) {
  case msg {
    Ping(reply) -> {
      process.send(reply, Nil)
      actor.continue(state)
    }
    GetOrStart(loop_id, demand, reply) ->
      actor.continue(route(state, loop_id, demand, reply))
    StartComplete(loop_id, pid, outcome) ->
      actor.continue(finish_start(state, loop_id, pid, outcome))
    BootAutonomous -> {
      let State(self:, deps:, broker:, scan_ms:, ..) = state
      let _ =
        process.spawn_unlinked(fn() {
          scan(self, deps.store, broker)
          case broker.mode {
            "redis" -> {
              let _ = process.send_after(self, scan_ms, BootAutonomous)
              Nil
            }
            _ -> Nil
          }
        })
      let now = broker.monotonic_ms()
      actor.continue(
        State(
          ..state,
          yielded: dict.filter(state.yielded, fn(_, until) { until > now }),
        ),
      )
    }
    YieldLease(loop_id) ->
      case dict.get(state.workers, loop_id) {
        Ok(Running(pid, w)) -> {
          worker.yield_lease(w)
          actor.continue(
            State(
              ..state,
              workers: dict.insert(state.workers, loop_id, Yielding(pid)),
            ),
          )
        }
        _ -> actor.continue(state)
      }
    ProcessDown(process.ProcessDown(pid:, reason:, ..)) ->
      actor.continue(process_down(state, pid, reason))
    ProcessDown(process.PortDown(..)) -> actor.continue(state)
  }
}

fn scan(
  self: Subject(Message),
  store: store.Store,
  broker: broker.Broker,
) -> Nil {
  let candidates = {
    use loops <- result.try(
      store.list_loops(store) |> result.map_error(string.inspect),
    )
    let active =
      list.filter(loops, model.is_autonomous_active)
      |> list.map(fn(loop) { loop.id })
    case broker.mode {
      "redis" -> lease.unleased(broker, active)
      _ -> Ok(active)
    }
  }
  case candidates {
    Ok(ids) ->
      // The store serializes these operations. Keep one speculative start in
      // flight per scan so a cold boot cannot queue a start for every Loop
      // ahead of requests. Each demand start still runs independently.
      list.each(ids, fn(id) {
        let _ = lookup(self, id, False, start_timeout_ms())
        Nil
      })
    Error(err) ->
      logging.log(logging.Warning, "boot_autonomous skipped: " <> err)
  }
}

fn route(
  state: State,
  loop_id: String,
  demand: Bool,
  reply: Option(Reply),
) -> State {
  case dict.get(state.workers, loop_id) {
    Ok(Running(_, w)) -> {
      send_reply(reply, Ok(w))
      state
    }
    Ok(Yielding(_)) -> {
      send_reply(reply, Error(worker.WorkerBusy))
      state
    }
    Ok(Starting(pid, wanted, waiters)) -> {
      let entry = Starting(pid, wanted || demand, add_waiter(waiters, reply))
      State(..state, workers: dict.insert(state.workers, loop_id, entry))
    }
    Error(_) -> {
      let until =
        dict.get(state.yielded, loop_id) |> result.unwrap(broker.monotonic_ms())
      // Give the requesting peer the first opportunity to acquire. The
      // longer cooldown applies to speculative rediscovery only.
      let until = case demand {
        True -> until - int.max(state.scan_ms, 1000) + retry_delay_ms
        False -> until
      }
      case broker.monotonic_ms() < until {
        True -> {
          send_reply(reply, Error(worker.WorkerBusy))
          state
        }
        False -> launch(state, loop_id, demand, add_waiter([], reply))
      }
    }
  }
}

fn add_waiter(waiters: List(Reply), reply: Option(Reply)) -> List(Reply) {
  case reply {
    Some(reply) -> [reply, ..waiters]
    None -> waiters
  }
}

fn send_reply(
  reply: Option(Reply),
  result: Result(Worker, WorkerError),
) -> Nil {
  case reply {
    Some(reply) -> process.send(reply, result)
    None -> Nil
  }
}

fn launch(
  state: State,
  loop_id: String,
  demand: Bool,
  waiters: List(Reply),
) -> State {
  let State(deps:, broker:, worker_sup:, self:, ..) = state
  let registry_pid = process.self()
  let pid =
    process.spawn_unlinked(fn() {
      let outcome =
        safe_call(
          fn() {
            start_worker(
              deps,
              broker,
              worker_sup,
              registry_pid,
              loop_id,
              demand,
            )
          },
          fn(err) {
            Failed(worker.WorkerInternal("failed to start loop worker: " <> err))
          },
        )
      process.send(self, StartComplete(loop_id, process.self(), outcome))
    })
  let _ = process.monitor(pid)
  State(
    ..state,
    workers: dict.insert(state.workers, loop_id, Starting(pid, demand, waiters)),
    by_pid: dict.insert(state.by_pid, pid, loop_id),
  )
}

fn finish_start(
  state: State,
  loop_id: String,
  pid: Pid,
  outcome: StartResult,
) -> State {
  case dict.get(state.workers, loop_id) {
    Ok(Starting(starter, demand, waiters)) if starter == pid -> {
      let state = remove_entry(state, loop_id, pid)
      case outcome {
        Started(pid, worker) -> {
          let _ = process.monitor(pid)
          reply_all(waiters, Ok(worker))
          State(
            ..state,
            workers: dict.insert(state.workers, loop_id, Running(pid, worker)),
            by_pid: dict.insert(state.by_pid, pid, loop_id),
          )
        }
        Skipped if demand -> launch(state, loop_id, True, waiters)
        Skipped -> {
          reply_all(waiters, Error(worker.WorkerBusy))
          state
        }
        Failed(error) -> {
          case error, demand {
            worker.WorkerBusy, True ->
              broker.publish_async(
                state.broker,
                "loop.lease.yield",
                state.broker.instance_id <> ":" <> loop_id,
              )
            _, _ -> Nil
          }
          reply_all(waiters, Error(error))
          state
        }
      }
    }
    _ -> state
  }
}

fn reply_all(
  waiters: List(Reply),
  outcome: Result(Worker, WorkerError),
) -> Nil {
  list.each(waiters, fn(reply) { process.send(reply, outcome) })
}

fn remove_entry(state: State, loop_id: String, pid: Pid) -> State {
  State(
    ..state,
    workers: dict.delete(state.workers, loop_id),
    by_pid: dict.delete(state.by_pid, pid),
  )
}

fn process_down(state: State, pid: Pid, reason: process.ExitReason) -> State {
  case dict.get(state.by_pid, pid) {
    Error(_) -> state
    Ok(loop_id) ->
      case dict.get(state.workers, loop_id) {
        Ok(Starting(..)) ->
          finish_start(
            state,
            loop_id,
            pid,
            Failed(worker.WorkerInternal(
              "loop worker starter exited: " <> string.inspect(reason),
            )),
          )
        Ok(Yielding(_)) -> {
          let cleaned = remove_entry(state, loop_id, pid)
          let until = broker.monotonic_ms() + int.max(state.scan_ms, 1000)
          State(
            ..cleaned,
            yielded: dict.insert(cleaned.yielded, loop_id, until),
          )
        }
        Ok(Running(..)) -> {
          case reason {
            process.Normal -> Nil
            _ -> {
              logging.log(
                logging.Warning,
                "loop worker exited for "
                  <> loop_id
                  <> ": "
                  <> string.inspect(reason),
              )
              let _ =
                process.send_after(
                  state.self,
                  200,
                  GetOrStart(loop_id, False, None),
                )
              Nil
            }
          }
          remove_entry(state, loop_id, pid)
        }
        Error(_) -> state
      }
  }
}

fn start_worker(
  deps: RuntimeDeps,
  broker: broker.Broker,
  worker_sup: WorkerSupName,
  registry_pid: Pid,
  loop_id: String,
  demand: Bool,
) -> StartResult {
  let acquired = case store.valid_id(loop_id), broker.mode {
    False, _ -> Error(worker.WorkerInvalid("invalid identifier: " <> loop_id))
    True, "redis" ->
      case lease.acquire(broker, loop_id, lease.ttl_ms) {
        Ok(lease.Acquired(held)) -> Ok(Some(held))
        Ok(lease.Busy) -> Error(worker.WorkerBusy)
        Error(_) -> Error(worker.WorkerUnavailable("Redis broker unavailable"))
      }
    True, _ -> Ok(None)
  }
  case acquired {
    Error(error) -> Failed(error)
    Ok(held) -> {
      let outcome =
        safe_call(
          fn() {
            start_claimed(
              deps,
              broker,
              worker_sup,
              registry_pid,
              loop_id,
              demand,
              held,
            )
          },
          fn(err) {
            Failed(worker.WorkerInternal("failed to start loop worker: " <> err))
          },
        )
      case outcome {
        Started(..) -> Nil
        _ -> {
          let _ = option.map(held, lease.release(broker, _))
          Nil
        }
      }
      outcome
    }
  }
}

fn start_claimed(
  deps: RuntimeDeps,
  broker: broker.Broker,
  worker_sup: WorkerSupName,
  registry_pid: Pid,
  loop_id: String,
  demand: Bool,
  held: Option(lease.Lease),
) -> StartResult {
  let outcome = {
    use loop <- result.try(
      store.get_loop(deps.store, loop_id) |> result.map_error(start_error),
    )
    case demand || model.is_autonomous_active(loop) {
      False -> Ok(Skipped)
      True -> {
        let coordination = option.map(held, fn(held) { #(broker, held) })
        use #(snapshot, scoped) <- result.try(case held {
          None -> Ok(#(loop, deps.store))
          Some(held) -> {
            use scoped <- result.try(
              store.claim_loop(deps.store, loop_id, lease.token(held), fn() {
                lease.owns(broker, held)
              })
              |> result.map_error(start_error),
            )
            use snapshot <- result.map(
              store.get_loop(scoped, loop_id) |> result.map_error(start_error),
            )
            #(snapshot, scoped)
          }
        })
        use _ <- result.try(
          case
            process.is_alive(registry_pid)
            && option.map(held, lease.valid) != Some(False)
          {
            True -> Ok(Nil)
            False -> Error(worker.WorkerBusy)
          },
        )
        use started <- result.map(
          factory_supervisor.start_child(
            factory_supervisor.get_by_name(worker_sup),
            worker.StartArgs(
              snapshot,
              worker.RuntimeDeps(..deps, store: scoped),
              coordination,
            ),
          )
          |> result.map_error(fn(err) {
            worker.WorkerInternal(
              "failed to start loop worker: " <> string.inspect(err),
            )
          }),
        )
        Started(started.pid, started.data)
      }
    }
  }
  case outcome {
    Ok(outcome) -> outcome
    Error(error) -> Failed(error)
  }
}

fn start_error(error: store.StoreError) -> WorkerError {
  case error {
    store.NotFound -> worker.WorkerNotFound("loop not found")
    store.InvalidId(id) -> worker.WorkerInvalid("invalid identifier: " <> id)
    store.Conflict(_) -> worker.WorkerBusy
    store.IoError(_) ->
      worker.WorkerUnavailable(
        "storage is temporarily unavailable; retry the request",
      )
    _ -> worker.WorkerInternal("storage error: " <> string.inspect(error))
  }
}

@external(erlang, "open_loop_ffi", "safe_call")
fn safe_call(fun: fn() -> a, on_err: fn(String) -> a) -> a
