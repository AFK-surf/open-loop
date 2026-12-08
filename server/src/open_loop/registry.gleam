//// Supervised OTP registry managing per-loop Worker actors (one single-writer actor per loop_id).

import gleam/dict.{type Dict}
import gleam/erlang/process.{type Pid, type Subject}
import gleam/option.{Some}
import gleam/otp/actor
import gleam/otp/supervision
import gleam/string
import open_loop/worker.{type RuntimeDeps, type Worker, type WorkerError}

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
    workers: Dict(String, #(Pid, Worker)),
    by_pid: Dict(Pid, String),
  )
}

pub fn from_name(name: process.Name(Message)) -> Registry {
  Registry(subject: process.named_subject(name))
}

pub fn start(
  deps: RuntimeDeps,
) -> Result(actor.Started(Registry), actor.StartError) {
  actor.new_with_initialiser(1000, fn(self) {
    let selector =
      process.new_selector()
      |> process.select(self)
      |> process.select_monitors(WorkerDown)
    actor.initialised(State(deps:, workers: dict.new(), by_pid: dict.new()))
    |> actor.selecting(selector)
    |> actor.returning(Registry(subject: self))
    |> Ok
  })
  |> actor.on_message(handle)
  |> actor.start
}

pub fn supervised(
  deps: RuntimeDeps,
  name: process.Name(Message),
) -> supervision.ChildSpecification(Registry) {
  supervision.worker(fn() {
    actor.new_with_initialiser(1000, fn(self) {
      let selector =
        process.new_selector()
        |> process.select(self)
        |> process.select_monitors(WorkerDown)
      actor.initialised(State(deps:, workers: dict.new(), by_pid: dict.new()))
      |> actor.selecting(selector)
      |> actor.returning(from_name(name))
      |> Ok
    })
    |> actor.named(name)
    |> actor.on_message(handle)
    |> actor.start
  })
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
          case worker.start(loop_id, state.deps, Some(process.self())) {
            Ok(started) -> {
              // Monitor without linking so a fault in one loop worker never crashes the registry.
              process.unlink(started.pid)
              let _ = process.monitor(started.pid)
              let next_workers =
                dict.insert(state.workers, loop_id, #(started.pid, started.data))
              let next_by_pid = dict.insert(state.by_pid, started.pid, loop_id)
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
