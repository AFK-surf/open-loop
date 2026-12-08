//// Per-loop OTP Worker Actor: single-writer owner of one loop's 4-stage lifecycle.
////
//// Builds execute asynchronously in a monitored child process owned by the worker:
////   - `approve_solution` transitions Planning -> Building, persists a `running` BuildRun,
////     spawns the sandbox runner, and returns immediately (no mailbox blocking).
////   - `pause` while Building immediately kills the runner process, triggers best-effort
////     sandbox teardown, marks the run `cancelled`, and transitions cleanly to Paused.
////   - When the runner finishes, `BuildFinished` re-reads fresh state from `store` before
////     transitioning Building -> AwaitingPrReview (or BuildFailed -> Observing).

import gleam/erlang/process.{type Pid, type Subject}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/result
import gleam/string
import logging
import open_loop/events.{type Hub, Event}
import open_loop/llm.{type LlmProvider}
import open_loop/model.{
  type BuildRun, type Loop, type Reflection, type Signal, type Solution,
  type Suggestion, AwaitingPrReview, BuildFailed, BuildRun, Building,
  ContinueNextCycle, Converged, Exhausted, GoalConverged, HumanMergedPr, Loop,
  MaxCyclesReached, Observing, PauseRequested, Paused, Planning,
  PrClosedWithoutMerge, PrOpened, Reflecting, Reflection, ResumeRequested,
  Signal, SignalsReady, Solution, SolutionApproved, Suggesting, Suggestion,
  SuggestionSelected,
}
import open_loop/probe
import open_loop/sandbox.{type SandboxProvider, SandboxSpec}
import open_loop/store.{type Store}
import open_loop/vcs.{
  type OpenedPr, type VcsProvider, OpenPrSpec, PrClosed, PrMerged, PrOpen,
}

pub type RuntimeDeps {
  RuntimeDeps(
    store: Store,
    hub: Hub,
    resolve_sandbox: fn(Loop) -> Result(SandboxProvider, String),
    build_command: Option(String),
    llm: LlmProvider,
    vcs: VcsProvider,
  )
}

pub type WorkerError {
  WorkerNotFound(String)
  WorkerConflict(String)
  WorkerInvalid(String)
  WorkerInternal(String)
}

pub opaque type Worker {
  Worker(subject: Subject(Message))
}

pub type AdvanceOutcome {
  AdvanceOutcome(
    loop: Loop,
    action: String,
    suggestion: Option(Suggestion),
    solution: Option(Solution),
    run: Option(BuildRun),
    reflection: Option(Reflection),
  )
}

type BuildCompletion {
  BuildCompletion(
    driver: String,
    test_summary: String,
    log_out: String,
    opened: OpenedPr,
  )
}

type ActiveBuild {
  ActiveBuild(
    run: BuildRun,
    runner_pid: Pid,
    monitor: process.Monitor,
    provider: SandboxProvider,
    pause_waiters: List(Subject(Result(Loop, WorkerError))),
  )
}

type Message {
  IngestSignal(
    source: String,
    summary: String,
    metric_value: Option(Int),
    severity: String,
    reply: Subject(Result(#(Signal, Loop), WorkerError)),
  )
  Pause(reply: Subject(Result(Loop, WorkerError)))
  Resume(reply: Subject(Result(Loop, WorkerError)))
  Advance(reply: Subject(Result(AdvanceOutcome, WorkerError)))
  SelectSuggestion(
    suggestion_id: String,
    reply: Subject(Result(#(Loop, Solution), WorkerError)),
  )
  ApproveSolution(
    solution_id: String,
    reply: Subject(Result(#(Loop, BuildRun), WorkerError)),
  )
  RecordMerge(
    run_id: String,
    commit_sha: String,
    reply: Subject(Result(Loop, WorkerError)),
  )
  BuildFinished(run_id: String, outcome: Result(BuildCompletion, String))
  RunnerDown(process.Down)
  Tick(epoch: Int)
}

type State {
  State(
    loop_id: String,
    deps: RuntimeDeps,
    self: Subject(Message),
    active_build: Option(ActiveBuild),
    tick_epoch: Int,
    cadence_ms: Int,
  )
}

/// Entrypoint for `factory_supervisor.worker_child(worker.start_supervised)`.
/// Reconciles any `Building` state left on disk from a prior crash and arms the
/// autonomous cadence timer when `model.is_autonomous_active(loop)` is true.
pub fn start_supervised(
  arg: #(String, RuntimeDeps),
) -> Result(actor.Started(Worker), actor.StartError) {
  let #(loop_id, deps) = arg
  actor.new_with_initialiser(2000, fn(self) {
    reconcile_loop_if_building(loop_id, deps)
    let selector =
      process.new_selector()
      |> process.select(self)
      |> process.select_monitors(RunnerDown)
    let cadence_ms = case store.get_loop(deps.store, loop_id) {
      Ok(loop) -> {
        schedule_if_autonomous(self, loop, 1)
        loop.cadence_ms
      }
      Error(_) -> 0
    }
    actor.initialised(State(
      loop_id:,
      deps:,
      self:,
      active_build: None,
      tick_epoch: 1,
      cadence_ms:,
    ))
    |> actor.selecting(selector)
    |> actor.returning(Worker(subject: self))
    |> Ok
  })
  |> actor.on_message(handle)
  |> actor.start
}

fn schedule_if_autonomous(
  self: Subject(Message),
  loop: Loop,
  epoch: Int,
) -> Nil {
  case model.is_autonomous_active(loop) {
    True -> {
      let _ = process.send_after(self, loop.cadence_ms, Tick(epoch))
      Nil
    }
    False -> Nil
  }
}

fn reconcile_loop_if_building(loop_id: String, deps: RuntimeDeps) -> Nil {
  case store.get_loop(deps.store, loop_id) {
    Ok(Loop(stage: Building, ..) as loop) ->
      reconcile_building_loop(loop, deps, "interrupted by worker restart")
    _ -> Nil
  }
}

/// Shared recovery path for any loop left in `Building` on disk after a crash/restart.
pub fn reconcile_building_loop(
  loop: Loop,
  deps: RuntimeDeps,
  reason: String,
) -> Nil {
  let now = now_ms()
  case store.list_runs(deps.store, loop.id) {
    Ok(runs) ->
      runs
      |> list.filter(fn(r) { r.status == "running" })
      |> list.each(fn(r) {
        let interrupted =
          BuildRun(
            ..r,
            status: "interrupted",
            test_summary: reason,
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
                case provider.teardown(handle) {
                  Ok(_) -> Nil
                  Error(td_err) ->
                    logging.log(
                      logging.Warning,
                      "reconcile teardown failed for "
                        <> r.sandbox_name
                        <> ": "
                        <> td_err,
                    )
                }
              })
            Nil
          }
          Error(_) -> Nil
        }
      })
    Error(err) ->
      logging.log(
        logging.Warning,
        "reconcile list_runs failed for "
          <> loop.id
          <> ": "
          <> string.inspect(err),
      )
  }
  case model.transition(loop, BuildFailed(reason), now) {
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

pub fn ingest_signal(
  worker: Worker,
  source: String,
  summary: String,
  metric_value: Option(Int),
  severity: String,
) -> Result(#(Signal, Loop), WorkerError) {
  process.call(worker.subject, 10_000, IngestSignal(
    source:,
    summary:,
    metric_value:,
    severity:,
    reply: _,
  ))
}

pub fn pause(worker: Worker) -> Result(Loop, WorkerError) {
  process.call(worker.subject, 10_000, Pause(reply: _))
}

pub fn owner_pid(worker: Worker) -> Result(Pid, Nil) {
  process.subject_owner(worker.subject)
}

pub fn resume(worker: Worker) -> Result(Loop, WorkerError) {
  process.call(worker.subject, 10_000, Resume(reply: _))
}

pub fn advance(worker: Worker) -> Result(AdvanceOutcome, WorkerError) {
  process.call(worker.subject, 60_000, Advance(reply: _))
}

pub fn select_suggestion(
  worker: Worker,
  suggestion_id: String,
) -> Result(#(Loop, Solution), WorkerError) {
  process.call(worker.subject, 60_000, SelectSuggestion(
    suggestion_id:,
    reply: _,
  ))
}

pub fn approve_solution(
  worker: Worker,
  solution_id: String,
) -> Result(#(Loop, BuildRun), WorkerError) {
  process.call(worker.subject, 15_000, ApproveSolution(solution_id:, reply: _))
}

pub fn record_merge(
  worker: Worker,
  run_id: String,
  commit_sha: String,
) -> Result(Loop, WorkerError) {
  process.call(worker.subject, 20_000, RecordMerge(
    run_id:,
    commit_sha:,
    reply: _,
  ))
}

fn handle(state: State, msg: Message) -> actor.Next(State, Message) {
  case msg {
    IngestSignal(source, summary, metric_value, severity, reply) -> {
      process.send(
        reply,
        do_ingest_signal(state, source, summary, metric_value, severity),
      )
      actor.continue(state)
    }
    Pause(reply) ->
      case state.active_build {
        None -> {
          let res = do_simple_transition(state, PauseRequested, "loop.paused")
          process.send(reply, res)
          case res {
            Ok(_) ->
              actor.continue(State(..state, tick_epoch: state.tick_epoch + 1))
            Error(_) -> actor.continue(state)
          }
        }
        Some(ab) -> {
          // Cooperative cancellation: signal runner to terminate OS process and
          // run sequential sandbox teardown before replying to Pause waiters.
          send_cancel(ab.runner_pid)
          let updated =
            ActiveBuild(..ab, pause_waiters: [reply, ..ab.pause_waiters])
          actor.continue(
            State(
              ..state,
              active_build: Some(updated),
              tick_epoch: state.tick_epoch + 1,
            ),
          )
        }
      }
    Resume(reply) -> {
      let res = do_simple_transition(state, ResumeRequested, "loop.resumed")
      process.send(reply, res)
      case res {
        Ok(saved) -> {
          let next_epoch = state.tick_epoch + 1
          schedule_if_autonomous(state.self, saved, next_epoch)
          actor.continue(
            State(..state, tick_epoch: next_epoch, cadence_ms: saved.cadence_ms),
          )
        }
        Error(_) -> actor.continue(state)
      }
    }
    Advance(reply) -> {
      let #(next_state, res) = do_advance(state)
      process.send(reply, res)
      actor.continue(next_state)
    }
    SelectSuggestion(suggestion_id, reply) -> {
      process.send(reply, do_select_suggestion(state, suggestion_id))
      actor.continue(state)
    }
    ApproveSolution(solution_id, reply) -> {
      let #(next_state, res) = do_approve_solution(state, solution_id)
      process.send(reply, res)
      actor.continue(next_state)
    }
    RecordMerge(run_id, commit_sha, reply) -> {
      process.send(reply, do_record_merge(state, run_id, commit_sha))
      actor.continue(state)
    }
    BuildFinished(run_id, outcome) ->
      actor.continue(on_build_finished(state, run_id, outcome))
    RunnerDown(process.ProcessDown(pid:, reason:, ..)) ->
      actor.continue(on_runner_down(state, pid, reason))
    RunnerDown(process.PortDown(..)) -> actor.continue(state)
    Tick(epoch) -> actor.continue(on_tick(state, epoch))
  }
}

fn on_tick(state: State, epoch: Int) -> State {
  case epoch == state.tick_epoch {
    False -> state
    True ->
      case state.active_build {
        Some(_) -> {
          case state.cadence_ms > 0 {
            True -> {
              let _ =
                process.send_after(state.self, state.cadence_ms, Tick(epoch))
              Nil
            }
            False -> Nil
          }
          state
        }
        None -> {
          let #(next_state, res) = do_advance(state)
          case res {
            Ok(outcome) -> {
              schedule_if_autonomous(
                next_state.self,
                outcome.loop,
                next_state.tick_epoch,
              )
              State(..next_state, cadence_ms: outcome.loop.cadence_ms)
            }
            Error(WorkerConflict(_)) -> {
              // Transient conflict (e.g. awaiting first signal): re-arm fail-open if active.
              case load_loop(next_state) {
                Ok(loop) ->
                  schedule_if_autonomous(
                    next_state.self,
                    loop,
                    next_state.tick_epoch,
                  )
                Error(_) ->
                  case next_state.cadence_ms > 0 {
                    True -> {
                      let _ =
                        process.send_after(
                          next_state.self,
                          next_state.cadence_ms,
                          Tick(next_state.tick_epoch),
                        )
                      Nil
                    }
                    False -> Nil
                  }
              }
              next_state
            }
            Error(WorkerNotFound(_)) -> next_state
            Error(err) -> {
              // Fail-open on transient IO/upstream errors so the 24/7 tick chain never dies silently.
              logging.log(
                logging.Warning,
                "autonomous tick error for "
                  <> next_state.loop_id
                  <> ": "
                  <> string.inspect(err),
              )
              case next_state.cadence_ms > 0 {
                True -> {
                  let _ =
                    process.send_after(
                      next_state.self,
                      next_state.cadence_ms,
                      Tick(next_state.tick_epoch),
                    )
                  Nil
                }
                False -> Nil
              }
              next_state
            }
          }
        }
      }
  }
}

fn do_ingest_signal(
  state: State,
  source: String,
  summary: String,
  metric_value: Option(Int),
  severity: String,
) -> Result(#(Signal, Loop), WorkerError) {
  use loop <- result.try(load_loop(state))
  let now = now_ms()
  let signal =
    Signal(
      id: "sig_" <> int.to_string(now) <> "_" <> random_hex(4),
      loop_id: state.loop_id,
      source:,
      summary:,
      metric_value:,
      severity:,
      created_at_ms: now,
    )
  use saved_sig <- result.try(
    store.put_signal(state.deps.store, signal)
    |> result.map_error(map_store_err),
  )
  let updated = case metric_value, loop.stage, severity != "critical" {
    Some(v), Reflecting, True ->
      Loop(
        ..loop,
        current_value: v,
        post_merge_metric: Some(v),
        updated_at_ms: now,
      )
    Some(v), _, True -> Loop(..loop, current_value: v, updated_at_ms: now)
    _, _, _ -> Loop(..loop, updated_at_ms: now)
  }
  use saved_loop <- result.try(save_loop(state, updated))
  events.publish(
    state.deps.hub,
    Event(
      kind: "signal.ingested",
      loop_id: state.loop_id,
      payload: model.signal_to_json(saved_sig),
      at_ms: now,
    ),
  )
  Ok(#(saved_sig, saved_loop))
}

fn do_simple_transition(
  state: State,
  ev: model.LoopEvent,
  kind: String,
) -> Result(Loop, WorkerError) {
  use loop <- result.try(load_loop(state))
  let now = now_ms()
  use next <- result.try(
    model.transition(loop, ev, now) |> result.map_error(WorkerConflict),
  )
  use saved <- result.try(save_loop(state, next))
  publish_loop(state, kind, saved, now)
  Ok(saved)
}

fn do_advance(state: State) -> #(State, Result(AdvanceOutcome, WorkerError)) {
  case load_loop(state) {
    Error(e) -> #(state, Error(e))
    Ok(loop) ->
      case loop.stage {
        Observing -> #(state, step_observe_to_suggest(state, loop))
        Suggesting -> #(state, step_select_top_suggestion(state, loop))
        Planning -> step_approve_top_solution(state, loop)
        Building -> #(
          state,
          Ok(AdvanceOutcome(
            loop:,
            action: "build_in_progress",
            suggestion: None,
            solution: None,
            run: option.map(state.active_build, fn(ab) { ab.run }),
            reflection: None,
          )),
        )
        AwaitingPrReview -> #(state, step_poll_pr(state, loop))
        Reflecting -> #(state, step_reflect(state, loop))
        Converged -> #(
          state,
          Ok(AdvanceOutcome(
            loop:,
            action: "already_converged",
            suggestion: None,
            solution: None,
            run: None,
            reflection: None,
          )),
        )
        Exhausted -> #(
          state,
          Ok(AdvanceOutcome(
            loop:,
            action: "budget_exhausted",
            suggestion: None,
            solution: None,
            run: None,
            reflection: None,
          )),
        )
        Paused -> #(
          state,
          Error(WorkerConflict("loop is paused; resume before advancing")),
        )
      }
  }
}

fn step_observe_to_suggest(
  state: State,
  loop: Loop,
) -> Result(AdvanceOutcome, WorkerError) {
  let now = now_ms()
  let loop1 = maybe_probe(state, loop, now)
  use signals <- result.try(
    store.list_signals(state.deps.store, state.loop_id)
    |> result.map_error(map_store_err),
  )
  use _ <- result.try(case signals {
    [] ->
      Error(WorkerConflict(
        "at least one signal is required before generating suggestions",
      ))
    _ -> Ok(Nil)
  })
  use memories <- result.try(
    store.list_reflections(state.deps.store, state.loop_id)
    |> result.map_error(map_store_err),
  )
  let signal_ids =
    signals |> list.reverse |> list.take(10) |> list.map(fn(s) { s.id })
  use drafts <- result.try(
    state.deps.llm.propose_suggestions(loop1, signals, memories)
    |> result.map_error(WorkerInternal),
  )
  use saved_suggestions <- result.try(
    list.try_map(drafts, fn(d) {
      let sug =
        Suggestion(
          id: "sug_" <> int.to_string(now) <> "_" <> random_hex(4),
          loop_id: state.loop_id,
          cycle: loop1.cycle,
          title: d.title,
          rationale: d.rationale,
          expected_impact: d.expected_impact,
          confidence_pct: d.confidence_pct,
          signal_ids:,
          status: "proposed",
          created_at_ms: now,
        )
      store.put_suggestion(state.deps.store, sug)
      |> result.map_error(map_store_err)
    }),
  )
  use next_loop <- result.try(
    model.transition(loop1, SignalsReady, now)
    |> result.map_error(WorkerConflict),
  )
  use saved_loop <- result.try(save_loop(state, next_loop))
  let first = list.first(saved_suggestions) |> option.from_result
  case first {
    Some(s) ->
      events.publish(
        state.deps.hub,
        Event(
          kind: "suggestion.created",
          loop_id: state.loop_id,
          payload: model.suggestion_to_json(s),
          at_ms: now,
        ),
      )
    None -> Nil
  }
  Ok(AdvanceOutcome(
    loop: saved_loop,
    action: "suggestions_generated",
    suggestion: first,
    solution: None,
    run: None,
    reflection: None,
  ))
}

fn step_select_top_suggestion(
  state: State,
  loop: Loop,
) -> Result(AdvanceOutcome, WorkerError) {
  use suggestions <- result.try(
    store.list_suggestions(state.deps.store, state.loop_id)
    |> result.map_error(map_store_err),
  )
  let cycle_sugs = list.filter(suggestions, fn(s) { s.cycle == loop.cycle })
  case list.last(cycle_sugs) {
    Error(_) ->
      Error(WorkerConflict("no suggestions available for current cycle"))
    Ok(sug) -> {
      use #(saved_loop, sol) <- result.try(do_select_suggestion(state, sug.id))
      Ok(AdvanceOutcome(
        loop: saved_loop,
        action: "solution_planned",
        suggestion: Some(sug),
        solution: Some(sol),
        run: None,
        reflection: None,
      ))
    }
  }
}

fn do_select_suggestion(
  state: State,
  suggestion_id: String,
) -> Result(#(Loop, Solution), WorkerError) {
  use loop <- result.try(load_loop(state))
  use _ <- result.try(case loop.stage {
    Suggesting -> Ok(Nil)
    other ->
      Error(WorkerConflict(
        "cannot select suggestion in stage " <> model.stage_to_string(other),
      ))
  })
  use suggestions <- result.try(
    store.list_suggestions(state.deps.store, state.loop_id)
    |> result.map_error(map_store_err),
  )
  use sug <- result.try(
    list.find(suggestions, fn(s) { s.id == suggestion_id })
    |> result.replace_error(WorkerNotFound(
      "suggestion not found: " <> suggestion_id,
    )),
  )
  let now = now_ms()
  let selected_sug = Suggestion(..sug, status: "selected")
  use _ <- result.try(
    store.put_suggestion(state.deps.store, selected_sug)
    |> result.map_error(map_store_err),
  )
  use memories <- result.try(
    store.list_reflections(state.deps.store, state.loop_id)
    |> result.map_error(map_store_err),
  )
  use draft <- result.try(
    state.deps.llm.design_solution(loop, selected_sug, memories)
    |> result.map_error(WorkerInternal),
  )
  let solution =
    Solution(
      id: "sol_" <> int.to_string(now) <> "_" <> random_hex(4),
      loop_id: state.loop_id,
      suggestion_id: sug.id,
      cycle: loop.cycle,
      title: draft.title,
      summary: draft.summary,
      tradeoffs: draft.tradeoffs,
      files_scope: draft.files_scope,
      verification_plan: draft.verification_plan,
      status: "proposed",
      created_at_ms: now,
    )
  use saved_sol <- result.try(
    store.put_solution(state.deps.store, solution)
    |> result.map_error(map_store_err),
  )
  use next_loop <- result.try(
    model.transition(loop, SuggestionSelected, now)
    |> result.map_error(WorkerConflict),
  )
  use saved_loop <- result.try(save_loop(state, next_loop))
  events.publish(
    state.deps.hub,
    Event(
      kind: "solution.created",
      loop_id: state.loop_id,
      payload: model.solution_to_json(saved_sol),
      at_ms: now,
    ),
  )
  Ok(#(saved_loop, saved_sol))
}

fn step_approve_top_solution(
  state: State,
  loop: Loop,
) -> #(State, Result(AdvanceOutcome, WorkerError)) {
  case
    store.list_solutions(state.deps.store, state.loop_id)
    |> result.map_error(map_store_err)
  {
    Error(e) -> #(state, Error(e))
    Ok(solutions) -> {
      let cycle_sols = list.filter(solutions, fn(s) { s.cycle == loop.cycle })
      case list.last(cycle_sols) {
        Error(_) -> #(
          state,
          Error(WorkerConflict("no solutions available for current cycle")),
        )
        Ok(sol) -> {
          let #(next_state, res) = do_approve_solution(state, sol.id)
          let mapped =
            result.map(res, fn(pair) {
              let #(saved_loop, run) = pair
              AdvanceOutcome(
                loop: saved_loop,
                action: "build_started",
                suggestion: None,
                solution: Some(sol),
                run: Some(run),
                reflection: None,
              )
            })
          #(next_state, mapped)
        }
      }
    }
  }
}

fn do_approve_solution(
  state: State,
  solution_id: String,
) -> #(State, Result(#(Loop, BuildRun), WorkerError)) {
  case state.active_build {
    Some(_) -> #(
      state,
      Error(WorkerConflict("a build is already active for this loop")),
    )
    None -> {
      let prep = {
        use loop <- result.try(load_loop(state))
        use _ <- result.try(case loop.stage {
          Planning -> Ok(Nil)
          other ->
            Error(WorkerConflict(
              "cannot approve solution in stage "
              <> model.stage_to_string(other),
            ))
        })
        use provider <- result.try(
          state.deps.resolve_sandbox(loop)
          |> result.map_error(WorkerInvalid),
        )
        use solutions <- result.try(
          store.list_solutions(state.deps.store, state.loop_id)
          |> result.map_error(map_store_err),
        )
        use sol <- result.try(
          list.find(solutions, fn(s) { s.id == solution_id })
          |> result.replace_error(WorkerNotFound(
            "solution not found: " <> solution_id,
          )),
        )
        let now = now_ms()
        let approved_sol = Solution(..sol, status: "approved")
        use _ <- result.try(
          store.put_solution(state.deps.store, approved_sol)
          |> result.map_error(map_store_err),
        )
        use building_loop <- result.try(
          model.transition(loop, SolutionApproved, now)
          |> result.map_error(WorkerConflict),
        )
        let run_id = "run_" <> int.to_string(now) <> "_" <> random_hex(4)
        let sandbox_name =
          sandbox.make_sandbox_name(loop.id, loop.cycle, random_hex(3))
        let branch =
          "open-loop/" <> loop.id <> "-c" <> int.to_string(loop.cycle)
        let running_run =
          BuildRun(
            id: run_id,
            loop_id: state.loop_id,
            solution_id: approved_sol.id,
            cycle: building_loop.cycle,
            sandbox_driver: provider.driver,
            sandbox_name:,
            branch:,
            pr_url: None,
            pr_number: None,
            metric_before: building_loop.current_value,
            test_summary: "running in " <> provider.driver <> " sandbox",
            status: "running",
            started_at_ms: now,
            finished_at_ms: None,
            log_excerpt: "",
          )
        use saved_run <- result.try(
          store.put_run(state.deps.store, running_run)
          |> result.map_error(map_store_err),
        )
        use saved_loop <- result.try(save_loop(state, building_loop))
        Ok(#(saved_loop, saved_run, approved_sol, provider))
      }
      case prep {
        Error(e) -> #(state, Error(e))
        Ok(#(saved_loop, saved_run, approved_sol, provider)) -> {
          let reply_to = state.self
          let worker_pid = process.self()
          let deps = state.deps
          let runner_pid =
            process.spawn_unlinked(fn() {
              // Monitor worker so worker shutdown/crash triggers cooperative cancel + sequential teardown.
              let _ = process.monitor(worker_pid)
              let outcome =
                run_build_job(
                  deps,
                  provider,
                  saved_loop,
                  approved_sol,
                  saved_run,
                )
              process.send(reply_to, BuildFinished(saved_run.id, outcome))
            })
          let monitor = process.monitor(runner_pid)
          let ab =
            ActiveBuild(
              run: saved_run,
              runner_pid:,
              monitor:,
              provider:,
              pause_waiters: [],
            )
          publish_loop(
            state,
            "run.started",
            saved_loop,
            saved_run.started_at_ms,
          )
          #(
            State(..state, active_build: Some(ab)),
            Ok(#(saved_loop, saved_run)),
          )
        }
      }
    }
  }
}

fn run_build_job(
  deps: RuntimeDeps,
  provider: SandboxProvider,
  loop: Loop,
  sol: Solution,
  run: BuildRun,
) -> Result(BuildCompletion, String) {
  let spec =
    SandboxSpec(
      sandbox_name: run.sandbox_name,
      size: loop.sandbox.l4es_size,
      repo: loop.repo,
      base_branch: loop.base_branch,
      branch: run.branch,
      coding_agent: loop.sandbox.coding_agent,
      solution_title: sol.title,
      verification_plan: sol.verification_plan,
    )
  let is_live_vcs = deps.vcs.name == "github"
  sandbox.with_sandbox(provider, spec, fn(handle) {
    use #(test_summary, log_out) <- result.try(sandbox.execute_build(
      provider,
      handle,
      spec,
      deps.build_command,
      is_live_vcs,
    ))
    use _ <- result.try(case is_cancelled() {
      True -> Error("cancelled")
      False -> Ok(Nil)
    })
    let pr_body =
      "## Open Loop Automated Proposal (Cycle "
      <> int.to_string(loop.cycle)
      <> ")\n\n"
      <> "**Solution**: "
      <> sol.summary
      <> "\n\n**Tradeoffs**: "
      <> sol.tradeoffs
      <> "\n\n**Verification Plan**: "
      <> sol.verification_plan
      <> "\n\n> Human review and explicit merge are required. Open Loop never auto-merges."
    use opened <- result.try(
      deps.vcs.open_pr(OpenPrSpec(
        repo: loop.repo,
        head_branch: run.branch,
        base_branch: loop.base_branch,
        title: "[open-loop] " <> sol.title,
        body: pr_body,
      )),
    )
    Ok(BuildCompletion(
      driver: provider.driver,
      test_summary:,
      log_out:,
      opened:,
    ))
  })
}

fn on_build_finished(
  state: State,
  run_id: String,
  outcome: Result(BuildCompletion, String),
) -> State {
  case state.active_build {
    Some(ab) if ab.run.id == run_id -> {
      process.demonitor_process(ab.monitor)
      let cleared = State(..state, active_build: None)
      let finished = now_ms()
      case ab.pause_waiters, load_loop(state) {
        [], Ok(Loop(stage: Building, ..) as fresh_loop) ->
          case outcome {
            Ok(comp) -> {
              let _ =
                finalize_opened_pr(state, fresh_loop, ab.run, comp, finished)
              Nil
            }
            Error(reason) ->
              record_build_failure(state, fresh_loop, ab.run, reason, finished)
          }
        waiters, Ok(Loop(stage: Building, ..) as fresh_loop) -> {
          let pause_res = case outcome {
            // If open_pr already completed before cancel took effect, keep tracking the PR
            // and pause from AwaitingPrReview so the PR is never orphaned.
            Ok(comp) -> {
              use awaiting <- result.try(finalize_opened_pr(
                state,
                fresh_loop,
                ab.run,
                comp,
                finished,
              ))
              use paused <- result.try(
                model.transition(awaiting, PauseRequested, finished)
                |> result.map_error(WorkerConflict),
              )
              use saved <- result.try(save_loop(state, paused))
              publish_loop(state, "loop.paused", saved, finished)
              Ok(saved)
            }
            Error(reason) -> {
              let cancelled_run =
                BuildRun(
                  ..ab.run,
                  status: "cancelled",
                  test_summary: "cancelled by pause",
                  finished_at_ms: Some(finished),
                  log_excerpt: string.slice(reason, 0, 500),
                )
              use _ <- result.try(
                store.put_run(state.deps.store, cancelled_run)
                |> result.map_error(map_store_err),
              )
              use aborted <- result.try(
                model.transition(
                  fresh_loop,
                  BuildFailed("cancelled by pause"),
                  finished,
                )
                |> result.map_error(WorkerConflict),
              )
              use paused <- result.try(
                model.transition(aborted, PauseRequested, finished)
                |> result.map_error(WorkerConflict),
              )
              use saved <- result.try(save_loop(state, paused))
              publish_loop(state, "loop.paused", saved, finished)
              Ok(saved)
            }
          }
          list.each(waiters, fn(w) { process.send(w, pause_res) })
        }
        waiters, other -> {
          let err = case other {
            Error(e) -> Error(e)
            Ok(l) ->
              Error(WorkerConflict(
                "loop left Building unexpectedly: "
                <> model.stage_to_string(l.stage),
              ))
          }
          list.each(waiters, fn(w) { process.send(w, err) })
        }
      }
      cleared
    }
    _ -> state
  }
}

fn finalize_opened_pr(
  state: State,
  fresh_loop: Loop,
  run: BuildRun,
  comp: BuildCompletion,
  finished: Int,
) -> Result(Loop, WorkerError) {
  let run_status = case comp.opened.dry_run {
    True -> "dry_run_ready"
    False -> "pr_opened"
  }
  let done_run =
    BuildRun(
      ..run,
      sandbox_driver: comp.driver,
      pr_url: Some(comp.opened.url),
      pr_number: comp.opened.number,
      test_summary: comp.test_summary,
      status: run_status,
      finished_at_ms: Some(finished),
      log_excerpt: string.slice(comp.log_out, 0, 500),
    )
  use saved_run <- result.try(
    store.put_run(state.deps.store, done_run) |> result.map_error(map_store_err),
  )
  use awaiting_loop <- result.try(
    model.transition(fresh_loop, PrOpened(comp.opened.url), finished)
    |> result.map_error(WorkerConflict),
  )
  let with_num = Loop(..awaiting_loop, active_pr_number: comp.opened.number)
  use saved_loop <- result.try(save_loop(state, with_num))
  events.publish(
    state.deps.hub,
    Event(
      kind: "run.opened",
      loop_id: state.loop_id,
      payload: model.build_run_to_json(saved_run),
      at_ms: finished,
    ),
  )
  Ok(saved_loop)
}

fn on_runner_down(state: State, pid: Pid, reason: process.ExitReason) -> State {
  case state.active_build {
    Some(ab) if ab.runner_pid == pid -> {
      let cleared = State(..state, active_build: None)
      case reason {
        process.Normal -> cleared
        other -> {
          let handle = ab.provider.handle_for_name(ab.run.sandbox_name)
          let _ =
            process.spawn_unlinked(fn() {
              let _ = ab.provider.teardown(handle)
              Nil
            })
          let finished = now_ms()
          case load_loop(state) {
            Ok(Loop(stage: Building, ..) as fresh_loop) -> {
              record_build_failure(
                state,
                fresh_loop,
                ab.run,
                "build runner crashed: " <> string.inspect(other),
                finished,
              )
              list.each(ab.pause_waiters, fn(w) {
                process.send(
                  w,
                  Error(WorkerInternal(
                    "build runner crashed during pause: "
                    <> string.inspect(other),
                  )),
                )
              })
            }
            _ ->
              list.each(ab.pause_waiters, fn(w) {
                process.send(
                  w,
                  Error(WorkerInternal("build runner exited abnormally")),
                )
              })
          }
          cleared
        }
      }
    }
    _ -> state
  }
}

fn record_build_failure(
  state: State,
  fresh_loop: Loop,
  run: BuildRun,
  reason: String,
  finished: Int,
) -> Nil {
  let failed_run =
    BuildRun(
      ..run,
      test_summary: "build failed",
      status: "failed",
      finished_at_ms: Some(finished),
      log_excerpt: string.slice(reason, 0, 500),
    )
  case store.put_run(state.deps.store, failed_run) {
    Ok(saved_run) ->
      events.publish(
        state.deps.hub,
        Event(
          kind: "run.failed",
          loop_id: state.loop_id,
          payload: model.build_run_to_json(saved_run),
          at_ms: finished,
        ),
      )
    Error(e) ->
      logging.log(
        logging.Error,
        "failed to persist failed build run: " <> string.inspect(e),
      )
  }
  case model.transition(fresh_loop, BuildFailed(reason), finished) {
    Ok(recovered) ->
      case save_loop(state, recovered) {
        Ok(_) -> Nil
        Error(e) ->
          logging.log(
            logging.Error,
            "failed to recover loop after build failure: " <> string.inspect(e),
          )
      }
    Error(e) ->
      logging.log(
        logging.Error,
        "unexpected transition error on BuildFailed: " <> e,
      )
  }
}

fn step_poll_pr(
  state: State,
  loop: Loop,
) -> Result(AdvanceOutcome, WorkerError) {
  let now = now_ms()
  case loop.active_pr_number {
    None ->
      Ok(AdvanceOutcome(
        loop:,
        action: "awaiting_human_pr_merge",
        suggestion: None,
        solution: None,
        run: None,
        reflection: None,
      ))
    Some(pr_num) ->
      case state.deps.vcs.get_pr_status(loop.repo, pr_num) {
        Ok(PrOpen) ->
          Ok(AdvanceOutcome(
            loop:,
            action: "awaiting_human_pr_merge",
            suggestion: None,
            solution: None,
            run: None,
            reflection: None,
          ))
        Ok(PrMerged(sha)) -> {
          use next <- result.try(
            model.transition(loop, HumanMergedPr(sha), now)
            |> result.map_error(WorkerConflict),
          )
          use saved <- result.try(save_loop(state, next))
          publish_loop(state, "loop.pr_merged", saved, now)
          Ok(AdvanceOutcome(
            loop: saved,
            action: "human_merge_detected",
            suggestion: None,
            solution: None,
            run: None,
            reflection: None,
          ))
        }
        Ok(PrClosed) -> {
          use next <- result.try(
            model.transition(loop, PrClosedWithoutMerge, now)
            |> result.map_error(WorkerConflict),
          )
          use saved <- result.try(save_loop(state, next))
          publish_loop(state, "loop.pr_closed", saved, now)
          Ok(AdvanceOutcome(
            loop: saved,
            action: "pr_closed_without_merge",
            suggestion: None,
            solution: None,
            run: None,
            reflection: None,
          ))
        }
        Error(reason) -> Error(WorkerInternal(reason))
      }
  }
}

fn do_record_merge(
  state: State,
  run_id: String,
  commit_sha_raw: String,
) -> Result(Loop, WorkerError) {
  use commit_sha <- result.try(
    model.validate_commit_sha(commit_sha_raw)
    |> result.map_error(WorkerInvalid),
  )
  use loop <- result.try(load_loop(state))
  use runs <- result.try(
    store.list_runs(state.deps.store, state.loop_id)
    |> result.map_error(map_store_err),
  )
  use run <- result.try(
    list.find(runs, fn(r) { r.id == run_id })
    |> result.replace_error(WorkerNotFound("build run not found: " <> run_id)),
  )
  use _ <- result.try(
    case
      run.cycle == loop.cycle
      && { run.status == "pr_opened" || run.status == "dry_run_ready" }
      && run.pr_number == loop.active_pr_number
    {
      True -> Ok(Nil)
      False ->
        Error(WorkerConflict(
          "build run does not match the active open PR for current cycle",
        ))
    },
  )
  // When connected to GitHub, verify the merge directly against GitHub so no caller can spoof it.
  use verified_sha <- result.try(
    case state.deps.vcs.name, loop.active_pr_number {
      "github", Some(pr_num) ->
        case state.deps.vcs.get_pr_status(loop.repo, pr_num) {
          Ok(PrMerged(real_sha)) -> {
            let real_lc = string.lowercase(real_sha)
            case string.starts_with(real_lc, commit_sha) {
              True -> Ok(real_lc)
              False ->
                Error(WorkerConflict(
                  "commit_sha does not match GitHub merge_commit_sha",
                ))
            }
          }
          Ok(PrOpen) ->
            Error(WorkerConflict(
              "GitHub PR #"
              <> int.to_string(pr_num)
              <> " is still open; human merge is required",
            ))
          Ok(PrClosed) ->
            Error(WorkerConflict(
              "GitHub PR #"
              <> int.to_string(pr_num)
              <> " was closed without merge",
            ))
          Error(reason) -> Error(WorkerInternal(reason))
        }
      "github", None ->
        Error(WorkerConflict("active GitHub PR number is missing"))
      _, _ -> Ok(commit_sha)
    },
  )
  let now = now_ms()
  use next <- result.try(
    model.transition(loop, HumanMergedPr(verified_sha), now)
    |> result.map_error(WorkerConflict),
  )
  let merged_run = BuildRun(..run, status: "merged", finished_at_ms: Some(now))
  use _ <- result.try(
    store.put_run(state.deps.store, merged_run)
    |> result.map_error(map_store_err),
  )
  use saved <- result.try(save_loop(state, next))
  publish_loop(state, "loop.pr_merged", saved, now)
  Ok(saved)
}

fn step_reflect(
  state: State,
  loop: Loop,
) -> Result(AdvanceOutcome, WorkerError) {
  let now = now_ms()
  let loop1 = maybe_probe(state, loop, now)
  case loop1.post_merge_metric {
    None ->
      Ok(AdvanceOutcome(
        loop: loop1,
        action: "awaiting_post_merge_signal",
        suggestion: None,
        solution: None,
        run: None,
        reflection: None,
      ))
    Some(after) -> {
      use runs <- result.try(
        store.list_runs(state.deps.store, state.loop_id)
        |> result.map_error(map_store_err),
      )
      let cycle_run =
        runs |> list.filter(fn(r) { r.cycle == loop1.cycle }) |> list.last
      let #(build_run_id, before) = case cycle_run {
        Ok(r) -> #(r.id, r.metric_before)
        Error(_) -> #("run_unknown", loop1.baseline_value)
      }
      let verdict = model.evaluate_verdict(before, after, loop1.target_value)
      use draft <- result.try(
        state.deps.llm.summarize_reflection(loop1, verdict, before, after)
        |> result.map_error(WorkerInternal),
      )
      let reached =
        model.goal_reached(loop1.baseline_value, after, loop1.target_value)
      let #(ev, action) = case reached {
        True -> #(GoalConverged, "goal_converged")
        False ->
          case loop1.cycle >= loop1.max_cycles {
            True -> #(MaxCyclesReached, "max_cycles_exhausted")
            False -> #(ContinueNextCycle, "next_cycle_started")
          }
      }
      // Validate transition before persisting reflection so failed transitions never create duplicates.
      use next_loop <- result.try(
        model.transition(loop1, ev, now) |> result.map_error(WorkerConflict),
      )
      let reflection =
        Reflection(
          id: "ref_" <> int.to_string(now) <> "_" <> random_hex(4),
          loop_id: state.loop_id,
          build_run_id:,
          cycle: loop1.cycle,
          merge_commit_sha: option.unwrap(
            loop1.pending_merge_sha,
            "human_merged",
          ),
          metric_before: before,
          metric_after: after,
          target_value: loop1.target_value,
          verdict:,
          learning: draft.learning,
          next_action: draft.next_action,
          created_at_ms: now,
        )
      use saved_ref <- result.try(
        store.put_reflection(state.deps.store, reflection)
        |> result.map_error(map_store_err),
      )
      use saved_loop <- result.try(save_loop(state, next_loop))
      events.publish(
        state.deps.hub,
        Event(
          kind: "reflection.created",
          loop_id: state.loop_id,
          payload: model.reflection_to_json(saved_ref),
          at_ms: now,
        ),
      )
      Ok(AdvanceOutcome(
        loop: saved_loop,
        action:,
        suggestion: None,
        solution: None,
        run: None,
        reflection: Some(saved_ref),
      ))
    }
  }
}

fn maybe_probe(state: State, loop: Loop, now: Int) -> Loop {
  case loop.probe_url {
    None -> loop
    Some(url) ->
      case probe.measure_http(url) {
        Ok(m) -> {
          let is_healthy = m.status_code >= 200 && m.status_code < 400
          let sig =
            Signal(
              id: "sig_" <> int.to_string(now) <> "_" <> random_hex(4),
              loop_id: state.loop_id,
              source: "probe",
              summary: "HTTP "
                <> int.to_string(m.status_code)
                <> " probe latency "
                <> int.to_string(m.latency_ms)
                <> "ms",
              metric_value: case is_healthy {
                True -> Some(m.latency_ms)
                False -> None
              },
              severity: case m.status_code >= 500 {
                True -> "critical"
                False ->
                  case is_healthy {
                    True -> "info"
                    False -> "warn"
                  }
              },
              created_at_ms: now,
            )
          let _ = store.put_signal(state.deps.store, sig)
          // Never update current_value or post_merge_metric with latency from a fast 4xx/5xx error response.
          case is_healthy, loop.stage {
            True, Reflecting ->
              Loop(
                ..loop,
                current_value: m.latency_ms,
                post_merge_metric: Some(m.latency_ms),
                updated_at_ms: now,
              )
            True, _ ->
              Loop(..loop, current_value: m.latency_ms, updated_at_ms: now)
            False, _ -> Loop(..loop, updated_at_ms: now)
          }
        }
        Error(_) -> loop
      }
  }
}

fn load_loop(state: State) -> Result(Loop, WorkerError) {
  store.get_loop(state.deps.store, state.loop_id)
  |> result.map_error(map_store_err)
}

fn save_loop(state: State, loop: Loop) -> Result(Loop, WorkerError) {
  store.put_loop(state.deps.store, loop) |> result.map_error(map_store_err)
}

fn publish_loop(state: State, kind: String, loop: Loop, now: Int) -> Nil {
  events.publish(
    state.deps.hub,
    Event(
      kind:,
      loop_id: loop.id,
      payload: model.loop_to_json(loop),
      at_ms: now,
    ),
  )
}

fn map_store_err(e: store.StoreError) -> WorkerError {
  case e {
    store.NotFound -> WorkerNotFound("loop not found")
    store.InvalidId(id) -> WorkerInvalid("invalid identifier: " <> id)
    store.Conflict(msg) -> WorkerConflict(msg)
    store.IoError(msg) -> WorkerInternal("storage error: " <> msg)
    store.DecodeError(msg) -> WorkerInternal("corrupt record: " <> msg)
  }
}

@external(erlang, "open_loop_ffi", "now_ms")
fn now_ms() -> Int

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String

@external(erlang, "open_loop_exec_ffi", "send_cancel")
fn send_cancel(pid: Pid) -> Nil

@external(erlang, "open_loop_exec_ffi", "is_cancelled")
fn is_cancelled() -> Bool
