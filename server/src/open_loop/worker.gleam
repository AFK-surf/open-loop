//// Per-loop OTP Worker Actor: single-writer owner of one loop's 4-stage lifecycle.
////
//// Strictly deterministic, zero-LLM, zero-sandbox control plane:
////   - Each loop binds 1:1 to a persistent Monoid Agent Chat (`loop.monoid_chat`).
////   - All intelligent work (metric measurement, root-cause suggestions, solution plans,
////     implementation + PR authoring, and post-merge reflections) runs in the Monoid Chat
////     and reports back via Open Loop's MCP/REST tools (`signal_ingest`, `suggestion_create`,
////     `solution_create`, `run_report_pr`, `reflection_create`).
////   - Open Loop deterministically orchestrates chat wakeups, solution approval dispatch,
////     automatic PR squash-merge (`merge_policy = auto` default), convergence checks,
////     Loop Memory persistence, and live SSE event streaming.

import gleam/dict.{type Dict}
import gleam/erlang/process.{type Pid, type Subject}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/result
import gleam/string
import logging
import open_loop/events.{type Hub, Event}
import open_loop/model.{
  type BuildRun, type Loop, type Reflection, type Signal, type Solution,
  type Suggestion, AutoMerge, AwaitingPrReview, BuildFailed, BuildRun, Building,
  ContinueNextCycle, Converged, Exhausted, GoalConverged, Loop, ManualReview,
  MaxCyclesReached, Observing, PauseRequested, Paused, Planning,
  PrClosedWithoutMerge, PrMerged as LoopPrMerged, PrOpened, Reflecting,
  Reflection, ResumeRequested, Signal, SignalsReady, Solution, SolutionApproved,
  Suggesting, Suggestion, SuggestionSelected,
}
import open_loop/monoid.{type MonoidClient}
import open_loop/store.{type Store}
import open_loop/vcs.{
  type VcsProvider, MergePending, MergeSucceeded, PrClosed, PrMerged, PrOpen,
}

pub type RuntimeDeps {
  RuntimeDeps(store: Store, hub: Hub, monoid: MonoidClient, vcs: VcsProvider)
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

type Message {
  IngestSignal(
    source: String,
    summary: String,
    metric_value: Option(Int),
    metrics: Dict(String, Int),
    severity: String,
    reply: Subject(Result(#(Signal, Loop), WorkerError)),
  )
  CreateSuggestion(
    title: String,
    rationale: String,
    expected_impact: String,
    confidence_pct: Int,
    signal_ids: List(String),
    reply: Subject(Result(#(Loop, Suggestion), WorkerError)),
  )
  SelectSuggestion(
    suggestion_id: String,
    reply: Subject(Result(#(Loop, Suggestion), WorkerError)),
  )
  CreateSolution(
    suggestion_id: Option(String),
    title: String,
    summary: String,
    tradeoffs: String,
    files_scope: List(String),
    verification_plan: String,
    reply: Subject(Result(#(Loop, Solution), WorkerError)),
  )
  ApproveSolution(
    solution_id: String,
    reply: Subject(Result(#(Loop, BuildRun), WorkerError)),
  )
  ReportPr(
    run_id: String,
    pr_url: String,
    pr_number: Option(Int),
    test_summary: String,
    log_excerpt: String,
    reply: Subject(Result(#(Loop, BuildRun), WorkerError)),
  )
  RecordMerge(
    run_id: String,
    commit_sha: Option(String),
    reply: Subject(Result(Loop, WorkerError)),
  )
  CreateReflection(
    learning: String,
    next_action: String,
    metric_after: Option(Int),
    reply: Subject(Result(#(Loop, Reflection), WorkerError)),
  )
  Pause(reply: Subject(Result(Loop, WorkerError)))
  Resume(reply: Subject(Result(Loop, WorkerError)))
  Advance(reply: Subject(Result(AdvanceOutcome, WorkerError)))
  BuildDispatchFailed(run_id: String, reason: String)
  Tick(epoch: Int)
}

type State {
  State(
    loop_id: String,
    deps: RuntimeDeps,
    self: Subject(Message),
    last_prompt_key: Option(String),
    tick_epoch: Int,
    cadence_ms: Int,
  )
}

/// Entrypoint for `factory_supervisor.worker_child(worker.start_supervised)`.
/// Arms the autonomous cadence timer when `model.is_autonomous_active(loop)` is true.
pub fn start_supervised(
  arg: #(String, RuntimeDeps),
) -> Result(actor.Started(Worker), actor.StartError) {
  let #(loop_id, deps) = arg
  actor.new_with_initialiser(2000, fn(self) {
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
      last_prompt_key: None,
      tick_epoch: 1,
      cadence_ms:,
    ))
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

pub fn ingest_signal(
  worker: Worker,
  source: String,
  summary: String,
  metric_value: Option(Int),
  metrics: Dict(String, Int),
  severity: String,
) -> Result(#(Signal, Loop), WorkerError) {
  process.call(worker.subject, 10_000, IngestSignal(
    source:,
    summary:,
    metric_value:,
    metrics:,
    severity:,
    reply: _,
  ))
}

pub fn create_suggestion(
  worker: Worker,
  title: String,
  rationale: String,
  expected_impact: String,
  confidence_pct: Int,
  signal_ids: List(String),
) -> Result(#(Loop, Suggestion), WorkerError) {
  process.call(worker.subject, 15_000, CreateSuggestion(
    title:,
    rationale:,
    expected_impact:,
    confidence_pct:,
    signal_ids:,
    reply: _,
  ))
}

pub fn select_suggestion(
  worker: Worker,
  suggestion_id: String,
) -> Result(#(Loop, Suggestion), WorkerError) {
  process.call(worker.subject, 15_000, SelectSuggestion(
    suggestion_id:,
    reply: _,
  ))
}

pub fn create_solution(
  worker: Worker,
  suggestion_id: Option(String),
  title: String,
  summary: String,
  tradeoffs: String,
  files_scope: List(String),
  verification_plan: String,
) -> Result(#(Loop, Solution), WorkerError) {
  process.call(worker.subject, 15_000, CreateSolution(
    suggestion_id:,
    title:,
    summary:,
    tradeoffs:,
    files_scope:,
    verification_plan:,
    reply: _,
  ))
}

pub fn approve_solution(
  worker: Worker,
  solution_id: String,
) -> Result(#(Loop, BuildRun), WorkerError) {
  process.call(worker.subject, 20_000, ApproveSolution(solution_id:, reply: _))
}

pub fn report_pr(
  worker: Worker,
  run_id: String,
  pr_url: String,
  pr_number: Option(Int),
  test_summary: String,
  log_excerpt: String,
) -> Result(#(Loop, BuildRun), WorkerError) {
  process.call(worker.subject, 15_000, ReportPr(
    run_id:,
    pr_url:,
    pr_number:,
    test_summary:,
    log_excerpt:,
    reply: _,
  ))
}

pub fn record_merge(
  worker: Worker,
  run_id: String,
  commit_sha: Option(String),
) -> Result(Loop, WorkerError) {
  process.call(worker.subject, 20_000, RecordMerge(
    run_id:,
    commit_sha:,
    reply: _,
  ))
}

pub fn create_reflection(
  worker: Worker,
  learning: String,
  next_action: String,
  metric_after: Option(Int),
) -> Result(#(Loop, Reflection), WorkerError) {
  process.call(worker.subject, 15_000, CreateReflection(
    learning:,
    next_action:,
    metric_after:,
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

fn handle(state: State, msg: Message) -> actor.Next(State, Message) {
  case msg {
    IngestSignal(source, summary, metric_value, metrics, severity, reply) -> {
      process.send(
        reply,
        do_ingest_signal(
          state,
          source,
          summary,
          metric_value,
          metrics,
          severity,
        ),
      )
      actor.continue(state)
    }
    CreateSuggestion(
      title,
      rationale,
      expected_impact,
      confidence_pct,
      signal_ids,
      reply,
    ) -> {
      let res =
        do_create_suggestion(
          state,
          title,
          rationale,
          expected_impact,
          confidence_pct,
          signal_ids,
        )
      process.send(reply, res)
      actor.continue(State(..state, last_prompt_key: None))
    }
    SelectSuggestion(suggestion_id, reply) -> {
      process.send(reply, do_select_suggestion(state, suggestion_id))
      actor.continue(state)
    }
    CreateSolution(
      suggestion_id,
      title,
      summary,
      tradeoffs,
      files_scope,
      verification_plan,
      reply,
    ) -> {
      let res =
        do_create_solution(
          state,
          suggestion_id,
          title,
          summary,
          tradeoffs,
          files_scope,
          verification_plan,
        )
      process.send(reply, res)
      actor.continue(State(..state, last_prompt_key: None))
    }
    ApproveSolution(solution_id, reply) -> {
      let #(next_state, res) = do_approve_solution(state, solution_id)
      process.send(reply, res)
      actor.continue(next_state)
    }
    ReportPr(run_id, pr_url, pr_number, test_summary, log_excerpt, reply) -> {
      let res =
        do_report_pr(
          state,
          run_id,
          pr_url,
          pr_number,
          test_summary,
          log_excerpt,
        )
      process.send(reply, res)
      actor.continue(State(..state, last_prompt_key: None))
    }
    RecordMerge(run_id, commit_sha, reply) -> {
      process.send(reply, do_record_merge(state, run_id, commit_sha))
      actor.continue(State(..state, last_prompt_key: None))
    }
    CreateReflection(learning, next_action, metric_after, reply) -> {
      let res = do_create_reflection(state, learning, next_action, metric_after)
      process.send(reply, res)
      actor.continue(State(..state, last_prompt_key: None))
    }
    Pause(reply) -> {
      let #(next_state, res) = do_pause(state)
      process.send(reply, res)
      actor.continue(next_state)
    }
    Resume(reply) -> {
      let res = do_simple_transition(state, ResumeRequested, "loop.resumed")
      process.send(reply, res)
      case res {
        Ok(saved) -> {
          let next_epoch = state.tick_epoch + 1
          schedule_if_autonomous(state.self, saved, next_epoch)
          actor.continue(
            State(
              ..state,
              last_prompt_key: None,
              tick_epoch: next_epoch,
              cadence_ms: saved.cadence_ms,
            ),
          )
        }
        Error(_) -> actor.continue(state)
      }
    }
    Advance(reply) -> {
      let #(next_state, res) = do_advance(state, True)
      process.send(reply, res)
      actor.continue(next_state)
    }
    BuildDispatchFailed(run_id, reason) ->
      actor.continue(on_build_dispatch_failed(state, run_id, reason))
    Tick(epoch) -> actor.continue(on_tick(state, epoch))
  }
}

fn rearm(state: State) -> Nil {
  case state.cadence_ms > 0 {
    True -> {
      let _ =
        process.send_after(state.self, state.cadence_ms, Tick(state.tick_epoch))
      Nil
    }
    False -> Nil
  }
}

fn on_tick(state: State, epoch: Int) -> State {
  case epoch == state.tick_epoch {
    False -> state
    True -> {
      let #(next_state, res) = do_advance(state, False)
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
          case load_loop(next_state) {
            Ok(loop) ->
              schedule_if_autonomous(
                next_state.self,
                loop,
                next_state.tick_epoch,
              )
            Error(_) -> rearm(next_state)
          }
          next_state
        }
        Error(WorkerNotFound(_)) -> next_state
        Error(err) -> {
          logging.log(
            logging.Warning,
            "autonomous tick error for "
              <> next_state.loop_id
              <> ": "
              <> string.inspect(err),
          )
          rearm(next_state)
          next_state
        }
      }
    }
  }
}

fn ensure_monoid_chat(
  state: State,
  loop: Loop,
  now: Int,
) -> Result(#(Loop, String, Bool), WorkerError) {
  case loop.monoid_chat {
    Some(chat_ref) -> Ok(#(loop, chat_ref, False))
    None -> {
      let prompt = monoid.observe_prompt(loop)
      use chat_ref <- result.try(
        state.deps.monoid.ensure_chat(loop, prompt)
        |> result.map_error(WorkerInternal),
      )
      let bound = Loop(..loop, monoid_chat: Some(chat_ref), updated_at_ms: now)
      use saved <- result.try(save_loop(state, bound))
      publish_loop(state, "loop.chat_bound", saved, now)
      Ok(#(saved, chat_ref, True))
    }
  }
}

fn send_monoid_async(
  deps: RuntimeDeps,
  chat_ref: String,
  prompt: String,
) -> Nil {
  let _ =
    process.spawn_unlinked(fn() {
      case deps.monoid.send_turn(chat_ref, prompt) {
        Ok(_) -> Nil
        Error(err) ->
          logging.log(
            logging.Warning,
            "Monoid session_send failed for " <> chat_ref <> ": " <> err,
          )
      }
    })
  Nil
}

fn maybe_prompt_monoid(
  state: State,
  chat_ref: String,
  prompt_key: String,
  prompt: String,
  force: Bool,
) -> State {
  case force || state.last_prompt_key != Some(prompt_key) {
    True -> {
      send_monoid_async(state.deps, chat_ref, prompt)
      State(..state, last_prompt_key: Some(prompt_key))
    }
    False -> state
  }
}

fn do_pause(state: State) -> #(State, Result(Loop, WorkerError)) {
  case load_loop(state) {
    Error(e) -> #(state, Error(e))
    Ok(Loop(stage: Building, ..) as loop) -> {
      let now = now_ms()
      let _ = case store.list_runs(state.deps.store, state.loop_id) {
        Ok(runs) ->
          runs
          |> list.filter(fn(r) { r.status == "running" })
          |> list.each(fn(r) {
            let cancelled =
              BuildRun(
                ..r,
                status: "cancelled",
                test_summary: "cancelled by pause",
                finished_at_ms: Some(now),
              )
            let _ = store.put_run(state.deps.store, cancelled)
            Nil
          })
        Error(_) -> Nil
      }
      let res = {
        use aborted <- result.try(
          model.transition(loop, BuildFailed("cancelled by pause"), now)
          |> result.map_error(WorkerConflict),
        )
        use paused <- result.try(
          model.transition(aborted, PauseRequested, now)
          |> result.map_error(WorkerConflict),
        )
        use saved <- result.try(save_loop(state, paused))
        publish_loop(state, "loop.paused", saved, now)
        Ok(saved)
      }
      case res {
        Ok(_) -> #(
          State(
            ..state,
            last_prompt_key: None,
            tick_epoch: state.tick_epoch + 1,
          ),
          res,
        )
        Error(_) -> #(state, res)
      }
    }
    Ok(_) -> {
      let res = do_simple_transition(state, PauseRequested, "loop.paused")
      case res {
        Ok(_) -> #(
          State(
            ..state,
            last_prompt_key: None,
            tick_epoch: state.tick_epoch + 1,
          ),
          res,
        )
        Error(_) -> #(state, res)
      }
    }
  }
}

fn do_ingest_signal(
  state: State,
  source: String,
  summary: String,
  metric_value: Option(Int),
  metrics: Dict(String, Int),
  severity: String,
) -> Result(#(Signal, Loop), WorkerError) {
  use loop <- result.try(load_loop(state))
  let now = now_ms()
  let effective_metric = case metric_value {
    Some(v) -> Some(v)
    None -> dict.get(metrics, loop.metric_name) |> option.from_result
  }
  let signal =
    Signal(
      id: "sig_" <> int.to_string(now) <> "_" <> random_hex(4),
      loop_id: state.loop_id,
      source:,
      summary:,
      metric_value: effective_metric,
      metrics:,
      severity:,
      created_at_ms: now,
    )
  use saved_sig <- result.try(
    store.put_signal(state.deps.store, signal)
    |> result.map_error(map_store_err),
  )
  let updated = case effective_metric, loop.stage {
    Some(v), Reflecting ->
      Loop(
        ..loop,
        current_value: v,
        post_merge_metric: Some(v),
        updated_at_ms: now,
      )
    Some(v), _ -> Loop(..loop, current_value: v, updated_at_ms: now)
    None, _ -> Loop(..loop, updated_at_ms: now)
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

fn do_create_suggestion(
  state: State,
  title: String,
  rationale: String,
  expected_impact: String,
  confidence_pct: Int,
  signal_ids_in: List(String),
) -> Result(#(Loop, Suggestion), WorkerError) {
  use loop <- result.try(load_loop(state))
  use _ <- result.try(case loop.stage {
    Observing | Suggesting -> Ok(Nil)
    other ->
      Error(WorkerConflict(
        "cannot submit suggestion in stage " <> model.stage_to_string(other),
      ))
  })
  let now = now_ms()
  let signal_ids = case signal_ids_in {
    [] ->
      store.list_signals(state.deps.store, state.loop_id)
      |> result.unwrap([])
      |> list.reverse
      |> list.take(10)
      |> list.map(fn(s) { s.id })
    ids -> ids
  }
  let clamped_conf = int.clamp(confidence_pct, min: 0, max: 100)
  let sug =
    Suggestion(
      id: "sug_" <> int.to_string(now) <> "_" <> random_hex(4),
      loop_id: state.loop_id,
      cycle: loop.cycle,
      title:,
      rationale:,
      expected_impact:,
      confidence_pct: clamped_conf,
      signal_ids:,
      status: "proposed",
      created_at_ms: now,
    )
  use saved_sug <- result.try(
    store.put_suggestion(state.deps.store, sug)
    |> result.map_error(map_store_err),
  )
  use saved_loop <- result.try(case loop.stage {
    Observing -> {
      use next <- result.try(
        model.transition(loop, SignalsReady, now)
        |> result.map_error(WorkerConflict),
      )
      save_loop(state, next)
    }
    _ -> Ok(loop)
  })
  events.publish(
    state.deps.hub,
    Event(
      kind: "suggestion.created",
      loop_id: state.loop_id,
      payload: model.suggestion_to_json(saved_sug),
      at_ms: now,
    ),
  )
  Ok(#(saved_loop, saved_sug))
}

fn do_select_suggestion(
  state: State,
  suggestion_id: String,
) -> Result(#(Loop, Suggestion), WorkerError) {
  use loop0 <- result.try(load_loop(state))
  use _ <- result.try(case loop0.stage {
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
  use #(loop, chat_ref, _) <- result.try(ensure_monoid_chat(state, loop0, now))
  let selected_sug = Suggestion(..sug, status: "selected")
  use saved_sug <- result.try(
    store.put_suggestion(state.deps.store, selected_sug)
    |> result.map_error(map_store_err),
  )
  send_monoid_async(state.deps, chat_ref, monoid.plan_prompt(loop, saved_sug))
  events.publish(
    state.deps.hub,
    Event(
      kind: "suggestion.selected",
      loop_id: state.loop_id,
      payload: model.suggestion_to_json(saved_sug),
      at_ms: now,
    ),
  )
  Ok(#(loop, saved_sug))
}

fn do_create_solution(
  state: State,
  suggestion_id_opt: Option(String),
  title: String,
  summary: String,
  tradeoffs: String,
  files_scope: List(String),
  verification_plan: String,
) -> Result(#(Loop, Solution), WorkerError) {
  use loop <- result.try(load_loop(state))
  use _ <- result.try(case loop.stage {
    Suggesting | Planning -> Ok(Nil)
    other ->
      Error(WorkerConflict(
        "cannot submit solution in stage " <> model.stage_to_string(other),
      ))
  })
  use suggestions <- result.try(
    store.list_suggestions(state.deps.store, state.loop_id)
    |> result.map_error(map_store_err),
  )
  let resolved_sug = case suggestion_id_opt {
    Some(sid) ->
      list.find(suggestions, fn(s) { s.id == sid })
      |> result.replace_error(WorkerNotFound("suggestion not found: " <> sid))
    None ->
      suggestions
      |> list.filter(fn(s) { s.cycle == loop.cycle })
      |> list.last
      |> result.replace_error(WorkerConflict(
        "no suggestion found for current cycle; submit suggestion_create first",
      ))
  }
  use sug <- result.try(resolved_sug)
  let now = now_ms()
  let selected_sug = Suggestion(..sug, status: "selected")
  use _ <- result.try(
    store.put_suggestion(state.deps.store, selected_sug)
    |> result.map_error(map_store_err),
  )
  let sol =
    Solution(
      id: "sol_" <> int.to_string(now) <> "_" <> random_hex(4),
      loop_id: state.loop_id,
      suggestion_id: sug.id,
      cycle: loop.cycle,
      title:,
      summary:,
      tradeoffs:,
      files_scope:,
      verification_plan:,
      status: "proposed",
      created_at_ms: now,
    )
  use saved_sol <- result.try(
    store.put_solution(state.deps.store, sol)
    |> result.map_error(map_store_err),
  )
  use saved_loop <- result.try(case loop.stage {
    Suggesting -> {
      use next <- result.try(
        model.transition(loop, SuggestionSelected, now)
        |> result.map_error(WorkerConflict),
      )
      save_loop(state, next)
    }
    _ -> Ok(loop)
  })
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

fn do_advance(
  state: State,
  force_prompt: Bool,
) -> #(State, Result(AdvanceOutcome, WorkerError)) {
  case load_loop(state) {
    Error(e) -> #(state, Error(e))
    Ok(loop) ->
      case loop.stage {
        Observing -> step_observe_prompt(state, loop, force_prompt)
        Suggesting -> step_suggest_prompt(state, loop, force_prompt)
        Planning -> step_approve_top_solution(state, loop)
        Building -> {
          let active_run =
            store.list_runs(state.deps.store, state.loop_id)
            |> result.unwrap([])
            |> list.reverse
            |> list.find(fn(r) { r.status == "running" })
            |> option.from_result
          #(
            state,
            Ok(AdvanceOutcome(
              loop:,
              action: "awaiting_monoid_pr",
              suggestion: None,
              solution: None,
              run: active_run,
              reflection: None,
            )),
          )
        }
        AwaitingPrReview -> #(state, step_poll_pr(state, loop))
        Reflecting -> step_reflect_prompt(state, loop, force_prompt)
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

fn step_observe_prompt(
  state: State,
  loop: Loop,
  force_prompt: Bool,
) -> #(State, Result(AdvanceOutcome, WorkerError)) {
  let now = now_ms()
  case ensure_monoid_chat(state, loop, now) {
    Error(e) -> #(state, Error(e))
    Ok(#(loop1, chat_ref, just_created)) -> {
      let prompt_key = "observing:" <> int.to_string(loop1.cycle)
      let next_state = case just_created {
        True -> State(..state, last_prompt_key: Some(prompt_key))
        False ->
          maybe_prompt_monoid(
            state,
            chat_ref,
            prompt_key,
            monoid.observe_prompt(loop1),
            force_prompt,
          )
      }
      #(
        next_state,
        Ok(AdvanceOutcome(
          loop: loop1,
          action: "awaiting_monoid_suggestion",
          suggestion: None,
          solution: None,
          run: None,
          reflection: None,
        )),
      )
    }
  }
}

fn step_suggest_prompt(
  state: State,
  loop: Loop,
  force_prompt: Bool,
) -> #(State, Result(AdvanceOutcome, WorkerError)) {
  let now = now_ms()
  case
    ensure_monoid_chat(state, loop, now),
    store.list_suggestions(state.deps.store, state.loop_id)
    |> result.map_error(map_store_err)
  {
    Error(e), _ -> #(state, Error(e))
    _, Error(e) -> #(state, Error(e))
    Ok(#(loop1, chat_ref, _)), Ok(suggestions) -> {
      let cycle_sugs =
        list.filter(suggestions, fn(s) { s.cycle == loop1.cycle })
      case list.last(cycle_sugs) {
        Error(_) -> #(
          state,
          Error(WorkerConflict("no suggestions available for current cycle")),
        )
        Ok(sug) -> {
          let prompt_key =
            "suggesting:" <> int.to_string(loop1.cycle) <> ":" <> sug.id
          let next_state =
            maybe_prompt_monoid(
              state,
              chat_ref,
              prompt_key,
              monoid.plan_prompt(loop1, sug),
              force_prompt,
            )
          #(
            next_state,
            Ok(AdvanceOutcome(
              loop: loop1,
              action: "awaiting_monoid_solution",
              suggestion: Some(sug),
              solution: None,
              run: None,
              reflection: None,
            )),
          )
        }
      }
    }
  }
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
                action: "build_dispatched",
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
  let prep = {
    use loop0 <- result.try(load_loop(state))
    use _ <- result.try(case loop0.stage {
      Planning -> Ok(Nil)
      other ->
        Error(WorkerConflict(
          "cannot approve solution in stage " <> model.stage_to_string(other),
        ))
    })
    let now = now_ms()
    use #(loop, chat_ref, _) <- result.try(ensure_monoid_chat(state, loop0, now))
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
    let branch = "open-loop/" <> loop.id <> "-c" <> int.to_string(loop.cycle)
    let running_run =
      BuildRun(
        id: run_id,
        loop_id: state.loop_id,
        solution_id: approved_sol.id,
        cycle: building_loop.cycle,
        monoid_chat: Some(chat_ref),
        branch:,
        pr_url: None,
        pr_number: None,
        metric_before: building_loop.current_value,
        test_summary: "dispatched to Monoid chat " <> chat_ref,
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
    Ok(#(saved_loop, saved_run, approved_sol, chat_ref))
  }
  case prep {
    Error(e) -> #(state, Error(e))
    Ok(#(saved_loop, saved_run, approved_sol, chat_ref)) -> {
      let reply_to = state.self
      let deps = state.deps
      let _ =
        process.spawn_unlinked(fn() {
          let prompt = monoid.build_prompt(saved_loop, approved_sol, saved_run)
          case deps.monoid.send_turn(chat_ref, prompt) {
            Ok(Nil) -> Nil
            Error(err) ->
              process.send(reply_to, BuildDispatchFailed(saved_run.id, err))
          }
        })
      publish_loop(state, "run.started", saved_loop, saved_run.started_at_ms)
      #(
        State(..state, last_prompt_key: Some("building:" <> saved_run.id)),
        Ok(#(saved_loop, saved_run)),
      )
    }
  }
}

fn do_report_pr(
  state: State,
  run_id: String,
  pr_url: String,
  pr_number: Option(Int),
  test_summary: String,
  log_excerpt: String,
) -> Result(#(Loop, BuildRun), WorkerError) {
  let trimmed_url = string.trim(pr_url)
  use _ <- result.try(case trimmed_url {
    "" -> Error(WorkerInvalid("pr_url must not be empty"))
    _ -> Ok(Nil)
  })
  use loop <- result.try(load_loop(state))
  use _ <- result.try(case loop.stage {
    Building -> Ok(Nil)
    other ->
      Error(WorkerConflict(
        "cannot report PR in stage " <> model.stage_to_string(other),
      ))
  })
  use runs <- result.try(
    store.list_runs(state.deps.store, state.loop_id)
    |> result.map_error(map_store_err),
  )
  use run <- result.try(
    list.find(runs, fn(r) { r.id == run_id })
    |> result.replace_error(WorkerNotFound("build run not found: " <> run_id)),
  )
  use _ <- result.try(case run.status == "running" {
    True -> Ok(Nil)
    False ->
      Error(WorkerConflict(
        "build run is not running (status=" <> run.status <> ")",
      ))
  })
  let finished = now_ms()
  let run_status = case string.starts_with(trimmed_url, "dry-run://") {
    True -> "dry_run_ready"
    False -> "pr_opened"
  }
  let done_run =
    BuildRun(
      ..run,
      pr_url: Some(trimmed_url),
      pr_number:,
      test_summary: case string.trim(test_summary) {
        "" -> "PR opened by Monoid chat agent"
        s -> s
      },
      status: run_status,
      finished_at_ms: Some(finished),
      log_excerpt: string.slice(log_excerpt, 0, 500),
    )
  use saved_run <- result.try(
    store.put_run(state.deps.store, done_run) |> result.map_error(map_store_err),
  )
  use awaiting_loop <- result.try(
    model.transition(loop, PrOpened(trimmed_url), finished)
    |> result.map_error(WorkerConflict),
  )
  let with_num = Loop(..awaiting_loop, active_pr_number: pr_number)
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
  Ok(#(saved_loop, saved_run))
}

fn on_build_dispatch_failed(
  state: State,
  run_id: String,
  reason: String,
) -> State {
  let finished = now_ms()
  case load_loop(state), store.list_runs(state.deps.store, state.loop_id) {
    Ok(Loop(stage: Building, ..) as fresh_loop), Ok(runs) ->
      case list.find(runs, fn(r) { r.id == run_id && r.status == "running" }) {
        Ok(run) -> {
          let failed_run =
            BuildRun(
              ..run,
              test_summary: "Monoid dispatch failed",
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
            Error(_) -> Nil
          }
          case model.transition(fresh_loop, BuildFailed(reason), finished) {
            Ok(recovered) -> {
              let _ = save_loop(state, recovered)
              Nil
            }
            Error(_) -> Nil
          }
          State(..state, last_prompt_key: None)
        }
        Error(_) -> state
      }
    _, _ -> state
  }
}

fn mark_active_run_merged(
  state: State,
  loop: Loop,
  now: Int,
) -> Result(Option(BuildRun), WorkerError) {
  use runs <- result.try(
    store.list_runs(state.deps.store, state.loop_id)
    |> result.map_error(map_store_err),
  )
  case
    list.find(list.reverse(runs), fn(r) {
      r.cycle == loop.cycle
      && { r.status == "pr_opened" || r.status == "dry_run_ready" }
      && r.pr_number == loop.active_pr_number
    })
  {
    Ok(run) -> {
      let merged_run =
        BuildRun(..run, status: "merged", finished_at_ms: Some(now))
      use saved <- result.try(
        store.put_run(state.deps.store, merged_run)
        |> result.map_error(map_store_err),
      )
      Ok(Some(saved))
    }
    Error(_) -> Ok(None)
  }
}

fn notify_monoid_reflect(deps: RuntimeDeps, loop: Loop, sha: String) -> Nil {
  case loop.monoid_chat {
    Some(chat_ref) ->
      send_monoid_async(
        deps,
        chat_ref,
        monoid.reflect_prompt(loop, sha, loop.post_merge_metric),
      )
    None -> Nil
  }
}

fn finish_pr_merge(
  state: State,
  loop: Loop,
  sha: String,
  now: Int,
) -> Result(#(Loop, Option(BuildRun)), WorkerError) {
  use next <- result.try(
    model.transition(loop, LoopPrMerged(sha), now)
    |> result.map_error(WorkerConflict),
  )
  use merged_run <- result.try(mark_active_run_merged(state, loop, now))
  use saved <- result.try(save_loop(state, next))
  publish_loop(state, "loop.pr_merged", saved, now)
  notify_monoid_reflect(state.deps, saved, sha)
  Ok(#(saved, merged_run))
}

fn step_poll_pr(
  state: State,
  loop: Loop,
) -> Result(AdvanceOutcome, WorkerError) {
  let now = now_ms()
  let pr_title =
    "[open-loop] "
    <> loop.name
    <> " (cycle "
    <> int.to_string(loop.cycle)
    <> ")"
  let try_auto_merge = fn() {
    case loop.merge_policy {
      ManualReview ->
        Ok(AdvanceOutcome(
          loop:,
          action: "awaiting_manual_pr_merge",
          suggestion: None,
          solution: None,
          run: None,
          reflection: None,
        ))
      AutoMerge ->
        case
          state.deps.vcs.merge_pr(loop.repo, loop.active_pr_number, pr_title)
        {
          Ok(MergeSucceeded(sha)) -> {
            use #(saved, merged_run) <- result.try(finish_pr_merge(
              state,
              loop,
              sha,
              now,
            ))
            Ok(AdvanceOutcome(
              loop: saved,
              action: "pr_auto_merged",
              suggestion: None,
              solution: None,
              run: merged_run,
              reflection: None,
            ))
          }
          Ok(MergePending(_)) ->
            Ok(AdvanceOutcome(
              loop:,
              action: "awaiting_pr_checks",
              suggestion: None,
              solution: None,
              run: None,
              reflection: None,
            ))
          Error(reason) -> Error(WorkerInternal(reason))
        }
    }
  }
  case state.deps.vcs.name, loop.active_pr_number {
    "github", Some(pr_num) ->
      case state.deps.vcs.get_pr_status(loop.repo, pr_num) {
        Ok(PrOpen) -> try_auto_merge()
        Ok(PrMerged(sha)) -> {
          use #(saved, merged_run) <- result.try(finish_pr_merge(
            state,
            loop,
            sha,
            now,
          ))
          Ok(AdvanceOutcome(
            loop: saved,
            action: "pr_merge_detected",
            suggestion: None,
            solution: None,
            run: merged_run,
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
    _, _ -> try_auto_merge()
  }
}

fn do_record_merge(
  state: State,
  run_id: String,
  commit_sha_opt: Option(String),
) -> Result(Loop, WorkerError) {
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
  let trimmed_opt = case commit_sha_opt {
    Some(raw) ->
      case string.trim(raw) {
        "" -> None
        non_empty -> Some(non_empty)
      }
    None -> None
  }
  use verified_sha <- result.try(case trimmed_opt {
    None -> {
      let pr_title =
        "[open-loop] "
        <> loop.name
        <> " (cycle "
        <> int.to_string(loop.cycle)
        <> ")"
      case state.deps.vcs.merge_pr(loop.repo, loop.active_pr_number, pr_title) {
        Ok(MergeSucceeded(sha)) -> Ok(sha)
        Ok(MergePending(reason)) -> Error(WorkerConflict(reason))
        Error(reason) -> Error(WorkerInternal(reason))
      }
    }
    Some(raw) -> {
      use commit_sha <- result.try(
        model.validate_commit_sha(raw) |> result.map_error(WorkerInvalid),
      )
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
                <> " is still open; omit commit_sha to merge directly or merge on GitHub first",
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
      }
    }
  })
  let now = now_ms()
  use next <- result.try(
    model.transition(loop, LoopPrMerged(verified_sha), now)
    |> result.map_error(WorkerConflict),
  )
  let merged_run = BuildRun(..run, status: "merged", finished_at_ms: Some(now))
  use _ <- result.try(
    store.put_run(state.deps.store, merged_run)
    |> result.map_error(map_store_err),
  )
  use saved <- result.try(save_loop(state, next))
  publish_loop(state, "loop.pr_merged", saved, now)
  notify_monoid_reflect(state.deps, saved, verified_sha)
  Ok(saved)
}

fn step_reflect_prompt(
  state: State,
  loop: Loop,
  force_prompt: Bool,
) -> #(State, Result(AdvanceOutcome, WorkerError)) {
  let now = now_ms()
  case ensure_monoid_chat(state, loop, now) {
    Error(e) -> #(state, Error(e))
    Ok(#(loop1, chat_ref, _)) -> {
      let sha = option.unwrap(loop1.pending_merge_sha, "merged")
      let #(prompt_key, action) = case loop1.post_merge_metric {
        Some(v) -> #(
          "reflecting:" <> int.to_string(loop1.cycle) <> ":" <> int.to_string(v),
          "awaiting_monoid_reflection",
        )
        None -> #(
          "reflecting:" <> int.to_string(loop1.cycle) <> ":wait",
          "awaiting_post_merge_signal",
        )
      }
      let next_state =
        maybe_prompt_monoid(
          state,
          chat_ref,
          prompt_key,
          monoid.reflect_prompt(loop1, sha, loop1.post_merge_metric),
          force_prompt,
        )
      #(
        next_state,
        Ok(AdvanceOutcome(
          loop: loop1,
          action:,
          suggestion: None,
          solution: None,
          run: None,
          reflection: None,
        )),
      )
    }
  }
}

fn do_create_reflection(
  state: State,
  learning: String,
  next_action: String,
  metric_after_opt: Option(Int),
) -> Result(#(Loop, Reflection), WorkerError) {
  use loop <- result.try(load_loop(state))
  use _ <- result.try(case loop.stage {
    Reflecting -> Ok(Nil)
    other ->
      Error(WorkerConflict(
        "cannot submit reflection in stage " <> model.stage_to_string(other),
      ))
  })
  use after <- result.try(
    case metric_after_opt |> option.or(loop.post_merge_metric) {
      Some(v) -> Ok(v)
      None ->
        Error(WorkerConflict(
          "fresh post-merge metric is required (pass metric_after or ingest a post-merge signal first)",
        ))
    },
  )
  let now = now_ms()
  use runs <- result.try(
    store.list_runs(state.deps.store, state.loop_id)
    |> result.map_error(map_store_err),
  )
  let cycle_run =
    runs |> list.filter(fn(r) { r.cycle == loop.cycle }) |> list.last
  let #(build_run_id, before) = case cycle_run {
    Ok(r) -> #(r.id, r.metric_before)
    Error(_) -> #("run_unknown", loop.baseline_value)
  }
  let verdict = model.evaluate_verdict(before, after, loop.target_value)
  let reached =
    model.goal_reached(loop.baseline_value, after, loop.target_value)
  let ev = case reached {
    True -> GoalConverged
    False ->
      case loop.cycle >= loop.max_cycles {
        True -> MaxCyclesReached
        False -> ContinueNextCycle
      }
  }
  let loop_with_after = Loop(..loop, current_value: after)
  use next_loop <- result.try(
    model.transition(loop_with_after, ev, now)
    |> result.map_error(WorkerConflict),
  )
  let reflection =
    Reflection(
      id: "ref_" <> int.to_string(now) <> "_" <> random_hex(4),
      loop_id: state.loop_id,
      build_run_id:,
      cycle: loop.cycle,
      merge_commit_sha: option.unwrap(loop.pending_merge_sha, "merged"),
      metric_before: before,
      metric_after: after,
      target_value: loop.target_value,
      verdict:,
      learning:,
      next_action:,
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
  case saved_loop.stage, saved_loop.monoid_chat {
    Converged, Some(chat_ref) | Exhausted, Some(chat_ref) -> {
      let deps = state.deps
      let _ =
        process.spawn_unlinked(fn() {
          let _ = deps.monoid.archive_chat(chat_ref)
          Nil
        })
      Nil
    }
    _, _ -> Nil
  }
  Ok(#(saved_loop, saved_ref))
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
    store.Conflict(m) -> WorkerConflict(m)
    store.IoError(m) -> WorkerInternal("storage error: " <> m)
    store.DecodeError(m) -> WorkerInternal("corrupt record: " <> m)
  }
}

@external(erlang, "open_loop_ffi", "now_ms")
fn now_ms() -> Int

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String
