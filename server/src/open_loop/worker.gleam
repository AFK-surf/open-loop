//// Per-loop OTP Worker Actor: single-writer owner of one loop's 4-stage lifecycle.
////
//// Strictly deterministic, zero-LLM, zero-sandbox control plane:
////   - Each loop binds 1:1 to a persistent Monoid Agent Chat (`loop.monoid_chat`).
////   - All intelligent work (metric measurement, root-cause suggestions, solution plans,
////     implementation + PR authoring, and post-merge reflections) runs in the Monoid Chat
////     and reports back via Open Loop's MCP/REST tools (`signal_ingest`, `suggestion_create`,
////     `solution_create`, `run_report_pr`, `reflection_create`).
////   - Open Loop deterministically orchestrates chat wakeups (retrying on dispatch failure
////     or restart), solution approval dispatch, automatic PR merge (`merge_policy = auto`
////     default, strictly binding URL + repo + PR number + head SHA), convergence checks,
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
import open_loop/actor_call
import open_loop/broker/lease
import open_loop/broker/port as broker
import open_loop/events.{type Hub, Event}
import open_loop/model.{
  type BuildRun, type Loop, type LoopWait, type Reflection, type Signal,
  type Solution, type Suggestion, AutoMerge, AwaitingPrReview, BuildFailed,
  BuildRun, Building, ContinueNextCycle, Converged, Exhausted, GoalConverged,
  Loop, LoopWait, ManualReview, MaxCyclesReached, Observing, PauseRequested,
  Paused, Planning, PrClosedWithoutMerge, PrMerged as LoopPrMerged, PrOpened,
  Reflecting, Reflection, ResumeRequested, Signal, SignalsReady, Solution,
  SolutionApproved, Suggesting, Suggestion, SuggestionSelected,
}
import open_loop/monoid.{type MonoidClient}
import open_loop/request_budget.{type Budget}
import open_loop/storage/loop_fence
import open_loop/storage/port as storage
import open_loop/store.{type Store}
import open_loop/vcs.{
  type VcsProvider, ChecksFailed, ChecksPassed, ChecksPending, MergePending,
  MergeSucceeded, PrClosed, PrMerged, PrOpen,
}

pub type RuntimeDeps {
  RuntimeDeps(store: Store, hub: Hub, monoid: MonoidClient, vcs: VcsProvider)
}

pub type StartArgs {
  StartArgs(Loop, RuntimeDeps, Option(#(broker.Broker, lease.Lease)))
}

pub type WorkerError {
  WorkerBusy
  WorkerUnavailable(String)
  WorkerOutcomeUnknown(String)
  WorkerNotFound(String)
  WorkerConflict(String)
  WorkerInvalid(String)
  WorkerInternal(String)
}

pub opaque type Worker {
  Worker(
    subject: Subject(Message),
    deadline: Option(Int),
    budget: Option(Budget),
  )
}

pub type LoopPatch {
  LoopPatch(
    name: Option(String),
    instructions: Option(String),
    base_branch: Option(String),
    metrics: Option(List(model.LoopMetric)),
    max_cycles: Option(Int),
    cadence_ms: Option(Int),
    merge_policy: Option(model.MergePolicy),
    merge_method: Option(model.MergeMethod),
    monoid_station: Option(String),
    monoid_runtime: Option(String),
    monoid_model: Option(String),
    monoid_preset: Option(String),
  )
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
  Adopt
  AdoptionExpired
  StopUnclaimed
  Request(deadline: Int, budget: Option(Budget), message: Message)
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
    head_sha: Option(String),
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
    metrics_after: Dict(String, Int),
    reply: Subject(Result(#(Loop, Reflection), WorkerError)),
  )
  UpdateLoop(patch: LoopPatch, reply: Subject(Result(Loop, WorkerError)))
  Pause(reply: Subject(Result(Loop, WorkerError)))
  Resume(reply: Subject(Result(Loop, WorkerError)))
  Advance(reply: Subject(Result(AdvanceOutcome, WorkerError)))
  RebindChat(reply: Subject(Result(Loop, WorkerError)))
  PromptFinished(key: String, chat_ref: String, outcome: Result(Nil, String))
  BuildDispatched(run_id: String)
  BuildDispatchFailed(run_id: String, reason: String)
  ChatUrlResolved(expected_ref: String, outcome: Result(Option(String), String))
  Tick(epoch: Int)
  YieldLease
  LeaseLost
}

const max_log_excerpt_length = 16_384

/// Per-stage SLA before the watchdog sends a follow-up reminder.
const default_stage_sla_ms = 1_800_000

const building_stage_sla_ms = 21_600_000

const max_stage_prompt_retries = 2

const max_pr_feedback_retries = 3

const min_github_poll_ms = 30_000

type WatchdogDecision {
  WatchdogSendFresh
  WatchdogWithinSla
  WatchdogRetry(attempt: Int)
  WatchdogUnresponsive
}

type State {
  State(
    loop_id: String,
    deps: RuntimeDeps,
    coordination: Option(#(broker.Broker, lease.Lease)),
    self: Subject(Message),
    adoption: Option(#(Loop, process.Timer)),
    last_prompt_key: Option(String),
    prompt_in_flight: Option(String),
    chat_url_resolving: Bool,
    chat_url_backoff_until_ms: Int,
    vcs_backoff_until_ms: Int,
    pr_feedback_key: Option(String),
    pr_feedback_count: Int,
    chat_rebind_attempts: Int,
    yield_requested: Bool,
    tick_epoch: Int,
    cadence_ms: Int,
  )
}

/// Entrypoint for `factory_supervisor.worker_child(worker.start_supervised)`.
/// A starter can die after the factory has created this child. Arm cadence and
/// renewal only after the registry has adopted it.
pub fn start_supervised(
  arg: StartArgs,
) -> Result(actor.Started(Worker), actor.StartError) {
  let StartArgs(loop, deps, coordination) = arg
  actor.new_with_initialiser(2000, fn(self) {
    let timer = process.send_after(self, 2000, AdoptionExpired)
    actor.initialised(State(
      loop_id: loop.id,
      deps:,
      coordination:,
      self:,
      adoption: Some(#(loop, timer)),
      last_prompt_key: None,
      prompt_in_flight: None,
      chat_url_resolving: False,
      chat_url_backoff_until_ms: 0,
      vcs_backoff_until_ms: 0,
      pr_feedback_key: None,
      pr_feedback_count: 0,
      chat_rebind_attempts: 0,
      yield_requested: False,
      tick_epoch: 1,
      cadence_ms: loop.cadence_ms,
    ))
    |> actor.returning(Worker(subject: self, deadline: None, budget: None))
    |> Ok
  })
  |> actor.on_message(handle)
  |> actor.start
}

fn schedule_if_autonomous(
  self: Subject(Message),
  deps: RuntimeDeps,
  loop: Loop,
  epoch: Int,
  backoff_until_ms: Int,
) -> Nil {
  case model.is_autonomous_active(loop) {
    True -> {
      let base_delay = case
        loop.stage == AwaitingPrReview
        && vcs.is_github_provider(deps.vcs)
        && loop.cadence_ms < min_github_poll_ms
      {
        True -> min_github_poll_ms
        False -> loop.cadence_ms
      }
      let now = now_ms()
      let delay = case backoff_until_ms > now {
        True -> int.max(base_delay, backoff_until_ms - now)
        False -> base_delay
      }
      let _ = process.send_after(self, delay, Tick(epoch))
      Nil
    }
    False -> Nil
  }
}

/// A caller can supply an earlier end-to-end deadline.
pub fn with_deadline(worker: Worker, deadline: Int) -> Worker {
  Worker(..worker, deadline: Some(deadline))
}

pub fn with_budget(worker: Worker, budget: Budget) -> Worker {
  Worker(..worker, budget: Some(budget))
}

fn call_operation(
  worker: Worker,
  storage_calls: Int,
  other_io_ms: Int,
  message: fn(Subject(Result(a, WorkerError))) -> Message,
) -> Result(a, WorkerError) {
  let now = broker.monotonic_ms()
  // Count individual store calls, including the standalone S3 path where
  // replacing a Loop with children is a child write followed by GET and CAS.
  // Allow Redis checks around each durable step in the leased path.
  let deadline =
    now + storage_calls * { storage.operation_timeout_ms + 2000 } + other_io_ms
  let deadline = case worker.deadline {
    Some(caller_deadline) -> int.min(deadline, caller_deadline)
    None -> deadline
  }
  case deadline <= now {
    True -> Error(WorkerBusy)
    False ->
      case
        actor_call.call(worker.subject, deadline - now, fn(reply) {
          Request(deadline, worker.budget, message(reply))
        })
      {
        Ok(outcome) -> outcome
        Error(actor_call.Unavailable)
        | Error(actor_call.Exited(process.Normal)) -> Error(WorkerBusy)
        Error(actor_call.TimedOut) ->
          case worker.budget {
            Some(budget) ->
              case request_budget.expire(budget) {
                True ->
                  Error(WorkerOutcomeUnknown(
                    "timed out after dispatch; check the loop before retrying",
                  ))
                False ->
                  Error(WorkerUnavailable(
                    "timed out before the loop worker started the operation",
                  ))
              }
            None ->
              Error(WorkerOutcomeUnknown(
                "timed out waiting for the loop worker; check the loop before retrying",
              ))
          }
        Error(actor_call.Exited(_)) ->
          case worker.budget {
            Some(budget) ->
              case request_budget.expire(budget) {
                False ->
                  Error(WorkerUnavailable("loop worker exited before execution"))
                True ->
                  Error(WorkerOutcomeUnknown(
                    "the loop worker exited after dispatch; check the loop before retrying",
                  ))
              }
            None ->
              Error(WorkerOutcomeUnknown(
                "the loop worker exited before reporting the outcome; check the loop before retrying",
              ))
          }
      }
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
  call_operation(worker, 4, 4000, IngestSignal(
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
  call_operation(worker, 5, 4000, CreateSuggestion(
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
  call_operation(worker, 6, 120_000, SelectSuggestion(suggestion_id:, reply: _))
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
  call_operation(worker, 6, 4000, CreateSolution(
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
  call_operation(worker, 10, 120_000, ApproveSolution(solution_id:, reply: _))
}

pub fn report_pr(
  worker: Worker,
  run_id: String,
  pr_url: String,
  pr_number: Option(Int),
  head_sha: Option(String),
  test_summary: String,
  log_excerpt: String,
) -> Result(#(Loop, BuildRun), WorkerError) {
  call_operation(worker, 8, 180_000, ReportPr(
    run_id:,
    pr_url:,
    pr_number:,
    head_sha:,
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
  call_operation(worker, 14, 180_000, RecordMerge(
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
  metrics_after: Dict(String, Int),
) -> Result(#(Loop, Reflection), WorkerError) {
  call_operation(worker, 5, 4000, CreateReflection(
    learning:,
    next_action:,
    metric_after:,
    metrics_after:,
    reply: _,
  ))
}

pub fn update_loop(
  worker: Worker,
  patch: LoopPatch,
) -> Result(Loop, WorkerError) {
  call_operation(worker, 3, 4000, UpdateLoop(patch:, reply: _))
}

pub fn pause(worker: Worker) -> Result(Loop, WorkerError) {
  call_operation(worker, 5, 4000, Pause(reply: _))
}

pub fn owner_pid(worker: Worker) -> Result(Pid, Nil) {
  process.subject_owner(worker.subject)
}

pub fn resume(worker: Worker) -> Result(Loop, WorkerError) {
  call_operation(worker, 3, 4000, Resume(reply: _))
}

pub fn advance(worker: Worker) -> Result(AdvanceOutcome, WorkerError) {
  call_operation(worker, 18, 180_000, Advance(reply: _))
}

pub fn rebind_chat(worker: Worker) -> Result(Loop, WorkerError) {
  call_operation(worker, 8, 120_000, RebindChat(reply: _))
}

pub fn adopt(worker: Worker) -> Nil {
  process.send(worker.subject, Adopt)
}

pub fn stop_unclaimed(worker: Worker) -> Nil {
  process.send(worker.subject, StopUnclaimed)
}

pub fn yield_lease(worker: Worker) -> Nil {
  process.send(worker.subject, YieldLease)
}

fn current_lease(state: State) -> Result(Bool, String) {
  case state.coordination {
    None -> Ok(True)
    Some(#(broker, held)) ->
      dependency_call(fn() { lease.token_status(broker, held) }, fn() {
        Error("Redis broker unavailable")
      })
  }
}

fn lease_is_current(state: State) -> Bool {
  current_lease(state) == Ok(True)
}

fn release_lease(state: State) -> actor.Next(State, Message) {
  case state.coordination {
    None -> Nil
    Some(#(broker, held)) -> {
      let _ = lease.release(broker, held)
      Nil
    }
  }
  actor.stop()
}

fn handle(state: State, msg: Message) -> actor.Next(State, Message) {
  case msg, state.adoption {
    Adopt, Some(#(loop, timer)) -> {
      let _ = process.cancel_timer(timer)
      let self = state.self
      case state.coordination {
        Some(#(broker, held)) ->
          lease.keep_alive(broker, held, process.self(), fn() {
            process.send(self, LeaseLost)
          })
        None -> Nil
      }
      schedule_if_autonomous(state.self, state.deps, loop, state.tick_epoch, 0)
      actor.continue(State(..state, adoption: None))
    }
    AdoptionExpired, Some(_) | StopUnclaimed, _ -> release_lease(state)
    Adopt, None | AdoptionExpired, None -> actor.continue(state)
    Request(_, _, message), Some(_) -> {
      reject_request(message, WorkerBusy)
      actor.continue(state)
    }
    _, Some(_) -> actor.continue(state)
    _, None -> handle_owned(state, msg)
  }
}

fn handle_owned(state: State, msg: Message) -> actor.Next(State, Message) {
  case msg, state.coordination {
    Request(deadline, budget, message), _ ->
      case current_lease(state) {
        Error(_) -> {
          reject_request(message, WorkerUnavailable("Redis broker unavailable"))
          actor.continue(state)
        }
        Ok(False) -> {
          reject_request(message, WorkerBusy)
          release_lease(state)
        }
        Ok(True) ->
          case
            broker.monotonic_ms() < deadline
            && case budget {
              Some(budget) -> request_budget.admit(budget)
              None -> True
            }
          {
            True -> handle_operation(state, message)
            False -> {
              reject_request(
                message,
                WorkerUnavailable("request deadline expired before execution"),
              )
              actor.continue(state)
            }
          }
      }
    LeaseLost, _ -> release_lease(state)
    YieldLease, _ ->
      case state.prompt_in_flight {
        None -> release_lease(state)
        Some(_) -> actor.continue(State(..state, yield_requested: True))
      }
    _, None -> handle_operation(state, msg)
    _, Some(_) ->
      case lease_is_current(state) {
        True -> handle_operation(state, msg)
        False -> {
          reject_request(msg, WorkerBusy)
          release_lease(state)
        }
      }
  }
}

fn reject_request(msg: Message, error: WorkerError) -> Nil {
  case msg {
    IngestSignal(reply:, ..) -> process.send(reply, Error(error))
    CreateSuggestion(reply:, ..) -> process.send(reply, Error(error))
    SelectSuggestion(reply:, ..) -> process.send(reply, Error(error))
    CreateSolution(reply:, ..) -> process.send(reply, Error(error))
    ApproveSolution(reply:, ..) -> process.send(reply, Error(error))
    ReportPr(reply:, ..) -> process.send(reply, Error(error))
    RecordMerge(reply:, ..) -> process.send(reply, Error(error))
    CreateReflection(reply:, ..) -> process.send(reply, Error(error))
    UpdateLoop(reply:, ..) -> process.send(reply, Error(error))
    Pause(reply) -> process.send(reply, Error(error))
    Resume(reply) -> process.send(reply, Error(error))
    Advance(reply) -> process.send(reply, Error(error))
    RebindChat(reply) -> process.send(reply, Error(error))
    _ -> Nil
  }
}

fn handle_operation(state: State, msg: Message) -> actor.Next(State, Message) {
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
      case res {
        Ok(_) ->
          actor.continue(
            State(
              ..state,
              last_prompt_key: None,
              prompt_in_flight: None,
              pr_feedback_key: None,
            ),
          )
        Error(_) -> actor.continue(state)
      }
    }
    SelectSuggestion(suggestion_id, reply) -> {
      let #(next_state, res) = do_select_suggestion(state, suggestion_id)
      process.send(reply, res)
      actor.continue(next_state)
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
      case res {
        Ok(_) ->
          actor.continue(
            State(
              ..state,
              last_prompt_key: None,
              prompt_in_flight: None,
              pr_feedback_key: None,
            ),
          )
        Error(_) -> actor.continue(state)
      }
    }
    ApproveSolution(solution_id, reply) -> {
      let #(next_state, res) = do_approve_solution(state, solution_id)
      process.send(reply, res)
      actor.continue(next_state)
    }
    ReportPr(
      run_id,
      pr_url,
      pr_number,
      head_sha,
      test_summary,
      log_excerpt,
      reply,
    ) -> {
      let result_with_head_change =
        do_report_pr(
          state,
          run_id,
          pr_url,
          pr_number,
          head_sha,
          test_summary,
          log_excerpt,
        )
      process.send(
        reply,
        result.map(result_with_head_change, fn(reported) {
          #(reported.0, reported.1)
        }),
      )
      case result_with_head_change {
        Ok(#(_, _, head_changed)) ->
          actor.continue(
            State(
              ..state,
              last_prompt_key: None,
              prompt_in_flight: case state.prompt_in_flight {
                Some(key) ->
                  case is_pr_feedback_key(key) {
                    True -> Some(key)
                    False -> None
                  }
                None -> None
              },
              pr_feedback_key: None,
              pr_feedback_count: case head_changed {
                True -> 0
                False -> state.pr_feedback_count
              },
            ),
          )
        Error(_) -> actor.continue(state)
      }
    }
    RecordMerge(run_id, commit_sha, reply) -> {
      let #(next_state, res) = do_record_merge(state, run_id, commit_sha)
      process.send(reply, res)
      actor.continue(next_state)
    }
    CreateReflection(learning, next_action, metric_after, metrics_after, reply) -> {
      let res =
        do_create_reflection(
          state,
          learning,
          next_action,
          metric_after,
          metrics_after,
        )
      process.send(reply, res)
      case res {
        Ok(_) ->
          actor.continue(
            State(
              ..state,
              last_prompt_key: None,
              prompt_in_flight: None,
              pr_feedback_key: None,
            ),
          )
        Error(_) -> actor.continue(state)
      }
    }
    UpdateLoop(patch, reply) -> {
      let #(next_state, res) = do_update_loop(state, patch)
      process.send(reply, res)
      actor.continue(next_state)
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
          schedule_if_autonomous(state.self, state.deps, saved, next_epoch, 0)
          actor.continue(
            State(
              ..state,
              last_prompt_key: None,
              prompt_in_flight: None,
              vcs_backoff_until_ms: 0,
              pr_feedback_key: None,
              pr_feedback_count: 0,
              chat_rebind_attempts: 0,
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
    RebindChat(reply) -> {
      let #(next_state, res) = do_rebind_chat(state)
      process.send(reply, res)
      actor.continue(next_state)
    }
    PromptFinished(key, chat_ref, outcome) ->
      finish_dispatch(on_prompt_finished(state, key, chat_ref, outcome))
    BuildDispatched(run_id) ->
      finish_dispatch(on_build_dispatched(state, run_id))
    BuildDispatchFailed(run_id, reason) ->
      finish_dispatch(on_build_dispatch_failed(state, run_id, reason))
    ChatUrlResolved(expected_ref, outcome) ->
      actor.continue(on_chat_url_resolved(state, expected_ref, outcome))
    Tick(epoch) -> actor.continue(on_tick(state, epoch))
    YieldLease
    | LeaseLost
    | Adopt
    | AdoptionExpired
    | StopUnclaimed
    | Request(..) -> actor.continue(state)
  }
}

fn finish_dispatch(state: State) -> actor.Next(State, Message) {
  case state.yield_requested && state.prompt_in_flight == None {
    True -> release_lease(state)
    False -> actor.continue(state)
  }
}

fn do_update_loop(
  state: State,
  patch: LoopPatch,
) -> #(State, Result(Loop, WorkerError)) {
  let now = now_ms()
  let res = {
    use _ <- result.try(case patch {
      LoopPatch(
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
      ) -> Error(WorkerInvalid("at least one updatable field is required"))
      _ -> Ok(Nil)
    })
    use loop <- result.try(load_loop(state))
    use _ <- result.try(case loop.stage {
      Converged | Exhausted ->
        Error(WorkerConflict("cannot update a terminal loop"))
      _ -> Ok(Nil)
    })
    let base_branch = option.unwrap(patch.base_branch, loop.base_branch)
    let has_active_build_or_pr =
      loop.stage == Building
      || loop.stage == AwaitingPrReview
      || loop.paused_from == Some(Building)
      || loop.paused_from == Some(AwaitingPrReview)
      || option.is_some(loop.active_pr_url)
    use _ <- result.try(
      case base_branch != loop.base_branch && has_active_build_or_pr {
        True ->
          Error(WorkerConflict(
            "cannot change base_branch while a build or pull request is active",
          ))
        False -> Ok(Nil)
      },
    )
    let max_cycles = option.unwrap(patch.max_cycles, loop.max_cycles)
    use _ <- result.try(case max_cycles >= loop.cycle {
      True -> Ok(Nil)
      False ->
        Error(WorkerInvalid("max_cycles must be at least the current cycle"))
    })

    let merge_policy = option.unwrap(patch.merge_policy, loop.merge_policy)
    let enabled_auto_merge =
      loop.merge_policy == ManualReview && merge_policy == AutoMerge
    let wake = loop.stage == AwaitingPrReview && enabled_auto_merge
    let waiting_for_review =
      loop.stage == AwaitingPrReview
      || { loop.stage == Paused && loop.paused_from == Some(AwaitingPrReview) }
    let wait = case waiting_for_review && enabled_auto_merge, loop.wait {
      True, Some(LoopWait(code: "awaiting_human_review", ..)) -> None
      _, _ ->
        case loop.stage, loop.merge_policy, merge_policy {
          AwaitingPrReview, AutoMerge, ManualReview ->
            wait_for_action("awaiting_human_review", now)
          _, _, _ -> loop.wait
        }
    }
    let updated =
      Loop(
        ..loop,
        name: option.unwrap(patch.name, loop.name),
        instructions: option.unwrap(patch.instructions, loop.instructions),
        base_branch:,
        max_cycles:,
        cadence_ms: option.unwrap(patch.cadence_ms, loop.cadence_ms),
        merge_policy:,
        merge_method: option.unwrap(patch.merge_method, loop.merge_method),
        monoid: model.MonoidChatConfig(
          station: patch_override(loop.monoid.station, patch.monoid_station),
          runtime: patch_override(loop.monoid.runtime, patch.monoid_runtime),
          model: patch_override(loop.monoid.model, patch.monoid_model),
          preset: patch_override(loop.monoid.preset, patch.monoid_preset),
        ),
        wait:,
        updated_at_ms: now,
      )
    let updated = case patch.metrics {
      None -> updated
      Some(definitions) -> {
        let metrics =
          model.apply_metric_updates(
            definitions,
            model.metrics_snapshot(loop.metrics),
          )
        Loop(
          ..updated,
          metrics:,
          post_merge_metrics: model.filter_defined_metrics(
            metrics,
            loop.post_merge_metrics,
          ),
          post_merge_metric: None,
        )
        |> model.sync_primary_fields
      }
    }
    use saved <- result.try(save_loop(state, loop, updated))
    publish_loop(state, "loop.updated", saved, now)
    Ok(#(saved, wake, saved.cadence_ms != loop.cadence_ms))
  }

  case res {
    Error(e) -> #(state, Error(e))
    Ok(#(saved, wake, cadence_changed)) -> {
      let next_state = case wake || cadence_changed {
        False -> state
        True -> {
          let epoch = state.tick_epoch + 1
          case wake {
            True -> {
              let delay = int.max(50, state.vcs_backoff_until_ms - now)
              let _ = process.send_after(state.self, delay, Tick(epoch))
              Nil
            }
            False ->
              schedule_if_autonomous(
                state.self,
                state.deps,
                saved,
                epoch,
                state.vcs_backoff_until_ms,
              )
          }
          State(..state, tick_epoch: epoch, cadence_ms: saved.cadence_ms)
        }
      }
      #(next_state, Ok(saved))
    }
  }
}

fn patch_override(
  current: Option(String),
  update: Option(String),
) -> Option(String) {
  case option.map(update, string.trim) {
    None -> current
    Some("") -> None
    Some(value) -> Some(value)
  }
}

fn is_chat_gone_error(err: String) -> Bool {
  let lower = string.lowercase(err)
  string.contains(lower, "no longer active on station")
  || string.contains(lower, "chat not found")
  || string.contains(lower, "session not found")
  || string.contains(lower, "chat is archived")
  || string.contains(lower, "task gone")
}

fn stage_sla_ms(stage: model.LoopStage) -> Int {
  case stage {
    Building -> building_stage_sla_ms
    _ -> default_stage_sla_ms
  }
}

fn evaluate_stage_watchdog(
  loop: Loop,
  force_prompt: Bool,
  now: Int,
) -> WatchdogDecision {
  case force_prompt, loop.last_prompt_at_ms {
    True, _ -> WatchdogSendFresh
    False, None -> WatchdogSendFresh
    False, Some(sent_at) ->
      case now - sent_at >= stage_sla_ms(loop.stage) {
        False -> WatchdogWithinSla
        True ->
          case loop.prompt_retry_count < max_stage_prompt_retries {
            True -> WatchdogRetry(loop.prompt_retry_count + 1)
            False -> WatchdogUnresponsive
          }
      }
  }
}

fn mark_prompt_dispatched(
  state: State,
  loop: Loop,
  next_retry_count: Int,
  now: Int,
) -> Loop {
  let updated =
    Loop(
      ..loop,
      last_prompt_at_ms: Some(now),
      prompt_retry_count: next_retry_count,
      updated_at_ms: now,
    )
  case save_loop(state, loop, updated) {
    Ok(saved) -> saved
    Error(_) -> loop
  }
}

fn prompt_key_matches_stage(key: String, loop: Loop) -> Bool {
  let prefix =
    model.stage_to_string(loop.stage) <> ":" <> int.to_string(loop.cycle)
  string.starts_with(key, prefix)
}

fn do_rebind_chat(state: State) -> #(State, Result(Loop, WorkerError)) {
  let now = now_ms()
  case load_loop(state) {
    Error(e) -> #(state, Error(e))
    Ok(Loop(stage: Converged, ..)) | Ok(Loop(stage: Exhausted, ..)) -> #(
      state,
      Error(WorkerConflict("cannot rebind session on a finished loop")),
    )
    Ok(loop) -> {
      // Best-effort archive of previous session so two sessions don't concurrently write to one loop.
      case loop.monoid_chat {
        Some(old_ref) -> {
          let deps = state.deps
          let _ =
            process.spawn_unlinked(fn() {
              let _ =
                safe_call(fn() { deps.monoid.archive_chat(old_ref) }, fn(_) {
                  Ok(Nil)
                })
              Nil
            })
          Nil
        }
        None -> Nil
      }
      let cleared =
        Loop(
          ..loop,
          monoid_chat: None,
          monoid_chat_url: None,
          wait: None,
          last_prompt_at_ms: None,
          prompt_retry_count: 0,
          updated_at_ms: now,
        )
      case save_loop(state, loop, cleared) {
        Error(e) -> #(state, Error(e))
        Ok(saved_cleared) ->
          case ensure_monoid_chat(state, saved_cleared, now) {
            Error(e) -> #(
              State(
                ..state,
                last_prompt_key: None,
                prompt_in_flight: None,
                chat_rebind_attempts: 0,
              ),
              Error(e),
            )
            Ok(#(bound, _ref, _)) -> {
              let reset_state =
                State(
                  ..state,
                  last_prompt_key: None,
                  prompt_in_flight: None,
                  chat_rebind_attempts: 0,
                )
              case bound.stage {
                // ensure_monoid_chat already delivered observe_prompt synchronously for Observing.
                Observing -> {
                  let stamped =
                    mark_prompt_dispatched(reset_state, bound, 0, now)
                  #(reset_state, Ok(stamped))
                }
                // For non-Observing active stages, immediately dispatch the current stage task to the fresh session.
                Suggesting | Planning | Building | Reflecting -> {
                  let #(after_state, adv_res) = do_advance(reset_state, True)
                  case adv_res {
                    Ok(outcome) -> #(after_state, Ok(outcome.loop))
                    Error(_) -> #(after_state, Ok(bound))
                  }
                }
                _ -> #(reset_state, Ok(bound))
              }
            }
          }
      }
    }
  }
}

fn is_pr_feedback_key(key: String) -> Bool {
  string.starts_with(key, "pr_feedback:")
}

fn on_prompt_finished(
  state: State,
  key: String,
  chat_ref: String,
  outcome: Result(Nil, String),
) -> State {
  let now = now_ms()
  let cleared_inflight = case state.prompt_in_flight {
    Some(k) if k == key -> None
    other -> other
  }
  let is_pr_feedback = is_pr_feedback_key(key)
  case outcome {
    _ if is_pr_feedback && state.pr_feedback_key != Some(key) ->
      State(..state, prompt_in_flight: cleared_inflight)
    Ok(Nil) -> {
      case load_loop(state) {
        Ok(loop) -> {
          let _ = case
            !is_pr_feedback
            && loop.monoid_chat == Some(chat_ref)
            && prompt_key_matches_stage(key, loop)
          {
            True ->
              mark_prompt_dispatched(state, loop, loop.prompt_retry_count, now)
            False -> loop
          }
          Nil
        }
        Error(_) -> Nil
      }
      State(
        ..state,
        prompt_in_flight: cleared_inflight,
        last_prompt_key: Some(key),
        chat_rebind_attempts: 0,
      )
    }
    Error(err) -> {
      let state = case is_pr_feedback {
        True ->
          State(
            ..state,
            pr_feedback_key: None,
            pr_feedback_count: int.max(0, state.pr_feedback_count - 1),
          )
        False -> state
      }
      let matches_current_chat = case load_loop(state) {
        Ok(loop) -> loop.monoid_chat == Some(chat_ref)
        Error(_) -> False
      }
      case
        is_chat_gone_error(err)
        && state.chat_rebind_attempts < 1
        && matches_current_chat
      {
        True -> {
          case load_loop(state) {
            Ok(loop) if loop.monoid_chat == Some(chat_ref) -> {
              logging.log(
                logging.Warning,
                "Monoid chat gone for loop "
                  <> loop.id
                  <> "; clearing binding for automatic rebind ("
                  <> err
                  <> ")",
              )
              let cleared =
                Loop(
                  ..loop,
                  monoid_chat: None,
                  monoid_chat_url: None,
                  last_prompt_at_ms: None,
                  prompt_retry_count: 0,
                  updated_at_ms: now,
                )
              case save_loop(state, loop, cleared) {
                Ok(saved) -> publish_loop(state, "loop.updated", saved, now)
                Error(_) -> Nil
              }
            }
            _ -> Nil
          }
          State(
            ..state,
            prompt_in_flight: cleared_inflight,
            last_prompt_key: None,
            chat_rebind_attempts: state.chat_rebind_attempts + 1,
          )
        }
        False -> {
          case matches_current_chat, load_loop(state) {
            True, Ok(loop) -> {
              let _ =
                persist_wait_if_changed(
                  state,
                  loop,
                  Some(wait_for_internal(err, now)),
                  now,
                )
              Nil
            }
            _, _ -> Nil
          }
          State(
            ..state,
            prompt_in_flight: cleared_inflight,
            last_prompt_key: None,
          )
        }
      }
    }
  }
}

fn rearm(state: State) -> Nil {
  case state.cadence_ms > 0 {
    True -> {
      let base_delay = case
        vcs.is_github_provider(state.deps.vcs)
        && state.cadence_ms < min_github_poll_ms
      {
        True -> min_github_poll_ms
        False -> state.cadence_ms
      }
      let now = now_ms()
      let delay = case state.vcs_backoff_until_ms > now {
        True -> int.max(base_delay, state.vcs_backoff_until_ms - now)
        False -> base_delay
      }
      let _ = process.send_after(state.self, delay, Tick(state.tick_epoch))
      Nil
    }
    False -> Nil
  }
}

fn on_tick(state: State, epoch: Int) -> State {
  case epoch == state.tick_epoch {
    False -> state
    True -> {
      let now = now_ms()
      case state.vcs_backoff_until_ms > now {
        True -> {
          rearm(state)
          state
        }
        False -> {
          let #(next_state, res) = do_advance(state, False)
          case res {
            Ok(outcome) -> {
              schedule_if_autonomous(
                next_state.self,
                next_state.deps,
                outcome.loop,
                next_state.tick_epoch,
                next_state.vcs_backoff_until_ms,
              )
              State(..next_state, cadence_ms: outcome.loop.cadence_ms)
            }
            Error(WorkerConflict(_)) -> {
              case load_loop(next_state) {
                Ok(loop) ->
                  schedule_if_autonomous(
                    next_state.self,
                    next_state.deps,
                    loop,
                    next_state.tick_epoch,
                    next_state.vcs_backoff_until_ms,
                  )
                Error(_) -> rearm(next_state)
              }
              next_state
            }
            Error(WorkerNotFound(_)) -> next_state
            Error(_) -> {
              // Wait state & state-change warning are persisted centrally in do_advance.
              rearm(next_state)
              next_state
            }
          }
        }
      }
    }
  }
}

fn needs_remote_chat_upgrade(state: State, chat_ref: String) -> Bool {
  state.deps.monoid.name != "local"
  && string.starts_with(chat_ref, "monoid://local/")
}

fn ensure_monoid_chat(
  state: State,
  loop: Loop,
  now: Int,
) -> Result(#(Loop, String, Bool), WorkerError) {
  let create_and_bind = fn() {
    let prompt = case loop.stage {
      Observing -> monoid.observe_prompt(loop)
      other ->
        "Open Loop attached to '"
        <> loop.name
        <> "' (loop_id="
        <> loop.id
        <> ", repo="
        <> loop.repo
        <> ", cycle="
        <> int.to_string(loop.cycle)
        <> ", stage="
        <> model.stage_to_string(other)
        <> "). Current stage task follows."
    }
    let key =
      "bind:"
      <> int.to_string(loop.cycle)
      <> ":"
      <> model.stage_to_string(loop.stage)
    use _ <- result.try(
      case reserve_effect(state, loop, key, stage_sla_ms(loop.stage)) {
        Ok(True) -> Ok(Nil)
        Ok(False) ->
          Error(WorkerConflict("waiting for the previous chat binding attempt"))
        Error(error) -> Error(error)
      },
    )
    use #(chat_ref, chat_url) <- result.try(
      state.deps.monoid.ensure_chat(loop, prompt)
      |> result.map_error(WorkerInternal),
    )
    let clean_url =
      option.or(
        model.sanitize_http_url(chat_url),
        model.sanitize_http_url(Some(chat_ref)),
      )
    let bound =
      Loop(
        ..loop,
        monoid_chat: Some(chat_ref),
        monoid_chat_url: clean_url,
        last_prompt_at_ms: case state.coordination, loop.stage {
          Some(_), Observing -> Some(now)
          _, _ -> loop.last_prompt_at_ms
        },
        updated_at_ms: now,
      )
    use saved <- result.try(save_loop(state, loop, bound))
    publish_loop(state, "loop.chat_bound", saved, now)
    Ok(#(saved, chat_ref, True))
  }
  case loop.monoid_chat {
    Some(chat_ref) ->
      case needs_remote_chat_upgrade(state, chat_ref) {
        // Loop was previously created in zero-config local mode; upgrade to a real remote Monoid chat
        // using the loop's stable idempotency key when OPEN_LOOP_MONOID_MCP_URL is later configured.
        True -> create_and_bind()
        False -> Ok(#(loop, chat_ref, False))
      }
    None -> create_and_bind()
  }
}

fn maybe_backfill_chat_url(state: State, loop: Loop) -> State {
  let is_active_stage = case loop.stage {
    Observing
    | Suggesting
    | Planning
    | Building
    | AwaitingPrReview
    | Reflecting -> True
    Converged | Exhausted | Paused -> False
  }
  let now = now_ms()
  case
    is_active_stage,
    loop.monoid_chat_url,
    loop.monoid_chat,
    state.chat_url_resolving,
    now >= state.chat_url_backoff_until_ms,
    state.deps.monoid.name != "local"
  {
    True, None, Some(chat_ref), False, True, True ->
      case needs_remote_chat_upgrade(state, chat_ref) {
        True -> state
        False -> {
          let reply_to = state.self
          let deps = state.deps
          let _ =
            process.spawn_unlinked(fn() {
              let outcome =
                safe_call(fn() { deps.monoid.resolve_chat_url(loop) }, fn(err) {
                  Error("Monoid resolve_chat_url crashed: " <> err)
                })
              process.send(reply_to, ChatUrlResolved(chat_ref, outcome))
            })
          State(..state, chat_url_resolving: True)
        }
      }
    _, _, _, _, _, _ -> state
  }
}

fn on_chat_url_resolved(
  state: State,
  expected_ref: String,
  outcome: Result(Option(String), String),
) -> State {
  let now = now_ms()
  let next_state = State(..state, chat_url_resolving: False)
  case outcome {
    Ok(Some(raw_url)) ->
      case model.sanitize_http_url(Some(raw_url)), load_loop(next_state) {
        Some(url), Ok(loop)
          if loop.monoid_chat == Some(expected_ref)
          && loop.monoid_chat_url == None
        -> {
          let updated =
            Loop(..loop, monoid_chat_url: Some(url), updated_at_ms: now)
          case save_loop(next_state, loop, updated) {
            Ok(saved) -> {
              publish_loop(next_state, "loop.updated", saved, now)
              State(..next_state, chat_url_backoff_until_ms: 0)
            }
            Error(_) ->
              State(..next_state, chat_url_backoff_until_ms: now + 60_000)
          }
        }
        _, _ -> State(..next_state, chat_url_backoff_until_ms: now + 60_000)
      }
    _ -> State(..next_state, chat_url_backoff_until_ms: now + 60_000)
  }
}

fn prompt_attempt_base(key: String) -> String {
  case string.split(key, ":") |> list.reverse {
    [last, ..prefix] ->
      case
        string.starts_with(last, "r")
        && result.is_ok(int.parse(string.drop_start(last, 1)))
      {
        True -> string.join(list.reverse(prefix), ":")
        False -> key
      }
    [] -> key
  }
}

fn dispatch_monoid_prompt(
  state: State,
  loop: Loop,
  chat_ref: String,
  prompt_key: String,
  prompt: String,
  force: Bool,
) -> State {
  let already_done = state.last_prompt_key == Some(prompt_key)
  let already_inflight = state.prompt_in_flight == Some(prompt_key)
  case
    !already_inflight
    && { force || !already_done }
    && reserve_effect(
      state,
      loop,
      "prompt:" <> prompt_attempt_base(prompt_key),
      stage_sla_ms(loop.stage),
    )
    == Ok(True)
  {
    True -> {
      let reply_to = state.self
      let deps = state.deps
      let _ =
        process.spawn_unlinked(fn() {
          let outcome =
            safe_call(
              fn() {
                case lease_is_current(state) {
                  True -> deps.monoid.send_turn(chat_ref, prompt)
                  False -> Error("loop lease lost before prompt dispatch")
                }
              },
              fn(err) { Error("Monoid send_turn crashed: " <> err) },
            )
          process.send(reply_to, PromptFinished(prompt_key, chat_ref, outcome))
        })
      State(..state, prompt_in_flight: Some(prompt_key))
    }
    False -> state
  }
}

fn do_pause(state: State) -> #(State, Result(Loop, WorkerError)) {
  case load_loop(state) {
    Error(e) -> #(state, Error(e))
    Ok(Loop(stage: Building, ..) as loop) -> {
      let now = now_ms()
      let _ = case
        read_store(fn() { store.list_runs(state.deps.store, state.loop_id) })
      {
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
        use saved <- result.try(save_loop(state, loop, paused))
        publish_loop(state, "loop.paused", saved, now)
        Ok(saved)
      }
      case res {
        Ok(_) -> #(
          State(
            ..state,
            last_prompt_key: None,
            prompt_in_flight: None,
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
            prompt_in_flight: None,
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
  let merged_metrics = case metric_value {
    Some(v) -> dict.insert(metrics, loop.metric_name, v)
    None -> metrics
  }
  let effective_metric = case metric_value {
    Some(v) -> Some(v)
    None -> dict.get(merged_metrics, loop.metric_name) |> option.from_result
  }
  let signal =
    Signal(
      id: "sig_" <> int.to_string(now) <> "_" <> random_hex(4),
      loop_id: state.loop_id,
      source:,
      summary:,
      metric_value: effective_metric,
      metrics: merged_metrics,
      severity:,
      created_at_ms: now,
    )
  let defined_updates =
    model.filter_defined_metrics(loop.metrics, merged_metrics)
  let next_metrics = model.apply_metric_updates(loop.metrics, defined_updates)
  let next_post_merge = case loop.stage {
    Reflecting -> dict.merge(loop.post_merge_metrics, defined_updates)
    _ -> loop.post_merge_metrics
  }
  let all_post_present =
    loop.stage == Reflecting
    && next_metrics != []
    && list.all(next_metrics, fn(m) { dict.has_key(next_post_merge, m.name) })
  let #(next_wait, cleared_wait) = case all_post_present, loop.wait {
    True, Some(LoopWait(code: "awaiting_post_merge_signal", ..)) -> #(
      None,
      True,
    )
    _, cur -> #(cur, False)
  }
  let #(next_prompt_at, next_retry_count) = case all_post_present {
    True -> #(None, 0)
    False -> #(loop.last_prompt_at_ms, loop.prompt_retry_count)
  }
  let updated =
    Loop(
      ..loop,
      metrics: next_metrics,
      post_merge_metrics: next_post_merge,
      wait: next_wait,
      last_prompt_at_ms: next_prompt_at,
      prompt_retry_count: next_retry_count,
      updated_at_ms: now,
    )
    |> model.sync_primary_fields
  use saved_loop <- result.try(
    save_loop_and_children(state, loop, updated, [store.signal_write(signal)]),
  )
  events.publish(
    state.deps.hub,
    Event(
      kind: "signal.ingested",
      workspace_id: saved_loop.workspace_id,
      loop_id: state.loop_id,
      payload: model.signal_to_json(signal),
      at_ms: now,
    ),
  )
  case cleared_wait {
    True -> publish_loop(state, "loop.updated", saved_loop, now)
    False -> Nil
  }
  Ok(#(signal, saved_loop))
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
  use signal_ids <- result.try(case signal_ids_in {
    [] ->
      read_store(fn() { store.list_signals(state.deps.store, state.loop_id) })
      |> result.map(fn(signals) {
        signals
        |> list.reverse
        |> list.take(10)
        |> list.map(fn(signal) { signal.id })
      })
    ids -> Ok(ids)
  })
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
      save_loop(state, loop, next) |> result.map_error(after_commit)
    }
    _ -> Ok(loop)
  })
  events.publish(
    state.deps.hub,
    Event(
      kind: "suggestion.created",
      workspace_id: saved_loop.workspace_id,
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
) -> #(State, Result(#(Loop, Suggestion), WorkerError)) {
  let res = {
    use loop0 <- result.try(load_loop(state))
    use _ <- result.try(case loop0.stage {
      Suggesting -> Ok(Nil)
      other ->
        Error(WorkerConflict(
          "cannot select suggestion in stage " <> model.stage_to_string(other),
        ))
    })
    use suggestions <- result.try(
      read_store(fn() {
        store.list_suggestions(state.deps.store, state.loop_id)
      }),
    )
    use sug <- result.try(
      list.find(suggestions, fn(s) { s.id == suggestion_id })
      |> result.replace_error(WorkerNotFound(
        "suggestion not found: " <> suggestion_id,
      )),
    )
    use _ <- result.try(case sug.cycle == loop0.cycle {
      True -> Ok(Nil)
      False ->
        Error(WorkerConflict(
          "suggestion belongs to cycle "
          <> int.to_string(sug.cycle)
          <> ", expected current cycle "
          <> int.to_string(loop0.cycle),
        ))
    })
    let now = now_ms()
    use #(loop, chat_ref, _) <- result.try(ensure_monoid_chat(state, loop0, now))
    let selected_sug = Suggestion(..sug, status: "selected")
    use saved_sug <- result.try(
      store.put_suggestion(state.deps.store, selected_sug)
      |> result.map_error(map_store_err),
    )
    events.publish(
      state.deps.hub,
      Event(
        kind: "suggestion.selected",
        workspace_id: loop.workspace_id,
        loop_id: state.loop_id,
        payload: model.suggestion_to_json(saved_sug),
        at_ms: now,
      ),
    )
    Ok(#(loop, saved_sug, chat_ref))
  }
  case res {
    Error(e) -> #(state, Error(e))
    Ok(#(loop, saved_sug, chat_ref)) -> {
      let prompt_key =
        "suggesting:" <> int.to_string(loop.cycle) <> ":" <> saved_sug.id
      let next_state =
        dispatch_monoid_prompt(
          state,
          loop,
          chat_ref,
          prompt_key,
          monoid.plan_prompt(loop, saved_sug),
          True,
        )
      #(next_state, Ok(#(loop, saved_sug)))
    }
  }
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
    read_store(fn() { store.list_suggestions(state.deps.store, state.loop_id) }),
  )
  let resolved_sug = case suggestion_id_opt {
    Some(sid) ->
      case list.find(suggestions, fn(s) { s.id == sid }) {
        Error(_) -> Error(WorkerNotFound("suggestion not found: " <> sid))
        Ok(s) if s.cycle != loop.cycle ->
          Error(WorkerConflict(
            "suggestion belongs to cycle "
            <> int.to_string(s.cycle)
            <> ", expected current cycle "
            <> int.to_string(loop.cycle),
          ))
        Ok(s) -> Ok(s)
      }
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
      save_loop(state, loop, next) |> result.map_error(after_commit)
    }
    _ -> Ok(loop)
  })
  events.publish(
    state.deps.hub,
    Event(
      kind: "solution.created",
      workspace_id: saved_loop.workspace_id,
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
  use saved <- result.try(save_loop(state, loop, next))
  publish_loop(state, kind, saved, now)
  Ok(saved)
}

fn do_advance(
  state: State,
  force_prompt: Bool,
) -> #(State, Result(AdvanceOutcome, WorkerError)) {
  case load_loop(state) {
    Error(e) -> #(state, Error(e))
    Ok(loop) -> {
      let state = maybe_backfill_chat_url(state, loop)
      let #(next_state, res) = do_advance_stage(state, loop, force_prompt)
      let now = now_ms()
      case res {
        Ok(outcome) -> {
          let wait_opt = wait_for_action(outcome.action, now)
          let synced =
            persist_wait_if_changed(next_state, outcome.loop, wait_opt, now)
          #(next_state, Ok(AdvanceOutcome(..outcome, loop: synced)))
        }
        Error(WorkerConflict(msg)) as err -> {
          let _ = case loop.stage {
            Paused -> loop
            _ ->
              persist_wait_if_changed(
                next_state,
                loop,
                Some(wait_for_conflict(msg, now)),
                now,
              )
          }
          #(next_state, err)
        }
        Error(WorkerInternal(msg)) as err -> {
          let backoff_until = case vcs.parse_rate_limit_retry_sec(msg) {
            Some(sec) -> now + sec * 1000
            None -> next_state.vcs_backoff_until_ms
          }
          let _ =
            persist_wait_if_changed(
              next_state,
              loop,
              Some(wait_for_internal(msg, now)),
              now,
            )
          #(State(..next_state, vcs_backoff_until_ms: backoff_until), err)
        }
        Error(_) as err -> #(next_state, err)
      }
    }
  }
}

fn do_advance_stage(
  state: State,
  loop: Loop,
  force_prompt: Bool,
) -> #(State, Result(AdvanceOutcome, WorkerError)) {
  case loop.stage {
    Observing -> step_observe_prompt(state, loop, force_prompt)
    Suggesting -> step_suggest_prompt(state, loop, force_prompt)
    Planning -> step_approve_top_solution(state, loop)
    Building -> step_building_check(state, loop, force_prompt)
    AwaitingPrReview -> step_poll_pr(state, loop)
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

fn wait_for_action(action: String, now: Int) -> Option(LoopWait) {
  case action {
    "awaiting_github_app_install" ->
      Some(LoopWait(
        code: "github_not_connected",
        since_ms: now,
        detail: "Connect GitHub in Workspace Settings to verify checks and merge this pull request.",
      ))
    "awaiting_github_integration" ->
      Some(LoopWait(
        code: "github_unconfigured",
        since_ms: now,
        detail: "Automatic GitHub merging is not enabled on this server. Merge the pull request on GitHub to continue.",
      ))
    "awaiting_pr_checks" ->
      Some(LoopWait(
        code: "awaiting_pr_checks",
        since_ms: now,
        detail: "Waiting for GitHub checks to finish on this pull request.",
      ))
    "awaiting_manual_pr_merge" | "awaiting_human_review" ->
      Some(LoopWait(
        code: "awaiting_human_review",
        since_ms: now,
        detail: "Manual review is enabled. Review and merge the pull request when ready.",
      ))
    "awaiting_monoid_suggestion" ->
      Some(LoopWait(
        code: "awaiting_agent",
        since_ms: now,
        detail: "Waiting for the workspace agent to analyze signals and submit a suggestion.",
      ))
    "awaiting_monoid_solution" ->
      Some(LoopWait(
        code: "awaiting_agent",
        since_ms: now,
        detail: "Waiting for the workspace agent to submit an implementation plan.",
      ))
    "awaiting_monoid_pr" ->
      Some(LoopWait(
        code: "awaiting_agent",
        since_ms: now,
        detail: "Waiting for the workspace agent to open a pull request.",
      ))
    "awaiting_post_merge_signal" ->
      Some(LoopWait(
        code: "awaiting_post_merge_signal",
        since_ms: now,
        detail: "Waiting for post-merge measurements before starting the next cycle.",
      ))
    "awaiting_monoid_reflection" ->
      Some(LoopWait(
        code: "awaiting_agent",
        since_ms: now,
        detail: "Waiting for the workspace agent to record post-merge reflection.",
      ))
    "agent_unresponsive" ->
      Some(LoopWait(
        code: "agent_unresponsive",
        since_ms: now,
        detail: "Workspace agent did not respond after follow-up reminders. Open the Monoid chat or click Run Now to retry.",
      ))
    _ -> None
  }
}

fn wait_for_conflict(msg: String, now: Int) -> LoopWait {
  let lower = string.lowercase(msg)
  case
    string.contains(lower, "checks failed"),
    string.contains(lower, "draft"),
    string.contains(lower, "head sha"),
    string.contains(lower, "no checks"),
    vcs.is_merge_conflict_message(msg) || string.contains(lower, "conflict")
  {
    True, _, _, _, _ ->
      LoopWait(
        code: "pr_checks_failed",
        since_ms: now,
        detail: "One or more GitHub checks failed on this pull request.",
      )
    _, True, _, _, _ ->
      LoopWait(
        code: "pr_draft",
        since_ms: now,
        detail: "Pull request is still marked as draft.",
      )
    _, _, True, _, _ ->
      LoopWait(
        code: "pr_head_moved",
        since_ms: now,
        detail: "Pull request received new commits and is waiting for re-verification.",
      )
    _, _, _, True, _ ->
      LoopWait(
        code: "pr_no_checks",
        since_ms: now,
        detail: "This repository has no automated checks configured; merge on GitHub or enable manual review.",
      )
    _, _, _, _, True ->
      LoopWait(
        code: "pr_merge_conflict",
        since_ms: now,
        detail: "Pull request has a merge conflict and cannot be merged automatically.",
      )
    _, _, _, _, _ ->
      LoopWait(
        code: "blocked",
        since_ms: now,
        detail: "Loop is waiting for an issue to be resolved before continuing.",
      )
  }
}

fn wait_for_internal(msg: String, now: Int) -> LoopWait {
  let lower = string.lowercase(msg)
  case
    vcs.parse_rate_limit_retry_sec(msg),
    string.contains(lower, "no monoid station connected"),
    is_chat_gone_error(msg),
    string.contains(lower, "github is not connected")
    || string.contains(lower, "installation is no longer active")
  {
    Some(sec), _, _, _ ->
      LoopWait(
        code: "github_rate_limited",
        since_ms: now,
        detail: "GitHub API rate limit reached; retrying automatically in "
          <> int.to_string(sec)
          <> "s.",
      )
    None, True, _, _ ->
      LoopWait(
        code: "station_offline",
        since_ms: now,
        detail: "No online station is connected to this workspace. Connect a station in Workspace Settings.",
      )
    None, _, True, _ ->
      LoopWait(
        code: "chat_missing",
        since_ms: now,
        detail: "The linked workspace session is no longer active. Click Rebind Session to attach a new one.",
      )
    None, _, _, True ->
      LoopWait(
        code: "github_not_connected",
        since_ms: now,
        detail: "GitHub authorization for this workspace is missing or inactive. Reconnect in Workspace Settings.",
      )
    None, _, _, _ -> {
      let detail = case sanitize_wait_detail(msg) {
        "" ->
          "Temporary issue reaching an external service; retrying automatically."
        summary ->
          "External service issue (" <> summary <> "); retrying automatically."
      }
      LoopWait(code: "external_error", since_ms: now, detail:)
    }
  }
}

fn sanitize_wait_detail(msg: String) -> String {
  let line =
    string.to_utf_codepoints(msg)
    |> list.map(fn(cp) {
      case string.utf_codepoint_to_int(cp) {
        n if n < 32 || { n >= 127 && n <= 159 } || n == 8232 || n == 8233 -> " "
        _ -> string.from_utf_codepoints([cp])
      }
    })
    |> string.concat
  // Remote RPC errors can include upstream text. Keep the summary before any
  // credential marker, request header, or URL that could carry a secret.
  let lower = string.lowercase(line)
  let safe_length =
    list.fold(
      [
        "authorization:", "authorization\":", "bearer ", "cookie:", "cookie\":",
        "x-auth-", "x-amz-security-", "token:", "token=", "token\":", "--token",
        "secret:", "secret=", "secret\":", "password:", "password=",
        "password\":", "api-key", "api_key", "private key", "ghp_", "gho_",
        "ghu_", "ghs_", "ghr_", "github_pat_", "ol_conn_", "ol_mcp_", "://",
      ],
      string.length(line),
      fn(length, marker) {
        case string.split_once(lower, marker) {
          Ok(#(prefix, _)) -> int.min(length, string.length(prefix))
          Error(_) -> length
        }
      },
    )
  string.slice(line, 0, safe_length)
  |> string.trim
  |> string.to_utf_codepoints
  |> list.take(160)
  |> string.from_utf_codepoints
}

fn wait_equal(a: Option(LoopWait), b: Option(LoopWait)) -> Bool {
  case a, b {
    None, None -> True
    Some(x), Some(y) -> x.code == y.code && x.detail == y.detail
    _, _ -> False
  }
}

fn persist_wait_if_changed(
  state: State,
  loop: Loop,
  next_wait: Option(LoopWait),
  now: Int,
) -> Loop {
  case wait_equal(loop.wait, next_wait) {
    True -> loop
    False -> {
      case next_wait {
        Some(w) ->
          logging.log(
            logging.Warning,
            "loop "
              <> loop.id
              <> " wait state -> "
              <> w.code
              <> ": "
              <> w.detail,
          )
        None -> Nil
      }
      let updated = Loop(..loop, wait: next_wait, updated_at_ms: now)
      case save_loop(state, loop, updated) {
        Ok(saved) -> {
          publish_loop(state, "loop.updated", saved, now)
          saved
        }
        Error(_) -> loop
      }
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
      case just_created {
        // chat_create already delivered the initial observe_prompt synchronously and succeeded.
        True -> {
          let stamped = mark_prompt_dispatched(state, loop1, 0, now)
          #(
            State(..state, last_prompt_key: Some(prompt_key)),
            Ok(AdvanceOutcome(
              loop: stamped,
              action: "awaiting_monoid_suggestion",
              suggestion: None,
              solution: None,
              run: None,
              reflection: None,
            )),
          )
        }
        False ->
          case
            evaluate_stage_watchdog(
              loop1,
              force_prompt && state.coordination == None,
              now,
            )
          {
            WatchdogUnresponsive -> #(
              state,
              Ok(AdvanceOutcome(
                loop: loop1,
                action: "agent_unresponsive",
                suggestion: None,
                solution: None,
                run: None,
                reflection: None,
              )),
            )
            WatchdogWithinSla -> #(
              State(..state, last_prompt_key: Some(prompt_key)),
              Ok(AdvanceOutcome(
                loop: loop1,
                action: "awaiting_monoid_suggestion",
                suggestion: None,
                solution: None,
                run: None,
                reflection: None,
              )),
            )
            WatchdogRetry(attempt) -> {
              logging.log(
                logging.Warning,
                "stage watchdog re-prompting observing for "
                  <> loop1.id
                  <> " (attempt "
                  <> int.to_string(attempt)
                  <> ")",
              )
              let stamped = mark_prompt_dispatched(state, loop1, attempt, now)
              let next_state =
                dispatch_monoid_prompt(
                  state,
                  stamped,
                  chat_ref,
                  prompt_key <> ":r" <> int.to_string(attempt),
                  "[Reminder #"
                    <> int.to_string(attempt)
                    <> "] "
                    <> monoid.observe_prompt(stamped),
                  True,
                )
              #(
                next_state,
                Ok(AdvanceOutcome(
                  loop: stamped,
                  action: "awaiting_monoid_suggestion",
                  suggestion: None,
                  solution: None,
                  run: None,
                  reflection: None,
                )),
              )
            }
            WatchdogSendFresh -> {
              let stamped = case force_prompt && state.coordination == None {
                True -> mark_prompt_dispatched(state, loop1, 0, now)
                False -> loop1
              }
              let next_state =
                dispatch_monoid_prompt(
                  state,
                  stamped,
                  chat_ref,
                  prompt_key,
                  monoid.observe_prompt(stamped),
                  force_prompt,
                )
              #(
                next_state,
                Ok(AdvanceOutcome(
                  loop: stamped,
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
    read_store(fn() { store.list_suggestions(state.deps.store, state.loop_id) })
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
          case
            evaluate_stage_watchdog(
              loop1,
              force_prompt && state.coordination == None,
              now,
            )
          {
            WatchdogUnresponsive -> #(
              state,
              Ok(AdvanceOutcome(
                loop: loop1,
                action: "agent_unresponsive",
                suggestion: Some(sug),
                solution: None,
                run: None,
                reflection: None,
              )),
            )
            WatchdogWithinSla -> #(
              State(..state, last_prompt_key: Some(prompt_key)),
              Ok(AdvanceOutcome(
                loop: loop1,
                action: "awaiting_monoid_solution",
                suggestion: Some(sug),
                solution: None,
                run: None,
                reflection: None,
              )),
            )
            WatchdogRetry(attempt) -> {
              logging.log(
                logging.Warning,
                "stage watchdog re-prompting suggesting for "
                  <> loop1.id
                  <> " (attempt "
                  <> int.to_string(attempt)
                  <> ")",
              )
              let stamped = mark_prompt_dispatched(state, loop1, attempt, now)
              let next_state =
                dispatch_monoid_prompt(
                  state,
                  stamped,
                  chat_ref,
                  prompt_key <> ":r" <> int.to_string(attempt),
                  "[Reminder #"
                    <> int.to_string(attempt)
                    <> "] "
                    <> monoid.plan_prompt(stamped, sug),
                  True,
                )
              #(
                next_state,
                Ok(AdvanceOutcome(
                  loop: stamped,
                  action: "awaiting_monoid_solution",
                  suggestion: Some(sug),
                  solution: None,
                  run: None,
                  reflection: None,
                )),
              )
            }
            WatchdogSendFresh -> {
              let stamped = case force_prompt && state.coordination == None {
                True -> mark_prompt_dispatched(state, loop1, 0, now)
                False -> loop1
              }
              let next_state =
                dispatch_monoid_prompt(
                  state,
                  stamped,
                  chat_ref,
                  prompt_key,
                  monoid.plan_prompt(stamped, sug),
                  force_prompt,
                )
              #(
                next_state,
                Ok(AdvanceOutcome(
                  loop: stamped,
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
  }
}

fn step_building_check(
  state: State,
  loop: Loop,
  force_prompt: Bool,
) -> #(State, Result(AdvanceOutcome, WorkerError)) {
  let now = now_ms()
  case read_store(fn() { store.list_runs(state.deps.store, state.loop_id) }) {
    Error(e) -> #(state, Error(e))
    Ok(runs) -> {
      let active_run =
        runs
        |> list.reverse
        |> list.find(fn(r) { r.status == "running" && r.cycle == loop.cycle })
        |> option.from_result
      // Crash recovery (P1-3): if `do_report_pr` already persisted `pr_opened` / `dry_run_ready`
      // on the current-cycle run before `save_loop(AwaitingPrReview)` completed, finish that transition
      // instead of dropping the real PR back to Observing.
      let reported_pr_run = case active_run {
        Some(_) -> None
        None ->
          runs
          |> list.reverse
          |> list.find(fn(r) {
            r.cycle == loop.cycle
            && { r.status == "pr_opened" || r.status == "dry_run_ready" }
            && option.is_some(r.pr_url)
          })
          |> option.from_result
      }

      case reported_pr_run {
        Some(BuildRun(pr_url: Some(url), pr_number:, ..) as pr_run) -> {
          let res = {
            use awaiting_loop <- result.try(
              model.transition(loop, PrOpened(url), now)
              |> result.map_error(WorkerConflict),
            )
            let with_num = Loop(..awaiting_loop, active_pr_number: pr_number)
            use saved <- result.try(save_loop(state, loop, with_num))
            publish_loop(state, "run.opened", saved, now)
            Ok(AdvanceOutcome(
              loop: saved,
              action: "recovered_reported_pr",
              suggestion: None,
              solution: None,
              run: Some(pr_run),
              reflection: None,
            ))
          }
          #(State(..state, last_prompt_key: None, prompt_in_flight: None), res)
        }
        _ ->
          // Recover pre-upgrade legacy builds or runs without any addressable Monoid chat
          // ONLY after confirming store read succeeded and no active/reported run exists.
          case loop.monoid_chat, active_run {
            None, _ | _, None -> {
              let reason =
                "recovered interrupted build without active Monoid chat"
              case active_run {
                Some(r) -> {
                  let interrupted =
                    BuildRun(
                      ..r,
                      status: "interrupted",
                      test_summary: reason,
                      finished_at_ms: Some(now),
                    )
                  let _ = store.put_run(state.deps.store, interrupted)
                  Nil
                }
                None -> Nil
              }
              case model.transition(loop, BuildFailed(reason), now) {
                Ok(recovered) ->
                  case save_loop(state, loop, recovered) {
                    Ok(saved) -> #(
                      State(
                        ..state,
                        last_prompt_key: None,
                        prompt_in_flight: None,
                      ),
                      Ok(AdvanceOutcome(
                        loop: saved,
                        action: "recovered_orphaned_build",
                        suggestion: None,
                        solution: None,
                        run: None,
                        reflection: None,
                      )),
                    )
                    Error(e) -> #(state, Error(e))
                  }
                Error(e) -> #(state, Error(WorkerConflict(e)))
              }
            }
            Some(chat_ref0), Some(run0) -> {
              // If the loop previously ran in local mode and now has a real remote Monoid MCP URL,
              // upgrade the placeholder `monoid://local/...` ref before dispatching the build prompt.
              let upgraded = case needs_remote_chat_upgrade(state, chat_ref0) {
                True ->
                  case ensure_monoid_chat(state, loop, now) {
                    Ok(#(loop1, real_ref, _)) -> {
                      let run1 =
                        BuildRun(
                          ..run0,
                          monoid_chat: Some(real_ref),
                          log_excerpt: "dispatching",
                        )
                      let saved_run =
                        store.put_run(state.deps.store, run1)
                        |> result.unwrap(run1)
                      Ok(#(loop1, real_ref, saved_run, True))
                    }
                    Error(e) -> Error(e)
                  }
                False -> Ok(#(loop, chat_ref0, run0, False))
              }
              case upgraded {
                Error(e) -> #(state, Error(e))
                Ok(#(loop1, chat_ref, run, was_upgraded)) -> {
                  let wd =
                    evaluate_stage_watchdog(
                      loop1,
                      force_prompt && state.coordination == None,
                      now,
                    )
                  let #(should_dispatch, stamped_loop, outcome_action) = case
                    was_upgraded || run.log_excerpt == "dispatching",
                    wd
                  {
                    True, _ -> #(True, loop1, "awaiting_monoid_pr")
                    False, WatchdogUnresponsive -> #(
                      False,
                      loop1,
                      "agent_unresponsive",
                    )
                    False, WatchdogRetry(attempt) -> {
                      logging.log(
                        logging.Warning,
                        "stage watchdog re-prompting building for "
                          <> loop1.id
                          <> " (attempt "
                          <> int.to_string(attempt)
                          <> ")",
                      )
                      #(
                        True,
                        mark_prompt_dispatched(state, loop1, attempt, now),
                        "awaiting_monoid_pr",
                      )
                    }
                    False, WatchdogSendFresh ->
                      case force_prompt {
                        True -> #(
                          True,
                          mark_prompt_dispatched(state, loop1, 0, now),
                          "awaiting_monoid_pr",
                        )
                        False -> #(False, loop1, "awaiting_monoid_pr")
                      }
                    False, WatchdogWithinSla -> #(
                      False,
                      loop1,
                      "awaiting_monoid_pr",
                    )
                  }
                  case should_dispatch {
                    False -> #(
                      state,
                      Ok(AdvanceOutcome(
                        loop: stamped_loop,
                        action: outcome_action,
                        suggestion: None,
                        solution: None,
                        run: Some(run),
                        reflection: None,
                      )),
                    )
                    True ->
                      case
                        read_store(fn() {
                          store.list_solutions(state.deps.store, state.loop_id)
                        })
                      {
                        Error(e) -> #(state, Error(e))
                        Ok(solutions) -> {
                          let next_state = case
                            list.find(solutions, fn(s) {
                              s.id == run.solution_id
                            })
                          {
                            Ok(sol) ->
                              dispatch_build_async(
                                state,
                                stamped_loop,
                                sol,
                                run,
                                chat_ref,
                              )
                            Error(_) -> state
                          }
                          #(
                            next_state,
                            Ok(AdvanceOutcome(
                              loop: stamped_loop,
                              action: "awaiting_monoid_pr",
                              suggestion: None,
                              solution: None,
                              run: Some(run),
                              reflection: None,
                            )),
                          )
                        }
                      }
                  }
                }
              }
            }
          }
      }
    }
  }
}

fn dispatch_build_async(
  state: State,
  loop: Loop,
  sol: Solution,
  run: BuildRun,
  chat_ref: String,
) -> State {
  let key = "building:" <> run.id
  // Always honor per-run in-flight mutex (even on manual advance) to prevent concurrent duplicate sends.
  case
    state.prompt_in_flight != Some(key)
    && reserve_effect(state, loop, "prompt:" <> key, building_stage_sla_ms)
    == Ok(True)
  {
    False -> state
    True -> {
      let reply_to = state.self
      let deps = state.deps
      let _ =
        process.spawn_unlinked(fn() {
          let outcome =
            safe_call(
              fn() {
                let prompt = monoid.build_prompt(loop, sol, run)
                case lease_is_current(state) {
                  True -> deps.monoid.send_turn(chat_ref, prompt)
                  False -> Error("loop lease lost before build dispatch")
                }
              },
              fn(err) { Error("Monoid build send_turn crashed: " <> err) },
            )
          case outcome {
            Ok(Nil) -> process.send(reply_to, BuildDispatched(run.id))
            Error(err) ->
              process.send(reply_to, BuildDispatchFailed(run.id, err))
          }
        })
      State(..state, prompt_in_flight: Some(key))
    }
  }
}

fn has_finished_run(runs: List(BuildRun), cycle: Int, sol_id: String) -> Bool {
  list.any(runs, fn(r) {
    r.cycle == cycle && r.solution_id == sol_id && r.status != "running"
  })
}

fn step_approve_top_solution(
  state: State,
  loop: Loop,
) -> #(State, Result(AdvanceOutcome, WorkerError)) {
  case
    read_store(fn() { store.list_solutions(state.deps.store, state.loop_id) }),
    read_store(fn() { store.list_runs(state.deps.store, state.loop_id) })
  {
    Error(e), _ | _, Error(e) -> #(state, Error(e))
    Ok(solutions), Ok(runs) -> {
      // Re-entrant crash recovery ONLY for an approval interrupted mid-write
      // (approved in current cycle with NO finished/closed/failed attempt yet).
      // Retired approved solutions from closed PRs / failed builds stay excluded so new proposals win!
      let interrupted_approved =
        list.filter(solutions, fn(s) {
          s.cycle == loop.cycle
          && s.status == "approved"
          && !has_finished_run(runs, loop.cycle, s.id)
        })
      let proposed =
        list.filter(solutions, fn(s) {
          s.cycle == loop.cycle && s.status == "proposed"
        })
      let candidate = case list.last(interrupted_approved) {
        Ok(sol) -> Ok(sol)
        Error(_) -> list.last(proposed)
      }
      case candidate {
        Error(_) -> #(
          state,
          Error(WorkerConflict(
            "no proposed solutions available for current cycle",
          )),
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
      read_store(fn() { store.list_solutions(state.deps.store, state.loop_id) }),
    )
    use existing_runs <- result.try(
      read_store(fn() { store.list_runs(state.deps.store, state.loop_id) }),
    )
    use sol <- result.try(
      list.find(solutions, fn(s) { s.id == solution_id })
      |> result.replace_error(WorkerNotFound(
        "solution not found: " <> solution_id,
      )),
    )
    let is_reentrant_approved =
      sol.status == "approved"
      && !has_finished_run(existing_runs, loop.cycle, sol.id)
    use _ <- result.try(
      case
        sol.cycle == loop.cycle
        && { sol.status == "proposed" || is_reentrant_approved }
      {
        True -> Ok(Nil)
        False ->
          Error(WorkerConflict(
            "solution must be a proposed plan from current cycle "
            <> int.to_string(loop.cycle),
          ))
      },
    )
    let approved_sol = Solution(..sol, status: "approved")
    use _ <- result.try(case sol.status == "approved" {
      True -> Ok(approved_sol)
      False ->
        store.put_solution(state.deps.store, approved_sol)
        |> result.map_error(map_store_err)
    })
    use building_loop <- result.try(
      model.transition(loop, SolutionApproved, now)
      |> result.map_error(WorkerConflict),
    )
    let existing_run =
      existing_runs
      |> list.reverse
      |> list.find(fn(r) {
        r.cycle == building_loop.cycle
        && r.solution_id == approved_sol.id
        && r.status == "running"
      })
    use saved_run <- result.try(case existing_run {
      Ok(r) -> Ok(r)
      Error(_) -> {
        let run_id = "run_" <> int.to_string(now) <> "_" <> random_hex(4)
        let branch =
          "open-loop/" <> loop.id <> "-c" <> int.to_string(loop.cycle)
        let running_run =
          BuildRun(
            id: run_id,
            loop_id: state.loop_id,
            solution_id: approved_sol.id,
            cycle: building_loop.cycle,
            monoid_chat: Some(chat_ref),
            branch:,
            head_sha: None,
            merge_commit_sha: None,
            pr_url: None,
            pr_number: None,
            metric_before: building_loop.current_value,
            metrics_before: model.metrics_snapshot(building_loop.metrics),
            test_summary: "dispatched to Monoid chat " <> chat_ref,
            status: "running",
            started_at_ms: now,
            finished_at_ms: None,
            log_excerpt: "dispatching",
          )
        store.put_run(state.deps.store, running_run)
        |> result.map_error(map_store_err)
      }
    })
    use saved_loop <- result.try(
      save_loop(state, loop, building_loop) |> result.map_error(after_commit),
    )
    Ok(#(saved_loop, saved_run, approved_sol, chat_ref))
  }
  case prep {
    Error(e) -> #(state, Error(e))
    Ok(#(saved_loop, saved_run, approved_sol, chat_ref)) -> {
      let next_state =
        dispatch_build_async(
          state,
          saved_loop,
          approved_sol,
          saved_run,
          chat_ref,
        )
      publish_loop(state, "run.started", saved_loop, saved_run.started_at_ms)
      #(next_state, Ok(#(saved_loop, saved_run)))
    }
  }
}

fn on_build_dispatched(state: State, run_id: String) -> State {
  let now = now_ms()
  let key = "building:" <> run_id
  let next_state =
    State(
      ..state,
      prompt_in_flight: case state.prompt_in_flight {
        Some(k) if k == key -> None
        other -> other
      },
      last_prompt_key: Some(key),
      chat_rebind_attempts: 0,
    )
  case load_loop(next_state) {
    Ok(loop) -> {
      let _ =
        mark_prompt_dispatched(next_state, loop, loop.prompt_retry_count, now)
      Nil
    }
    Error(_) -> Nil
  }
  case read_store(fn() { store.list_runs(state.deps.store, state.loop_id) }) {
    Ok(runs) ->
      case list.find(runs, fn(r) { r.id == run_id && r.status == "running" }) {
        Ok(run) -> {
          let _ =
            store.put_run(
              state.deps.store,
              BuildRun(..run, log_excerpt: "dispatched"),
            )
          Nil
        }
        Error(_) -> Nil
      }
    Error(_) -> Nil
  }
  next_state
}

fn do_report_pr(
  state: State,
  run_id: String,
  pr_url: String,
  pr_number: Option(Int),
  head_sha_opt: Option(String),
  test_summary: String,
  log_excerpt: String,
) -> Result(#(Loop, BuildRun, Bool), WorkerError) {
  use loop <- result.try(load_loop(state))
  // Allow initial report in Building OR re-confirming newly verified head_sha on the SAME active PR in AwaitingPrReview (P1-4).
  use is_reconfirm <- result.try(case loop.stage {
    Building -> Ok(False)
    AwaitingPrReview -> Ok(True)
    other ->
      Error(WorkerConflict(
        "cannot report PR in stage " <> model.stage_to_string(other),
      ))
  })
  use #(canonical_url, canonical_num, is_dry_run, url_origin) <- result.try(
    model.parse_pr_ref(loop.repo, pr_url, pr_number)
    |> result.map_error(WorkerInvalid),
  )
  use validated_head_sha <- result.try(case head_sha_opt {
    None -> Ok(None)
    Some(raw_sha) ->
      model.validate_commit_sha(raw_sha)
      |> result.map(Some)
      |> result.map_error(WorkerInvalid)
  })
  use runs <- result.try(
    read_store(fn() { store.list_runs(state.deps.store, state.loop_id) }),
  )
  use run <- result.try(
    list.find(runs, fn(r) { r.id == run_id })
    |> result.replace_error(WorkerNotFound("build run not found: " <> run_id)),
  )
  use _ <- result.try(case is_reconfirm {
    False ->
      case run.status == "running" && run.cycle == loop.cycle {
        True -> Ok(Nil)
        False ->
          Error(WorkerConflict(
            "build run is not running for current cycle (status="
            <> run.status
            <> ")",
          ))
      }
    True ->
      case
        run.cycle == loop.cycle
        && { run.status == "pr_opened" || run.status == "dry_run_ready" }
        && run.pr_url == loop.active_pr_url
        && run.pr_number == loop.active_pr_number
        && Some(canonical_url) == loop.active_pr_url
        && canonical_num == loop.active_pr_number
      {
        True -> Ok(Nil)
        False ->
          Error(WorkerConflict(
            "can only re-confirm verified head_sha for the same active run and PR",
          ))
      }
  })
  // When live GitHub VCS is active for this workspace/repo, bind provider origin, PR number,
  // head branch, base branch, and verified head_sha immediately at report/reconfirm time so a
  // different PR or unverified commit cannot slip in.
  let vcs_is_github = vcs.is_github_provider(state.deps.vcs)
  let vcs_is_dry_run = state.deps.vcs.name == "dry_run"
  let vcs_repo_ready =
    vcs_is_github && state.deps.vcs.can_merge_repo(loop.workspace_id, loop.repo)
  use bound_head_sha <- result.try(
    case vcs_is_dry_run, vcs_is_github, vcs_repo_ready, is_dry_run {
      False, _, _, True ->
        Error(WorkerInvalid(
          "Simulated pull request URLs are only allowed in local demo mode",
        ))
      _, True, True, False -> {
        use _ <- result.try(case url_origin == state.deps.vcs.web_origin {
          True -> Ok(Nil)
          False ->
            Error(WorkerInvalid(
              "pr_url origin '"
              <> url_origin
              <> "' does not match configured GitHub origin '"
              <> state.deps.vcs.web_origin
              <> "'",
            ))
        })
        use pr_num <- result.try(case canonical_num {
          Some(n) -> Ok(n)
          None -> Error(WorkerInvalid("missing pull request number"))
        })
        use reported_sha <- result.try(case validated_head_sha {
          Some(s) -> Ok(s)
          None ->
            Error(WorkerInvalid(
              "head_sha is required when reporting a GitHub pull request",
            ))
        })
        use status <- result.try(
          state.deps.vcs.get_pr_status(loop.workspace_id, loop.repo, pr_num)
          |> result.map_error(WorkerInternal),
        )
        case status {
          PrOpen(
            head_sha: live_sha,
            head_ref:,
            base_ref:,
            head_repo:,
            base_repo:,
            ..,
          ) -> {
            use _ <- result.try(verify_same_repo_pr(
              pr_num,
              loop.repo,
              head_repo,
              base_repo,
            ))
            use _ <- result.try(case head_ref {
              Some(hr) if hr == run.branch -> Ok(Nil)
              Some(hr) ->
                Error(WorkerConflict(
                  "GitHub PR #"
                  <> int.to_string(pr_num)
                  <> " head branch '"
                  <> hr
                  <> "' does not match build branch '"
                  <> run.branch
                  <> "'",
                ))
              None ->
                Error(WorkerConflict(
                  "GitHub PR #"
                  <> int.to_string(pr_num)
                  <> " is missing head.ref",
                ))
            })
            use _ <- result.try(case base_ref {
              Some(br) if br == loop.base_branch -> Ok(Nil)
              Some(br) ->
                Error(WorkerConflict(
                  "GitHub PR #"
                  <> int.to_string(pr_num)
                  <> " base branch '"
                  <> br
                  <> "' does not match '"
                  <> loop.base_branch
                  <> "'",
                ))
              None ->
                Error(WorkerConflict(
                  "GitHub PR #"
                  <> int.to_string(pr_num)
                  <> " is missing base.ref",
                ))
            })
            case live_sha {
              Some(s) if s == reported_sha -> Ok(Some(reported_sha))
              Some(s) ->
                Error(WorkerConflict(
                  "GitHub PR #"
                  <> int.to_string(pr_num)
                  <> " head SHA '"
                  <> s
                  <> "' does not match reported verified head_sha '"
                  <> reported_sha
                  <> "'",
                ))
              None ->
                Error(WorkerConflict(
                  "GitHub PR #"
                  <> int.to_string(pr_num)
                  <> " is missing head.sha",
                ))
            }
          }
          PrMerged(
            head_sha: live_sha,
            head_ref:,
            base_ref:,
            head_repo:,
            base_repo:,
            ..,
          ) ->
            case is_reconfirm {
              False ->
                Error(WorkerConflict(
                  "GitHub PR #" <> int.to_string(pr_num) <> " is already merged",
                ))
              True -> {
                // Allow post-merge re-confirmation on the same active PR/run after verifying same-repo, branch, base, and exact head SHA.
                use _ <- result.try(verify_same_repo_pr(
                  pr_num,
                  loop.repo,
                  head_repo,
                  base_repo,
                ))
                use _ <- result.try(case head_ref {
                  Some(hr) if hr == run.branch -> Ok(Nil)
                  Some(hr) ->
                    Error(WorkerConflict(
                      "merged PR #"
                      <> int.to_string(pr_num)
                      <> " head branch '"
                      <> hr
                      <> "' does not match build branch '"
                      <> run.branch
                      <> "'",
                    ))
                  None ->
                    Error(WorkerConflict(
                      "merged PR #"
                      <> int.to_string(pr_num)
                      <> " is missing head.ref",
                    ))
                })
                use _ <- result.try(case base_ref {
                  Some(br) if br == loop.base_branch -> Ok(Nil)
                  Some(br) ->
                    Error(WorkerConflict(
                      "merged PR #"
                      <> int.to_string(pr_num)
                      <> " base branch '"
                      <> br
                      <> "' does not match '"
                      <> loop.base_branch
                      <> "'",
                    ))
                  None ->
                    Error(WorkerConflict(
                      "merged PR #"
                      <> int.to_string(pr_num)
                      <> " is missing base.ref",
                    ))
                })
                case live_sha {
                  Some(s) if s == reported_sha -> Ok(Some(reported_sha))
                  Some(s) ->
                    Error(WorkerConflict(
                      "merged PR #"
                      <> int.to_string(pr_num)
                      <> " head SHA '"
                      <> s
                      <> "' does not match reported verified head_sha '"
                      <> reported_sha
                      <> "'",
                    ))
                  None ->
                    Error(WorkerConflict(
                      "merged PR #"
                      <> int.to_string(pr_num)
                      <> " is missing head.sha",
                    ))
                }
              }
            }
          PrClosed ->
            Error(WorkerConflict(
              "GitHub PR #" <> int.to_string(pr_num) <> " is already closed",
            ))
        }
      }
      False, _, False, False -> {
        use _ <- result.try(case canonical_num {
          Some(_) -> Ok(Nil)
          None -> Error(WorkerInvalid("missing pull request number"))
        })
        case validated_head_sha {
          Some(s) -> Ok(Some(s))
          None ->
            Error(WorkerInvalid(
              "head_sha is required when reporting a GitHub pull request",
            ))
        }
      }
      _, _, _, _ -> Ok(validated_head_sha)
    },
  )
  let finished = now_ms()
  let run_status = case is_dry_run {
    True -> "dry_run_ready"
    False -> "pr_opened"
  }
  let done_run =
    BuildRun(
      ..run,
      head_sha: bound_head_sha,
      pr_url: Some(canonical_url),
      pr_number: canonical_num,
      test_summary: case string.trim(test_summary) {
        "" ->
          case is_reconfirm {
            True -> run.test_summary
            False -> "PR opened by Monoid chat agent"
          }
        s -> s
      },
      status: run_status,
      finished_at_ms: Some(finished),
      log_excerpt: string.slice(log_excerpt, 0, max_log_excerpt_length),
    )
  use next <- result.try(case is_reconfirm {
    True ->
      case loop.wait {
        None -> Ok(loop)
        Some(_) -> Ok(Loop(..loop, wait: None, updated_at_ms: finished))
      }
    False -> {
      use awaiting_loop <- result.try(
        model.transition(loop, PrOpened(canonical_url), finished)
        |> result.map_error(WorkerConflict),
      )
      Ok(Loop(..awaiting_loop, active_pr_number: canonical_num))
    }
  })
  use saved_loop <- result.try(
    save_loop_and_children(state, loop, next, [store.run_write(done_run)]),
  )
  case is_reconfirm && option.is_some(loop.wait) {
    True -> publish_loop(state, "loop.updated", saved_loop, finished)
    False -> Nil
  }
  events.publish(
    state.deps.hub,
    Event(
      kind: case is_reconfirm {
        True -> "run.updated"
        False -> "run.opened"
      },
      workspace_id: saved_loop.workspace_id,
      loop_id: state.loop_id,
      payload: model.build_run_to_json(done_run),
      at_ms: finished,
    ),
  )
  Ok(#(saved_loop, done_run, run.head_sha != done_run.head_sha))
}

fn on_build_dispatch_failed(
  state: State,
  run_id: String,
  reason: String,
) -> State {
  let finished = now_ms()
  let key = "building:" <> run_id
  let cleared_in_flight = case state.prompt_in_flight {
    Some(k) if k == key -> None
    other -> other
  }
  case
    load_loop(state),
    read_store(fn() { store.list_runs(state.deps.store, state.loop_id) })
  {
    Ok(Loop(stage: Building, ..) as fresh_loop), Ok(runs) ->
      // Only fail the run if it is still `"dispatching"` (ignore stale errors after another attempt succeeded).
      case
        list.find(runs, fn(r) {
          r.id == run_id
          && r.status == "running"
          && r.log_excerpt == "dispatching"
        })
      {
        Ok(run) -> {
          let failed_run =
            BuildRun(
              ..run,
              test_summary: "Monoid dispatch failed",
              status: "failed",
              finished_at_ms: Some(finished),
              log_excerpt: string.slice(reason, 0, max_log_excerpt_length),
            )
          case store.put_run(state.deps.store, failed_run) {
            Ok(saved_run) ->
              events.publish(
                state.deps.hub,
                Event(
                  kind: "run.failed",
                  workspace_id: fresh_loop.workspace_id,
                  loop_id: state.loop_id,
                  payload: model.build_run_to_json(saved_run),
                  at_ms: finished,
                ),
              )
            Error(_) -> Nil
          }
          case model.transition(fresh_loop, BuildFailed(reason), finished) {
            Ok(recovered) -> {
              let clear_binding =
                is_chat_gone_error(reason) && state.chat_rebind_attempts < 1
              let with_wait = case clear_binding {
                True ->
                  Loop(
                    ..recovered,
                    monoid_chat: None,
                    monoid_chat_url: None,
                    wait: None,
                  )
                False ->
                  Loop(
                    ..recovered,
                    wait: Some(wait_for_internal(reason, finished)),
                  )
              }
              case save_loop(state, fresh_loop, with_wait) {
                Ok(saved) ->
                  publish_loop(state, "loop.updated", saved, finished)
                Error(_) -> Nil
              }
              let next_rebinds = case clear_binding {
                True -> state.chat_rebind_attempts + 1
                False -> state.chat_rebind_attempts
              }
              State(
                ..state,
                last_prompt_key: None,
                prompt_in_flight: None,
                chat_rebind_attempts: next_rebinds,
              )
            }
            Error(_) ->
              State(..state, last_prompt_key: None, prompt_in_flight: None)
          }
        }
        Error(_) -> State(..state, prompt_in_flight: cleared_in_flight)
      }
    _, _ -> State(..state, prompt_in_flight: cleared_in_flight)
  }
}

fn mark_active_run_merged(
  state: State,
  loop: Loop,
  sha: String,
  now: Int,
) -> Result(Option(BuildRun), WorkerError) {
  use runs <- result.try(
    read_store(fn() { store.list_runs(state.deps.store, state.loop_id) }),
  )
  case
    list.find(list.reverse(runs), fn(r) {
      r.cycle == loop.cycle
      && {
        r.status == "pr_opened"
        || r.status == "dry_run_ready"
        || r.status == "merged"
      }
      && r.pr_number == loop.active_pr_number
    })
  {
    Ok(run) -> {
      let merged_run =
        BuildRun(
          ..run,
          status: "merged",
          merge_commit_sha: Some(sha),
          finished_at_ms: Some(now),
        )
      use saved <- result.try(
        store.put_run(state.deps.store, merged_run)
        |> result.map_error(map_store_err),
      )
      Ok(Some(saved))
    }
    Error(_) -> Ok(None)
  }
}

fn notify_monoid_reflect(
  state: State,
  saved: Loop,
  sha: String,
  now: Int,
) -> #(State, Loop) {
  let base_state = State(..state, pr_feedback_key: None, pr_feedback_count: 0)
  case ensure_monoid_chat(base_state, saved, now) {
    Ok(#(bound_loop, chat_ref, _)) -> {
      let next_state =
        dispatch_monoid_prompt(
          base_state,
          bound_loop,
          chat_ref,
          "reflecting:" <> int.to_string(bound_loop.cycle) <> ":wait",
          monoid.reflect_prompt(bound_loop, sha, bound_loop.post_merge_metrics),
          True,
        )
      #(next_state, bound_loop)
    }
    Error(_) -> #(state, saved)
  }
}

fn finish_pr_merge(
  state: State,
  loop: Loop,
  sha: String,
  now: Int,
) -> #(State, Result(#(Loop, Option(BuildRun)), WorkerError)) {
  let res = {
    use next <- result.try(
      model.transition(loop, LoopPrMerged(sha), now)
      |> result.map_error(WorkerConflict),
    )
    use merged_run <- result.try(mark_active_run_merged(state, loop, sha, now))
    use saved <- result.try(
      save_loop(state, loop, next) |> result.map_error(after_commit),
    )
    publish_loop(state, "loop.pr_merged", saved, now)
    Ok(#(saved, merged_run))
  }
  case res {
    Error(e) -> #(state, Error(e))
    Ok(#(saved, merged_run)) -> {
      let #(next_state, final_loop) =
        notify_monoid_reflect(state, saved, sha, now)
      #(next_state, Ok(#(final_loop, merged_run)))
    }
  }
}

fn is_dry_run_pr(loop: Loop) -> Bool {
  case loop.active_pr_url {
    Some(u) -> string.starts_with(u, "dry-run://")
    None -> False
  }
}

type GitHubPrCheckResult {
  GhReadyToMerge(verified_sha: String)
  GhAlreadyMerged(commit_sha: String)
  GhClosed
  GhPending(reason: String)
}

/// Shared strict PR verification used by BOTH autonomous auto-merge, one-click merge, and external merge recording.
/// Verifies: provider origin, active build run, verified head_sha binding, non-draft,
/// matching head.ref == run.branch, matching base.ref == loop.base_branch, and paginated green checks.
fn verify_github_pr_for_merge(
  state: State,
  loop: Loop,
  run: BuildRun,
  pr_num: Int,
) -> Result(GitHubPrCheckResult, WorkerError) {
  use raw_url <- result.try(case loop.active_pr_url {
    Some(u) -> Ok(u)
    None -> Error(WorkerConflict("active pull request URL is missing"))
  })
  use #(_, parsed_num, is_dry, url_origin) <- result.try(
    model.parse_pr_ref(loop.repo, raw_url, Some(pr_num))
    |> result.map_error(WorkerConflict),
  )
  use _ <- result.try(
    case
      !is_dry
      && parsed_num == Some(pr_num)
      && url_origin == state.deps.vcs.web_origin
    {
      True -> Ok(Nil)
      False ->
        Error(WorkerConflict(
          "active pull request URL does not match configured GitHub origin/PR",
        ))
    },
  )
  use verified_sha <- result.try(case run.head_sha {
    Some(sha) if sha != "" -> Ok(sha)
    _ ->
      Error(WorkerConflict(
        "build run is missing verified head_sha; refuse to merge unverified code",
      ))
  })
  use status <- result.try(
    state.deps.vcs.get_pr_status(loop.workspace_id, loop.repo, pr_num)
    |> result.map_error(WorkerInternal),
  )
  case status {
    PrMerged(
      commit_sha: real_sha,
      head_sha: merged_head,
      head_ref:,
      base_ref:,
      head_repo:,
      base_repo:,
    ) -> {
      use _ <- result.try(verify_same_repo_pr(
        pr_num,
        loop.repo,
        head_repo,
        base_repo,
      ))
      use _ <- result.try(case base_ref {
        Some(b) if b == loop.base_branch -> Ok(Nil)
        Some(b) ->
          Error(WorkerConflict(
            "merged PR #"
            <> int.to_string(pr_num)
            <> " targeted base branch '"
            <> b
            <> "', expected '"
            <> loop.base_branch
            <> "'",
          ))
        None ->
          Error(WorkerConflict(
            "merged PR #" <> int.to_string(pr_num) <> " is missing base.ref",
          ))
      })
      use _ <- result.try(case head_ref {
        Some(h) if h == run.branch -> Ok(Nil)
        Some(h) ->
          Error(WorkerConflict(
            "merged PR #"
            <> int.to_string(pr_num)
            <> " head branch '"
            <> h
            <> "' does not match build branch '"
            <> run.branch
            <> "'",
          ))
        None ->
          Error(WorkerConflict(
            "merged PR #" <> int.to_string(pr_num) <> " is missing head.ref",
          ))
      })
      use _ <- result.try(case merged_head {
        Some(s) if s == verified_sha -> Ok(Nil)
        Some(s) ->
          Error(WorkerConflict(
            "merged PR #"
            <> int.to_string(pr_num)
            <> " head SHA '"
            <> s
            <> "' differs from verified '"
            <> verified_sha
            <> "'; re-verify via run_report_pr before reflecting",
          ))
        None ->
          Error(WorkerConflict(
            "merged PR #" <> int.to_string(pr_num) <> " is missing head.sha",
          ))
      })
      Ok(GhAlreadyMerged(string.lowercase(real_sha)))
    }
    PrClosed -> Ok(GhClosed)
    PrOpen(
      head_sha: live_sha,
      head_ref:,
      base_ref:,
      head_repo:,
      base_repo:,
      draft:,
      mergeable:,
      mergeable_state:,
    ) ->
      case draft {
        True ->
          Ok(GhPending(
            "GitHub PR #" <> int.to_string(pr_num) <> " is still draft",
          ))
        False -> {
          use _ <- result.try(verify_same_repo_pr(
            pr_num,
            loop.repo,
            head_repo,
            base_repo,
          ))
          use _ <- result.try(case base_ref {
            Some(b) if b == loop.base_branch -> Ok(Nil)
            Some(b) ->
              Error(WorkerConflict(
                "PR #"
                <> int.to_string(pr_num)
                <> " targets base branch '"
                <> b
                <> "', expected '"
                <> loop.base_branch
                <> "'",
              ))
            None ->
              Error(WorkerConflict(
                "PR #" <> int.to_string(pr_num) <> " is missing base.ref",
              ))
          })
          use _ <- result.try(case head_ref {
            Some(h) if h == run.branch -> Ok(Nil)
            Some(h) ->
              Error(WorkerConflict(
                "PR #"
                <> int.to_string(pr_num)
                <> " head branch '"
                <> h
                <> "' does not match build branch '"
                <> run.branch
                <> "'",
              ))
            None ->
              Error(WorkerConflict(
                "PR #" <> int.to_string(pr_num) <> " is missing head.ref",
              ))
          })
          use _ <- result.try(case mergeable, mergeable_state {
            Some(False), _ | _, Some("dirty") ->
              Error(WorkerConflict(
                "PR #"
                <> int.to_string(pr_num)
                <> " has a merge conflict against '"
                <> loop.base_branch
                <> "'",
              ))
            _, _ -> Ok(Nil)
          })
          use _ <- result.try(case live_sha {
            Some(s) if s == verified_sha -> Ok(Nil)
            Some(s) ->
              Error(WorkerConflict(
                "PR #"
                <> int.to_string(pr_num)
                <> " head SHA changed from verified '"
                <> verified_sha
                <> "' to '"
                <> s
                <> "'",
              ))
            None ->
              Error(WorkerConflict(
                "PR #" <> int.to_string(pr_num) <> " is missing head.sha",
              ))
          })
          case mergeable, mergeable_state {
            None, None | None, Some("unknown") ->
              Ok(GhPending(
                "GitHub is still computing mergeability for PR #"
                <> int.to_string(pr_num),
              ))
            _, _ -> {
              use checks <- result.try(
                state.deps.vcs.get_checks_status(
                  loop.workspace_id,
                  loop.repo,
                  verified_sha,
                )
                |> result.map_error(WorkerInternal),
              )
              case checks {
                ChecksPassed -> Ok(GhReadyToMerge(verified_sha))
                ChecksPending(reason) -> Ok(GhPending(reason))
                ChecksFailed(reason) ->
                  Error(WorkerConflict("PR checks failed: " <> reason))
              }
            }
          }
        }
      }
  }
}

fn verify_same_repo_pr(
  pr_num: Int,
  expected_repo: String,
  head_repo: Option(String),
  base_repo: Option(String),
) -> Result(Nil, WorkerError) {
  let exp_lc = string.lowercase(string.trim(expected_repo))
  use _ <- result.try(case base_repo {
    Some(br) ->
      case string.lowercase(string.trim(br)) == exp_lc {
        True -> Ok(Nil)
        False ->
          Error(WorkerConflict(
            "PR #"
            <> int.to_string(pr_num)
            <> " base repository '"
            <> br
            <> "' does not match '"
            <> expected_repo
            <> "'",
          ))
      }
    None ->
      Error(WorkerConflict(
        "PR #"
        <> int.to_string(pr_num)
        <> " is missing base repository metadata",
      ))
  })
  case head_repo {
    Some(hr) ->
      case string.lowercase(string.trim(hr)) == exp_lc {
        True -> Ok(Nil)
        False ->
          Error(WorkerConflict(
            "PR #"
            <> int.to_string(pr_num)
            <> " comes from external fork '"
            <> hr
            <> "'; only same-repository branches are allowed",
          ))
      }
    None ->
      Error(WorkerConflict(
        "PR #"
        <> int.to_string(pr_num)
        <> " is missing head repository metadata (external or deleted fork)",
      ))
  }
}

fn find_active_pr_run(
  state: State,
  loop: Loop,
) -> Result(BuildRun, WorkerError) {
  use runs <- result.try(
    read_store(fn() { store.list_runs(state.deps.store, state.loop_id) }),
  )
  // Include `"merged"` and `"closed"` so a crash between `put_run` and `save_loop` recovers cleanly (P1-2 & P1-3).
  runs
  |> list.reverse
  |> list.find(fn(r) {
    r.cycle == loop.cycle
    && {
      r.status == "pr_opened"
      || r.status == "dry_run_ready"
      || r.status == "merged"
      || r.status == "closed"
    }
    && r.pr_number == loop.active_pr_number
  })
  |> result.replace_error(WorkerConflict(
    "no active build run matches current open pull request",
  ))
}

fn recover_persisted_merge_sha(run: BuildRun) -> Option(String) {
  case run.status == "merged", run.merge_commit_sha {
    True, Some(sha) ->
      case model.validate_commit_sha(sha) {
        Ok(valid) -> Some(valid)
        Error(_) -> None
      }
    _, _ -> None
  }
}

fn complete_pr_close(
  state: State,
  loop: Loop,
  run: BuildRun,
  now: Int,
  action_name: String,
) -> #(State, Result(AdvanceOutcome, WorkerError)) {
  let res = {
    let closed_run =
      BuildRun(..run, status: "closed", finished_at_ms: Some(now))
    use saved_run <- result.try(case run.status == "closed" {
      True -> Ok(run)
      False ->
        store.put_run(state.deps.store, closed_run)
        |> result.map_error(map_store_err)
    })
    use next <- result.try(
      model.transition(loop, PrClosedWithoutMerge, now)
      |> result.map_error(WorkerConflict),
    )
    use saved <- result.try(
      save_loop(state, loop, next) |> result.map_error(after_commit),
    )
    publish_loop(state, "loop.pr_closed", saved, now)
    Ok(AdvanceOutcome(
      loop: saved,
      action: action_name,
      suggestion: None,
      solution: None,
      run: Some(saved_run),
      reflection: None,
    ))
  }
  let next_state = case res {
    Ok(_) ->
      State(
        ..state,
        pr_feedback_key: None,
        pr_feedback_count: 0,
        last_prompt_key: None,
      )
    Error(_) -> state
  }
  #(next_state, res)
}

fn classify_pr_feedback(msg: String) -> Option(String) {
  let lower = string.lowercase(msg)
  case
    string.contains(lower, "checks failed"),
    vcs.is_merge_conflict_message(msg),
    string.contains(lower, "head sha changed")
  {
    True, _, _ -> Some("checks_failed")
    _, True, _ -> Some("merge_conflict")
    _, _, True -> Some("head_moved")
    _, _, _ -> None
  }
}

fn maybe_notify_pr_feedback(
  state: State,
  loop: Loop,
  pr_num: Int,
  run: BuildRun,
  msg: String,
) -> State {
  case classify_pr_feedback(msg), loop.monoid_chat {
    Some(kind), Some(chat_ref) -> {
      let cycle_prefix = "pr_feedback:" <> int.to_string(loop.cycle) <> ":"
      // If we already notified the agent to fix checks/conflicts in this cycle and they pushed a fix
      // before calling `run_report_pr`, do NOT burn budget on a redundant `head_moved` alert.
      let skip_head_moved = case kind == "head_moved", state.pr_feedback_key {
        True, Some(prev) ->
          string.starts_with(prev, cycle_prefix)
          && {
            string.contains(prev, ":checks_failed:")
            || string.contains(prev, ":merge_conflict:")
          }
        _, _ -> False
      }
      let head_sha = option.unwrap(run.head_sha, "none")
      let fb_key =
        cycle_prefix
        <> head_sha
        <> ":"
        <> kind
        <> ":"
        <> string.slice(msg, 0, 120)
      let sending_feedback =
        state.prompt_in_flight
        |> option.map(is_pr_feedback_key)
        |> option.unwrap(False)
      case
        !skip_head_moved
        && !sending_feedback
        && state.pr_feedback_key != Some(fb_key)
        && state.pr_feedback_count < max_pr_feedback_retries
      {
        True -> {
          logging.log(
            logging.Info,
            "notifying Monoid chat for loop "
              <> loop.id
              <> " PR #"
              <> int.to_string(pr_num)
              <> " ("
              <> kind
              <> ", sha="
              <> string.slice(head_sha, 0, 8)
              <> ", attempt "
              <> int.to_string(state.pr_feedback_count + 1)
              <> "/"
              <> int.to_string(max_pr_feedback_retries)
              <> ")",
          )
          let prompt = monoid.pr_feedback_prompt(loop, pr_num, run, kind, msg)
          let dispatched =
            dispatch_monoid_prompt(state, loop, chat_ref, fb_key, prompt, True)
          State(
            ..dispatched,
            pr_feedback_key: Some(fb_key),
            pr_feedback_count: state.pr_feedback_count + 1,
          )
        }
        False -> state
      }
    }
    _, _ -> state
  }
}

fn merge_with_lease(
  state: State,
  loop: Loop,
  pr: Option(Int),
  title: String,
  head: Option(String),
) -> Result(vcs.MergeOutcome, String) {
  let key =
    "merge:"
    <> int.to_string(option.unwrap(pr, 0))
    <> ":"
    <> option.unwrap(head, "")
    <> ":"
    <> int.to_string(loop.cycle)
  case reserve_effect(state, loop, key, min_github_poll_ms) {
    Ok(True) ->
      state.deps.vcs.merge_pr(
        loop.workspace_id,
        loop.repo,
        pr,
        loop.merge_method,
        title,
        head,
      )
    Ok(False) ->
      Ok(MergePending("a previous merge attempt is being reconciled"))
    Error(_) -> Error("loop ownership changed before GitHub merge")
  }
}

fn step_poll_pr(
  state: State,
  loop: Loop,
) -> #(State, Result(AdvanceOutcome, WorkerError)) {
  let now = now_ms()
  let pr_title =
    "[open-loop] "
    <> loop.name
    <> " (cycle "
    <> int.to_string(loop.cycle)
    <> ")"
  let try_merge_with_sha = fn(
    expected_head_sha: Option(String),
    pr_run_opt: Option(#(Int, BuildRun)),
  ) {
    case loop.merge_policy {
      ManualReview -> #(
        state,
        Ok(AdvanceOutcome(
          loop:,
          action: "awaiting_manual_pr_merge",
          suggestion: None,
          solution: None,
          run: None,
          reflection: None,
        )),
      )
      AutoMerge ->
        case
          merge_with_lease(
            state,
            loop,
            loop.active_pr_number,
            pr_title,
            expected_head_sha,
          )
        {
          Ok(MergeSucceeded(sha)) -> {
            let #(next_state, merged_res) =
              finish_pr_merge(state, loop, sha, now)
            #(
              next_state,
              result.map(merged_res, fn(pair) {
                AdvanceOutcome(
                  loop: pair.0,
                  action: "pr_auto_merged",
                  suggestion: None,
                  solution: None,
                  run: pair.1,
                  reflection: None,
                )
              }),
            )
          }
          Ok(MergePending(_)) -> #(
            state,
            Ok(AdvanceOutcome(
              loop:,
              action: "awaiting_pr_checks",
              suggestion: None,
              solution: None,
              run: None,
              reflection: None,
            )),
          )
          Error(reason) ->
            case classify_pr_feedback(reason), pr_run_opt {
              Some(_), Some(#(pr_num, run)) -> #(
                maybe_notify_pr_feedback(state, loop, pr_num, run, reason),
                Error(WorkerConflict(reason)),
              )
              Some(_), None -> #(state, Error(WorkerConflict(reason)))
              None, _ -> #(state, Error(WorkerInternal(reason)))
            }
        }
    }
  }
  case
    vcs.is_github_provider(state.deps.vcs),
    state.deps.vcs.can_merge_repo(loop.workspace_id, loop.repo),
    loop.active_pr_number,
    is_dry_run_pr(loop)
  {
    // Real GitHub VCS + connected installation + real PR number: strictly verify origin, branch, head_sha, and green checks.
    True, True, Some(pr_num), False ->
      case find_active_pr_run(state, loop) {
        Error(e) -> #(state, Error(e))
        Ok(BuildRun(status: "closed", ..) as closed_run) ->
          complete_pr_close(state, loop, closed_run, now, "recovered_pr_close")
        Ok(run) ->
          case verify_github_pr_for_merge(state, loop, run, pr_num) {
            Ok(GhReadyToMerge(verified_sha)) ->
              try_merge_with_sha(Some(verified_sha), Some(#(pr_num, run)))
            Ok(GhPending(_)) -> #(
              state,
              Ok(AdvanceOutcome(
                loop:,
                action: "awaiting_pr_checks",
                suggestion: None,
                solution: None,
                run: None,
                reflection: None,
              )),
            )
            Ok(GhAlreadyMerged(sha)) -> {
              let #(next_state, merged_res) =
                finish_pr_merge(state, loop, sha, now)
              #(
                next_state,
                result.map(merged_res, fn(pair) {
                  AdvanceOutcome(
                    loop: pair.0,
                    action: "pr_merge_detected",
                    suggestion: None,
                    solution: None,
                    run: pair.1,
                    reflection: None,
                  )
                }),
              )
            }
            Ok(GhClosed) ->
              complete_pr_close(
                state,
                loop,
                run,
                now,
                "pr_closed_without_merge",
              )
            Error(WorkerConflict(msg) as e) -> {
              let next_state =
                maybe_notify_pr_feedback(state, loop, pr_num, run, msg)
              #(next_state, Error(e))
            }
            Error(e) -> #(state, Error(e))
          }
      }
    // Global GitHub App configured, but this workspace has not connected the repo owner yet.
    True, False, Some(_), False -> #(
      state,
      Ok(AdvanceOutcome(
        loop:,
        action: "awaiting_github_app_install",
        suggestion: None,
        solution: None,
        run: None,
        reflection: None,
      )),
    )
    // Crash recovery for dry-run / manual merges or closes where `put_run` succeeded before `save_loop`:
    False, _, _, _ ->
      case find_active_pr_run(state, loop) {
        Ok(BuildRun(status: "closed", ..) as closed_run) ->
          complete_pr_close(state, loop, closed_run, now, "recovered_pr_close")
        Ok(run) ->
          case recover_persisted_merge_sha(run) {
            Some(sha) -> {
              let #(next_state, merged_res) =
                finish_pr_merge(state, loop, sha, now)
              #(
                next_state,
                result.map(merged_res, fn(pair) {
                  AdvanceOutcome(
                    loop: pair.0,
                    action: "recovered_pr_merge",
                    suggestion: None,
                    solution: None,
                    run: pair.1,
                    reflection: None,
                  )
                }),
              )
            }
            None ->
              case state.deps.vcs.name == "dry_run" && is_dry_run_pr(loop) {
                True -> try_merge_with_sha(None, None)
                False -> #(
                  state,
                  Ok(AdvanceOutcome(
                    loop:,
                    action: "awaiting_github_integration",
                    suggestion: None,
                    solution: None,
                    run: None,
                    reflection: None,
                  )),
                )
              }
          }
        Error(_) ->
          case state.deps.vcs.name == "dry_run" && is_dry_run_pr(loop) {
            True -> try_merge_with_sha(None, None)
            False -> #(
              state,
              Ok(AdvanceOutcome(
                loop:,
                action: "awaiting_github_integration",
                suggestion: None,
                solution: None,
                run: None,
                reflection: None,
              )),
            )
          }
      }
    True, _, _, True -> #(
      state,
      Error(WorkerConflict(
        "Simulated pull request cannot be merged with live GitHub integration",
      )),
    )
    True, _, None, False -> #(
      state,
      Error(WorkerConflict("active pull request is missing PR number")),
    )
  }
}

fn do_record_merge(
  state: State,
  run_id: String,
  commit_sha_opt: Option(String),
) -> #(State, Result(Loop, WorkerError)) {
  let res = {
    use loop <- result.try(load_loop(state))
    use runs <- result.try(
      read_store(fn() { store.list_runs(state.deps.store, state.loop_id) }),
    )
    use run <- result.try(
      list.find(runs, fn(r) { r.id == run_id })
      |> result.replace_error(WorkerNotFound("build run not found: " <> run_id)),
    )
    use _ <- result.try(
      case
        run.cycle == loop.cycle
        && {
          run.status == "pr_opened"
          || run.status == "dry_run_ready"
          || run.status == "merged"
        }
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
    let dry_pr = is_dry_run_pr(loop)
    use verified_sha <- result.try(case trimmed_opt {
      None ->
        case
          vcs.is_github_provider(state.deps.vcs),
          state.deps.vcs.can_merge_repo(loop.workspace_id, loop.repo),
          loop.active_pr_number,
          dry_pr
        {
          False, _, _, False ->
            case state.deps.vcs.name {
              "dry_run" ->
                Error(WorkerConflict(
                  "Simulated mode cannot merge a real GitHub pull request without GitHub integration.",
                ))
              _ ->
                Error(WorkerConflict(
                  "Automatic GitHub merging is not enabled on this server. Merge the pull request on GitHub.",
                ))
            }
          True, False, _, False ->
            Error(WorkerConflict(
              "Connect GitHub in Workspace Settings before merging pull requests for "
              <> loop.repo
              <> ".",
            ))
          True, True, Some(pr_num), False -> {
            let pr_title =
              "[open-loop] "
              <> loop.name
              <> " (cycle "
              <> int.to_string(loop.cycle)
              <> ")"
            use check <- result.try(verify_github_pr_for_merge(
              state,
              loop,
              run,
              pr_num,
            ))
            case check {
              GhAlreadyMerged(real_sha) -> Ok(real_sha)
              GhClosed ->
                Error(WorkerConflict(
                  "GitHub PR #"
                  <> int.to_string(pr_num)
                  <> " was closed without merge",
                ))
              GhPending(reason) -> Error(WorkerConflict(reason))
              GhReadyToMerge(verified_head_sha) ->
                case
                  merge_with_lease(
                    state,
                    loop,
                    Some(pr_num),
                    pr_title,
                    Some(verified_head_sha),
                  )
                {
                  Ok(MergeSucceeded(sha)) -> Ok(sha)
                  Ok(MergePending(reason)) -> Error(WorkerConflict(reason))
                  Error(reason) -> Error(WorkerInternal(reason))
                }
            }
          }
          False, _, _, True ->
            case state.deps.vcs.name {
              "dry_run" -> {
                let pr_title =
                  "[open-loop] "
                  <> loop.name
                  <> " (cycle "
                  <> int.to_string(loop.cycle)
                  <> ")"
                case
                  merge_with_lease(
                    state,
                    loop,
                    loop.active_pr_number,
                    pr_title,
                    None,
                  )
                {
                  Ok(MergeSucceeded(sha)) -> Ok(sha)
                  Ok(MergePending(reason)) -> Error(WorkerConflict(reason))
                  Error(reason) -> Error(WorkerInternal(reason))
                }
              }
              _ ->
                Error(WorkerConflict(
                  "Simulated pull requests cannot be merged in production",
                ))
            }
          True, _, _, True ->
            Error(WorkerConflict(
              "Simulated pull request cannot be merged with live GitHub integration",
            ))
          True, True, None, False ->
            Error(WorkerConflict("active GitHub PR number is missing"))
        }
      Some(raw) -> {
        use commit_sha <- result.try(
          model.validate_commit_sha(raw) |> result.map_error(WorkerInvalid),
        )
        case
          vcs.is_github_provider(state.deps.vcs),
          state.deps.vcs.can_merge_repo(loop.workspace_id, loop.repo),
          loop.active_pr_number,
          dry_pr
        {
          True, True, Some(pr_num), False -> {
            use check <- result.try(verify_github_pr_for_merge(
              state,
              loop,
              run,
              pr_num,
            ))
            case check {
              GhAlreadyMerged(real_sha) ->
                case string.starts_with(real_sha, commit_sha) {
                  True -> Ok(real_sha)
                  False ->
                    Error(WorkerConflict(
                      "commit_sha does not match GitHub merge_commit_sha",
                    ))
                }
              GhReadyToMerge(_) | GhPending(_) ->
                Error(WorkerConflict(
                  "GitHub PR #"
                  <> int.to_string(pr_num)
                  <> " is still open; merge it on GitHub first or trigger merge directly",
                ))
              GhClosed ->
                Error(WorkerConflict(
                  "GitHub PR #"
                  <> int.to_string(pr_num)
                  <> " was closed without merge",
                ))
            }
          }
          True, True, None, False ->
            Error(WorkerConflict("active GitHub PR number is missing"))
          True, False, _, False ->
            Error(WorkerConflict(
              "Connect GitHub in Workspace Settings to verify and record merges for "
              <> loop.repo
              <> ".",
            ))
          False, _, _, _ ->
            case state.deps.vcs.name {
              "dry_run" -> Ok(commit_sha)
              _ ->
                Error(WorkerConflict(
                  "GitHub integration must be configured to verify merged commits.",
                ))
            }
          True, _, _, True ->
            Error(WorkerConflict(
              "Simulated pull request cannot be merged with live GitHub integration",
            ))
        }
      }
    })
    let now = now_ms()
    use next <- result.try(
      model.transition(loop, LoopPrMerged(verified_sha), now)
      |> result.map_error(WorkerConflict),
    )
    let merged_run =
      BuildRun(
        ..run,
        status: "merged",
        merge_commit_sha: Some(verified_sha),
        finished_at_ms: Some(now),
      )
    use _ <- result.try(
      store.put_run(state.deps.store, merged_run)
      |> result.map_error(map_store_err),
    )
    use saved <- result.try(
      save_loop(state, loop, next) |> result.map_error(after_commit),
    )
    publish_loop(state, "loop.pr_merged", saved, now)
    Ok(#(saved, verified_sha))
  }
  case res {
    Error(e) -> #(state, Error(e))
    Ok(#(saved, sha)) -> {
      let #(next_state, final_loop) =
        notify_monoid_reflect(state, saved, sha, now_ms())
      #(next_state, Ok(final_loop))
    }
  }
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
      let all_post_present =
        loop1.metrics != []
        && list.all(loop1.metrics, fn(m) {
          dict.has_key(loop1.post_merge_metrics, m.name)
        })
      let #(prompt_key, action) = case all_post_present {
        True -> #(
          "reflecting:"
            <> int.to_string(loop1.cycle)
            <> ":"
            <> int.to_string(dict.size(loop1.post_merge_metrics))
            <> ":"
            <> int.to_string(loop1.current_value),
          "awaiting_monoid_reflection",
        )
        False -> #(
          "reflecting:" <> int.to_string(loop1.cycle) <> ":wait",
          "awaiting_post_merge_signal",
        )
      }
      case
        evaluate_stage_watchdog(
          loop1,
          force_prompt && state.coordination == None,
          now,
        )
      {
        WatchdogUnresponsive -> #(
          state,
          Ok(AdvanceOutcome(
            loop: loop1,
            action: "agent_unresponsive",
            suggestion: None,
            solution: None,
            run: None,
            reflection: None,
          )),
        )
        WatchdogWithinSla -> #(
          State(..state, last_prompt_key: Some(prompt_key)),
          Ok(AdvanceOutcome(
            loop: loop1,
            action:,
            suggestion: None,
            solution: None,
            run: None,
            reflection: None,
          )),
        )
        WatchdogRetry(attempt) -> {
          logging.log(
            logging.Warning,
            "stage watchdog re-prompting reflecting for "
              <> loop1.id
              <> " (attempt "
              <> int.to_string(attempt)
              <> ")",
          )
          let stamped = mark_prompt_dispatched(state, loop1, attempt, now)
          let next_state =
            dispatch_monoid_prompt(
              state,
              stamped,
              chat_ref,
              prompt_key <> ":r" <> int.to_string(attempt),
              "[Reminder #"
                <> int.to_string(attempt)
                <> "] "
                <> monoid.reflect_prompt(
                stamped,
                sha,
                stamped.post_merge_metrics,
              ),
              True,
            )
          #(
            next_state,
            Ok(AdvanceOutcome(
              loop: stamped,
              action:,
              suggestion: None,
              solution: None,
              run: None,
              reflection: None,
            )),
          )
        }
        WatchdogSendFresh -> {
          let stamped = case force_prompt && state.coordination == None {
            True -> mark_prompt_dispatched(state, loop1, 0, now)
            False -> loop1
          }
          let next_state =
            dispatch_monoid_prompt(
              state,
              stamped,
              chat_ref,
              prompt_key,
              monoid.reflect_prompt(stamped, sha, stamped.post_merge_metrics),
              force_prompt,
            )
          #(
            next_state,
            Ok(AdvanceOutcome(
              loop: stamped,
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
  }
}

fn do_create_reflection(
  state: State,
  learning: String,
  next_action: String,
  metric_after_opt: Option(Int),
  metrics_after_in: Dict(String, Int),
) -> Result(#(Loop, Reflection), WorkerError) {
  use loop <- result.try(load_loop(state))
  use _ <- result.try(case loop.stage {
    Reflecting -> Ok(Nil)
    other ->
      Error(WorkerConflict(
        "cannot submit reflection in stage " <> model.stage_to_string(other),
      ))
  })
  let with_primary_after = case metric_after_opt {
    Some(v) -> dict.insert(metrics_after_in, loop.metric_name, v)
    None -> metrics_after_in
  }
  let merged_after = dict.merge(loop.post_merge_metrics, with_primary_after)
  let defined_after = model.filter_defined_metrics(loop.metrics, merged_after)
  let missing_metrics =
    list.filter_map(loop.metrics, fn(m) {
      case dict.has_key(defined_after, m.name) {
        True -> Error(Nil)
        False -> Ok(m.name)
      }
    })
  use _ <- result.try(case missing_metrics {
    [] -> Ok(Nil)
    missing ->
      Error(WorkerConflict(
        "fresh post-merge readings required for all metrics; missing: "
        <> string.join(missing, ", "),
      ))
  })
  let now = now_ms()
  use runs <- result.try(
    read_store(fn() { store.list_runs(state.deps.store, state.loop_id) }),
  )
  let cycle_run =
    runs |> list.filter(fn(r) { r.cycle == loop.cycle }) |> list.last
  let baseline_map =
    list.fold(loop.metrics, dict.new(), fn(acc, m) {
      dict.insert(acc, m.name, m.baseline_value)
    })
  let #(build_run_id, before_primary, before_map) = case cycle_run {
    Ok(r) -> {
      let bmap = case dict.size(r.metrics_before) > 0 {
        True -> r.metrics_before
        False -> dict.insert(baseline_map, loop.metric_name, r.metric_before)
      }
      #(r.id, r.metric_before, bmap)
    }
    Error(_) -> #("run_unknown", loop.baseline_value, baseline_map)
  }
  let updated_metrics = model.apply_metric_updates(loop.metrics, defined_after)
  let after_map = model.metrics_snapshot(updated_metrics)
  let verdict =
    model.evaluate_multi_verdict(updated_metrics, before_map, after_map)
  let reached = model.all_goals_converged(updated_metrics)
  let ev = case reached {
    True -> GoalConverged
    False ->
      case loop.cycle >= loop.max_cycles {
        True -> MaxCyclesReached
        False -> ContinueNextCycle
      }
  }
  let loop_with_after =
    Loop(..loop, metrics: updated_metrics) |> model.sync_primary_fields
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
      metric_before: before_primary,
      metric_after: loop_with_after.current_value,
      target_value: loop_with_after.target_value,
      metrics_before: before_map,
      metrics_after: after_map,
      verdict:,
      learning:,
      next_action:,
      created_at_ms: now,
    )
  use saved_loop <- result.try(
    save_loop_and_children(state, loop, next_loop, [
      store.reflection_write(reflection),
    ]),
  )
  events.publish(
    state.deps.hub,
    Event(
      kind: "reflection.created",
      workspace_id: saved_loop.workspace_id,
      loop_id: state.loop_id,
      payload: model.reflection_to_json(reflection),
      at_ms: now,
    ),
  )
  case saved_loop.stage, saved_loop.monoid_chat {
    Converged, Some(chat_ref) | Exhausted, Some(chat_ref) -> {
      let deps = state.deps
      let lid = saved_loop.id
      let _ =
        process.spawn_unlinked(fn() {
          case deps.monoid.archive_chat(chat_ref) {
            Ok(_) -> Nil
            Error(err1) -> {
              logging.log(
                logging.Warning,
                "Monoid chat_archive failed for "
                  <> lid
                  <> " ("
                  <> chat_ref
                  <> "): "
                  <> err1
                  <> "; retrying once",
              )
              process.sleep(2000)
              case deps.monoid.archive_chat(chat_ref) {
                Ok(_) -> Nil
                Error(err2) ->
                  logging.log(
                    logging.Warning,
                    "Monoid chat_archive retry failed for "
                      <> lid
                      <> " ("
                      <> chat_ref
                      <> "): "
                      <> err2,
                  )
              }
            }
          }
        })
      Nil
    }
    _, _ -> Nil
  }
  Ok(#(saved_loop, reflection))
}

fn reserve_effect(
  state: State,
  loop: Loop,
  key: String,
  duration_ms: Int,
) -> Result(Bool, WorkerError) {
  case lease_is_current(state) {
    False -> Error(WorkerBusy)
    True -> {
      use reserved <- result.try(
        store.reserve_effect(state.deps.store, loop, key, now_ms(), duration_ms)
        |> result.map_error(map_store_err),
      )
      case reserved && !lease_is_current(state) {
        True ->
          Error(WorkerOutcomeUnknown("lease changed after reserving an effect"))
        False -> Ok(reserved)
      }
    }
  }
}

fn load_loop(state: State) -> Result(Loop, WorkerError) {
  read_store(fn() { store.get_loop(state.deps.store, state.loop_id) })
}

fn read_store(
  read: fn() -> Result(a, store.StoreError),
) -> Result(a, WorkerError) {
  dependency_call(fn() { read() |> result.map_error(map_store_read_err) }, fn() {
    Error(WorkerUnavailable("storage client unavailable"))
  })
}

fn save_loop(
  state: State,
  previous: Loop,
  next: Loop,
) -> Result(Loop, WorkerError) {
  save_loop_and_children(state, previous, next, [])
}

fn save_loop_and_children(
  state: State,
  previous: Loop,
  next: Loop,
  children: List(store.ChildWrite),
) -> Result(Loop, WorkerError) {
  case lease_is_current(state) {
    False -> {
      process.send(state.self, LeaseLost)
      Error(WorkerBusy)
    }
    True ->
      case store.replace_loop(state.deps.store, previous, next, children) {
        Error(store.Conflict(_)) as err -> {
          process.send(state.self, LeaseLost)
          result.map_error(err, map_store_err)
        }
        Ok(saved) -> {
          case state.coordination, saved.stage {
            Some(_), Paused | Some(_), Converged | Some(_), Exhausted ->
              process.send(state.self, YieldLease)
            _, _ -> Nil
          }
          Ok(saved)
        }
        Error(error) -> Error(map_store_err(error))
      }
  }
}

fn publish_loop(state: State, kind: String, loop: Loop, now: Int) -> Nil {
  events.publish(
    state.deps.hub,
    Event(
      kind:,
      workspace_id: loop.workspace_id,
      loop_id: loop.id,
      payload: model.loop_to_json(loop),
      at_ms: now,
    ),
  )
}

fn after_commit(error: WorkerError) -> WorkerError {
  case error {
    WorkerBusy | WorkerUnavailable(_) ->
      WorkerOutcomeUnknown(
        "the lease changed during the operation; check the loop before retrying",
      )
    _ -> error
  }
}

fn map_store_read_err(error: store.StoreError) -> WorkerError {
  case error {
    store.IoError(_) ->
      WorkerUnavailable("storage is temporarily unavailable; retry the request")
    _ -> map_store_err(error)
  }
}

fn map_store_err(e: store.StoreError) -> WorkerError {
  case e {
    store.NotFound -> WorkerNotFound("loop not found")
    store.InvalidId(id) -> WorkerInvalid("invalid identifier: " <> id)
    store.Conflict(m) -> WorkerConflict(m)
    store.IoError(reason)
      if reason == "storage permission denied"
      || reason == loop_fence.publication_interrupted
    ->
      WorkerUnavailable("storage is temporarily unavailable; retry the request")
    store.IoError(_) ->
      WorkerOutcomeUnknown(
        "storage did not confirm the operation; check the loop before retrying",
      )
    store.DecodeError(m) -> WorkerInternal("corrupt record: " <> m)
  }
}

@external(erlang, "open_loop_ffi", "now_ms")
fn now_ms() -> Int

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String

@external(erlang, "open_loop_ffi", "safe_call")
fn safe_call(fun: fn() -> a, on_err: fn(String) -> a) -> a

@external(erlang, "open_loop_ffi", "dependency_call")
fn dependency_call(fun: fn() -> a, on_exit: fn() -> a) -> a
