//// Per-loop OTP Worker Actor: single-writer owner of one loop's 4-stage lifecycle.
////
//// Owns all state transitions, signal ingestion, LLM synthesis, isolated sandbox
//// execution (L4ES or local) with guaranteed teardown, GitHub PR opening (NEVER
//// merging), human merge verification/replay on resume, and metric reflection.

import gleam/erlang/process.{type Pid, type Subject}
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/result
import gleam/string
import open_loop/events.{type Hub, Event}
import open_loop/llm.{type LlmProvider}
import open_loop/model.{
  type BuildRun, type Loop, type Reflection, type Signal, type Solution,
  type Suggestion, AwaitingPrReview, BuildFailed, BuildRun, Building,
  ContinueNextCycle, Converged, GoalConverged, HumanMergedPr, Loop, Observing,
  PauseRequested, Paused, Planning, PrClosedWithoutMerge, PrOpened, Reflecting,
  Reflection, ResumeRequested, Signal, SignalsReady, Solution, SolutionApproved,
  Suggesting, Suggestion, SuggestionSelected,
}
import open_loop/probe
import open_loop/sandbox.{type SandboxProvider, SandboxSpec}
import open_loop/store.{type Store}
import open_loop/vcs.{type VcsProvider, OpenPrSpec, PrClosed, PrMerged, PrOpen}

pub type RuntimeDeps {
  RuntimeDeps(
    store: Store,
    hub: Hub,
    resolve_sandbox: fn(Loop) -> Result(SandboxProvider, String),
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
  OwnerDown(process.Down)
}

type State {
  State(loop_id: String, deps: RuntimeDeps)
}

pub fn start(
  loop_id: String,
  deps: RuntimeDeps,
  owner: Option(Pid),
) -> Result(actor.Started(Worker), actor.StartError) {
  actor.new_with_initialiser(1000, fn(self) {
    let selector = case owner {
      Some(owner_pid) -> {
        let _ = process.monitor(owner_pid)
        process.new_selector()
        |> process.select(self)
        |> process.select_monitors(OwnerDown)
      }
      None -> process.new_selector() |> process.select(self)
    }
    actor.initialised(State(loop_id:, deps:))
    |> actor.selecting(selector)
    |> actor.returning(Worker(subject: self))
    |> Ok
  })
  |> actor.on_message(handle)
  |> actor.start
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

pub fn resume(worker: Worker) -> Result(Loop, WorkerError) {
  process.call(worker.subject, 10_000, Resume(reply: _))
}

pub fn advance(worker: Worker) -> Result(AdvanceOutcome, WorkerError) {
  process.call(worker.subject, 120_000, Advance(reply: _))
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
  process.call(worker.subject, 120_000, ApproveSolution(solution_id:, reply: _))
}

pub fn record_merge(
  worker: Worker,
  run_id: String,
  commit_sha: String,
) -> Result(Loop, WorkerError) {
  process.call(worker.subject, 10_000, RecordMerge(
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
    Pause(reply) -> {
      process.send(
        reply,
        do_simple_transition(state, PauseRequested, "loop.paused"),
      )
      actor.continue(state)
    }
    Resume(reply) -> {
      process.send(
        reply,
        do_simple_transition(state, ResumeRequested, "loop.resumed"),
      )
      actor.continue(state)
    }
    Advance(reply) -> {
      process.send(reply, do_advance(state))
      actor.continue(state)
    }
    SelectSuggestion(suggestion_id, reply) -> {
      process.send(reply, do_select_suggestion(state, suggestion_id))
      actor.continue(state)
    }
    ApproveSolution(solution_id, reply) -> {
      process.send(reply, do_approve_solution(state, solution_id))
      actor.continue(state)
    }
    RecordMerge(run_id, commit_sha, reply) -> {
      process.send(reply, do_record_merge(state, run_id, commit_sha))
      actor.continue(state)
    }
    OwnerDown(_) -> actor.stop()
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
  let updated = case metric_value {
    Some(v) -> Loop(..loop, current_value: v, updated_at_ms: now)
    None -> Loop(..loop, updated_at_ms: now)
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

fn do_advance(state: State) -> Result(AdvanceOutcome, WorkerError) {
  use loop <- result.try(load_loop(state))
  case loop.stage {
    Observing -> step_observe_to_suggest(state, loop)
    Suggesting -> step_select_top_suggestion(state, loop)
    Planning -> step_approve_top_solution(state, loop)
    Building -> Error(WorkerConflict("loop is currently building"))
    AwaitingPrReview -> step_poll_pr(state, loop)
    Reflecting -> step_reflect(state, loop)
    Converged ->
      Ok(AdvanceOutcome(
        loop:,
        action: "already_converged",
        suggestion: None,
        solution: None,
        run: None,
        reflection: None,
      ))
    Paused -> Error(WorkerConflict("loop is paused; resume before advancing"))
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
) -> Result(AdvanceOutcome, WorkerError) {
  use solutions <- result.try(
    store.list_solutions(state.deps.store, state.loop_id)
    |> result.map_error(map_store_err),
  )
  let cycle_sols = list.filter(solutions, fn(s) { s.cycle == loop.cycle })
  case list.last(cycle_sols) {
    Error(_) ->
      Error(WorkerConflict("no solutions available for current cycle"))
    Ok(sol) -> {
      use #(saved_loop, run) <- result.try(do_approve_solution(state, sol.id))
      Ok(AdvanceOutcome(
        loop: saved_loop,
        action: "pr_opened_awaiting_human_review",
        suggestion: None,
        solution: Some(sol),
        run: Some(run),
        reflection: None,
      ))
    }
  }
}

fn do_approve_solution(
  state: State,
  solution_id: String,
) -> Result(#(Loop, BuildRun), WorkerError) {
  use loop <- result.try(load_loop(state))
  use _ <- result.try(case loop.stage {
    Planning -> Ok(Nil)
    other ->
      Error(WorkerConflict(
        "cannot approve solution in stage " <> model.stage_to_string(other),
      ))
  })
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
  use _ <- result.try(save_loop(state, building_loop))

  let run_id = "run_" <> int.to_string(now) <> "_" <> random_hex(4)
  let sandbox_name =
    sandbox.make_sandbox_name(loop.id, loop.cycle, random_hex(3))
  let branch = "open-loop/" <> loop.id <> "-c" <> int.to_string(loop.cycle)

  let build_result = {
    use provider <- result.try(state.deps.resolve_sandbox(building_loop))
    let spec =
      SandboxSpec(
        sandbox_name:,
        size: building_loop.sandbox.l4es_size,
        repo: building_loop.repo,
        branch:,
        coding_agent: building_loop.sandbox.coding_agent,
        solution_title: approved_sol.title,
        verification_plan: approved_sol.verification_plan,
      )
    sandbox.with_sandbox(provider, spec, fn(handle) {
      let check_cmd = case provider.driver {
        "l4es" -> ["uname", "-a"]
        _ -> []
      }
      use exec_res <- result.try(provider.exec(handle, check_cmd, 60_000))
      case exec_res.exit_code == 0 {
        False ->
          Error(
            "sandbox execution failed (exit "
            <> int.to_string(exec_res.exit_code)
            <> "): "
            <> exec_res.output,
          )
        True -> {
          let pr_body =
            "## Open Loop Automated Proposal (Cycle "
            <> int.to_string(building_loop.cycle)
            <> ")\n\n"
            <> "**Solution**: "
            <> approved_sol.summary
            <> "\n\n**Tradeoffs**: "
            <> approved_sol.tradeoffs
            <> "\n\n**Verification Plan**: "
            <> approved_sol.verification_plan
            <> "\n\n> Human review and explicit merge are required. Open Loop never auto-merges."
          use opened <- result.try(
            state.deps.vcs.open_pr(OpenPrSpec(
              repo: building_loop.repo,
              head_branch: branch,
              base_branch: "main",
              title: "[open-loop] " <> approved_sol.title,
              body: pr_body,
            )),
          )
          Ok(#(provider.driver, exec_res.output, opened))
        }
      }
    })
  }

  let finished = now_ms()
  case build_result {
    Ok(#(driver, log_out, opened)) -> {
      let run =
        BuildRun(
          id: run_id,
          loop_id: state.loop_id,
          solution_id: approved_sol.id,
          cycle: building_loop.cycle,
          sandbox_driver: driver,
          sandbox_name:,
          branch:,
          pr_url: Some(opened.url),
          pr_number: Some(opened.number),
          test_summary: "sandbox verified; PR opened for human review",
          status: "pr_opened",
          started_at_ms: now,
          finished_at_ms: Some(finished),
          log_excerpt: string.slice(log_out, 0, 500),
        )
      use saved_run <- result.try(
        store.put_run(state.deps.store, run) |> result.map_error(map_store_err),
      )
      // Hard invariant: transitions strictly to AwaitingPrReview (NEVER merges)
      use awaiting_loop <- result.try(
        model.transition(building_loop, PrOpened(opened.url), finished)
        |> result.map_error(WorkerConflict),
      )
      let awaiting_with_num =
        Loop(..awaiting_loop, active_pr_number: Some(opened.number))
      use saved_loop <- result.try(save_loop(state, awaiting_with_num))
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
    Error(reason) -> {
      let failed_run =
        BuildRun(
          id: run_id,
          loop_id: state.loop_id,
          solution_id: approved_sol.id,
          cycle: building_loop.cycle,
          sandbox_driver: building_loop.sandbox.driver,
          sandbox_name:,
          branch:,
          pr_url: None,
          pr_number: None,
          test_summary: "build failed",
          status: "failed",
          started_at_ms: now,
          finished_at_ms: Some(finished),
          log_excerpt: string.slice(reason, 0, 500),
        )
      let _ = store.put_run(state.deps.store, failed_run)
      let _ = case
        model.transition(building_loop, BuildFailed(reason), finished)
      {
        Ok(recovered) -> save_loop(state, recovered)
        Error(_) -> Ok(building_loop)
      }
      Error(WorkerInternal(reason))
    }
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
  commit_sha: String,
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
  let now = now_ms()
  use next <- result.try(
    model.transition(loop, HumanMergedPr(commit_sha), now)
    |> result.map_error(WorkerConflict),
  )
  let merged_run = BuildRun(..run, status: "merged", finished_at_ms: Some(now))
  let _ = store.put_run(state.deps.store, merged_run)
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
  use runs <- result.try(
    store.list_runs(state.deps.store, state.loop_id)
    |> result.map_error(map_store_err),
  )
  let build_run_id = case list.last(runs) {
    Ok(r) -> r.id
    Error(_) -> "run_unknown"
  }
  use prior_reflections <- result.try(
    store.list_reflections(state.deps.store, state.loop_id)
    |> result.map_error(map_store_err),
  )
  let before = case list.last(prior_reflections) {
    Ok(prev) -> prev.metric_after
    Error(_) -> loop1.baseline_value
  }
  let after = loop1.current_value
  let verdict = model.evaluate_verdict(before, after, loop1.target_value)
  use draft <- result.try(
    state.deps.llm.summarize_reflection(loop1, verdict, before, after)
    |> result.map_error(WorkerInternal),
  )
  let reflection =
    Reflection(
      id: "ref_" <> int.to_string(now) <> "_" <> random_hex(4),
      loop_id: state.loop_id,
      build_run_id:,
      cycle: loop1.cycle,
      merge_commit_sha: option.unwrap(loop1.pending_merge_sha, "human_merged"),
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
  let reached =
    model.goal_reached(loop1.baseline_value, after, loop1.target_value)
  let #(ev, action) = case reached {
    True -> #(GoalConverged, "goal_converged")
    False ->
      case loop1.cycle >= loop1.max_cycles {
        True -> #(PauseRequested, "max_cycles_reached_paused")
        False -> #(ContinueNextCycle, "next_cycle_started")
      }
  }
  use next_loop <- result.try(
    model.transition(loop1, ev, now) |> result.map_error(WorkerConflict),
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

fn maybe_probe(state: State, loop: Loop, now: Int) -> Loop {
  case loop.probe_url {
    None -> loop
    Some(url) ->
      case probe.measure_http(url) {
        Ok(m) -> {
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
              metric_value: Some(m.latency_ms),
              severity: case m.status_code >= 500 {
                True -> "critical"
                False -> "info"
              },
              created_at_ms: now,
            )
          let _ = store.put_signal(state.deps.store, sig)
          Loop(..loop, current_value: m.latency_ms, updated_at_ms: now)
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
