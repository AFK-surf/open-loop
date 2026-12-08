//// LlmProvider port: OpenAI-compatible HTTP client (via gleam_httpc) + deterministic heuristic provider.

import gleam/dynamic/decode
import gleam/http
import gleam/http/request
import gleam/httpc
import gleam/int
import gleam/json
import gleam/list
import gleam/result
import gleam/string
import open_loop/model.{
  type Loop, type MetricVerdict, type Reflection, type Signal, type Suggestion,
  Improved, Neutral, Regressed,
}

pub type SuggestionDraft {
  SuggestionDraft(
    title: String,
    rationale: String,
    expected_impact: String,
    confidence_pct: Int,
  )
}

pub type SolutionDraft {
  SolutionDraft(
    title: String,
    summary: String,
    tradeoffs: String,
    files_scope: List(String),
    verification_plan: String,
  )
}

pub type ReflectionDraft {
  ReflectionDraft(learning: String, next_action: String)
}

pub type LlmProvider {
  LlmProvider(
    name: String,
    propose_suggestions: fn(Loop, List(Signal), List(Reflection)) ->
      Result(List(SuggestionDraft), String),
    design_solution: fn(Loop, Suggestion, List(Reflection)) ->
      Result(SolutionDraft, String),
    summarize_reflection: fn(Loop, MetricVerdict, Int, Int) ->
      Result(ReflectionDraft, String),
  )
}

/// Deterministic heuristic provider used when no external LLM API key is configured or in offline tests.
pub fn heuristic_provider() -> LlmProvider {
  LlmProvider(
    name: "heuristic",
    propose_suggestions: fn(loop, signals, memories) {
      let top_sig = case list.reverse(signals) {
        [latest, ..] -> latest.summary
        [] -> "Metric drift observed on " <> loop.metric_name
      }
      let mem_note = case memories {
        [] -> "First cycle baseline."
        ms ->
          "Informed by "
          <> int.to_string(list.length(ms))
          <> " prior reflection(s)."
      }
      let delta = int.absolute_value(loop.current_value - loop.target_value)
      Ok([
        SuggestionDraft(
          title: "Optimize "
            <> loop.metric_name
            <> " for "
            <> loop.name
            <> " (cycle "
            <> int.to_string(loop.cycle)
            <> ")",
          rationale: "Signal: " <> top_sig <> ". " <> mem_note,
          expected_impact: "Close "
            <> int.to_string(delta)
            <> " gap toward target "
            <> int.to_string(loop.target_value),
          confidence_pct: 78,
        ),
      ])
    },
    design_solution: fn(loop, suggestion, _memories) {
      Ok(SolutionDraft(
        title: "Patch: " <> suggestion.title,
        summary: "Targeted minimal change in "
          <> loop.repo
          <> " addressing "
          <> suggestion.rationale,
        tradeoffs: "Scoped strictly to hot path to minimize regression surface and keep PR reviewable.",
        files_scope: ["src/", "tests/"],
        verification_plan: "Run unit test suite and benchmark "
          <> loop.metric_name
          <> " inside isolated "
          <> loop.sandbox.driver
          <> " sandbox before opening PR.",
      ))
    },
    summarize_reflection: fn(loop, verdict, before, after) {
      let verdict_word = model.verdict_to_string(verdict)
      let next = case
        model.goal_reached(loop.baseline_value, after, loop.target_value)
      {
        True -> "Target reached — mark loop converged."
        False ->
          case verdict {
            Improved -> "Continue next cycle building on verified improvement."
            Neutral ->
              "Pivot to next highest-leverage bottleneck in next cycle."
            Regressed ->
              "Avoid repeating this pattern; investigate rollback or alternative."
          }
      }
      Ok(ReflectionDraft(
        learning: "Cycle "
          <> int.to_string(loop.cycle)
          <> " "
          <> verdict_word
          <> ": "
          <> loop.metric_name
          <> " moved from "
          <> int.to_string(before)
          <> " to "
          <> int.to_string(after)
          <> " (target "
          <> int.to_string(loop.target_value)
          <> ").",
        next_action: next,
      ))
    },
  )
}

/// Real OpenAI-compatible Chat Completions provider (works with OpenAI, OpenRouter, Gemini compat, vLLM).
pub fn openai_compat_provider(
  base_url: String,
  api_key: String,
  model_name: String,
) -> LlmProvider {
  let fallback = heuristic_provider()
  LlmProvider(
    name: "openai_compat:" <> model_name,
    propose_suggestions: fn(loop, signals, memories) {
      let prompt =
        "Return strict JSON {\"title\":string,\"rationale\":string,\"expected_impact\":string,\"confidence_pct\":int}. "
        <> "Loop: "
        <> loop.name
        <> " ("
        <> loop.repo
        <> "), metric="
        <> loop.metric_name
        <> ", current="
        <> int.to_string(loop.current_value)
        <> ", target="
        <> int.to_string(loop.target_value)
        <> ", signals="
        <> int.to_string(list.length(signals))
      case chat_completion(base_url, api_key, model_name, prompt) {
        Ok(content) ->
          case parse_suggestion_draft(content) {
            Ok(draft) -> Ok([draft])
            Error(_) -> fallback.propose_suggestions(loop, signals, memories)
          }
        Error(_) -> fallback.propose_suggestions(loop, signals, memories)
      }
    },
    design_solution: fn(loop, suggestion, memories) {
      let prompt =
        "Return strict JSON {\"title\":string,\"summary\":string,\"tradeoffs\":string,\"files_scope\":[string],\"verification_plan\":string}. "
        <> "Repo: "
        <> loop.repo
        <> ", suggestion: "
        <> suggestion.title
        <> " — "
        <> suggestion.rationale
      case chat_completion(base_url, api_key, model_name, prompt) {
        Ok(content) ->
          case parse_solution_draft(content) {
            Ok(draft) -> Ok(draft)
            Error(_) -> fallback.design_solution(loop, suggestion, memories)
          }
        Error(_) -> fallback.design_solution(loop, suggestion, memories)
      }
    },
    summarize_reflection: fn(loop, verdict, before, after) {
      let prompt =
        "Return strict JSON {\"learning\":string,\"next_action\":string}. "
        <> "Loop "
        <> loop.name
        <> " verdict="
        <> model.verdict_to_string(verdict)
        <> " before="
        <> int.to_string(before)
        <> " after="
        <> int.to_string(after)
      case chat_completion(base_url, api_key, model_name, prompt) {
        Ok(content) ->
          case parse_reflection_draft(content) {
            Ok(draft) -> Ok(draft)
            Error(_) ->
              fallback.summarize_reflection(loop, verdict, before, after)
          }
        Error(_) -> fallback.summarize_reflection(loop, verdict, before, after)
      }
    },
  )
}

fn strip_trailing_slash(url: String) -> String {
  let trimmed = string.trim(url)
  case string.ends_with(trimmed, "/") {
    True -> strip_trailing_slash(string.drop_end(trimmed, 1))
    False -> trimmed
  }
}

fn chat_completion(
  base_url: String,
  api_key: String,
  model_name: String,
  prompt: String,
) -> Result(String, String) {
  let url = strip_trailing_slash(base_url) <> "/chat/completions"
  use req0 <- result.try(
    request.to(url) |> result.replace_error("invalid LLM base_url: " <> url),
  )
  let body =
    json.to_string(
      json.object([
        #("model", json.string(model_name)),
        #("temperature", json.float(0.2)),
        #(
          "messages",
          json.array(
            [
              json.object([
                #("role", json.string("system")),
                #(
                  "content",
                  json.string(
                    "You are Open Loop, a concise continuous product optimization agent. Always output strict JSON.",
                  ),
                ),
              ]),
              json.object([
                #("role", json.string("user")),
                #("content", json.string(prompt)),
              ]),
            ],
            fn(x) { x },
          ),
        ),
      ]),
    )
  let req =
    req0
    |> request.set_method(http.Post)
    |> request.set_header("content-type", "application/json")
    |> request.set_header("authorization", "Bearer " <> api_key)
    |> request.set_body(body)
  use resp <- result.try(
    httpc.configure()
    |> httpc.timeout(30_000)
    |> httpc.dispatch(req)
    |> result.map_error(fn(e) { string.inspect(e) }),
  )
  case resp.status >= 200 && resp.status < 300 {
    False ->
      Error("LLM HTTP " <> int.to_string(resp.status) <> ": " <> resp.body)
    True -> {
      let content_decoder =
        decode.at(
          ["choices"],
          decode.list(decode.at(["message", "content"], decode.string)),
        )
      case json.parse(resp.body, content_decoder) {
        Ok([first, ..]) -> Ok(first)
        _ -> Error("unexpected LLM completion shape")
      }
    }
  }
}

fn parse_suggestion_draft(raw: String) -> Result(SuggestionDraft, String) {
  let dec = {
    use title <- decode.field("title", decode.string)
    use rationale <- decode.field("rationale", decode.string)
    use expected_impact <- decode.field("expected_impact", decode.string)
    use confidence_pct <- decode.optional_field(
      "confidence_pct",
      75,
      decode.int,
    )
    decode.success(SuggestionDraft(
      title:,
      rationale:,
      expected_impact:,
      confidence_pct:,
    ))
  }
  json.parse(strip_code_fence(raw), dec)
  |> result.map_error(string.inspect)
}

fn parse_solution_draft(raw: String) -> Result(SolutionDraft, String) {
  let dec = {
    use title <- decode.field("title", decode.string)
    use summary <- decode.field("summary", decode.string)
    use tradeoffs <- decode.field("tradeoffs", decode.string)
    use files_scope <- decode.optional_field(
      "files_scope",
      [],
      decode.list(decode.string),
    )
    use verification_plan <- decode.field("verification_plan", decode.string)
    decode.success(SolutionDraft(
      title:,
      summary:,
      tradeoffs:,
      files_scope:,
      verification_plan:,
    ))
  }
  json.parse(strip_code_fence(raw), dec)
  |> result.map_error(string.inspect)
}

fn parse_reflection_draft(raw: String) -> Result(ReflectionDraft, String) {
  let dec = {
    use learning <- decode.field("learning", decode.string)
    use next_action <- decode.field("next_action", decode.string)
    decode.success(ReflectionDraft(learning:, next_action:))
  }
  json.parse(strip_code_fence(raw), dec)
  |> result.map_error(string.inspect)
}

fn strip_code_fence(s: String) -> String {
  let t = string.trim(s)
  case string.starts_with(t, "```") {
    False -> t
    True ->
      case string.split_once(t, "\n") {
        Ok(#(_, rest)) ->
          case string.ends_with(rest, "```") {
            True -> string.drop_end(rest, 3) |> string.trim
            False -> string.trim(rest)
          }
        Error(_) -> t
      }
  }
}
