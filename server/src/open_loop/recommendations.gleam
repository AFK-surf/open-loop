//// Bounded, in-memory drafts. A Station can submit before its task.put reply
//// arrives, so updating the result and attaching the chat are separate
//// atomic operations over the same record.

import gleam/dict.{type Dict}
import gleam/erlang/process.{type Subject}
import gleam/int
import gleam/json.{type Json}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/otp/supervision
import open_loop/model

const ttl_ms = 1_800_000

const capacity = 200

pub type Status {
  Pending
  Ready
  Failed
}

pub type Recommendation {
  Recommendation(
    id: String,
    workspace_id: String,
    repo: String,
    base_branch: String,
    goal: String,
    status: Status,
    suggested_name: String,
    metrics: List(model.LoopMetric),
    cadence_seconds: Option(Int),
    merge_method: Option(model.MergeMethod),
    rationale: String,
    error: String,
    monoid_chat: Option(String),
    monoid_chat_url: Option(String),
    created_at_ms: Int,
    updated_at_ms: Int,
  )
}

pub opaque type RecommendationsStore {
  RecommendationsStore(Subject(Message))
}

pub opaque type Message {
  Edit(
    id: String,
    update: fn(Option(Recommendation)) -> Option(Recommendation),
    reply: Subject(#(Option(Recommendation), Option(Recommendation))),
  )
}

pub fn from_name(name: process.Name(Message)) -> RecommendationsStore {
  RecommendationsStore(process.named_subject(name))
}

pub fn supervised(
  name: process.Name(Message),
) -> supervision.ChildSpecification(RecommendationsStore) {
  supervision.worker(fn() {
    actor.new_with_initialiser(1000, fn(_) {
      Ok(actor.initialised(dict.new()) |> actor.returning(from_name(name)))
    })
    |> actor.on_message(handle)
    |> actor.named(name)
    |> actor.start
  })
}

pub fn edit(
  store: RecommendationsStore,
  id: String,
  update: fn(Option(Recommendation)) -> Option(Recommendation),
) -> #(Option(Recommendation), Option(Recommendation)) {
  let RecommendationsStore(subject) = store
  process.call(subject, 5000, fn(reply) { Edit(id:, update:, reply:) })
}

pub fn get(store: RecommendationsStore, id: String) -> Option(Recommendation) {
  let #(rec, _) = edit(store, id, fn(current) { current })
  rec
}

fn handle(
  state: Dict(String, Recommendation),
  message: Message,
) -> actor.Next(Dict(String, Recommendation), Message) {
  let Edit(id, update, reply) = message
  let now = now_ms()
  let live = dict.filter(state, fn(_, rec) { rec.updated_at_ms + ttl_ms > now })
  let previous = dict.get(live, id) |> option.from_result
  let current = update(previous)
  let next = case current {
    None -> dict.delete(live, id)
    Some(rec) -> {
      let kept = case previous, dict.size(live) >= capacity {
        None, True ->
          live
          |> dict.values
          |> list.sort(fn(a, b) {
            int.compare(b.updated_at_ms, a.updated_at_ms)
          })
          |> list.take(capacity - 1)
          |> list.map(fn(r) { #(r.id, r) })
          |> dict.from_list
        _, _ -> live
      }
      dict.insert(kept, id, rec)
    }
  }
  process.send(reply, #(previous, current))
  actor.continue(next)
}

pub fn to_json(rec: Recommendation) -> Json {
  json.object([
    #("id", json.string(rec.id)),
    #("workspace_id", json.string(rec.workspace_id)),
    #("repo", json.string(rec.repo)),
    #("base_branch", json.string(rec.base_branch)),
    #("goal", json.string(rec.goal)),
    #(
      "status",
      json.string(case rec.status {
        Pending -> "pending"
        Ready -> "ready"
        Failed -> "failed"
      }),
    ),
    #("suggested_name", json.string(rec.suggested_name)),
    #("metrics", json.array(rec.metrics, model.loop_metric_to_json)),
    #("cadence_seconds", json.nullable(rec.cadence_seconds, json.int)),
    #(
      "merge_method",
      json.nullable(rec.merge_method, fn(method) {
        json.string(model.merge_method_to_string(method))
      }),
    ),
    #("rationale", json.string(rec.rationale)),
    #("error", json.string(rec.error)),
    #("monoid_chat", json.nullable(rec.monoid_chat, json.string)),
    #("monoid_chat_url", json.nullable(rec.monoid_chat_url, json.string)),
    #("created_at_ms", json.int(rec.created_at_ms)),
    #("updated_at_ms", json.int(rec.updated_at_ms)),
  ])
}

@external(erlang, "open_loop_ffi", "now_ms")
fn now_ms() -> Int
