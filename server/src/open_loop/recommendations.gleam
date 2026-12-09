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
import logging
import open_loop/model

const ttl_ms = 1_800_000

const sweep_interval_ms = 60_000

const pending_capacity = 5

const workspace_capacity = 20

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
    chat_archived: Bool,
    created_at_ms: Int,
    updated_at_ms: Int,
  )
}

pub opaque type RecommendationsStore {
  RecommendationsStore(Subject(Message))
}

pub opaque type Message {
  Insert(Recommendation, Subject(Result(Nil, Nil)))
  Edit(
    id: String,
    update: fn(Recommendation) -> Option(Recommendation),
    reply: Subject(#(Option(Recommendation), Option(Recommendation))),
  )
  Sweep
  ChatArchived(String)
  ArchiveDetachedChat(String)
}

type State {
  State(
    drafts: Dict(String, Recommendation),
    self: Subject(Message),
    archive_chat: fn(String) -> Result(Nil, String),
  )
}

pub fn from_name(name: process.Name(Message)) -> RecommendationsStore {
  RecommendationsStore(process.named_subject(name))
}

pub fn supervised(
  name: process.Name(Message),
  archive_chat: fn(String) -> Result(Nil, String),
) -> supervision.ChildSpecification(RecommendationsStore) {
  supervision.worker(fn() {
    actor.new_with_initialiser(1000, fn(named) {
      // Timer and archive replies belong to this process, even after a restart
      // registers the same name again.
      let self = process.new_subject()
      let selector =
        process.new_selector() |> process.select(named) |> process.select(self)
      let _ = process.send_after(self, sweep_interval_ms, Sweep)
      Ok(
        actor.initialised(State(dict.new(), self, archive_chat))
        |> actor.selecting(selector)
        |> actor.returning(from_name(name)),
      )
    })
    |> actor.on_message(handle)
    |> actor.named(name)
    |> actor.start
  })
}

/// Reserve a Pending slot before inviting the Station. Admission, expiry and
/// eviction run in the actor mailbox, so concurrent requests share one limit.
pub fn insert(
  store: RecommendationsStore,
  draft: Recommendation,
) -> Result(Nil, Nil) {
  let RecommendationsStore(subject) = store
  process.call(subject, 5000, fn(reply) { Insert(draft, reply) })
}

pub fn edit(
  store: RecommendationsStore,
  id: String,
  update: fn(Recommendation) -> Option(Recommendation),
) -> #(Option(Recommendation), Option(Recommendation)) {
  let RecommendationsStore(subject) = store
  process.call(subject, 5000, fn(reply) { Edit(id:, update:, reply:) })
}

pub fn get(store: RecommendationsStore, id: String) -> Option(Recommendation) {
  let #(rec, _) = edit(store, id, Some)
  rec
}

/// A Station may acknowledge dispatch after the draft has expired.
pub fn archive_detached_chat(store: RecommendationsStore, chat: String) -> Nil {
  let RecommendationsStore(subject) = store
  process.send(subject, ArchiveDetachedChat(chat))
}

fn handle(state: State, message: Message) -> actor.Next(State, Message) {
  case message {
    Insert(draft, reply) -> {
      let state = expire(state)
      let drafts =
        state.drafts
        |> dict.values
        |> list.filter(fn(rec) { rec.workspace_id == draft.workspace_id })
      let pending = list.count(drafts, fn(rec) { rec.status == Pending })
      case pending >= pending_capacity {
        True -> {
          process.send(reply, Error(Nil))
          actor.continue(state)
        }
        False -> {
          let state = case list.length(drafts) >= workspace_capacity {
            False -> state
            True -> {
              // Keep in-flight analyses. At capacity there are at most four
              // Pending drafts before admission, so a completed draft exists.
              let assert [oldest, ..] =
                drafts
                |> list.filter(fn(rec) { rec.status != Pending })
                |> list.sort(fn(a, b) {
                  int.compare(a.updated_at_ms, b.updated_at_ms)
                })
              drop(state, oldest)
            }
          }
          process.send(reply, Ok(Nil))
          actor.continue(
            State(..state, drafts: dict.insert(state.drafts, draft.id, draft)),
          )
        }
      }
    }
    Edit(id, update, reply) -> {
      let now = now_ms()
      let #(state, previous) = case dict.get(state.drafts, id) {
        Ok(rec) if rec.updated_at_ms + ttl_ms <= now -> #(drop(state, rec), None)
        Ok(rec) -> #(state, Some(rec))
        Error(_) -> #(state, None)
      }
      let current = option.then(previous, update)
      let next = case previous, current {
        Some(rec), None -> drop(state, rec)
        Some(before), Some(after) -> {
          // Submit and attach can arrive in either order. Archive once both
          // have happened, and keep failed attempts eligible for TTL cleanup.
          case after.status, after.monoid_chat {
            Ready, Some(chat)
              if before.status != Ready || before.monoid_chat == None
            -> archive_recommendation_chat(state, Some(id), chat)
            _, _ -> Nil
          }
          State(..state, drafts: dict.insert(state.drafts, id, after))
        }
        None, _ -> state
      }
      process.send(reply, #(previous, current))
      actor.continue(next)
    }
    Sweep -> {
      let _ = process.send_after(state.self, sweep_interval_ms, Sweep)
      actor.continue(expire(state))
    }
    ChatArchived(id) -> {
      case dict.get(state.drafts, id) {
        Ok(rec) ->
          actor.continue(
            State(
              ..state,
              drafts: dict.insert(
                state.drafts,
                id,
                Recommendation(..rec, chat_archived: True),
              ),
            ),
          )
        Error(_) -> actor.continue(state)
      }
    }
    ArchiveDetachedChat(chat) -> {
      archive_recommendation_chat(state, None, chat)
      actor.continue(state)
    }
  }
}

fn expire(state: State) -> State {
  let now = now_ms()
  dict.fold(state.drafts, state, fn(state, _, rec) {
    case rec.updated_at_ms + ttl_ms <= now {
      True -> drop(state, rec)
      False -> state
    }
  })
}

fn drop(state: State, rec: Recommendation) -> State {
  case rec.chat_archived, rec.monoid_chat {
    False, Some(chat) -> archive_recommendation_chat(state, None, chat)
    _, _ -> Nil
  }
  State(..state, drafts: dict.delete(state.drafts, rec.id))
}

fn archive_recommendation_chat(
  state: State,
  id: Option(String),
  chat: String,
) -> Nil {
  let State(self:, archive_chat:, ..) = state
  let _ =
    process.spawn_unlinked(fn() {
      case archive_chat(chat), id {
        Ok(_), Some(id) -> process.send(self, ChatArchived(id))
        Ok(_), None -> Nil
        Error(err), _ ->
          logging.log(
            logging.Warning,
            "Recommendation chat cleanup failed: " <> err,
          )
      }
    })
  Nil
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
