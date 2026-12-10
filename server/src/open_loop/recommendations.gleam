//// Bounded, durable recommendation drafts. A Station can submit before its task.put reply
//// arrives, so updating the result and attaching the chat are separate
//// atomic operations over the same record.

import gleam/bit_array
import gleam/dict.{type Dict}
import gleam/dynamic/decode.{type Decoder}
import gleam/erlang/process.{type Pid, type Subject}
import gleam/int
import gleam/json.{type Json}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/otp/supervision
import gleam/result
import gleam/string
import logging
import open_loop/actor_call
import open_loop/model
import open_loop/serial_io
import open_loop/storage/port.{type Storage, type StorageError}
import open_loop/store

const directory = "recommendations"

const archive_directory = "recommendation_archives"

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

pub type StoreError {
  QuotaReached
  StorageUnavailable
}

type DraftEdit =
  #(Option(Recommendation), Option(Recommendation))

pub opaque type Message {
  Insert(Recommendation, Subject(Result(Nil, StoreError)))
  Edit(
    id: String,
    update: fn(Recommendation) -> Option(Recommendation),
    reply: Subject(Result(DraftEdit, StoreError)),
  )
  Sweep
  ChatArchived(String)
  ArchiveJobCompleted(String)
  ArchiveDetachedChat(String)
  IoCompleted(Pid, drafts: Dict(String, StoredDraft))
  IoFailed(Pid)
  IoDown(process.Down)
  RetryReload
}

type StoredDraft {
  StoredDraft(rec: Recommendation, etag: String)
}

type DraftJob {
  Work(Message)
  ReloadDrafts
}

type ActiveJob {
  ActiveJob(pid: Pid, monitor: process.Monitor, job: DraftJob)
}

type State {
  State(
    drafts: Dict(String, StoredDraft),
    storage: Storage,
    io: serial_io.Queue(Message),
    active: Option(ActiveJob),
    recovering: Bool,
    self: Subject(Message),
    archive_chat: fn(String) -> Result(Nil, String),
  )
}

pub fn from_name(name: process.Name(Message)) -> RecommendationsStore {
  RecommendationsStore(process.named_subject(name))
}

pub fn supervised(
  name: process.Name(Message),
  storage: Storage,
  archive_chat: fn(String) -> Result(Nil, String),
) -> supervision.ChildSpecification(RecommendationsStore) {
  supervision.worker(fn() {
    actor.new_with_initialiser(port.operation_timeout_ms + 15_000, fn(named) {
      // Timer and archive replies belong to this process, even after a restart
      // registers the same name again.
      let self = process.new_subject()
      let selector =
        process.new_selector()
        |> process.select(named)
        |> process.select(self)
        |> process.select_monitors(IoDown)
      use drafts <- result.try(load_drafts(storage))
      let state =
        State(
          drafts:,
          storage:,
          self:,
          archive_chat:,
          io: serial_io.new(),
          active: None,
          recovering: False,
        )
      // Resume cleanup after startup without blocking admission to the actor.
      process.send(self, Sweep)
      Ok(
        actor.initialised(state)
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
) -> Result(Nil, StoreError) {
  call(store, fn(reply) { Insert(draft, reply) })
}

pub fn edit(
  store: RecommendationsStore,
  id: String,
  update: fn(Recommendation) -> Option(Recommendation),
) -> Result(DraftEdit, StoreError) {
  call(store, fn(reply) { Edit(id:, update:, reply:) })
}

pub fn get(
  store: RecommendationsStore,
  id: String,
) -> Result(Option(Recommendation), StoreError) {
  edit(store, id, Some) |> result.map(fn(edit) { edit.0 })
}

fn call(
  store: RecommendationsStore,
  build: fn(Subject(Result(a, StoreError))) -> Message,
) -> Result(a, StoreError) {
  let RecommendationsStore(subject) = store
  let reply = process.new_subject()
  process.send(subject, build(reply))
  case process.receive(reply, port.operation_timeout_ms * 3) {
    Ok(result) -> result
    Error(_) -> Error(StorageUnavailable)
  }
}

/// A Station may acknowledge dispatch after the draft has expired.
pub fn archive_detached_chat(store: RecommendationsStore, chat: String) -> Nil {
  let RecommendationsStore(subject) = store
  process.send(subject, ArchiveDetachedChat(chat))
}

fn handle(state: State, message: Message) -> actor.Next(State, Message) {
  let recovering = state.recovering
  let next = case message {
    IoCompleted(pid, drafts) ->
      case state.active {
        Some(ActiveJob(active, monitor, job)) if pid == active -> {
          process.demonitor_process(monitor)
          schedule_sweep(state.self, job)
          let #(io, next) = serial_io.complete(state.io)
          launch(
            State(..state, drafts:, io:, active: None, recovering: False),
            option.map(next, Work),
          )
        }
        _ -> state
      }
    IoFailed(pid) | IoDown(process.ProcessDown(pid:, ..)) ->
      case state.active {
        Some(ActiveJob(active, monitor, job)) if pid == active -> {
          process.demonitor_process(monitor)
          recover(State(..state, active: None, recovering: True), job)
        }
        _ -> state
      }
    IoDown(process.PortDown(..)) -> state
    RetryReload ->
      case state.active, state.recovering {
        None, True -> launch(state, Some(ReloadDrafts))
        _, _ -> state
      }
    Insert(..) | Edit(..) if recovering -> {
      fail_job(message)
      state
    }
    _ -> {
      let #(io, next) = serial_io.enqueue(state.io, message)
      launch(State(..state, io:), option.map(next, Work))
    }
  }
  actor.continue(next)
}

fn recover(state: State, job: DraftJob) -> State {
  case job {
    Work(message) -> {
      fail_job(message)
      schedule_sweep(state.self, job)
      launch(state, Some(ReloadDrafts))
    }
    ReloadDrafts -> {
      let _ = process.send_after(state.self, 1000, RetryReload)
      state
    }
  }
}

fn fail_job(message: Message) -> Nil {
  case message {
    Insert(_, reply) -> process.send(reply, Error(StorageUnavailable))
    Edit(_, _, reply) -> process.send(reply, Error(StorageUnavailable))
    _ -> Nil
  }
}

fn schedule_sweep(self: Subject(Message), job: DraftJob) -> Nil {
  case job {
    Work(Sweep) -> {
      let _ = process.send_after(self, sweep_interval_ms, Sweep)
      Nil
    }
    _ -> Nil
  }
}

fn launch(state: State, next: Option(DraftJob)) -> State {
  case next {
    None -> state
    Some(job) -> {
      let self = state.self
      let snapshot = State(..state, io: serial_io.new(), active: None)
      let #(pid, monitor) =
        actor_call.spawn_monitored(fn() {
          let outcome =
            safe_call(
              fn() {
                case job {
                  Work(message) -> Ok(perform(snapshot, message).drafts)
                  ReloadDrafts -> load_drafts(snapshot.storage)
                }
              },
              Error,
            )
          let message = case outcome {
            Ok(drafts) -> IoCompleted(process.self(), drafts)
            Error(error) -> {
              logging.log(
                logging.Warning,
                "recommendation storage task failed: " <> error,
              )
              IoFailed(process.self())
            }
          }
          process.send(self, message)
        })
      State(..state, active: Some(ActiveJob(pid, monitor, job)))
    }
  }
}

@external(erlang, "open_loop_ffi", "safe_call")
fn safe_call(fun: fn() -> a, on_error: fn(String) -> a) -> a

fn perform(state: State, message: Message) -> State {
  case message {
    Insert(draft, reply) -> {
      let #(state, outcome) = admit(expire(state), draft)
      process.send(reply, outcome)
      state
    }
    Edit(id, update, reply) -> {
      let #(state, outcome) = edit_draft(state, id, update, 3)
      process.send(reply, outcome)
      state
    }
    Sweep -> {
      retry_archive_jobs(state)
      let state = expire(state)
      archive_ready_chats(state)
      state
    }
    ChatArchived(id) -> {
      let #(state, _) =
        edit_draft(
          state,
          id,
          fn(rec) { Some(Recommendation(..rec, chat_archived: True)) },
          3,
        )
      state
    }
    ArchiveJobCompleted(path) -> {
      let _ = delete_object(state.storage, path)
      state
    }
    IoCompleted(..) | IoFailed(_) | IoDown(_) | RetryReload -> state
    ArchiveDetachedChat(chat) -> {
      archive_chat_async(state, None, chat)
      state
    }
  }
}

fn admit(
  state: State,
  rec: Recommendation,
) -> #(State, Result(Nil, StoreError)) {
  let drafts =
    state.drafts
    |> dict.values
    |> list.filter(fn(draft) { draft.rec.workspace_id == rec.workspace_id })
  let pending = list.count(drafts, fn(draft) { draft.rec.status == Pending })
  case pending >= pending_capacity {
    True -> #(state, Error(QuotaReached))
    False -> {
      let #(state, room) = case list.length(drafts) >= workspace_capacity {
        False -> #(state, Ok(Nil))
        True -> {
          // Keep in-flight analyses. At capacity there are at most four
          // Pending drafts before admission, so a completed draft exists.
          let assert [oldest, ..] =
            drafts
            |> list.filter(fn(draft) { draft.rec.status != Pending })
            |> list.sort(fn(a, b) {
              int.compare(a.rec.updated_at_ms, b.rec.updated_at_ms)
            })
          drop(state, oldest.rec)
        }
      }
      let written = {
        use _ <- result.try(room)
        state.storage.put_if_none_match(key(rec.id), encode(rec))
        |> result.map_error(storage_fault)
      }
      case written {
        Ok(etag) -> #(remember(state, StoredDraft(rec, etag)), Ok(Nil))
        Error(err) -> #(state, Error(err))
      }
    }
  }
}

fn edit_draft(
  state: State,
  id: String,
  update: fn(Recommendation) -> Option(Recommendation),
  attempts: Int,
) -> #(State, Result(DraftEdit, StoreError)) {
  case find_draft(state, id) {
    Error(err) -> #(state, Error(err))
    Ok(None) -> #(forget(state, id), Ok(#(None, None)))
    Ok(Some(draft)) -> {
      let state = remember(state, draft)
      let rec = draft.rec
      case is_expired(rec, now_ms()) {
        True -> {
          let #(state, _) = drop(state, rec)
          #(state, Ok(#(None, None)))
        }
        False ->
          case update(rec) {
            None -> {
              let #(state, outcome) = drop(state, rec)
              #(state, result.map(outcome, fn(_) { #(Some(rec), None) }))
            }
            Some(after) if after == rec -> #(state, Ok(#(Some(rec), Some(rec))))
            Some(after) ->
              case
                state.storage.put_if_match(key(id), draft.etag, encode(after))
              {
                Ok(etag) -> {
                  // Submit and attach can arrive in either order.
                  case
                    rec.status,
                    rec.monoid_chat,
                    after.status,
                    after.monoid_chat
                  {
                    before, chat_before, Ready, Some(chat)
                      if before != Ready || chat_before == None
                    -> archive_chat_async(state, Some(ChatArchived(id)), chat)
                    _, _, _, _ -> Nil
                  }
                  #(
                    remember(state, StoredDraft(after, etag)),
                    Ok(#(Some(rec), Some(after))),
                  )
                }
                Error(port.PreconditionFailed) if attempts > 1 ->
                  edit_draft(forget(state, id), id, update, attempts - 1)
                Error(err) -> #(state, Error(storage_fault(err)))
              }
          }
      }
    }
  }
}

fn find_draft(
  state: State,
  id: String,
) -> Result(Option(StoredDraft), StoreError) {
  case store.valid_id(id) {
    False -> Ok(None)
    True ->
      case state.storage.mode, dict.get(state.drafts, id) {
        // Shared object storage can also receive updates from a replacement
        // process during a rolling restart.
        "local", Ok(draft) -> Ok(Some(draft))
        _, _ -> read_draft(state.storage, key(id), id)
      }
  }
}

fn load_drafts(storage: Storage) -> Result(Dict(String, StoredDraft), String) {
  use entries <- result.try(
    storage.list(directory)
    |> result.map_error(fn(err) {
      "Recommendation storage: " <> string.inspect(err)
    }),
  )
  list.try_fold(entries, dict.new(), fn(drafts, entry) {
    let id =
      entry.path
      |> string.drop_start(string.length(directory) + 1)
      |> string.drop_end(5)
    case
      !entry.is_dir
      && string.ends_with(entry.path, ".json")
      && store.valid_id(id)
    {
      False -> Ok(drafts)
      True ->
        case read_draft(storage, entry.path, id) {
          Ok(Some(draft)) -> Ok(dict.insert(drafts, id, draft))
          Ok(None) -> Ok(drafts)
          Error(_) -> Error("Could not load persisted recommendations")
        }
    }
  })
}

fn read_draft(
  storage: Storage,
  path: String,
  id: String,
) -> Result(Option(StoredDraft), StoreError) {
  case storage.read_object(path) {
    Error(port.NotFound) -> Ok(None)
    Error(err) -> Error(storage_fault(err))
    Ok(object) -> {
      let decoded =
        bit_array.to_string(object.bytes)
        |> result.try(fn(raw) {
          json.parse(raw, decoder()) |> result.replace_error(Nil)
        })
      case decoded {
        Ok(rec) if rec.id == id -> Ok(Some(StoredDraft(rec, object.etag)))
        _ -> {
          logging.log(logging.Warning, "Removing corrupt recommendation record")
          let _ = delete_object(storage, path)
          Ok(None)
        }
      }
    }
  }
}

fn remember(state: State, draft: StoredDraft) -> State {
  State(..state, drafts: dict.insert(state.drafts, draft.rec.id, draft))
}

fn forget(state: State, id: String) -> State {
  State(..state, drafts: dict.delete(state.drafts, id))
}

fn expire(state: State) -> State {
  let now = now_ms()
  dict.fold(state.drafts, state, fn(state, id, draft) {
    case is_expired(draft.rec, now) {
      True -> edit_draft(state, id, Some, 3).0
      False -> state
    }
  })
}

fn is_expired(rec: Recommendation, now: Int) -> Bool {
  rec.updated_at_ms + ttl_ms <= now
}

fn drop(
  state: State,
  rec: Recommendation,
) -> #(State, Result(Nil, StoreError)) {
  let path = archive_directory <> "/" <> rec.id <> ".json"
  let pending_chat = case rec.chat_archived {
    True -> None
    False -> rec.monoid_chat
  }
  let removed = {
    // Queue the archive durably before forgetting the draft. On startup a
    // Station may need to reconnect before task.leave can succeed.
    use _ <- result.try(case pending_chat {
      None -> Ok(Nil)
      Some(chat) -> {
        let payload = json.to_string(json.string(chat))
        state.storage.write_atomic(path, <<payload:utf8>>)
        |> result.map(fn(_) { Nil })
        |> result.map_error(storage_fault)
      }
    })
    delete_object(state.storage, key(rec.id))
  }
  case removed {
    Ok(_) -> {
      case pending_chat {
        Some(chat) ->
          archive_chat_async(state, Some(ArchiveJobCompleted(path)), chat)
        None -> Nil
      }
      #(forget(state, rec.id), Ok(Nil))
    }
    Error(err) -> #(state, Error(err))
  }
}

fn retry_archive_jobs(state: State) -> Nil {
  case state.storage.list(archive_directory) {
    Ok(entries) ->
      list.each(entries, fn(entry) {
        case entry.is_dir {
          False -> retry_archive_job(state, entry.path)
          True -> Nil
        }
      })
    Error(err) -> {
      let _ = storage_fault(err)
      Nil
    }
  }
}

fn archive_ready_chats(state: State) -> Nil {
  let now = now_ms()
  dict.values(state.drafts)
  |> list.each(fn(draft) {
    let rec = draft.rec
    case rec.status, rec.chat_archived, rec.monoid_chat {
      Ready, False, Some(chat) if rec.updated_at_ms + ttl_ms > now ->
        archive_chat_async(state, Some(ChatArchived(rec.id)), chat)
      _, _, _ -> Nil
    }
  })
}

fn retry_archive_job(state: State, path: String) -> Nil {
  case state.storage.read_object(path) {
    Ok(object) ->
      case
        bit_array.to_string(object.bytes)
        |> result.try(fn(raw) {
          json.parse(raw, decode.string) |> result.replace_error(Nil)
        })
      {
        Ok(chat) ->
          archive_chat_async(state, Some(ArchiveJobCompleted(path)), chat)
        Error(_) -> {
          logging.log(
            logging.Warning,
            "Removing corrupt recommendation archive job",
          )
          let _ = delete_object(state.storage, path)
          Nil
        }
      }
    Error(port.NotFound) -> Nil
    Error(err) -> {
      let _ = storage_fault(err)
      Nil
    }
  }
}

fn delete_object(storage: Storage, path: String) -> Result(Nil, StoreError) {
  case storage.delete(path) {
    Ok(_) | Error(port.NotFound) -> Ok(Nil)
    Error(err) -> Error(storage_fault(err))
  }
}

fn key(id: String) -> String {
  directory <> "/" <> id <> ".json"
}

fn storage_fault(err: StorageError) -> StoreError {
  logging.log(
    logging.Warning,
    "Recommendation storage operation failed: " <> string.inspect(err),
  )
  StorageUnavailable
}

fn encode(rec: Recommendation) -> BitArray {
  let payload =
    json.object([
      #("chat_archived", json.bool(rec.chat_archived)),
      ..json_fields(rec)
    ])
    |> json.to_string
  <<payload:utf8>>
}

fn decoder() -> Decoder(Recommendation) {
  use chat_archived <- decode.field("chat_archived", decode.bool)
  use id <- decode.field("id", decode.string)
  use workspace_id <- decode.field("workspace_id", decode.string)
  use repo <- decode.field("repo", decode.string)
  use base_branch <- decode.field("base_branch", decode.string)
  use goal <- decode.field("goal", decode.string)
  use status <- decode.field("status", {
    use raw <- decode.then(decode.string)
    case raw {
      "pending" -> decode.success(Pending)
      "ready" -> decode.success(Ready)
      "failed" -> decode.success(Failed)
      _ -> decode.failure(Pending, "recommendation status")
    }
  })
  use suggested_name <- decode.field("suggested_name", decode.string)
  use metrics <- decode.field(
    "metrics",
    decode.list(model.loop_metric_decoder()),
  )
  use cadence_seconds <- decode.field(
    "cadence_seconds",
    decode.optional(decode.int),
  )
  use merge_method <- decode.field(
    "merge_method",
    decode.optional({
      use raw <- decode.then(decode.string)
      case model.merge_method_from_string(raw) {
        Ok(method) -> decode.success(method)
        Error(_) -> decode.failure(model.Squash, "merge method")
      }
    }),
  )
  use rationale <- decode.field("rationale", decode.string)
  use error <- decode.field("error", decode.string)
  use monoid_chat <- decode.field("monoid_chat", decode.optional(decode.string))
  use monoid_chat_url <- decode.field(
    "monoid_chat_url",
    decode.optional(decode.string),
  )
  use created_at_ms <- decode.field("created_at_ms", decode.int)
  use updated_at_ms <- decode.field("updated_at_ms", decode.int)
  decode.success(Recommendation(
    id:,
    workspace_id:,
    repo:,
    base_branch:,
    goal:,
    status:,
    suggested_name:,
    metrics:,
    cadence_seconds:,
    merge_method:,
    rationale:,
    error:,
    monoid_chat:,
    monoid_chat_url:,
    chat_archived:,
    created_at_ms:,
    updated_at_ms:,
  ))
}

fn archive_chat_async(
  state: State,
  completion: Option(Message),
  chat: String,
) -> Nil {
  let State(self:, archive_chat:, ..) = state
  let _ =
    process.spawn_unlinked(fn() {
      case archive_chat(chat), completion {
        Ok(_), Some(message) -> process.send(self, message)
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
  json.object(json_fields(rec))
}

fn json_fields(rec: Recommendation) -> List(#(String, Json)) {
  [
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
  ]
}

@external(erlang, "open_loop_ffi", "now_ms")
fn now_ms() -> Int
