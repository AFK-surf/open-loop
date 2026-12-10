//// The Loop object is the CAS root for its lease and child versions.
//// A child version is immutable and only becomes visible when its pointer
//// commits under the same ETag as the worker's durable ownership.

import gleam/bit_array
import gleam/dict.{type Dict}
import gleam/dynamic/decode
import gleam/erlang/process
import gleam/int
import gleam/json.{type Json}
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import open_loop/model.{type Loop}
import open_loop/storage/port.{type Storage, type StorageError}

pub type Root {
  Root(
    loop: Loop,
    owner: Option(String),
    children: Dict(String, String),
    effects: Dict(String, Int),
    legacy_children_imported: Bool,
    version_fence: Option(String),
  )
}

pub fn new(loop: Loop) -> Root {
  Root(loop, None, dict.new(), dict.new(), True, None)
}

pub fn read(
  storage: Storage,
  path: String,
) -> Result(#(Root, String), StorageError) {
  use object <- result.try(storage.read_object(path))
  use raw <- result.try(
    bit_array.to_string(object.bytes)
    |> result.replace_error(port.IoError("invalid Loop record encoding")),
  )
  use root <- result.map(
    json.parse(raw, decoder())
    |> result.replace_error(port.IoError("invalid Loop record")),
  )
  #(root, object.etag)
}

pub fn decoder() -> decode.Decoder(Root) {
  decoder_for(model.loop_decoder())
}

pub fn decoder_for(loop_decoder: decode.Decoder(Loop)) -> decode.Decoder(Root) {
  use owner <- decode.optional_field(
    "_lease_owner",
    None,
    decode.optional(decode.string),
  )
  use children <- decode.optional_field(
    "_child_versions",
    dict.new(),
    decode.dict(decode.string, decode.string),
  )
  use effects <- decode.optional_field(
    "_effect_reservations",
    dict.new(),
    decode.dict(decode.string, decode.int),
  )
  use legacy_children_imported <- decode.optional_field(
    "_legacy_children_imported",
    False,
    decode.bool,
  )
  use version_fence <- decode.optional_field(
    "_version_fence",
    None,
    decode.optional(decode.string),
  )
  use loop <- decode.then(loop_decoder)
  decode.success(Root(
    loop:,
    owner:,
    children:,
    effects:,
    legacy_children_imported:,
    version_fence:,
  ))
}

pub fn write(
  storage: Storage,
  path: String,
  etag: String,
  root: Root,
) -> Result(Nil, StorageError) {
  storage.put_if_match(path, etag, encode(root)) |> result.replace(Nil)
}

pub fn write_before(
  storage: Storage,
  path: String,
  etag: String,
  root: Root,
  deadline_ms: Int,
) -> Result(Nil, StorageError) {
  let bytes = encode(root)
  use _ <- result.try(within_deadline(deadline_ms))
  storage.put_if_match(path, etag, bytes) |> result.replace(Nil)
}

pub fn encode(root: Root) -> BitArray {
  let payload =
    json.object([
      #("_lease_owner", json.nullable(root.owner, json.string)),
      #("_legacy_children_imported", json.bool(root.legacy_children_imported)),
      #("_version_fence", json.nullable(root.version_fence, json.string)),
      #(
        "_child_versions",
        json.dict(root.children, fn(key) { key }, json.string),
      ),
      #(
        "_effect_reservations",
        json.dict(root.effects, fn(key) { key }, json.int),
      ),
      ..model.loop_fields(root.loop)
    ])
    |> json.to_string
  <<payload:utf8>>
}

pub fn update_loop(root: Root, next: Loop) -> Root {
  let effects = case
    root.loop.monoid_chat != next.monoid_chat,
    next.monoid_chat
  {
    True, Some(_) ->
      dict.filter(root.effects, fn(key, _) { !string.starts_with(key, "bind:") })
    _, _ -> root.effects
  }
  Root(..root, loop: next, effects:)
}

pub fn check(root: Root, owner: String) -> Result(Nil, StorageError) {
  case root.owner == Some(owner) {
    True -> Ok(Nil)
    False -> Error(port.PreconditionFailed)
  }
}

pub fn write_child(
  storage: Storage,
  loop_path: String,
  owner: Option(String),
  key: String,
  value: Json,
  deadline_ms: Int,
) -> Result(Nil, StorageError) {
  let payload = json.to_string(value)
  use #(root, etag) <- result.try(read(storage, loop_path))
  use _ <- result.try(check_owner(root, owner))
  use version <- result.try(stage_version(
    storage,
    root.loop.id,
    <<payload:utf8>>,
    deadline_ms,
  ))
  publish_child(
    storage,
    loop_path,
    owner,
    key,
    version,
    root,
    etag,
    deadline_ms,
    1,
  )
}

fn publish_child(
  storage: Storage,
  path: String,
  owner: Option(String),
  key: String,
  version: String,
  root: Root,
  etag: String,
  deadline_ms: Int,
  backoff_ms: Int,
) -> Result(Nil, StorageError) {
  let updated = Root(..root, children: dict.insert(root.children, key, version))
  case write_before(storage, path, etag, updated, deadline_ms) {
    Error(port.PreconditionFailed) -> {
      let remaining = deadline_ms - monotonic_ms()
      use _ <- result.try(case remaining > 0 {
        True -> Ok(process.sleep(jitter(int.min(backoff_ms, remaining))))
        False -> Error(port.PreconditionFailed)
      })
      use _ <- result.try(within_deadline(deadline_ms))
      use #(current, etag) <- result.try(read(storage, path))
      use _ <- result.try(check_owner(current, owner))
      // Changes elsewhere in the root can be preserved. A concurrent
      // version of this child must not be overwritten by a stale retry.
      case
        current.version_fence == root.version_fence
        && dict.get(current.children, key) == dict.get(root.children, key)
      {
        True ->
          publish_child(
            storage,
            path,
            owner,
            key,
            version,
            current,
            etag,
            deadline_ms,
            int.min(100, backoff_ms * 2),
          )
        False -> Error(port.PreconditionFailed)
      }
    }
    outcome -> outcome
  }
}

fn within_deadline(deadline_ms: Int) -> Result(Nil, StorageError) {
  case monotonic_ms() < deadline_ms {
    True -> Ok(Nil)
    False -> Error(port.PreconditionFailed)
  }
}

pub fn publication_deadline() -> Int {
  monotonic_ms() + port.operation_timeout_ms
}

/// Publication may start one final CAS before its deadline. Reserve another
/// full storage operation for that CAS and two more for timestamp margin.
pub fn reclamation_grace_ms() -> Int {
  4 * port.operation_timeout_ms
}

/// Break the ETag of any publisher that could still introduce an old version.
pub fn fence_reclamation(
  storage: Storage,
  path: String,
  root: Root,
  etag: String,
) -> Result(String, StorageError) {
  storage.put_if_match(
    path,
    etag,
    encode(Root(..root, version_fence: Some(random_hex(16)))),
  )
}

fn check_owner(root: Root, owner: Option(String)) -> Result(Nil, StorageError) {
  case owner {
    Some(token) -> check(root, token)
    None -> Ok(Nil)
  }
}

/// Stage immutable bytes. Readers only see the new version after the root CAS.
pub fn stage_child(
  storage: Storage,
  root: Root,
  key: String,
  payload: String,
  deadline_ms: Int,
) -> Result(Root, StorageError) {
  use version <- result.map(stage_version(
    storage,
    root.loop.id,
    <<payload:utf8>>,
    deadline_ms,
  ))
  Root(..root, children: dict.insert(root.children, key, version))
}

pub fn stage_version(
  storage: Storage,
  loop_id: String,
  payload: BitArray,
  deadline_ms: Int,
) -> Result(String, StorageError) {
  use _ <- result.try(within_deadline(deadline_ms))
  let version = version_directory(loop_id) <> "/" <> random_hex(16) <> ".json"
  use _ <- result.map(storage.put_if_none_match(version, payload))
  version
}

pub fn version_directory(loop_id: String) -> String {
  "loop_versions/" <> loop_id
}

/// Reserve the attempt before calling a provider. An ambiguous delivery can
/// retry after the SLA without replaying the same attempt on immediate takeover.
pub fn reserve_effect(
  storage: Storage,
  loop_path: String,
  owner: String,
  previous: Loop,
  key: String,
  now: Int,
  duration_ms: Int,
) -> Result(Bool, StorageError) {
  use #(root, etag) <- result.try(read(storage, loop_path))
  use _ <- result.try(check(root, owner))
  case root.loop == previous {
    False -> Error(port.PreconditionFailed)
    True ->
      case dict.get(root.effects, key) {
        Ok(until) if now < until -> Ok(False)
        _ -> {
          let effects =
            dict.filter(root.effects, fn(_, until) { now < until })
            |> dict.insert(key, now + duration_ms)
          use _ <- result.map(write(
            storage,
            loop_path,
            etag,
            Root(..root, effects:),
          ))
          True
        }
      }
  }
}

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String

@external(erlang, "open_loop_ffi", "monotonic_ms")
pub fn monotonic_ms() -> Int

@external(erlang, "rand", "uniform")
fn jitter(up_to: Int) -> Int
