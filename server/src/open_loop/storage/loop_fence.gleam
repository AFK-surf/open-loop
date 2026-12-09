//// The Loop object is the CAS root for its lease and child versions.
//// A child version is immutable and only becomes visible when its pointer
//// commits under the same ETag as the worker's durable ownership.

import gleam/bit_array
import gleam/dict.{type Dict}
import gleam/dynamic/decode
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
  )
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

fn decoder() -> decode.Decoder(Root) {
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
  use loop <- decode.then(model.loop_decoder())
  decode.success(Root(loop:, owner:, children:, effects:))
}

pub fn write(
  storage: Storage,
  path: String,
  etag: String,
  root: Root,
) -> Result(Nil, StorageError) {
  let payload =
    json.object([
      #("_lease_owner", json.nullable(root.owner, json.string)),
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
  storage.put_if_match(path, etag, <<payload:utf8>>) |> result.replace(Nil)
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
) -> Result(Nil, StorageError) {
  let payload = json.to_string(value)
  case read(storage, loop_path), owner {
    Error(port.NotFound), None | Ok(#(Root(owner: None, ..), _)), None ->
      storage.write_atomic(key, <<payload:utf8>>) |> result.replace(Nil)
    Error(error), _ -> Error(error)
    Ok(#(root, etag)), owner -> {
      use _ <- result.try(case owner {
        Some(token) -> check(root, token)
        None -> Ok(Nil)
      })
      use updated <- result.try(stage_child(storage, root, key, payload))
      write(storage, loop_path, etag, updated)
    }
  }
}

/// Stage immutable bytes. Readers only see the new version after the root CAS.
pub fn stage_child(
  storage: Storage,
  root: Root,
  key: String,
  payload: String,
) -> Result(Root, StorageError) {
  let version =
    "loop_versions/" <> root.loop.id <> "/" <> random_hex(16) <> ".json"
  use _ <- result.map(storage.put_if_none_match(version, <<payload:utf8>>))
  Root(..root, children: dict.insert(root.children, key, version))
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
