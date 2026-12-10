//// Storage keys are relative to the configured root on every backend.

import gleam/list
import gleam/option.{type Option, None}
import gleam/otp/actor
import gleam/otp/supervision
import gleam/result
import gleam/string

/// Caller budget for one storage operation, including the S3 client's
/// initial attempt and three retries with separate connect and request timers.
pub const operation_timeout_ms = 105_000

pub const read_concurrency = 32

pub type Entry {
  Entry(
    path: String,
    is_dir: Bool,
    size: Int,
    mtime_ms: Int,
    etag: Option(String),
  )
}

pub type StoredObject {
  StoredObject(bytes: BitArray, etag: String)
}

pub type StorageError {
  NotFound
  PreconditionFailed
  InvalidPath(String)
  PermissionDenied
  ConnectionFailed(String)
  IoError(String)
}

pub type WriteCondition {
  Overwrite
  Match(String)
  Absent
}

pub type Storage {
  Storage(
    mode: String,
    list: fn(String) -> Result(List(Entry), StorageError),
    read_object: fn(String) -> Result(StoredObject, StorageError),
    read_listed: fn(Entry) -> Result(StoredObject, StorageError),
    write_atomic: fn(String, BitArray) -> Result(String, StorageError),
    put_if_match: fn(String, String, BitArray) -> Result(String, StorageError),
    put_if_none_match: fn(String, BitArray) -> Result(String, StorageError),
    delete: fn(String) -> Result(Nil, StorageError),
    mkdir_p: fn(String) -> Result(Nil, StorageError),
    test_connection: fn() -> Result(String, StorageError),
  )
}

/// A backend's conditional reader returns None only when it verified the ETag.
pub fn new(
  mode mode: String,
  list list: fn(String) -> Result(List(Entry), StorageError),
  read read: fn(String, Option(String)) ->
    Result(Option(StoredObject), StorageError),
  write write: fn(String, WriteCondition, BitArray) ->
    Result(String, StorageError),
  delete delete: fn(String) -> Result(Nil, StorageError),
  mkdir_p mkdir_p: fn(String) -> Result(Nil, StorageError),
  test_connection test_connection: fn() -> Result(String, StorageError),
) -> Storage {
  let cache = new_cache()
  let put = fn(path, condition, bytes) {
    use _ <- result.try(validate(path))
    write_cached(cache, path, bytes, fn() { write(path, condition, bytes) })
  }
  Storage(
    mode:,
    list:,
    read_object: fn(path) {
      use _ <- result.try(validate(path))
      read_cached(cache, path, None, read)
    },
    read_listed: fn(entry) {
      use _ <- result.try(validate(entry.path))
      read_cached(cache, entry.path, entry.etag, read)
    },
    write_atomic: fn(path, bytes) { put(path, Overwrite, bytes) },
    put_if_match: fn(path, etag, bytes) { put(path, Match(etag), bytes) },
    put_if_none_match: fn(path, bytes) { put(path, Absent, bytes) },
    delete: fn(path) {
      use _ <- result.try(validate(path))
      delete_cached(cache, path, fn() { delete(path) })
    },
    mkdir_p:,
    test_connection:,
  )
}

type Cache

pub fn cache_supervised() -> supervision.ChildSpecification(Nil) {
  supervision.worker(start_cache)
}

@external(erlang, "open_loop_storage_cache", "start")
pub fn start_cache() -> Result(actor.Started(Nil), actor.StartError)

@external(erlang, "open_loop_storage_cache", "new")
fn new_cache() -> Cache

@external(erlang, "open_loop_storage_cache", "read")
fn read_cached(
  cache: Cache,
  path: String,
  listed_etag: Option(String),
  read: fn(String, Option(String)) -> Result(Option(StoredObject), StorageError),
) -> Result(StoredObject, StorageError)

@external(erlang, "open_loop_storage_cache", "write")
fn write_cached(
  cache: Cache,
  path: String,
  bytes: BitArray,
  write: fn() -> Result(String, StorageError),
) -> Result(String, StorageError)

@external(erlang, "open_loop_storage_cache", "delete")
fn delete_cached(
  cache: Cache,
  path: String,
  delete: fn() -> Result(Nil, StorageError),
) -> Result(Nil, StorageError)

pub fn map_reads(items: List(a), read: fn(a) -> b) -> List(b) {
  parallel_map(items, read, read_concurrency)
}

@external(erlang, "open_loop_storage_cache", "parallel_map")
fn parallel_map(items: List(a), read: fn(a) -> b, workers: Int) -> List(b)

pub fn validate(path: String) -> Result(Nil, StorageError) {
  case
    string.contains(path, "\\")
    || string.contains(path, "\u{0000}")
    || list.any(string.split(path, "/"), fn(segment) {
      segment == "" || segment == "." || segment == ".."
    })
  {
    True -> Error(InvalidPath(path))
    False -> Ok(Nil)
  }
}

pub fn temporary(name: String) -> Bool {
  string.ends_with(name, ".tmp") || string.contains(name, ".tmp.")
}
