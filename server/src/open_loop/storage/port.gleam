//// Storage keys are relative to the configured root on every backend.

import gleam/list
import gleam/string

/// Caller budget for one storage operation, including the S3 client's
/// initial attempt and three retries with separate connect and request timers.
pub const operation_timeout_ms = 105_000

pub type Entry {
  Entry(path: String, is_dir: Bool, size: Int, mtime_ms: Int)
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

pub type Storage {
  Storage(
    mode: String,
    list: fn(String) -> Result(List(Entry), StorageError),
    read_object: fn(String) -> Result(StoredObject, StorageError),
    write_atomic: fn(String, BitArray) -> Result(String, StorageError),
    put_if_match: fn(String, String, BitArray) -> Result(String, StorageError),
    put_if_none_match: fn(String, BitArray) -> Result(String, StorageError),
    delete: fn(String) -> Result(Nil, StorageError),
    mkdir_p: fn(String) -> Result(Nil, StorageError),
    test_connection: fn() -> Result(String, StorageError),
  )
}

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
