import gleam/list
import gleam/result
import gleam/string
import open_loop/storage/port.{
  type Entry, type Storage, type StorageError, type StoredObject, Storage,
}

pub fn new(root: String) -> Storage {
  let root = case root {
    "local://" <> root -> root
    _ -> root
  }
  Storage(
    mode: "local",
    list: fn(path) {
      use _ <- result.try(port.validate(path))
      use entries <- result.map(list_dir(root, path))
      entries
      |> list.filter(fn(entry) {
        !port.temporary(string.remove_prefix(entry.path, path <> "/"))
      })
      |> list.sort(fn(a, b) { string.compare(a.path, b.path) })
    },
    read_object: fn(path) {
      use _ <- result.try(port.validate(path))
      read(root, path)
    },
    write_atomic: fn(path, bytes) {
      use _ <- result.try(port.validate(path))
      write(root, path, "overwrite", "", bytes)
    },
    put_if_match: fn(path, etag, bytes) {
      use _ <- result.try(port.validate(path))
      write(root, path, "match", etag, bytes)
    },
    put_if_none_match: fn(path, bytes) {
      use _ <- result.try(port.validate(path))
      write(root, path, "create", "", bytes)
    },
    delete: fn(path) {
      use _ <- result.try(port.validate(path))
      remove(root, path)
    },
    mkdir_p: fn(path) {
      use _ <- result.try(port.validate(path))
      mkdir(root, path)
    },
    test_connection: fn() { probe(root) },
  )
}

@external(erlang, "open_loop_local_fs", "list")
fn list_dir(root: String, path: String) -> Result(List(Entry), StorageError)

@external(erlang, "open_loop_local_fs", "read")
fn read(root: String, path: String) -> Result(StoredObject, StorageError)

@external(erlang, "open_loop_local_fs", "write")
fn write(
  root: String,
  path: String,
  condition: String,
  etag: String,
  bytes: BitArray,
) -> Result(String, StorageError)

@external(erlang, "open_loop_local_fs", "delete")
fn remove(root: String, path: String) -> Result(Nil, StorageError)

@external(erlang, "open_loop_local_fs", "mkdir")
fn mkdir(root: String, path: String) -> Result(Nil, StorageError)

@external(erlang, "open_loop_local_fs", "probe")
fn probe(root: String) -> Result(String, StorageError)
