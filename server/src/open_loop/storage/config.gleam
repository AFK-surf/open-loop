import envoy
import open_loop/storage/local_fs
import open_loop/storage/port.{type Storage}
import open_loop/storage/s3

pub fn from_env(data_dir: String) -> Result(Storage, String) {
  case envoy.get("OPEN_LOOP_STORAGE") {
    Error(_) | Ok("") -> Ok(local_fs.new(data_dir))
    Ok("local://" <> path) if path != "" -> Ok(local_fs.new(path))
    Ok("s3://" <> bucket) -> s3.from_env(bucket)
    _ ->
      Error(
        "OPEN_LOOP_STORAGE must be local://<path> or s3://<bucket>[/prefix]",
      )
  }
}
