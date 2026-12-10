import gleam/option.{Some}
import open_loop/storage/port.{type Storage}
import open_loop/storage/s3.{Config}
import open_loop/storage/s3_sigv4.{Credentials}

pub type Server

pub const access_key = "fixture-access-key"

pub const secret_key = "fixture-secret-key"

pub const session_token = "fixture-session-token"

pub fn storage(endpoint: String, prefix: String) -> Storage {
  let assert Ok(storage) =
    s3.new(Config(
      endpoint:,
      region: "auto",
      bucket: "test-bucket",
      prefix:,
      path_style: True,
      credentials: Credentials(access_key, secret_key, Some(session_token)),
    ))
  storage
}

@external(erlang, "open_loop_s3_loopback", "start")
pub fn start(page_size: Int) -> #(Server, String)

@external(erlang, "open_loop_s3_loopback", "stop")
pub fn stop(server: Server) -> Nil

@external(erlang, "open_loop_s3_loopback", "fail_next")
pub fn fail_next(server: Server, count: Int, status: Int) -> Nil

@external(erlang, "open_loop_s3_loopback", "fail_next_loop_get")
pub fn fail_next_loop_get(server: Server, count: Int, status: Int) -> Nil

@external(erlang, "open_loop_s3_loopback", "requests")
pub fn requests(server: Server) -> Int

/// LISTs, Loop GETs, Loop PUTs and the subset of PUTs that only changed the lease owner.
@external(erlang, "open_loop_s3_loopback", "loop_requests")
pub fn loop_requests(server: Server) -> #(Int, Int, Int, Int)

@external(erlang, "open_loop_s3_loopback", "not_modified")
pub fn not_modified(server: Server) -> Int
