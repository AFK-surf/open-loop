import envoy
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import redis_resp

pub type Connection =
  redis_resp.Config

pub type Config {
  Local
  Redis(connection: Connection, prefix: String)
}

pub fn from_env() -> Result(Config, String) {
  let url = envoy.get("OPEN_LOOP_REDIS_URL") |> option.from_result
  let prefix = envoy.get("OPEN_LOOP_REDIS_PREFIX") |> result.unwrap("open_loop")
  parse(url, prefix)
}

pub fn parse(url: Option(String), prefix: String) -> Result(Config, String) {
  case url {
    None | Some("") -> Ok(Local)
    Some(url) -> {
      use connection <- result.try(
        redis_resp.parse_url(string.trim(url))
        |> result.replace_error("invalid OPEN_LOOP_REDIS_URL"),
      )
      case valid_prefix(prefix) {
        True -> Ok(Redis(connection:, prefix:))
        False ->
          Error(
            "OPEN_LOOP_REDIS_PREFIX must contain 1–64 letters, digits, dots, underscores or hyphens",
          )
      }
    }
  }
}

@external(erlang, "open_loop_redis_ffi", "valid_prefix")
fn valid_prefix(prefix: String) -> Bool
