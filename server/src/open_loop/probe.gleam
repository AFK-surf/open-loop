//// HTTP metric probe collector (measures live endpoint latency over OTP httpc, redirects disabled).

import gleam/http
import gleam/http/request
import gleam/httpc
import gleam/int
import gleam/result
import gleam/string
import logging
import open_loop/model

pub type ProbeMeasurement {
  ProbeMeasurement(latency_ms: Int, status_code: Int)
}

pub fn measure_http(url: String) -> Result(ProbeMeasurement, String) {
  use safe_url <- result.try(model.validate_probe_url(url))
  use req0 <- result.try(
    request.to(safe_url) |> result.replace_error("invalid probe URL"),
  )
  let req =
    req0
    |> request.set_method(http.Get)
    |> request.set_header("user-agent", "open-loop-probe")
  let t0 = monotonic_ms()
  use resp <- result.try(
    httpc.configure()
    |> httpc.follow_redirects(False)
    |> httpc.timeout(10_000)
    |> httpc.dispatch(req)
    |> result.map_error(fn(e) {
      logging.log(logging.Warning, "http probe failed: " <> string.inspect(e))
      "probe request failed"
    }),
  )
  let elapsed = int.max(1, monotonic_ms() - t0)
  Ok(ProbeMeasurement(latency_ms: elapsed, status_code: resp.status))
}

@external(erlang, "open_loop_exec_ffi", "monotonic_ms")
fn monotonic_ms() -> Int
