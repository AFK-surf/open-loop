//// Bounded calls which preserve the distinction between a reply, an exit and
//// a timed-out request. The relay owns the reply subject so a late reply
//// cannot accumulate in an HTTP connection's mailbox.

import gleam/erlang/atom
import gleam/erlang/process.{type Subject}
import gleam/result

pub type CallError {
  Unavailable
  Exited(process.ExitReason)
  TimedOut
}

/// Install the monitor before the child can run and send its reply.
@external(erlang, "erlang", "spawn_monitor")
pub fn spawn_monitored(run: fn() -> a) -> #(process.Pid, process.Monitor)

pub fn call(
  target: Subject(message),
  timeout: Int,
  request: fn(Subject(reply)) -> message,
) -> Result(reply, CallError) {
  let delivered = process.new_subject()
  let _ =
    process.spawn_unlinked(fn() {
      let outcome = monitored_call(target, timeout, request)
      process.send(delivered, outcome)
    })
  // The relay has the same bounded wait, plus time to return its result.
  case process.receive(delivered, timeout + 1000) {
    Ok(outcome) -> outcome
    Error(_) -> Error(TimedOut)
  }
}

fn monitored_call(
  target: Subject(message),
  timeout: Int,
  request: fn(Subject(reply)) -> message,
) -> Result(reply, CallError) {
  use pid <- result.try(
    process.subject_owner(target) |> result.replace_error(Unavailable),
  )
  let monitor = process.monitor(pid)
  let reply = process.new_subject()
  send_to(pid, target, request(reply))
  process.new_selector()
  |> process.select_map(reply, Ok)
  |> process.select_specific_monitor(monitor, fn(down) {
    case down {
      process.ProcessDown(reason: process.Abnormal(reason), ..) ->
        case reason == atom.to_dynamic(atom.create("noproc")) {
          True -> Error(Unavailable)
          False -> Error(Exited(process.Abnormal(reason)))
        }
      process.ProcessDown(reason:, ..) | process.PortDown(reason:, ..) ->
        Error(Exited(reason))
    }
  })
  |> process.selector_receive(timeout)
  |> result.unwrap(Error(TimedOut))
}

// Route to exactly the PID monitored above, even if a registered subject's
// name is rebound on a supervisor restart.
@external(erlang, "open_loop_ffi", "send_to_subject_owner")
fn send_to(pid: process.Pid, subject: Subject(message), message: message) -> Nil
