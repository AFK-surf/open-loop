//// SandboxProvider port and first-class L4ES + local isolated workspace drivers.
////
//// All external commands execute via execve (`open_loop_exec_ffi:exec_argv/4`) with
//// explicit argument lists — never `/bin/sh -c` with interpolated user input.

import gleam/bit_array
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{type Option, Some}
import gleam/result
import gleam/string

pub type SandboxSpec {
  SandboxSpec(
    sandbox_name: String,
    size: Option(String),
    repo: String,
    branch: String,
    coding_agent: String,
    solution_title: String,
    verification_plan: String,
  )
}

pub type SandboxHandle {
  SandboxHandle(driver: String, name: String, endpoint: String)
}

pub type ExecResult {
  ExecResult(exit_code: Int, output: String)
}

pub type SandboxProvider {
  SandboxProvider(
    driver: String,
    provision: fn(SandboxSpec) -> Result(SandboxHandle, String),
    exec: fn(SandboxHandle, List(String), Int) -> Result(ExecResult, String),
    teardown: fn(SandboxHandle) -> Result(Nil, String),
  )
}

pub type L4esConfig {
  L4esConfig(
    target_template: String,
    identity_file: Option(String),
    known_hosts_file: Option(String),
    ssh_executable: String,
    cold_boot_retries: Int,
    cold_boot_retry_delay_ms: Int,
  )
}

/// Deterministic, DNS/L4ES-safe sandbox identifier (`ol-<short>-c<cycle>-<nonce>`).
pub fn make_sandbox_name(loop_id: String, cycle: Int, nonce: String) -> String {
  let clean_loop = sanitize_name_part(loop_id, 10)
  let clean_nonce = sanitize_name_part(nonce, 6)
  "ol-" <> clean_loop <> "-c" <> int.to_string(cycle) <> "-" <> clean_nonce
}

fn sanitize_name_part(s: String, max_len: Int) -> String {
  s
  |> string.lowercase
  |> string.to_utf_codepoints
  |> list.filter(fn(cp) {
    let n = string.utf_codepoint_to_int(cp)
    { n >= 48 && n <= 57 } || { n >= 97 && n <= 122 }
  })
  |> string.from_utf_codepoints
  |> string.slice(0, max_len)
}

/// Guarantee teardown runs whether `work` succeeds or fails.
pub fn with_sandbox(
  provider: SandboxProvider,
  spec: SandboxSpec,
  work: fn(SandboxHandle) -> Result(a, String),
) -> Result(a, String) {
  use handle <- result.try(provider.provision(spec))
  let outcome = work(handle)
  let _ = provider.teardown(handle)
  outcome
}

/// Build the L4ES SSH front-door destination (`_` replaces `{name}`).
pub fn l4es_front_door(target_template: String) -> String {
  string.replace(target_template, "{name}", "_")
}

/// Build the L4ES per-sandbox SSH destination (`sandbox_name` replaces `{name}`).
pub fn l4es_sandbox_dest(
  target_template: String,
  sandbox_name: String,
) -> String {
  string.replace(target_template, "{name}", sandbox_name)
}

/// Pure argv builder for L4ES SSH calls (zero shell interpolation).
pub fn l4es_ssh_args(
  cfg: L4esConfig,
  destination: String,
  remote_argv: List(String),
) -> List(String) {
  let base = [
    "-T",
    "-o",
    "BatchMode=yes",
    "-o",
    "ServerAliveInterval=15",
    "-o",
    "ServerAliveCountMax=4",
    "-o",
    "StrictHostKeyChecking=accept-new",
    "-o",
    "IdentitiesOnly=yes",
  ]
  let with_key = case cfg.identity_file {
    Some(key) if key != "" -> list.append(base, ["-i", key])
    _ -> base
  }
  let with_kh = case cfg.known_hosts_file {
    Some(kh) if kh != "" ->
      list.append(with_key, ["-o", "UserKnownHostsFile=" <> kh])
    _ -> with_key
  }
  list.append(with_kh, [destination, ..remote_argv])
}

/// Real L4ES microVM provider using the `{name}.<workspace>@<host>` SSH front door.
pub fn l4es_provider(cfg: L4esConfig) -> SandboxProvider {
  let front_door = l4es_front_door(cfg.target_template)
  SandboxProvider(
    driver: "l4es",
    provision: fn(spec) {
      let create_cmd = case spec.size {
        Some(sz) if sz != "" -> ["create", spec.sandbox_name, "--size", sz]
        _ -> ["create", spec.sandbox_name]
      }
      let args = l4es_ssh_args(cfg, front_door, create_cmd)
      case run_exec(cfg.ssh_executable, args, 60_000) {
        Ok(ExecResult(0, _)) ->
          Ok(SandboxHandle(
            driver: "l4es",
            name: spec.sandbox_name,
            endpoint: l4es_sandbox_dest(cfg.target_template, spec.sandbox_name),
          ))
        Ok(ExecResult(code, out)) ->
          Error(
            "l4es create failed (exit "
            <> int.to_string(code)
            <> "): "
            <> truncate(out, 240),
          )
        Error(reason) -> Error("l4es create error: " <> reason)
      }
    },
    exec: fn(handle, remote_argv, timeout_ms) {
      let args = l4es_ssh_args(cfg, handle.endpoint, remote_argv)
      exec_with_cold_boot_retry(
        cfg.ssh_executable,
        args,
        timeout_ms,
        int.max(cfg.cold_boot_retries, 0),
        int.max(cfg.cold_boot_retry_delay_ms, 0),
      )
    },
    teardown: fn(handle) {
      let args = l4es_ssh_args(cfg, front_door, ["rm", handle.name, "--force"])
      case run_exec(cfg.ssh_executable, args, 30_000) {
        Ok(ExecResult(0, _)) -> Ok(Nil)
        Ok(ExecResult(code, out)) ->
          Error(
            "l4es rm failed (exit "
            <> int.to_string(code)
            <> "): "
            <> truncate(out, 160),
          )
        Error(reason) -> Error("l4es rm error: " <> reason)
      }
    },
  )
}

fn exec_with_cold_boot_retry(
  exe: String,
  args: List(String),
  timeout_ms: Int,
  retries_left: Int,
  delay_ms: Int,
) -> Result(ExecResult, String) {
  case run_exec(exe, args, timeout_ms) {
    // L4ES cold-booted microVMs can briefly return SSH exit 255 before sshd accepts.
    Ok(ExecResult(255, _)) if retries_left > 0 -> {
      case delay_ms > 0 {
        True -> process.sleep(delay_ms)
        False -> Nil
      }
      exec_with_cold_boot_retry(
        exe,
        args,
        timeout_ms,
        retries_left - 1,
        delay_ms,
      )
    }
    other -> other
  }
}

/// Isolated local workspace provider for environments without L4ES and deterministic tests.
pub fn local_provider(work_root: String) -> SandboxProvider {
  SandboxProvider(
    driver: "local",
    provision: fn(spec) {
      let dir = work_root <> "/" <> spec.sandbox_name
      use _ <- result.try(ensure_dir(dir))
      Ok(SandboxHandle(driver: "local", name: spec.sandbox_name, endpoint: dir))
    },
    exec: fn(handle, argv, timeout_ms) {
      case argv {
        [] -> Ok(ExecResult(0, "noop in " <> handle.endpoint))
        [exe, ..rest] -> run_exec(exe, rest, timeout_ms)
      }
    },
    teardown: fn(handle) { remove_dir_recursive(handle.endpoint) },
  )
}

fn run_exec(
  exe: String,
  args: List(String),
  timeout_ms: Int,
) -> Result(ExecResult, String) {
  case exec_argv(exe, args, [], timeout_ms) {
    Ok(#(code, bits)) ->
      Ok(ExecResult(
        exit_code: code,
        output: bit_array.to_string(bits) |> result.unwrap("<binary output>"),
      ))
    Error(reason) -> Error(reason)
  }
}

fn truncate(s: String, max_len: Int) -> String {
  case string.length(s) > max_len {
    True -> string.slice(s, 0, max_len) <> "..."
    False -> s
  }
}

@external(erlang, "open_loop_exec_ffi", "exec_argv")
fn exec_argv(
  executable: String,
  args: List(String),
  env: List(#(String, String)),
  timeout_ms: Int,
) -> Result(#(Int, BitArray), String)

@external(erlang, "open_loop_ffi", "ensure_dir")
fn ensure_dir(dir: String) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "remove_dir_recursive")
fn remove_dir_recursive(dir: String) -> Result(Nil, String)
