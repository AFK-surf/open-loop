//// SandboxProvider port and first-class L4ES + local isolated workspace drivers.
////
//// Local execution uses direct execve (`open_loop_exec_ffi:exec_argv/5`) with explicit
//// cwd and scrubbed server secrets. Remote L4ES sandbox execution POSIX-quotes every
//// argument before passing it over SSH to prevent remote shell injection.

import gleam/bit_array
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string
import logging

pub type SandboxSpec {
  SandboxSpec(
    sandbox_name: String,
    size: Option(String),
    repo: String,
    base_branch: String,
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
    exec: fn(SandboxHandle, List(String), List(#(String, String)), Int) ->
      Result(ExecResult, String),
    teardown: fn(SandboxHandle) -> Result(Nil, String),
    handle_for_name: fn(String) -> SandboxHandle,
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

/// POSIX single-quote escaping for remote SSH shell arguments.
pub fn shell_quote(arg: String) -> String {
  "'" <> string.replace(arg, "'", "'\\''") <> "'"
}

/// Guarantee teardown runs whether `work` succeeds, fails, or is cancelled.
/// Teardown failures are always logged and surfaced when `work` otherwise failed or returned Ok.
pub fn with_sandbox(
  provider: SandboxProvider,
  spec: SandboxSpec,
  work: fn(SandboxHandle) -> Result(a, String),
) -> Result(a, String) {
  use handle <- result.try(provider.provision(spec))
  let outcome = work(handle)
  case provider.teardown(handle) {
    Ok(_) -> outcome
    Error(td_err) -> {
      logging.log(
        logging.Error,
        "sandbox teardown failed for "
          <> handle.name
          <> " ("
          <> handle.driver
          <> "): "
          <> td_err,
      )
      case outcome {
        Ok(val) -> Ok(val)
        Error(work_err) -> Error(work_err <> "; teardown failed: " <> td_err)
      }
    }
  }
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

/// Pure argv builder for L4ES SSH calls.
/// Enforces `StrictHostKeyChecking=yes` when a `known_hosts_file` is provided.
pub fn l4es_ssh_args(
  cfg: L4esConfig,
  destination: String,
  remote_argv: List(String),
) -> List(String) {
  let host_key_policy = case cfg.known_hosts_file {
    Some(kh) if kh != "" -> "yes"
    _ -> "accept-new"
  }
  let base = [
    "-T",
    "-o",
    "BatchMode=yes",
    "-o",
    "ServerAliveInterval=15",
    "-o",
    "ServerAliveCountMax=4",
    "-o",
    "StrictHostKeyChecking=" <> host_key_policy,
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

/// Build remote shell command with safely POSIX-quoted env assignments and argv.
fn build_remote_command(
  argv: List(String),
  env: List(#(String, String)),
) -> List(String) {
  let env_tokens =
    list.map(env, fn(pair) {
      let #(k, v) = pair
      k <> "=" <> shell_quote(v)
    })
  let arg_tokens = list.map(argv, shell_quote)
  case env_tokens {
    [] -> arg_tokens
    _ -> list.flatten([["env"], env_tokens, arg_tokens])
  }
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
      case run_exec(cfg.ssh_executable, args, "", [], 60_000) {
        Ok(ExecResult(0, _)) -> {
          let handle =
            SandboxHandle(
              driver: "l4es",
              name: spec.sandbox_name,
              endpoint: l4es_sandbox_dest(
                cfg.target_template,
                spec.sandbox_name,
              ),
            )
          // Wait for cold-booted microVM sshd using an idempotent `true` probe so
          // real (non-idempotent) build commands are never retried on exit 255.
          let ready_args = l4es_ssh_args(cfg, handle.endpoint, ["true"])
          case
            exec_with_cold_boot_retry(
              cfg.ssh_executable,
              ready_args,
              15_000,
              int.max(cfg.cold_boot_retries, 0),
              int.max(cfg.cold_boot_retry_delay_ms, 0),
            )
          {
            Ok(ExecResult(0, _)) -> Ok(handle)
            Ok(ExecResult(code, out)) -> {
              let _ =
                run_exec_uncancellable(
                  cfg.ssh_executable,
                  l4es_ssh_args(cfg, front_door, ["rm", handle.name, "--force"]),
                  "",
                  [],
                  30_000,
                )
              Error(
                "l4es readiness probe failed (exit "
                <> int.to_string(code)
                <> "): "
                <> truncate(out, 240),
              )
            }
            Error(reason) -> {
              let _ =
                run_exec_uncancellable(
                  cfg.ssh_executable,
                  l4es_ssh_args(cfg, front_door, ["rm", handle.name, "--force"]),
                  "",
                  [],
                  30_000,
                )
              Error("l4es readiness probe error: " <> reason)
            }
          }
        }
        Ok(ExecResult(code, out)) ->
          Error(
            "l4es create failed (exit "
            <> int.to_string(code)
            <> "): "
            <> truncate(out, 240),
          )
        Error(reason) -> {
          // If cancelled mid-create, run best-effort uncancellable rm --force in case the VM was created.
          case reason == "cancelled" {
            True -> {
              let _ =
                run_exec_uncancellable(
                  cfg.ssh_executable,
                  l4es_ssh_args(cfg, front_door, [
                    "rm",
                    spec.sandbox_name,
                    "--force",
                  ]),
                  "",
                  [],
                  30_000,
                )
              Nil
            }
            False -> Nil
          }
          Error("l4es create error: " <> reason)
        }
      }
    },
    exec: fn(handle, remote_argv, env, timeout_ms) {
      let safe_remote = build_remote_command(remote_argv, env)
      let args = l4es_ssh_args(cfg, handle.endpoint, safe_remote)
      run_exec(cfg.ssh_executable, args, "", [], timeout_ms)
    },
    teardown: fn(handle) {
      let args = l4es_ssh_args(cfg, front_door, ["rm", handle.name, "--force"])
      case run_exec_uncancellable(cfg.ssh_executable, args, "", [], 30_000) {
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
    handle_for_name: fn(name) {
      SandboxHandle(
        driver: "l4es",
        name:,
        endpoint: l4es_sandbox_dest(cfg.target_template, name),
      )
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
  case run_exec(exe, args, "", [], timeout_ms) {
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

/// Isolated local workspace provider (runs inside handle.endpoint with server secrets scrubbed).
pub fn local_provider(work_root: String) -> SandboxProvider {
  SandboxProvider(
    driver: "local",
    provision: fn(spec) {
      let dir = work_root <> "/" <> spec.sandbox_name
      use _ <- result.try(ensure_dir(dir))
      Ok(SandboxHandle(driver: "local", name: spec.sandbox_name, endpoint: dir))
    },
    exec: fn(handle, argv, env, timeout_ms) {
      case argv {
        [] -> Error("empty sandbox command")
        [exe, ..rest] -> run_exec(exe, rest, handle.endpoint, env, timeout_ms)
      }
    },
    teardown: fn(handle) { remove_dir_recursive(handle.endpoint) },
    handle_for_name: fn(name) {
      SandboxHandle(driver: "local", name:, endpoint: work_root <> "/" <> name)
    },
  )
}

/// Execute the build step inside an already-provisioned sandbox.
/// - When `build_command` is configured (OPEN_LOOP_BUILD_COMMAND), runs it with structured
///   `OPEN_LOOP_*` env vars carrying every `SandboxSpec` field (zero shell interpolation).
/// - In live GitHub mode (`is_live_vcs == True`), requires `build_command` so Open Loop never
///   attempts to open a PR for an unpushed branch.
/// - In dry-run mode (`is_live_vcs == False`) with no `build_command`, performs an honest
///   sandbox workspace check and labels the test summary explicitly as dry-run.
pub fn execute_build(
  provider: SandboxProvider,
  handle: SandboxHandle,
  spec: SandboxSpec,
  build_command: Option(String),
  is_live_vcs: Bool,
) -> Result(#(String, String), String) {
  let env = [
    #("OPEN_LOOP_REPO", spec.repo),
    #("OPEN_LOOP_BASE_BRANCH", spec.base_branch),
    #("OPEN_LOOP_BRANCH", spec.branch),
    #("OPEN_LOOP_CODING_AGENT", spec.coding_agent),
    #("OPEN_LOOP_SOLUTION_TITLE", spec.solution_title),
    #("OPEN_LOOP_VERIFICATION_PLAN", spec.verification_plan),
    #("OPEN_LOOP_SANDBOX_NAME", spec.sandbox_name),
  ]
  case build_command, is_live_vcs {
    Some(cmd), _ -> {
      // Operator-configured build command; all untrusted loop fields are passed via OPEN_LOOP_* env vars.
      let argv = ["/bin/sh", "-c", cmd]
      use res <- result.try(provider.exec(handle, argv, env, 300_000))
      case res.exit_code == 0 {
        True ->
          Ok(#(
            "build command succeeded in " <> provider.driver <> " sandbox",
            res.output,
          ))
        False ->
          Error(
            "build command failed (exit "
            <> int.to_string(res.exit_code)
            <> "): "
            <> truncate(res.output, 400),
          )
      }
    }
    None, True ->
      Error(
        "live GitHub PR build requires OPEN_LOOP_BUILD_COMMAND to clone, run coding agent, verify, and push branch "
        <> spec.branch,
      )
    None, False ->
      case provider.driver {
        "local" -> {
          let spec_text =
            "repo="
            <> spec.repo
            <> "\nbase_branch="
            <> spec.base_branch
            <> "\nbranch="
            <> spec.branch
            <> "\ncoding_agent="
            <> spec.coding_agent
            <> "\nsolution="
            <> spec.solution_title
            <> "\nverification="
            <> spec.verification_plan
            <> "\n"
          use _ <- result.try(
            write_atomic(handle.endpoint <> "/OPEN_LOOP_SPEC.txt", <<
              spec_text:utf8,
            >>),
          )
          Ok(#(
            "dry-run local sandbox spec prepared (set OPEN_LOOP_GITHUB_TOKEN + OPEN_LOOP_BUILD_COMMAND for live PRs)",
            spec_text,
          ))
        }
        _ -> {
          use res <- result.try(provider.exec(
            handle,
            ["uname", "-a"],
            env,
            60_000,
          ))
          case res.exit_code == 0 {
            True ->
              Ok(#(
                "dry-run l4es microVM reachable (set OPEN_LOOP_GITHUB_TOKEN + OPEN_LOOP_BUILD_COMMAND for live PRs)",
                res.output,
              ))
            False ->
              Error(
                "l4es sandbox probe failed (exit "
                <> int.to_string(res.exit_code)
                <> "): "
                <> truncate(res.output, 240),
              )
          }
        }
      }
  }
}

fn run_exec(
  exe: String,
  args: List(String),
  cwd: String,
  env: List(#(String, String)),
  timeout_ms: Int,
) -> Result(ExecResult, String) {
  case exec_argv(exe, args, cwd, env, timeout_ms) {
    Ok(#(code, bits)) ->
      Ok(ExecResult(
        exit_code: code,
        output: bit_array.to_string(bits) |> result.unwrap("<binary output>"),
      ))
    Error(reason) -> Error(reason)
  }
}

fn run_exec_uncancellable(
  exe: String,
  args: List(String),
  cwd: String,
  env: List(#(String, String)),
  timeout_ms: Int,
) -> Result(ExecResult, String) {
  case exec_argv_uncancellable(exe, args, cwd, env, timeout_ms) {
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
  cwd: String,
  env: List(#(String, String)),
  timeout_ms: Int,
) -> Result(#(Int, BitArray), String)

@external(erlang, "open_loop_exec_ffi", "exec_argv_uncancellable")
fn exec_argv_uncancellable(
  executable: String,
  args: List(String),
  cwd: String,
  env: List(#(String, String)),
  timeout_ms: Int,
) -> Result(#(Int, BitArray), String)

@external(erlang, "open_loop_ffi", "ensure_dir")
fn ensure_dir(dir: String) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "write_atomic")
fn write_atomic(path: String, content: BitArray) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "remove_dir_recursive")
fn remove_dir_recursive(dir: String) -> Result(Nil, String)
