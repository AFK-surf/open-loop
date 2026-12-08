-module(open_loop_exec_ffi).
-export([exec_argv/5, exec_argv_uncancellable/5, find_executable/1, monotonic_ms/0, send_cancel/1, is_cancelled/0]).

-define(MAX_OUTPUT_BYTES, 1048576).

monotonic_ms() ->
    erlang:monotonic_time(millisecond).

send_cancel(Pid) ->
    Pid ! open_loop_cancel,
    nil.

is_cancelled() ->
    receive
        open_loop_cancel ->
            self() ! open_loop_cancel,
            true;
        {'DOWN', _Ref, process, _Pid, _Reason} ->
            self() ! open_loop_cancel,
            true
    after 0 ->
        false
    end.

find_executable(Name) ->
    case os:find_executable(unicode:characters_to_list(Name)) of
        false -> {error, not_found};
        Path -> {ok, unicode:characters_to_binary(Path)}
    end.

%% Execute Executable directly via execve (never /bin/sh -c) with explicit argv,
%% optional working directory (<<>> = inherit), environment overrides (scrubbing
%% sensitive Open Loop server secrets from child processes), cooperative cancel
%% handling (open_loop_cancel / owner DOWN), and hard timeout with SIGTERM -> SIGKILL.
exec_argv(Executable, Args, Cwd, EnvPairs, TimeoutMs) ->
    exec_argv_impl(Executable, Args, Cwd, EnvPairs, TimeoutMs, true).

%% Uncancellable variant used strictly for guaranteed cleanup (`l4es rm --force`),
%% so cooperative cancel on the runner process can never skip sandbox teardown.
exec_argv_uncancellable(Executable, Args, Cwd, EnvPairs, TimeoutMs) ->
    exec_argv_impl(Executable, Args, Cwd, EnvPairs, TimeoutMs, false).

exec_argv_impl(Executable, Args, Cwd, EnvPairs, TimeoutMs, Cancellable) ->
    case Cancellable andalso is_cancelled() of
        true ->
            {error, <<"cancelled">>};
        false ->
            case resolve_exe(unicode:characters_to_list(Executable)) of
                {error, Reason} ->
                    {error, Reason};
                {ok, Path} ->
                    ArgStrs = [unicode:characters_to_list(A) || A <- Args],
                    Scrubbed = [
                        {"OPEN_LOOP_TOKEN", false},
                        {"OPEN_LOOP_GITHUB_TOKEN", false},
                        {"OPEN_LOOP_LLM_API_KEY", false}
                    ],
                    UserEnv = [{unicode:characters_to_list(K), unicode:characters_to_list(V)}
                               || {K, V} <- EnvPairs],
                    BaseOpts = [
                        {args, ArgStrs},
                        {env, Scrubbed ++ UserEnv},
                        exit_status,
                        stderr_to_stdout,
                        binary,
                        hide
                    ],
                    Opts = case unicode:characters_to_list(Cwd) of
                        "" -> BaseOpts;
                        Dir -> [{cd, Dir} | BaseOpts]
                    end,
                    try open_port({spawn_executable, Path}, Opts) of
                        Port ->
                            Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
                            collect(Port, Deadline, [], 0, Cancellable)
                    catch
                        error:Reason ->
                            {error, iolist_to_binary(io_lib:format("spawn failed: ~p", [Reason]))}
                    end
            end
    end.

%% Only treat Name as a direct file path if it contains '/'; otherwise resolve strictly on PATH.
resolve_exe(Name) ->
    case lists:member($/, Name) of
        true ->
            case filelib:is_regular(Name) of
                true -> {ok, Name};
                false -> {error, iolist_to_binary("executable not found: " ++ Name)}
            end;
        false ->
            case os:find_executable(Name) of
                false -> {error, iolist_to_binary("executable not found on PATH: " ++ Name)};
                Found -> {ok, Found}
            end
    end.

collect(Port, Deadline, Acc, Bytes, Cancellable) ->
    Remaining = max(0, Deadline - erlang:monotonic_time(millisecond)),
    receive
        open_loop_cancel when Cancellable ->
            self() ! open_loop_cancel,
            terminate_port(Port),
            {error, <<"cancelled">>};
        {'DOWN', _Ref, process, _Pid, _Reason} when Cancellable ->
            self() ! open_loop_cancel,
            terminate_port(Port),
            {error, <<"cancelled">>};
        {Port, {data, Chunk}} ->
            ChunkSize = byte_size(Chunk),
            case Bytes >= ?MAX_OUTPUT_BYTES of
                true ->
                    collect(Port, Deadline, Acc, Bytes, Cancellable);
                false ->
                    Allowed = min(ChunkSize, ?MAX_OUTPUT_BYTES - Bytes),
                    Part = case Allowed =:= ChunkSize of
                        true -> Chunk;
                        false -> binary:part(Chunk, 0, Allowed)
                    end,
                    collect(Port, Deadline, [Part | Acc], Bytes + Allowed, Cancellable)
            end;
        {Port, {exit_status, Code}} ->
            Output = iolist_to_binary(lists:reverse(Acc)),
            {ok, {Code, Output}}
    after Remaining ->
        terminate_port(Port),
        {error, <<"command timed out">>}
    end.

terminate_port(Port) ->
    case erlang:port_info(Port, os_pid) of
        {os_pid, OsPid} ->
            safe_close_port(Port),
            send_signal("-TERM", OsPid),
            timer:sleep(200),
            send_signal("-KILL", OsPid),
            ok;
        undefined ->
            ok
    end.

send_signal(Sig, OsPid) ->
    case os:find_executable("kill") of
        false -> ok;
        KillPath ->
            try open_port({spawn_executable, KillPath},
                          [{args, [Sig, integer_to_list(OsPid)]}, exit_status, stderr_to_stdout, hide]) of
                KPort ->
                    drain_kill(KPort)
            catch
                _:_ -> ok
            end
    end.

drain_kill(KPort) ->
    receive
        {KPort, {data, _}} -> drain_kill(KPort);
        {KPort, {exit_status, _}} -> ok
    after 1000 ->
        safe_close_port(KPort)
    end.

safe_close_port(Port) ->
    try
        erlang:port_close(Port),
        ok
    catch
        _:_ -> ok
    end.
