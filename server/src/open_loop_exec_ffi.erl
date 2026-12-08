-module(open_loop_exec_ffi).
-export([exec_argv/4, find_executable/1, monotonic_ms/0]).

monotonic_ms() ->
    erlang:monotonic_time(millisecond).

find_executable(Name) ->
    case os:find_executable(unicode:characters_to_list(Name)) of
        false -> {error, not_found};
        Path -> {ok, unicode:characters_to_binary(Path)}
    end.

%% Execute Executable directly via execve (never /bin/sh -c) with an explicit argv list,
%% environment overrides, and hard timeout. Kills the OS process cleanly on timeout.
exec_argv(Executable, Args, EnvPairs, TimeoutMs) ->
    ExeStr = resolve_exe(unicode:characters_to_list(Executable)),
    case ExeStr of
        {error, Reason} ->
            {error, Reason};
        {ok, Path} ->
            ArgStrs = [unicode:characters_to_list(A) || A <- Args],
            EnvList = [{unicode:characters_to_list(K), unicode:characters_to_list(V)}
                       || {K, V} <- EnvPairs],
            Opts = [
                {args, ArgStrs},
                {env, EnvList},
                exit_status,
                stderr_to_stdout,
                binary,
                hide
            ],
            try open_port({spawn_executable, Path}, Opts) of
                Port ->
                    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
                    collect(Port, Deadline, [], 0)
            catch
                error:Reason ->
                    {error, iolist_to_binary(io_lib:format("spawn failed: ~p", [Reason]))}
            end
    end.

resolve_exe(Name) ->
    case filelib:is_regular(Name) of
        true -> {ok, Name};
        false ->
            case os:find_executable(Name) of
                false -> {error, iolist_to_binary("executable not found: " ++ Name)};
                Found -> {ok, Found}
            end
    end.

-define(MAX_OUTPUT_BYTES, 1048576).

collect(Port, Deadline, Acc, Bytes) ->
    Remaining = max(0, Deadline - erlang:monotonic_time(millisecond)),
    receive
        {Port, {data, Chunk}} ->
            ChunkSize = byte_size(Chunk),
            case Bytes >= ?MAX_OUTPUT_BYTES of
                true ->
                    collect(Port, Deadline, Acc, Bytes);
                false ->
                    Allowed = min(ChunkSize, ?MAX_OUTPUT_BYTES - Bytes),
                    Part = case Allowed =:= ChunkSize of
                        true -> Chunk;
                        false -> binary:part(Chunk, 0, Allowed)
                    end,
                    collect(Port, Deadline, [Part | Acc], Bytes + Allowed)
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
            case os:find_executable("kill") of
                false -> ok;
                KillPath ->
                    try open_port({spawn_executable, KillPath},
                                  [{args, ["-TERM", integer_to_list(OsPid)]}, exit_status, hide]) of
                        KPort ->
                            receive
                                {KPort, {exit_status, _}} -> ok
                            after 1000 ->
                                safe_close_port(KPort)
                            end
                    catch
                        _:_ -> ok
                    end
            end;
        undefined ->
            ok
    end.

safe_close_port(Port) ->
    try
        erlang:port_close(Port),
        ok
    catch
        _:_ -> ok
    end.
