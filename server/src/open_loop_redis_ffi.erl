%% Bridge redis_resp's linked pair to the supervised, named broker.
-module(open_loop_redis_ffi).
-export([valid_prefix/1, named/0, start/2, json_value/1, owner_alive_after/2]).

-define(COMMAND, open_loop_redis_command).
-define(SUBSCRIBER, open_loop_redis_subscriber).

valid_prefix(Prefix) ->
    case re:run(Prefix, <<"^[A-Za-z0-9_.-]{1,64}$">>, [dollar_endonly]) of
        {match, _} -> true;
        nomatch -> false
    end.

owner_alive_after(Pid, Timeout) ->
    Ref = erlang:monitor(process, Pid),
    receive
        {'DOWN', Ref, process, Pid, _} -> false
    after Timeout ->
        erlang:demonitor(Ref, [flush]),
        erlang:is_process_alive(Pid)
    end.

json_value(Value) -> json:encode(Value).

named() -> {?COMMAND, ?SUBSCRIBER}.

start(Config, Named) ->
    case redis_resp_ffi:start(Config) of
        {ok, {Cmd, Sub} = Client} ->
            try
                case Named of
                    true ->
                        true = register(?COMMAND, Cmd),
                        true = register(?SUBSCRIBER, Sub);
                    false -> ok
                end,
                {ok, {started, Cmd, Client}}
            catch error:badarg ->
                redis_resp_ffi:stop(Client),
                {error, <<"Redis broker registration failed">>}
            end;
        {error, _} -> {error, <<"Redis startup connection or authentication failed">>}
    end.
