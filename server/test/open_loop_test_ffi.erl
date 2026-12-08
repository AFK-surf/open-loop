-module(open_loop_test_ffi).
-export([free_port/0]).

free_port() ->
    case gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}]) of
        {ok, Sock} ->
            {ok, Port} = inet:port(Sock),
            gen_tcp:close(Sock),
            {ok, Port};
        {error, _} ->
            {error, nil}
    end.
