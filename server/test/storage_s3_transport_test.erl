-module(storage_s3_transport_test).
-export([request_tls_options_are_small_test/0, warmed_s3_connections_are_reused_test/0]).
-include_lib("public_key/include/public_key.hrl").

request_tls_options_are_small_test() ->
    {ssl, []} = open_loop_s3_ffi:ssl_option(<<"http://127.0.0.1/bucket/key">>),
    {ssl, Options} = open_loop_s3_ffi:ssl_option(<<"https://s3.example.com/bucket/key">>),
    true = erts_debug:flat_size(Options) < 1024,
    verify_peer = proplists:get_value(verify, Options),
    "s3.example.com" = proplists:get_value(server_name_indication, Options),
    [{match_fun, Match}] = proplists:get_value(customize_hostname_check, Options),
    true = is_function(Match, 2),
    false = proplists:is_defined(cacerts, Options),
    Path = proplists:get_value(cacertfile, Options),
    {ssl, OtherHost} = open_loop_s3_ffi:ssl_option(<<"https://other.example.com/bucket/key">>),
    Path = proplists:get_value(cacertfile, OtherHost),
    {ok, Pem} = file:read_file(Path),
    Roots = [Der || #cert{der = Der} <- public_key:cacerts_get()],
    [_ | _] = Roots,
    Roots = [Der || {'Certificate', Der, not_encrypted} <- public_key:pem_decode(Pem)].

warmed_s3_connections_are_reused_test() ->
    Counters = atomics:new(1, []),
    Test = self(),
    {ok, Listener} = gen_tcp:listen(0, [binary, {packet, http_bin}, {active, false}, {backlog, 128},
                                        {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Listener),
    Acceptor = spawn_link(fun() -> accept(Listener, Counters, Test) end),
    Url = iolist_to_binary(["http://127.0.0.1:", integer_to_list(Port), "/bucket/key"]),
    try
        write_wave(Url, [1]),
        1 = atomics:get(Counters, 1),
        write_wave(Url, [16]),
        16 = atomics:get(Counters, 1),
        write_wave(Url, [32, 16]),
        32 = atomics:get(Counters, 1),
        write_wave(Url, [32, 16]),
        closed_put_is_not_replayed(Url),
        32 = atomics:get(Counters, 1)
    after
        gen_tcp:close(Listener),
        unlink(Acceptor),
        exit(Acceptor, shutdown)
    end.

write_wave(Url, Batches) ->
    Parent = self(),
    Wave = make_ref(),
    Writers = [spawn_link(fun() ->
        receive Wave ->
            Parent ! {Wave, put_object(Url)}
        end
    end) || _ <- lists:seq(1, lists:sum(Batches))],
    [Writer ! Wave || Writer <- Writers],
    lists:foreach(fun(Batch) ->
        %% Keep responses pending until all of these requests are in flight
        %% on distinct sockets. Serial reuse cannot satisfy this barrier.
        Sockets = [receive {in_flight, Client} -> Client
                   after 3000 -> error({parallelism_not_reached, Batch})
                   end || _ <- lists:seq(1, Batch)],
        Batch = length(lists:usort(Sockets)),
        [Client ! respond || Client <- Sockets]
    end, Batches),
    [receive
         {Wave, {ok, {200, _, <<>>}}} -> ok;
         {Wave, Other} -> error({put_failed, Other})
     after 3000 -> error(put_timeout)
     end || _ <- Writers].

put_object(Url) ->
    put_object(Url, 5000).

put_object(Url, Timeout) ->
    open_loop_s3_ffi:request(put, Url, [{<<"if-match">>, <<"\"tag\"">>}], <<"data">>, 1000, Timeout).

closed_put_is_not_replayed(Url) ->
    Test = self(),
    Ref = make_ref(),
    spawn_link(fun() -> Test ! {Ref, put_object(Url, 1500)} end),
    receive {in_flight, Client} -> Client ! drop
    after 3000 -> error(put_not_received)
    end,
    receive
        {Ref, {error, nil}} -> ok;
        {in_flight, _} -> error(replayed_put)
    after 3000 -> error(put_never_failed)
    end.

accept(Listener, Counters, Test) ->
    case gen_tcp:accept(Listener) of
        {ok, Socket} ->
            atomics:add(Counters, 1, 1),
            Client = spawn_link(fun() ->
                receive {serve, Socket} -> serve(Socket, Test) end
            end),
            ok = gen_tcp:controlling_process(Socket, Client),
            Client ! {serve, Socket},
            accept(Listener, Counters, Test);
        {error, closed} -> ok
    end.

serve(Socket, Test) ->
    case gen_tcp:recv(Socket, 0) of
        {ok, {http_request, 'PUT', _, {1, 1}}} ->
            Size = content_length(Socket, 0),
            ok = inet:setopts(Socket, [{packet, raw}]),
            {ok, <<"data">>} = gen_tcp:recv(Socket, Size),
            Test ! {in_flight, self()},
            receive
                respond ->
                    ok = gen_tcp:send(Socket, <<"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n",
                                                 "Connection: keep-alive\r\n\r\n">>),
                    ok = inet:setopts(Socket, [{packet, http_bin}]),
                    serve(Socket, Test);
                drop -> gen_tcp:close(Socket)
            end;
        {error, closed} -> ok
    end.

content_length(Socket, Size) ->
    case gen_tcp:recv(Socket, 0) of
        {ok, {http_header, _, 'Content-Length', _, Value}} ->
            content_length(Socket, binary_to_integer(Value));
        {ok, {http_header, _, _, _, _}} -> content_length(Socket, Size);
        {ok, http_eoh} -> Size
    end.
