-module(storage_s3_transport_test).
-export([warmed_s3_connections_are_reused_test/0, dead_caller_retires_connection_test/0,
         response_framing_and_limits_test/0, tls_verifies_peer_and_hostname_test/0]).
-include_lib("public_key/include/public_key.hrl").

warmed_s3_connections_are_reused_test() ->
    with_keep_alive(fun(Url, Counters) ->
        write_wave(Url, [1]),
        1 = atomics:get(Counters, 1),
        write_wave(Url, [16]),
        16 = atomics:get(Counters, 1),
        write_wave(Url, [32, 16]),
        32 = atomics:get(Counters, 1),
        write_wave(Url, [32, 16]),
        Before = atomics:get(Counters, 2),
        closed_put_is_not_replayed(Url),
        1 = atomics:get(Counters, 2) - Before,
        32 = atomics:get(Counters, 1)
    end).

dead_caller_retires_connection_test() ->
    with_keep_alive(fun(Url, Counters) ->
        Parent = self(),
        {Owner, Monitor} = spawn_monitor(fun() -> put_object(Url, 10000) end),
        Old = receive {in_flight, Client} -> Client
              after 2000 -> error(put_not_received)
              end,
        1 = atomics:get(Counters, 1),
        Old ! send_partial,
        receive {partial, Old} -> ok after 2000 -> error(partial_response_not_sent) end,
        exit(Owner, kill),
        receive {'DOWN', Monitor, process, Owner, killed} -> ok end,
        Old ! await_close,
        receive {closed, Old} -> ok after 2000 -> error(abandoned_socket_open) end,
        %% A late reply on the old connection cannot satisfy a new request.
        {Writer, Ref} = spawn_monitor(fun() -> Parent ! {self(), put_object(Url)} end),
        receive {in_flight, New} when New =/= Old -> New ! respond
        after 2000 -> error(new_connection_not_used)
        end,
        receive {Writer, {ok, {200, _, <<>>}}} -> ok after 2000 -> error(put_timeout) end,
        receive {'DOWN', Ref, process, Writer, normal} -> ok end,
        2 = atomics:get(Counters, 1)
    end).

with_keep_alive(Test) ->
    Counters = atomics:new(2, []),
    Owner = self(),
    {ok, Listener} = gen_tcp:listen(0, tcp_options()),
    {ok, Port} = inet:port(Listener),
    Acceptor = spawn_link(fun() -> accept(Listener, Counters, Owner) end),
    try Test(url(<<"http">>, <<"127.0.0.1">>, Port), Counters)
    after
        gen_tcp:close(Listener),
        unlink(Acceptor),
        exit(Acceptor, shutdown)
    end.

tcp_options() ->
    [binary, {packet, http_bin}, {active, false}, {backlog, 128}, {ip, {127, 0, 0, 1}}].

url(Scheme, Host, Port) ->
    <<Scheme/binary, "://", Host/binary, ":", (integer_to_binary(Port))/binary, "/bucket/key">>.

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
    spawn_link(fun() -> Test ! {Ref, put_object(Url, 10000)} end),
    receive {in_flight, Client} -> Client ! drop
    after 3000 -> error(put_not_received)
    end,
    receive
        {Ref, {error, nil}} -> ok;
        {in_flight, _} -> error(replayed_put)
    after 1500 -> error(put_never_failed)
    end.

accept(Listener, Counters, Test) ->
    case gen_tcp:accept(Listener) of
        {ok, Socket} ->
            atomics:add(Counters, 1, 1),
            Client = spawn_link(fun() ->
                receive {serve, Socket} -> serve(Socket, Counters, Test) end
            end),
            ok = gen_tcp:controlling_process(Socket, Client),
            Client ! {serve, Socket},
            accept(Listener, Counters, Test);
        {error, closed} -> ok
    end.

serve(Socket, Counters, Test) ->
    case gen_tcp:recv(Socket, 0) of
        {ok, {http_request, 'PUT', _, {1, 1}}} ->
            Size = content_length(Socket, 0),
            ok = inet:setopts(Socket, [{packet, raw}]),
            {ok, <<"data">>} = gen_tcp:recv(Socket, Size),
            atomics:add(Counters, 2, 1),
            Test ! {in_flight, self()},
            respond(Socket, Counters, Test);
        {error, closed} -> ok
    end.

respond(Socket, Counters, Test) ->
    receive
        respond ->
            ok = gen_tcp:send(Socket, <<"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n",
                                         "Connection: keep-alive\r\n\r\n">>),
            ok = inet:setopts(Socket, [{packet, http_bin}]),
            serve(Socket, Counters, Test);
        drop -> gen_tcp:close(Socket);
        send_partial ->
            ok = gen_tcp:send(Socket, <<"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\npa">>),
            Test ! {partial, self()},
            respond(Socket, Counters, Test);
        await_close ->
            {error, closed} = gen_tcp:recv(Socket, 0, 2000),
            Test ! {closed, self()}
    end.

content_length(Socket, Size) ->
    case gen_tcp:recv(Socket, 0) of
        {ok, {http_header, _, 'Content-Length', _, Value}} ->
            content_length(Socket, binary_to_integer(Value));
        {ok, {http_header, _, _, _, _}} -> content_length(Socket, Size);
        {ok, http_eoh} -> Size
    end.

response_framing_and_limits_test() ->
    Cases = [
        {get, <<"HTTP/1.1 103 Early Hints\r\nLink: </bucket>\r\n\r\n",
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n",
                "3;test=true\r\nabc\r\n2\r\nde\r\n0\r\nX-Trailer: ignored\r\n\r\n">>,
         {200, <<"abcde">>}},
        {get, <<"HTTP/1.0 200 OK\r\n\r\nclose delimited">>, {200, <<"close delimited">>}},
        {head, <<"HTTP/1.1 200 OK\r\nContent-Length: 123\r\n\r\n">>, {200, <<>>}},
        {get, <<"HTTP/1.1 304 Not Modified\r\nContent-Length: 123\r\n\r\n">>, {304, <<>>}},
        {get, <<"HTTP/1.1 204 No Content\r\n\r\n">>, {204, <<>>}},
        {get, <<"HTTP/1.1 200 OK\r\nContent-Length: 67108865\r\n\r\n">>, error},
        {get, <<"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4000001\r\n">>, error},
        {get, [<<"HTTP/1.1 200 OK\r\n">>,
               lists:duplicate(128, <<"X-Test: ", (binary:copy(<<"a">>, 100))/binary, "\r\n">>),
               <<"Content-Length: 0\r\n\r\n">>], error}
    ],
    lists:foreach(fun({Method, Wire, Result}) ->
        with_responses([Wire], fun(Url) ->
            case {Result, request(Method, Url)} of
                {{Status, Body}, {ok, {Status, Headers, Body}}} ->
                    false = lists:keymember(<<"x-trailer">>, 1, Headers);
                {error, {error, nil}} -> ok;
                Unexpected -> error({response_mismatch, Unexpected})
            end
        end)
    end, Cases),
    %% The first server socket stays open until the test is over. A client
    %% obeying Connection: close needs a second accept for the second reply.
    First = <<"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 1\r\n\r\n1">>,
    Second = <<"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n2">>,
    with_responses([First, Second], fun(Url) ->
        {ok, {200, _, <<"1">>}} = request(get, Url),
        {ok, {200, _, <<"2">>}} = request(get, Url)
    end).

with_responses(Responses, Test) ->
    {ok, Listener} = gen_tcp:listen(0, tcp_options()),
    {ok, Port} = inet:port(Listener),
    Server = spawn_link(fun() -> respond_all(Listener, Responses) end),
    try Test(url(<<"http">>, <<"127.0.0.1">>, Port))
    after
        gen_tcp:close(Listener),
        unlink(Server),
        exit(Server, shutdown)
    end.

respond_all(Listener, [Response | Rest]) ->
    {ok, Socket} = gen_tcp:accept(Listener),
    {ok, {http_request, _, _, {1, 1}}} = gen_tcp:recv(Socket, 0, 2000),
    0 = content_length(Socket, 0),
    ok = gen_tcp:send(Socket, Response),
    respond_all(Listener, Rest);
respond_all(_, []) -> ok.

request(Method, Url) ->
    open_loop_s3_ffi:request(Method, Url, [], <<>>, 1000, 2000).

tls_verifies_peer_and_hostname_test() ->
    {ok, _} = application:ensure_all_started(ssl),
    Signing = [{digest, sha256}, {key, {rsa, 2048, 65537}}],
    Root = public_key:pkix_test_root_cert("S3 transport test CA", Signing),
    Alt = #'Extension'{extnID = ?'id-ce-subjectAltName',
                       extnValue = [{dNSName, "localhost"}]},
    Config = public_key:pkix_test_data(#{root => Root, intermediates => [],
                                       peer => [{extensions, [Alt]} | Signing]}),
    File = filename:join(os:getenv("TMPDIR", "/tmp"),
                         "open-loop-s3-test-" ++ binary_to_list(open_loop_ffi:random_hex(16))),
    Pem = public_key:pem_encode([{'Certificate', maps:get(cert, Root), not_encrypted}]),
    ok = file:write_file(File, Pem, [exclusive]),
    {ok, Listener} = ssl:listen(0, [{log_level, none} | tcp_options()] ++ Config),
    {ok, {_, Port}} = ssl:sockname(Listener),
    Server = spawn_link(fun() -> serve_tls(Listener) end),
    Target = url(<<"https">>, <<"localhost">>, Port),
    try
        {error, nil} = request(get, Target),
        _ = public_key:cacerts_clear(),
        ok = public_key:cacerts_load(File),
        {ok, {200, _, <<"ok">>}} = request(get, Target),
        {error, nil} = request(get, url(<<"https">>, <<"127.0.0.1">>, Port))
    after
        ssl:close(Listener),
        unlink(Server),
        exit(Server, shutdown),
        _ = public_key:cacerts_clear(),
        file:delete(File)
    end.

serve_tls(Listener) ->
    case ssl:transport_accept(Listener) of
        {ok, Pending} ->
            case ssl:handshake(Pending, 2000) of
                {ok, Socket} ->
                    {ok, {http_request, 'GET', _, {1, 1}}} = ssl:recv(Socket, 0, 2000),
                    tls_headers(Socket),
                    ssl:send(Socket, <<"HTTP/1.1 200 OK\r\nConnection: close\r\n",
                                       "Content-Length: 2\r\n\r\nok">>),
                    ssl:close(Socket);
                {error, _} -> ok
            end,
            serve_tls(Listener);
        {error, closed} -> ok
    end.

tls_headers(Socket) ->
    case ssl:recv(Socket, 0, 2000) of
        {ok, {http_header, _, _, _, _}} -> tls_headers(Socket);
        {ok, http_eoh} -> ok
    end.
