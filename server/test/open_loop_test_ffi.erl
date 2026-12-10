-module(open_loop_test_ffi).
-export([free_port/0, ws_connect/3, ws_send_text/2, ws_recv_text/2, ws_close/1, generate_test_rsa_pem/0, trace_receive/1, await_worker_yield/2, exit_noproc/0, exit_on_second_loop_read/0, partial_post/4]).

free_port() ->
    case gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}]) of
        {ok, Sock} ->
            {ok, Port} = inet:port(Sock),
            gen_tcp:close(Sock),
            {ok, Port};
        {error, _} ->
            {error, nil}
    end.

generate_test_rsa_pem() ->
    Key = public_key:generate_key({rsa, 2048, 65537}),
    Entry = public_key:pem_entry_encode('RSAPrivateKey', Key),
    public_key:pem_encode([Entry]).

ws_connect(Port, Path, AuthHeader) ->
    case gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, false}, {packet, raw}], 5000) of
        {ok, Sock} ->
            Key = base64:encode(crypto:strong_rand_bytes(16)),
            AuthLine = case AuthHeader of
                <<>> -> <<>>;
                _ -> <<"Authorization: ", AuthHeader/binary, "\r\n">>
            end,
            Req = [
                <<"GET ">>, Path, <<" HTTP/1.1\r\n">>,
                <<"Host: 127.0.0.1:">>, integer_to_binary(Port), <<"\r\n">>,
                <<"Upgrade: websocket\r\n">>,
                <<"Connection: Upgrade\r\n">>,
                <<"Sec-WebSocket-Key: ">>, Key, <<"\r\n">>,
                <<"Sec-WebSocket-Version: 13\r\n">>,
                AuthLine,
                <<"\r\n">>
            ],
            ok = gen_tcp:send(Sock, Req),
            case recv_http_headers(Sock, <<>>, 5000) of
                {ok, HeaderBin, Rest} ->
                    case binary:match(HeaderBin, <<" 101 ">>) of
                        nomatch ->
                            gen_tcp:close(Sock),
                            {error, HeaderBin};
                        _ ->
                            put({ws_buf, Sock}, Rest),
                            {ok, Sock}
                    end;
                {error, Reason} ->
                    gen_tcp:close(Sock),
                    {error, iolist_to_binary(io_lib:format("~p", [Reason]))}
            end;
        {error, Reason} ->
            {error, iolist_to_binary(io_lib:format("~p", [Reason]))}
    end.

ws_send_text(Sock, Payload) ->
    Mask = crypto:strong_rand_bytes(4),
    Masked = mask_bytes(Payload, Mask),
    Len = byte_size(Payload),
    Header = if
        Len < 126 -> <<1:1, 0:3, 1:4, 1:1, Len:7>>;
        Len < 65536 -> <<1:1, 0:3, 1:4, 1:1, 126:7, Len:16>>;
        true -> <<1:1, 0:3, 1:4, 1:1, 127:7, Len:64>>
    end,
    case gen_tcp:send(Sock, <<Header/binary, Mask/binary, Masked/binary>>) of
        ok -> {ok, nil};
        {error, Reason} -> {error, iolist_to_binary(io_lib:format("~p", [Reason]))}
    end.

ws_recv_text(Sock, TimeoutMs) ->
    Buf0 = case get({ws_buf, Sock}) of
        undefined -> <<>>;
        B -> B
    end,
    case read_ws_frame(Sock, Buf0, TimeoutMs) of
        {ok, Text, Rest} ->
            put({ws_buf, Sock}, Rest),
            {ok, Text};
        {error, Reason} ->
            {error, iolist_to_binary(io_lib:format("~p", [Reason]))}
    end.

ws_close(Sock) ->
    erase({ws_buf, Sock}),
    try gen_tcp:close(Sock) catch _:_ -> ok end,
    nil.

recv_http_headers(Sock, Acc, TimeoutMs) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Hdr, Rest] -> {ok, Hdr, Rest};
        [_] ->
            case gen_tcp:recv(Sock, 0, TimeoutMs) of
                {ok, Chunk} -> recv_http_headers(Sock, <<Acc/binary, Chunk/binary>>, TimeoutMs);
                {error, Reason} -> {error, Reason}
            end
    end.

read_ws_frame(Sock, Buf, TimeoutMs) when byte_size(Buf) < 2 ->
    case gen_tcp:recv(Sock, 0, TimeoutMs) of
        {ok, Chunk} -> read_ws_frame(Sock, <<Buf/binary, Chunk/binary>>, TimeoutMs);
        {error, Reason} -> {error, Reason}
    end;
read_ws_frame(Sock, <<_Fin:1, _Rsv:3, Opcode:4, 0:1, Len0:7, Rest/binary>> = Buf, TimeoutMs) ->
    case decode_len(Len0, Rest) of
        need_more ->
            case gen_tcp:recv(Sock, 0, TimeoutMs) of
                {ok, Chunk} -> read_ws_frame(Sock, <<Buf/binary, Chunk/binary>>, TimeoutMs);
                {error, Reason} -> {error, Reason}
            end;
        {ok, Len, AfterLen} when byte_size(AfterLen) >= Len ->
            <<Payload:Len/binary, Tail/binary>> = AfterLen,
            case Opcode of
                8 -> {error, closed};
                _ -> {ok, Payload, Tail}
            end;
        {ok, _Len, _AfterLen} ->
            case gen_tcp:recv(Sock, 0, TimeoutMs) of
                {ok, Chunk} -> read_ws_frame(Sock, <<Buf/binary, Chunk/binary>>, TimeoutMs);
                {error, Reason} -> {error, Reason}
            end
    end;
read_ws_frame(_Sock, _Buf, _TimeoutMs) ->
    {error, unexpected_frame}.

decode_len(126, <<Len:16, Rest/binary>>) -> {ok, Len, Rest};
decode_len(126, _) -> need_more;
decode_len(127, <<Len:64, Rest/binary>>) -> {ok, Len, Rest};
decode_len(127, _) -> need_more;
decode_len(Len, Rest) -> {ok, Len, Rest}.

mask_bytes(Bin, <<M0, M1, M2, M3>>) ->
    mask_loop(Bin, {M0, M1, M2, M3}, 0, <<>>).

mask_loop(<<>>, _M, _I, Acc) -> Acc;
mask_loop(<<B, Rest/binary>>, M, I, Acc) ->
    Key = element((I rem 4) + 1, M),
    mask_loop(Rest, M, I + 1, <<Acc/binary, (B bxor Key)>>).

trace_receive(Worker) ->
    1 = erlang:trace(Worker, true, ['receive']),
    nil.

await_worker_yield(Worker, Timeout) ->
    Received = receive
        {trace, Worker, 'receive', {_Subject, yield_lease}} -> true
    after Timeout -> false
    end,
    erlang:trace(Worker, false, ['receive']),
    Received.

exit_noproc() -> exit(noproc).

partial_post(Port, Path, Body, Complete) ->
    {ok, Socket} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, false}, {packet, raw}], 2000),
    try
        <<First, Rest/binary>> = Body,
        ok = gen_tcp:send(Socket, ["POST ", Path, " HTTP/1.1\r\nHost: 127.0.0.1\r\n",
                                    "Content-Type: application/json\r\nContent-Length: ",
                                    integer_to_binary(byte_size(Body)), "\r\n\r\n", <<First>>]),
        case Complete of
            true -> timer:sleep(30), ok = gen_tcp:send(Socket, Rest);
            false -> ok
        end,
        {ok, Headers, _} = recv_http_headers(Socket, <<>>, 2000),
        Headers
    after gen_tcp:close(Socket)
    end.

exit_on_second_loop_read() ->
    case put(open_loop_client_read, seen) of
        seen -> exit_noproc();
        undefined -> nil
    end.
