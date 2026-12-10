%% Passive, single-request HTTP/1.1 connections for the S3 pool.
-module(open_loop_s3_http).
-export([exchange/7, close/1]).

%% The previous OTP HTTP client used a 10 KiB header limit. A response can
%% hold an entire Open Loop record or list page. Bound it to the storage
%% cache's byte budget, including for chunked and close-delimited responses.
-define(HEADER_LIMIT, 10 * 1024).
-define(BODY_LIMIT, 64 * 1024 * 1024).

-record(reader, {socket, deadline, buffer = <<>>, header_bytes = ?HEADER_LIMIT}).

exchange(Connection, Method, Url, Headers, Body, ConnectMs, Deadline) ->
    try
        #{scheme := Scheme, host := Host, path := Path} = Uri = uri_string:parse(Url),
        Origin = {Scheme, Host, maps:get(port, Uri, default_port(Scheme))},
        Target = case maps:find(query, Uri) of
            {ok, Query} -> <<Path/binary, "?", Query/binary>>;
            error -> Path
        end,
        Request = request(Method, Origin, Target, Headers, Body),
        ConnectDeadline = min(Deadline, now_ms() + ConnectMs),
        Socket = connection(Connection, Origin, ConnectDeadline),
        transmit(Socket, Origin, Method, Request, Deadline)
    catch
        _:Reason -> close(Connection), failure(Reason)
    end.

request(Method, Origin, Target, Headers, Body) ->
    true = binary:match(Target, [<<" ">>, <<"\r">>, <<"\n">>]) =:= nomatch,
    WithHost = case lists:keymember(<<"host">>, 1, Headers) of
        true -> Headers;
        false -> [{<<"host">>, authority(Origin)} | Headers]
    end,
    Framing = case Method of
        put -> [<<"Content-Length: ">>, integer_to_binary(byte_size(Body)),
                <<"\r\nContent-Type: application/octet-stream\r\n">>];
        _ -> []
    end,
    [string:uppercase(atom_to_binary(Method)), <<" ">>, Target, <<" HTTP/1.1\r\n">>,
     [header(Name, Value) || {Name, Value} <- WithHost], Framing, <<"\r\n">>, Body].

header(Name, Value) ->
    true = binary:match(Name, [<<":">>, <<" ">>, <<"\r">>, <<"\n">>]) =:= nomatch,
    true = binary:match(Value, [<<"\r">>, <<"\n">>]) =:= nomatch,
    [Name, <<": ">>, Value, <<"\r\n">>].

authority({Scheme, Host, Port}) ->
    Name = case binary:match(Host, <<":">>) of
        nomatch -> Host;
        _ -> <<"[", Host/binary, "]">>
    end,
    case Port =:= default_port(Scheme) of
        true -> Name;
        false -> <<Name/binary, ":", (integer_to_binary(Port))/binary>>
    end.

default_port(<<"http">>) -> 80;
default_port(<<"https">>) -> 443.

connection({Origin, Socket}, Origin, Deadline) ->
    %% Pending bytes cannot belong to a request we have yet to send.
    case recv(Socket, 0, 0) of
        {error, timeout} -> Socket;
        _ ->
            close_socket(Socket),
            connect(Origin, Deadline)
    end;
connection(Old, Origin, Deadline) ->
    close(Old),
    connect(Origin, Deadline).

connect({Scheme, Host, Port}, Deadline) ->
    Name = binary_to_list(Host),
    {Address, Family} = case inet:parse_address(Name) of
        {ok, IP} when tuple_size(IP) =:= 8 -> {IP, [inet6]};
        {ok, IP} -> {IP, []};
        _ -> {Name, []}
    end,
    Options = Family ++ [binary, {packet, raw}, {active, false}, {nodelay, true},
                         {send_timeout_close, true}],
    case Scheme of
        <<"http">> ->
            {ok, Socket} = gen_tcp:connect(Address, Port, Options, time_left(Deadline)),
            {tcp, Socket};
        <<"https">> ->
            {ok, _} = application:ensure_all_started(ssl),
            %% An IP literal is verified against the IP SAN. DNS names
            %% supply SNI and use the standard HTTPS hostname matcher.
            Sni = case is_tuple(Address) of
                true -> [];
                false -> [{server_name_indication, Name}]
            end,
            Verify = [{verify, verify_peer}, {cacerts, public_key:cacerts_get()}, {depth, 10},
                      {log_level, none},
                      {customize_hostname_check,
                       [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]}],
            {ok, Socket} = ssl:connect(Address, Port, Sni ++ Verify ++ Options, time_left(Deadline)),
            {tls, Socket}
    end.

transmit(Socket, Origin, Method, Request, Deadline) ->
    try
        ok = send(Socket, Request, time_left(Deadline)),
        Reader = #reader{socket = Socket, deadline = Deadline},
        {Version, Status, Headers, Tail} = response_headers(Reader),
        {Body, Reusable} = response_body(Method, Status, Headers, Tail),
        Next = case Reusable andalso keep_alive(Version, Headers) of
            true -> {Origin, Socket};
            false -> close_socket(Socket), none
        end,
        {{ok, {Status, Headers, Body}}, Next}
    catch
        _:Reason -> close_socket(Socket), failure(Reason)
    end.

response_headers(Reader) ->
    {{http_response, Version, Status, _}, Next} = header_packet(http_bin, Reader),
    {Headers, Tail} = headers(Next, []),
    case Status of
        101 -> error(protocol_upgrade);
        _ when Status >= 100, Status < 200 -> response_headers(Tail);
        _ -> {Version, Status, Headers, Tail}
    end.

headers(Reader, Acc) ->
    case header_packet(httph_bin, Reader) of
        {http_eoh, Tail} -> {lists:reverse(Acc), Tail};
        {{http_header, _, _, Name, Value}, Tail} ->
            headers(Tail, [{string:lowercase(Name), Value} | Acc])
    end.

header_packet(Type, #reader{header_bytes = Budget} = Reader) ->
    {Packet, Tail, Consumed} = packet(Type, Reader, Budget),
    {Packet, Tail#reader{header_bytes = Budget - Consumed}}.

packet(Type, #reader{buffer = Buffer, socket = Socket, deadline = Deadline} = Reader, Limit) ->
    %% Allow a lookahead byte for the parser without counting it as header data.
    Prefix = binary:part(Buffer, 0, min(byte_size(Buffer), Limit + 1)),
    case erlang:decode_packet(Type, Prefix, []) of
        {ok, Packet, Rest} ->
            Consumed = byte_size(Prefix) - byte_size(Rest),
            case Consumed =< Limit of
                true ->
                    <<_:Consumed/binary, Tail/binary>> = Buffer,
                    {Packet, Reader#reader{buffer = Tail}, Consumed};
                false -> error(headers_too_large)
            end;
        {more, _} when byte_size(Buffer) =< Limit ->
            {ok, Data} = recv(Socket, 0, time_left(Deadline)),
            packet(Type, Reader#reader{buffer = <<Buffer/binary, Data/binary>>}, Limit);
        {more, _} -> error(headers_too_large);
        _ -> error(invalid_http_packet)
    end.

response_body(head, _, _, #reader{buffer = Buffer}) -> {<<>>, Buffer =:= <<>>};
response_body(_, Status, _, #reader{buffer = Buffer}) when Status =:= 204; Status =:= 304 ->
    {<<>>, Buffer =:= <<>>};
response_body(_, _, Headers, Reader) ->
    Lengths = values(<<"content-length">>, Headers),
    case {tokens(<<"transfer-encoding">>, Headers), Lengths} of
        {[<<"chunked">>], []} -> chunks(Reader, 0, []);
        {[], []} -> close_delimited(Reader);
        {[], [Length | _]} ->
            Size = unsigned(Length, 10),
            check_body_size(Size),
            true = lists:all(fun(Value) -> unsigned(Value, 10) =:= Size end, Lengths),
            {Body, Tail} = take(Reader, Size),
            {Body, Tail#reader.buffer =:= <<>>};
        _ -> error(invalid_http_framing)
    end.

chunks(Reader, Total, Acc) ->
    {Line, Next, _} = packet(line, Reader, ?HEADER_LIMIT),
    Length = byte_size(Line) - 2,
    <<SizeLine:Length/binary, "\r\n">> = Line,
    [Hex | _] = binary:split(SizeLine, <<";">>),
    case unsigned(Hex, 16) of
        0 ->
            {_, Tail} = headers(Next, []),
            {iolist_to_binary(lists:reverse(Acc)), Tail#reader.buffer =:= <<>>};
        Size when Size + Total =< ?BODY_LIMIT ->
            {Chunk, Tail} = take(Next, Size),
            {<<"\r\n">>, More} = take(Tail, 2),
            chunks(More, Total + Size, [Chunk | Acc]);
        _ -> error(body_too_large)
    end.

unsigned(Value, Base) ->
    Clean = string:trim(Value),
    true = byte_size(Clean) > 0 andalso byte_size(Clean) =< 20,
    <<First, _/binary>> = Clean,
    true = First =/= $+ andalso First =/= $-,
    binary_to_integer(Clean, Base).

take(#reader{buffer = Buffer} = Reader, Size) when byte_size(Buffer) >= Size ->
    <<Bytes:Size/binary, Rest/binary>> = Buffer,
    {Bytes, Reader#reader{buffer = Rest}};
take(#reader{socket = Socket, deadline = Deadline, buffer = Buffer} = Reader, Size) ->
    {ok, Data} = recv(Socket, Size - byte_size(Buffer), time_left(Deadline)),
    {<<Buffer/binary, Data/binary>>, Reader#reader{buffer = <<>>}}.

close_delimited(#reader{socket = {tls, _}}) -> error(invalid_http_framing);
close_delimited(Reader) -> {until_close(Reader, [], 0), false}.

until_close(#reader{socket = Socket, deadline = Deadline, buffer = Buffer} = Reader, Acc, Total) ->
    Size = Total + byte_size(Buffer),
    check_body_size(Size),
    case recv(Socket, 0, time_left(Deadline)) of
        {ok, Data} -> until_close(Reader#reader{buffer = Data}, [Buffer | Acc], Size);
        {error, closed} -> iolist_to_binary(lists:reverse([Buffer | Acc]));
        {error, Reason} -> error({network, Reason})
    end.

check_body_size(Size) when Size =< ?BODY_LIMIT -> ok;
check_body_size(_) -> error(body_too_large).

failure(Reason) ->
    logger:warning("S3 transport failure: ~p", [failure_category(Reason)]),
    {{error, nil}, none}.

failure_category(headers_too_large) -> headers_too_large;
failure_category(body_too_large) -> body_too_large;
failure_category(timeout) -> timeout;
failure_category({badmatch, {error, Reason}}) -> failure_category({network, Reason});
failure_category({network, timeout}) -> timeout;
failure_category({network, _}) -> network_error;
failure_category(_) -> protocol_error.

values(Name, Headers) -> [Value || {Key, Value} <- Headers, Key =:= Name].

tokens(Name, Headers) ->
    [string:lowercase(string:trim(Token)) || Value <- values(Name, Headers),
                                          Token <- binary:split(Value, <<",">>, [global])].

keep_alive(Version, Headers) ->
    Tokens = tokens(<<"connection">>, Headers),
    not lists:member(<<"close">>, Tokens) andalso
        (Version =:= {1, 1} orelse lists:member(<<"keep-alive">>, Tokens)).

time_left(Deadline) ->
    case Deadline - now_ms() of
        Time when Time > 0 -> Time;
        _ -> error(timeout)
    end.

now_ms() -> erlang:monotonic_time(millisecond).

send({tcp, Socket}, Data, Timeout) ->
    ok = inet:setopts(Socket, [{send_timeout, Timeout}]),
    gen_tcp:send(Socket, Data);
send({tls, Socket}, Data, Timeout) ->
    ok = ssl:setopts(Socket, [{send_timeout, Timeout}]),
    ssl:send(Socket, Data).

recv({tcp, Socket}, Size, Timeout) -> gen_tcp:recv(Socket, Size, Timeout);
recv({tls, Socket}, Size, Timeout) -> ssl:recv(Socket, Size, Timeout).

close(none) -> ok;
close({_Origin, Socket}) -> close_socket(Socket).

close_socket({tcp, Socket}) -> gen_tcp:close(Socket);
close_socket({tls, Socket}) -> ssl:close(Socket, 0).
