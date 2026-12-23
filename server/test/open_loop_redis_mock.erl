%% Loopback RESP fixture. One mailbox serializes commands, as Redis does.
-module(open_loop_redis_mock).
-behaviour(gen_server).
-include_lib("public_key/include/public_key.hrl").
-export([start/1, stop/1, drop_clients/1, available/2, advance/2, flush_all/1, lease_requests/1, command_status_redacted/2, verify_resp/0, verify_tls/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

start(Auth) ->
    {ok, Pid} = gen_server:start_link(?MODULE, Auth, []),
    {Pid, gen_server:call(Pid, port)}.
stop(Pid) -> gen_server:stop(Pid), nil.
drop_clients(Pid) -> gen_server:call(Pid, drop_clients).
available(Pid, Value) -> gen_server:call(Pid, {available, Value}).
flush_all(Pid) -> gen_server:call(Pid, flush_all).
advance(Pid, Ms) -> gen_server:call(Pid, {advance, Ms}).

command_status_redacted({broker, _, _, _, {some, {Cmd, Sub}}}, Sensitive) ->
    lists:all(fun(Pid) ->
        Status = sys:get_status(Pid),
        binary:match(iolist_to_binary(io_lib:format("~p", [Status])), Sensitive) =:= nomatch
    end, [Cmd, Sub]).

verify_resp() ->
    <<"*2\r\n$3\r\nGET\r\n$4\r\na\r\nb\r\n">> =
        iolist_to_binary(open_loop_redis_ffi:encode([<<"GET">>, <<"a\r\nb">>])),
    {ok, {items, [{text, <<"hello">>}, {number, -9}, null]}, <<"+PONG\r\n">>} =
        open_loop_redis_ffi:parse(<<"*3\r\n$5\r\nhello\r\n:-9\r\n$-1\r\n+PONG\r\n">>),
    more = open_loop_redis_ffi:parse(<<"*1\r\n$5\r\nhe">>),
    error = open_loop_redis_ffi:parse(<<"$3\r\nabczx">>),
    {ok, redis_error, <<>>} = open_loop_redis_ffi:parse(<<"-ERR sensitive value\r\n">>),
    verify_resp_streaming(),
    verify_resp_limits(),
    true.

verify_resp_streaming() ->
    %% 16,384-element MGET array (~530 KB) matches parse/1 under 1-byte and 1460-byte feeds.
    LargeKeys = [list_to_binary("discovery:lease:loop_" ++ integer_to_list(I))
                 || I <- lists:seq(0, 16382)],
    LargeFrame = iolist_to_binary(open_loop_redis_ffi:encode([<<"MGET">> | LargeKeys])),
    {ok, LargeExpected, <<>>} = open_loop_redis_ffi:parse(LargeFrame),
    {ok, [LargeExpected]} = feed_all_chunks(LargeFrame, 1460),
    {ok, [LargeExpected]} = feed_all_chunks(LargeFrame, 1),
    %% Nested arrays, nulls, integers, statuses, errors, empty values, CRLF bulk, pipelining.
    MixedStream = iolist_to_binary([
        <<"*6\r\n">>,
        <<"*2\r\n$5\r\na\r\nb!\r\n*0\r\n">>,
        <<"*-1\r\n">>,
        <<"$-1\r\n">>,
        <<"$0\r\n\r\n">>,
        <<":-9\r\n">>,
        <<"-ERR sensitive nested\r\n">>,
        <<"+PONG\r\n">>,
        <<"+\r\n">>,
        <<"-ERR sensitive top\r\n">>,
        <<":42\r\n">>,
        encode([<<"SET">>, <<"k">>, <<"v">>])
    ]),
    MixedExpected = parse_all(MixedStream),
    {ok, MixedExpected} = feed_all_chunks(MixedStream, 1),
    {ok, MixedExpected} = feed_all_chunks(MixedStream, 3),
    {ok, MixedExpected} = feed_all_chunks(MixedStream, 1460),
    %% CRLF split precisely across chunk boundary, and trailing \r followed by \r\n.
    SplitLine = <<"+hello\r\n+world\r\r\n$5\r\n12345\r\n">>,
    SplitExpected = parse_all(SplitLine),
    {ok, SplitExpected} = feed_exact_chunks(SplitLine, [<<"+hello\r">>, <<"\n+world\r">>, <<"\r\n$5\r\n12">>, <<"345\r">>, <<"\n">>]),
    %% Partial bulk body missing trailing CRLF returns more; bad trailer returns error.
    {more, P1} = open_loop_redis_ffi:parser_feed(open_loop_redis_ffi:parser_new(), <<"$3\r\nabc">>),
    {more, P2} = open_loop_redis_ffi:parser_feed(P1, <<"\r">>),
    {ok, {text, <<"abc">>}, <<>>, _} = open_loop_redis_ffi:parser_feed(P2, <<"\n">>),
    error = feed_all_chunks(<<"$3\r\nabczx">>, 1),
    error = feed_all_chunks(<<"$3\r\nabczx">>, 1460),
    error = feed_all_chunks(<<"!bad\r\n">>, 1),
    error = feed_all_chunks(<<":notanumber\r\n">>, 1),
    error = feed_all_chunks(<<"$-2\r\n">>, 1),
    error = feed_all_chunks(<<"*-2\r\n">>, 1),
    ok.

verify_resp_limits() ->
    %% Exact array item limit (16,384) succeeds; 16,385 fails immediately.
    MaxEmptyArray = iolist_to_binary([<<"*16384\r\n">>, lists:duplicate(16384, <<"+x\r\n">>)]),
    {ok, {items, MaxEmptyItems}} = parse_single(MaxEmptyArray),
    16384 = length(MaxEmptyItems),
    {ok, [{items, MaxEmptyItems}]} = feed_all_chunks(MaxEmptyArray, 1460),
    error = open_loop_redis_ffi:parse(<<"*16385\r\n">>),
    error = feed_all_chunks(<<"*16385\r\n">>, 1),
    %% Depth 16 non-empty succeeds; depth 17 ending in *0 succeeds (matches parse/1);
    %% depth 17 with non-empty array fails immediately.
    Depth16 = iolist_to_binary([lists:duplicate(16, <<"*1\r\n">>), <<"$1\r\na\r\n">>]),
    {ok, Depth16Val, <<>>} = open_loop_redis_ffi:parse(Depth16),
    {ok, [Depth16Val]} = feed_all_chunks(Depth16, 1),
    Depth17Empty = iolist_to_binary([lists:duplicate(17, <<"*1\r\n">>), <<"*0\r\n">>]),
    error = open_loop_redis_ffi:parse(Depth17Empty),
    error = feed_all_chunks(Depth17Empty, 1),
    Depth16Empty = iolist_to_binary([lists:duplicate(16, <<"*1\r\n">>), <<"*0\r\n">>]),
    {ok, Depth16EmptyVal, <<>>} = open_loop_redis_ffi:parse(Depth16Empty),
    {ok, [Depth16EmptyVal]} = feed_all_chunks(Depth16Empty, 1),
    Depth17Bare = iolist_to_binary(lists:duplicate(17, <<"*1\r\n">>)),
    error = open_loop_redis_ffi:parse(Depth17Bare),
    error = feed_all_chunks(Depth17Bare, 1),
    %% Unterminated line limit: 1024 bytes after type stays more; 1025 returns error.
    Line1024 = binary:copy(<<"a">>, 1024),
    Line1025 = binary:copy(<<"a">>, 1025),
    more = open_loop_redis_ffi:parse(<<"+", Line1024/binary>>),
    {more, _} = feed_state(<<"+", Line1024/binary>>, 1),
    {ok, [{text, Line1024}]} = feed_all_chunks(<<"+", Line1024/binary, "\r\n">>, 100),
    error = open_loop_redis_ffi:parse(<<"+", Line1025/binary>>),
    error = feed_all_chunks(<<"+", Line1025/binary>>, 1),
    error = feed_all_chunks(<<"+", Line1025/binary>>, 256),
    %% Frame byte limit (4,194,304): exact boundary passes, +1 byte fails, bulk > MAX_FRAME-64 fails.
    BulkMax = binary:copy(<<"b">>, 4194240),
    MaxBulkFrame = <<"$4194240\r\n", BulkMax/binary, "\r\n">>,
    {ok, {text, BulkMax}, <<>>} = open_loop_redis_ffi:parse(MaxBulkFrame),
    {ok, [{text, BulkMax}]} = feed_all_chunks(MaxBulkFrame, 65536),
    error = open_loop_redis_ffi:parse(<<"$4194241\r\n">>),
    error = feed_all_chunks(<<"$4194241\r\n">>, 1),
    ExactFrame = <<"*2\r\n", MaxBulkFrame/binary, "$41\r\n", (binary:copy(<<"c">>, 41))/binary, "\r\n">>,
    4194304 = byte_size(ExactFrame),
    {ok, ExactVal, <<>>} = open_loop_redis_ffi:parse(ExactFrame),
    {ok, [ExactVal]} = feed_all_chunks(ExactFrame, 65536),
    OverFrame = <<"*2\r\n", MaxBulkFrame/binary, "$42\r\n", (binary:copy(<<"c">>, 42))/binary, "\r\n">>,
    4194305 = byte_size(OverFrame),
    error = open_loop_redis_ffi:parse(OverFrame),
    error = feed_all_chunks(OverFrame, 65536),
    %% Frame spanning two 2 MB bulk items exceeds MAX_FRAME on the second header.
    TwoMegHeader = <<"*2\r\n$2097152\r\n", (binary:copy(<<"d">>, 2097152))/binary, "\r\n$2097152\r\n">>,
    error = feed_all_chunks(TwoMegHeader, 65536),
    %% Near-MAX_FRAME unterminated line exceeds MAX_FRAME even though line length =< 1024.
    NearMaxLine = <<"*2\r\n", MaxBulkFrame/binary, "+", (binary:copy(<<"e">>, 48))/binary>>,
    4194305 = byte_size(NearMaxLine),
    error = open_loop_redis_ffi:parse(NearMaxLine),
    error = feed_all_chunks(NearMaxLine, 65536),
    %% Pipelined frames individually within MAX_FRAME succeed even when combined > MAX_FRAME.
    PipelinedOver = <<MaxBulkFrame/binary, MaxBulkFrame/binary>>,
    {ok, [{text, BulkMax}, {text, BulkMax}]} = feed_all_chunks(PipelinedOver, 65536),
    ok.

parse_single(Bin) ->
    case open_loop_redis_ffi:parse(Bin) of
        {ok, Val, <<>>} -> {ok, Val};
        Other -> Other
    end.

parse_all(<<>>) -> [];
parse_all(Bin) ->
    {ok, Val, Rest} = open_loop_redis_ffi:parse(Bin),
    [Val | parse_all(Rest)].

feed_state(Bin, ChunkSize) ->
    feed_chunks(chunks(Bin, ChunkSize), open_loop_redis_ffi:parser_new(), []).

feed_all_chunks(Bin, ChunkSize) ->
    case feed_chunks(chunks(Bin, ChunkSize), open_loop_redis_ffi:parser_new(), []) of
        {ok, Values} -> {ok, Values};
        {more, _} -> error;
        error -> error
    end.

feed_exact_chunks(ExpectedBin, ChunkList) ->
    ExpectedBin = iolist_to_binary(ChunkList),
    case feed_chunks(ChunkList, open_loop_redis_ffi:parser_new(), []) of
        {ok, Values} -> {ok, Values};
        _ -> error
    end.

feed_chunks([], Parser, ValuesRev) ->
    case Parser =:= open_loop_redis_ffi:parser_new() of
        true -> {ok, lists:reverse(ValuesRev)};
        false -> {more, Parser}
    end;
feed_chunks([Chunk | Rest], Parser, ValuesRev) ->
    case drain_chunk(Parser, Chunk, ValuesRev) of
        error -> error;
        {NextParser, NextValuesRev} -> feed_chunks(Rest, NextParser, NextValuesRev)
    end.

drain_chunk(Parser, Data, ValuesRev) ->
    case open_loop_redis_ffi:parser_feed(Parser, Data) of
        {more, NextParser} -> {NextParser, ValuesRev};
        {ok, Value, Rest, NextParser} -> drain_chunk(NextParser, Rest, [Value | ValuesRev]);
        error -> error
    end.

chunks(<<>>, _) -> [];
chunks(Bin, Size) when byte_size(Bin) > Size ->
    <<Head:Size/binary, Tail/binary>> = Bin,
    [Head | chunks(Tail, Size)];
chunks(Bin, _) -> [Bin].

verify_tls() ->
    {ok, _} = application:ensure_all_started(ssl),
    Signing = [{digest, sha256}, {key, {rsa, 2048, 65537}}],
    Root = public_key:pkix_test_root_cert("Redis test CA", Signing),
    Alt = #'Extension'{extnID = ?'id-ce-subjectAltName',
                       extnValue = [{dNSName, "localhost"}]},
    Options = public_key:pkix_test_data(#{root => Root, intermediates => [],
        peer => [{extensions, [Alt]} | Signing]}),
    File = filename:join(os:getenv("TMPDIR", "/tmp"),
                         "open-loop-test-ca-" ++ binary_to_list(binary:encode_hex(crypto:strong_rand_bytes(8)))),
    Pem = public_key:pem_encode([{'Certificate', maps:get(cert, Root), not_encrypted}]),
    ok = file:write_file(File, Pem, [exclusive]),
    {ok, Mock} = gen_server:start_link(?MODULE, {tls, Options}, []),
    Port = integer_to_binary(gen_server:call(Mock, port)),
    try
        {ok, Untrusted} = open_loop_redis_ffi:parse_url(<<"rediss://localhost:", Port/binary>>),
        {error, _} = open_loop_redis_ffi:start(Untrusted, false),
        _ = public_key:cacerts_clear(),
        ok = public_key:cacerts_load(File),
        {ok, {started, _, Client}} = open_loop_redis_ffi:start(Untrusted, false),
        try
            {ok, {text, <<"PONG">>}} = open_loop_redis_ffi:command(Client, [<<"PING">>]),
            {ok, Mismatch} = open_loop_redis_ffi:parse_url(<<"rediss://127.0.0.1:", Port/binary>>),
            {error, _} = open_loop_redis_ffi:start(Mismatch, false),
            true
        after open_loop_redis_ffi:stop(Client)
        end
    after
        stop(Mock),
        _ = public_key:cacerts_clear(),
        file:delete(File)
    end.

init({tls, Options}) ->
    {ok, Socket} = ssl:listen(0, [binary, {active, false}, {log_level, none},
                                  {buffer, 65536}, {ip, {127, 0, 0, 1}} | Options]),
    {ok, {_, Port}} = ssl:sockname(Socket),
    init_listener({tls, Socket}, Port, []);
init(Auth) ->
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true},
                                     {buffer, 65536}, {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Listen),
    init_listener({tcp, Listen}, Port, Auth).

lease_requests(Mock) -> gen_server:call(Mock, lease_requests).

init_listener(Listen, Port, Auth) ->
    Server = self(),
    spawn_link(fun() -> accept(Listen, Server) end),
    {ok, #{listen => Listen, port => Port, auth => Auth, available => true,
           clients => #{}, keys => #{}, offset => 0, lease_requests => {0, 0}}}.

handle_call(lease_requests, _, #{lease_requests := Counts} = State) -> {reply, Counts, State};
handle_call(port, _, #{port := Port} = State) -> {reply, Port, State};
handle_call({available, Value}, _, State) -> {reply, nil, State#{available := Value}};
handle_call({advance, Ms}, _, #{offset := Offset} = State) ->
    {reply, nil, State#{offset := Offset + Ms}};
handle_call(flush_all, _, State) ->
    {reply, nil, State#{keys := #{}}};
handle_call(drop_clients, _, #{clients := Clients} = State) ->
    maps:foreach(fun(Pid, _) -> Pid ! close end, Clients),
    {reply, nil, State#{clients := #{}}};
handle_call({client, Pid}, _, #{clients := Clients, auth := Auth} = State) ->
    monitor(process, Pid),
    Client = #{authorized => Auth =:= [], db => 0, channels => []},
    {reply, ok, State#{clients := Clients#{Pid => Client}}};
handle_call({command, _, _}, _, #{available := false} = State) ->
    {reply, disconnect, State};
handle_call({command, Pid, Parts}, _, #{clients := Clients} = State) ->
    case maps:find(Pid, Clients) of
        {ok, Client} ->
            {Response, Next} = command(Parts, Pid, Client, count_lease_request(Parts, State)),
            {reply, Response, Next};
        error -> {reply, disconnect, State}
    end.

count_lease_request([Command, Key | Args], #{lease_requests := {Scans, Attempts}} = State) ->
    case {Command, binary:match(Key, <<":lease:loop:">>)} of
        {<<"MGET">>, {_, _}} -> State#{lease_requests := {Scans + 1, Attempts}};
        {<<"SET">>, {_, _}} ->
            case lists:member(<<"NX">>, Args) of
                true -> State#{lease_requests := {Scans, Attempts + 1}};
                false -> State
            end;
        _ -> State
    end;
count_lease_request(_, State) -> State.

handle_cast(_, State) -> {noreply, State}.
handle_info({'DOWN', _, process, Pid, _}, #{clients := Clients} = State) ->
    {noreply, State#{clients := maps:remove(Pid, Clients)}};
handle_info(_, State) -> {noreply, State}.

terminate(_, #{listen := Listen, clients := Clients}) ->
    maps:foreach(fun(Pid, _) -> Pid ! close end, Clients),
    close(Listen).

accept({Transport, _} = Listen, Server) ->
    case accept_socket(Listen) of
        {ok, Socket} ->
            Pid = spawn_link(fun() ->
                receive ready -> start_client({Transport, Socket}, Server)
                end
            end),
            ok = controlling_process({Transport, Socket}, Pid),
            Pid ! ready,
            accept(Listen, Server);
        {error, closed} -> ok
    end.

accept_socket({tcp, Socket}) -> gen_tcp:accept(Socket);
accept_socket({tls, Socket}) -> ssl:transport_accept(Socket).

controlling_process({tcp, Socket}, Pid) -> gen_tcp:controlling_process(Socket, Pid);
controlling_process({tls, Socket}, Pid) -> ssl:controlling_process(Socket, Pid).

start_client({tcp, _} = Conn, Server) -> new_client(Conn, Server);
start_client({tls, Socket}, Server) ->
    case ssl:handshake(Socket, 1500) of
        {ok, TLS} -> new_client({tls, TLS}, Server);
        _ -> ssl:close(Socket)
    end.

new_client(Conn, Server) ->
    ok = gen_server:call(Server, {client, self()}),
    case activate(Conn) of
        ok -> connected(Conn, Server, open_loop_redis_ffi:parser_new());
        _ -> close(Conn)
    end.

connected({_, Socket} = Conn, Server, Parser) ->
    receive
        {Kind, Socket, Chunk} when Kind =:= tcp; Kind =:= ssl ->
            case commands(Conn, Server, Parser, Chunk) of
                disconnect -> close(Conn);
                NextParser ->
                    case activate(Conn) of
                        ok -> connected(Conn, Server, NextParser);
                        _ -> close(Conn)
                    end
            end;
        {push, Frame} ->
            case send(Conn, encode(Frame)) of
                ok -> connected(Conn, Server, Parser);
                _ -> close(Conn)
            end;
        close -> close(Conn);
        {Kind, Socket} when Kind =:= tcp_closed; Kind =:= ssl_closed -> ok;
        {Kind, Socket, _} when Kind =:= tcp_error; Kind =:= ssl_error -> close(Conn)
    end.

activate({tcp, Socket}) -> inet:setopts(Socket, [{active, once}]);
activate({tls, Socket}) -> ssl:setopts(Socket, [{active, once}]).
send({tcp, Socket}, Data) -> gen_tcp:send(Socket, Data);
send({tls, Socket}, Data) -> ssl:send(Socket, Data).
close({tcp, Socket}) -> gen_tcp:close(Socket);
close({tls, Socket}) -> ssl:close(Socket).

commands(Socket, Server, Parser, Data) ->
    case open_loop_redis_ffi:parser_feed(Parser, Data) of
        {more, NextParser} -> NextParser;
        {ok, {items, Items}, Rest, NextParser} ->
            Parts = [P || {text, P} <- Items],
            case gen_server:call(Server, {command, self(), Parts}) of
                disconnect -> disconnect;
                Frames ->
                    case send(Socket, [encode(Frame) || Frame <- Frames]) of
                        ok -> commands(Socket, Server, NextParser, Rest);
                        _ -> disconnect
                    end
            end;
        _ -> disconnect
    end.

encode({status, Value}) -> [$+, Value, "\r\n"];
encode({error, Value}) -> [$-, Value, "\r\n"];
encode(null) -> "$-1\r\n";
encode(Value) when is_integer(Value) -> [$:, integer_to_binary(Value), "\r\n"];
encode(Value) when is_binary(Value) -> [$$, integer_to_binary(byte_size(Value)), "\r\n", Value, "\r\n"];
encode(Values) when is_list(Values) ->
    [$*, integer_to_binary(length(Values)), "\r\n", [encode(X) || X <- Values]].

reply(Value, State) -> {[Value], State}.

command([<<"AUTH">> | Auth], Pid, Client, #{auth := Auth} = State) ->
    reply({status, <<"OK">>}, set_client(Pid, Client#{authorized := true}, State));
command([<<"AUTH">> | _], _, _, State) ->
    reply({error, <<"WRONGPASS example rejected-redis-password">>}, State);
command(_, _, #{authorized := false}, State) ->
    reply({error, <<"NOAUTH">>}, State);
command([<<"PING">>], _, #{channels := []}, State) -> reply({status, <<"PONG">>}, State);
command([<<"PING">>], _, _, State) -> reply([<<"pong">>, <<>>], State);
command([<<"SELECT">>, Db], Pid, Client, State) ->
    reply({status, <<"OK">>}, set_client(Pid, Client#{db := binary_to_integer(Db)}, State));
command([Type | Channels], Pid, Client, State) when
    Type =:= <<"SUBSCRIBE">>; Type =:= <<"UNSUBSCRIBE">> ->
    {Frames, Next} = lists:mapfoldl(fun(Channel, Acc) ->
        Prev = maps:get(channels, Acc),
        {Kind, Updated} = case Type of
            <<"SUBSCRIBE">> -> {<<"subscribe">>, lists:usort([Channel | Prev])};
            <<"UNSUBSCRIBE">> -> {<<"unsubscribe">>, lists:delete(Channel, Prev)}
        end,
        {[Kind, Channel, length(Updated)], Acc#{channels := Updated}}
    end, Client, Channels),
    {Frames, set_client(Pid, Next, State)};
command([<<"PUBLISH">>, Channel, Payload], _, _, #{clients := Clients} = State) ->
    Subscribers = [Pid || {Pid, #{channels := Channels}} <- maps:to_list(Clients),
                          lists:member(Channel, Channels)],
    [Pid ! {push, [<<"message">>, Channel, Payload]} || Pid <- Subscribers],
    reply(length(Subscribers), State);
command([<<"FLUSHALL">>], _, _, State) -> reply({status, <<"OK">>}, State#{keys := #{}});
command(Parts, _, #{db := Db}, State) ->
    case Parts of
        [<<"EVAL">>, Script, Count | Rest] ->
            {Keys, Args} = lists:split(binary_to_integer(Count), Rest),
            {Value, Next} = eval(Script, Db, Keys, Args, State),
            reply(Value, Next);
        _ ->
            {Value, Next} = kv(Parts, Db, State),
            reply(Value, Next)
    end.

set_client(Pid, Client, #{clients := Clients} = State) -> State#{clients := Clients#{Pid := Client}}.

now(#{offset := Offset}) -> erlang:system_time(millisecond) + Offset.

find(Db, Key, #{keys := Keys} = State) ->
    Now = now(State),
    case maps:get({Db, Key}, Keys, {null, infinity}) of
        {Value, Expiry} when Expiry > Now -> {Value, Expiry};
        _ -> {null, infinity}
    end.

value(Db, Key, State) -> element(1, find(Db, Key, State)).
save(Db, Key, Value, Expiry, #{keys := Keys} = State) ->
    State#{keys := Keys#{{Db, Key} => {Value, Expiry}}}.
delete(Db, Key, #{keys := Keys} = State) ->
    State#{keys := maps:remove({Db, Key}, Keys)}.

kv([<<"GET">>, Key], Db, State) -> {value(Db, Key, State), State};
kv([<<"MGET">> | Keys], Db, State) -> {[value(Db, Key, State) || Key <- Keys], State};
kv([<<"SET">>, Key, Value | Opts], Db, State) ->
    case lists:member(<<"NX">>, Opts) andalso value(Db, Key, State) =/= null of
        true -> {null, State};
        false ->
            Ttl = case Opts of
                [<<"PX">>, Millis | _] -> now(State) + binary_to_integer(Millis);
                [<<"EX">>, Seconds | _] -> now(State) + binary_to_integer(Seconds) * 1000;
                _ -> infinity
            end,
            {{status, <<"OK">>}, save(Db, Key, Value, Ttl, State)}
    end;
kv([<<"DEL">>, Key], Db, State) ->
    Count = case value(Db, Key, State) of null -> 0; _ -> 1 end,
    {Count, delete(Db, Key, State)};
kv([<<"EXPIRE">>, Key, Seconds], Db, State) ->
    case value(Db, Key, State) of
        null -> {0, State};
        Value -> {1, save(Db, Key, Value, now(State) + binary_to_integer(Seconds) * 1000, State)}
    end;
kv([<<"SCAN">>, Cursor, <<"MATCH">>, Pattern, <<"COUNT">>, _], Db, #{keys := Keys} = State) ->
    Size = byte_size(Pattern) - 1,
    <<Prefix:Size/binary, $*>> = Pattern,
    All = lists:sort([Key || {KeyDb, Key} <- maps:keys(Keys),
                             KeyDb =:= Db, value(Db, Key, State) =/= null]),
    Offset = min(binary_to_integer(Cursor), length(All)),
    Page = lists:sublist(lists:nthtail(Offset, All), 3),
    Next = case Offset + length(Page) >= length(All) of true -> 0; false -> Offset + length(Page) end,
    {[integer_to_binary(Next), [K || <<P:Size/binary, _/binary>> = K <- Page, P =:= Prefix]], State};
kv(_, _, State) -> {{error, <<"ERR unsupported test command">>}, State}.

%% Model the repository's atomic scripts. The integration tests exercise
%% transactions through RESP; native smoke also uses this fixture over TCP.
eval(<<"\nlocal previous", _/binary>>, Db, [Key], [Previous, Next], State) ->
    case find(Db, Key, State) of
        {Previous, Expiry} ->
            case Next of
                <<>> -> {1, delete(Db, Key, State)};
                _ -> {1, save(Db, Key, Next, Expiry, State)}
            end;
        _ -> {0, State}
    end;
eval(<<"if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('PEXPIRE', KEYS[1], ARGV[2]) else return 0 end">>,
     Db, [Key], [Token, Millis], State) ->
    case value(Db, Key, State) of
        Token -> {1, save(Db, Key, Token, now(State) + binary_to_integer(Millis), State)};
        _ -> {0, State}
    end;
eval(<<"if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end">>,
     Db, [Key], [Token], State) ->
    case value(Db, Key, State) of
        Token -> {1, delete(Db, Key, State)};
        _ -> {0, State}
    end;
eval(<<"return redis.call('GET', KEYS[1])">>, Db, [Key], [], State) ->
    {value(Db, Key, State), State};
eval(_, _, _, _, State) -> {{error, <<"ERR unsupported test script">>}, State}.
