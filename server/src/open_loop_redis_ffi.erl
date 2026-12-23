%% Two independently connected RESP2 clients. Neither connection replays
%% commands with uncertain outcomes. Pub/Sub restores its subscriptions.
-module(open_loop_redis_ffi).
-behaviour(gen_server).

-export([parse_url/1, valid_prefix/1, named/0, start/2, health/1, stop/1,
         command/2, cast_command/2, subscribe/3, unsubscribe/2, json_value/1, owner_alive_after/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, format_status/1]).
-export([encode/1, parse/1, parser_new/0, parser_feed/2, now_ms/0, max_array_items/0]).

-define(COMMAND, open_loop_redis_command).
-define(SUBSCRIBER, open_loop_redis_subscriber).
-define(TIMEOUT, 1800).
-define(HEARTBEAT, 5000).
-define(MAX_FRAME, 4194304).
-define(MAX_ARRAY_ITEMS, 16384).

max_array_items() -> ?MAX_ARRAY_ITEMS.

valid_prefix(Prefix) ->
    case re:run(Prefix, <<"^[A-Za-z0-9_.-]{1,64}$">>, [dollar_endonly]) of
        {match, _} -> true;
        nomatch -> false
    end.

parse_url(Url) ->
    try
        #{scheme := Scheme, host := Host} = Uri = uri_string:parse(Url),
        true = Scheme =:= <<"redis">> orelse Scheme =:= <<"rediss">>,
        true = byte_size(Host) > 0,
        false = maps:is_key(query, Uri) orelse maps:is_key(fragment, Uri),
        Port = maps:get(port, Uri, 6379),
        true = is_integer(Port) andalso Port >= 1 andalso Port =< 65535,
        Path = maps:get(path, Uri, <<>>),
        Db = case Path of
            <<>> -> 0;
            <<"/">> -> 0;
            <<"/", Digits/binary>> ->
                true = re:run(Digits, <<"^[0-9]{1,10}$">>, [dollar_endonly, {capture, none}]) =:= match,
                binary_to_integer(Digits)
        end,
        true = Db =< 2147483647,
        Auth = case maps:find(userinfo, Uri) of
            error -> [];
            {ok, UserInfo} ->
                case binary:split(UserInfo, <<":">>) of
                    [<<>>, Pass] -> [<<"AUTH">>, unquote(Pass)];
                    [User, Pass] -> [<<"AUTH">>, unquote(User), unquote(Pass)];
                    [Pass] -> [<<"AUTH">>, unquote(Pass)]
                end
        end,
        true = lists:all(fun(X) -> byte_size(X) > 0 end, Auth),
        {ok, #{tls => Scheme =:= <<"rediss">>, host => binary_to_list(Host),
               port => Port, db => Db, auth => Auth}}
    catch
        _:_ -> {error, <<"invalid OPEN_LOOP_REDIS_URL">>}
    end.

unquote(Data) ->
    Value = uri_string:percent_decode(Data),
    true = is_binary(Value),
    Value.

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
    Options = [{timeout, 2 * ?TIMEOUT + 500}],
    Start = case Named of
        true -> gen_server:start_link({local, ?COMMAND}, ?MODULE, {command, Config, true}, Options);
        false -> gen_server:start_link(?MODULE, {command, Config, false}, Options)
    end,
    case Start of
        {ok, Pid} ->
            Sub = gen_server:call(Pid, subscriber),
            {ok, {started, Pid, {Pid, Sub}}};
        _ -> {error, <<"Redis startup connection or authentication failed">>}
    end.

stop({Cmd, _}) -> gen_server:stop(Cmd), nil.

health({Cmd, Sub}) ->
    case safe_call(Cmd, health, ?TIMEOUT + 100) of
        {ok, nil} -> safe_call(Sub, health, 200);
        Error -> Error
    end.

command({Cmd, _}, Parts) ->
    safe_call(Cmd, {command, Parts, deadline()}, ?TIMEOUT + 100).

cast_command({Cmd, _}, Parts) ->
    gen_server:cast(Cmd, {command, Parts, deadline()}),
    nil.

subscribe({_, Sub}, Channel, Handler) ->
    safe_call(Sub, {subscribe, Channel, self(), Handler}, ?TIMEOUT + 100).

unsubscribe({_, Sub}, Channel) ->
    gen_server:cast(Sub, {unsubscribe, Channel, self()}),
    nil.

safe_call(undefined, _, _) -> unavailable();
safe_call(Server, Message, Timeout) ->
    try gen_server:call(Server, Message, Timeout)
    catch exit:_ -> unavailable()
    end.

unavailable() -> {error, <<"Redis broker unavailable">>}.
rejected() -> {error, <<"Redis rejected command">>}.

init({command, Config, Named}) ->
    mark_sensitive(),
    case connect(Config, deadline()) of
        {ok, Socket} ->
            Start = case Named of
                true -> gen_server:start_link({local, ?SUBSCRIBER}, ?MODULE, {subscriber, Config}, []);
                false -> gen_server:start_link(?MODULE, {subscriber, Config}, [])
            end,
            case Start of
                {ok, Sub} ->
                    {ok, #{config => Config, socket => Socket, sub => Sub, retry => none,
                           health => {now_ms() + ?HEARTBEAT, {ok, nil}}}};
                _ -> ignore
            end;
        error -> ignore
    end;
init({subscriber, Config}) ->
    mark_sensitive(),
    case connect(Config, deadline()) of
        {ok, Socket} ->
            case activate(Socket) of
                ok ->
                    tick(),
                    {ok, #{config => Config, socket => Socket, parser => parser_new(), channels => #{},
                           acknowledgements => #{}, pong_pending => false, backoff => 100}};
                _ ->
                    close(Socket),
                    ignore
            end;
        error -> ignore
    end.

handle_call(subscriber, _, #{sub := Sub} = State) ->
    {reply, Sub, State};
handle_call(health, _, #{health := {Until, Cached}} = State) ->
    case now_ms() < Until of
        true -> {reply, Cached, State};
        false ->
            {Response, Next} = run([<<"PING">>], deadline(), State),
            Health = case Response of
                {ok, {text, <<"PONG">>}} -> {ok, nil};
                _ -> unavailable()
            end,
            {reply, Health, Next#{health := {now_ms() + ?HEARTBEAT, Health}}}
    end;
handle_call(health, _, #{socket := Socket, acknowledgements := Acks} = State) ->
    Reply = case Socket =/= none andalso map_size(Acks) =:= 0 of
        true -> {ok, nil};
        false -> unavailable()
    end,
    {reply, Reply, State};
handle_call({command, Parts, Deadline}, _, State) ->
    {Response, Next} = run(Parts, Deadline, State),
    {reply, Response, Next};
handle_call({subscribe, Channel, Pid, Handler}, From, #{channels := Channels} = State) ->
    Prev = maps:get(Channel, Channels, #{}),
    Watch = case maps:find(Pid, Prev) of
        {ok, {Mon, _}} -> Mon;
        error -> monitor(process, Pid)
    end,
    Next = State#{channels := Channels#{Channel => Prev#{Pid => {Watch, Handler}}}},
    add_subscription(Channel, map_size(Prev) =:= 0, From, Next).

handle_cast({command, Parts, Deadline}, State) ->
    {_, Next} = run(Parts, Deadline, State),
    {noreply, Next};
handle_cast({unsubscribe, Channel, Pid}, State) ->
    {noreply, remove_subscription(Channel, Pid, State)}.

handle_info({tcp, Handle, Data}, #{socket := {tcp, Handle}} = State) ->
    {noreply, incoming(Data, State)};
handle_info({ssl, Handle, Data}, #{socket := {tls, Handle}} = State) ->
    {noreply, incoming(Data, State)};
handle_info({tcp_closed, Handle}, #{socket := {tcp, Handle}} = State) ->
    {noreply, disconnected(State)};
handle_info({ssl_closed, Handle}, #{socket := {tls, Handle}} = State) ->
    {noreply, disconnected(State)};
handle_info({tcp_error, Handle, _}, #{socket := {tcp, Handle}} = State) ->
    {noreply, disconnected(State)};
handle_info({ssl_error, Handle, _}, #{socket := {tls, Handle}} = State) ->
    {noreply, disconnected(State)};
handle_info(heartbeat, #{socket := Socket, pong_pending := Pending} = State) ->
    tick(),
    Next = case {Socket, Pending} of
        {none, _} -> State;
        {_, true} -> disconnected(State);
        {_, false} ->
            case send(Socket, encode([<<"PING">>])) of
                ok -> State#{pong_pending := true};
                _ -> disconnected(State)
            end
    end,
    {noreply, Next};
handle_info(reconnect, #{socket := none, config := Config, channels := Channels} = State) ->
    Next = case connect(Config, deadline()) of
        {ok, Socket} ->
            Names = maps:keys(Channels),
            case subscribe_channels(Socket, Names) of
                ok ->
                    case activate(Socket) of
                        ok -> State#{socket := Socket,
                                     acknowledgements := maps:from_keys(Names, []),
                                     backoff := 100};
                        _ -> close(Socket), schedule_reconnect(State)
                    end;
                _ -> close(Socket), schedule_reconnect(State)
            end;
        error -> schedule_reconnect(State)
    end,
    {noreply, Next};
handle_info({'DOWN', _, process, Pid, _}, #{channels := Channels} = State) ->
    Next = maps:fold(fun(Channel, _, Acc) -> remove_subscription(Channel, Pid, Acc) end,
                     State, Channels),
    {noreply, Next};
handle_info(_, State) -> {noreply, State}.

terminate(_, #{socket := Socket} = State) ->
    close(Socket),
    case maps:find(sub, State) of
        {ok, Sub} -> exit(Sub, shutdown);
        error -> ok
    end.

%% The native runtime may omit the OTP tracing flag. Status and failures
%% are scrubbed independently, including in the native executable.
mark_sensitive() ->
    try process_flag(sensitive, true) of _ -> ok
    catch error:badarg -> ok
    end.

format_status(Status) ->
    maps:map(fun(log, _) -> []; (_, _) -> redacted end, Status).

add_subscription(_, _, _, #{socket := none} = State) ->
    {reply, unavailable(), State};
add_subscription(Channel, First, From, #{socket := Socket, acknowledgements := Acks} = State) ->
    case maps:find(Channel, Acks) of
        {ok, Waiters} when not First ->
            {noreply, State#{acknowledgements := Acks#{Channel => [From | Waiters]}}};
        error when not First ->
            {reply, {ok, nil}, State};
        _ ->
            case subscribe_channels(Socket, [Channel]) of
                ok -> {noreply, State#{acknowledgements := Acks#{Channel => [From]}}};
                _ -> {reply, unavailable(), disconnected(State)}
            end
    end.

subscribe_channels(_, []) -> ok;
subscribe_channels(Socket, Channels) -> send(Socket, encode([<<"SUBSCRIBE">> | Channels])).

remove_subscription(Channel, Pid, #{channels := Channels, socket := Socket} = State) ->
    Current = maps:get(Channel, Channels, #{}),
    case maps:take(Pid, Current) of
        error -> State;
        {{Monitor, _}, Remaining} ->
            demonitor(Monitor, [flush]),
            case map_size(Remaining) of
                0 ->
                    Next = State#{channels := maps:remove(Channel, Channels)},
                    case Socket of
                        none -> Next;
                        _ ->
                            case send(Socket, encode([<<"UNSUBSCRIBE">>, Channel])) of
                                ok -> Next;
                                _ -> disconnected(Next)
                            end
                    end;
                _ -> State#{channels := Channels#{Channel => Remaining}}
            end
    end.

incoming(Data, #{parser := Parser, socket := Socket} = State) ->
    case consume(Parser, Data, State) of
        error -> disconnected(State);
        Next ->
            case activate(Socket) of
                ok -> Next;
                _ -> disconnected(Next)
            end
    end.

consume(Parser, Data, State) ->
    case parser_feed(Parser, Data) of
        {more, NextParser} -> State#{parser := NextParser};
        {ok, redis_error, _, _} -> error;
        {ok, Value, Rest, NextParser} -> consume(NextParser, Rest, dispatch(Value, State));
        error -> error
    end.

dispatch({items, [{text, <<"message">>}, {text, Channel}, {text, Payload}]},
         #{channels := Channels} = State) ->
    maps:foreach(fun(_, {_, Handler}) ->
        try Handler(Payload) catch _:_ -> ok end
    end, maps:get(Channel, Channels, #{})),
    State;
dispatch({items, [{text, <<"subscribe">>}, {text, Channel}, _]},
         #{acknowledgements := Acks} = State) ->
    lists:foreach(fun(From) -> gen_server:reply(From, {ok, nil}) end,
                  maps:get(Channel, Acks, [])),
    State#{acknowledgements := maps:remove(Channel, Acks)};
dispatch({items, [{text, <<"pong">>}, _]}, State) -> State#{pong_pending := false};
dispatch({text, <<"PONG">>}, State) -> State#{pong_pending := false};
dispatch(_, State) -> State.

disconnected(#{socket := Socket, acknowledgements := Acks} = State) ->
    close(Socket),
    lists:foreach(fun(From) -> gen_server:reply(From, unavailable()) end,
                  lists:append(maps:values(Acks))),
    schedule_reconnect(State#{socket := none, parser := parser_new(),
                             acknowledgements := #{}, pong_pending := false}).

schedule_reconnect(#{backoff := Delay} = State) ->
    erlang:send_after(Delay, self(), reconnect),
    State#{backoff := min(Delay * 2, ?HEARTBEAT)}.

tick() -> erlang:send_after(?HEARTBEAT, self(), heartbeat).

run(Parts, Deadline, State) ->
    case time_left(Deadline) of
        0 -> {unavailable(), State};
        _ ->
            case command_socket(Deadline, State) of
                {ok, Sock, Next} ->
                    case exchange(Sock, Parts, Deadline) of
                        {ok, redis_error} -> {rejected(), Next};
                        {ok, Value} -> {{ok, Value}, Next};
                        error ->
                            close(Sock),
                            {unavailable(), Next#{socket := none, retry := none,
                                                  health := {now_ms(), unavailable()}}}
                    end;
                {error, Next} -> {unavailable(), Next}
            end
    end.

command_socket(Deadline, #{socket := none, retry := Retry, config := Config} = State) ->
    case Retry =:= none orelse now_ms() >= Retry of
        false -> {error, State};
        true ->
            case connect(Config, Deadline) of
                {ok, Sock} -> {ok, Sock, State#{socket := Sock, retry := none}};
                error -> {error, State#{retry := now_ms() + 250}}
            end
    end;
command_socket(_, #{socket := Socket} = State) -> {ok, Socket, State}.

connect(Config, Deadline) ->
    try open_socket(Config, time_left(Deadline)) of
        {ok, Socket} ->
            case handshake(Socket, Config, Deadline) of
                ok -> {ok, Socket};
                error -> close(Socket), error
            end;
        _ -> error
    catch _:_ -> error
    end.

open_socket(#{tls := false, host := Host, port := Port}, Timeout) ->
    {Address, Family} = socket_address(Host),
    case gen_tcp:connect(Address, Port, Family ++ socket_options(), Timeout) of
        {ok, Socket} -> {ok, {tcp, Socket}};
        Error -> Error
    end;
open_socket(#{tls := true, host := Host, port := Port}, Timeout) ->
    {Address, Family} = socket_address(Host),
    %% OTP verifies IP literals against the IP SAN when given an address tuple.
    Sni = case is_tuple(Address) of
        true -> [];
        false -> [{server_name_indication, Host}]
    end,
    Tls = [{verify, verify_peer}, {log_level, none}, {cacerts, public_key:cacerts_get()},
           {customize_hostname_check, [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]}],
    case ssl:connect(Address, Port, Tls ++ Sni ++ Family ++ socket_options(), Timeout) of
        {ok, Socket} -> {ok, {tls, Socket}};
        Error -> Error
    end.

socket_address(Host) ->
    case inet:parse_address(Host) of
        {ok, Address} when tuple_size(Address) =:= 8 -> {Address, [inet6]};
        {ok, Address} -> {Address, []};
        _ -> {Host, []}
    end.

socket_options() -> [binary, {packet, raw}, {active, false}, {nodelay, true},
                     {buffer, 65536}, {send_timeout, ?TIMEOUT}, {send_timeout_close, true}].

handshake(Socket, #{auth := Auth, db := Db}, Deadline) ->
    Commands = [{Auth, <<"OK">>},
                {case Db of 0 -> []; _ -> [<<"SELECT">>, integer_to_binary(Db)] end, <<"OK">>},
                {[<<"PING">>], <<"PONG">>}],
    case lists:all(fun
        ({[], _}) -> true;
        ({Parts, Expected}) -> exchange(Socket, Parts, Deadline) =:= {ok, {text, Expected}}
    end, Commands) of
        true -> ok;
        false -> error
    end.

exchange(Socket, Parts, Deadline) ->
    try
        case send(Socket, encode(Parts)) of
            ok -> receive_reply(Socket, parser_new(), <<>>, Deadline);
            _ -> error
        end
    catch _:_ -> error
    end.

receive_reply(Socket, Parser, Data, Deadline) ->
    case parser_feed(Parser, Data) of
        {ok, Value, <<>>, _} -> {ok, Value};
        {more, Next} ->
            case recv(Socket, time_left(Deadline)) of
                {ok, Chunk} -> receive_reply(Socket, Next, Chunk, Deadline);
                _ -> error
            end;
        _ -> error
    end.

send({tcp, Socket}, Data) -> gen_tcp:send(Socket, Data);
send({tls, Socket}, Data) -> ssl:send(Socket, Data).
recv({tcp, Socket}, Timeout) -> gen_tcp:recv(Socket, 0, Timeout);
recv({tls, Socket}, Timeout) -> ssl:recv(Socket, 0, Timeout).
activate({tcp, Socket}) -> inet:setopts(Socket, [{active, once}]);
activate({tls, Socket}) -> ssl:setopts(Socket, [{active, once}]).
close(none) -> ok;
close({tcp, Socket}) -> gen_tcp:close(Socket);
close({tls, Socket}) -> ssl:close(Socket).

deadline() -> now_ms() + ?TIMEOUT.
time_left(Deadline) -> max(0, Deadline - now_ms()).
now_ms() -> erlang:monotonic_time(millisecond).

%% Keep only RESP values needed by callers. Error lines never leave the parser.
encode(Parts) ->
    [<<"*">>, integer_to_binary(length(Parts)), <<"\r\n">>,
     [[<<"$">>, integer_to_binary(byte_size(Part)), <<"\r\n">>, Part, <<"\r\n">>]
      || Part <- Parts]].

parse(Binary) when byte_size(Binary) =< ?MAX_FRAME -> parse(Binary, 0);
parse(_) -> error.

parse(_, Depth) when Depth > 16 -> error;
parse(<<>>, _) -> more;
parse(<<Type, Rest/binary>>, Depth) ->
    case binary:match(Rest, <<"\r\n">>) of
        {Index, 2} ->
            <<Line:Index/binary, "\r\n", Tail/binary>> = Rest,
            parse_line(Type, Line, Tail, Depth);
        nomatch when byte_size(Rest) =< 1024 -> more;
        nomatch -> error
    end.

parse_line($+, Line, Tail, _) -> {ok, {text, Line}, Tail};
parse_line($-, _, Tail, _) -> {ok, redis_error, Tail};
parse_line($:, Line, Tail, _) ->
    case number(Line) of
        error -> error;
        Int -> {ok, {number, Int}, Tail}
    end;
parse_line($$, Line, Tail, _) ->
    case number(Line) of
        -1 -> {ok, null, Tail};
        N when is_integer(N), N >= 0, N =< ?MAX_FRAME - 64 ->
            case Tail of
                <<Value:N/binary, "\r\n", Rest/binary>> -> {ok, {text, Value}, Rest};
                _ when byte_size(Tail) < N + 2 -> more;
                _ -> error
            end;
        _ -> error
    end;
parse_line($*, Line, Tail, Depth) ->
    case number(Line) of
        -1 -> {ok, null, Tail};
        N when is_integer(N), N >= 0, N =< ?MAX_ARRAY_ITEMS -> parse_items(N, Tail, Depth + 1, []);
        _ -> error
    end;
parse_line(_, _, _, _) -> error.

number(Line) when byte_size(Line) =< 20 ->
    try binary_to_integer(Line) catch error:badarg -> error end;
number(_) -> error.

parse_items(0, Tail, _, Acc) -> {ok, {items, lists:reverse(Acc)}, Tail};
parse_items(N, Tail, Depth, Acc) ->
    case parse(Tail, Depth) of
        {ok, Item, Rest} -> parse_items(N - 1, Rest, Depth, [Item | Acc]);
        Other -> Other
    end.

%% Incremental O(N) RESP2 parser preserving the same value model and bounds as parse/1.
%% State: {resp_parser, Phase, Stack, Depth, Bytes}
%%   Phase: start | {line, Type, Partial} | {bulk, Len, Need, AccRev}
%%   Stack: [{Remaining, ItemsRev}] with Depth = length(Stack) =< 16.
%%   Bytes: consumed bytes for the current top-level frame (bulk reserves Len + 2 up front).
parser_new() ->
    {resp_parser, start, [], 0, 0}.

parser_feed({resp_parser, Phase, Stack, Depth, Bytes}, Data) when is_binary(Data) ->
    case Phase of
        start ->
            step_start(Data, Stack, Depth, Bytes);
        {line, Type, Partial} ->
            feed_line(Type, Partial, Data, Stack, Depth, Bytes);
        {bulk, Len, Need, AccRev} ->
            feed_bulk(Len, Need, AccRev, Data, Stack, Depth, Bytes)
    end.

step_start(<<>>, Stack, Depth, Bytes) ->
    {more, {resp_parser, start, Stack, Depth, Bytes}};
step_start(<<Type, Rest/binary>>, Stack, Depth, Bytes) ->
    NextBytes = Bytes + 1,
    case NextBytes =< ?MAX_FRAME of
        true -> feed_line(Type, <<>>, Rest, Stack, Depth, NextBytes);
        false -> error
    end.

feed_line(Type, Partial, <<>>, Stack, Depth, Bytes) ->
    {more, {resp_parser, {line, Type, Partial}, Stack, Depth, Bytes}};
feed_line(Type, Partial, Data, Stack, Depth, Bytes) ->
    case find_crlf(Partial, Data) of
        {ok, Line, Rest, ConsumedLen} ->
            NewBytes = Bytes + ConsumedLen,
            case NewBytes =< ?MAX_FRAME of
                true -> step_line(Type, Line, Rest, Stack, Depth, NewBytes);
                false -> error
            end;
        nomatch ->
            TotalPartial = byte_size(Partial) + byte_size(Data),
            case TotalPartial =< 1024 andalso Bytes + TotalPartial =< ?MAX_FRAME of
                true ->
                    Merged = case Partial of
                        <<>> -> Data;
                        _ -> <<Partial/binary, Data/binary>>
                    end,
                    {more, {resp_parser, {line, Type, Merged}, Stack, Depth, Bytes}};
                false -> error
            end
    end.

find_crlf(<<>>, Data) ->
    case binary:match(Data, <<"\r\n">>) of
        {Index, 2} ->
            <<Line:Index/binary, "\r\n", Rest/binary>> = Data,
            {ok, Line, Rest, Index + 2};
        nomatch -> nomatch
    end;
find_crlf(Partial, Data) ->
    Size = byte_size(Partial),
    PrefixLen = Size - 1,
    case Partial of
        <<Prefix:PrefixLen/binary, $\r>> ->
            case Data of
                <<$\n, Rest/binary>> -> {ok, Prefix, Rest, Size + 1};
                _ -> find_crlf_in_data(Partial, Size, Data)
            end;
        _ ->
            find_crlf_in_data(Partial, Size, Data)
    end.

find_crlf_in_data(Partial, Size, Data) ->
    case binary:match(Data, <<"\r\n">>) of
        {Index, 2} ->
            <<Tail:Index/binary, "\r\n", Rest/binary>> = Data,
            {ok, <<Partial/binary, Tail/binary>>, Rest, Size + Index + 2};
        nomatch -> nomatch
    end.

step_line($+, Line, Rest, Stack, Depth, Bytes) ->
    finish_value({text, Line}, Rest, Stack, Depth, Bytes);
step_line($-, _, Rest, Stack, Depth, Bytes) ->
    finish_value(redis_error, Rest, Stack, Depth, Bytes);
step_line($:, Line, Rest, Stack, Depth, Bytes) ->
    case number(Line) of
        error -> error;
        Int -> finish_value({number, Int}, Rest, Stack, Depth, Bytes)
    end;
step_line($$, Line, Rest, Stack, Depth, Bytes) ->
    case number(Line) of
        -1 -> finish_value(null, Rest, Stack, Depth, Bytes);
        N when is_integer(N), N >= 0, N =< ?MAX_FRAME - 64 ->
            Need = N + 2,
            case Bytes + Need =< ?MAX_FRAME of
                true -> feed_bulk(N, Need, [], Rest, Stack, Depth, Bytes + Need);
                false -> error
            end;
        _ -> error
    end;
step_line($*, Line, Rest, Stack, Depth, Bytes) ->
    case number(Line) of
        -1 -> finish_value(null, Rest, Stack, Depth, Bytes);
        0 -> finish_value({items, []}, Rest, Stack, Depth, Bytes);
        N when is_integer(N), N > 0, N =< ?MAX_ARRAY_ITEMS ->
            case Depth < 16 of
                true -> step_start(Rest, [{N, []} | Stack], Depth + 1, Bytes);
                false -> error
            end;
        _ -> error
    end;
step_line(_, _, _, _, _, _) -> error.

feed_bulk(Len, Need, [], Data, Stack, Depth, Bytes) when byte_size(Data) >= Need ->
    case Data of
        <<Value:Len/binary, "\r\n", Rest/binary>> ->
            finish_value({text, Value}, Rest, Stack, Depth, Bytes);
        _ -> error
    end;
feed_bulk(Len, Need, AccRev, Data, Stack, Depth, Bytes) when byte_size(Data) >= Need ->
    <<Part:Need/binary, Rest/binary>> = Data,
    Full = iolist_to_binary(lists:reverse([Part | AccRev])),
    case Full of
        <<Value:Len/binary, "\r\n">> ->
            finish_value({text, Value}, Rest, Stack, Depth, Bytes);
        _ -> error
    end;
feed_bulk(Len, Need, AccRev, <<>>, Stack, Depth, Bytes) ->
    {more, {resp_parser, {bulk, Len, Need, AccRev}, Stack, Depth, Bytes}};
feed_bulk(Len, Need, AccRev, Data, Stack, Depth, Bytes) ->
    {more, {resp_parser, {bulk, Len, Need - byte_size(Data), [Data | AccRev]}, Stack, Depth, Bytes}}.

finish_value(Value, Rest, [], 0, _Bytes) ->
    {ok, Value, Rest, parser_new()};
finish_value(Value, Rest, [{1, ItemsRev} | Stack], Depth, Bytes) ->
    finish_value({items, lists:reverse([Value | ItemsRev])}, Rest, Stack, Depth - 1, Bytes);
finish_value(Value, Rest, [{Rem, ItemsRev} | Stack], Depth, Bytes) ->
    step_start(Rest, [{Rem - 1, [Value | ItemsRev]} | Stack], Depth, Bytes).
