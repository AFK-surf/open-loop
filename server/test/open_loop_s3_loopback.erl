-module(open_loop_s3_loopback).
-export([start/1, stop/1, fail_next/3, fail_next_loop_get/3, requests/1, loop_requests/1, not_modified/1,
         native_smoke/2, native_broker_smoke/2]).

-define(ID, <<"fixture-access-key">>).
-define(SECRET, <<"fixture-secret-key">>).
-define(TOKEN, <<"fixture-session-token">>).
-define(REGION, <<"auto">>).

start(PageSize) ->
    Parent = self(),
    Pid = spawn_link(fun() ->
        {ok, Listener} = gen_tcp:listen(0, [binary, {packet, raw}, {active, false},
                                            {ip, {127, 0, 0, 1}}, {reuseaddr, true}]),
        {ok, Port} = inet:port(Listener),
        Parent ! {self(), Port},
        loop(Listener, PageSize, #{}, [], {0, 0, 0, 0, 0}, 0)
    end),
    receive
        {Pid, Port} -> {Pid, <<"http://127.0.0.1:", (integer_to_binary(Port))/binary>>}
    after 2000 -> error(loopback_start_timeout)
    end.

stop(Server) ->
    unlink(Server),
    exit(Server, shutdown),
    nil.

fail_next(Server, Count, Status) ->
    call(Server, {fail_next, lists:duplicate(Count, Status)}).

fail_next_loop_get(Server, Count, Status) ->
    call(Server, {fail_next, lists:duplicate(Count, {get_loop, Status})}).

requests(Server) -> call(Server, requests).
not_modified(Server) -> call(Server, not_modified).

loop_requests(Server) -> call(Server, loop_requests).

call(Server, Request) ->
    Ref = make_ref(),
    Server ! {self(), Ref, Request},
    receive {Ref, Value} -> Value after 2000 -> error(loopback_call_timeout) end.

loop(Listener, PageSize, Objects, Faults, {Count, Lists, Gets, Puts, Claims} = Counts, NotModified) ->
    receive
        {Caller, Ref, {fail_next, Statuses}} ->
            Caller ! {Ref, nil},
            loop(Listener, PageSize, Objects, Statuses, Counts, NotModified);
        {Caller, Ref, requests} ->
            Caller ! {Ref, Count},
            loop(Listener, PageSize, Objects, Faults, Counts, NotModified);
        {Caller, Ref, loop_requests} ->
            Caller ! {Ref, {Lists, Gets, Puts, Claims}},
            loop(Listener, PageSize, Objects, Faults, Counts, NotModified);
        {Caller, Ref, not_modified} ->
            Caller ! {Ref, NotModified},
            loop(Listener, PageSize, Objects, Faults, Counts, NotModified)
    after 0 ->
        case gen_tcp:accept(Listener, 20) of
            {ok, Socket} ->
                {Next, Rest, Kind, Status} = handle(Socket, PageSize, Objects, Faults),
                gen_tcp:close(Socket),
                Hits = case Status of 304 -> NotModified + 1; _ -> NotModified end,
                loop(Listener, PageSize, Next, Rest, count_request(Kind, Counts), Hits);
            {error, timeout} -> loop(Listener, PageSize, Objects, Faults, Counts, NotModified)
        end
    end.

handle(Socket, PageSize, Objects, Faults) ->
    try
        {Method, Target, Headers, Body} = request(Socket),
        {Path, Query} = verify(Method, Target, Headers, Body),
        case next_fault(Method, Path, Query, Objects, Faults) of
            {Status, Rest} ->
                reply(Socket, Method, Status, [], <<>>),
                {Objects, Rest, other, Status};
            none ->
                {Status, ResponseHeaders, ResponseBody, Next} =
                    route(Method, Path, Query, Headers, Body, PageSize, Objects),
                reply(Socket, Method, Status, ResponseHeaders, ResponseBody),
                {Next, Faults, request_kind(Method, Path, Query, Objects, Next), Status}
        end
    catch
        _:_ ->
            reply(Socket, <<"GET">>, 403, [], error_xml(<<"SignatureDoesNotMatch">>)),
            {Objects, Faults, other, 403}
    end.

next_fault(_, _, _, _, []) -> none;
next_fault(_, _, _, _, [Status | Rest]) when is_integer(Status) -> {Status, Rest};
next_fault(Method, Path, Query, Objects, [{Kind, Status} | Rest]) ->
    case request_kind(Method, Path, Query, Objects, Objects) of
        Kind -> {Status, Rest};
        _ -> none
    end.

request_kind(<<"GET">>, <<"/test-bucket">>, #{<<"list-type">> := <<"2">>, <<"prefix">> := Prefix}, _, _) ->
    case string:find(Prefix, <<"/loops/">>) of
        nomatch -> other;
        _ -> list_loops
    end;
request_kind(Method, Path, _, Before, After) ->
    case binary:match(Path, <<"/loops/">>) of
        nomatch -> other;
        _ when Method =:= <<"GET">> -> get_loop;
        _ when Method =:= <<"PUT">> ->
            case owner_only_change(Path, Before, After) of
                true -> claim_loop;
                false -> put_loop
            end;
        _ -> other
    end.

owner_only_change(<<"/test-bucket/", Key/binary>>, Before, After) ->
    case {maps:find(Key, Before), maps:find(Key, After)} of
        {{ok, {OldBody, _}}, {ok, {NewBody, _}}} when OldBody =/= NewBody ->
            try
                Old = json:decode(OldBody),
                New = json:decode(NewBody),
                maps:is_key(<<"_lease_owner">>, New)
                    andalso without_owner(Old) =:= without_owner(New)
            catch _:_ -> false
            end;
        _ -> false
    end.

without_owner(Root) ->
    Defaults = #{<<"_child_versions">> => #{}, <<"_effect_reservations">> => #{},
                 <<"_legacy_children_imported">> => false, <<"_version_fence">> => null},
    maps:merge(Defaults, maps:remove(<<"_lease_owner">>, Root)).

count_request(Kind, {Count, Lists, Gets, Puts, Claims}) ->
    case Kind of
        list_loops -> {Count + 1, Lists + 1, Gets, Puts, Claims};
        get_loop -> {Count + 1, Lists, Gets + 1, Puts, Claims};
        put_loop -> {Count + 1, Lists, Gets, Puts + 1, Claims};
        claim_loop -> {Count + 1, Lists, Gets, Puts + 1, Claims + 1};
        other -> {Count + 1, Lists, Gets, Puts, Claims}
    end.

request(Socket) ->
    {HeaderBytes, Buffered} = read_headers(Socket, <<>>),
    [RequestLine | Lines] = binary:split(HeaderBytes, <<"\r\n">>, [global]),
    [Method, Target, <<"HTTP/1.1">>] = binary:split(RequestLine, <<" ">>, [global]),
    Headers = maps:from_list([begin
        [Key, Value] = binary:split(Line, <<":">>),
        {string:lowercase(Key), string:trim(Value)}
    end || Line <- Lines]),
    Length = binary_to_integer(maps:get(<<"content-length">>, Headers, <<"0">>)),
    Body = case Length - byte_size(Buffered) of
        0 -> Buffered;
        Remaining ->
            {ok, Rest} = gen_tcp:recv(Socket, Remaining, 1000),
            <<Buffered/binary, Rest/binary>>
    end,
    {Method, Target, Headers, Body}.

read_headers(Socket, Bytes) ->
    case binary:split(Bytes, <<"\r\n\r\n">>) of
        [Headers, Buffered] -> {Headers, Buffered};
        [_] ->
            {ok, Chunk} = gen_tcp:recv(Socket, 0, 1000),
            read_headers(Socket, <<Bytes/binary, Chunk/binary>>)
    end.

%% Reconstruct SigV4 using the actual request line and headers, OTP's URL
%% encoding, and raw crypto. No calls to the production signer or S3 client.
verify(Method, Target, Headers, Body) ->
    #{<<"authorization">> := Auth, <<"x-amz-date">> := Date,
      <<"x-amz-content-sha256">> := Hash, <<"x-amz-security-token">> := ?TOKEN} = Headers,
    Hash = digest(sha256, Body),
    <<"AWS4-HMAC-SHA256 Credential=", Fields/binary>> = Auth,
    [Credential, <<"SignedHeaders=", Signed/binary>>, <<"Signature=", Signature/binary>>] =
        binary:split(Fields, <<", ">>, [global]),
    [?ID, Day, ?REGION, <<"s3">>, <<"aws4_request">>] =
        binary:split(Credential, <<"/">>, [global]),
    <<Day:8/binary, _/binary>> = Date,
    Names = binary:split(Signed, <<";">>, [global]),
    Names = lists:usort(Names),
    Mandatory = [<<"host">>, <<"x-amz-content-sha256">>, <<"x-amz-date">>,
                 <<"x-amz-security-token">>]
        ++ [Condition || Condition <- [<<"if-match">>, <<"if-none-match">>],
                         maps:is_key(Condition, Headers)],
    true = lists:all(fun(Name) -> lists:member(Name, Names) end, Mandatory),
    HeaderLines = [[Name, $:, trim_header(maps:get(Name, Headers)), $\n] || Name <- Names],
    {Path, Query} = case binary:split(Target, <<"?">>) of
        [Path0, Query0] -> {Path0, Query0};
        [Path0] -> {Path0, <<>>}
    end,
    PlainPath = uri_string:unquote(Path),
    Path = uri_string:quote(PlainPath, "/"),
    Pairs = query_pairs(Query),
    Encoded = lists:sort([{uri_string:quote(K), uri_string:quote(V)} || {K, V} <- Pairs]),
    CanonicalQuery = iolist_to_binary(lists:join($&, [[K, $=, V] || {K, V} <- Encoded])),
    Canonical = lists:join($\n, [Method, Path, CanonicalQuery, HeaderLines, Signed, Hash]),
    Scope = [Day, $/, ?REGION, "/s3/aws4_request"],
    ToSign = lists:join($\n, ["AWS4-HMAC-SHA256", Date, Scope, digest(sha256, Canonical)]),
    Key = lists:foldl(fun(Data, K) -> crypto:mac(hmac, sha256, K, Data) end,
                      <<"AWS4", ?SECRET/binary>>, [Day, ?REGION, <<"s3">>, <<"aws4_request">>]),
    Expected = binary:encode_hex(crypto:mac(hmac, sha256, Key, ToSign), lowercase),
    true = crypto:hash_equals(Signature, Expected),
    {PlainPath, maps:from_list(Pairs)}.

trim_header(Value) ->
    re:replace(string:trim(Value), "[ \t]+", " ", [global, {return, binary}]).

query_pairs(<<>>) -> [];
query_pairs(Query) ->
    [begin
         [K, V] = binary:split(Field, <<"=">>),
         {uri_string:unquote(K), uri_string:unquote(V)}
     end || Field <- binary:split(Query, <<"&">>, [global])].

route(<<"GET">>, <<"/test-bucket">>, #{<<"list-type">> := <<"2">>} = Query,
      _, _, PageSize, Objects) ->
    {200, [{<<"content-type">>, <<"application/xml">>}], list_xml(Query, PageSize, Objects), Objects};
route(Method, <<"/test-bucket/", Key/binary>>, _, Headers, Body, _, Objects) ->
    object(Method, Key, maps:find(Key, Objects), Headers, Body, Objects);
route(_, _, _, _, _, _, Objects) ->
    {404, [], error_xml(<<"NoSuchBucket">>), Objects}.

object(Method, _, Existing, Headers, _, Objects) when Method =:= <<"GET">>; Method =:= <<"HEAD">> ->
    Previous = maps:get(<<"if-none-match">>, Headers, none),
    case Existing of
        {ok, {_, Previous}} -> {304, [{<<"etag">>, Previous}], <<>>, Objects};
        {ok, {Bytes, Etag}} -> {200, [{<<"etag">>, Etag}], Bytes, Objects};
        error -> {404, [], error_xml(<<"NoSuchKey">>), Objects}
    end;
object(<<"PUT">>, Key, Existing, Headers, Body, Objects) ->
    Match = maps:get(<<"if-match">>, Headers, none),
    NoneMatch = maps:get(<<"if-none-match">>, Headers, none),
    Matches = case {Match, Existing} of
        {none, _} -> true;
        {ExistingEtag, {ok, {_, ExistingEtag}}} -> true;
        _ -> false
    end,
    case Matches andalso (NoneMatch =/= <<"*">> orelse Existing =:= error) of
        true ->
            Etag = <<$", (digest(md5, Body))/binary, $">>,
            {200, [{<<"etag">>, Etag}], <<>>, maps:put(Key, {Body, Etag}, Objects)};
        false -> {412, [], error_xml(<<"PreconditionFailed">>), Objects}
    end;
object(<<"DELETE">>, Key, _, _, _, Objects) ->
    {204, [], <<>>, maps:remove(Key, Objects)}.

list_xml(Query, PageSize, Objects) ->
    Prefix = maps:get(<<"prefix">>, Query, <<>>),
    Delimiter = maps:get(<<"delimiter">>, Query, <<>>),
    Max = binary_to_integer(maps:get(<<"max-keys">>, Query, <<"1000">>)),
    Offset = case maps:get(<<"continuation-token">>, Query, undefined) of
        undefined -> 0;
        <<Number/binary>> ->
            [<<"cursor">>, Count] = binary:split(Number, <<"+/=">>),
            binary_to_integer(Count)
    end,
    EntryMap = maps:fold(fun(Key, {Body, Etag}, Acc) ->
        Size = byte_size(Prefix),
        case Key of
            <<Prefix:Size/binary, Rest/binary>> ->
                case Delimiter =/= <<>> andalso binary:split(Rest, Delimiter) of
                    [Dir, _] -> maps:put(<<Prefix/binary, Dir/binary, Delimiter/binary>>, directory, Acc);
                    _ -> maps:put(Key, {byte_size(Body), Etag}, Acc)
                end;
            _ -> Acc
        end
    end, #{}, Objects),
    Entries = lists:sort(maps:to_list(EntryMap)),
    Page = lists:sublist(Entries, Offset + 1, min(Max, PageSize)),
    Next = Offset + length(Page),
    Pagination = case Next < length(Entries) of
        true -> ["<IsTruncated>true</IsTruncated>",
                 "<NextContinuationToken>cursor+/=", integer_to_binary(Next),
                 "</NextContinuationToken>"];
        false -> "<IsTruncated>false</IsTruncated>"
    end,
    {Encoding, Encode} = case maps:get(<<"encoding-type">>, Query, none) of
        <<"url">> -> {"<EncodingType>url</EncodingType>", fun form_encode_key/1};
        _ -> {<<>>, fun escape/1}
    end,
    ["<ListBucketResult>", Encoding, Pagination, [entry_xml(Encode(Key), Type)
      || {Key, Type} <- Page], "</ListBucketResult>"].

form_encode_key(Name) ->
    binary:replace(uri_string:quote(Name, "/"), <<"%20">>, <<"+">>, [global]).

entry_xml(Key, directory) -> ["<CommonPrefixes><Prefix>", Key, "</Prefix></CommonPrefixes>"];
entry_xml(Key, {Size, Etag}) ->
    ["<Contents><Key>", Key, "</Key><Size>", integer_to_binary(Size),
     "</Size><ETag>", escape(Etag),
     "</ETag><LastModified>2026-01-02T03:04:05.123Z</LastModified></Contents>"].

escape(Value) ->
    lists:foldl(fun({From, To}, Acc) -> binary:replace(Acc, From, To, [global]) end,
                Value, [{<<"&">>, <<"&amp;">>}, {<<"<">>, <<"&lt;">>}, {<<">">>, <<"&gt;">>}]).

error_xml(Code) -> ["<Error><Code>", Code, "</Code><Message>fixture error</Message></Error>"].

reply(Socket, Method, Status, Headers, Body) ->
    gen_tcp:send(Socket, [
        "HTTP/1.1 ", integer_to_list(Status), " S3\r\nconnection: close\r\ncontent-length: ",
        integer_to_list(iolist_size(Body)), "\r\n",
        [[Key, ": ", Value, "\r\n"] || {Key, Value} <- Headers],
        "\r\n", case Method of <<"HEAD">> -> <<>>; _ -> Body end
    ]).

digest(Type, Bytes) -> binary:encode_hex(crypto:hash(Type, Bytes), lowercase).

native_smoke(Bin, Directory) ->
    {ok, _} = application:ensure_all_started(inets),
    {Server, Endpoint} = start(1),
    Env = native_storage_env(Endpoint, Directory),
    try
        Bad = lists:keyreplace("OPEN_LOOP_S3_SECRET_ACCESS_KEY", 1, Env,
                               {"OPEN_LOOP_S3_SECRET_ACCESS_KEY", "incorrect-secret"}),
        verify_bad_credentials(Bin, Directory, Bad),
        {First, FirstUrl} = start_native(Bin, Directory, Env),
        try
            {ok, 201, Created} = web_request(post, FirstUrl ++ "/api/v1/loops",
                "{\"name\":\"Native S3\",\"repo\":\"acme/demo\",\"metric_name\":\"ms\","
                "\"baseline_value\":100,\"target_value\":50}"),
            [_, Id] = string:split(Created, <<"\"id\":\"">>),
            [LoopId | _] = binary:split(Id, <<"\"">>),
            {Second, SecondUrl} = start_native(Bin, Directory, Env),
            try
                Before = not_modified(Server),
                {ok, 200, Record} = web_request(get, SecondUrl ++ "/api/v1/loops/" ++ binary_to_list(LoopId), ""),
                true = not_modified(Server) =:= Before + 1,
                {_, _} = binary:match(Record, <<"\"name\":\"Native S3\"">>),
                false = filelib:is_dir(Directory ++ "/must-not-exist"),
                io:format("smoke-beamc: S3 fail-fast, readiness and shared native persistence ok~n")
            after stop_native(Second)
            end
        after stop_native(First)
        end
    after stop(Server)
    end.

native_storage_env(Endpoint, Directory) ->
    [{"OPEN_LOOP_STORAGE", "s3://test-bucket/native"},
           {"OPEN_LOOP_S3_ENDPOINT", binary_to_list(Endpoint)},
           {"OPEN_LOOP_S3_ACCESS_KEY_ID", binary_to_list(?ID)},
           {"OPEN_LOOP_S3_SECRET_ACCESS_KEY", binary_to_list(?SECRET)},
           {"OPEN_LOOP_S3_SESSION_TOKEN", binary_to_list(?TOKEN)},
           {"OPEN_LOOP_DATA_DIR", Directory ++ "/must-not-exist"}].

native_broker_smoke(Bin, Directory) ->
    {Server, Endpoint} = start(1),
    {Redis, RedisPort} = open_loop_redis_mock:start([<<"fixture">>, <<"fixture:password">>]),
    Env = [{"OPEN_LOOP_REDIS_PREFIX", "native-smoke"} | native_storage_env(Endpoint, Directory)],
    RedisAddress = "127.0.0.1:" ++ integer_to_list(RedisPort) ++ "/2",
    try
        invalid_redis_start(Bin, Directory, Env, "invalid://fixture:rejected-redis-password@" ++ RedisAddress,
                            <<"invalid OPEN_LOOP_REDIS_URL">>),
        invalid_redis_start(Bin, Directory, Env, "redis://fixture:rejected-redis-password@" ++ RedisAddress,
                            <<"Redis startup connection or authentication failed">>),
        RedisUrl = "redis://fixture:fixture%3Apassword@" ++ RedisAddress,
        SharedEnv = [{"OPEN_LOOP_REDIS_URL", RedisUrl} | Env],
        {First, FirstUrl} = start_native(Bin, Directory, SharedEnv),
        try
            {Second, SecondUrl} = start_native(Bin, Directory, SharedEnv),
            try
                native_broker_roundtrip(FirstUrl, SecondUrl, RedisUrl),
                false = filelib:is_dir(Directory ++ "/must-not-exist"),
                io:format("smoke-beamc: Redis fail-fast, dual-native SSE, lease and durable progress after FLUSHALL ok~n")
            after stop_native(Second)
            end
        after stop_native(First)
        end
    after
        open_loop_redis_mock:stop(Redis),
        stop(Server)
    end.

invalid_redis_start(Bin, Directory, Env, Url, Expected) ->
    {Port, _} = spawn_native(Bin, Directory, [{"OPEN_LOOP_REDIS_URL", Url} | Env]),
    {1, Log} = native_exit(Port, <<>>),
    {_, _} = binary:match(Log, Expected),
    nomatch = binary:match(Log, <<"rejected-redis-password">>).

native_broker_roundtrip(First, Second, RedisUrl) ->
    native_broker_ready(First),
    native_broker_ready(Second),
    {ok, 201, WorkspaceBody} = web_request(post, First ++ "/api/v1/workspaces",
                                          "{\"name\":\"Shared Native Workspace\"}"),
    #{<<"workspace">> := #{<<"id">> := WorkspaceId}} = json:decode(WorkspaceBody),
    Stream = sse_connect(Second, WorkspaceId),
    try
        Payload = json:encode(#{<<"workspace_id">> => WorkspaceId,
                                <<"name">> => <<"Native Redis Loop">>,
                                <<"repo">> => <<"acme/demo">>,
                                <<"metric_name">> => <<"ms">>,
                                <<"baseline_value">> => 100, <<"target_value">> => 50,
                                <<"cadence_seconds">> => 1}),
        {ok, 201, Created} = web_request(post, First ++ "/api/v1/loops", Payload),
        #{<<"loop">> := #{<<"id">> := LoopId}} = json:decode(Created),
        Event = read_until(Stream, LoopId, <<>>),
        {_, _} = binary:match(Event, <<"event: loop.created">>),
        Path = "/api/v1/loops/" ++ binary_to_list(LoopId),
        #{<<"last_prompt_at_ms">> := PromptAt} =
            await_native_loop(First ++ Path, fun(Loop) ->
                is_integer(maps:get(<<"last_prompt_at_ms">>, Loop, null))
            end, 100),
        _ = await_native_lease(RedisUrl, LoopId, null),
        {ok, 201, _} = web_request(post, Second ++ Path ++ "/signals",
            json:encode(#{<<"summary">> => <<"Native observation">>, <<"metric_value">> => 90})),
        {ok, 200, Signals} = web_request(get, First ++ Path ++ "/signals", ""),
        {_, _} = binary:match(Signals, <<"Native observation">>),
        ActiveLease = await_native_lease(RedisUrl, LoopId, null),
        ok = flush_redis(RedisUrl),
        _ = await_native_lease(RedisUrl, LoopId, ActiveLease),
        {ok, 200, _} = web_request(post, First ++ Path ++ "/advance", ""),
        #{<<"current_value">> := 90, <<"last_prompt_at_ms">> := PromptAt} =
            await_native_loop(Second ++ Path, fun(_) -> true end, 1),
        {ok, 200, Signals} = web_request(get, Second ++ Path ++ "/signals", ""),
        lists:foreach(fun(Url) ->
            native_broker_ready(Url),
            {ok, 200, Record} = web_request(get, Url ++ "/api/v1/loops/" ++ binary_to_list(LoopId), ""),
            #{<<"loop">> := #{<<"id">> := LoopId}} = json:decode(Record),
            {ok, 200, Workspaces} = web_request(get, Url ++ "/api/v1/workspaces", ""),
            {_, _} = binary:match(Workspaces, WorkspaceId)
        end, [First, Second])
    after gen_tcp:close(Stream)
    end.

await_native_loop(_, _, 0) -> error(native_loop_progress_timeout);
await_native_loop(Url, Matches, Left) ->
    case web_request(get, Url, "") of
        {ok, 200, Body} ->
            #{<<"loop">> := Loop} = json:decode(Body),
            case Matches(Loop) of
                true -> Loop;
                false -> timer:sleep(50), await_native_loop(Url, Matches, Left - 1)
            end;
        _ -> timer:sleep(50), await_native_loop(Url, Matches, Left - 1)
    end.

await_native_lease(Url, LoopId, Previous) ->
    {ok, Config} = open_loop_redis_ffi:parse_url(list_to_binary(Url)),
    {ok, {started, _, Client}} = open_loop_redis_ffi:start(Config, false),
    try await_native_lease(Client, <<"native-smoke:lease:loop:", LoopId/binary>>, Previous, 150)
    after open_loop_redis_ffi:stop(Client)
    end.

await_native_lease(_, _, _, 0) -> error(native_loop_lease_timeout);
await_native_lease(Client, Key, Previous, Left) ->
    case open_loop_redis_ffi:command(Client, [<<"GET">>, Key]) of
        {ok, {text, Token}} when Token =/= Previous -> Token;
        _ -> timer:sleep(50), await_native_lease(Client, Key, Previous, Left - 1)
    end.

flush_redis(Url) ->
    {ok, Config} = open_loop_redis_ffi:parse_url(list_to_binary(Url)),
    {ok, {started, _, Client}} = open_loop_redis_ffi:start(Config, false),
    try
        Key = <<"native-smoke:ephemeral">>,
        {ok, {text, <<"OK">>}} = open_loop_redis_ffi:command(Client, [<<"SET">>, Key, <<"temporary">>, <<"EX">>, <<"300">>]),
        {ok, {text, <<"OK">>}} = open_loop_redis_ffi:command(Client, [<<"FLUSHALL">>]),
        {ok, null} = open_loop_redis_ffi:command(Client, [<<"GET">>, Key]),
        ok
    after open_loop_redis_ffi:stop(Client)
    end.

native_broker_ready(Url) ->
    {ok, 200, Body} = web_request(get, Url ++ "/readyz", ""),
    #{<<"storage_mode">> := <<"s3">>, <<"broker_mode">> := <<"redis">>,
      <<"broker_healthy">> := true} = json:decode(Body),
    ok.

sse_connect(Url, Workspace) ->
    #{port := Port} = uri_string:parse(Url),
    {ok, Socket} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, false}], 1000),
    ok = gen_tcp:send(Socket, ["GET /api/v1/events?workspace=", Workspace,
                               " HTTP/1.1\r\nHost: 127.0.0.1\r\nAccept: text/event-stream\r\n\r\n"]),
    Head = read_until(Socket, <<": keepalive">>, <<>>),
    {_, _} = binary:match(Head, <<" 200 ">>),
    Socket.

read_until(Socket, Needle, Data) ->
    case binary:match(Data, Needle) of
        nomatch ->
            {ok, Chunk} = gen_tcp:recv(Socket, 0, 2000),
            read_until(Socket, Needle, <<Data/binary, Chunk/binary>>);
        _ -> Data
    end.

verify_bad_credentials(Bin, Directory, Env) ->
    {Port, _} = spawn_native(Bin, Directory, Env),
    {1, Log} = native_exit(Port, <<>>),
    {_, _} = binary:match(Log, <<"S3 storage startup check failed">>),
    nomatch = binary:match(Log, <<"incorrect-secret">>).

native_exit(Port, Acc) ->
    receive
        {Port, {data, Data}} -> native_exit(Port, <<Acc/binary, Data/binary>>);
        {Port, {exit_status, Exit}} -> {Exit, Acc}
    after 5000 ->
        case erlang:port_info(Port, os_pid) of
            {os_pid, Pid} -> os:cmd("kill -KILL " ++ integer_to_list(Pid));
            undefined -> ok
        end,
        error(native_exit_timeout)
    end.

spawn_native(Bin, Directory, Env) ->
    {ok, Socket} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Socket),
    ok = gen_tcp:close(Socket),
    PortString = integer_to_list(Port),
    RedisEnv = case lists:keymember("OPEN_LOOP_REDIS_URL", 1, Env) of
        true -> Env;
        false -> [{"OPEN_LOOP_REDIS_URL", false} | Env]
    end,
    Proc = open_port({spawn_executable, Bin}, [binary, exit_status, stderr_to_stdout,
        {args, ["serve"]}, {cd, Directory}, {env, [{"OPEN_LOOP_PORT", PortString} | RedisEnv]}]),
    {Proc, "http://127.0.0.1:" ++ PortString}.

start_native(Bin, Directory, Env) ->
    {Proc, Url} = spawn_native(Bin, Directory, Env),
    try
        ok = await_ready(Proc, Url, 150, <<>>),
        {Proc, Url}
    catch
        Class:Reason:Stack ->
            stop_native(Proc),
            erlang:raise(Class, Reason, Stack)
    end.

await_ready(_, _, 0, Log) -> error({native_s3_readiness_timeout, Log});
await_ready(Port, Url, Left, Log) ->
    receive
        {Port, {exit_status, Exit}} -> error({native_s3_exited, Exit, binary_to_list(Log)});
        {Port, {data, Data}} -> await_ready(Port, Url, Left, <<Log/binary, Data/binary>>)
    after 20 ->
        case web_request(get, Url ++ "/readyz", "") of
            {ok, 200, Body} ->
                {_, _} = binary:match(Body, <<"\"storage_mode\":\"s3\"">>),
                ok;
            _ -> await_ready(Port, Url, Left - 1, Log)
        end
    end.

web_request(get, Url, _) ->
    web_response(httpc:request(get, {Url, []}, [{timeout, 500}], [{body_format, binary}]));
web_request(post, Url, Body) ->
    web_response(httpc:request(post, {Url, [], "application/json", Body},
                               [{timeout, 1500}], [{body_format, binary}])).

web_response({ok, {{_, Status, _}, _, Body}}) -> {ok, Status, Body};
web_response(Error) -> Error.

stop_native(Port) ->
    case erlang:port_info(Port, os_pid) of
        {os_pid, Pid} ->
            os:cmd("kill -TERM " ++ integer_to_list(Pid)),
            _ = native_exit(Port, <<>>),
            ok;
        undefined -> ok
    end.
