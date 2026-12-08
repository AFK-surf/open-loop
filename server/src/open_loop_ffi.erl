-module(open_loop_ffi).
-export([
    plain_arguments/0,
    version/0,
    web_asset/2,
    web_asset_from_dir/3,
    now_ms/0,
    random_hex/1,
    ensure_dir/1,
    read_file/1,
    write_atomic/2,
    list_json_files/1,
    delete_file/1,
    remove_dir_recursive/1,
    safe_call/2
]).

plain_arguments() ->
    [unicode:characters_to_binary(A) || A <- init:get_plain_arguments()].

version() ->
    case application:get_key(open_loop, vsn) of
        {ok, Vsn} ->
            unicode:characters_to_binary([$v | Vsn]);
        undefined ->
            ok = application:load(open_loop),
            version()
    end.

now_ms() ->
    erlang:system_time(millisecond).

random_hex(Bytes) ->
    binary:encode_hex(crypto:strong_rand_bytes(Bytes), lowercase).

ensure_dir(Dir) ->
    case filelib:ensure_path(unicode:characters_to_list(Dir)) of
        ok -> {ok, nil};
        {error, Reason} -> {error, iolist_to_binary(io_lib:format("~p", [Reason]))}
    end.

read_file(Path) ->
    case file:read_file(unicode:characters_to_list(Path)) of
        {ok, Bin} -> {ok, Bin};
        {error, enoent} -> {error, not_found};
        {error, Reason} -> {error, {io_error, iolist_to_binary(io_lib:format("~p", [Reason]))}}
    end.

write_atomic(Path, Content) ->
    PathStr = unicode:characters_to_list(Path),
    Dir = filename:dirname(PathStr),
    case filelib:ensure_path(Dir) of
        ok ->
            Suffix = binary_to_list(binary:encode_hex(crypto:strong_rand_bytes(6), lowercase)),
            Tmp = PathStr ++ ".tmp." ++ Suffix,
            case write_and_sync(Tmp, Content) of
                ok ->
                    case file:rename(Tmp, PathStr) of
                        ok -> {ok, nil};
                        {error, Reason} ->
                            _ = file:delete(Tmp),
                            {error, iolist_to_binary(io_lib:format("~p", [Reason]))}
                    end;
                {error, Reason} ->
                    _ = file:delete(Tmp),
                    {error, iolist_to_binary(io_lib:format("~p", [Reason]))}
            end;
        {error, Reason} ->
            {error, iolist_to_binary(io_lib:format("~p", [Reason]))}
    end.

write_and_sync(Tmp, Content) ->
    case file:open(Tmp, [write, binary, raw]) of
        {ok, Fd} ->
            Res = case file:write(Fd, Content) of
                ok -> file:sync(Fd);
                Err -> Err
            end,
            _ = file:close(Fd),
            Res;
        Err ->
            Err
    end.

list_json_files(Dir) ->
    DirStr = unicode:characters_to_list(Dir),
    case file:list_dir(DirStr) of
        {ok, Entries} ->
            Jsons = [unicode:characters_to_binary(E) || E <- lists:sort(Entries),
                     filename:extension(E) =:= ".json"],
            {ok, Jsons};
        {error, enoent} ->
            {ok, []};
        {error, Reason} ->
            {error, iolist_to_binary(io_lib:format("~p", [Reason]))}
    end.

delete_file(Path) ->
    case file:delete(unicode:characters_to_list(Path)) of
        ok -> {ok, nil};
        {error, enoent} -> {ok, nil};
        {error, Reason} -> {error, iolist_to_binary(io_lib:format("~p", [Reason]))}
    end.

remove_dir_recursive(Dir) ->
    case file:del_dir_r(unicode:characters_to_list(Dir)) of
        ok -> {ok, nil};
        {error, enoent} -> {ok, nil};
        {error, Reason} -> {error, iolist_to_binary(io_lib:format("~p", [Reason]))}
    end.

safe_call(Fun, OnErr) ->
    try
        Fun()
    catch
        Class:Reason ->
            OnErr(iolist_to_binary(io_lib:format("~p:~p", [Class, Reason])))
    end.

web_asset(Path, AcceptEncoding) ->
    web_asset_from_dir(code:priv_dir(open_loop), Path, AcceptEncoding, true).

web_asset_from_dir(BaseDir, Path, AcceptEncoding) ->
    web_asset_from_dir(unicode:characters_to_list(BaseDir), Path, AcceptEncoding, false).

web_asset_from_dir(BaseDir, <<"/", Path/binary>>, AcceptEncoding, UseCache) ->
    Segments = binary:split(Path, <<"/">>, [global]),
    case is_blocked_asset_path(Path, Segments) of
        true -> {error, not_found};
        false ->
            Candidates = preferred_encodings(AcceptEncoding),
            case resolve_encoded_asset(BaseDir, Path, Segments, Candidates, UseCache) of
                {ok, Asset} -> {ok, Asset};
                {error, nil} ->
                    Joined = unicode:characters_to_binary(filename:join([BaseDir | Segments])),
                    case filelib:is_regular(Joined) of
                        true -> {error, not_acceptable};
                        false -> {error, not_found}
                    end
            end
    end;
web_asset_from_dir(_, _, _, _) ->
    {error, not_found}.

is_blocked_asset_path(Path, Segments) ->
    Ext = string:lowercase(filename:extension(Path)),
    Ext =:= <<".br">> orelse Ext =:= <<".gz">> orelse
        lists:any(
            fun
                (<<>>) -> true;
                (<<".", _/binary>>) -> true;
                (_) -> false
            end,
            Segments
        ).

preferred_encodings(AcceptEncoding) when is_binary(AcceptEncoding) ->
    case string:trim(AcceptEncoding) of
        <<>> ->
            [<<>>];
        NonEmpty ->
            {BrOpt, GzOpt, IdOpt, StarOpt} = parse_accept_encoding(NonEmpty),
            StarQ = option_q(StarOpt, 0.0),
            BrQ = option_q(BrOpt, StarQ),
            GzQ = option_q(GzOpt, StarQ),
            {ExplicitId, FallbackId} = case {IdOpt, StarOpt} of
                {{set, Q}, _} -> {[{<<>>, Q, 3}], []};
                {unset, {set, SQ}} -> {[{<<>>, SQ, 3}], []};
                {unset, unset} -> {[], [<<>>]}
            end,
            Ranked = lists:sort(
                fun({_, Q1, P1}, {_, Q2, P2}) ->
                    if
                        Q1 > Q2 -> true;
                        Q1 < Q2 -> false;
                        true -> P1 < P2
                    end
                end,
                [Item || Item = {_, Q, _} <- [{<<"br">>, BrQ, 1}, {<<"gzip">>, GzQ, 2}] ++ ExplicitId, Q > 0.0]
            ),
            [Enc || {Enc, _, _} <- Ranked] ++ FallbackId
    end;
preferred_encodings(_) ->
    [<<>>].

option_q({set, Q}, _Default) -> Q;
option_q(unset, Default) -> Default.

parse_accept_encoding(Header) ->
    Parts = binary:split(Header, <<",">>, [global]),
    lists:foldl(
        fun(Part, {BrOpt, GzOpt, IdOpt, StarOpt}) ->
            case parse_encoding_item(string:trim(Part)) of
                {<<"br">>, Q} -> {{set, Q}, GzOpt, IdOpt, StarOpt};
                {<<"gzip">>, Q} -> {BrOpt, {set, Q}, IdOpt, StarOpt};
                {<<"identity">>, Q} -> {BrOpt, GzOpt, {set, Q}, StarOpt};
                {<<"*">>, Q} -> {BrOpt, GzOpt, IdOpt, {set, Q}};
                _ -> {BrOpt, GzOpt, IdOpt, StarOpt}
            end
        end,
        {unset, unset, unset, unset},
        Parts
    ).

parse_encoding_item(<<>>) ->
    none;
parse_encoding_item(Item) ->
    [RawName | Params] = binary:split(Item, <<";">>, [global]),
    Name = string:lowercase(string:trim(RawName)),
    case parse_q_value(Params) of
        {ok, Q} -> {Name, Q};
        error -> {Name, 0.0}
    end.

parse_q_value([]) ->
    {ok, 1.0};
parse_q_value([Param | Rest]) ->
    case binary:split(string:trim(Param), <<"=">>) of
        [Key, Val] ->
            case string:lowercase(string:trim(Key)) of
                <<"q">> -> parse_q_float(string:trim(Val));
                _ -> parse_q_value(Rest)
            end;
        _ ->
            parse_q_value(Rest)
    end.

parse_q_float(<<"0">>) -> {ok, 0.0};
parse_q_float(<<"1">>) -> {ok, 1.0};
parse_q_float(Bin) ->
    Str = binary_to_list(Bin),
    case string:to_float(Str) of
        {F, ""} when F >= 0.0, F =< 1.0 -> {ok, F};
        _ ->
            case string:to_integer(Str) of
                {I, ""} when I =:= 0 -> {ok, 0.0};
                {I, ""} when I =:= 1 -> {ok, 1.0};
                _ -> error
            end
    end.

resolve_encoded_asset(_BaseDir, _Path, _Segments, [], _UseCache) ->
    {error, nil};
resolve_encoded_asset(BaseDir, Path, Segments, [Enc | Rest], UseCache) ->
    case load_encoded_asset(BaseDir, Path, Segments, Enc, UseCache) of
        {ok, Asset} -> {ok, Asset};
        {error, nil} -> resolve_encoded_asset(BaseDir, Path, Segments, Rest, UseCache)
    end.

load_encoded_asset(BaseDir, Path, Segments, Enc, true) ->
    Key = {open_loop_web_asset, BaseDir, Path, Enc},
    case persistent_term:get(Key, miss) of
        miss ->
            case read_encoded_asset(BaseDir, Path, Segments, Enc) of
                {ok, Asset} ->
                    persistent_term:put(Key, Asset),
                    {ok, Asset};
                {error, nil} ->
                    {error, nil}
            end;
        Asset ->
            {ok, Asset}
    end;
load_encoded_asset(BaseDir, Path, Segments, Enc, false) ->
    read_encoded_asset(BaseDir, Path, Segments, Enc).

read_encoded_asset(BaseDir, Path, Segments, Enc) ->
    Joined = unicode:characters_to_binary(filename:join([BaseDir | Segments])),
    case Enc =:= <<>> orelse filelib:is_regular(Joined) of
        false ->
            {error, nil};
        true ->
            FilePath = encoded_file_path(Joined, Enc),
            case file:read_file(FilePath) of
                {ok, Bytes} ->
                    Hash = binary:encode_hex(crypto:hash(sha256, Bytes), lowercase),
                    Prefix = binary:part(Hash, 0, 32),
                    Suffix = etag_suffix(Enc),
                    ETag = <<$", Prefix/binary, Suffix/binary, $">>,
                    {ok, {content_type(filename:extension(Path)), ETag, cache_control(Path), Enc, Bytes}};
                {error, _} ->
                    {error, nil}
            end
    end.

encoded_file_path(FilePath, <<"br">>) -> <<FilePath/binary, ".br">>;
encoded_file_path(FilePath, <<"gzip">>) -> <<FilePath/binary, ".gz">>;
encoded_file_path(FilePath, _) -> FilePath.

etag_suffix(<<"br">>) -> <<"-br">>;
etag_suffix(<<"gzip">>) -> <<"-gz">>;
etag_suffix(_) -> <<>>.

cache_control(<<"fonts/", _/binary>>) -> <<"public, max-age=31536000, immutable">>;
cache_control(_) -> <<"no-cache">>.

content_type(<<".html">>) -> <<"text/html; charset=utf-8">>;
content_type(<<".js">>) -> <<"text/javascript; charset=utf-8">>;
content_type(<<".mjs">>) -> <<"text/javascript; charset=utf-8">>;
content_type(<<".css">>) -> <<"text/css; charset=utf-8">>;
content_type(<<".wasm">>) -> <<"application/wasm">>;
content_type(<<".woff2">>) -> <<"font/woff2">>;
content_type(<<".json">>) -> <<"application/json">>;
content_type(<<".svg">>) -> <<"image/svg+xml">>;
content_type(<<".png">>) -> <<"image/png">>;
content_type(_) -> <<"application/octet-stream">>.
