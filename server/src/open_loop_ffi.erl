-module(open_loop_ffi).
-export([
    plain_arguments/0,
    version/0,
    web_asset/1,
    now_ms/0,
    random_hex/1,
    ensure_dir/1,
    read_file/1,
    write_atomic/2,
    list_json_files/1,
    delete_file/1,
    remove_dir_recursive/1,
    chmod_exec/1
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

chmod_exec(Path) ->
    case file:change_mode(unicode:characters_to_list(Path), 8#755) of
        ok -> {ok, nil};
        {error, Reason} -> {error, iolist_to_binary(io_lib:format("~p", [Reason]))}
    end.

web_asset(<<"/", Path/binary>>) ->
    Segments = binary:split(Path, <<"/">>, [global]),
    case lists:any(fun(S) -> lists:member(S, [<<>>, <<".">>, <<"..">>]) end, Segments) of
        true -> {error, nil};
        false ->
            case file:read_file(filename:join([code:priv_dir(open_loop) | Segments])) of
                {ok, Bytes} ->
                    Hash = binary:encode_hex(crypto:hash(sha256, Bytes), lowercase),
                    ETag = <<$", (binary:part(Hash, 0, 32))/binary, $">>,
                    {ok, {content_type(filename:extension(Path)), ETag, cache_control(Path), Bytes}};
                {error, _} ->
                    {error, nil}
            end
    end;
web_asset(_) ->
    {error, nil}.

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
