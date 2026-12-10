-module(open_loop_local_fs).
-include_lib("kernel/include/file.hrl").
-export([list/2, read/3, write/5, delete/2, mkdir/2, probe/1, ephemeral_root/0]).

list(Root, Relative) ->
    Dir = path(Root, Relative),
    case file:list_dir(Dir) of
        {ok, Names} ->
            {ok, lists:filtermap(fun(Name) -> visible_entry(Dir, Relative, Name) end, Names)};
        {error, enoent} -> {ok, []};
        {error, Reason} -> failure(Reason)
    end.

visible_entry(Dir, Relative, Name) ->
    case cleanup_temp(Dir, Name) of
        true -> false;
        false -> entry(Dir, Relative, Name)
    end.

cleanup_temp(Dir, Name) ->
    case string:split(Name, ".tmp.", trailing) of
        [Name] -> false;
        [Target, Suffix] ->
            case length(Suffix) =:= 12 andalso
                 lists:all(fun(C) -> (C >= $0 andalso C =< $9) orelse
                                     (C >= $a andalso C =< $f) end, Suffix) of
                true ->
                    %% Use the writer's lock so concurrent actors cannot
                    %% remove a temp file before its atomic rename.
                    locked(filename:join(Dir, Target), fun() ->
                        file:delete(filename:join(Dir, Name))
                    end),
                    true;
                false -> true
            end
    end.

entry(Dir, Relative, Name) ->
    Key = <<Relative/binary, "/", (unicode:characters_to_binary(Name))/binary>>,
    case file:read_link_info(filename:join(Dir, Name), [{time, posix}]) of
        {ok, #file_info{type = Type, size = Size, mtime = Modified}}
          when Type =:= regular; Type =:= directory ->
            %% OTP stat has second-resolution timestamps. Same-size writes
            %% (including edits by other processes) must be validated by hash.
            {true, {entry, Key, Type =:= directory, Size, Modified * 1000, none}};
        _ -> false
    end.

read(Root, Relative, Previous) ->
    case file:read_file(path(Root, Relative)) of
        {ok, Bytes} ->
            Etag = etag(Bytes),
            case Previous of
                {some, Etag} -> {ok, none};
                _ -> {ok, {some, {stored_object, Bytes, Etag}}}
            end;
        {error, Reason} -> failure(Reason)
    end.

write(Root, Relative, Condition, Expected, Bytes) ->
    Path = path(Root, Relative),
    locked(Path, fun() ->
        case check(Path, Condition, Expected) of
            ok ->
                case open_loop_ffi:write_atomic(unicode:characters_to_binary(Path), Bytes) of
                    {ok, nil} -> {ok, etag(Bytes)};
                    {error, Reason} -> failure(Reason)
                end;
            Error -> Error
        end
    end).

check(_, <<"overwrite">>, _) -> ok;
check(Path, <<"match">>, Expected) ->
    case file:read_file(Path) of
        {ok, Bytes} ->
            case etag(Bytes) of
                Expected -> ok;
                _ -> {error, precondition_failed}
            end;
        {error, enoent} -> {error, precondition_failed};
        {error, Reason} -> failure(Reason)
    end;
check(Path, <<"create">>, _) ->
    case file:read_link_info(Path) of
        {error, enoent} -> ok;
        {ok, _} -> {error, precondition_failed};
        {error, Reason} -> failure(Reason)
    end.

delete(Root, Relative) ->
    Path = path(Root, Relative),
    locked(Path, fun() ->
        case file:delete(Path) of
            ok -> {ok, nil};
            {error, Reason} -> failure(Reason)
        end
    end).

mkdir(Root, Relative) ->
    Dir = path(Root, Relative),
    case filelib:ensure_path(Dir) of
        ok ->
            case file:list_dir(Dir) of
                {ok, Names} -> lists:foreach(fun(Name) -> cleanup_temp(Dir, Name) end, Names);
                {error, _} -> ok
            end,
            {ok, nil};
        {error, Reason} -> failure(Reason)
    end.

ephemeral_root() ->
    Owner = self(),
    Tmp = os:getenv("TMPDIR", "/tmp"),
    Root = unicode:characters_to_binary(
             filename:join(Tmp, "open-loop-workspaces-" ++
                           binary_to_list(open_loop_ffi:random_hex(16)))),
    spawn(fun() ->
        Ref = monitor(process, Owner),
        receive
            {'DOWN', Ref, process, Owner, _} ->
                open_loop_ffi:remove_dir_recursive(Root)
        end
    end),
    Root.

probe(Root) ->
    Key = <<".healthcheck.tmp.", (open_loop_ffi:random_hex(6))/binary>>,
    case write(Root, Key, <<"create">>, <<>>, <<"ok">>) of
        {ok, _} ->
            case delete(Root, Key) of
                {ok, nil} -> {ok, <<"local">>};
                Error -> Error
            end;
        Error -> Error
    end.

path(Root, Relative) ->
    filename:absname(filename:join(unicode:characters_to_list(Root),
                                   unicode:characters_to_list(Relative))).

%% All local writers (including unconditional writes and deletes) use the
%% same lock, so a CAS check and its rename are one operation in this node.
locked(Path, Fun) ->
    case global:trans({{?MODULE, Path}, self()}, Fun, [node()]) of
        aborted -> {error, {io_error, <<"local lock unavailable">>}};
        Result -> Result
    end.

etag(Bytes) -> binary:encode_hex(crypto:hash(sha256, Bytes), lowercase).

failure(enoent) -> {error, not_found};
failure(<<"enoent">>) -> {error, not_found};
failure(eacces) -> {error, permission_denied};
failure(<<"eacces">>) -> {error, permission_denied};
failure(eperm) -> {error, permission_denied};
failure(<<"eperm">>) -> {error, permission_denied};
failure(Reason) when is_binary(Reason) -> {error, {io_error, Reason}};
failure(Reason) -> {error, {io_error, atom_to_binary(Reason)}}.
