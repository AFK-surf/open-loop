-module(storage_cache_test).
-export([cache_evicts_by_bytes_and_recency_test/0, cache_down_preserves_storage_test/0,
         same_key_io_is_independent_test/0, probe_serves_stale_while_refreshing_test/0]).

cache_evicts_by_bytes_and_recency_test() ->
    with_cache(1500, fun(Cache) ->
        Body = binary:copy(<<"a">>, 512),
        Object = {stored_object, Body, <<"tag">>},
        Unused = fun(_, _) -> error(unexpected_read) end,
        {ok, _} = write(Cache, <<"A">>, Object),
        timer:sleep(2),
        {ok, _} = write(Cache, <<"B">>, Object),
        timer:sleep(2),
        {ok, Object} = open_loop_storage_cache:read(Cache, <<"A">>, {some, <<"tag">>}, Unused),
        {ok, _} = write(Cache, <<"C">>, Object),
        {ok, Object} = open_loop_storage_cache:read(Cache, <<"A">>, {some, <<"tag">>}, Unused),
        {ok, Object} = open_loop_storage_cache:read(Cache, <<"C">>, {some, <<"tag">>}, Unused),
        Miss = fun(_, none) -> {error, not_found} end,
        {error, not_found} = open_loop_storage_cache:read(Cache, <<"B">>, {some, <<"tag">>}, Miss)
    end).

cache_down_preserves_storage_test() ->
    Name = storage_cache_restart_test,
    Cache = {Name, make_ref()},
    Object = {stored_object, <<"body">>, <<"tag">>},
    Read = fun(_, none) -> {ok, {some, Object}} end,
    {ok, _} = write(Cache, <<"k">>, Object),
    {ok, Object} = open_loop_storage_cache:read(Cache, <<"k">>, none, Read),
    {ok, Pid} = open_loop_storage_cache:start_link(Name, 1500),
    try
        {ok, Object} = open_loop_storage_cache:read(Cache, <<"k">>, none, Read),
        Unused = fun(_, _) -> error(unexpected_read) end,
        {ok, Object} = open_loop_storage_cache:read(Cache, <<"k">>, {some, <<"tag">>}, Unused)
    after gen_server:stop(Pid)
    end,
    {ok, nil} = open_loop_storage_cache:delete(Cache, <<"k">>, fun() -> {ok, nil} end).

same_key_io_is_independent_test() ->
    with_cache(1500, fun(Cache) ->
        Old = {stored_object, <<"old">>, <<"old-tag">>},
        New = {stored_object, <<"new">>, <<"new-tag">>},
        {ok, _} = write(Cache, <<"k">>, Old),
        Parent = self(),
        Slow = spawn_link(fun() ->
            Read = fun(_, {some, <<"old-tag">>}) ->
                Parent ! slow_get,
                receive release -> {ok, none} end
            end,
            Parent ! {slow_result, open_loop_storage_cache:read(Cache, <<"k">>, none, Read)}
        end),
        receive slow_get -> ok end,
        try
            {ok, _} = write(Cache, <<"k">>, New),
            Fresh = fun(_, {some, <<"new-tag">>}) -> {ok, none} end,
            {ok, New} = open_loop_storage_cache:read(Cache, <<"k">>, none, Fresh)
        after Slow ! release
        end,
        receive {slow_result, {ok, Old}} -> ok end
    end).

probe_serves_stale_while_refreshing_test() ->
    Table = open_loop_store_ffi:new(0),
    true = open_loop_store_ffi:probe(Table, 0, fun() -> true end),
    Parent = self(),
    Refresher = spawn_link(fun() ->
        Check = fun() ->
            Parent ! refreshing,
            receive release -> false end
        end,
        Parent ! {refreshed, open_loop_store_ffi:probe(Table, 0, Check)}
    end),
    receive refreshing -> ok end,
    try
        true = open_loop_store_ffi:probe(Table, 0, fun() -> error(duplicate_probe) end)
    after Refresher ! release
    end,
    receive {refreshed, false} -> ok end.

with_cache(Limit, Test) ->
    Name = storage_cache_test_table,
    {ok, Pid} = open_loop_storage_cache:start_link(Name, Limit),
    try Test({Name, make_ref()})
    after gen_server:stop(Pid)
    end.

write(Cache, Path, {stored_object, Body, Etag}) ->
    open_loop_storage_cache:write(Cache, Path, Body, fun() -> {ok, Etag} end).
