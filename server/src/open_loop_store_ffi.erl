-module(open_loop_store_ffi).
-export([new/1, probe/3, skipped/1, set_skipped/2, mark_scan_failed/1]).

new(Skipped) ->
    Table = ets:new(?MODULE, [public, set]),
    ets:insert(Table, {skipped, Skipped}),
    Table.

probe(Table, Ttl, Check) ->
    case cached_probe(Table, Ttl) of
        {ok, Writable} -> Writable;
        expired ->
            global:trans({{?MODULE, Table}, self()}, fun() ->
                case cached_probe(Table, Ttl) of
                    {ok, Writable} -> Writable;
                    expired ->
                        Writable = Check(),
                        ets:insert(Table, {probe, erlang:monotonic_time(millisecond), Writable}),
                        Writable
                end
            end, [node()])
    end.

cached_probe(Table, Ttl) ->
    Now = erlang:monotonic_time(millisecond),
    case ets:lookup(Table, probe) of
        [{probe, At, Writable}] when Now - At < Ttl -> {ok, Writable};
        _ -> expired
    end.

skipped(Table) -> ets:lookup_element(Table, skipped, 2).

set_skipped(Table, Count) ->
    ets:insert(Table, {skipped, Count}),
    nil.

mark_scan_failed(Table) ->
    ets:select_replace(Table, [{{skipped, 0}, [], [{{skipped, 1}}]}]),
    nil.
