-module(open_loop_store_ffi).
-export([new/1, probe/3, skipped/1, set_skipped/2, mark_scan_failed/1]).

new(Skipped) ->
    Table = ets:new(?MODULE, [public, set]),
    ets:insert(Table, {skipped, Skipped}),
    Table.

probe(Table, Ttl, Check) ->
    case cached_probe(Table, Ttl) of
        {fresh, Writable} -> Writable;
        {stale, Writable} ->
            case claim_probe(Table) of
                false -> Writable;
                true ->
                    try
                        case cached_probe(Table, Ttl) of
                            {fresh, Latest} -> Latest;
                            {stale, _} ->
                                Latest = Check(),
                                ets:insert(Table, {probe, erlang:monotonic_time(millisecond), Latest}),
                                Latest
                        end
                    after ets:delete_object(Table, {probing, self()})
                    end
            end
    end.

claim_probe(Table) ->
    case ets:insert_new(Table, {probing, self()}) of
        true -> true;
        false ->
            case ets:lookup(Table, probing) of
                [{probing, Pid} = Probe] ->
                    case is_process_alive(Pid) of
                        true -> false;
                        false ->
                            ets:delete_object(Table, Probe),
                            ets:insert_new(Table, {probing, self()})
                    end;
                [] -> false
            end
    end.

cached_probe(Table, Ttl) ->
    Now = erlang:monotonic_time(millisecond),
    case ets:lookup(Table, probe) of
        [{probe, At, Writable}] when Now - At < Ttl -> {fresh, Writable};
        [{probe, _, Writable}] -> {stale, Writable};
        [] -> {stale, false}
    end.

skipped(Table) -> ets:lookup_element(Table, skipped, 2).

set_skipped(Table, Count) ->
    ets:insert(Table, {skipped, Count}),
    nil.

mark_scan_failed(Table) ->
    ets:select_replace(Table, [{{skipped, 0}, [], [{{skipped, 1}}]}]),
    nil.
