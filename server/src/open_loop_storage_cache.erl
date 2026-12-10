-module(open_loop_storage_cache).
-behaviour(gen_server).
-export([start/0, start_link/2, new/0, read/4, write/4, delete/3, parallel_map/3]).
-export([init/1, handle_call/3, handle_cast/2]).

-define(BYTE_LIMIT, 64 * 1024 * 1024).
-define(ENTRY_LIMIT, 8192).
-define(METADATA_TIMEOUT_MS, 50).

-record(state, {table, order, limit, bytes = 0, entries = 0}).

start() ->
    case start_link(?MODULE, ?BYTE_LIMIT) of
        {ok, Pid} -> {ok, {started, Pid, nil}};
        {error, Reason} -> {error, {init_failed, iolist_to_binary(io_lib:format("~p", [Reason]))}}
    end.

start_link(Name, Limit) ->
    gen_server:start_link({local, Name}, ?MODULE, {Name, Limit}, []).

new() -> {?MODULE, make_ref()}.

read({Table, Scope}, Path, ListedEtag, Read) ->
    Key = {Scope, Path},
    Cached = lookup(Table, Key),
    case reusable(Cached, Path, ListedEtag) of
        {ok, Object} -> {ok, Object};
        miss -> fetch(Table, Key, Path, Cached, Read)
    end.

lookup(Table, Key) ->
    try ets:lookup(Table, Key) of
        [{Key, Object, _, _}] ->
            ets:update_element(Table, Key, {4, erlang:monotonic_time(millisecond)}),
            {ok, Object};
        [] -> miss
    catch
        error:badarg -> miss
    end.

reusable({ok, Object}, <<"loop_versions/", _/binary>>, _) -> {ok, Object};
reusable({ok, {stored_object, _, Etag} = Object}, _, {some, Etag}) -> {ok, Object};
reusable(_, _, _) -> miss.

fetch(Table, Key, Path, {ok, {stored_object, _, Etag} = Object}, Read) ->
    case Read(Path, {some, Etag}) of
        {ok, none} -> {ok, Object};
        Result -> fetched(Table, Key, Result)
    end;
fetch(Table, Key, Path, miss, Read) ->
    fetched(Table, Key, Read(Path, none)).

fetched(Table, Key, {ok, {some, Object}}) ->
    metadata(Table, {remember, Key, Object}),
    {ok, Object};
fetched(Table, Key, {error, not_found} = Error) ->
    metadata(Table, {forget, Key}),
    Error;
fetched(_, _, {ok, none}) -> {error, {io_error, <<"unexpected unmodified object">>}};
fetched(_, _, Error) -> Error.

write({Table, Scope}, Path, Bytes, Write) ->
    case Write() of
        {ok, Etag} = Ok ->
            metadata(Table, {remember, {Scope, Path}, {stored_object, Bytes, Etag}}),
            Ok;
        Error -> Error
    end.

delete({Table, Scope}, Path, Delete) ->
    case Delete() of
        {ok, _} = Ok ->
            metadata(Table, {forget, {Scope, Path}}),
            Ok;
        Error -> Error
    end.

metadata(Table, Action) ->
    %% Cache state is optional. Neither a slow manager nor its restart
    %% changes the outcome of a completed storage operation.
    try gen_server:call(Table, Action, ?METADATA_TIMEOUT_MS)
    catch exit:_ -> ok
    end.

init({Name, Limit}) ->
    Table = ets:new(Name, [named_table, public, set, {read_concurrency, true}]),
    Order = ets:new(?MODULE, [private, ordered_set]),
    {ok, #state{table = Table, order = Order, limit = Limit}}.

handle_call({remember, Key = {_, Path}, {stored_object, Body, Etag} = Object}, _, State) ->
    Removed = forget(Key, State),
    %% Account for retained bytes as well as the path in both indexes.
    Size = byte_size(Body) + byte_size(Etag) + 2 * byte_size(Path) + 128,
    Next = case Size =< State#state.limit of
        true ->
            Now = erlang:monotonic_time(millisecond),
            Room = make_room(Size, Removed, Now),
            ets:insert(Room#state.table, {Key, Object, Size, Now}),
            remember_order(Room#state.order, Key, Now),
            Room#state{bytes = Room#state.bytes + Size, entries = Room#state.entries + 1};
        false -> Removed
    end,
    {reply, ok, Next};
handle_call({forget, Key}, _, State) ->
    {reply, ok, forget(Key, State)}.

handle_cast(_, State) ->
    {noreply, State}.

%% The ordering index is refreshed only if an entry is about to be evicted.
%% Hits update the timestamp in ETS without sending a message to the owner.
make_room(Size, #state{limit = Limit, bytes = Bytes, entries = Count} = State, _)
  when Bytes + Size =< Limit, Count < ?ENTRY_LIMIT ->
    State;
make_room(Size, #state{table = Table, order = Order} = State, SweepAt) ->
    {IndexedAt, Key} = ets:first(Order),
    [{Key, _, _, UsedAt}] = ets:lookup(Table, Key),
    %% A hot entry can only move forward once to the sweep's cutoff.
    Next = case min(UsedAt, SweepAt) of
        At when At > IndexedAt ->
            remember_order(Order, Key, At),
            State;
        _ -> forget(Key, State)
    end,
    make_room(Size, Next, SweepAt).

forget(Key, #state{table = Table, order = Order, bytes = Bytes, entries = Count} = State) ->
    case ets:take(Table, Key) of
        [{Key, _, Size, _}] ->
            [{{key, Key}, At}] = ets:take(Order, {key, Key}),
            ets:delete(Order, {At, Key}),
            State#state{bytes = Bytes - Size, entries = Count - 1};
        [] -> State
    end.

remember_order(Order, Key, At) ->
    case ets:lookup(Order, {key, Key}) of
        [{{key, Key}, OldAt}] -> ets:delete(Order, {OldAt, Key});
        [] -> ok
    end,
    ets:insert(Order, [{{At, Key}, true}, {{key, Key}, At}]).

parallel_map(Items, _, _) when Items =:= [] -> [];
parallel_map([Item], Read, _) -> [Read(Item)];
parallel_map(Items, Read, Workers) ->
    ChunkSize = (length(Items) + Workers - 1) div Workers,
    Parent = self(),
    Tasks = start_chunks(Parent, Read, ChunkSize, length(Items), Items),
    try lists:append(lists:map(fun await_chunk/1, Tasks))
    after
        %% On a failed chunk, stop any outstanding reads.
        lists:foreach(fun({Pid, Monitor, Ref}) ->
            exit(Pid, kill),
            demonitor(Monitor, [flush]),
            receive {Ref, _} -> ok after 0 -> ok end
        end, Tasks)
    end.

start_chunks(Parent, Read, Size, Remaining, Items) when Remaining =< Size ->
    [start_chunk(Parent, Read, Items)];
start_chunks(Parent, Read, Size, Remaining, Items) ->
    {Chunk, Rest} = lists:split(Size, Items),
    [start_chunk(Parent, Read, Chunk) | start_chunks(Parent, Read, Size, Remaining - Size, Rest)].

start_chunk(Parent, Read, Chunk) ->
    Ref = make_ref(),
    {Pid, Monitor} = spawn_monitor(fun() -> Parent ! {Ref, lists:map(Read, Chunk)} end),
    {Pid, Monitor, Ref}.

await_chunk({Pid, Monitor, Ref}) ->
    receive
        {Ref, Items} -> Items;
        {'DOWN', Monitor, process, Pid, Reason} -> error({storage_read_failed, Reason})
    end.
