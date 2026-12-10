-module(open_loop_storage_cache).
-behaviour(gen_server).
-export([new/1, read/4, write/4, delete/3, parallel_map/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-record(state, {table, capacity, owner, locks = #{}, holders = #{}}).

new(Capacity) ->
    Table = ets:new(?MODULE, [public, set, {read_concurrency, true}]),
    {ok, Manager} = gen_server:start(?MODULE, {Table, Capacity, self()}, []),
    {Table, Manager}.

read({Table, Manager} = Cache, Key, ListedEtag, Read) ->
    case reusable(ets:lookup(Table, Key), Key, ListedEtag) of
        {ok, Object} -> {ok, Object};
        miss ->
            %% Only one caller can fill or change a key at a time. The
            %% caller holding the lock performs its own storage I/O.
            locked(Manager, Key, fun() ->
                Cached = ets:lookup(Table, Key),
                case reusable(Cached, Key, ListedEtag) of
                    {ok, Object} -> {ok, Object};
                    miss -> fetch(Cache, Key, Cached, Read)
                end
            end)
    end.

reusable([{_, Object}], <<"loop_versions/", _/binary>>, _) -> {ok, Object};
reusable([{_, {stored_object, _, Etag} = Object}], _, {some, Etag}) -> {ok, Object};
reusable(_, _, _) -> miss.

fetch(Cache, Key, [{_, {stored_object, _, Etag} = Object}], Read) ->
    case Read(Key, {some, Etag}) of
        {ok, none} -> {ok, Object};
        Result -> fetched(Cache, Key, Result)
    end;
fetch(Cache, Key, [], Read) ->
    fetched(Cache, Key, Read(Key, none)).

fetched(Cache, Key, {ok, {some, Object}}) ->
    remember(Cache, Key, Object),
    {ok, Object};
fetched({Table, _}, Key, {error, not_found} = Error) ->
    ets:delete(Table, Key),
    Error;
fetched(_, _, {ok, none}) -> {error, {io_error, <<"unexpected unmodified object">>}};
fetched(_, _, Error) -> Error.

write({_, Manager} = Cache, Key, Bytes, Write) ->
    locked(Manager, Key, fun() ->
        case Write() of
            {ok, Etag} = Ok ->
                remember(Cache, Key, {stored_object, Bytes, Etag}),
                Ok;
            Error -> Error
        end
    end).

delete({Table, Manager}, Key, Delete) ->
    locked(Manager, Key, fun() ->
        case Delete() of
            {ok, _} = Ok ->
                ets:delete(Table, Key),
                Ok;
            Error -> Error
        end
    end).

remember({_, Manager}, Key, Object) ->
    gen_server:call(Manager, {remember, Key, Object}, infinity).

locked(Manager, Key, Fun) ->
    Holder = gen_server:call(Manager, {lock, Key}, infinity),
    try Fun()
    after gen_server:cast(Manager, {unlock, Holder})
    end.

%% The manager only hands off per-key locks and bounds ETS admission.
%% No backend call runs in its mailbox.
init({Table, Capacity, Owner}) ->
    {ok, #state{table = Table, capacity = Capacity, owner = monitor(process, Owner)}}.

handle_call({lock, Key}, From, #state{locks = Locks} = State) ->
    case maps:find(Key, Locks) of
        error -> {noreply, grant(Key, From, queue:new(), State)};
        {ok, Waiters} ->
            {noreply, State#state{locks = Locks#{Key := queue:in(From, Waiters)}}}
    end;
handle_call({remember, Key, Object}, _, #state{table = Table, capacity = Capacity} = State) ->
    case ets:info(Table, size) >= Capacity andalso not ets:member(Table, Key) of
        true -> ets:delete(Table, ets:first(Table));
        false -> ok
    end,
    ets:insert(Table, {Key, Object}),
    {reply, ok, State}.

handle_cast({unlock, Holder}, State) ->
    demonitor(Holder, [flush]),
    {noreply, release(Holder, State)}.

handle_info({'DOWN', Owner, process, _, _}, #state{owner = Owner} = State) ->
    {stop, normal, State};
handle_info({'DOWN', Holder, process, _, _}, State) ->
    {noreply, release(Holder, State)}.

grant(Key, {Pid, _} = From, Waiters, #state{locks = Locks, holders = Holders} = State) ->
    Ref = monitor(process, Pid),
    gen_server:reply(From, Ref),
    State#state{locks = Locks#{Key => Waiters}, holders = Holders#{Ref => Key}}.

release(Holder, #state{locks = Locks, holders = Holders} = State) ->
    case maps:take(Holder, Holders) of
        error -> State;
        {Key, Remaining} ->
            Next = State#state{holders = Remaining},
            case queue:out(maps:get(Key, Locks)) of
                {{value, From}, Rest} -> grant(Key, From, Rest, Next);
                {empty, _} -> Next#state{locks = maps:remove(Key, Locks)}
            end
    end.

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
