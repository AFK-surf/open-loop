-module(open_loop_s3_ffi).
-behaviour(gen_server).
-export([amz_date/0, request/6, start/1, log_failure/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(IDLE_MS, 10000).
-define(LOG_INTERVAL_MS, 1000).

-record(pool, {idle, waiting = queue:new(), leased = #{}, failures = #{}}).

amz_date() ->
    {{Y, M, D}, {H, Min, S}} = calendar:universal_time(),
    iolist_to_binary(io_lib:format("~4..0B~2..0B~2..0BT~2..0B~2..0B~2..0BZ",
                                  [Y, M, D, H, Min, S])).

request(Method, Url, Headers, Body, ConnectMs, RequestMs) ->
    Deadline = now_ms() + RequestMs,
    Pool = whereis(?MODULE),
    Owner = self(),
    Ticket = make_ref(),
    try
        {ok, Slot} = gen_server:call(Pool, {checkout, Ticket, Deadline}, RequestMs),
        Result = gen_server:call(Slot, {exchange, Method, Url, Headers, Body, ConnectMs, Deadline},
                                 max(0, Deadline - now_ms())),
        gen_server:cast(Pool, {checkin, Owner, Ticket, keep}),
        Result
    catch
        exit:{timeout, _} ->
            log_failure(timeout),
            gen_server:cast(Pool, {checkin, Owner, Ticket, discard}),
            {error, nil};
        _:_ ->
            gen_server:cast(Pool, {checkin, Owner, Ticket, discard}),
            {error, nil}
    end.

log_failure(Category) ->
    gen_server:cast(?MODULE, {log_failure, Category}).

start(Size) ->
    case gen_server:start_link({local, ?MODULE}, ?MODULE, {pool, Size}, []) of
        {ok, Pid} -> {ok, {started, Pid, nil}};
        {error, Reason} ->
            {error, {init_failed, iolist_to_binary(io_lib:format("~p", [Reason]))}}
    end.

init({pool, Size}) ->
    process_flag(trap_exit, true),
    {ok, #pool{idle = lists:duplicate(Size, unstarted)}};
init(slot) ->
    {ok, none}.

handle_call({checkout, Ticket, Deadline}, From, #pool{idle = [Slot | Idle]} = State) ->
    {noreply, lend(Slot, {From, Ticket, Deadline}, State#pool{idle = Idle})};
handle_call({checkout, Ticket, Deadline}, From, #pool{waiting = Waiting} = State) ->
    {noreply, State#pool{waiting = queue:in({From, Ticket, Deadline}, Waiting)}};
handle_call({exchange, Method, Url, Headers, Body, ConnectMs, Deadline}, _, Connection) ->
    {Result, Next} = open_loop_s3_http:exchange(Connection, Method, Url, Headers, Body,
                                               ConnectMs, Deadline),
    {reply, Result, Next, idle_timeout(Next)}.

handle_cast({checkin, Owner, Ticket, Disposition}, #pool{leased = Leased} = State) ->
    case maps:find(Owner, Leased) of
        {ok, {Ticket, Monitor, Slot}} ->
            demonitor(Monitor, [flush]),
            Next = State#pool{leased = maps:remove(Owner, Leased)},
            case Disposition of
                keep -> {noreply, return_slot(Slot, Next)};
                discard ->
                    exit(Slot, kill),
                    {noreply, Next}
            end;
        _ -> {noreply, State}
    end;
handle_cast({log_failure, Category}, #pool{failures = Failures} = State) ->
    Now = now_ms(),
    {Last, Suppressed} = maps:get(Category, Failures, {Now - ?LOG_INTERVAL_MS, 0}),
    Entry = case Now - Last >= ?LOG_INTERVAL_MS of
        true ->
            Prefix = <<"S3 transport failure: ", (atom_to_binary(Category))/binary>>,
            Message = case Suppressed of
                0 -> Prefix;
                _ -> <<Prefix/binary, " (suppressed ", (integer_to_binary(Suppressed))/binary, ")">>
            end,
            logger:warning(Message),
            {Now, 0};
        false -> {Last, Suppressed + 1}
    end,
    {noreply, State#pool{failures = Failures#{Category => Entry}}}.

handle_info({'DOWN', Monitor, process, Owner, _}, #pool{leased = Leased} = State) ->
    case maps:find(Owner, Leased) of
        {ok, {_, Monitor, Slot}} ->
            %% This process owns the socket. Never give the next caller a
            %% connection on which the previous caller may still have a reply.
            exit(Slot, kill),
            {noreply, State#pool{leased = maps:remove(Owner, Leased)}};
        _ -> {noreply, State}
    end;
handle_info({'EXIT', Slot, _}, #pool{idle = Idle, leased = Leased} = State) ->
    Remaining = maps:filter(fun
        (_, {_, Monitor, Pid}) when Pid =:= Slot -> demonitor(Monitor, [flush]), false;
        (_, _) -> true
    end, Leased),
    Next = State#pool{idle = lists:delete(Slot, Idle), leased = Remaining},
    {noreply, return_slot(unstarted, Next)};
handle_info(timeout, Connection) ->
    open_loop_s3_http:close(Connection),
    {noreply, none}.

terminate(_, #pool{}) -> ok;
terminate(_, Connection) -> open_loop_s3_http:close(Connection).

lend(Slot, {{Owner, _} = From, Ticket, Deadline}, #pool{leased = Leased} = State) ->
    case Deadline > now_ms() andalso is_process_alive(Owner) of
        true ->
            Pid = case Slot of
                unstarted ->
                    {ok, Started} = gen_server:start_link(?MODULE, slot, []),
                    Started;
                _ -> Slot
            end,
            Monitor = monitor(process, Owner),
            gen_server:reply(From, {ok, Pid}),
            State#pool{leased = Leased#{Owner => {Ticket, Monitor, Pid}}};
        false ->
            gen_server:reply(From, {error, timeout}),
            return_slot(Slot, State)
    end.

return_slot(Slot, #pool{idle = Idle, waiting = Waiting} = State) ->
    case queue:out(Waiting) of
        {empty, _} -> State#pool{idle = [Slot | Idle]};
        {{value, Next}, Rest} -> lend(Slot, Next, State#pool{waiting = Rest})
    end.

idle_timeout(none) -> infinity;
idle_timeout(_) -> ?IDLE_MS.

now_ms() -> erlang:monotonic_time(millisecond).
