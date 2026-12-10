-module(open_loop_s3_ffi).
-behaviour(gen_server).
-include_lib("public_key/include/public_key.hrl").
-export([amz_date/0, request/6, ssl_option/1, start/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(TRUST_FILE, {?MODULE, trust_file}).

-record(pool, {idle, waiting = queue:new(), leased = #{}, retiring = #{}, trust_file}).

amz_date() ->
    {{Y, M, D}, {H, Min, S}} = calendar:universal_time(),
    iolist_to_binary(io_lib:format("~4..0B~2..0B~2..0BT~2..0B~2..0B~2..0BZ",
                                  [Y, M, D, H, Min, S])).

request(Method, Url, SignedHeaders, Body, ConnectMs, RequestMs) ->
    Deadline = now_ms() + RequestMs,
    Pool = whereis(?MODULE),
    Ticket = make_ref(),
    try
        {ok, Profile} = gen_server:call(Pool, {checkout, Ticket, Deadline}, RequestMs),
        Remaining = Deadline - now_ms(),
        true = Remaining > 0,
        send(Profile, Method, Url, SignedHeaders, Body, min(ConnectMs, Remaining), Remaining)
    catch
        %% OTP errors can contain the entire original request.
        _:_ -> {error, nil}
    after
        gen_server:cast(Pool, {checkin, self(), Ticket})
    end.

send(Profile, Method, Url, SignedHeaders, Body, ConnectMs, RequestMs) ->
    Address = binary_to_list(Url),
    Headers = [{binary_to_list(K), binary_to_list(V)} || {K, V} <- SignedHeaders],
    Request = case Method of
        put -> {Address, Headers, "application/octet-stream", Body};
        _ -> {Address, Headers}
    end,
    Options = [{timeout, RequestMs}, {connect_timeout, ConnectMs},
               {autoredirect, false}, {autoretry, 0}, ssl_option(Url)],
    case httpc:request(Method, Request, Options, [{body_format, binary}], Profile) of
        {ok, {{_, Status, _}, ResponseHeaders, ResponseBody}} ->
            {ok, {Status, [{list_to_binary(string:lowercase(K)), list_to_binary(V)}
                           || {K, V} <- ResponseHeaders], ResponseBody}};
        {error, _Reason} -> {error, nil}
    end.

now_ms() -> erlang:monotonic_time(millisecond).

%% A shared httpc profile queues requests on busy connections, or opens
%% disposable connections after max_sessions. Lend one single-session profile
%% to each caller so only the shared admission queue handles excess demand.
profile(Slot) when is_integer(Slot) ->
    Name = list_to_atom("open_loop_s3_" ++ integer_to_list(Slot)),
    {ok, Pid} = inets:start(httpc, [{profile, Name}], stand_alone),
    %% A completed request can return just before its handler becomes idle.
    %% Permit that next request to reuse the same connection without pipelining.
    ok = httpc:set_options([{max_sessions, 1}, {max_keep_alive_length, 1},
                           {pipeline_timeout, 0}, {keep_alive_timeout, 30000}], Pid),
    {ok, [{max_sessions, 1}]} = httpc:get_options([max_sessions], Pid),
    {Slot, Pid};
profile(Existing) -> Existing.

%% httpc materializes its default TLS CA list even for plain HTTP. Pass an
%% explicit option so neither transport sends decoded CA terms to the manager.
ssl_option(<<"http://", _/binary>>) ->
    {ssl, []};
ssl_option(<<"https://", _/binary>> = Url) ->
    #{host := Host} = uri_string:parse(binary_to_list(Url)),
    {ssl, [{verify, verify_peer},
           {cacertfile, trust_file()},
           {server_name_indication, Host},
           {customize_hostname_check,
            [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]},
           {depth, 10}]}.

start(Size) ->
    case gen_server:start_link({local, ?MODULE}, ?MODULE, Size, []) of
        {ok, Pid} -> {ok, {started, Pid, nil}};
        {error, Reason} ->
            {error, {init_failed, iolist_to_binary(io_lib:format("~p", [Reason]))}}
    end.

init(Size) ->
    process_flag(trap_exit, true),
    persistent_term:erase(?TRUST_FILE),
    {ok, _} = application:ensure_all_started(inets),
    {ok, #pool{idle = lists:seq(1, Size)}}.

trust_file() ->
    case persistent_term:get(?TRUST_FILE, undefined) of
        undefined ->
            {ok, Path} = gen_server:call(?MODULE, trust_file),
            Path;
        Path -> Path
    end.

handle_call(trust_file, _, #pool{trust_file = undefined} = State) ->
    try make_trust_file() of
        Path ->
            persistent_term:put(?TRUST_FILE, Path),
            {reply, {ok, Path}, State#pool{trust_file = Path}}
    catch _:_ -> {reply, {error, trust_store_unavailable}, State}
    end;
handle_call(trust_file, _, #pool{trust_file = Path} = State) ->
    {reply, {ok, Path}, State};
handle_call({checkout, Ticket, Deadline}, From, #pool{idle = [Slot | Idle]} = State) ->
    {noreply, lend(Slot, {From, Ticket, Deadline}, State#pool{idle = Idle})};
handle_call({checkout, Ticket, Deadline}, From, #pool{waiting = Waiting} = State) ->
    {noreply, State#pool{waiting = queue:in({From, Ticket, Deadline}, Waiting)}}.

handle_cast({checkin, Owner, Ticket}, #pool{leased = Leased} = State) ->
    case maps:find(Owner, Leased) of
        {ok, {Ticket, Monitor, Slot}} ->
            demonitor(Monitor, [flush]),
            {noreply, return_slot(Slot, State#pool{leased = maps:remove(Owner, Leased)})};
        _ -> {noreply, State}
    end.

handle_info({'DOWN', Monitor, process, Owner, _}, #pool{leased = Leased, retiring = Retiring} = State) ->
    case maps:find(Owner, Leased) of
        {ok, {_, Monitor, {Id, Profile}}} ->
            %% The caller died mid-request. Retire its profile before lending
            %% the slot again, so a later caller never inherits that request.
            Retired = monitor(process, Profile),
            unlink(Profile),
            exit(Profile, kill),
            {noreply, State#pool{leased = maps:remove(Owner, Leased),
                                 retiring = Retiring#{Retired => Id}}};
        _ ->
            case maps:take(Monitor, Retiring) of
                {Id, Remaining} ->
                    {noreply, return_slot(Id, State#pool{retiring = Remaining})};
                error -> {noreply, State}
            end
    end;
handle_info({'EXIT', _, Reason}, State) ->
    {stop, Reason, State}.

lend(Slot, {{Owner, _} = From, Ticket, Deadline}, #pool{leased = Leased} = State) ->
    case Deadline > now_ms() andalso is_process_alive(Owner) of
        true ->
            {_, Pid} = Profile = profile(Slot),
            Monitor = monitor(process, Owner),
            gen_server:reply(From, {ok, Pid}),
            State#pool{leased = Leased#{Owner => {Ticket, Monitor, Profile}}};
        false ->
            gen_server:reply(From, {error, timeout}),
            return_slot(Slot, State)
    end.

return_slot(Slot, #pool{idle = Idle, waiting = Waiting} = State) ->
    case queue:out(Waiting) of
        {empty, _} -> State#pool{idle = [Slot | Idle]};
        {{value, Next}, Rest} -> lend(Slot, Next, State#pool{waiting = Rest})
    end.

terminate(_, #pool{trust_file = Path}) ->
    persistent_term:erase(?TRUST_FILE),
    case Path of
        undefined -> ok;
        _ -> remove_trust_file(Path)
    end.

make_trust_file() ->
    {ok, _} = application:ensure_all_started(ssl),
    Certs = public_key:cacerts_get(),
    [_ | _] = Certs,
    Pem = public_key:pem_encode([{'Certificate', Der, not_encrypted}
                                || #cert{der = Der} <- Certs]),
    Tmp = os:getenv("TMPDIR", os:getenv("TEMP", "/tmp")),
    Dir = filename:join(filename:absname(Tmp),
                       "open-loop-s3-" ++ binary_to_list(open_loop_ffi:random_hex(16))),
    Path = filename:join(Dir, "trust.pem"),
    ok = file:make_dir(Dir),
    try
        ok = file:change_mode(Dir, 8#700),
        ok = file:write_file(Path, Pem, [exclusive]),
        Path
    catch Class:Reason:Stack ->
        remove_trust_file(Path),
        erlang:raise(Class, Reason, Stack)
    end.

remove_trust_file(Path) ->
    _ = file:delete(Path),
    _ = file:del_dir(filename:dirname(Path)),
    ok.
