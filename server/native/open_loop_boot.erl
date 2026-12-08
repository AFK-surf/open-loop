%% Entry of the single-file `open-loop` executable (`beamc --entry open_loop_boot:main/1`).
-module(open_loop_boot).
-export([main/1]).
-on_load(load/0).

-behaviour(gen_event).
-export([init/1, handle_event/2, handle_call/2, handle_info/2]).

load() ->
    case whereis(application_controller) of
        undefined ->
            {ok, _} = erl_prim_loader:start(),
            no_native_resolver(),
            {ok, _} = logger_server:start_link(),
            {ok, _} = application_controller:start(kernel_spec()),
            lists:foreach(fun(Spec) -> ok = application:load(Spec) end,
                          open_loop_release:applications());
        _ ->
            ok
    end.

kernel_spec() ->
    {application, kernel, Keys} = open_loop_release:kernel(),
    Env = proplists:get_value(env, Keys, []),
    Logger = {logger, [{handler, default, logger_std_h,
                        #{config => #{type => standard_error}}}]},
    {application, kernel, lists:keystore(env, 1, Keys, {env, [Logger | Env]})}.

main(_Argv) ->
    lists:foreach(fun(App) -> ok = application:start_boot(App, permanent) end,
                  open_loop_release:start_order()),
    ok = inet_db:set_lookup([file, dns]),
    ok = gen_event:swap_handler(erl_signal_server, {erl_signal_handler, []}, {?MODULE, []}),
    ok = os:set_signal(sigterm, handle),
    open_loop:main().

no_native_resolver() ->
    Pid = spawn(fun Loop() ->
                    receive
                        {Handle, _Request} -> Handle ! {Handle, {error, nxdomain}}
                    end,
                    Loop()
                end),
    true = register(inet_gethost_native, Pid),
    ok.

init(_) -> {ok, []}.

handle_event(sigterm, State) ->
    erlang:halt(0),
    {ok, State};
handle_event(_Signal, State) ->
    {ok, State}.

handle_call(_Request, State) -> {ok, ok, State}.

handle_info(_Message, State) -> {ok, State}.
