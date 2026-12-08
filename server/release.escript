#!/usr/bin/env escript
%% Collect all BEAM modules and OTP app specs for the single-file `open-loop` executable.
-mode(compile).

main([Shipment, OverrideDir, Out]) ->
    code:add_pathsz(filelib:wildcard(filename:join(Shipment, "*/ebin"))),
    Apps = closure([kernel, stdlib, open_loop], []),
    Specs = [spec(App) || App <- Apps],
    ok = filelib:ensure_path(Out),
    [KernelSpec | Rest] = Specs,
    kernel = element(2, KernelSpec),
    ok = compile_forms(Out, [
        {attribute, 1, module, open_loop_release},
        {attribute, 1, export, [{kernel, 0}, {applications, 0}, {start_order, 0}]},
        function(kernel, KernelSpec),
        function(applications, Rest),
        function(start_order, Apps)
    ]),
    Native = filename:join(filename:dirname(escript:script_name()), "native"),
    {ok, open_loop_boot} = compile:file(filename:join(Native, "open_loop_boot.erl"),
                                        [{outdir, Out}, report, warnings_as_errors]),
    Modules = [M || {application, _, Keys} <- Specs, M <- proplists:get_value(modules, Keys),
                    M =/= zstd],
    Overrides = maps:from_list(
        [{list_to_atom(filename:basename(F, ".beam")), F}
         || F <- filelib:wildcard(filename:join(OverrideDir, "*.beam"))]),
    [] = [M || M <- maps:keys(Overrides), not lists:member(M, Modules)],
    Beams = [maps:get(M, Overrides, beam(M)) || M <- Modules],
    Preloaded = filelib:wildcard(filename:join(code:lib_dir(erts), "ebin/*.beam")),
    Inputs = [filename:join(Out, "open_loop_boot.beam"), filename:join(Out, "open_loop_release.beam")]
        ++ Preloaded ++ Beams,
    ok = file:write_file(filename:join(Out, "inputs.txt"), [[Input, $\n] || Input <- Inputs]),
    Keep = [open_loop_boot, open_loop_release | Modules],
    ok = file:write_file(filename:join(Out, "keep.txt"),
                         lists:join(",", [atom_to_list(M) || M <- Keep])),
    io:format("release: ~b applications, ~b modules~n", [length(Apps), length(Modules)]).

closure([], Order) -> Order;
closure([App | Rest], Order) ->
    case lists:member(App, Order) of
        true -> closure(Rest, Order);
        false ->
            case application:load(App) of
                ok -> ok;
                {error, {already_loaded, App}} -> ok
            end,
            {ok, Deps} = application:get_key(App, applications),
            {ok, Included} = application:get_key(App, included_applications),
            closure(Rest, closure(Deps ++ Included, Order) ++ [App])
    end.

spec(App) ->
    {ok, [{application, App, Keys}]} =
        file:consult(filename:join(code:lib_dir(App), "ebin/" ++ atom_to_list(App) ++ ".app")),
    {application, App, version(App, Keys)}.

version(open_loop, Keys) ->
    case os:getenv("OPEN_LOOP_VERSION", "") of
        "" -> Keys;
        "v" ++ Vsn = Version ->
            case re:run(Vsn, "^[0-9]+\\.[0-9]+\\.[0-9]+(-[0-9A-Za-z.-]+)?$", [dollar_endonly]) of
                {match, _} -> lists:keystore(vsn, 1, Keys, {vsn, Vsn});
                nomatch -> error({bad_open_loop_version, Version})
            end;
        Version -> error({bad_open_loop_version, Version})
    end;
version(_, Keys) -> Keys.

beam(Module) ->
    case code:which(Module) of
        Path when is_list(Path) -> Path;
        Other -> error({no_beam, Module, Other})
    end.

function(Name, Value) ->
    {function, 1, Name, 0, [{clause, 1, [], [], [erl_parse:abstract(Value)]}]}.

compile_forms(Out, Forms) ->
    {ok, Module, Beam} = compile:forms(Forms, [binary, report, warnings_as_errors]),
    file:write_file(filename:join(Out, atom_to_list(Module) ++ ".beam"), Beam).
