-module(open_loop_reclaimer_ffi).
-export([start/1]).

start(Run) ->
    Pid = spawn_opt(Run, [link, {priority, low}]),
    {ok, {started, Pid, nil}}.
