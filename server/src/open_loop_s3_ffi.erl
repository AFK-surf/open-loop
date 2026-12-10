-module(open_loop_s3_ffi).
-export([amz_date/0, request/7]).

amz_date() ->
    {{Y, M, D}, {H, Min, S}} = calendar:universal_time(),
    iolist_to_binary(io_lib:format("~4..0B~2..0B~2..0BT~2..0B~2..0B~2..0BZ",
                                  [Y, M, D, H, Min, S])).

request(Method, Url, SignedHeaders, Body, ConnectMs, RequestMs, MaxSessions) ->
    try
        ok = ensure_profile(MaxSessions),
        Address = binary_to_list(Url),
        Headers = [{binary_to_list(K), binary_to_list(V)} || {K, V} <- SignedHeaders],
        Request = case Method of
            put -> {Address, Headers, "application/octet-stream", Body};
            _ -> {Address, Headers}
        end,
        Options = [{timeout, RequestMs}, {connect_timeout, ConnectMs}, {autoredirect, false}]
            ++ tls(Url),
        case httpc:request(Method, Request, Options, [{body_format, binary}], open_loop_s3) of
            {ok, {{_, Status, _}, ResponseHeaders, ResponseBody}} ->
                {ok, {Status, [{list_to_binary(string:lowercase(K)), list_to_binary(V)}
                               || {K, V} <- ResponseHeaders], ResponseBody}};
            {error, _Reason} -> {error, nil}
        end
    catch
        %% OTP errors can contain the entire original request.
        _:_ -> {error, nil}
    end.

ensure_profile(MaxSessions) ->
    case whereis(httpc_open_loop_s3) of
        undefined ->
            {ok, _} = application:ensure_all_started(inets),
            case inets:start(httpc, [{profile, open_loop_s3}]) of
                {ok, _} -> ok;
                {error, {already_started, _}} -> ok
            end,
            httpc:set_options([{max_sessions, MaxSessions}, {max_keep_alive_length, 16},
                               {keep_alive_timeout, 30000}], open_loop_s3);
        _ -> ok
    end.

tls(<<"https://", _/binary>> = Url) ->
    {ok, _} = application:ensure_all_started(ssl),
    #{host := Host} = uri_string:parse(binary_to_list(Url)),
    [{ssl, [{verify, verify_peer},
            {cacerts, public_key:cacerts_get()},
            {server_name_indication, Host},
            {customize_hostname_check,
             [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]},
            {depth, 10}]}];
tls(_) -> [].
