-module(elogstash_tcp_tests).
-author("Manuel Rubio <manuel@altenwald.com>").
-compile([warnings_as_errors]).

-include_lib("eunit/include/eunit.hrl").

-export([log/2]).

-define(SLACK, 150).

suite_test_() ->
    {setup, fun start/0,
            fun stop/1,
            fun tests/1}.

start() ->
    {ok, LSocket} = gen_tcp:listen(0, [binary, {active, true}]),
    {ok, Port} = inet:port(LSocket),
    ok = application:load(elogstash),
    ok = application:set_env(elogstash, connection, {tcp, {{127,0,0,1}, Port}}),
    ok = application:set_env(elogstash, max_workers, 1),
    {ok, _} = elogstash:start(),
    {ok, Socket} = gen_tcp:accept(LSocket, 1000),
    {LSocket, Socket}.

stop({LSocket, _Socket}) ->
    %% Socket was closed during the test
    ok = gen_tcp:close(LSocket),
    ok = application:stop(elogstash),
    ok = application:unload(elogstash),
    ok.

tests({LSocket, Socket}) ->
    %% testing sending a simple message via proplist:
    ok = elogstash:send([{<<"message">>, <<"hey! ho! let's go!">>}]),
    Data1 = recv(),

    %% breaking...
    ok = gen_tcp:send(Socket, <<"breaking the law!">>),
    timer:sleep(500),

    {ok, Socket2} = gen_tcp:accept(LSocket, 1000),

    %% testing sending a message using maps after restarting worker:
    ok = elogstash:send(#{message => <<"born to be wild!">>}),
    Data2 = recv(),

    ok = gen_tcp:close(Socket2),
    timer:sleep(500),

    %% using other parts of the code...
    poolboy:transaction(elogstash_pool, fun(PID) ->
        ok = gen_server:call(PID, ignored)
    end),
    {ok, state} = elogstash_tcp:code_change(0, state, []),

    [?_assertEqual(<<"hey! ho! let's go!">>, Data1),
     ?_assertEqual(<<"born to be wild!">>, Data2)].

recv() ->
    receive
        {tcp, _Socket, JSON} ->
            RawData = jsx:decode(JSON),
            proplists:get_value(<<"message">>, RawData)
    after 1000 -> {error, timeout}
    end.

connected_cast_sends_json_test() ->
    {LSocket, Port} = listen(),
    {ok, Pid} = elogstash_tcp:start_link({{127,0,0,1}, Port}),
    {ok, Socket} = gen_tcp:accept(LSocket, 1000),
    ok = elogstash:send(Pid, [{<<"message">>, <<"proplist">>}]),
    ?assertEqual(<<"proplist">>, recv_line(Socket)),
    ok = elogstash:send(Pid, #{message => <<"map">>}),
    ?assertEqual(<<"map">>, recv_line(Socket)),
    ok = gen_server:stop(Pid),
    ok = gen_tcp:close(Socket),
    ok = gen_tcp:close(LSocket).

listen() ->
    listen(0).

listen(Port) ->
    {ok, LSocket} = gen_tcp:listen(Port, [binary, {active, false},
                                          {packet, line}, {reuseaddr, true}]),
    {ok, RealPort} = inet:port(LSocket),
    {LSocket, RealPort}.

recv_line(Socket) ->
    {ok, JSON} = gen_tcp:recv(Socket, 0, 1000),
    proplists:get_value(<<"message">>, jsx:decode(JSON)).

backoff_test() ->
    ?assertEqual(2000, elogstash_tcp:next_backoff(1000)),
    ?assertEqual(60000, elogstash_tcp:next_backoff(40000)),
    ?assertEqual(60000, elogstash_tcp:next_backoff(60000)),
    Delays = [elogstash_tcp:jitter(1000) || _ <- lists:seq(1, 1000)],
    ?assertEqual([], [D || D <- Delays, D < 800 orelse D > 1200]),
    ?assert(length(lists:usort(Delays)) > 1).

refused_port_backs_off_test_() ->
    capture(fun refused_port_backs_off/0).

refused_port_backs_off() ->
    W = {Pid, _} = start_worker(closed_port()),
    Attempts = collect_attempts(4500),
    ?assertMatch([_, _, _], Attempts),
    [{T1, _}, {T2, _}, {T3, _}] = Attempts,
    assert_between(800, 1200 + ?SLACK, ms(T2 - T1)),
    assert_between(1600, 2400 + ?SLACK, ms(T3 - T2)),
    ?assertEqual([5000, 5000, 5000],
                 [lists:last(Args) || {_, Args} <- Attempts]),
    ?assertMatch([{warning, "elogstash_tcp: Cannot connect" ++ _}], logs(Pid)),
    assert_alive(Pid),
    stop_worker(W).

later_listener_gets_connected_test_() ->
    capture(fun later_listener_gets_connected/0).

later_listener_gets_connected() ->
    Port = closed_port(),
    W = {Pid, _} = start_worker(Port),
    _ = next_attempt(1000),
    _ = next_attempt(1500),
    timer:sleep(100),
    {LSocket, Port} = listen(Port),
    {ok, Socket} = gen_tcp:accept(LSocket, 3000),
    _ = next_attempt(1000),
    ok = elogstash:send(Pid, [{<<"message">>, <<"after outage">>}]),
    ?assertEqual(<<"after outage">>, recv_line(Socket)),
    ?assertMatch([{warning, "elogstash_tcp: Cannot connect" ++ _},
                  {notice, "elogstash_tcp: Reconnected" ++ _}], logs(Pid)),
    %% the connect reset the back-off, so the next retry is about 1 s away
    ok = gen_tcp:close(Socket),
    Closed = erlang:monotonic_time(nanosecond),
    assert_between(800, 1200 + ?SLACK, ms(next_attempt(2000) - Closed)),
    assert_alive(Pid),
    stop_worker(W),
    ok = gen_tcp:close(LSocket).

casts_while_down_are_dropped_test_() ->
    capture(fun casts_while_down_are_dropped/0).

casts_while_down_are_dropped() ->
    Port = closed_port(),
    W = {Pid, _} = start_worker(Port),
    _ = next_attempt(1000),
    [ok = elogstash:send(Pid, [{<<"message">>, <<"dropped">>}])
     || _ <- lists:seq(1, 3)],
    _ = sys:get_state(Pid),
    ?assertEqual({message_queue_len, 0}, process_info(Pid, message_queue_len)),
    {LSocket, Port} = listen(Port),
    {ok, Socket} = gen_tcp:accept(LSocket, 2000),
    ok = elogstash:send(Pid, [{<<"message">>, <<"sent">>}]),
    ?assertEqual(<<"sent">>, recv_line(Socket)),
    [{warning, _}, {notice, Reconnected}] = logs(Pid),
    ?assertNotEqual(nomatch, string:find(Reconnected, "dropped 3 messages")),
    assert_alive(Pid),
    stop_worker(W),
    ok = gen_tcp:close(Socket),
    ok = gen_tcp:close(LSocket).

tcp_closed_reconnects_test_() ->
    capture(fun tcp_closed_reconnects/0).

tcp_closed_reconnects() ->
    {LSocket, Port} = listen(),
    W = {Pid, _} = start_worker(Port),
    {ok, Socket1} = gen_tcp:accept(LSocket, 1000),
    ok = gen_tcp:close(Socket1),
    {ok, Socket2} = gen_tcp:accept(LSocket, 2500),
    ok = elogstash:send(Pid, [{<<"message">>, <<"reconnected">>}]),
    ?assertEqual(<<"reconnected">>, recv_line(Socket2)),
    [{warning, Lost}, {notice, Reconnected}] = logs(Pid),
    ?assertNotEqual(nomatch, string:find(Lost, "lost due to closed")),
    ?assertNotEqual(nomatch, string:find(Reconnected, "dropped 0 messages")),
    assert_alive(Pid),
    stop_worker(W),
    ok = gen_tcp:close(Socket2),
    ok = gen_tcp:close(LSocket).

tcp_error_reconnects_test_() ->
    capture(fun tcp_error_reconnects/0).

tcp_error_reconnects() ->
    {LSocket, Port} = listen(),
    W = {Pid, _} = start_worker(Port),
    {ok, Socket1} = gen_tcp:accept(LSocket, 1000),
    [WorkerSocket] = [P || P <- erlang:ports(),
                           erlang:port_info(P, connected) =:= {connected, Pid}],
    Pid ! {tcp_error, WorkerSocket, econnreset},
    {ok, Socket2} = gen_tcp:accept(LSocket, 2500),
    ?assertEqual(undefined, erlang:port_info(WorkerSocket)),
    ok = elogstash:send(Pid, [{<<"message">>, <<"reconnected">>}]),
    ?assertEqual(<<"reconnected">>, recv_line(Socket2)),
    [{warning, Lost}, {notice, _}] = logs(Pid),
    ?assertNotEqual(nomatch, string:find(Lost, "lost due to econnreset")),
    assert_alive(Pid),
    stop_worker(W),
    ok = gen_tcp:close(Socket1),
    ok = gen_tcp:close(Socket2),
    ok = gen_tcp:close(LSocket).

send_error_reconnects_test_() ->
    capture(fun send_error_reconnects/0).

send_error_reconnects() ->
    {LSocket, Port} = listen(),
    W = {Pid, _} = start_worker(Port),
    {ok, Socket1} = gen_tcp:accept(LSocket, 1000),
    %% queue a cast ahead of the close so the worker sends on a closed socket
    ok = sys:suspend(Pid),
    ok = elogstash:send(Pid, [{<<"message">>, <<"lost">>}]),
    ok = gen_tcp:close(Socket1),
    timer:sleep(200),
    ok = sys:resume(Pid),
    {ok, Socket2} = gen_tcp:accept(LSocket, 2500),
    ok = elogstash:send(Pid, [{<<"message">>, <<"reconnected">>}]),
    ?assertEqual(<<"reconnected">>, recv_line(Socket2)),
    [{warning, _}, {notice, Reconnected}] = logs(Pid),
    ?assertNotEqual(nomatch, string:find(Reconnected, "dropped 1 messages")),
    assert_alive(Pid),
    stop_worker(W),
    ok = gen_tcp:close(Socket2),
    ok = gen_tcp:close(LSocket).

send_with_full_pool_returns_at_once_test() ->
    {LSocket, Port} = listen(),
    ok = application:load(elogstash),
    ok = application:set_env(elogstash, connection, {tcp, {{127,0,0,1}, Port}}),
    ok = application:set_env(elogstash, max_workers, 1),
    {ok, _} = elogstash:start(),
    try
        Worker = poolboy:checkout(elogstash_pool),
        Overflow = poolboy:checkout(elogstash_pool),
        ?assertEqual(full, poolboy:checkout(elogstash_pool, false)),
        {Micros, Result} = timer:tc(elogstash, send,
                                    [[{<<"message">>, <<"no worker">>}]]),
        ?assertEqual(ok, Result),
        ?assert(Micros < 500000),
        ok = poolboy:checkin(elogstash_pool, Overflow),
        ok = poolboy:checkin(elogstash_pool, Worker),
        ok = elogstash:send([{<<"message">>, <<"worker">>}]),
        ?assertMatch({ready, 1, 0, 0}, poolboy:status(elogstash_pool))
    after
        ok = application:stop(elogstash),
        ok = application:unload(elogstash),
        ok = gen_tcp:close(LSocket)
    end.

capture(Test) ->
    {timeout, 15, fun() -> with_capture(Test) end}.

with_capture(Test) ->
    ok = logger:add_handler(?MODULE, ?MODULE,
                            #{level => all, config => #{to => self()}}),
    1 = erlang:trace_pattern({gen_tcp, connect, 4}, true, [global]),
    try
        Test()
    after
        erlang:trace_pattern({gen_tcp, connect, 4}, false, [global]),
        ok = logger:remove_handler(?MODULE),
        flush()
    end.

flush() ->
    receive
        {connect_attempt, _, _} -> flush();
        {log, _, _, _} -> flush()
    after 0 -> ok
    end.

%% logger handler callback: forwards each event to the test process.
log(#{level := Level, msg := Msg, meta := Meta}, #{config := #{to := To}}) ->
    To ! {log, maps:get(pid, Meta, undefined), Level, msg_text(Msg)}.

msg_text({report, #{label := {error_logger, _}, format := Format,
                    args := Args}}) ->
    lists:flatten(io_lib:format(Format, Args));
msg_text({report, Report}) -> lists:flatten(io_lib:format("~p", [Report]));
msg_text({string, String}) -> unicode:characters_to_list(String);
msg_text({Format, Args}) -> lists:flatten(io_lib:format(Format, Args)).

start_worker(Port) ->
    Self = self(),
    Relay = spawn(fun() -> relay(Self) end),
    1 = erlang:trace(self(), true, [call, set_on_spawn, monotonic_timestamp,
                                    {tracer, Relay}]),
    {ok, Pid} = elogstash_tcp:start_link({{127,0,0,1}, Port}),
    1 = erlang:trace(self(), false, [all]),
    _ = erlang:monitor(process, Pid),
    {Pid, Relay}.

stop_worker({Pid, Relay}) ->
    ok = gen_server:stop(Pid),
    receive {'DOWN', _, process, Pid, normal} -> ok end,
    exit(Relay, kill).

relay(To) ->
    receive
        {trace_ts, _Pid, call, {gen_tcp, connect, Args}, Ts} ->
            To ! {connect_attempt, Ts, Args},
            relay(To)
    end.

next_attempt(Timeout) ->
    receive {connect_attempt, Ts, _Args} -> Ts
    after Timeout -> error(no_connect_attempt)
    end.

collect_attempts(Ms) ->
    collect_attempts(erlang:monotonic_time(millisecond) + Ms, []).

collect_attempts(Deadline, Acc) ->
    Left = max(0, Deadline - erlang:monotonic_time(millisecond)),
    receive
        {connect_attempt, Ts, Args} ->
            collect_attempts(Deadline, [{Ts, Args} | Acc])
    after Left ->
        lists:reverse(Acc)
    end.

logs(Pid) ->
    receive {log, Pid, Level, Text} -> [{Level, Text} | logs(Pid)]
    after 0 -> []
    end.

assert_alive(Pid) ->
    receive {'DOWN', _, process, Pid, Reason} -> error({worker_down, Reason})
    after 0 -> ?assert(is_process_alive(Pid))
    end.

assert_between(Low, High, Value) ->
    ?assertEqual({Value, true}, {Value, Low =< Value andalso Value =< High}).

ms(Nanoseconds) ->
    Nanoseconds div 1000000.

closed_port() ->
    {LSocket, Port} = listen(),
    ok = gen_tcp:close(LSocket),
    Port.
