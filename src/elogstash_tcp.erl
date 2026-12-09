%% @doc Creates a server to handle a client connection to a TCP logstash
%%      server.
%%      The module is responsible of creating the connection, send the
%%      information to the logstash server and format that information
%%      correctly in a JSON format.
%% @end
-module(elogstash_tcp).
-author("Manuel Rubio <manuel@altenwald.com>").
-compile([warnings_as_errors]).

-behaviour(poolboy_worker).
-behaviour(gen_server).

-export([
    start_link/1,
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    code_change/3,
    terminate/2
]).

-ifdef(TEST).
-export([jitter/1, next_backoff/1]).
-endif.

-define(CONNECT_OPTS, [binary, {packet, 0}, {active, once}]).
-define(CONNECT_TIMEOUT, 5000).
-define(MIN_BACKOFF, 1000).
-define(MAX_BACKOFF, 60000).

-record(state, {
    socket :: gen_tcp:socket() | undefined,
    host :: inet:socket_address(),
    port :: inet:port_number(),
    backoff = ?MIN_BACKOFF :: pos_integer(),
    dropped = 0 :: non_neg_integer(),
    down = false :: boolean()
}).


-spec start_link({inet:socket_address(), inet:port_number()}) -> {ok, pid()}.
%% @doc generates a client to send data to the logstash server.
start_link({Host, Port}) ->
    {ok, _PID} = gen_server:start(?MODULE, {Host, Port}, []).


-spec init({inet:socket_address(), inet:port_number()}) -> {ok, #state{}}.
%% @doc initialize the process to send information data to logstash.
init({Host, Port}) ->
    self() ! connect,
    {ok, #state{
        host = Host,
        port = Port
    }}.


-spec handle_call(Request :: term(), From :: {pid(), Tag :: term()},
                      State :: term()) ->
    {reply, Reply :: term(), NewState :: term()} |
    {reply, Reply :: term(), NewState :: term(), timeout() | hibernate} |
    {noreply, NewState :: term()} |
    {noreply, NewState :: term(), timeout() | hibernate} |
    {stop, Reason :: term(), Reply :: term(), NewState :: term()} |
    {stop, Reason :: term(), NewState :: term()}.
%% @doc handle synchronous information sent via gen_server:call/2 function.
handle_call(_Request, _From, State) ->
    {reply, ok, State}.


-spec handle_cast(Request :: term(), State :: term()) ->
    {noreply, NewState :: term()} |
    {noreply, NewState :: term(), timeout() | hibernate} |
    {stop, Reason :: term(), NewState :: term()}.
%% @doc handle asynchronous information sent via gen_server:cast/2 function.
handle_cast(Request, #state{socket = undefined, dropped = Dropped} = State)
        when is_list(Request) orelse is_map(Request) ->
    {noreply, State#state{dropped = Dropped + 1}};

handle_cast(Request, #state{socket = Socket} = State) when is_list(Request)
                                                    orelse is_map(Request) ->
    JSON = elogstash_json:prepare(Request),
    case gen_tcp:send(Socket, JSON) of
        ok ->
            {noreply, State};
        {error, Reason} ->
            Lost = connection_lost(Reason, State),
            {noreply, Lost#state{dropped = Lost#state.dropped + 1}}
    end.


-spec handle_info(Info :: timeout() | term(), State :: term()) ->
    {noreply, NewState :: term()} |
    {noreply, NewState :: term(), timeout() | hibernate} |
    {stop, Reason :: term(), NewState :: term()}.
handle_info(connect, State = #state{socket = undefined,
                                    host = Host, port = Port}) ->
    case gen_tcp:connect(Host, Port, ?CONNECT_OPTS, ?CONNECT_TIMEOUT) of
        {ok, Socket} ->
            {noreply, connected(State#state{socket = Socket})};
        {error, _Reason} when State#state.down ->
            {noreply, schedule_connect(State)};
        {error, Reason} ->
            error_logger:warning_msg("~w: Cannot connect to ~p:~w due to ~w, "
                                     "retrying.",
                                     [?MODULE, Host, Port, Reason]),
            {noreply, schedule_connect(State#state{down = true})}
    end;

%% @doc handle raw messages arrived to the process using erlang:send/2 or '!'.
handle_info({tcp, Socket, _Data}, #state{socket = Socket} = State) ->
    %% we shouldn't receive anything via Socket
    {stop, normal, State};

handle_info({tcp_error, Socket, Reason}, #state{socket = Socket} = State) ->
    {noreply, connection_lost(Reason, State)};

handle_info({tcp_closed, Socket}, #state{socket = Socket} = State) ->
    {noreply, connection_lost(closed, State)};

%% Leftovers from a socket that was already closed.
handle_info({tcp, _OldSocket, _Data}, State) ->
    {noreply, State};

handle_info({tcp_error, _OldSocket, _Reason}, State) ->
    {noreply, State};

handle_info({tcp_closed, _OldSocket}, State) ->
    {noreply, State}.


-spec terminate(Reason :: (normal | shutdown | {shutdown, term()} |
                          term()),
                State :: term()) -> ok.
%% @doc called when the process finished in a controlled way (using stop in the
%%      previous callbacks).
%% @end
terminate(_Reason, #state{socket = undefined}) ->
    ok;
terminate(_Reason, #state{socket = Socket}) ->
    ok = gen_tcp:close(Socket).


-spec code_change(OldVsn :: (term() | {down, term()}), State :: term(),
                  Extra :: term()) ->
    {ok, NewState :: term()}.
%% @doc called when a hot update is performed.
code_change(_OldVsn, State, _Extra) ->
    {ok, State}.


-spec connected(#state{}) -> #state{}.
connected(#state{down = false} = State) ->
    State;
connected(#state{host = Host, port = Port, dropped = Dropped} = State) ->
    error_logger:info_msg("~w: Reconnected to ~p:~w, dropped ~w messages "
                          "while disconnected.",
                          [?MODULE, Host, Port, Dropped]),
    State#state{backoff = ?MIN_BACKOFF, dropped = 0, down = false}.


-spec connection_lost(Reason :: term(), #state{}) -> #state{}.
connection_lost(Reason, #state{socket = Socket, host = Host,
                               port = Port} = State) ->
    ok = gen_tcp:close(Socket),
    error_logger:warning_msg("~w: Connection to ~p:~w lost due to ~w, "
                             "reconnecting.", [?MODULE, Host, Port, Reason]),
    schedule_connect(State#state{socket = undefined, down = true}).


-spec schedule_connect(#state{}) -> #state{}.
schedule_connect(#state{backoff = Backoff} = State) ->
    erlang:send_after(jitter(Backoff), self(), connect),
    State#state{backoff = next_backoff(Backoff)}.


-spec jitter(pos_integer()) -> pos_integer().
%% Spread by up to 20% either way so the pool's workers do not retry in step.
jitter(Delay) ->
    Spread = Delay div 5,
    Delay - Spread + rand:uniform(2 * Spread + 1) - 1.


-spec next_backoff(pos_integer()) -> pos_integer().
next_backoff(Backoff) ->
    min(2 * Backoff, ?MAX_BACKOFF).
