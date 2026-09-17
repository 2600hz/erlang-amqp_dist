-module(amqp_dist_acceptor).

-include("amqp_dist.hrl").

-behaviour(gen_server).

-export([init/1
        ,handle_call/3
        ,handle_cast/2
        ,handle_info/2
        ,terminate/2
        ,code_change/3
        ]).

-compile({no_auto_import,[nodes/0]}).

%% ====================================================================
%% API functions
%% ====================================================================
-export([start/2]).
-export([ensure_started/2]).

-export([add_broker/1, add_broker/2]).
-export([parameter/1, set_parameter/2]).
-export([nodes/0]).
-export([is_up/1, connect/1, accept/1]).
-export([stop/0, stop/1]).
-export([acceptor/1, acceptor/2]).

-ifdef(TEST).
-export([best_node/1
        ,node_reachable/1
        ,expire/1
        ,reconnect_eligible/6
        ,maybe_connect/4
        ,default_value/1
        ,decode_frame/1
        ,decode_frame/2
        ]).
-endif.

-define(HEARTBEAT_PERIOD, parameter(heartbeat_period_ms)).
-define(HEARTBEAT_TIMEOUT, parameter(heartbeat_timeout_ms)).
-define(RECONNECT_AFTER, parameter(pause_before_reconnect_ms)).
-define(GEN_SERVER_CALL_TIMEOUT, parameter(server_call_timeout_ms)).

%% m7 (PLAN.md): default_value/1 is the SINGLE source of truth for the
%% operator-tunable env parameters. parameter/1 reads
%% application:get_env(amqp_dist, Param) with this fallback, so the
%% behavior for a param that has NOT been tuned is identical whether or
%% not the amqp_dist .app is loaded -- the .app.src env literals are
%% kept in sync with these clauses (asserted by the m7 EUnit tests).
%% Keep every default_value key here also present (and equal) in
%% src/amqp_dist.app.src.

-define(milliseconds_in_second, 1000).
-define(microseconds_in_second, 1000000).
-define(min_uptime_on_reconnect, parameter(min_uptime_on_reconnect_sec)).
-define(max_uptime_on_reconnect, parameter(max_uptime_on_reconnect_sec)).
-define(min_downtime_on_reconnect, parameter(min_downtime_on_reconnect_sec)).
-define(max_downtime_on_reconnect, parameter(max_downtime_on_reconnect_sec)).
-define(uptime_factor, parameter(uptime_factor)).
-define(downtime_factor, parameter(downtime_factor)).
-define(auto_connect_nodes, parameter(auto_connect_nodes)).

start(Kernel, Name) ->
    gen_server:start({local, ?MODULE}, ?MODULE, [Kernel, Name], []).

%% C1 (PLAN.md): the acceptor is un-supervised and nothing restarts it on
%% crash; net_kernel never re-runs Mod:listen/1. This is the restart hook:
%% start the acceptor by registered name if it is not already running, and
%% return {ok, Pid} either way. The accept loop (amqp_dist:start_accept/2)
%% uses it to self-heal when the acceptor dies (see C1).
ensure_started(Kernel, Name) ->
    case whereis(?MODULE) of
        undefined -> start_acceptor(Kernel, Name);
        Pid ->
            case is_process_alive(Pid) of
                true -> {ok, Pid};
                false ->
                    timer:sleep(50),
                    ensure_started(Kernel, Name)
            end
    end.

start_acceptor(Kernel, Name) ->
    case start(Kernel, Name) of
        {ok, Pid} ->
            {ok, Pid};
        {error, {already_started, Pid}} ->
            %% tiny race: another ensure_started won; adopt its pid if alive
            case is_process_alive(Pid) of
                true -> {ok, Pid};
                false ->
                    timer:sleep(50),
                    start_acceptor(Kernel, Name)
            end;
        Error ->
            Error
    end.

add_broker({Label, Uri}) ->
    add_broker(Label, Uri);
add_broker(Uri) ->
    add_broker(undefined, Uri).

add_broker(Label, Uri) ->
    case catch amqp_uri:parse(Uri) of
        {'EXIT', _R} ->
            ?LOG_ERROR("failed to parse AMQP URI '~s': ~p", [Uri, _R]),
            {'error', 'invalid_uri'};
        {'error', {Info, _}} ->
            ?LOG_ERROR("failed to parse AMQP URI '~s': ~p", [Uri, Info]),
            {'error', 'invalid_uri'};
        {'ok', Params} ->
            case erlang:whereis(?MODULE) of
                undefined -> ok;
                Pid when is_pid(Pid) -> gen_server:call(?MODULE, {add_broker, Label, Uri, Params});
                _Pid -> ok
            end
    end.

init([Kernel, Name]) ->
    link(Kernel),
    process_flag(trap_exit, true),
    erlang:send_after(6000, self(), expire),
    self() ! 'start',
    Node = list_to_binary([atom_to_binary(Name, utf8), "@"
                          ,inet_db:gethostname(), ".", inet_db:res_option(domain)
                          ]),
    {ok, #{kernel => Kernel
          ,nodes => #{}
          ,connections => #{}
          ,pids => #{}
          ,consumer_tags => #{}
          ,this => Node
          ,brokers => #{}
          ,node_started_at => os:system_time(microsecond)
          }
    }.

handle_call({add_broker, Label, Uri, Params}, _From, State) ->
    case add_broker(Label, Uri, Params, State) of
        {ok, NewState} ->
            erlang:send_after(?RECONNECT_AFTER, self(), {connect, Label, Uri, Params}),
            {reply, ok, NewState};
        Error ->
            {reply, Error, State}
    end;

handle_call(nodes, _From, #{nodes := Nodes} = State) ->
    {reply, Nodes, State};

handle_call(state, _From, State) ->
    {reply, State, State};

handle_call(stop, _From, State) ->
    %% m5: explicit-reply stop with reason `normal`. gen_server only
    %% replies to a stop returned from handle_call when the tuple is the
    %% 3-tuple `{stop, Reason, Reply, NewState}` (gen_server.erl
    %% handle_msg, `{ok, {stop, Reason, Reply, NState}}`); a 2-tuple
    %% `{stop, normal, State}` makes the CALLER's gen_server:call exit
    %% `{normal, {gen_server,call,_}}` (verified OTP 28: the `normal`
    %% stop exit signal beats the reply, and `normal` is not one of the
    %% tolerated `shutdown` reasons). amqp_dist:close/1 uses the
    %% caller-visible `ok` reply to confirm the acceptor stopped.
    {stop, normal, ok, State};

handle_call({acceptor, Acceptor}, _From, State) ->
    {reply, ok, State#{acceptor => Acceptor}};

handle_call({is_up, Node}, _From, #{nodes := Nodes} = State) ->
    case maps:get(Node, Nodes, undefined) of
        undefined -> {reply, false, State};
        Map -> {reply, node_reachable(Map), State}
    end;

handle_call({connection, Node}, _From, #{nodes := Nodes, connections := Connections} = State) ->
    case maps:get(Node, Nodes, undefined) of
        undefined ->
            {reply, {error, not_available}, State};
        Map ->
            %% C1: a node entry can (transiently, before the next expire
            %% tick) carry an empty `uris` map; best_node/1 must never
            %% crash the acceptor on it. Reply {error, not_available}, which
            %% amqp_dist:do_setup/6 maps to ?shutdown(Node) (clean false).
            case best_node(Map) of
                {error, _Reason} = Error ->
                    {reply, Error, State};
                {Uri, #{queue := Queue}} ->
                    case maps:get(Uri, Connections, undefined) of
                        undefined -> {reply, {error, no_connection}, State};
                        #{connection := Pid, connection_label := Label} ->
                            case is_process_alive(Pid) of
                                true -> {reply, {ok, {Pid, Label, Queue}}, State};
                                false -> {reply, {error, no_connection}, State}
                            end;
                        _Else -> {reply, {error, no_connection}, State}
                    end
            end
    end;

%% C4 (PLAN.md): labelled-deployment channel/queue recovery asks the
%% acceptor for the broker connection params it is using for a label, so
%% amqp_dist_node:c4_reopen/5 reconnects with the SAME (decrypted)
%% credentials instead of falling back to the `connections` env list.
%% The acceptor's `brokers` map (add_broker/4) keeps the original
%% amqp_uri:parse output per URI together with its connection_label.
handle_call({broker_params, Label}, _From, #{brokers := Brokers} = State) ->
    case find_label_params(Label, Brokers) of
        {ok, Params} -> {reply, {ok, Params}, State};
        error -> {reply, {error, unknown_label}, State}
    end;

handle_call(_Request, _From, State) ->
    {reply, ok, State}.


handle_cast(_Msg, State) ->
    {noreply, State}.


handle_info(expire, #{nodes := Nodes} = State) ->
    NewNodes = expire(Nodes),
    erlang:send_after(3000, self(), expire),
    {noreply, State#{nodes => NewNodes}};

handle_info({#'basic.deliver'{}
            ,#amqp_msg{props = #'P_basic'{correlation_id = This}}
            }
            ,State = #{this := This}) ->
    {noreply, State};

%% @private
%% C2 (PLAN.md): the accept side sits before any dist-cookie challenge --
%% discovery heartbeats, connect frames, and heartbeats are published by
%% ANY AMQP client with access to the broker/vhost. These two handlers
%% consumed untrusted correlation_id/node_id binaries with binary_to_atom
%% (an unbounded atom-creation sink: atom-table exhaustion is a FATAL VM
%% crash on OTP, not system_limit) and decoded broker payloads with
%% unsafe binary_to_term. Both are now gated: node names via
%% safe_node_name/1 (existing-atom-first + shape/length validation),
%% payloads via decode_frame/1 (`safe` + max_payload_size cap).
handle_info({#'basic.deliver'{consumer_tag = ConsumerTag
                             ,exchange = <<"amq.headers">>
                             }
            ,#amqp_msg{props = #'P_basic'{correlation_id = Id
                                         ,reply_to = Queue
                                         ,timestamp = Published
                                         ,headers = Headers
                                         }
                      }
            }
            ,State = #{nodes := Nodes, node_started_at := LocalStarted}) ->
    try
        {<<"node.start">>, _, RemoteStarted} = lists:keyfind(<<"node.start">>, 1, Headers),
        #{consumer_tags := #{ConsumerTag := Uri}} = State,
        Node = safe_node_name(Id),
        Received = os:system_time(microsecond),
        Latency = Received - Published,
        NodeData = maps:get(Node, Nodes, #{}),
        NodeUris = maps:get(uris, NodeData, #{}),
        Data = #{time => erlang:system_time(millisecond)
                ,queue => Queue
                ,latency => Latency
                },
        UriTime = maps:get(Uri, maps:get(time, State, #{}), undefined),
        maybe_connect(UriTime, Node, RemoteStarted, LocalStarted),
        {noreply, State#{nodes => Nodes#{Node => NodeData#{uris => NodeUris#{Uri => Data}, node_started_at => RemoteStarted}}}}
    catch
        error:badarg ->
            ?LOG_WARNING("dropping discovery heartbeat with invalid node name ~p", [Id]),
            {noreply, State};
        _E:_R -> {noreply, State}
    end;

handle_info({#'basic.deliver'{consumer_tag = ConsumerTag
                              ,exchange = <<>>
                              ,routing_key = Queue
                             }
             ,#amqp_msg{props = #'P_basic'{correlation_id = NodeId
                                           ,reply_to = RemoteQueue
                                          }
                        ,payload = Payload
                       }
            }
            ,State = #{acceptor := Acceptor}) ->
    try
        #{consumer_tags := #{ConsumerTag := Uri}} = State,
        #{connections := #{Uri := #{queue := Queue
                                   ,connection := Connection
                                   ,connection_label := Label
                                   }
                          }
         } = State,
        Node = safe_node_name(NodeId),
        case decode_frame(Payload) of
            {ok, {amqp_dist, connect}} ->
                Acceptor ! {connection, Label, Node, Connection, RemoteQueue},
                {noreply, State};
            {ok, _Other} ->
                ?LOG_WARNING("dropping non-connect frame from ~s (~p)", [Node, _Other]),
                {noreply, State};
            badarg ->
                ?LOG_WARNING("dropping malformed connect frame from ~s", [Node]),
                {noreply, State}
        end
    catch
        error:badarg ->
            ?LOG_WARNING("dropping connect frame with invalid node name ~p", [NodeId]),
            {noreply, State};
        _E:_R -> {noreply, State}
    end;

handle_info({#'basic.return'{}, _}, State) ->
    {noreply, State};

handle_info({'heartbeat', Ref, Uri}, #{connections := Connections} = State) ->
    case maps:get(Uri, Connections, undefined) of
        undefined -> {noreply, State};
        #{heartbeat := Ref}=Broker ->
            publish(Broker),
            Reference = erlang:make_ref(),
            _ = erlang:send_after(?HEARTBEAT_PERIOD, self(), {'heartbeat', Reference, Uri}),
            {noreply, State#{connections => Connections#{Uri => Broker#{heartbeat => Reference}}}};
        _Other -> {noreply, State}
    end;

handle_info('start', State) ->
    spawn(fun() -> start_connections() end),
    {noreply, State};

handle_info({#'basic.consume'{}, _Pid}, State) ->
    {noreply, State};

%% @private
handle_info(#'basic.consume_ok'{}, State) ->
    {noreply, State};

handle_info(#'basic.cancel'{consumer_tag = ConsumerTag, nowait = _NoWait}, #{consumer_tags := ConsumerTags} = State) ->
    case maps:get(ConsumerTag, ConsumerTags, undefined) of
        undefined -> {noreply, State};
        Uri -> {noreply, remove(Uri, State)}
    end;

handle_info({'DOWN', Ref, process, Pid, _Reason}, #{refs := Refs, pids := _Pids} = State) ->
    case maps:get(Ref, Refs, undefined) of
        undefined -> {noreply, State};
        Uri -> {noreply, remove(Uri, Pid, State)}
    end;

handle_info({'EXIT', Pid, _Reason}, #{pids := Pids} = State) ->
    case maps:get(Pid, Pids, undefined) of
        undefined -> {noreply, State};
        Uri -> {noreply, remove(Uri, Pid, State)}
    end;

handle_info({connect, undefined, Uri, Params}, State) ->
    ?LOG_INFO("connecting ~s", [Uri]),
    start_broker(undefined, Uri, Params, State),
    {noreply, State};

handle_info({connect, Label, Uri, Params}, State) ->
    ?LOG_INFO("connecting ~s/~s", [Label, Uri]),
    start_broker(Label, Uri, Params, State),
    {noreply, State};

handle_info({reconnect, undefined, Uri, Params}, State) ->
    ?LOG_INFO("reconnecting ~s", [Uri]),
    start_broker(undefined, Uri, Params, State),
    {noreply, State};

handle_info({reconnect, Label, Uri, Params}, State) ->
    ?LOG_INFO("reconnecting ~s/~s", [Label, Uri]),
    start_broker(Label, Uri, Params, State),
    {noreply, State};

handle_info({started, #{uri := Uri
                       ,connection := Connection
                       ,channel := Channel
                       } = Broker0}, State) ->
    Connections = maps:get(connections, State, #{}),
    ConsumerTags = maps:get(consumer_tags, State, #{}),
    Refs = maps:get(refs, State, #{}),
    Pids = maps:get(pids, State, #{}),

    Broker = #{consumer_tag := ConsumerTag
              ,connection_ref := ConnectionRef
              ,channel_ref := ChannelRef
              } = handle_started_routines(Broker0),

    Time = maps:get(time, State, #{}),
    UriTime = maps:get(Uri, Time, #{}),

    {noreply, State#{connections => Connections#{Uri => Broker}
                    ,consumer_tags => ConsumerTags#{ConsumerTag => Uri}
                    ,refs => Refs#{ConnectionRef => Uri, ChannelRef => Uri}
                    ,pids => Pids#{Connection => Uri, Channel => Uri}
                    ,time => maps:put(Uri, update_uri_downtime(UriTime), Time)
                    }
    };

handle_info(_Info, State) ->
    ?LOG_DEBUG("unhandled message : ~p => ~p", [_Info, State]),
    {noreply, State}.

terminate(_Reason, #{connections := Connections} = _State) ->
    %% C1/m5: on acceptor shutdown stop the broker connections it owns so
    %% a restart (ensure_started) does not leak the old ones. stop_amqp
    %% tolerates dead pids/channels.
    maps:foreach(fun(_Uri, Broker) ->
                         catch stop_amqp(Broker#{no_cancel => true})
                 end, Connections),
    ?LOG_INFO("amqp_dist acceptor terminated with reason : ~p", [_Reason]).

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

acceptor(Acceptor) ->
    gen_server:call(?MODULE, {acceptor, Acceptor}).

acceptor(Pid, Acceptor) ->
    gen_server:call(Pid, {acceptor, Acceptor}).

nodes() ->
   gen_server:call(?MODULE, nodes).

expire(Nodes) ->
    Now = erlang:system_time(millisecond),
    {Now, ALive} = maps:fold(fun expire_node/3, {Now, #{}}, Nodes),
    ALive.

expire_node(Node, Data, {Now, Nodes}=Acc) ->
    {Now, NewConnections} = maps:fold(fun expire_connection/3, {Now, #{}}, maps:get(uris, Data, #{})),
    case maps:size(NewConnections) of
        0 -> Acc;
        _ -> {Now, Nodes#{Node => Data#{uris => NewConnections}}}
    end.

expire_connection(Pid, #{time := Time}=Connection, {Now, Connections}=Acc) ->
    case Now - Time > ?HEARTBEAT_TIMEOUT of
        true -> Acc;
        false -> {Now, Connections#{Pid => Connection}}
    end.

is_up(Node) ->
    case whereis(?MODULE) of
        undefined -> false;
        Pid when is_pid(Pid) ->
            case is_process_alive(Pid) of
                true ->
                    try gen_server:call(Pid, {is_up, Node}, ?GEN_SERVER_CALL_TIMEOUT) of
                        Alive when is_boolean(Alive) -> Alive;
                        _NotABool -> false
                    catch
                        _:_:_ -> false
                    end;
                false -> false
            end;
        _Else -> false
    end.

connect(Node) ->
    %% C1: a dead acceptor must fail cleanly (setup exits via ?shutdown ->
    %% connect_node false), not crash the do_setup process with noproc.
    %% m1 (PLAN.md): the acceptor call is bounded with net_kernel:connecttime()
    %% (the per-connection setup budget, exported by net_kernel since OTP 19;
    %% net_kernel.erl 26:81 / 27:130 / 28:134) instead of the gen_server
    %% 5 s default -- the default fires before the 7 s OTP setup timer on a
    %% slow broker with a non-OTP caller exit. connect/1 is only reached
    %% from do_setup/6 (a setup process), where connecttime() returns the
    %% exact value net_kernel passed to Mod:setup/5 (verified across
    %% 26.2.5/27.3.4.15/28.5.0.4: connecttime/0 reads kernel net_setuptime,
    %% clamped at 120 s, default ?SETUPTIME 7000; #state.connecttime is
    %% stored at init/1 and the full value is passed to Mod:setup/5).
    try gen_server:call(?MODULE, {connection, Node}, net_kernel:connecttime()) of
        {ok, {ConnectionPid, Label, Queue}} ->
            amqp_dist_node:start(ConnectionPid, Label, Node, Queue, 'connect');
        Error ->
            Error
    catch
        %% C1: a dead acceptor or a timeout both fail cleanly; a timeout
        %% while the acceptor is alive is a genuine {error, timeout} (the
        %% setup process then exits via ?shutdown -> connect_node false)
        %% instead of a caller-side exit.
        exit:{timeout, {gen_server, call, _}} -> {error, timeout};
        _:_ -> {error, not_available}
    end.

%% C1: never crash on an empty `uris` map (hd([]) -> badarg used to kill
%% the acceptor). Empty => {error, not_available}; otherwise the lowest
%% latency entry. TEST-gated export lets the EUnit suite pin this.
best_node(Map) ->
    case maps:to_list(maps:get(uris, Map, #{})) of
        [] -> {error, not_available};
        Uris -> hd(lists:sort(fun best_node/2, Uris))
    end.

best_node({_, #{latency := L1}}, {_, #{latency := L2}}) ->
    L2 > L1.

%% C1: a node is "up" only while it has at least one live broker/uris
%% entry. expire/1 drops empty-`uris` nodes entirely, so this is the
%% defensive twin of that invariant (and keeps select/1 == is_up/1
%% consistent even if an empty-uris entry ever appears transiently).
node_reachable(Map) ->
    maps:is_key(uris, Map) andalso map_size(maps:get(uris, Map, #{})) > 0.

accept({Label, Node, Connection, Queue}) ->
    amqp_dist_node:start(Connection, Label, Node, Queue, 'accept').

open_channel(Broker = #{connection := Connection
                       ,uri := Uri
                       ,server := Pid
                       }) ->
    ?LOG_INFO("opening channel  ~s : ~p : ~p", [Uri, Connection, Pid]),
    {ok, Channel} = amqp_connection:open_channel(Connection, {amqp_direct_consumer, [Pid]}),
    ?LOG_INFO("channel opened  ~s : ~p : ~p : ~p", [Uri, Connection, Pid, Channel]),
    ChannelRef = erlang:monitor(process, Channel),
    ConnectionRef = erlang:monitor(process, Connection),
    
    Broker#{channel => Channel
           ,channel_ref => ChannelRef
           ,connection_ref => ConnectionRef
           }.

set_exchange(Broker) ->
    Broker#{exchange => <<"amq.headers">>}.

queue_declare_cmd(Broker) ->
    #'queue.declare'{exclusive = true
                    ,auto_delete = true
                    ,queue = queue_name(Broker)
                    }.

queue_name(#{connection_label := undefined}) ->
    list_to_binary(["amqp_dist_acceptor-", atom_to_list(node()), "-", pid_to_list(self())]);
queue_name(#{connection_label := Label}) ->
    list_to_binary(["amqp_dist_acceptor-", atom_to_list(Label), "-", atom_to_list(node()), "-", pid_to_list(self())]).

declare_queue(Broker = #{channel := Channel}) ->
    #'queue.declare_ok'{queue = Q} = amqp_channel:call(Channel, queue_declare_cmd(Broker)),
    Broker#{queue => Q}.

bind_queue(Broker = #{channel := Channel, exchange := Exchange, queue := Q}) ->
    #'queue.bind_ok'{} =
        amqp_channel:call(Channel, #'queue.bind'{queue = Q
                                                ,exchange = Exchange
                                                ,arguments = [{<<"distribution.ping">>, bool, true}]
                                                }),
    Broker.

consume_queue(Broker = #{channel := Channel, queue := Q}) ->
    #'basic.consume_ok'{consumer_tag = ConsumerTag} =
        amqp_channel:call(Channel, #'basic.consume'{queue = Q, no_ack = true, no_local = true}),
    Broker#{consumer_tag => ConsumerTag}.

return_handler(#{channel := Channel, server := Server}) ->
    amqp_channel:register_return_handler(Channel, Server).

handle_started_routines(Broker = #{}) ->
    Routines = [fun start_monitor/1
               ,fun start_heartbeat/1
               ],
    lists:foldl(fun handle_started_routine/2, Broker, Routines).

handle_started_routine(Fun, Broker) -> Fun(Broker).

start_monitor(Broker = #{connection := Connection, channel := Channel}) ->
    ConnectionRef = erlang:monitor(process, Connection),
    ChannelRef = erlang:monitor(process, Channel),
    Broker#{connection_ref => ConnectionRef, channel_ref => ChannelRef}.

start_heartbeat(Broker = #{connection_label := Label}) ->
    case parameter(heartbeat_labels) of
        undefined ->
            do_start_heartbeat(Broker);
        Labels ->
            case lists:member(Label, Labels) of
                true -> do_start_heartbeat(Broker);
                false -> Broker
            end
    end;
start_heartbeat(Broker = #{}) ->
    do_start_heartbeat(Broker).

do_start_heartbeat(Broker = #{uri := Uri}) ->
    Reference = erlang:make_ref(),
    erlang:send_after(?HEARTBEAT_PERIOD, self(), {'heartbeat', Reference, Uri}),
    Broker#{heartbeat => Reference}.

start_broker(Label, Uri, Params, #{node_started_at := Start}) ->
    case amqp_connection_start(Params) of
        {ok, Pid} ->
            ?LOG_INFO("started connection to ~s : ~p", [Uri, Pid]),
            Broker = #{params => Params
                      ,connection => Pid
                      ,connection_label => Label
                      ,uri => Uri
                      ,node_started_at => Start
                      ,server => self()
                      },
            spawn(fun() -> start_amqp(Broker) end);
        Error ->
            ?LOG_WARNING("connection start returned => ~p", [Error]),
            erlang:send_after(?RECONNECT_AFTER, self(), {reconnect, Label, Uri, Params})
    end.

amqp_connection_start(Params) ->
    try
        amqp_connection:start(Params)
    catch
        _E:Reason:_ST ->
            ?LOG_ERROR("error starting amqp connection : ~p", [{_E, Reason}]),
            {error, Reason}
    end.

start_amqp(#{uri := Uri
            ,server := Server
            ,connection := Connection
            ,connection_label := Label
            ,params := Params
            } = Broker0) ->
    Routines = [fun open_channel/1
               ,fun return_handler/1
               ,fun set_exchange/1
               ,fun declare_queue/1
               ,fun bind_queue/1
               ,fun consume_queue/1
               ],
    try
        Broker = lists:foldl(fun broker_fold/2, Broker0, Routines),
        Server ! {started, Broker}
    catch
        _E:Reason:_ST ->
            ?LOG_ERROR("error starting amqp : ~p", [{_E, Reason}]),
            catch(amqp_connection:close(Connection)),
            erlang:send_after(?RECONNECT_AFTER, Server, {reconnect, Label, Uri, Params}),
            {error, Reason}
    end.

broker_fold(Fun, Broker) ->
    case Fun(Broker) of
       #{} = Updated -> Updated;
       _ -> Broker
    end.

stop_amqp(Broker) ->
    Routines = [fun stop_amqp_log/1
               ,fun cancel_heartbeat/1
               ,fun remove_monitors/1
               ,fun cancel_consume/1
               ,fun unregister_handler/1
               ,fun close_channel/1
               ,fun close_connection/1
               ],
    lists:foldl(fun broker_fold/2, Broker, Routines).

stop_amqp_log(#{connection := Connection
               ,channel := Channel
               }) ->
    ?LOG_INFO("closing connection ~p : ~p", [Connection, Channel]);
stop_amqp_log(#{connection := Connection}) ->
    ?LOG_INFO("closing connection ~p", [Connection]).

cancel_heartbeat(Broker = #{heartbeat := Timer}) ->
    erlang:cancel_timer(Timer),
    maps:without([heartbeat], Broker);
cancel_heartbeat(Broker) -> Broker.

cancel_consume(Broker = #{no_cancel := true}) ->
    maps:without([consumer_tag, no_cancel], Broker);
cancel_consume(Broker = #{connection := Connection
                         ,channel := Channel
                         ,consumer_tag := ConsumerTag
                         })
  when is_pid(Connection)
  andalso is_pid(Channel) ->
    _ = case is_process_alive(Connection)
            andalso is_process_alive(Channel)    
        of
            true ->
                #'basic.cancel_ok'{consumer_tag = ConsumerTag} =
                    amqp_channel:call(Channel, #'basic.cancel'{consumer_tag = ConsumerTag});
            false -> ok
        end,
    maps:without([consumer_tag], Broker);
cancel_consume(Broker) ->
    maps:without([consumer_tag, no_cancel], Broker).

remove_monitors(Broker = #{channel_ref := ChannelRef
                          ,connection_ref := ConnectionRef
                          }) ->
    erlang:demonitor(ChannelRef),
    erlang:demonitor(ConnectionRef),
    maps:without([channel_ref,connection_ref], Broker).
    
unregister_handler(#{connection := Connection
                    ,channel := Channel
                    })
  when is_pid(Connection)
  andalso is_pid(Channel) ->
    case is_process_alive(Connection)
        andalso is_process_alive(Channel)
    of
        true -> amqp_channel:unregister_return_handler(Channel);
        false -> ok
    end;
unregister_handler(Broker) -> Broker.

close_connection(Broker = #{connection := Connection}) ->
    catch(amqp_connection:close(Connection)),
    maps:without([connection], Broker).

close_channel(Broker = #{connection := Connection
                        ,channel := Channel
                        })
  when is_pid(Connection)
  andalso is_pid(Channel) ->
    _ = case is_process_alive(Connection)
            andalso is_process_alive(Channel)
        of
            true -> catch(amqp_channel:close(Channel));
            false -> ok
        end,
    maps:without([channel], Broker);
close_channel(Broker) ->
    maps:without([channel], Broker).

%% C2: envelope decoder used by the discovery/connect handlers. Bounded
%% decode (`max_payload_size` cap) with the OTP `safe` option: no atoms,
%% funs, refs, or export entries are ever created from a pre-auth broker
%% payload. Returns {ok, Term} or badarg (callers drop/malformed-log the
%% frame).
%%
%% m4 (PLAN.md): the raw (non-base64) ETF envelope -- the same wire
%% change as amqp_dist_node:decode_frame/1. The discovery heartbeat
%% pings this module publishes/receives are the most frequent frames in
%% the carrier, so dropping nearly half their wire bytes (base64 4/3
%% expansion on keep-alive-sized control terms) is the dominant m4 win.
%% The self-delimiting ETF framing plus the broker's per-message framing
%% preserves the frame boundary; a corrupt/truncated body raises badarg
%% (fail closed) exactly as a base64 decode failure did pre-m4.
-spec decode_frame(binary()) -> {ok, term()} | badarg.
decode_frame(Payload) ->
    decode_frame(Payload, max_payload_size()).

decode_frame(Payload, Max)
  when byte_size(Payload) > Max ->
    badarg;
decode_frame(Payload, _Max) ->
    try binary_to_term(Payload, [safe]) of
        Term -> {ok, Term}
    catch
        error:badarg -> badarg
    end.

%% C2: operator-tunable maximum decoded payload size (bytes) to decode
%% from a pre-auth AMQP delivery; default 64 MiB. Broker frame_max is a
%% per-frame limit, NOT a message-size bound (bodies are reassembled
%% across frames), so the carrier enforces its own cap.
-spec max_payload_size() -> pos_integer().
max_payload_size() ->
    %% m7: single source of truth -- parameter/1 (get_env fallback to
    %% default_value/1 below); a loaded .app.src env carries the same.
    amqp_dist_acceptor:parameter(max_payload_size).

publish(#{heartbeat := false}) -> 'ok';
publish(#{state := error}) ->
    ?LOG_INFO("not publishing due to connection error");
publish(#{channel := Channel, queue := Q, exchange := X, node_started_at := Start, connection_label := Label}) ->
    Props = #'P_basic'{correlation_id = atom_to_binary(node(), utf8)
                      ,reply_to = Q
                      ,timestamp = os:system_time(microsecond)
                      ,headers = [{<<"distribution.ping">>, bool, true}
                                 ,{<<"node.start">>, timestamp, Start}
                                 ]
                      },
    Publish = #'basic.publish'{exchange = X},
    log_publishing_ping(parameter(log_publishing_ping_to_label), Label),
    catch amqp_channel:call(Channel, Publish, #amqp_msg{props = Props}).

log_publishing_ping(_, undefined) -> ok;
log_publishing_ping(true, Label) ->
    ?LOG_INFO("publishing distribution ping to ~s", [Label]);
log_publishing_ping(_Other, _Label) -> ok.


stop() ->
    gen_server:call(?MODULE, stop).

stop(Pid) ->
    gen_server:call(Pid, stop).

start_connections() ->
    lists:foreach(fun add_broker/1, parameter(connections)).

%% C3: the reconnect throttle. UriTime is a per-URI history map from the
%% `time` state slot, filled in by update_uri_downtime/1 (on broker
%% connect) and update_uri_uptime/1 (on broker disconnect):
%%
%%   connected_at      monotonic_time(microsecond) when the broker
%%                     connection came up
%%   disconnected_at   monotonic_time(microsecond) when it went down
%%   last_uptime       last observed uptime, microseconds
%%   last_downtime     last observed downtime, microseconds
%%   uptimes/downtimes growing maps of (timestamp => duration) used
%%                     for future refinements
%%
%% The gate converts both clocks and history to (whole) seconds first,
%% so all mixed-unit comparisons in the backoff formula are exact. This
%% is the pure helper behind the throttled clause of maybe_connect/4;
%% it is only meaningful for a URI that has been through at least one
%% complete connect/disconnect cycle (the fields it reads are set
%% together by update_uri_uptime/1 on the first disconnect). Any other
%% shape -- including a bare #{connected_at => ...} left by
%% update_uri_downtime/1's first clause -- is "not throttled" (falls
%% through to the unconditional/discovery path), which preserves the
%% first-discovery reconnect semantics.
reconnect_eligible(#{last_uptime := LastUptimeUS
                    ,last_downtime := LastDowntimeUS
                    ,connected_at := _ConnectedAtUS
                    }
                   ,MinUptimeSec, MaxUptimeSec
                   ,_MinDowntimeSec, MaxDowntimeSec
                   ,ElapsedSec) ->
    %% NOTE: MinDowntimeSec is part of the documented bounds but, exactly
    %% like the original formula, only MinUptimeSec floors the elapsed
    %% time; the downtime bound only appears via the factor/max branch.
    LastUptimeSec = LastUptimeUS div ?microseconds_in_second,
    LastDowntimeSec = LastDowntimeUS div ?microseconds_in_second,
    ElapsedSec > MinUptimeSec
        andalso (?uptime_factor * LastUptimeSec < ElapsedSec
                 orelse LastUptimeSec > MaxUptimeSec)
        andalso (?downtime_factor * LastDowntimeSec < ElapsedSec
                 orelse LastDowntimeSec > MaxDowntimeSec);
reconnect_eligible(_, _, _, _, _, _) ->
    %% No complete history yet (fresh URI, or the stale ms `connected_at`
    %% half-history): never throttle, fall through to discovery/auto-connect.
    true.

maybe_connect(undefined, Node, RemoteStarted, LocalStarted) ->
    maybe_connect(Node, RemoteStarted, LocalStarted);
maybe_connect(UriTime = #{last_uptime := _LastUptimeUS
                         ,last_downtime := _LastDowntimeUS
                         ,connected_at := ConnectedAtUS
                         }, Node, RemoteStarted, LocalStarted) ->
    %% C3: Now > ConnectedAt for same-unit monotonic values (OTP
    %% guarantees non-decreasing monotonic_time), so (Now - ConnectedAt)
    %% is the (non-negative) time since the current broker connection
    %% came up. The old code had it backwards ((ConnectedAt - Now) is
    %% always negative) and mixed ms (`update_uri_downtime` first clause)
    %% with µs (`update_uri_uptime`), which made the throttled branch
    %% permanently dead. Units are now consistent: monotonic µs.
    Now = erlang:monotonic_time(microsecond),
    ElapsedInSeconds = (Now - ConnectedAtUS) div ?microseconds_in_second,
    case reconnect_eligible(UriTime
                           ,?min_uptime_on_reconnect, ?max_uptime_on_reconnect
                           ,?min_downtime_on_reconnect, ?max_downtime_on_reconnect
                           ,ElapsedInSeconds)
    of
        true -> maybe_connect(Node, RemoteStarted, LocalStarted);
        false -> ok
    end;
maybe_connect(#{}, Node, RemoteStarted, LocalStarted) ->
    maybe_connect(Node, RemoteStarted, LocalStarted).

maybe_connect(Node, Started, Started) ->
    case ?auto_connect_nodes
        andalso Node < node()
        andalso not lists:member(Node, erlang:nodes())
    of
        true -> auto_connect(Node);
        false -> ok
    end;
maybe_connect(Node, RemoteStarted, LocalStarted) ->
  case ?auto_connect_nodes
      andalso LocalStarted < RemoteStarted
      andalso not lists:member(Node, erlang:nodes())
    of
      true -> auto_connect(Node);
      false -> ok
  end.

auto_connect(Node) ->
    spawn(auto_connect_fun(Node)).

auto_connect_fun(Node) ->
    fun() ->
        connect_node(Node)
    end.

connect_node(Node) ->
    handle_connect_result(net_kernel:connect_node(Node), Node).

handle_connect_result(true, Node) ->
    ?LOG_INFO("connected to ~s", [Node]);
handle_connect_result(false, Node) ->
    ?LOG_INFO("connection to ~s failed", [Node]);
handle_connect_result(ignored, Node) ->
    ?LOG_INFO("connection to ~s ignored as local node is not alive", [Node]).

remove(Uri, State) ->
    #{connections := #{Uri := Broker}} = State,
    #{connection := Connection} = Broker,
    remove(Uri, Connection, State).

remove(Uri, _Pid, #{refs := Refs, consumer_tags := ConsumerTags, pids := Pids} = State) ->
    #{connections := #{Uri := Broker} = Connections} = State,
    #{connection := Connection
     ,connection_label := Label
     ,channel := Channel
     ,consumer_tag := ConsumerTag
     ,connection_ref := ConnectionRef
     ,channel_ref := ChannelRef
     ,params := Params
     } = Broker,
    catch(stop_amqp(Broker#{no_cancel => true})),
    erlang:send_after(5000, self(), {reconnect, Label, Uri, Params}),
    Time = maps:get(time, State, #{}),
    UriTime = maps:get(Uri, Time, #{}),
    State#{connections => maps:without([Uri], Connections)
          ,refs => maps:without([ConnectionRef, ChannelRef], Refs)
          ,consumer_tags => maps:without([ConsumerTag], ConsumerTags)
          ,pids => maps:without([Connection, Channel], Pids)
          ,time => maps:put(Uri, update_uri_uptime(UriTime), Time)
          }.

%% C3: all per-URI bookkeeping in this map is monotonic microseconds so
%% the throttle arithmetic in maybe_connect/4 and reconnect_eligible/6 is
%% unit-consistent (the first clause used to mix ms here with µs in
%% update_uri_uptime/1, 1000x corruption per reconnect cycle).
update_uri_downtime(#{disconnected_at := Disconnected} = UriTime) ->
    Now = erlang:monotonic_time(microsecond),
    DownTime = Now - Disconnected,
    Update = #{connected_at => Now
              ,last_downtime => DownTime
              ,downtimes => maps:put(Now, DownTime, maps:get(downtimes, UriTime, #{}))
              },
    maps:merge(UriTime, Update);
update_uri_downtime(#{} = UriTime) ->
    Now = erlang:monotonic_time(microsecond),
    maps:put(connected_at, Now, UriTime).

update_uri_uptime(#{connected_at := Connected} = UriTime) ->
    Now = erlang:monotonic_time(microsecond),
    UpTime = Now - Connected,
    Update = #{disconnected_at => Now
              ,last_uptime => UpTime
              ,uptimes => maps:put(Now, UpTime, maps:get(uptimes, UriTime, #{}))
              },
    maps:merge(UriTime, Update);
update_uri_uptime(#{} = UriTime) ->
    Now = erlang:monotonic_time(microsecond),
    maps:put(disconnected_at, Now, UriTime).

add_broker(Label, Uri, Params, #{brokers := Brokers} = State) ->
    case maps:get(Uri, Brokers, undefined) of
        undefined ->
            {ok, State#{brokers => Brokers#{Uri => #{connection_label => Label, params => Params}}}};
        _Exists ->
            {error, duplicated_broker_uri}
    end.

%% C4: find the amqp_params stored under a broker URI that carries the
%% connection_label. Only one URI per broker ("duplicated_broker_uri" is
%% rejected by add_broker/4), so the label lookup resolves to that URI.
find_label_params(Label, Brokers) ->
    case maps:fold(fun(Uri, #{connection_label := L, params := P}, Acc)
                    when L =:= Label ->
                           [{Uri, P} | Acc];
                       (_Uri, _Broker, Acc) ->
                           Acc
                   end, [], Brokers) of
        [] -> error;
        [{_Uri, Params} | _] -> {ok, Params}
    end.

parameter(Param) ->
    application:get_env(amqp_dist, Param, default_value(Param)).

default_value(auto_connect_nodes) -> true;
default_value(connections) -> [];
default_value(connection_timeout_ms) -> 10000;
default_value(heartbeat_labels) -> undefined;
default_value(heartbeat_timeout_ms) -> 60000;
default_value(heartbeat_period_ms) -> 45000;
default_value(pause_before_reconnect_ms) -> 15000;
default_value(server_call_timeout_ms) -> 750;
default_value(log_publishing_ping_to_label) -> false;
default_value(min_uptime_on_reconnect_sec) -> 20;
default_value(max_uptime_on_reconnect_sec) -> 120;
default_value(min_downtime_on_reconnect_sec) -> 20;
default_value(max_downtime_on_reconnect_sec) -> 120;
default_value(uptime_factor) -> 1.5;
default_value(downtime_factor) -> 1.5;
%% C2/m7: max_payload_size is an env parameter like the others; central
%% default_value/1 is the source of truth (the `.app.src` env ships the
%% same literal; the m7 EUnit asserts the agreement).
default_value(max_payload_size) -> ?AMQP_DIST_MAX_PAYLOAD_DEFAULT;
default_value(_) -> undefined.

set_parameter(Param, Value) ->
    application:set_env(amqp_dist, Param, Value).

%% C2: guarded node-name interning shared with amqp_dist_node. All
%% pre-auth names go through here; see amqp_dist_node:safe_node_name/1
%% for the KDoc.
-spec safe_node_name(binary()) -> atom().
safe_node_name(Name) ->
    amqp_dist_node:safe_node_name(Name).
