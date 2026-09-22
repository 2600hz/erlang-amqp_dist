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

%% T8 (PLAN.md): node-name ownership claim / verification, used from
%% amqp_dist:listen/1,2. hold_name_claim/2 is the VM-lifetime claim: it
%% declares the exclusive name queue on a dedicated raw-socket holder
%% process (NOT on the acceptor's broker connection), so an acceptor
%% self-heal (C1) can never self-collide with it and a same-name second
%% VM is refused at listen time. verify_name/2,3 is the pure probe
%% (used for introspection / tests); raw_probe/1 is the boot-safe AMQP
%% 0-9-1 client (no OTP apps).
-export([verify_name/2, verify_name/3, raw_probe/1]).
-export([hold_name_claim/2, release_name_claim/0]).

%% The VM-lifetime claim holder's identity key in the persistent store.
-define(NAME_CLAIM_KEY, {?MODULE, name_claim}).

-ifdef(TEST).
-export([best_node/1
        ,node_reachable/1
        ,expire/1
        ,reconnect_eligible/6
        ,maybe_connect/4
        ,default_value/1
        ,decode_frame/1
        ,decode_frame/2
        ,claim_queue_name/2
        ,claim_node_name/2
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

handle_info({#'basic.consume'{}, _Pid}, State) ->
    {noreply, State};

%% @private
handle_info(#'basic.consume_ok'{}, State) ->
    {noreply, State};

handle_info('start', State) ->
    %% T8: post-boot duplicate-name re-claim. The listen-time claim
    %% (amqp_dist:do_listen) runs before the broker is reachable when
    %% this carrier boots AHEAD of its broker (fail-open). Now that the
    %% broker may be up, (re)claim the VM-lifetime name: the
    %% persistent_term idempotence means a VM that already holds the
    %% claim (the normal case) is a no-op, while a VM that booted
    %% unclaimed because the broker was down now takes the claim -- and
    %% if another VM holds it, THIS VM fails the boot with the canonical
    %% inet_tcp "name seems to be in use" message + exit 1, before
    %% publishing a single discovery heartbeat. A still-unreachable
    %% broker fails open (the acceptor reconnect loop re-invokes this
    %% path's start_connections; a later reconnect to a broker that now
    %% shows the name taken halts the same way).
    _ = start_name_claim_check(),
    spawn(fun() -> start_connections() end),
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

    %% T8: re-claim on every broker connection established. This is the
    %% authoritative post-boot duplicate gate for a VM that booted
    %% AHEAD of its broker (listen-time claim failed open): now that a
    %% broker connection actually exists, (re)take the VM-lifetime name
    %% claim. hold_name_claim is idempotent per VM (persistent_term) so
    %% an acceptor C1 self-heal restart re-running this is a NO-OP
    %% against this VM's own still-held claim -- it can never
    %% 405/halt during C1. It returns duplicate ONLY when a DIFFERENT
    %% live VM genuinely owns the name -> this VM must fail the boot
    %% with the canonical inet_tcp message + exit 1 (nothing published:
    %% the claim was taken before the first discovery heartbeat).
    Name = atom_to_list(node()),
    case catch amqp_dist_acceptor:hold_name_claim(Name, host_part()) of
        duplicate ->
            NameStr = atom_to_list(node()),
            Msg = io_lib:format(
                    "Protocol 'amqp': the name ~s seems to be in use by another Erlang node~n",
                    [NameStr]),
            erlang:display_string(stderr, lists:flatten(Msg)),
            erlang:halt(1);
        _Other ->
            ok
    end,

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

%% ====================================================================
%% T8 (PLAN.md): duplicate node name -- raw AMQP 0-9-1 name probe
%% ====================================================================
%%
%% The reference carrier detects a same-name second boot via epmd: the
%% (name -> port) registration makes inet_tcp_dist's listen return
%% {error, duplicate_name}, which net_kernel prints as
%% "the name ... seems to be in use by another Erlang node" and aborts
%% (exit 1). With `-no_epmd` there is no registrar, so this carrier
%% needs its own -- and the broker is the only shared, authoritative
%% namespace both nodes can see.
%%
%% WHY A RAW SASL CLIENT (and not the amqp_client OTP application):
%% the name check must run inside Mod:listen, i.e. while the kernel
%% application is still booting. At that point node() is nonode@nohost,
%% and `application:ensure_all_started/1` BLOCKS FOREVER (the
%% application_controller is busy booting the very kernel that is
%% running listen -> circular wait; OTP-expert, verified on
%% 26.2.5/27.3.4.15/28.5.0.4). `amqp_connection:start/1` calls
%% ensure_all_started, so the stock client cannot be used in listen.
%% gen_tcp + the rabbit_common pure encoders (no OTP app involved) work
%% fine at that point (the `inet` driver is statically linked and
%% inet_db is up before net_sup starts), which is exactly how
%% inet_tcp_dist's own listen does its epmd TCP round-trip.
%%
%% The mechanism: an `exclusive` queue named deterministically from the
%% node identity --
%%
%%     amqp_dist_name-<name>@<host>
%%
%% an exclusive queue is owned by its declaring CONNECTION; a declare
%% from any OTHER connection fails with AMQP 405 RESOURCE_LOCKED, and
%% the queue disappears the moment the owning connection drops
%% (including an abrupt VM kill -- RabbitMQ sees the TCP close). First
%% boot wins and holds the name for its lifetime; a same-name second
%% boot is refused; the name frees itself when the owner dies. Exactly
%% epmd's semantics, broker-scoped.
%%
%% WHY A PROBE, NOT A HELD CLAIM: the probe opens a connection, declares
%% the exclusive queue, and closes it again. `ok` (declare succeeded)
%% means "the name is FREE", `duplicate` (405) means "the name is
%% TAKEN", `{unavailable,_}` means "could not prove either" (broker
%% down/rejecting). It does NOT hold a claim, because the name's real
%% per-boot resource is the acceptor's own discovery queue, and per-C1
%% the acceptor must be able to restart without self-colliding with a
%% claim it left behind. The claim semantics are "whoever boots first
%% publishes first"; the probe only guards against a SECOND node with
%% the same name booting while the FIRST is alive.
%%
%% FAIL-CLOSED vs FAIL-OPEN: ONLY a definite 405 RESOURCE_LOCKED is
%% "duplicate". An unreachable or refusing broker is an infrastructure
%% fault -- this carrier is designed to boot AHEAD of its broker (the
%% acceptor reconnect loop, PLAN m3/C3 staggered-startup scenarios) --
%% so those cases fail OPEN (boot unclaimed) rather than bricking every
%% node in a cluster because the broker blipped. We can prove "the name
%% is taken"; we cannot prove "the name is free" without a reachable
%% broker. This asymmetry is deliberate and documented.
%%
%% VERSION COMPATIBILITY: the wire methods used (connection.start-ok
%% with PLAIN, tune-ok, connection.open, channel.open, queue.declare
%% exclusive) are core AMQP 0-9-1 and byte-identical in RabbitMQ
%% 3.12.x and 4.x. PLAIN is offered by default in both; the tune values
%% are echoed from the server's own connection.tune, not hard-coded.
%% Tested live against RabbitMQ 4.0.9 (2026-09); the same frames are
%% what the amqp_client itself sends against 3.12.

%% The deterministic name queue. Derived ONLY from the node identity
%% (never a pid/timestamp/per-incarnation value) -- that determinism IS
%% the mutual exclusion.
%%
%% NOTE: node() is `nonode@nohost` while Mod:listen runs (net_kernel
%% calls set_node/erlang:setnode only AFTER a successful listen --
%% OTP-expert, verified on 26.2.5/27.3.4.15/28.5.0.4), so the name MUST
%% be built from listen's own Name/Host arguments; using node() here
%% would name every claim queue `...-nonode@nohost`.
-spec claim_queue_name(atom() | binary() | string(), string() | binary()) -> binary().
claim_queue_name(Name, Host) ->
    iolist_to_binary(["amqp_dist_name-", claim_node_name(Name, Host)]).

%% The full node name as net_kernel will set it: `name@host`.
-spec claim_node_name(atom() | binary() | string(), string() | binary()) -> iolist().
claim_node_name(Name, Host) when is_atom(Name) ->
    claim_node_name(atom_to_list(Name), Host);
claim_node_name(Name, Host) when is_binary(Name) ->
    claim_node_name(binary_to_list(Name), Host);
claim_node_name(Name, Host) ->
    %% A `-name foo@bar` boot flag reaches net_kernel already split, but
    %% tolerate an already-qualified name rather than producing
    %% `foo@bar@bar`.
    case string:find(Name, "@") of
        nomatch -> [Name, "@", host_string(Host)];
        _ -> [Name]
    end.

host_string(Host) when is_atom(Host) -> atom_to_list(Host);
host_string(Host) when is_binary(Host) -> binary_to_list(Host);
host_string(Host) -> Host.

%% The `connections` env accepts both a bare URI and a {Label, URI}
%% pair (add_broker/1); the probe only needs the URI.
uri_of({_Label, Uri}) -> Uri;
uri_of(Uri) -> Uri.

%% Boot-safe verification of a node name against every configured
%% broker: `ok` iff the name is FREE, `duplicate` iff some live node
%% holds it, `{unavailable, Reason}` iff no broker could answer (fail
%% open). Used by listen/2 (synchronously, so a proven duplicate aborts
%% the boot before any acceptor starts) and by the acceptor's boot-time
%% self-check (see verify_name_boot/0).
%%
%% UseDns selects how a hostname (non-literal-IP broker host) is
%% handled. Inside Mod:listen the OS resolver is NOT usable -- measured
%% on OTP 28.5.0.4: `inet:gethostbyname/1` (and therefore
%% `gen_tcp:connect("hostname",...)`) blocks forever during kernel
%% boot, while `inet:parse_address/1` + tuple-IP connect work fine.
%% So:
%%   UseDns = false  (listen time): hostnames that need resolution are
%%                   skipped -> `{unavailable, {dns_unavailable_at_boot,
%%                   Host}}` -> boot fails OPEN (the post-boot acceptor
%%                   re-check catches the collision once DNS works).
%%   UseDns = true   (acceptor boot self-check, after kernel is up):
%%                   full resolution, so a real duplicate is found and
%%                   the node halts with the reference message.
-spec verify_name(atom() | binary(), string() | binary()) ->
          ok | duplicate | {unavailable, term()}.
verify_name(Name, Host) ->
    verify_name(Name, Host, false).

verify_name(Name, Host, UseDns) ->
    _ = application:load(amqp_dist),
    %% When Host is undefined the caller is verifying the ALREADY-SET
    %% runtime node name (the acceptor's post-boot self-check):
    %% reconstruct the full name from node() so the probe targets the
    %% exact name this node is running under.
    {FullName, FullHost} =
        case Host of
            undefined -> split_node_name(node());
            _ -> {Name, Host}
        end,
    Queue = claim_queue_name(FullName, FullHost),
    case parameter(connections) of
        [] -> {unavailable, no_connections};
        Uris -> probe_uris(Queue, Uris, UseDns)
    end.

split_node_name(Node) when is_atom(Node) ->
    split_node_name(atom_to_list(Node));
split_node_name(NodeStr) ->
    case string:split(NodeStr, "@") of
        [N, H] -> {N, H};
        [N] -> {N, host_part()}
    end.

%% Walk the configured brokers in order. The FIRST broker that answers
%% decides: `free` means the name is available, `taken` is a duplicate.
%% Unreachable brokers are skipped so a partially-down cluster can
%% still boot (and a configured-but-down primary falls through to a
%% reachable secondary).
probe_uris(_Queue, [], _UseDns) ->
    {unavailable, no_broker};
probe_uris(Queue, [Uri | Rest], UseDns) ->
    case probe_uri(Queue, Uri, UseDns) of
        free -> ok;
        taken -> duplicate;
        {unavailable, Reason} ->
            case probe_uris(Queue, Rest, UseDns) of
                {unavailable, _} -> {unavailable, Reason};
                Other -> Other
            end
    end.

probe_uri(Queue, Uri, UseDns) ->
    case catch amqp_uri:parse(uri_of(Uri)) of
        {ok, Params} ->
            case raw_probe(Queue, Params, UseDns) of
                free -> free;
                taken -> taken;
                {unavailable, Reason} -> {unavailable, Reason}
            end;
        Other ->
            {unavailable, {invalid_uri, Other}}
    end.

%% The post-boot duplicate-name re-claim. Runs in the acceptor's
%% handle_info('start') (BEFORE start_connections publishes any
%% discovery heartbeat), for the one T8 corner the listen-time claim
%% cannot cover: a VM that boots AHEAD of its broker (fail-open at
%% listen) must take the claim once the broker appears -- and if a
%% SAME-name VM took it first, this VM must fail the boot. See
%% handle_info('start').
%%
%% C1 safety: hold_name_claim/2 is idempotent per VM (persistent_term
%% key), so an acceptor self-heal restart re-runs this and is a NO-OP
%% against this VM's own still-held claim -- it can never 405/halt the
%% VM during the C1 kill/restart (the old implementation probed on
%% every acceptor start and self-collided).
start_name_claim_check() ->
    spawn(
      fun() ->
              Name = atom_to_list(node()),
              Host = host_part(),
              try amqp_dist_acceptor:hold_name_claim(Name, Host) of
                  ok ->
                      ok;
                  duplicate ->
                      %% A same-name VM holds the claim. Nail the
                      %% reference-carrier behavior: canonical message +
                      %% exit 1 (fail FAST, LOUD; nothing joined the
                      %% cluster -- no heartbeat was published yet).
                      Msg = io_lib:format(
                              "Protocol 'amqp': the name ~s seems to be in use by another Erlang node~n",
                              [Name]),
                      erlang:display_string(stderr, lists:flatten(Msg)),
                      erlang:halt(1);
                  {unavailable, _R} ->
                      ok
              catch
                  Class:Reason:_ST ->
                      ?LOG_WARNING("T8 name re-claim failed (~p:~p); failing open",
                                   [Class, Reason]),
                      ok
              end
      end),
    ok.

%% The host part of our own node name (long names: FQDN).
host_part() ->
    case inet_db:res_option(domain) of
        [] -> inet_db:gethostname();
        Domain -> inet_db:gethostname() ++ "." ++ Domain
    end.

%% ------------------------------------------------------------------
%% raw AMQP 0-9-1 client (boot-safe)
%% ------------------------------------------------------------------
%%
%% A minimal synchronous AMQP 0-9-1 connection used purely to probe the
%% name queue. Connects with gen_tcp (optionally over a configured SSL
%% TUNNEL -- see below), authenticates with PLAIN using the URI
%% credentials, echoes the server's tune, opens channel 1, and does the
%% exclusive declare. Returns free | taken | {unavailable, Reason}.
%% Every failure path closes the socket; nothing is left behind.
%%
%% raw_probe/1 connects to the hard-coded localhost:5672 default (used
%% during early boot when the `connections` env may be unloaded -- the
%% same default the acceptor itself uses in init/1). raw_probe/2 takes
%% an amqp_uri:parse/1 result and uses ITS host/port/vhost/credentials,
%% so a configured multi-broker deployment probes the right broker(s).
raw_probe(Queue) ->
    %% Literal loopback IP (never "localhost"): raw_resolve refuses
    %% hostnames at boot (DNS would hang kernel boot -- OTP-expert), and
    %% the broker's amqp_params default host is the string "localhost".
    %% This mirrors erl_epmd's deliberate `EpmdAddr = {127,0,0,1}`.
    raw_probe(Queue, {127,0,0,1}, 5672, <<"/">>, <<"guest">>, <<"guest">>, false).

raw_probe(Queue, #amqp_params_network{host = Host, port = Port,
                                      virtual_host = VHost,
                                      username = User, password = Pass}, UseDns) ->
    raw_probe(Queue, Host, Port, VHost, User, Pass, UseDns);
raw_probe(_Queue, #amqp_params_direct{virtual_host = VHost}, _UseDns) ->
    %% A "direct" URI (empty host) means the broker runs in this VM --
    %% there is no TCP endpoint to probe; this carrier never uses direct
    %% params in practice. Fail open.
    {unavailable, {direct_params_not_probeable, VHost}};
raw_probe(_Queue, Other, _UseDns) ->
    {unavailable, {invalid_params, Other}}.

%% T8: the probe is bounded by a watchdog so no boot can hang, no
%% matter how pathological the broker or the resolver (measured during
%% kernel boot on OTP 28.5.0.4: inet:gethostbyname blocks forever
%% inside Mod:listen -- see verify_name/3 UseDns note). The whole
%% probe -- connect, handshake, declare -- runs in a throw-away process
%% with a hard deadline; the caller blocks only up to the deadline,
%% then fails OPEN.
raw_probe(Queue, Host, Port, VHost, User, Pass, UseDns) ->
    Parent = self(),
    Ref = make_ref(),
    {Pid, Mon} =
        spawn_monitor(fun() ->
                              Parent ! {Ref, raw_probe_impl(Queue, Host, Port,
                                                            VHost, User, Pass, UseDns)}
                      end),
    receive
        {Ref, Result} ->
            erlang:demonitor(Mon, [flush]),
            Result;
        {'DOWN', Mon, process, Pid, Reason} ->
            {unavailable, {probe_crashed, Reason}}
    after parameter(name_claim_timeout_ms) ->
            erlang:demonitor(Mon, [flush]),
            exit(Pid, kill),
            {unavailable, {probe_timeout, parameter(name_claim_timeout_ms)}}
    end.

raw_probe_impl(Queue, Host, Port, VHost, User, Pass, UseDns) ->
    try
        ok = raw_connect(Host, Port, VHost, User, Pass, UseDns),
        case raw_probe_declare(Queue) of
            {ok, {50, 11}} -> free;          % queue.declare_ok -> FREE
            {ok, {channel_close, 405, _T}} -> taken;   % RESOURCE_LOCKED -> TAKEN
            {ok, {channel_close, Code, Text}} -> {unavailable, {channel_close, Code, Text}};
            {ok, {conn_close, Code, Text}} -> {unavailable, {conn_close, Code, Text}};
            {ok, Other} -> {unavailable, {unexpected, Other}};
            {error, Reason0} -> {unavailable, Reason0}
        end
    catch
        Class:CReason -> {unavailable, {Class, CReason}}
    after
        catch raw_close()
    end.

%% Resolve the broker host to a tuple IP WITHOUT touching the name
%% server when possible.
%%
%% The plain-IP fast path is mandatory at boot: `inet:gethostbyname`
%% hangs forever when called inside Mod:listen (kernel boot),
%% regardless of whether the host is a literal "127.0.0.1" or a name --
%% measured OTP 28.5.0.4, and confirmed in erl_epmd's comment
%% "EpmdAddr = {127,0,0,1}" -- it deliberately uses a literal IP to
%% avoid resolving. So:
%%   * literal IPv4/IPv6 strings -> inet:parse_address (pure, no DNS)
%%   * already-tuple IP          -> used as-is
%%   * hostname AND UseDns=false -> {error, {host_requires_dns, Host}}
%%                                   (caller fails open)
%%   * hostname AND UseDns=true  -> inet:gethostbyname (post-boot only)
raw_resolve(Host, _UseDns) when is_tuple(Host) ->
    {ok, Host};
raw_resolve("localhost", false) ->
    %% "localhost" is the host amqp_uri:parse produces for the common
    %% `amqp://guest:guest@localhost:5672` config, but it is a NAME, not
    %% a literal IP, and name resolution hangs during kernel boot
    %% (OTP-expert; erl_epmd deliberately uses EpmdAddr = {127,0,0,1}).
    %% Map it to loopback without touching the resolver -- the broker on
    %% localhost IS this host's loopback, and a remote broker cannot be
    %% configured as "localhost" anyway.
    {ok, {127, 0, 0, 1}};
raw_resolve(Host, UseDns) when is_binary(Host) ->
    raw_resolve(binary_to_list(Host), UseDns);
raw_resolve(Host, UseDns) when is_atom(Host) ->
    raw_resolve(atom_to_list(Host), UseDns);
raw_resolve(Host, UseDns) ->
    case inet:parse_address(Host) of
        {ok, IP} -> {ok, IP};
        {error, _} when UseDns ->
            %% #hostent{name, aliases, addrtype, length, h_addr_list}
            %% -- matched as the bare tuple to avoid including inet.hrl.
            try inet:gethostbyname(Host, inet) of
                {ok, {hostent, _, _, _, _, [IP | _]}} -> {ok, IP};
                Other -> {error, Other}
            catch _:R -> {error, R}
            end;
        {error, _} ->
            {error, {host_requires_dns_at_boot, Host}}
    end.

raw_connect(Host, Port, VHost, User, Pass, UseDns) when is_boolean(UseDns) ->
    %% Single connection attempt, bounded: a wedged/half-open broker must
    %% not hang Mod:listen (there is no supervisor timeout protecting it;
    %% OTP-expert). The caller imposes an overall deadline too.
    case raw_resolve(Host, UseDns) of
        {ok, IP} ->
            raw_connect_tuple(IP, Port, VHost, User, Pass, echo);
        {error, Reason} ->
            {error, {resolve, Reason}}
    end;
raw_connect(Host, Port, VHost, User, Pass, Heartbeat) when is_integer(Heartbeat) ->
    %% T8: the held name-claim connection. Heartbeat is forced (0 -> the
    %% broker never closes an idle connection; a heartbeat'd idle
    %% connection would miss heartbeats and the broker would drop it,
    %% freeing the exclusive claim queue while the VM is alive). Runs
    %% after boot, so the resolver (UseDns = true) is usable.
    case raw_resolve(Host, true) of
        {ok, IP} ->
            raw_connect_tuple(IP, Port, VHost, User, Pass, Heartbeat);
        {error, Reason} ->
            {error, {resolve, Reason}}
    end.

%% Heartbeat ::= echo (mirror the server's connection.tune value -- the
%% one-shot probe) | non_neg_integer() (force -- the held name-claim
%% connection forces 0 so the broker never closes an idle connection;
%% a heartbeat'd idle connection would miss heartbeats and the broker
%% would drop it, freeing the exclusive claim queue while the VM is
%% alive).
%% Connect on an already-resolved tuple IP (boot-safe), then the union
%% of raw_connect/5 (probe) + forced heartbeat. raw_connect/6's
%% is_integer/Heartbeat clause is the broker-probe path (it may
%% re-resolve with DNS). The claim holder's resolver is resolved
%% BEFORE spawn (so a DNS-only config fails open at listen rather than
%% deadlocking the spawn).
raw_connect_resolved({ok, IP}, Port, VHost, User, Pass, Heartbeat) ->
    raw_connect_tuple(IP, Port, VHost, User, Pass, Heartbeat);
raw_connect_resolved({error, Reason}, _Port, _VHost, _User, _Pass, _Heartbeat) ->
    {error, {resolve, Reason}}.

raw_connect_tuple(IP, Port, VHost, User, Pass, Heartbeat) ->
    case gen_tcp:connect(IP, Port, [binary, {active, false}], 4000) of
        {ok, S} ->
            put(raw_sock, S),
            ok = gen_tcp:send(S, <<"AMQP", 0, 0, 9, 1>>),
            {ok, {10, 10}} = raw_expect({10, 10}),          % connection.start
            %% PLAIN: response = <<0, User, 0, Pass>>
            ok = raw_send(0, #'connection.start_ok'{
                                client_properties = [],
                                mechanism = <<"PLAIN">>,
                                response = <<0, User/binary, 0, Pass/binary>>,
                                locale = <<"en_US">>}),
            {ok, {10, 30, ChannelMax, FrameMax, ServerHeartbeat}} =
                raw_expect_tune(),                            % connection.tune
            EchoHeartbeat =
                case Heartbeat of
                    echo -> ServerHeartbeat;
                    _ -> Heartbeat
                end,
            ok = raw_send(0, #'connection.tune_ok'{
                                channel_max = ChannelMax,
                                frame_max = FrameMax,
                                heartbeat = EchoHeartbeat}),
            ok = raw_send(0, #'connection.open'{
                                virtual_host = VHost,
                                capabilities = <<>>, insist = false}),
            {ok, {10, 41}} = raw_expect({10, 41}),          % connection.open_ok
            ok = raw_send(1, #'channel.open'{out_of_band = <<>>}),
            {ok, {20, 11}} = raw_expect({20, 11}),          % channel.open_ok
            ok;
        {error, Reason} ->
            {error, {connect, Reason}}
    end.

raw_probe_declare(Queue) ->
    ok = raw_send(1, #'queue.declare'{ticket = 0, queue = Queue,
                                      passive = false, durable = false,
                                      exclusive = true, auto_delete = true,
                                      nowait = false, arguments = []}),
    raw_recv().

%% We accumulate the socket in the process dictionary so every code path
%% shares it (raw_probe/5 runs in a spawned process in the listen path).
raw_close() ->
    case erase(raw_sock) of
        undefined -> ok;
        S -> catch gen_tcp:close(S), ok
    end.

raw_send(Ch, Record) ->
    Socket = get(raw_sock),
    Payload = rabbit_binary_generator:build_simple_method_frame(
                Ch, Record, rabbit_framing_amqp_0_9_1),
    case gen_tcp:send(Socket, Payload) of
        ok -> ok;
        {error, Reason} -> erlang:error({raw_send_failed, Reason})
    end.

raw_expect({Class, Method}) ->
    case raw_recv() of
        {ok, {Class, Method}} -> {ok, {Class, Method}};
        {ok, {channel_close, Code, Text}} -> {ok, {channel_close, Code, Text}};
        {ok, {conn_close, Code, Text}} -> {ok, {conn_close, Code, Text}};
        {ok, Other} -> {error, {unexpected, Other}};
        {error, _} = E -> E
    end.

raw_expect_tune() ->
    case raw_recv() of
        {ok, {10, 30, ChannelMax, FrameMax, Heartbeat}} ->
            {ok, {10, 30, ChannelMax, FrameMax, Heartbeat}};
        {ok, {channel_close, Code, Text}} -> {ok, {channel_close, Code, Text}};
        {ok, {conn_close, Code, Text}} -> {ok, {conn_close, Code, Text}};
        {ok, Other} -> {error, {unexpected, Other}};
        {error, _} = E -> E
    end.

%% Decode one AMQP method frame: {ok, {Class, Method, Fields...}} or
%% {ok, {channel_close, Code, Text}} / {ok, {conn_close, Code, Text}}
%% or {error, Reason}.
raw_recv() ->
    Socket = get(raw_sock),
    case raw_recv_exact(Socket, 7) of
        {ok, <<Type:8, _Ch:16, Len:32>>} when Type =:= 1 ->
            %% Skip the frame-end octet (always 0xCE): the payload is
            %% exactly Len bytes, then a 1-byte frame terminator.
            case raw_recv_exact(Socket, Len) of
                {ok, MethodBin} ->
                    _ = raw_recv_exact(Socket, 1),   % frame-end octet 0xCE
                    case MethodBin of
                        <<Class:16, Method:16, Rest/binary>> ->
                            raw_decode({Class, Method, Rest});
                        _Other -> {error, short_frame}
                    end;
                {error, _} = E -> E
            end;
        {ok, <<Type:8, _Ch:16, _Len:32>>} ->
            {error, {unexpected_frame_type, Type}};
        E -> E
    end.

raw_decode({10, 10, _}) -> {ok, {10, 10}};
raw_decode({10, 30, <<ChMax:16, FrMax:32, Hb:16>>}) ->
    {ok, {10, 30, ChMax, FrMax, Hb}};
raw_decode({10, 41, _}) -> {ok, {10, 41}};
raw_decode({20, 11, _}) -> {ok, {20, 11}};
raw_decode({50, 11, Rest}) when byte_size(Rest) >= 9 -> {ok, {50, 11}};  % queue.declare_ok
raw_decode({20, 40, <<Code:16, TLen:8, Text:TLen/binary, _/binary>>}) ->
    {ok, {channel_close, Code, Text}};
raw_decode({10, 50, <<Code:16, TLen:8, Text:TLen/binary, _/binary>>}) ->
    {ok, {conn_close, Code, Text}};
raw_decode({Class, Method, _Rest}) ->
    {ok, {Class, Method}}.

raw_recv_exact(_S, 0) -> {ok, <<>>};
raw_recv_exact(S, N) ->
    case gen_tcp:recv(S, N, 4000) of
        {ok, Bin} -> {ok, Bin};
        {error, _} = E -> E
    end.

%% ====================================================================
%% T8: the VM-lifetime name claim (held, not probed)
%% ====================================================================
%%
%% do_listen/2 (amqp_dist.erl) calls hold_name_claim/2 after the
%% one-shot probe reports the name FREE. The claim is what actually
%% stops a same-name second VM: a dedicated holder PROCESS owns a raw
%% AMQP connection and keeps the deterministic exclusive queue
%% (`amqp_dist_name-<name>@<host>`) declared for the VM's lifetime.
%%
%% WHY A DEDICATED HOLDER PROCESS (and not the acceptor / its broker
%% connections):
%%   * C1/acceptor self-heal. The acceptor is routinely killed and
%%     restarted (exit(Pid, kill)); its amqp_client broker connections
%%     are NOT killed with it (they live under amqp_sup, decoupled) and
%%     would keep holding a claim declared on them, so a restarted
%%     acceptor's own redeclare would 405 and halt the VM. A claim held
%%     by a process LINKED to the acceptor dies with the acceptor --
%%     but then a C1 acceptor kill would silently release the name even
%%     though the VM (and its real discovery queue) is still alive, and
%%     until the restart's claim is re-taken a second same-name VM
%%     could sneak in. The name must survive acceptor restarts: it
%%     belongs to the VM, not to the acceptor. So the holder is linked
%%     to NOTHING that dies; it lives for the whole VM and is torn down
%%     by amqp_dist:close/1 (net_kernel shutdown) via
%%     release_name_claim/0.
%%   * The holder is a *plain process* owning its own gen_tcp socket.
%%     When the VM dies (any reason, including an untrappable kill), the
%%     holder process dies, the OS closes the socket, the broker sees
%%     the TCP close and deletes the exclusive queue -> the name frees
%%     itself. No cleanup code runs on the crash path; exactly epmd's
%%     auto-release semantics.
%%
%% The holder is idempotent per VM: persistent_term maps
%% {amqp_dist_acceptor, name_claim} -> the holder pid, so a same-name
%% re-listen (or an acceptor restart calling hold_name_claim again)
%% recognizes its own existing claim and succeeds (see
%% release_name_claim/0 + handle_info('start')). The name is free only
%% when the holder dies or the socket is explicitly closed.
%%
%% The claim connection forces heartbeat=0 (tune_ok), so an idle broker
%% connection is never server-closed for missing heartbeats (which
%% would free the claim while the VM is alive). This is the one place a
%% *held* raw connection differs from the one-shot probe.
-spec hold_name_claim(atom() | binary() | string(), string() | binary()) ->
          ok | duplicate | {error, term()} | {unavailable, term()}.
hold_name_claim(Name, Host) ->
    %% Already held by THIS VM (or a prior incarnation of it): the name
    %% is ours, there is nothing to do.
    case persistent_term:get(?NAME_CLAIM_KEY, undefined) of
        Pid when is_pid(Pid) ->
            case is_process_alive(Pid) of
                true  -> ok;
                false ->
                    persistent_term:erase(?NAME_CLAIM_KEY),
                    hold_name_claim(Name, Host)
            end;
        _ ->
            Queue = claim_queue_name(Name, Host),
            case claim_uris(Queue, configured_brokers()) of
                {ok, HolderPid} ->
                    persistent_term:put(?NAME_CLAIM_KEY, HolderPid),
                    ok;
                duplicate ->
                    duplicate;
                {unavailable, Reason} ->
                    {unavailable, Reason};
                {error, Reason} ->
                    {error, Reason}
            end
    end.

%% The configured brokers; when the `connections` env is not loaded yet
%% (early boot) fall back to the loopback default the acceptor itself
%% uses (raw_probe/1's literal IP -- never "localhost" at boot: DNS is
%% unusable inside listen).
configured_brokers() ->
    _ = application:load(amqp_dist),
    case parameter(connections) of
        [] -> [default_broker_uri()];
        Uris -> Uris
    end.

default_broker_uri() ->
    "amqp://guest:guest@127.0.0.1:5672".

%% Walk the configured brokers in order; the first that answers decides.
%% A 405 => duplicate (another live VM owns it). Unreachable => try the
%% next; all unreachable => {unavailable, _} (fail OPEN at listen: this
%% carrier boots ahead of its broker; the acceptor reconnect loop +
%% claim-on-start retries the claim once the broker appears).
claim_uris(_Queue, []) ->
    {unavailable, no_broker};
claim_uris(Queue, [Uri | Rest]) ->
    case catch claim_uri(Queue, Uri) of
        {ok, HolderPid} -> {ok, HolderPid};
        duplicate -> duplicate;
        {unavailable, Reason} ->
            case claim_uris(Queue, Rest) of
                {unavailable, _} -> {unavailable, Reason};
                Other -> Other
            end;
        {'EXIT', Reason} ->
            {unavailable, {claim_exit, Reason}}
    end.

claim_uri(Queue, Uri) ->
    case catch amqp_uri:parse(uri_of(Uri)) of
        {ok, Params} ->
            claim_params(Queue, Params);
        _ ->
            {unavailable, {invalid_uri, Uri}}
    end.

claim_params(Queue, #amqp_params_network{host = Host, port = Port,
                                         virtual_host = VHost,
                                         username = User, password = Pass}) ->
    spawn_claim_holder(Queue, Host, Port, VHost, User, Pass);
claim_params(_Queue, _Other) ->
    {unavailable, {invalid_params, _Other}}.

%% Spawn the holder: a plain process that opens the raw connection with
%% heartbeat=0, declares the exclusive queue, reports back, and then
%% HOLDS the socket (blocking on recv) until it dies. The broker
%% auto-deletes the queue when the socket closes.
%%
%% IMPORTANT: the claim is taken during Mod:listen (kernel boot), so
%% the holder MUST use the boot-safe resolver (UseDns=false -- literal
%% IP or "localhost"->loopback). The probe's raw_resolve calls
%% raw_resolve/2 with UseDns=false for exactly this reason; using
%% UseDns=true here would deadlock the boot on inet_gethost_native's
%% supervisor circular wait (OTP-expert, verified). A configured broker
%% hostname that needs DNS at this point simply cannot be claimed at
%% listen time -- the fail-open path (no claim) applies, and the
%% acceptor's post-boot re-claim (handle_info('start'), after DNS is
%% usable) takes the claim then.
spawn_claim_holder(Queue, Host, Port, VHost, User, Pass) ->
    Parent = self(),
    Ref = make_ref(),
    Resolved = raw_resolve(Host, false),
    Holder =
        spawn(fun() ->
                  Result =
                      try
                          ok = raw_connect_resolved(Resolved, Port, VHost, User, Pass, 0),
                          case raw_probe_declare(Queue) of
                              {ok, {50, 11}} -> held;
                              {ok, {channel_close, 405, _T}} -> taken;
                              {ok, {channel_close, Code, Text}} -> {unavailable, {channel_close, Code, Text}};
                              {ok, {conn_close, Code, Text}} ->
                                  {unavailable, {conn_close, Code, Text}};
                              {ok, Other} -> {unavailable, {unexpected, Other}};
                              {error, Reason} -> {unavailable, Reason}
                          end
                      catch
                          Class:CReason -> {unavailable, {Class, CReason}}
                      end,
                  case Result of
                      held ->
                          Parent ! {Ref, {ok, self()}},
                          %% HOLD: block until the socket closes (VM
                          %% death / release). No exit trapping: the
                          %% process dies with the VM, which closes the
                          %% socket and frees the queue.
                          raw_hold();
                      _ ->
                          %% Not ours: close the socket so the probe
                          %% connection does not linger, then report.
                          catch raw_close(),
                          Parent ! {Ref, Result}
                  end
              end),
    receive
        {Ref, Result} ->
            case Result of
                {ok, _} -> {ok, Holder};
                duplicate -> duplicate;
                taken -> duplicate;
                {unavailable, _} = U -> U;
                {error, _} = E -> E;
                Other -> {unavailable, {unexpected_claim, Other}}
            end
    after parameter(name_claim_timeout_ms) ->
            catch exit(Holder, kill),
            {unavailable, {claim_timeout, parameter(name_claim_timeout_ms)}}
    end.

%% The holder's tail: block forever on the socket it owns. gen_tcp:recv
%% with timeout 0 returns immediately for no data; use a long timeout so
%% the holder stays alive (the socket is the claim; recv with a bounded
%% timeout keeps the process alive and checking for socket errors /
%% closure without burning CPU).
raw_hold() ->
    Socket = get(raw_sock),
    case gen_tcp:recv(Socket, 0, 3600000) of
        {ok, _} ->
            %% Data (shouldn't happen on a claim-only connection) -- keep
            %% holding.
            raw_hold();
        {error, _} ->
            %% Socket closed (VM death or release): nothing to do; the
            %% broker will auto-delete the queue.
            ok
    end.

%% Release the VM-lifetime claim: close the holder's socket (the broker
%% deletes the exclusive queue). Used by amqp_dist:close/1 at
%% net_kernel shutdown. Idempotent.
-spec release_name_claim() -> ok.
release_name_claim() ->
    case persistent_term:get(?NAME_CLAIM_KEY, undefined) of
        Pid when is_pid(Pid) ->
            persistent_term:erase(?NAME_CLAIM_KEY),
            catch exit(Pid, shutdown),
            ok;
        _ ->
            ok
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
%% send_mode: the f_send dispatch mode. async = gen_server:cast (fire-and-
%% forget; the default -- low latency, no per-frame back pressure), sync =
%% gen_server:call (blocking, per-frame back pressure; see amqp_dist:
%% set_send_mode/1 for runtime switching). Seeded into a persistent_term
%% at acceptor start (amqp_dist:init_send_mode/1) so the hot send path
%% stays a single persistent_term read; the .app.src literal must agree
%% (m7 EUnit asserts it).
default_value(send_mode) -> async;
%% T8: hard deadline for the boot-time node-name claim (a broker
%% round-trip inside Mod:listen). Nothing in net_kernel/supervisor
%% bounds Mod:listen, so this is the only guard against a wedged broker
%% blocking the `kernel` application start; it must stay well under any
%% external boot supervision (systemd TimeoutStartSec, k8s probes,
%% heart). Generous enough for a TCP+AMQP handshake on a loaded broker,
%% short enough that an unreachable broker only delays boot briefly
%% (then fails OPEN -- see claim_name/2).
default_value(name_claim_timeout_ms) -> 5000;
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
