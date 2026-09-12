-module(amqp_dist_node).


-include("amqp_dist.hrl").

-behaviour(gen_server).

-export([start/5]).

-export([init/1
        ,terminate/2
        ,code_change/3
        ,handle_call/3
        ,handle_cast/2
        ,handle_info/2
        ]).


-export([send/2
        ,recv/3
        ,tick/1
        ,connected/2
        ,stats/1
        ,setup/1
        ,controller/2
        ,receiver/2
        ,handshake_complete/2
        ,pre_nodeup/1, post_nodeup/1
        ,encode/1
        ,decode/1
        ,decode_frame/1
        ,max_payload_size/0
        ,safe_node_name/1
        ]).

-ifdef(TEST).
-export([decode_frame/2
        ,safe_node_name/2
        ,send_pending/2
        ]).
-endif.

-define(PHASE_CHECK_INTERVAL, 20000).
%% C2: max length of a node name accepted from an untrusted wire frame
%% (atom size limit is 255 chars; allow one full node name, not a
%% fabricated 2000-char name).
-define(AMQP_DIST_MAX_NODE_NAME, 600).

%% Shared ETS table for per-link byte counters. `stats/1' reads directly
%% from this table — never enters the gen_server message queue — so probes
%% (`prometheus_basic_stats', `net_kernel:nodes_info/0', etc) won't block
%% behind a heavy `send' under load. Writes happen inline inside the
%% gen_server where the link state lives, so they remain serialised
%% relative to send/recv on the same link, but readers race past freely.
%%
%% Row shape: `{Pid, RecvBytes, SentBytes}'. `ets:update_counter/4' with a
%% default-row arg auto-inserts on first bump.
-define(STATS_TAB, 'amqp_dist_node_stats').
-define(POS_RECV, 2).
-define(POS_SENT, 3).

%%--------------------------------------------------------------------------
%% API
%%--------------------------------------------------------------------------

start(Connection, Label, Node, Queue, Action) ->
    case gen_server:start(?MODULE, [Connection, Label, Node, Queue, Action], []) of
        {ok, Pid} -> setup(Pid);
        Error -> Error
    end.
            

publish(_Data, #{heartbeat := false}) -> {0, 0};
publish(Data, #{channel := Channel, queue := Q, exchange := X, remote_queue := RK}) ->
    Props = #'P_basic'{correlation_id = atom_to_binary(node(), utf8), reply_to = Q, timestamp = os:system_time(microsecond)},
    Publish = #'basic.publish'{exchange = X, routing_key = RK, mandatory = true},
    Encoded = encode(Data),
    {amqp_channel:call(Channel, Publish, #amqp_msg{props = Props, payload = Encoded}), byte_size(Encoded)}.

%%--------------------------------------------------------------------------
%% gen_server callbacks
%%--------------------------------------------------------------------------

%% Sets up a reply queue and consumer within an existing channel
%% @private
init([Connection, Label, Node, Queue, Action]) ->
    process_flag(trap_exit, true),
    ensure_stats_table(),
    ets:insert(?STATS_TAB, {self(), 0, 0}),
    start_amqp(#{phase => init
                ,remote_queue => Queue
                ,node => Node
                ,connection => Connection
                ,connection_label => Label
                ,exchange => <<>>
                ,data => queue:new()
                ,action => Action
                }).

%% Closes the channel this gen_server instance started
%% @private
terminate(shutdown, State) ->
    drop_stats_row(),
    log_termination(shutdown, State),
    ok;
terminate(killed, State) ->
    drop_stats_row(),
    log_termination(killed, State),
    ok;
terminate(Reason, State) ->
    drop_stats_row(),
    catch(stop_node(State)),
    log_termination(Reason, State),
    ok.

log_termination(normal, _State) -> ok;
log_termination(Reason, #{phase := Phase, action := Action, node := Node}) ->
    ?LOG_DEBUG("~s for node ~s terminated in ~s phase => ~p", [Action, Node, Phase, Reason]).

%% Handle the application initiated stop by just stopping this gen server
%% @private
handle_call(stop, _From, State) ->
    {stop, normal, ok, State};

handle_call(recv, _From, #{data := Data} = State) ->
    case queue:out(Data) of
        {{value, Value}, Q} -> {reply, {ok, Value}, State#{data => Q}};
        {empty, Q} -> {reply, {error, empty}, State#{data => Q}}
    end;

handle_call(pre_nodeup, _From, #{phase := Phase, node := Node} = State) ->
    ?LOG_INFO("pre_nodeup node ~s on ~s phase", [Node, Phase]),
    {reply, ok, State};

handle_call(post_nodeup, _From, #{phase := Phase, node := Node} = State) ->
    ?LOG_INFO("post_nodeup node ~s on ~s phase", [Node, Phase]),
    {reply, ok, State};

handle_call({handshake_complete, Node}, _From, #{phase := handshake, node := Node} = State) ->
    ?LOG_INFO("handshake succeeded for node ~s", [Node]),
    {reply, ok, State};

handle_call({handshake_complete, HNode}, _From, #{phase := Phase, node := Node} = State) ->
    ?LOG_ERROR("handshake complete for node ~s with wrong local data ~p", [HNode, {Phase, Node}]),
    {reply, {error, wrong_state_or_pid}, State};

handle_call({send, Data}, _From, State) ->
    {Result, Size} = publish(Data, State),
    bump_stat(?POS_SENT, Size),
    {reply, Result, State};

handle_call({connected, Receiver}, _From, State) ->
    {reply, ok, set_phase(State#{receiver => Receiver}, connected)};

handle_call(stats, _From, State) ->
    %% Legacy gen_server path. The public `stats/1' API reads ETS directly
    %% and never enters this gen_server; kept here only so callers that
    %% still use `gen_server:call(Pid, stats)' keep working.
    {Recv, Sent} = read_stats(self()),
    {reply, {ok, Recv, Sent, false}, State};

handle_call({setup, connect}, From, State) ->
    publish({amqp_dist, connect}, State),
    {noreply, State#{caller => From}};

handle_call({setup, accept}, _From, State) ->
    publish({amqp_dist, confirmed}, State),
    {reply, {ok, self()}, set_phase(State, handshake)};

handle_call(setup, From, #{action := connect} = State) ->
    publish({amqp_dist, connect}, State),
    {noreply, State#{caller => From}};

handle_call(setup, _From, #{action := accept} = State) ->
    publish({amqp_dist, confirmed}, State),
    {reply, {ok, self()}, set_phase(State, handshake)};

handle_call({controller, Controller}, _From, State) ->    
    link(Controller),
    {reply, ok, State#{controller => Controller, controller_ref => erlang:monitor(process, Controller)}};

handle_call({receiver, Receiver}, _From, #{data := Queue} = State) ->
    send_pending(Receiver, queue:out(Queue)),
    {reply, ok, set_phase(State#{receiver => Receiver, receiver_ref => erlang:monitor(process, Receiver), data := queue:new()}, connected)};

handle_call(_Msg, _From, State) ->
    {reply, ok, State}.

%% @private

handle_cast(tick, #{phase := handshake, node := Node} = State) ->
    ?LOG_INFO("connected to ~s", [Node]),
    handle_cast(tick, State#{phase => connected});

handle_cast(tick, State) ->
    {_Result, Size} = publish(keep_alive, State),
    bump_stat(?POS_SENT, Size),
    {noreply, State};

handle_cast({send, Data}, State) ->
    {_Result, Size} = publish(Data, State),
    bump_stat(?POS_SENT, Size),
    {noreply, State};

handle_cast(_Msg, State) ->
    {noreply, State}.

%% @private
handle_info({#'basic.consume'{}, _Pid}, State) ->
    {noreply, State};

handle_info({#'basic.return'{}, _}, #{receiver := Receiver} = State) ->
    Receiver ! {amqp_closed, self()},
    {noreply, State};

handle_info({#'basic.return'{}, _}, State) ->
    {noreply, State};

%% @private
handle_info(#'basic.consume_ok'{}, State) ->
    {noreply, State};

%% @private
handle_info(#'basic.cancel'{}, State) ->
    {noreply, State};

%% @private
handle_info(#'basic.cancel_ok'{}, State) ->
    {stop, normal, State};

handle_info({#'basic.deliver'{}
            ,#amqp_msg{props = #'P_basic'{reply_to = Queue}
                      ,payload = Payload
                      }
            }
            ,State = #{phase := init
                      ,caller := Pid
                      }) ->
    gen_server:reply(Pid, {ok, self()}),
    case decode_frame(Payload) of
        {ok, {amqp_dist, confirmed}} ->
            {noreply, set_phase(State#{remote_queue => Queue}, handshake)};
        _Bad ->
            decode_fail(connect_confirmation, State)
    end;

handle_info({#'basic.deliver'{}
            ,#amqp_msg{props = #'P_basic'{reply_to = Queue}
                      ,payload = Payload
                      }
            }
            ,State = #{phase := handshake
                      ,remote_queue := Queue
                      ,data := QData
                      }) ->
    bump_stat(?POS_RECV, byte_size(Payload)),
    case decode_frame(Payload) of
        {ok, Data} when is_binary(Data); is_list(Data) ->
            {noreply, State#{data => queue:in(Data, QData)}};
        _Bad ->
            decode_fail(handshake_frame, State)
    end;

handle_info({#'basic.deliver'{}
            ,#amqp_msg{props = #'P_basic'{reply_to = Queue}
                      ,payload = Payload
                      }
            }
            ,State = #{phase := connected
                      ,remote_queue := Queue
                      ,receiver := Receiver
                      }) ->
    bump_stat(?POS_RECV, byte_size(Payload)),
    case decode_frame(Payload) of
        {ok, keep_alive} -> ok;
        {ok, Data} when is_binary(Data) ->
            Receiver ! {data, self(), Data};
        {ok, Data} when is_list(Data) ->
            %% Connected-phase firehose: the remote may publish several
            %% handshake phases' worth of frames to our queue in a burst
            %% (channel/queue settle + our input handler registration is
            %% asynchronous). A list-shaped chunk on a *connected* node
            %% is a stale handshake delivery. dist_util is strict that a
            %% received chunk is exactly one whole handshake message; we
            %% accept the chunk as frames (it is a list of ints/bins),
            %% deliver it, and let the peer's next frame re-sync.
            Receiver ! {data, self(), Data};
        {ok, Bad} ->
            ?LOG_WARNING("connected node ~s got non-data term ~P (payload ~p bytes)",
                         [maps:get(node, State, unknown), Bad, 6, byte_size(Payload)]),
            decode_fail(data_frame, State);
        badarg ->
            decode_fail(data_frame, State)
    end,
    {noreply, State};

handle_info({'DOWN', ControllerRef, process, Controller, _Info}
           ,#{controller := Controller, controller_ref := ControllerRef} = State) ->
    ?LOG_INFO("controller ~p went down => ~p", [Controller, _Info]),
    {stop, normal, State};

handle_info({'DOWN', ReceiverRef, process, Receiver, _Info}
           ,#{receiver := Receiver, receiver_ref := ReceiverRef} = State) ->
    ?LOG_INFO("receiver ~p went down => ~p", [Receiver, _Info]),
    {stop, normal, State};

handle_info({'DOWN', ChannelRef, process, Channel, _Info}
           ,#{channel := Channel, channel_ref := ChannelRef} = State) ->
    ?LOG_WARNING("channel ~p went down => ~p", [Channel, _Info]),
    {noreply, State#{heartbeat => false}};

handle_info({'DOWN', ConnectionRef, process, Connection, _Info}
           ,#{connection := Connection, connection_ref := ConnectionRef} = State) ->
    ?LOG_WARNING("connection ~p went down => ~p", [Connection, _Info]),
    {stop, normal, State};

handle_info({'DOWN', _Ref, process, _Pid, 'shutdown'}, State) ->
    ?LOG_INFO("pid ~p was shutdown => ~p", [_Pid, State]),
    {noreply, State#{heartbeat => false}};

handle_info({'DOWN', _Ref, process, _Pid, 'killed'}, State) ->
    ?LOG_INFO("pid ~p was killed", [_Pid]),
    {noreply, State#{heartbeat => false}};

handle_info({'DOWN', _Ref, process, _Pid, _Info}, State) ->
    ?LOG_INFO("pid ~p went down => ~p", [_Pid, _Info]),
    {noreply, State#{heartbeat => false}};

handle_info({'EXIT', _Pid, 'shutdown'}, State) ->
    ?LOG_INFO("pid ~p exit with shutdown", [_Pid]),
    {stop, normal, State};

handle_info({'EXIT', _Pid, 'killed'}, State) ->
    ?LOG_INFO("pid ~p exit with killed", [_Pid]),
    {stop, normal, State};

handle_info({'EXIT', _Pid, _Reason}, State) ->
    ?LOG_INFO("pid ~p exit with reason => ~p", [_Pid, _Reason]),
    {stop, normal, State};

handle_info({terminate_if_phase, Phase}, #{phase := Phase, action := Action, node := Node} = State) ->
    ?LOG_INFO("terminate ~s on stalled ~s phase for node ~s", [Action, Phase, Node]),
    {stop, normal, State};

handle_info({terminate_if_phase, _Phase}, State) ->
    {noreply, State};

handle_info({handshake_complete, Node}, #{phase := handshake, node := Node} = State) ->
    ?LOG_INFO("handshake succeeded for node ~s", [Node]),
    {noreply, State};

handle_info(Msg, State) ->
    ?LOG_INFO("unhandled info : ~p : ~p", [Msg, State]),
    {noreply, State}.


%% @private
code_change(_OldVsn, State, _Extra) ->
    {ok, State}.


-spec encode(term()) -> kz_term:ne_binary().
encode(Term) ->
    base64:encode(term_to_binary(Term)).

%% C2 (PLAN.md): the only decode boundary for untrusted broker payloads.
%% `safe` forbids atom/fun/ref/export-entry CREATION (i.e. the atom-table
%% exhaustion that used to be a fatal VM crash), but it does not bound
%% allocation share of the decoded size, so we also reject envelopes
%% whose decoded payload exceeds max_payload_size() (the broker's
%% frame_max is per-frame, not per-message -- bodies are reassembled
%% across frames, so the carrier must cap message size itself).
%%
%% Pre-auth AMQP deliveries are decoded with this function on every
%% phase (init/handshake/connected). Legitimate frames need no new
%% atom: dist_util handshake frames are iolists of ints/binaries, the
%% data plane is a bare binary (from term_to_binary-wrap ->
%% existing_term binary), and the control atoms {amqp_dist,connect}/
%% {amqp_dist,confirmed}/keep_alive are module literals already interned
%% when the beam is loaded. Anything that would create an atom (or that
%% exceeds the payload cap) raises badarg, which callers treat as
%% "drop frame / tear the connection down" -- see decode_fail/2 and the
%% basic.deliver handlers.
-spec decode(binary()) -> term().
decode(Bin) ->
    binary_to_term(base64:decode(Bin), [safe]).

%% C2: envelope decoder used by the basic.deliver handlers. Bounded
%% decode (`max_payload_size` cap) with the OTP `safe` option: no atoms,
%% funs, refs, or export entries are ever created from a pre-auth broker
%% payload. Returns {ok, Term} or _Bad; _Bad is treated by the deliver
%% handlers as "drop frame / tear the connection down" (decode_fail/2)
%% -- mirroring dist_util's fail-closed handling of malformed frames.
-spec decode_frame(binary()) -> {ok, term()} | badarg.
decode_frame(Payload) ->
    decode_frame(Payload, max_payload_size()).

decode_frame(Payload, Max)
  when byte_size(Payload) > Max ->
    badarg;
decode_frame(Payload, _Max) ->
    try binary_to_term(base64:decode(Payload), [safe]) of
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
    application:get_env(amqp_dist, max_payload_size, ?AMQP_DIST_MAX_PAYLOAD_DEFAULT).

%% C2: a malformed/suspicious pre-auth frame has been seen on this
%% node's channel. Fail closed: log it, then stop the node. The dist
%% controller is linked to us, so dist_util's ?shutdown path runs and
%% net_kernel tears the connection down (matching the fail-closed
%% discipline of a bad frame on a socket carrier).
decode_fail(What, #{action := Action, node := Node} = State) ->
    ?LOG_WARNING("dropping malformed pre-auth ~p frame for node ~s "
                 "(action ~s); tearing connection down [phase=~p]", [What, Node, Action, maps:get(phase, State, unknown)]),
    {stop, normal, State}.

%% C2: guarded node-name interning.
%%
%% This node gen_server's peer node name comes from the connect flow:
%% in `accept` action it is read by the *acceptor* from the untrusted
%% {amqp_dist, connect} frame (safe_node_name/1 there) and passed in via
%% start/5; in `connect` action it is the operator-supplied argument to
%% net_kernel:connect_node/1 (an atom the operator already created), so
%% no interning happens here. We still keep the existing-atom fast path
%% and a shape/length guard for defense in depth.
-spec safe_node_name(binary()) -> atom().
safe_node_name(Name) ->
    safe_node_name(Name, ?AMQP_DIST_MAX_NODE_NAME).

%% C2: shape-validated, length-capped interning of an untrusted node
%% name. Existing atoms win (binary_to_existing_atom) -- this is the
%% dominant case for a controlled mesh (restarting peers reuse already
%% interned names). Only when the atom is not yet interned do we
%% validate shape (name head / host charset, exactly one '@') and cap
%% the length before binary_to_atom, mirroring dist_util:is_name_ok/2
%% and net_kernel:valid_name_head/1 (see PLAN C2 OTP-expert grounding).
%% Any name failing validation raises badarg (callers drop the frame).
-spec safe_node_name(binary(), pos_integer()) -> atom().
safe_node_name(Name, MaxLen) when is_binary(Name), byte_size(Name) > 0 ->
    try binary_to_existing_atom(Name, utf8) of
        Atom -> Atom
    catch
        error:badarg ->
            case node_name_shape_valid(Name, MaxLen) of
                true -> binary_to_atom(Name, utf8);
                false -> erlang:error(badarg)
            end
    end;
safe_node_name(_Other, _MaxLen) ->
    erlang:error(badarg).

node_name_shape_valid(Name, MaxLen) ->
    case binary:split(Name, <<"@">>) of
        [Head, Host] ->
            NameLen = byte_size(Name),
            NameLen =< MaxLen
                andalso byte_size(Head) > 0
                andalso NameLen > byte_size(Host)
                andalso lists:all(fun is_name_char/1, binary_to_list(Head))
                andalso byte_size(Host) > 0
                andalso lists:all(fun is_host_char/1, binary_to_list(Host));
        _ ->
            false
    end.

is_name_char(C) ->
    (C >= $a andalso C =< $z)
        orelse (C >= $A andalso C =< $Z)
        orelse (C >= $0 andalso C =< $9)
        orelse C =:= $_ orelse C =:= $-.

is_host_char(C) ->
    is_name_char(C) orelse C =:= $..

recv(Pid, Length, Timeout) ->
    recv(Pid, Length, 0, [], {erlang:system_time(millisecond), Timeout}).

recv(_Pid, 0, Collected, Acc, _Timeout)
  when Collected > 0 ->
    {ok, Acc};
recv(_Pid, Length, Length, Acc, _Timeout)
  when Length > 0 ->
    {ok, Acc};
recv(_Pid, _Length, _Collected, _Acc, {_, Timeout})
  when is_integer(Timeout) andalso Timeout =< 0 ->
    {error, timeout};
recv(Pid, Length, Collected, Acc, Timeout) ->
    case gen_server:call(Pid, recv, 'infinity') of
        {ok, Data} when is_binary(Data) ->
            LData = Acc ++ binary_to_list(Data),
            recv(Pid, Length, length(LData), LData, decr_timeout(Timeout));
       {ok, Data} when is_list(Data) ->
            LData = Acc ++ Data,
            recv(Pid, Length, length(LData), LData, decr_timeout(Timeout));
        {error, empty} ->
            timer:sleep(25),
            recv(Pid, Length, Collected, Acc, decr_timeout(Timeout))
    end.

decr_timeout({_Start, 'infinity'}) ->
    Now = erlang:system_time(millisecond),
    {Now, 'infinity'};
decr_timeout({Start, Timeout}) ->
    Now = erlang:system_time(millisecond),
    {Now, Timeout - (Now - Start)}.

%% Dispatch a payload to the link's gen_server. The mode is read from the
%% persistent_term seeded at startup (see amqp_dist:init_send_mode/0):
%%   async (default) -> cast, the sender never blocks on the publish;
%%   sync            -> call, the sender waits for the publish result (back
%%                      pressure). Change at runtime with amqp_dist:set_send_mode/1.
send(Pid, Data) ->
    case persistent_term:get(?AMQP_DIST_SEND_MODE, ?AMQP_DIST_SEND_MODE_DEFAULT) of
        sync -> gen_server:call(Pid, {send, Data});
        async -> gen_server:cast(Pid, {send, Data});
        _Other -> gen_server:cast(Pid, {send, Data})
    end.

tick(Pid) ->
    gen_server:cast(Pid, tick).

connected(Pid, Receiver) ->
    gen_server:call(Pid, {connected, Receiver}).

%% Read the link's byte counters straight from ETS — no gen_server hop.
%% Returns the legacy 4-tuple `{ok, RecvBytes, SentBytes, PendingFlag}'
%% expected by `net_kernel:nodes_info/0' and similar probes. The pending
%% flag has always been `false' from this module; preserved for shape.
stats(Pid) ->
    {Recv, Sent} = read_stats(Pid),
    {ok, Recv, Sent, false}.

-spec read_stats(pid()) -> {non_neg_integer(), non_neg_integer()}.
read_stats(Pid) ->
    case ets:whereis(?STATS_TAB) of
        'undefined' -> {0, 0};
        _ ->
            try ets:lookup(?STATS_TAB, Pid) of
                [{_, Recv, Sent}] -> {Recv, Sent};
                [] -> {0, 0}
            catch
                _:_ -> {0, 0}
            end
    end.

%% The first writer creates the table; subsequent writers find it via
%% `ets:whereis/1' and skip. Idempotent under races — the `badarg' raised
%% when a peer beat us to `ets:new/2' is swallowed.
ensure_stats_table() ->
    case ets:whereis(?STATS_TAB) of
        'undefined' ->
            try ets:new(?STATS_TAB, ['named_table', 'public', 'set'
                                    ,{'write_concurrency', 'true'}
                                    ,{'read_concurrency', 'true'}
                                    ,{'keypos', 1}
                                    ])
            of
                _ -> 'ok'
            catch
                'error':'badarg' -> 'ok'
            end;
        _ -> 'ok'
    end.

drop_stats_row() ->
    catch(ets:delete(?STATS_TAB, self())),
    'ok'.

%% Bump a stats column atomically. `ets:update_counter/4' accepts a default
%% tuple that is inserted if the key is missing — handles processes that
%% picked up the new code via hot reload without going through the new
%% `init/1' (and so didn't insert their row themselves). Wrapped in `try'
%% so a missing table (e.g. during shutdown after `terminate/2' dropped
%% it) is silent.
-spec bump_stat(pos_integer(), non_neg_integer()) -> 'ok'.
bump_stat(_Pos, 0) -> 'ok';
bump_stat(Pos, Incr) ->
    ensure_stats_table(),
    try ets:update_counter(?STATS_TAB, self(), {Pos, Incr}, {self(), 0, 0}) of
        _ -> 'ok'
    catch
        _:_ -> 'ok'
    end.

setup(Pid) ->
    gen_server:call(Pid, setup).

controller(Pid, Controller) ->
    gen_server:call(Pid, {controller, Controller}).

receiver(Pid, Receiver) ->
    gen_server:call(Pid, {receiver, Receiver}).

send_pending(Receiver, {{value, Value}, Queue}) ->
     Receiver ! {data, self(), Value},
     send_pending(Receiver, queue:out(Queue));
send_pending(_Receiver, {empty, _Queue}) -> ok.

start_amqp(State) ->
    Routines = [fun open_channel/1
               ,fun return_handler/1
               ,fun declare_queue/1
               ,fun consume_queue/1
               ],
    try
        {ok, lists:foldl(fun start_amqp_fold/2, State, Routines)}
    catch
        Class:Exception:Stacktrace ->
            ?LOG_ALERT("error starting dist node => ~p", [{Class,Exception,Stacktrace}]),
            {error, Exception}
    end.

start_amqp_fold(Fun, State) ->
    case Fun(State) of
       #{} = Map -> Map;
       _ -> State
    end.

open_channel(State = #{connection := Connection}) ->
    {ok, Channel} = amqp_connection:open_channel(Connection, {amqp_direct_consumer, [self()]}),
    State#{channel => Channel
          ,channel_ref => erlang:monitor(process, Channel)
          ,connection_ref => erlang:monitor(process, Connection)
          }.

queue_declare_cmd(Broker) ->
    #'queue.declare'{exclusive = true
                    ,auto_delete = true
                    ,queue = queue_name(Broker)
                    }.

queue_name(#{connection_label := undefined, node := Node, action := Action}) ->
    list_to_binary(["amqp_dist_node-", atom_to_list(node()), "-", atom_to_list(Action), "-", atom_to_list(Node), "-", pid_to_list(self())]);
queue_name(#{connection_label := Label, node := Node, action := Action}) ->
    list_to_binary(["amqp_dist_node-", atom_to_list(Label), "-", atom_to_list(node()), "-", atom_to_list(Action), "-", atom_to_list(Node), "-", pid_to_list(self())]).

declare_queue(State = #{channel := Channel}) ->
    #'queue.declare_ok'{queue = Q} = amqp_channel:call(Channel, queue_declare_cmd(State)),
    State#{queue => Q}.

consume_queue(State = #{channel := Channel, queue := Q}) ->
    #'basic.consume_ok'{consumer_tag = ConsumerTag} =
        amqp_channel:call(Channel, #'basic.consume'{queue = Q, no_ack = true, no_local = true}),
    State#{consumer_tag => ConsumerTag}.

return_handler(#{channel := Channel}) ->
    amqp_channel:register_return_handler(Channel, self()).

stop_node(#{channel := Channel, consumer_tag := ConsumerTag}) ->
    #'basic.cancel_ok'{consumer_tag = ConsumerTag} =
        amqp_channel:call(Channel, #'basic.cancel'{consumer_tag = ConsumerTag}),
    amqp_channel:unregister_return_handler(Channel),
    catch(amqp_channel:close(Channel)).

set_phase(State, handshake = Phase) ->
    Ref = erlang:send_after(?PHASE_CHECK_INTERVAL, self(), {terminate_if_phase, handshake}),
    State#{phase => Phase, check_phase_timer_ref => Ref};
set_phase(State, Phase) ->
    State#{phase => Phase}.

handshake_complete(Pid, Node) ->
    gen_server:call(Pid, {handshake_complete, Node}).

pre_nodeup(Pid) ->
    gen_server:call(Pid, pre_nodeup).

post_nodeup(Pid) ->
    gen_server:call(Pid, post_nodeup).
