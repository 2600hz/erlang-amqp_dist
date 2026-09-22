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
        ,probe/1
        ,channel/1
        ,connection/1
        ,phase/1
        ]).

-ifdef(TEST).
-export([decode_frame/2
        ,safe_node_name/2
        ,normalize_send_result/1
        ,send_pending/2
        ,is_flat_bytes/1
        ,chunk_to_flat_list/1
        ,return_action/2
        ,m3_backoff/1
        ,m3_retry/2
        ,republish/2
        ,ack/2
        ,c4_swap/2
        %% 16.4 (PLAN.md): stats ETS surface. TEST-exported so the EUnit
        %% suite can pin the public-table invariants (race idempotency,
        %% default-row auto-insert) without a live broker.
        ,ensure_stats_table/0
        ,read_stats/1
        ,bump_stat/2
        ,drop_stats_row/0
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

%% m3 (PLAN.md): bounded basic.return retry (delivery guarantees).
%%
%% Every publish in this carrier is mandatory=true (see publish/2), so
%% an unroutable frame is returned to this node's return handler as
%% {#'basic.return'{}, #amqp_msg{}} with the byte-exact content. The
%% OTP/amqp_client-expert grounding (PLAN Phase 11): RabbitMQ NEVER
%% re-routes a returned message -- re-publishing is the only recovery;
%% a returned frame was never routed, so a successful re-publish cannot
%% double-deliver; and the per-node queue can be TRANSIENTLY absent in
%% two legitimate windows -- (a) simultaneous start (the peer's
%% amqp_dist_node declares its queue after we have already sent our
%% first connect/handshake frame), and (b) the peer's C4 in-place
%% channel/queue rebuild (the queue is absent from broker teardown until
%% c4_reopen redeclares it, ~10 s worst case). The retry bound is
%% therefore per-phase: a few fast retries for the handshake (well
%% inside the 20 s phase watchdog), more with a capped backoff for the
%% connected data path (spanning the C4 window); past the bound the
%% node stops FAIL-LOUD ({shutdown,{m3_return_exhausted,...}}) -- the
%% controller is linked, so the ERTS dist connection is torn down (the
%% TCP "dead socket" equivalent) instead of hanging or silently dying.
-define(M3_MAX_HANDSHAKE_RETRIES, 4).
-define(M3_MAX_DATA_RETRIES, 15).
-define(M3_MAX_BACKOFF_MS, 800).
%% m3: end-of-episode quiet window. After a successful verbatim
%% re-publish, if no further return arrives within this window the
%% queue-absence episode is over and the retry counters reset.
-define(M3_CLEAR_MS, 2000).
%% m3: basic.qos prefetch bound for the per-node consumer (manual-ack).
%% amqp_client never sends basic.qos and the broker default is
%% UNLIMITED in-flight unacked deliveries; prefetch N keeps the
%% delivery-tag backlog (and the ack-after-enqueue window) bounded.
-define(M3_PREFETCH, 10).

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
    {normalize_send_result(amqp_channel:call(Channel, Publish, #amqp_msg{props = Props, payload = Encoded})), byte_size(Encoded)}.

%% m3 (PLAN.md): re-publish a RETURNED #amqp_msg verbatim.
%%
%% basic.return is the broker's per-publish verdict on a mandatory,
%% unroutable publish; the returned #amqp_msg is byte-identical to what
%% was published (OTP/amqp_client-expert, PLAN Phase 11: the broker
%% copies the whole content back with no truncation in v4.0.x, and the
%% client reassembly from frames is always byte-exact). So the only
%% correct recovery is to re-publish the EXACT same #amqp_msg -- same
%% exchange/routing_key/mandatory, same props (including the peer's
%% reply_to), same payload (the encoded dist frame). Re-encoding here
%% would change the wire bytes and desync the peer's decode.
%%
%% `ok` means the frame was written to the wire again; routability is
%% confirmed ASYNCHRONOUSLY -- if it still cannot be routed, another
%% basic.return arrives and extends the retry episode. {error, _} means
%% the channel/connection is going away (normalize_send_result/1 maps
%% blocked/closing to {error, closed}); the m3_republish handler stops
%% fail-loud on it and C4's connection teardown takes over.
-spec republish(term(), map()) -> ok | {error, term()}.
%% The m3_republish/m3_clear timers carry the WHOLE returned frame
%% (the {#'basic.return'{}, #amqp_msg{}} pair -- the shape that arrives
%% at the node's return handler and that m3_retry/2 stores verbatim),
%% so unwrap it here; a bare #amqp_msg{} (test callers) is accepted
%% too.
republish({#'basic.return'{}, #amqp_msg{} = Msg}, State) ->
    republish(Msg, State);
republish(#'amqp_msg'{} = Msg, #{channel := Channel, exchange := X, remote_queue := RK})
  when is_pid(Channel) ->
    try
        Res = amqp_channel:call(Channel,
                                #'basic.publish'{exchange = X, routing_key = RK, mandatory = true},
                                Msg),
        normalize_send_result(Res)
    catch
        _:_ -> {error, closed}
    end;
republish(_Msg, _State) ->
    {error, closed}.

%% M1 (PLAN.md): normalize an amqp_channel:call/3 result to the exact
%% f_send return vocabulary dist_util:to_port/3 accepts
%% (lib/kernel/src/dist_util.erl):
%%
%%   ok
%%   {error, closed}   -> to_port self-delivers {tcp_closed, Socket}
%%                        to the setup process and CONTINUES;
%%   {error, _}        -> to_port ?shutdown2(_, {f_send_failed, Error});
%%   anything else     -> NO matching clause -> {case_clause, Value}
%%                        crash inside the handshake process.
%%
%% amqp_channel:call/3 (amqp_client 4.2.1 amqp_channel.erl:142-150,
%% check_block/3 :904-909) returns the BARE ATOMS `blocked` (publisher
%% flow control) and `closing` (channel/connection shutting down) for a
%% basic.publish, plus `{ok, Method}` / `{error, Reason}` shapes. Both
%% bare atoms used to reach to_port as-is and crash handle_call with
%% {case_clause, closing} / {case_clause, blocked} mid-handshake.
%% Normalize them to the closing-connection convention ({error, closed})
%% so the dying-channel case follows the same self-deliver+continue path
%% as a closed TCP socket; anything unexpected becomes {error, _}.
-spec normalize_send_result(term()) -> ok | {error, term()}.
normalize_send_result(ok) ->
    ok;
normalize_send_result({error, _} = Error) ->
    Error;
normalize_send_result(blocked) ->
    {error, closed};
normalize_send_result(closing) ->
    {error, closed};
normalize_send_result({error, closed, _More}) ->
    {error, closed};
normalize_send_result(Other) ->
    {error, {invalid_send_result, Other}}.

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
                ,return_episode => 0
                ,return_retries => 0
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
%% C4 probe/1: developer/runtime visibility into the per-node channel,
%% connection and phase. Deliberately a gen_server CALL (the caller
%% blocks on the node's mailbox) so there is no race between reading
%% the state and acting on it. Used by the C4 integration test to find
%% and kill a live channel from inside the peer VM.
-spec probe(pid()) -> map().
probe(Pid) ->
    gen_server:call(Pid, probe).

-spec channel(pid()) -> pid().
channel(Pid) ->
    maps:get(channel, probe(Pid)).

-spec connection(pid()) -> pid().
connection(Pid) ->
    maps:get(connection, probe(Pid)).

-spec phase(pid()) -> atom().
phase(Pid) ->
    maps:get(phase, probe(Pid)).

handle_call(probe, _From, State) ->
    {reply, #{phase => maps:get(phase, State, unknown)
             ,channel => maps:get(channel, State, undefined)
             ,connection => maps:get(connection, State, undefined)
             ,connection_label => maps:get(connection_label, State, undefined)
             ,node => maps:get(node, State, unknown)
             ,queue => maps:get(queue, State, undefined)
             ,consumer_tag => maps:get(consumer_tag, State, undefined)
             ,remote_queue => maps:get(remote_queue, State, undefined)
             ,action => maps:get(action, State, undefined)
             ,connected => case maps:get(phase, State, undefined) of
                               connected -> true;
                               _ -> false
                           end
             }
    ,State};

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

%% m6 (PLAN.md): net_kernel ticks a connection owner from the moment it
%% is registered -- connecting side at Mod:setup spawn, accepting side at
%% accept_pending/mark_pending -- i.e. well BEFORE the dist handshake
%% completes (net_kernel.erl handle_info(tick) broadcasts to every pid in
%% conn_owners: 26.2.5:1192-1206 / 27.3.4.15:1620-1634 / 28.5.0.4:1637-1651;
%% owner registration is pre-handshake on both sides). mf_tick itself is
%% con_loop-gated (dist_util send_tick 26:1156/27:1157/28:1163), but the
%% messages pile up in the owner mailbox during the handshake and are
%% drained the instant con_loop starts. In this carrier the connected-phase
%% flip is delegated to the asynchronously-spawned input handler
%% (dist_cntrlr_input_setup -> amqp_dist_node:receiver/2), so a piled-up
%% tick cast that beat the receiver call used to hit the handshake clause
%% below and flip phase => connected WITHOUT a receiver -- subsequent peer
%% data fell into the unhandled-info catch-all and was silently dropped
%% while net_kernel still reported the node connected (dead data path).
%% It also let the init-phase fall through to publish(keep_alive), injecting
%% a frame into the pre-handshake channel.
%%
%% OTP-expert grounded resolution: a pre-connected tick is a best-effort,
%% idempotent keepalive hint (dist_util need_to_tick/4 26:1194-1200 /
%% 27:1195-1201 / 28:1201-1207) -- it is never a state transition, never
%% fatal on arrival, and nothing is lost by dropping it because net_kernel
%% re-ticks every net_ticktime interval and the first connected-phase tick
%% resumes keepalive. Ignore and stay put; `handshake_complete` /
%% `{receiver, _}` are the ONLY paths to phase `connected`.
handle_cast(tick, #{phase := Phase} = State)
  when Phase =:= init; Phase =:= handshake ->
    {noreply, State};

handle_cast(tick, State) ->
    {_Result, Size} = publish(keep_alive, State),
    bump_stat(?POS_SENT, Size),
    {noreply, State};

handle_cast({send, Data}, State) ->
    {_Result, Size} = publish(Data, State),
    bump_stat(?POS_SENT, Size),
    {noreply, State};

%% C4 (PLAN.md): recovery message, see c4_recover/1. The C4 entry
%% points (server_cancel / basic.cancel / channel 'DOWN') all cast this
%% so the gen_server is not re-entered from inside a handle_info.
handle_cast(c4_recover, State) ->
    case c4_recover(State) of
        {noreply, NewState} -> {noreply, NewState};
        {stop, Reason, NewState} -> {stop, Reason, NewState}
    end;

handle_cast(_Msg, State) ->
    {noreply, State}.

%% @private
handle_info({#'basic.consume'{}, _Pid}, State) ->
    {noreply, State};

%% m3 (PLAN.md): bounded retry of an unroutable mandatory publish.
%%
%% Every publish in this carrier is mandatory=true (see publish/2), so a
%% frame whose target queue is absent comes back to this node's return
%% handler as {#'basic.return'{}, #amqp_msg{}} -- with the byte-exact
%% original content (OTP/amqp_client-expert, PLAN Phase 11: the broker
%% returns the full content and NEVER re-routes it; re-publishing is the
%% only recovery, and because the returned frame was never routed a
%% successful re-publish cannot double-deliver).
%%
%% Pre-m3 handling was the bug: a return in `connected` phase sent
%% {amqp_closed, Receiver} -- a SINGLE spurious return (e.g. the remote
%% queue's brief C4 rebuild gap) tore down a working connection -- and a
%% return in `init`/`handshake` was silently dropped, losing the
%% handshake frame and stalling until the 20 s phase watchdog. Now every
%% return enters m3_retry/2: backoff'd verbatim re-publishes survive
%% transient queue absence; past the bounded retries we stop FAIL-LOUD
%% (never `normal`: the controller is linked, so a non-normal exit
%% propagates to the ERTS dist connection teardown -- the TCP dead-
%% socket equivalent, not a phantom).
handle_info({#'basic.return'{}, #amqp_msg{} = Msg}, State) ->
    m3_retry(Msg, State);
handle_info({#'basic.return'{}, _Other}, State) ->
    {noreply, State};

%% m3: a scheduled verbatim re-publish fires. If the episode/counter
%% still match (no newer return re-scheduled in the meantime), re-publish
%% the returned #amqp_msg as-is: `ok` means the frame is on its way again
%% -- routability is confirmed asynchronously (a further return extends
%% the episode; the m3_clear timer ends it once no return follows within
%% the window). {error, _} means the channel/connection is going away
%% (C4's connection teardown takes over): fail loud. A timer whose
%% {Ep, N} no longer matches the state is stale (a newer return bumped
%% the counter, or the episode moved on) -- drop it.
handle_info({m3_republish, {Ep, N}, Msg}, #{return_episode := Ep, return_retries := N} = State) ->
    case republish(Msg, State) of
        ok ->
            erlang:send_after(?M3_CLEAR_MS, self(), {m3_clear, Ep, N}),
            {noreply, State};
        {error, _} = Error ->
            {stop, {shutdown, {m3_republish_failed, Error}}, State}
    end;
handle_info({m3_republish, _Stale, _Msg}, State) ->
    {noreply, State};

%% m3: no return arrived within the clear window after a successful
%% re-publish -> the queue-absence episode is over; reset the counters
%% (and bump the episode so stale m3_republish/m3_clear timers from this
%% episode are dropped). A clear whose {Ep, N} no longer matches (returns
%% kept the episode alive) is stale -- drop it.
handle_info({m3_clear, Ep, N}, #{return_episode := Ep, return_retries := N} = State) ->
    {noreply, State#{return_episode => Ep + 1, return_retries => 0}};
handle_info({m3_clear, _OldEp, _OldN}, State) ->
    {noreply, State};

%% C4 (PLAN.md): server-initiated consumer cancellation.
%%
%% amqp_client 4.2.1 delivers a broker-sent basic.cancel to
%% amqp_direct_consumer:handle_server_cancel/2 as
%%   {server_cancel, #'basic.cancel'{consumer_tag = Tag, nowait = _}}
%% (amqp_channel.erl:763-764 forwards it synchronously and the channel
%% STAYS ALIVE -- no exit). The pre-C4 code only matched the bare record
%% (the client-initiated shape that stop_node/1 produces), so a server
%% cancellation fell into the catch-all and the per-node queue data path
%% went permanently silent while the node was still marked "connected"
%% (C4: dangling connection; recovery then waits for net_tick_timeout).
%%
%% The server does not tell us which queue was cancelled, and the bare
%% record (matched below) can mean either a client-initiated cancel (our
%% own stop_node teardown -- but that path is always followed by
%% basic.cancel_ok, which stops us) or an old-client server cancel.
%% Either way the reliable recovery is to rebuild the channel, queue and
%% consumer (c4_recover/1): the pre-C4 "ignore" answer is the bug.
handle_info({server_cancel, #'basic.cancel'{} = Cancel}, State) ->
    ?LOG_INFO("server cancelled consumer ~p => rebuilding channel/queue",
              [Cancel]),
    gen_server:cast(self(), c4_recover),
    {noreply, State};

%% @private
handle_info(#'basic.cancel'{}, State) ->
    ?LOG_INFO("consumer ~p cancelled => rebuilding channel/queue",
              [maps:get(consumer_tag, State, undefined)]),
    gen_server:cast(self(), c4_recover),
    {noreply, State};

%% @private
handle_info(#'basic.cancel_ok'{}, State) ->
    {stop, normal, State};

handle_info({#'basic.deliver'{delivery_tag = Tag}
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
            ack(maps:get(channel, State), Tag),
            {noreply, set_phase(State#{remote_queue => Queue}, handshake)};
        _Bad ->
            decode_fail(connect_confirmation, State)
    end;

handle_info({#'basic.deliver'{delivery_tag = Tag}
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
            ack(maps:get(channel, State), Tag),
            {noreply, State#{data => queue:in(Data, QData)}};
        _Bad ->
            decode_fail(handshake_frame, State)
    end;

handle_info({#'basic.deliver'{delivery_tag = Tag}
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
        {ok, keep_alive} ->
            ack(maps:get(channel, State), Tag),
            {noreply, State};
        {ok, Data} when is_binary(Data) ->
            Receiver ! {data, self(), Data},
            ack(maps:get(channel, State), Tag),
            {noreply, State};
        {ok, Data} when is_list(Data) ->
            %% Connected-phase firehose: the remote may publish several
            %% handshake phases' worth of frames to our queue in a burst
            %% (channel/queue settle + our input handler registration is
            %% asynchronous). A list-shaped chunk on a *connected* node
            %% is a stale handshake delivery. dist_util is strict that a
            %% received chunk is exactly one whole handshake message; we
            %% accept the chunk as frames (it is a list of ints/bins),
            %% deliver it, and let the peer's next frame re-sync.
            Receiver ! {data, self(), Data},
            ack(maps:get(channel, State), Tag),
            {noreply, State};
        {ok, Bad} ->
            ?LOG_WARNING("connected node ~s got non-data term ~P (payload ~p bytes)",
                         [maps:get(node, State, unknown), Bad, 6, byte_size(Payload)]),
            decode_fail(data_frame, State);
        badarg ->
            decode_fail(data_frame, State)
    end;

handle_info({'DOWN', ControllerRef, process, Controller, _Info}
           ,#{controller := Controller, controller_ref := ControllerRef} = State) ->
    ?LOG_INFO("controller ~p went down => ~p", [Controller, _Info]),
    {stop, normal, State};

handle_info({'DOWN', ReceiverRef, process, Receiver, _Info}
           ,#{receiver := Receiver, receiver_ref := ReceiverRef} = State) ->
    ?LOG_INFO("receiver ~p went down => ~p", [Receiver, _Info]),
    {stop, normal, State};

handle_info({'DOWN', ChannelRef, process, Channel, Reason}
           ,#{channel := Channel, channel_ref := ChannelRef} = State) ->
    %% C4 (PLAN.md): a dead per-node channel used to leave the node
    %% alive & "connected" with its data path silently gone. Every
    %% channel loss (server soft error 4xx, queue deletion cascade,
    %% client-side kill) is now treated as "rebuild the channel, queue
    %% and consumer". The one exception is a channel that died BECAUSE
    %% its connection is closing: amqp_client 4.2.1 sends every channel
    %% {shutdown, {connection_closing, Reason}} when the connection
    %% starts its close handshake (amqp_channel:handle_connection_closing
    %% -> handle_shutdown), so the connection's own 'DOWN' handler is the
    %% single teardown path there -- recovery must not fight a dying
    %% connection. Verified: amqp_client 4.2.1 exits a soft-server-closed
    %% channel with {shutdown, {server_initiated_close, Code, Text}} and
    %% keeps the connection usable (OTP-expert grounded).
    case Reason of
        {shutdown, {connection_closing, _}} ->
            ?LOG_INFO("channel ~p went down with connection closing (~p); "
                      "letting the connection 'DOWN' handler stop the node",
                      [Channel, Reason]),
            {noreply, State};
        _ ->
            ?LOG_WARNING("channel ~p went down => ~p; rebuilding channel/queue",
                         [Channel, Reason]),
            gen_server:cast(self(), c4_recover),
            {noreply, State}
    end;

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


%% m3: manual-ack-after-enqueue. With no_ack=false the delivery stays
%% unacked until we have durably placed it (enqueued for the handshake,
%% handed to the receiver for the data plane) -- a crash between broker
%% delivery and placement re-queues the frame instead of silently
%% dropping it. basic.ack is asynchronous; amqp_channel:cast/2 is the
%% conventional call (a closing channel silently drops the cast -- the
%% C4 rebuild/requeue path covers that). Never raises: dead channel ->
%% catch. NOTE this carrier's per-node queues are EXCLUSIVE, so a
%% CONNECTION crash still deletes the queue and any unacked frames with
%% it; the ack protects the channel-level window within a live
%% connection (the narrow m3 window).
ack(Channel, Tag) when is_pid(Channel), is_integer(Tag) ->
    catch amqp_channel:cast(Channel, #'basic.ack'{delivery_tag = Tag, multiple = false}),
    ok;
ack(_Channel, _Tag) ->
    ok.


%% @private
code_change(_OldVsn, State, _Extra) ->
    {ok, State}.



%% ------------------------------------------------------------------
%% m3 (PLAN.md): delivery guarantees helpers
%% ------------------------------------------------------------------


-spec encode(term()) -> binary().
encode(Term) ->
    term_to_binary(Term).

%% C2 (PLAN.md): the only decode boundary for untrusted broker payloads.
%% `safe` forbids atom/fun/ref/export-entry CREATION (i.e. the atom-table
%% exhaustion that used to be a fatal VM crash), but it does not bound
%% allocation share of the decoded size, so we also reject envelopes
%% whose decoded payload exceeds max_payload_size() (the broker's
%% frame_max is per-frame, not per-message -- bodies are reassembled
%% across frames, so the carrier must cap message size itself).
%%
%% m4 (PLAN.md): the pre-m4 envelope wrapped every ETF-encoded dist
%% frame in base64 (~1.33-1.54x wire overhead + 2-3 extra copies each
%% way, incl. the acceptor's discovery heartbeat pings). The ETF
%% term_to_binary/1 encoding is ALREADY self-delimiting (a length
%% prefix + term structure; no term embeds an unescaped framing byte,
%% and a truncated body fails the decode), so the frame boundary that
%% the base64 text encoding provided is preserved by the broker's own
%% per-message framing. The wire format is now raw
%% term_to_binary(term) / binary_to_term(bin, [safe]); base64 is gone.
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
    binary_to_term(Bin, [safe]).

%% C2: envelope decoder used by the basic.deliver handlers. Bounded
%% decode (`max_payload_size` cap) with the OTP `safe` option: no atoms,
%% funs, refs, or export entries are ever created from a pre-auth broker
%% payload. Returns {ok, Term} or _Bad; _Bad is treated by the deliver
%% handlers as "drop frame / tear the connection down" (decode_fail/2)
%% -- mirroring dist_util's fail-closed handling of malformed frames.
%%
%% m4 (PLAN.md): the raw (non-base64) ETF envelope. A truncated or
%% corrupt body raises badarg from binary_to_term (fail closed), exactly
%% as a base64-decoding failure did pre-m4; a legitimate frame decodes
%% with ~25-50% less wire traffic (base64's 4/3 expansion is gone) and
%% no base64 copy. See encode/1 and decode/1 for the m4 rationale.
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
    %% m7: single source of truth -- default_value/1 in this module
    %% (parameter/1 == application:get_env fallback), same value a loaded
    %% .app.src carries.
    amqp_dist_acceptor:parameter(max_payload_size).

%% C2: a malformed/suspicious pre-auth frame has been seen on this
%% node's channel. Fail closed: log it, then stop the node. The dist
%% controller is linked to us, so dist_util's ?shutdown path runs and
%% net_kernel tears the connection down (matching the fail-closed
%% discipline of a bad frame on a socket carrier).
decode_fail(What, #{action := Action, node := Node} = State) ->
    ?LOG_WARNING("dropping malformed pre-auth ~p frame for node ~s "
                 "(action ~s); tearing connection down [phase=~p]", [What, Node, Action, maps:get(phase, State, unknown)]),
    {stop, normal, State}.

%% m3: decide what a basic.return for phase Phase (with Retries returns
%% already spent in the current queue-absence episode) should do.
%%
%%   init/handshake  the peer's queue normally appears as soon as the
%%                   peer's amqp_dist_node declares it (simultaneous
%%                   startup, or a connect racing the peer's boot);
%%                   retry a few times (well inside the 20 s phase
%%                   watchdog), then fail loud.
%%   connected       a return here is the remote node's C4 in-place
%%                   rebuild gap (its queue is absent from broker
%%                   teardown until c4_reopen redeclares it -- worst
%%                   case ~10 s); retry enough to span that window,
%%                   then fail loud (the peer's data path is as gone as
%%                   a dead TCP socket and net_tick_timeout would kill
%%                   the reference carrier anyway).
%%   anything else   fail closed.
-spec return_action(atom(), non_neg_integer()) -> retry | teardown.
return_action(init, N) when N < ?M3_MAX_HANDSHAKE_RETRIES -> retry;
return_action(handshake, N) when N < ?M3_MAX_HANDSHAKE_RETRIES -> retry;
return_action(connected, N) when N < ?M3_MAX_DATA_RETRIES -> retry;
return_action(_Phase, _N) -> teardown.

%% m3: exponential backoff (ms) for the N-th retry (N = returns already
%% spent in this episode; the first retry waits 100 ms), capped so a
%% long absence does not spread retries out indefinitely.
-spec m3_backoff(non_neg_integer()) -> pos_integer().
m3_backoff(N) when N =< 1 -> 100;
m3_backoff(N) ->
    erlang:min(100 * (1 bsl (N - 1)), ?M3_MAX_BACKOFF_MS).

%% m3: a returned frame. State carries the queue-absence EPISODE:
%%   return_episode  integer, bumped when an episode ends (m3_clear)
%%   return_retries  consecutive returns in the current episode
%% Each return schedules a verbatim re-publish (m3_republish) after a
%% backoff and bumps return_retries; past the phase bound we stop
%% FAIL-LOUD (never `normal`: the linked controller propagates a
%% non-normal exit to the ERTS dist connection teardown -- no phantom
%% "connected but silent" state). Keys default to 0 so a post-C4-swap
%% state (fresh start_amqp map that never carried the episode) is
%% handled the same as a fresh init.
m3_retry(Msg, State) ->
    Phase = maps:get(phase, State, unknown),
    Ep = maps:get(return_episode, State, 0),
    N = maps:get(return_retries, State, 0),
    case return_action(Phase, N) of
        retry ->
            N1 = N + 1,
            erlang:send_after(m3_backoff(N), self(), {m3_republish, {Ep, N1}, Msg}),
            {noreply, State#{return_episode => Ep, return_retries => N1}};
        teardown ->
            {stop, {shutdown, {m3_return_exhausted, Phase, N}}, State}
    end.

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

%% M3 (PLAN.md): f_recv framing -- one decoded AMQP delivery MUST be
%% exactly one complete dist handshake message.
%%
%% OTP grounding (26.2.5 / 27.3.4.15 / 28.5.0.4 dist_util.erl, verified
%% byte-identical): every dist_util f_recv call site is
%% `Recv(Socket, 0, infinity)` -- there is NO Length > 0 site in any
%% version, and no call after the handshake (con_loop uses
%% erlang:dist_get_data). Each recv_* parses ONE frame from its single
%% {ok, Data} and drops or fails on surplus: recv_name_new /
%% recv_challenge_new do `lists:split(NameLen, Rest)` and IGNORE the
%% residue; recv_complement / recv_challenge_reply /
%% recv_challenge_ack pattern-match an exact-length list, so a merged
%% surplus FAILS the guard and ?shutdown2s the connection; recv_status
%% `$s` must be one exact status string. dist_util has NO re-chunking /
%% unrecv / carry-over -- the reference carrier inet_tcp_dist gets
%% one-message-per-f_recv from {packet,4} socket framing
%% (f_setopts_pre_nodeup; recv(S,0) in packet mode returns one
%% header-stripped packet), and this AMQP carrier must enforce the same
%% bound itself.
%%
%% So: recv/3 pops exactly ONE queued delivery per call (the
%% handle_call(recv) clause de-queues a single term), converts it to the
%% flat-byte list the handshake patterns require, and rejects (badarg)
%% anything that is not a flat byte string -- a nested/non-byte term
%% (C2: a decoded non-data shape that slipped past the phase guards)
%% cannot become a "frame" and must never merge with another term. The
%% pre-M3 Length > 0 accumulation path (which merged several deliveries
%% into one {ok, Data} and silently discarded surplus -- desyncing the
%% handshake) is gone; like dist_util, Length is accepted for API
%% compatibility but only 0 is ever used (verified: no OTP call site
%% passes another value) and 0/N behave identically.
%%
%% `Length` is deliberately unused (kept for the gen_tcp f_recv shape);
%% Timeout is honoured as a whole-call deadline on the no-data spin.
%% m1 (PLAN.md): the per-call gen_server:call below is `infinity` -- the
%% carrier never adds a finite handshake sub-deadline (dist_util passes
%% (S, 0, infinity) at every f_recv site; a slow peer that stalls the
%% handshake is bounded by the OTP setup timer, net_setuptime, not by
%% this call).
-spec recv(pid(), 0 | pos_integer(), timeout()) -> {ok, list()} | {error, empty | timeout | closed}.
recv(Pid, Length, Timeout) ->
    recv_loop(Pid, Length, {erlang:system_time(millisecond), Timeout}).

recv_loop(_Pid, _Length, {_, Timeout})
  when is_integer(Timeout) andalso Timeout =< 0 ->
    {error, timeout};
recv_loop(Pid, Length, Timeout) ->
    case gen_server:call(Pid, recv, 'infinity') of
        {ok, Data} ->
            {ok, chunk_to_flat_list(Data)};
        {error, empty} ->
            timer:sleep(25),
            recv_loop(Pid, Length, decr_timeout(Timeout))
    end.

%% M3: convert one decoded AMQP delivery to the flat-byte list that
%% dist_util's handshake patterns require (every f_recv call site
%% matches `{ok, [$X | _]}`-style list patterns; a binary is converted,
%% a flat-bytes list is passed through, and anything else -- a decoded
%% non-data term, C2 -- raises badarg so it can never be handed to
%% dist_util or merged into another delivery). This is the enforcement
%% point for the one-delivery-per-message invariant.
-spec chunk_to_flat_list(term()) -> list().
chunk_to_flat_list(Data) when is_binary(Data) ->
    binary_to_list(Data);
chunk_to_flat_list(Data) when is_list(Data) ->
    case is_flat_bytes(Data) of
        true  -> Data;
        false -> erlang:error(badarg)
    end;
chunk_to_flat_list(_Other) ->
    erlang:error(badarg).

%% M3: a flat byte string (list of integers 0..255 and/or binaries,
%% in any nesting -- iolist semantics). This is exactly the shape
%% dist_util's handshake patterns can consume; a nested term or a
%% non-byte integer cannot be part of a handshake frame.
-spec is_flat_bytes(term()) -> boolean().
is_flat_bytes(L) when is_list(L) ->
    lists:all(fun is_flat_bytes/1, L);
is_flat_bytes(B) when is_binary(B) ->
    true;
is_flat_bytes(I) when is_integer(I) ->
    I >= 0 andalso I =< 255;
is_flat_bytes(_) ->
    false.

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
%%
%% m1 (PLAN.md): on the f_send path the gen_server:call must not add a
%% FINITE deadline shorter than the OTP setup watchdog (net_setuptime,
%% default ?SETUPTIME 7000 ms). OTP-expert grounding (26.2.5/27.3.4.15/
%% 28.5.0.4 net_kernel.erl + dist_util.erl): the OTP setup watchdog is a
%% per-step timer (`dist_util:setup_timer/2` recurses with the FULL
%% timeout on every reset_timer) that expires with
%% `setup_timer_timeout`; it is never passed to f_send/f_recv (all seven
%% f_recv sites are (S, 0, infinity), f_send is 2-arity) and the
%% reference inet_tcp_dist f_send is inet_tcp:send/2 (no timeout
%% expressible). So a slow broker must never be aborted mid-handshake by
%% a carrier-added {timeout,{gen_server,call,_}} exit -- hence
%% `infinity` on the synchronous branch. safe_send/2 (M1) still maps a
%% caller-side gen_server call timeout to {error, timeout}, so this
%% remains the f_send contract shape dist_util:to_port/3 accepts.
send(Pid, Data) ->
    case persistent_term:get(?AMQP_DIST_SEND_MODE, ?AMQP_DIST_SEND_MODE_DEFAULT) of
        sync -> gen_server:call(Pid, {send, Data}, 'infinity');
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

%% m1 (PLAN.md): setup/1 is the FIRST f_send (the {amqp_dist, connect} /
%% {amqp_dist, confirmed} control frame published from do_setup /
%% do_accept). Its gen_server:call must not add a finite deadline shorter
%% than the OTP setup watchdog (net_setuptime, default 7 s; see the m1
%% comment on send/2): on a slow broker the old 5 s default fired before
%% the OTP timer and aborted with a non-OTP {timeout,{gen_server,call,_}}
%% exit. The do_setup / do_accept caller keeps the real deadline -- the
%% dist_util setup timer, which expires the handshake process with
%% setup_timer_timeout (dist_util.erl start_timer/setup_timer, full
%% timeout re-armed on every reset_timer). `infinity` mirrors the
%% reference carrier (inet_tcp_dist f_send / f_recv have no finite
%% timeouts).
setup(Pid) ->
    gen_server:call(Pid, setup, 'infinity').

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
               ,fun set_prefetch/1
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

%% Return the fold's accumulated #{} map, never the {ok, Map} wrapper;
%% start_amqp re-wraps the successful fold result in {ok, _} so all
%% callers ({init/1}, c4_reopen_retry) keep the established contract.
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

%% C4 (PLAN.md): rebuild the per-node channel, queue and consumer after a
%% channel/queue/consumer loss.
%%
%% Recovery strategy: open a WHOLE FRESH broker connection (not just a
%% new channel on the surviving connection) and redeclare/reconsume the
%% per-node queue on it. Grounding (amqp_client 4.2.1 / RabbitMQ 4.x,
%% OTP-expert):
%%  - a server soft channel close (404/405/406...) exits the channel
%%    with {shutdown, {server_initiated_close, Code, Text}} and the
%%    connection stays usable; the freed channel NUMBER is immediately
%%    reused by open_channel/2
%%  - an exclusive queue is owned by the CONNECTION pid, not the channel,
%%    so any redeclare on a different (still-alive) connection gets 405
%%    RESOURCE_LOCKED -- which is exactly why recovery first closes the
%%    old connection AND waits for it to be fully gone before a new
%%    connection redeclares the queue (c4_reopen: close -> 'DOWN' ->
%%    retry loop; RabbitMQ deletes exclusive queues when the owning
%%    connection terminates, which may lag the client-side close)
%% A whole fresh connection is therefore the only reliable recovery, and
%% it also restores the broker-side authentication context (tokens/
%% credentials may have rotated while we were down).
%%
%% The per-node queue name is STABLE across recovery (queue_name/1 uses
%% node()+action+peer, not the node or connection pid): the peer's
%% amqp_dist_node keeps publishing to the queue name it learned during
%% the handshake, so a recovered node MUST redeclare the very same name
%% or the peer's outbound path dies (mandatory=true publish -> the
%% peer's return_handler -> {amqp_closed,...} -> whole connection torn
%% down). See queue_name/1.
%%
%% Design: all C4 entry points (server_cancel / basic.cancel /
%% channel 'DOWN' / c4_recover cast) funnel here. Recovery is a
%% self-healing attempt -- any failure is logged and becomes a
%% {stop, {shutdown, c4_recover_failed, Reason}, State} so the
%% dist controller is killed via its link (C4: we deliberately do NOT use
%% {stop, normal, ...} on the loss path; ERTS tears the connection down
%% when the controller/owner EXITS, and with this carrier a `normal`
%% exit of amqp_dist_node is silently dropped by the non-trapping
%% con_loop link -- the pre-C4 "alive but silent" state was exactly this
%% trap, so even a failed recovery must fail LOUD, not normal).
%%
%% No active state is silently discarded: during the (synchronous)
%% recovery the dist data plane is frozen (recv will not move), and any
%% deliveries that arrive for the OLD channel are dropped by amqp_client
%% itself when we abandon the old channel -- the data loss window is the
%% same as a broker-side connection reset, which a socket carrier would
%% also see. Handshake-phase nodes restart the whole connection through
%% the ?PHASE watchdog/connect path; connected-phase nodes are rebuilt
%% in place.
%% NOTE (C4 regression, caught by t9_recovery): what must survive the
%% rebuild is the REMOTE queue -- the peer's queue this node publishes
%% to, learned during the handshake. The LOCAL queue name is NOT passed
%% through: declare_queue/1 re-derives it from queue_name/1
%% (node()+action+peer+self()), which is stable across a rebuild by
%% construction (see the c4_reopen KDoc). Passing the local `queue` here
%% and binding it to `remote_queue` in c4_reopen_retry/5 made a
%% recovered node publish to ITSELF and stop matching the peer's
%% deliveries (the connected-phase basic.deliver clause matches on
%% remote_queue), i.e. a silently dead data path in BOTH directions
%% while phase still read `connected`.
c4_recover(#{connection := Connection,
             connection_label := Label,
             node := Node,
             remote_queue := RemoteQueue,
             action := Action} = State) ->
    case c4_reopen(Connection, Label, Node, RemoteQueue, Action) of
        {ok, NewState} ->
            ?LOG_INFO("rebuilt channel/queue for ~s (action ~s)",
                      [Node, Action]),
            {noreply, c4_swap(NewState, State)};
        {error, Reason} ->
            ?LOG_WARNING("channel/queue recovery failed for ~s (~s) => ~p; "
                         "stopping node (connection ~p)", [Node, Action, Reason, Connection]),
            {stop, {shutdown, {c4_recover_failed, Reason}}, State}
    end;
c4_recover(State = #{phase := init, caller := Caller}) ->
    %% init phase: the connect confirmation can never have been queued;
    %% the caller (do_setup) is waiting on us -- fail it cleanly.
    ?LOG_WARNING("channel lost during init for ~s; failing setup",
                 [maps:get(node, State, unknown)]),
    catch gen_server:reply(Caller, {error, c4_channel_lost}),
    {stop, {shutdown, {c4_recover_failed, init_phase}}, State};
c4_recover(State) ->
    ?LOG_WARNING("channel lost before AMQP setup completed; stopping node"),
    {stop, {shutdown, {c4_recover_failed, no_channel}}, State}.

%% Reopen a channel on a FRESH broker connection and redeclare/recreate
%% the per-node queue + consumer. Returns {ok, NewState} or {error, R}.
%%
%% C4: the old connection must be FULLY gone before the new one redeclares
%% the exclusive queue. RabbitMQ deletes an exclusive queue only when the
%% OWNING CONNECTION actually terminates (rabbit_amqqueue_common:
%% delete_exclusive on connection close -- broker-side process teardown
%% can lag the client observing the close by a moment). The new
%% connection's declare races that deletion; if it wins, the broker
%% returns 405 RESOURCE_LOCKED and the NEW channel dies too
%% ({shutdown,{server_initiated_close,405,_}} -- observed in the C4 test
%% and grounded in rabbit_amqqueue.erl exclusive-owner checks). So we
%% wait for the old connection 'DOWN' (confirming ERTS side is gone),
%% then retry the whole reopen (new connection + declare + consume) on
%% 405 for a bounded number of attempts, with a settle poll between.
c4_reopen(Connection, Label, Node, RemoteQueue, Action) ->
    try amqp_connection:close(Connection)
    catch _:_ -> ok
    end,
    wait_down(Connection, 5000, 100),
    c4_reopen_retry(Label, Node, RemoteQueue, Action, _AttemptsRemaining = 5).

%% NOTE on return shape: start_amqp/1 already returns {ok, Map} (or
%% {error, _}), so the success path here must return that value as-is --
%% wrapping it (e.g. {ok, start_amqp(...)}) produces {ok, {ok, Map}} and
%% c4_swap/2 crashes on maps:merge(badmap). C4 regression caught by the
%% t9_recovery integration test.
c4_reopen_retry(_Label, _Node, _RemoteQueue, _Action, 0) ->
    {error, exclusive_queue_reopen_exhausted};
c4_reopen_retry(Label, Node, RemoteQueue, Action, AttemptsRemaining) ->
    case start_connection(Label) of
        {ok, NewConnection} ->
            CMon = erlang:monitor(process, NewConnection),
            Result =
                try
                    %% RemoteQueue is the PEER's queue (learned at
                    %% handshake); our own `queue` is re-derived by
                    %% declare_queue/1 and must NOT be seeded here.
                    State0 = #{connection => NewConnection
                              ,connection_label => Label
                              ,node => Node
                              ,remote_queue => RemoteQueue
                              ,action => Action
                              ,phase => connected
                              },
                    start_amqp(State0)
                catch
                    Class:Reason ->
                        {error, {setup_failed, Class, Reason}}
                end,
            case Result of
                {ok, Map} when is_map(Map) ->
                    erlang:demonitor(CMon, [flush]),
                    {ok, Map};
                {error, _} = Err ->
                    case reopen_405_retryable(Err)
                        andalso AttemptsRemaining > 1 of
                        true ->
                            ?LOG_WARNING("c4_reopen: exclusive queue still "
                                         "locked by old connection teardown; "
                                         "retrying (~p attempts left)",
                                         [AttemptsRemaining - 1]),
                            erlang:demonitor(CMon, [flush]),
                            catch amqp_connection:close(NewConnection),
                            timer:sleep(500),
                            c4_reopen_retry(Label, Node, RemoteQueue, Action,
                                            AttemptsRemaining - 1);
                        false ->
                            erlang:demonitor(CMon, [flush]),
                            catch amqp_connection:close(NewConnection),
                            Err
                    end
            end;
        {error, Reason} ->
            {error, {connection_start_failed, Reason}}
    end.

%% C4: errors that mean the current attempt failed because the OLD
%% connection's exclusive queue was still held (405 RESOURCE_LOCKED) --
%% the only retryable reopen failure. The error term can carry the 405
%% in several nested shapes depending on how the channel close surfaced:
%% start_amqp folds every exception to {error, Exception}; a pending
%% amqp_channel:call on a server-closed channel raises an exit whose
%% reason is {{shutdown,{server_initiated_close,405,_}},
%%             {gen_server,call,Args}} (gen_server:call exit wrapping) or
%% {shutdown,{server_initiated_close,405,_}} (channel exit already
%% propagated), either of which lands in {error,{setup_failed,exit,...}}.
%% Search the whole subtree so no harmless wrap defeats the retry.
reopen_405_retryable(Err) ->
    contains_405(Err).

contains_405({server_initiated_close, 405, _}) -> true;
contains_405(T) when is_tuple(T) ->
    lists:any(fun contains_405/1, tuple_to_list(T));
contains_405(L) when is_list(L) ->
    lists:any(fun contains_405/1, L);
contains_405(_) ->
    false.

%% C4: wait for a monitored process to be observed down (or timeout),
%% so the broker-side teardown of its exclusive queues has had a chance
%% to complete before a new connection redeclares them.
wait_down(Pid, Timeout, _Tick) when Timeout =< 0 ->
    ?LOG_WARNING("c4_reopen: old connection ~p not observed down in time; "
                 "proceeding anyway", [Pid]),
    ok;
wait_down(Pid, Timeout, Tick) ->
    MRef = erlang:monitor(process, Pid),
    receive
        {'DOWN', MRef, process, Pid, _Info} -> ok
    after Tick ->
            erlang:demonitor(MRef, [flush]),
            case is_process_alive(Pid) of
                true -> wait_down(Pid, Timeout - Tick, Tick);
                false -> ok
            end
    end.

start_connection(Label) ->
    case c4_connection_params(Label) of
        {ok, Params} ->
            catch amqp_connection:start(Params);
        Error ->
            Error
    end.

c4_connection_params(undefined) ->
    case application:get_env(amqp_dist, connections) of
        {ok, [Uri | _]} -> c4_params_from_uri(Uri);
        _ -> {error, no_connection_uri}
    end;
c4_connection_params(Label) ->
    case acceptor_broker_params(Label) of
        {ok, Params} -> {ok, Params};
        _ ->
            case application:get_env(amqp_dist, connections) of
                {ok, [Uri | _]} -> c4_params_from_uri(Uri);
                _ -> {error, no_connection_uri}
            end
    end.

c4_params_from_uri(Uri) ->
    try amqp_uri:parse(Uri) of
        {ok, Params} -> {ok, Params};
        Error -> Error
    catch
        _:_ -> {error, invalid_uri}
    end.

%% The acceptor keeps the original (decrypted) amqp_params in its
%% connections state under the URI; the node only learned the
%% connection pid + label at start/5. Ask the acceptor for the params so
%% a labelled deployment (acceptor owns the credentials) recovers with
%% the SAME credentials the acceptor is using.
-define(C4_ACCEPTOR_TIMEOUT, 5000).
%% ^ C4: worker gen_server's call timeout when asking the acceptor for
%% the broker connection params (ms). The acceptor is on the same
%% broker, so 5 s is generous for a label lookup.

acceptor_broker_params(Label) ->
    case whereis(amqp_dist_acceptor) of
        Pid when is_pid(Pid) ->
            case catch gen_server:call(Pid, {broker_params, Label},
                                       ?C4_ACCEPTOR_TIMEOUT) of
                {ok, Params} -> {ok, Params};
                _ -> {error, unknown_label}
            end;
        _ ->
            {error, no_acceptor}
    end.

%% C4 swap: merge the freshly rebuilt channel/queue into the dist-facing
%% state. The receiver/controller were registered against the OLD
%% channel's data path, but they are process pids wired through the dist
%% handle, not channel-bound -- preserving them keeps the ERTS dist
%% connection (and the {data, ...} flow) alive across the recovery.
c4_swap(NewState, OldState) ->
    %% C4 (regression caught by t9_recovery): drop the monitors on the
    %% ABANDONED channel/connection before installing the new ones.
    %%
    %% c4_reopen closes the old broker connection, so its 'DOWN' is
    %% already in flight (wait_down/3 consumes only ITS OWN monitor's
    %% message; the node's original connection_ref monitor fires
    %% independently and its 'DOWN' queues in our mailbox). Once this
    %% swap installs the new connection/channel, that stale 'DOWN' no
    %% longer matches the specific connection clause and falls through
    %% to the catch-all `{'DOWN',...} -> State#{heartbeat => false}`.
    %% Because publish/2's first clause is
    %%   publish(_Data, #{heartbeat := false}) -> {0, 0}
    %% the node then SILENTLY STOPS PUBLISHING while still reporting
    %% phase `connected` and staying in nodes(): inbound deliveries keep
    %% arriving, every outbound dist frame is dropped on the floor, and
    %% the peer just times out. Demonitoring with [flush] here removes
    %% both the monitor and any already-queued 'DOWN' for the old
    %% resources, so only the LIVE channel/connection can ever trigger
    %% the loss paths.
    _ = demonitor_old(OldState, channel_ref),
    _ = demonitor_old(OldState, connection_ref),
    %% `exchange` is part of the node's identity, not of the rebuilt
    %% resource set: c4_reopen_retry/5 seeds only what start_amqp/1
    %% needs, so without carrying it over the recovered state loses the
    %% key that publish/2's routing clause matches on
    %%   publish(Data, #{channel := _, queue := _, exchange := X,
    %%                   remote_queue := _})
    %% and every post-rebuild send dies with function_clause (regression
    %% caught by t9_recovery once the heartbeat gate above stopped
    %% masking it by silently dropping the publish).
    KeepKeys = [caller, controller, controller_ref, receiver, receiver_ref,
                data, exchange],
    NewState1 = maps:merge(NewState, maps:with(KeepKeys, OldState)),
    %% The recovered resource set is always connected-capable; force the
    %% phase so the deliver clauses route to Receiver again. NewState
    %% came from start_amqp with phase => connected already; keep it.
    %%
    %% `heartbeat` is reset for the same reason as the demonitors above:
    %% a loss path may have latched it false, and publish/2 treats
    %% heartbeat=false as "drop every outbound frame silently". The
    %% rebuilt resource set can publish, so the flag must say so.
    NewState1#{phase => connected, heartbeat => true}.

%% C4: drop a monitor carried in the OLD state (if any), flushing any
%% 'DOWN' it already delivered into our mailbox. See c4_swap/2.
demonitor_old(OldState, Key) ->
    case maps:get(Key, OldState, undefined) of
        Ref when is_reference(Ref) -> erlang:demonitor(Ref, [flush]);
        _ -> ok
    end.

declare_queue(State = #{channel := Channel}) ->
    #'queue.declare_ok'{queue = Q} = amqp_channel:call(Channel, queue_declare_cmd(State)),
    State#{queue => Q}.

%% m3 (PLAN.md): the per-node consumer uses MANUAL ack (no_ack=false,
%% delivery guarantees). A delivery is acknowledged only AFTER it has
%% been durably placed by the deliver handler (enqueued for the
%% handshake, handed to the receiver for the data plane -- see the
%% ack/2 calls in the basic.deliver clauses). The narrow window between
%% broker delivery and placement is the only silent-loss window left in
%% the data path; a crash inside it re-queues the frame (on this
%% carrier's exclusive queue that survives as long as the owning
%% connection lives -- which is exactly the C4-rebuild window a manual
%% ack protects). The acceptor's discovery consumer stays no_ack
%% (idempotent heartbeats; PLAN Phase 11).

%% m3: bound in-flight unacked deliveries for the manual-ack consumer.
%% amqp_client never sends basic.qos and the broker default is UNLIMITED
%% (default_consumer_prefetch {false, 0}); with no_ack=false an
%% unbounded backlog of unacked deliveries could accumulate in the
%% node's mailbox if the broker outpaces the dist data plane. basic.qos
%% is synchronous; prefetch_count = ?M3_PREFETCH keeps the ack window
%% tiny.
set_prefetch(State = #{channel := Channel}) ->
    #'basic.qos_ok'{} =
        amqp_channel:call(Channel, #'basic.qos'{prefetch_size = 0
                                               ,prefetch_count = ?M3_PREFETCH
                                               ,global = false
                                               }),
    State.

consume_queue(State = #{channel := Channel, queue := Q}) ->
    #'basic.consume_ok'{consumer_tag = ConsumerTag} =
        amqp_channel:call(Channel, #'basic.consume'{queue = Q, no_ack = false, no_local = true}),
    State#{consumer_tag => ConsumerTag}.

return_handler(#{channel := Channel}) when is_pid(Channel) ->
    amqp_channel:register_return_handler(Channel, self());
return_handler(State) ->
    State.

stop_node(#{channel := Channel, consumer_tag := ConsumerTag})
  when is_pid(Channel) ->
    #'basic.cancel_ok'{consumer_tag = ConsumerTag} =
        amqp_channel:call(Channel, #'basic.cancel'{consumer_tag = ConsumerTag}),
    amqp_channel:unregister_return_handler(Channel),
    catch(amqp_channel:close(Channel));
stop_node(#{consumer_tag := ConsumerTag}) ->
    catch(amqp_channel:unregister_return_handler(ConsumerTag)),
    ok;
stop_node(_) ->
    ok.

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
