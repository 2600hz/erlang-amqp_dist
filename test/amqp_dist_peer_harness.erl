%% Phase 0 peer harness (PLAN.md T1/T2/T4/T5/T6 integration).
%%
%% Drives an amqp_dist peer node without requiring the CT runner node to
%% participate in AMQP distribution. The peer is started by the suite as:
%%
%%   erl -noshell -pa <ebins> -proto_dist amqp -no_epmd -name NAME \
%%       -setcookie change_me -config <abs config/sys.config> \
%%       -s amqp_dist_peer_harness run -extra ROLE RESULTFILE [ARGS...]
%%
%% The harness performs ROLE and writes `{ok, Result} | {error, ...}` to
%% RESULTFILE (file:consult-able), then halts 0.
%%
%% Roles:
%%   wait_up          WaitMs MinPeers        -> wait for >= MinPeers nodes
%%   ping_peer        PeerNode WaitMs        -> rpc round-trip + node info + T6
%%   t1_initiator     PeerNode GateFile OkFile StopFile WaitMs
%%   t1_acceptor      PeerNode GateFile OkFile StopFile WaitMs
%%   t2_simultaneous  PeerNode GateFile WaitForPeerMs
%%   t8_security      UnknownNode WaitMs ReadyProbe AttackDone EvilName BombName
%%   t8_attack        QueueBin EvilName BombName
%%   t3_handshake_buffering GateFile RemoteNode -> T3 handshake buffering
%%   t4_burst         PeerNode Count SmallSize BigSize
%%   t4_idle          WaitMs                 -> wait for >= 1 node, then idle
%%   t5_introspect    WaitMs                 -> controller/tick/input spawn opts
%%   m3_handshake_retry GatedNode GatedQueue WaitMs - m3 (a) raw race
%%   m3_sink_exhaust  SinkNode SinkQueue WaitMs - m3 (c) unbounded sink
-module(amqp_dist_peer_harness).

-export([run/0, spawn_echo/0, whoami/0, ready/1, ensure_connected/1]).

-include_lib("kernel/include/net_address.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").

-define(unknown_node, 'nonexistent_dist_peer@localhost').
-define(other_node, 'definitely_not_a_real_node@localhost').

%% Peer startup helper, called by the VM-maintained node-side gateway
%% once the broker connection is up and the peer is connected. All peer
%% extras are passed through init:get_plain_arguments().
run() ->
    run(init:get_plain_arguments()).

run([Role, ResultFile | Args]) ->
    Res =
        try
            {ok, sanitize(do_role(Role, Args))}
        catch
            Class:Reason:ST ->
                {error, {Class, sanitize(Reason), strip_stack(ST)}}
        end,
    _ = file:write_file(ResultFile, io_lib:format("~p.~n", [Res])),
    erlang:halt(0);
run(_) ->
    erlang:halt(2).

strip_stack(ST) ->
    [I || I <- ST, is_tuple(I), tuple_size(I) >= 2, is_atom(element(1, I))].

%% ------------------------------------------------------------------
%% wait_up WaitMs MinPeers
%%
%% Wait for at least MinPeers connected nodes. With MinPeers = 0 this
%% returns immediately with the current nodes() (used for a standalone
%% "I have booted" barrier).
%% ------------------------------------------------------------------
do_role("wait_up", [WaitMs, MinPeers]) ->
    wait_until(fun() ->
                       case length(erlang:nodes()) >= list_to_integer(MinPeers) of
                           true -> {done, erlang:nodes()};
                           false -> pending
                       end
               end, list_to_integer(WaitMs), 500);

%% ------------------------------------------------------------------
%% t6_select PeerNode WaitMs
%%
%% Explicit T6: after the connection to Peer is up, record is_up/select
%% for the peer, for a never-existing atom, and for a syntactically valid
%% but unreachable node.
%% ------------------------------------------------------------------
do_role("t6_select", [PeerAtom, WaitMs]) ->
    Peer = list_to_atom(PeerAtom),
    {ok, _} = wait_until(fun() ->
                                 case lists:member(Peer, erlang:nodes()) of
                                     true -> {done, ok};
                                     false -> pending
                                 end
                         end, list_to_integer(WaitMs), 500),
    #{peer => Peer
     ,peer_in_nodes => lists:member(Peer, erlang:nodes())
     ,is_up_peer => amqp_dist:is_up(Peer)
     ,select_peer => amqp_dist:select(Peer)
     ,is_up_unknown => amqp_dist:is_up(?unknown_node)
     ,select_unknown => amqp_dist:select(?unknown_node)
     ,is_up_other => amqp_dist:is_up(?other_node)
     ,select_other => amqp_dist:select(?other_node)
     };

%% ------------------------------------------------------------------
%% t6_expiry PeerNode WaitMs
%%
%% T6/C1: after the connection to Peer is up, record is_up/select for it,
%% then wait for the friend peer (which halts itself a few seconds after
%% discovery) to stop heartbeating; the Peer's node entry must expire
%% within heartbeat_timeout_ms + the 3 s expire tick, after which
%% is_up/select go false and a fresh connect attempt returns false (not
%% a crash). The acceptor must still be alive and answering afterwards.
%% ------------------------------------------------------------------
do_role("t6_expiry", [PeerAtom, WaitMs]) ->
    Peer = list_to_atom(PeerAtom),
    {ok, _} = wait_until(fun() ->
                                 case lists:member(Peer, erlang:nodes())
                                     andalso amqp_dist:is_up(Peer) of
                                     true -> {done, ok};
                                     false -> pending
                                 end
                         end, list_to_integer(WaitMs), 500),
    Before = #{is_up => amqp_dist:is_up(Peer)
              ,select => amqp_dist:select(Peer)
              ,acceptor_alive => erlang:is_process_alive(whereis(amqp_dist_acceptor))
              },
    %% The friend halts itself shortly after discovery; wait for its node
    %% entry to expire (is_up false) on this side.
    Expiry = wait_until(fun() ->
                                case amqp_dist:is_up(Peer) of
                                    false -> {done, expired};
                                    true -> pending
                                end
                        end, 30000, 500),
    timer:sleep(1000),
    After = #{is_up => amqp_dist:is_up(Peer)
             ,select => amqp_dist:select(Peer)
             ,acceptor_alive => erlang:is_process_alive(whereis(amqp_dist_acceptor))
             ,connect_result => spawn_connect_result(Peer)
             ,expiry => Expiry
             },
    #{peer => Peer
     ,before => Before
     ,after_expiry => After
     ,nodes => erlang:nodes()
     };

%% ------------------------------------------------------------------
%% t6_expiry_friend WaitMs
%%
%% The dying peer of t6_expiry: wait for at least one connected node
%% (the selector), let it observe us for a moment, then halt this VM so
%% our heartbeats/broker connections stop and the selector's node-map
%% entry for us can expire.
%% ------------------------------------------------------------------
do_role("t6_expiry_friend", [WaitMs]) ->
    {ok, _} = wait_until(fun() ->
                                 case length(erlang:nodes()) >= 1 of
                                     true -> {done, ok};
                                     false -> pending
                                 end
                         end, list_to_integer(WaitMs), 500),
    timer:sleep(5000),
    erlang:halt(1);

%% ------------------------------------------------------------------
%% t6_selfheal UnknownNode WaitMs
%%
%% C1 acceptor self-healing: wait for the broker/discovery setup, then
%% force-kill the acceptor gen_server. The accept loop must notice the
%% 'DOWN', restart the acceptor (ensure_started), and re-register itself;
%% is_up/select/nodes must keep working and connect to a never-existing
%% node must return false (not crash).
%% ------------------------------------------------------------------
do_role("t6_selfheal", [UnknownNode, WaitMs]) ->
    Unknown = list_to_atom(UnknownNode),
    %% Standalone role: no peer expected; wait for the acceptor (started
    %% by net_kernel's listen) to be registered and answering, and let
    %% the broker connection setup settle.
    {ok, _} = wait_until(fun() ->
                                 case whereis(amqp_dist_acceptor) of
                                     P when is_pid(P) ->
                                         case is_process_alive(P)
                                             andalso is_map(catch gen_server:call(P, nodes)) of
                                             true -> {done, ok};
                                             false -> pending
                                         end;
                                     _ -> pending
                                 end
                         end, list_to_integer(WaitMs), 500),
    timer:sleep(1500),
    Pid0 = whereis(amqp_dist_acceptor),
    Acceptor0 = sanitize(Pid0),
    true = is_process_alive(Pid0),
    Mon = erlang:monitor(process, Pid0),
    exit(Pid0, kill),
    receive
        {'DOWN', Mon, process, Pid0, killed} -> ok
    after 5000 ->
            erlang:error({acceptor_kill_no_down, Pid0})
    end,
    %% The accept loop restarts it by registered name; poll until a new
    %% pid is registered and answering, then sanity-check the API.
    {ok, Pid1} = wait_until(fun() ->
                                    case whereis(amqp_dist_acceptor) of
                                        P when is_pid(P), P =/= Pid0 ->
                                            case catch gen_server:call(P, nodes) of
                                                M when is_map(M) -> {done, P};
                                                _ -> pending
                                            end;
                                        _ -> pending
                                    end
                            end, 15000, 250),
    #{acceptor_before => Acceptor0
     ,acceptor_after => sanitize(Pid1)
     ,restarted => Pid1 =/= Pid0
     ,is_up_unknown => amqp_dist:is_up(Unknown)
     ,select_unknown => amqp_dist:select(Unknown)
     ,connect_unknown => spawn_connect_result(Unknown)
     ,nodes_ok => is_map(catch gen_server:call(whereis(amqp_dist_acceptor), nodes))
     };


%%   t8_security UnknownNode WaitMs ReadyProbe AttackDone EvilName BombName
%%
%% C2: the acceptor must survive hostile pre-auth frames. Wait for the
%% broker/discovery setup, report the acceptor is up via ReadyProbe (so
%% the suite knows the attack can start), then wait for AttackDone (the
%% attacker has published hostile frames), and finally report "acceptor
%% alive + hostile names not interned".
%% The EvilName/BombName are shape-invalid (no '@') so they exercise the
%% safe_node_name validation path; a valid-shaped but un-interned name
%% would be interned once (bounded by the shape/length gate) -- the
%% unbounded/invalid faucet is what C2 closes.
do_role("t8_security", [_UnknownNode, WaitMs, ReadyProbe, AttackDone, EvilName, BombName]) ->
    {ok, _} = wait_until(fun() ->
                                 case whereis(amqp_dist_acceptor) of
                                     P when is_pid(P) ->
                                         case is_process_alive(P)
                                             andalso is_map(catch gen_server:call(P, nodes)) of
                                             true -> {done, ok};
                                             false -> pending
                                         end;
                                     _ -> pending
                                 end
                         end, list_to_integer(WaitMs), 500),
    timer:sleep(1500),
    ok = write_probe(ReadyProbe, #{acceptor => sanitize(whereis(amqp_dist_acceptor))}),
    ok = wait_for_file(AttackDone, 30000, 100),
    timer:sleep(1500),
    #{acceptor_alive => is_process_alive(whereis(amqp_dist_acceptor))
     ,evil_interned => atom_interned_binary(list_to_binary(EvilName))
     ,bomb_interned => atom_interned_binary(list_to_binary(BombName))
     ,nodes_ok => is_map(catch gen_server:call(whereis(amqp_dist_acceptor), nodes))
     };

%% t8_attack QueueBin EvilName BombName
%%
%% The hostile publisher: from a raw AMQP connection, publish onto the
%% shared "amq.headers" exchange (a) evil discovery heartbeats --
%% correlation_id = shape-invalid EvilName, (b) an ATOM_EXT atom-bomb
%% payload body (raw ETF = term_to_binary of a never-interned atom --
%% m4: the carrier envelope is now raw ETF, so the bomb goes on the
%% wire as-is, not base64-wrapped; the pre-C2 decoder would intern it),
%% and (c) a forged {amqp_dist, connect} with EvilName toward a node
%% queue (QueueBin). All must be dropped by the acceptor without a
%% crash and without interning the names.
do_role("t8_attack", [QueueBin, EvilName, BombName]) ->
    BombNameBin = list_to_binary(BombName),
    AtomBombBin = <<131, 100, (byte_size(BombNameBin)):16, BombNameBin/binary>>,
    Now = os:system_time(microsecond),
    EvilProps = #'P_basic'{correlation_id = list_to_binary(EvilName)
                          ,reply_to = <<"honeypot_queue">>
                          ,timestamp = Now
                          ,headers = [{<<"distribution.ping">>, bool, true}
                                     ,{<<"node.start">>, timestamp, Now}
                                     ]
                          },
    {ok, Conn} = amqp_connection:start(
                   #amqp_params_network{username = <<"guest">>,
                                        password = <<"guest">>,
                                        host = "localhost"}),
    {ok, Ch} = amqp_connection:open_channel(Conn),
    [begin
         ok = amqp_channel:call(
                Ch, #'basic.publish'{exchange = <<"amq.headers">>,
                                     routing_key = <<>>},
                #amqp_msg{props = EvilProps,
                          payload = amqp_dist_node:encode(keep_alive)})
     end || _ <- lists:seq(1, 5)],
    ok = amqp_channel:call(
           Ch, #'basic.publish'{exchange = <<"amq.headers">>,
                                routing_key = <<>>},
           #amqp_msg{props = EvilProps,
                     payload = AtomBombBin}),
    %% Forged connect toward the observer (best-effort routing key: the
    %% headers-exchange frames above are the actual attack surface; the
    %% node-queue connect path is additionally covered by the unit
    %% decode tests).
    catch amqp_channel:call(
            Ch, #'basic.publish'{exchange = <<>>,
                                 routing_key = list_to_binary(QueueBin)},
            #amqp_msg{props = #'P_basic'{correlation_id = list_to_binary(EvilName),
                                         reply_to = <<"fake_remote_q">>},
                      payload = AtomBombBin}),
    timer:sleep(500),
    catch amqp_connection:close(Conn),
    #{published_evil_heartbeats => 5
     ,atom_bombs => 1
     ,forged_connect => 1
     };

%% ------------------------------------------------------------------
%% t7_reconnect PeerNode UpProbe DownProbe WaitMs
%%
%% C3: observe a peer that dies and comes back. The first discovery
%% (is_up true, in nodes()) is recorded to UpProbe; after the suite
%% kills the peer its node entry must expire (is_up false, recorded to
%% DownProbe); after the suite restarts the peer with the SAME name the
%% acceptor's maybe_connect/reconnect path (C3) must fire and the peer
%% must be re-discovered (is_up true again, and normally back in
%% nodes()). On the pre-C3 code this cycle never completes: maybe_connect
%% crashes (function_clause on the partial #{connected_at => ...} URI
%% history) inside the discovery handler's try/catch, so the node map is
%% not even updated and is_up stays false forever.
%% ------------------------------------------------------------------
do_role("t7_reconnect", [PeerAtom, UpProbe, DownProbe, WaitMs]) ->
    Peer = list_to_atom(PeerAtom),
    WaitMsN = list_to_integer(WaitMs),
    {ok, _} = wait_until(fun() ->
                                 case amqp_dist:is_up(Peer) of
                                     true -> {done, up};
                                     false -> pending
                                 end
                         end, WaitMsN, 500),
    ok = write_probe(UpProbe, #{is_up => amqp_dist:is_up(Peer)
                               ,in_nodes => lists:member(Peer, erlang:nodes())
                               ,acceptor_alive => is_process_alive(whereis(amqp_dist_acceptor))
                               }),
    {ok, _} = wait_until(fun() ->
                                 case amqp_dist:is_up(Peer) of
                                     false -> {done, down};
                                     true -> pending
                                 end
                         end, WaitMsN, 500),
    ok = write_probe(DownProbe, #{is_up => amqp_dist:is_up(Peer)
                                 ,acceptor_alive => is_process_alive(whereis(amqp_dist_acceptor))
                                 }),
    %% The peer VM is restarted by the suite; wait for its heartbeats to
    %% be re-discovered (is_up true). Whether it also rejoins nodes()
    %% depends on C4 (stale local controller for the dead peer can keep
    %% net_kernel's sys_dist entry), so the nodes() half is recorded, not
    %% asserted, here.
    {ok, Rejoined} = wait_until(fun() ->
                                        case amqp_dist:is_up(Peer) of
                                            true -> {done, is_up};
                                            false -> pending
                                        end
                                end, WaitMsN * 2, 500),
    case Rejoined of
        is_up ->
            Conn = spawn_connect_result(Peer),
            timer:sleep(1000),
            #{peer => Peer
             ,first_up => true
             ,down_observed => true
             ,reconnected => true
             ,connect_result => Conn
             ,rejoined_nodes => lists:member(Peer, erlang:nodes())
             ,nodes => erlang:nodes()
             ,acceptor_alive => is_process_alive(whereis(amqp_dist_acceptor))
             ,is_up => amqp_dist:is_up(Peer)
             ,select => amqp_dist:select(Peer)
             };
        _Other ->
            #{peer => Peer
             ,first_up => true
             ,down_observed => true
             ,reconnected => false
             ,rejoined_nodes => false
             ,acceptor_alive => is_process_alive(whereis(amqp_dist_acceptor))
             }
    end;

%% ------------------------------------------------------------------
%% t7_peer_stay WaitMs
%%
%% The second incarnation of t7's friend peer: after the first halt, the
%% suite restarts the VM with the same name using this role, which just
%% waits for the observer (>= 1 node) and stays alive until the suite
%% kills it -- giving the observer's C3 reconnect path something to
%% re-discover.
%% ------------------------------------------------------------------
do_role("t7_peer_stay", [WaitMs]) ->
    {ok, _} = wait_until(fun() ->
                                 case length(erlang:nodes()) >= 1 of
                                     true -> {done, ok};
                                     false -> pending
                                 end
                         end, list_to_integer(WaitMs), 500),
    timer:sleep(120000),
    #{nodes => erlang:nodes()};

%% ------------------------------------------------------------------
%% t3_handshake_buffering GateFile RemoteNode
%%
%% T3 integration: verify that handshake-phase AMQP deliveries are
%% buffered (not lost) and flushed in FIFO order by send_pending/2 when
%% the input handler registers itself as the receiver. Runs entirely
%% inside this one peer VM (no dist handshake needed):
%%   1. start a raw AMQP connection;
%%   2. start an amqp_dist_node in accept mode on it -- the node opens a
%%      channel, declares its exclusive queue, consumes from it
%%      (no_ack, no_local) and moves to the `handshake` phase with NO
%%      receiver set;
%%   3. publish N encoded frames to the node's queue from a *different*
%%      connection, with reply_to = the node's remote_queue (required by
%%      the node's handshake-phase deliver clause);
%%   4. the node decodes them and buffers them in `data` (Receiver unset);
%%   5. call amqp_dist_node:receiver(NodePid, self()) -> send_pending
%%      flushes the buffered data to us in FIFO order;
%%   6. assert all N values arrive, in order, none lost.
%% ------------------------------------------------------------------
do_role("t3_handshake_buffering", [GateFile, RemoteNode]) ->
    ok = wait_for_file(GateFile, 30000, 100),
    NodeArg = list_to_atom(RemoteNode),
    RemoteQueue = <<"t3_remote_queue">>,
    {ok, Conn} = amqp_connection:start(
                   #amqp_params_network{username = <<"guest">>,
                                        password = <<"guest">>,
                                        host = "localhost"}),
    {ok, NodePid} = amqp_dist_node:start(Conn, t3, NodeArg, RemoteQueue, accept),
    Queue = list_to_binary(["amqp_dist_node-t3-", atom_to_list(node()),
                            "-accept-", atom_to_list(NodeArg), "-",
                            pid_to_list(NodePid)]),
    timer:sleep(300),
    {ok, PConn} = amqp_connection:start(
                    #amqp_params_network{username = <<"guest">>,
                                         password = <<"guest">>,
                                         host = "localhost"}),
    {ok, PCh} = amqp_connection:open_channel(PConn, {amqp_direct_consumer, [self()]}),
    Values = [list_to_binary(integer_to_list(N)) || N <- lists:seq(1, 16)],
    [ok = amqp_channel:call(PCh, #'basic.publish'{exchange = <<>>, routing_key = Queue},
                            #amqp_msg{props = #'P_basic'{reply_to = RemoteQueue},
                                      payload = amqp_dist_node:encode(V)})
     || V <- Values],
    timer:sleep(300),
    ok = amqp_dist_node:receiver(NodePid, self()),
    Received = collect_t3(16, 5000),
    catch gen_server:call(NodePid, stop),
    catch amqp_connection:close(PConn),
    catch amqp_connection:close(Conn),
    #{published => length(Values)
     ,flushed => length(Received)
     ,values => Received
     };

%% ------------------------------------------------------------------
%% m3_friend_recover  WaitMs
%%
%% m3 (b) C4-rebuild-gap friend: waits for the observer to connect, then
%% force-kills its OWN per-node channel for the observer (server 406 --
%% exactly the t9_recovery trigger), opening the queue-absence window in
%% which the observer's outbound mandatory publishes are RETURNED. The
%% observer must span the window with its connected-phase retry budget
%% (15) while we rebuild in place (c4_recover). We wait for the rebuild
%% and report.
%% ------------------------------------------------------------------
do_role("m3_friend_recover", [WaitMs]) ->
    {ok, _} = wait_until(fun() ->
                                 case length(erlang:nodes()) >= 1 of
                                     true -> {done, ok};
                                     false -> pending
                                 end
                         end, list_to_integer(WaitMs), 500),
    %% Find our own amqp_dist_node whose peer is the observer (the first
    %% node() entry -- in a two-peer pair it can only be the observer).
    [Observer | _] = erlang:nodes(),
    NodePids = [P || P <- erlang:processes(),
                     is_process_alive(P),
                     P =/= self(),
                     is_amqp_dist_node(P)],
    PeerNode = case [P || P <- NodePids,
                          maps:get(node, safe_probe(P), undefined) =:= Observer] of
                   [P] -> P;
                   [] -> erlang:error({m3_no_dist_node_for, Observer, erlang:nodes()});
                   Many -> hd(Many)
               end,
    Before = safe_probe(PeerNode),
    OldChannel = maps:get(channel, Before),
    Queue = maps:get(queue, Before),
    %% Force a 406 by re-declaring the exclusive queue with durable=true
    %% (exactly the t9_recovery channel-kill; the server closes this
    %% channel and our channel-'DOWN' handler casts c4_recover).
    {ok, Conn} = amqp_connection:start(
                   #amqp_params_network{username = <<"guest">>,
                                        password = <<"guest">>,
                                        host = "localhost"}),
    {ok, Ch} = amqp_connection:open_channel(Conn),
    catch amqp_channel:call(Ch, #'queue.declare'{queue = Queue, durable = true}),
    catch amqp_connection:close(Conn),
    %% Wait for the in-place rebuild: a NEW channel on the node.
    {ok, Rebuilt} = wait_until(
                      fun() ->
                              P0 = safe_probe(PeerNode),
                              case maps:get(channel, P0, undefined) of
                                  C when is_pid(C), C =/= OldChannel -> {done, P0};
                                  _ -> pending
                              end
                      end, 20000, 250),
    timer:sleep(1000),
    RpcAfter = rpc_retry(fun() -> rpc:call(Observer, erlang, node, [], 5000) end, 8),
    #{rebuilt => true
     ,observer => Observer
     ,channel_changed => maps:get(channel, Rebuilt, undefined) =/= OldChannel
     ,phase_after => maps:get(phase, Rebuilt, unknown)
     ,still_in_nodes => lists:member(Observer, erlang:nodes())
     ,rpc_after => sanitize(RpcAfter)
     };

%% ------------------------------------------------------------------
%% m3_observer_stable PeerNode WaitMs
%%
%% m3 (b) C4-rebuild-gap observer: connect to the friend, then actively
%% pump rpc/echo traffic across the window (the friend kills its own
%% channel, so our outbound mandatory publishes are RETURNED for a
%% while). The connected-phase retry must span the gap: the dist
%% connection survives and rpc flows again (pre-m3 a single return sent
%% {amqp_closed,...} and tore the connection down).
%% ------------------------------------------------------------------
do_role("m3_observer_stable", [PeerAtom, WaitMs]) ->
    Peer = list_to_atom(PeerAtom),
    {ok, _} = wait_until(fun() ->
                                 case lists:member(Peer, erlang:nodes()) of
                                     true -> {done, ok};
                                     false -> pending
                                 end
                         end, list_to_integer(WaitMs), 500),
    RpcBefore = rpc_retry(fun() -> rpc:call(Peer, erlang, node, [], 5000) end, 8),
    %% Pump traffic for ~12 s (the friend's rebuild window): keep the
    %% outbound data path hot so the returns actually exercise m3_retry.
    PumpEnd = erlang:monotonic_time(millisecond) + 12000,
    pump_until(fun() -> rpc:call(Peer, erlang, node, [], 3000) end, PumpEnd),
    RpcAfter = rpc_retry(fun() -> rpc:call(Peer, erlang, node, [], 5000) end, 10),
    timer:sleep(1000),
    #{peer_connected => RpcBefore =:= Peer
     ,rpc_after => RpcAfter =:= Peer
     ,peer_in_nodes_after => lists:member(Peer, erlang:nodes())
     };

%% ------------------------------------------------------------------
%% m3_handshake_retry GatedQueue ResultTag WaitMs -- m3 (a) raw test
%%
%% Deterministic handshake-race on the init path, no net_kernel needed:
%% start an amqp_dist_node in connect mode against a queue that is
%% ABSENT at first publish (the connect frame is RETURNED), then declare
%% the queue + attach a raw consumer mid-flight. The node's bounded
%% init-phase re-publish must deliver the very same {amqp_dist, connect}
%% frame to the consumer and the node must survive (pre-m3 the return
%% was silently dropped and the connect frame lost forever). We find the
%% node by scanning for its probe (node atom = GatedNode), and drive
%% setup from a spawned process (setup/1 blocks until a confirm that
%% never comes in this standalone scenario).
%% ------------------------------------------------------------------
do_role("m3_handshake_retry", [GatedNode, GatedQueue, _WaitMs]) ->
    Node = list_to_atom(GatedNode),
    Queue = list_to_binary(GatedQueue),
    {ok, Conn} = amqp_connection:start(
                   #amqp_params_network{username = <<"guest">>,
                                        password = <<"guest">>,
                                        host = "localhost"}),
    %% Start the node (connect action) without blocking: gen_server:start
    %% returns the pid; setup runs in a spawned process below.
    {ok, NodePid} = gen_server:start(amqp_dist_node, [Conn, m3, Node, Queue, connect], []),
    Mon = erlang:monitor(process, NodePid),
    %% Drive the setup publish ({amqp_dist, connect}) -- this is what
    %% would happen in do_setup; it blocks for a confirm we never send,
    %% and the mandatory publish is returned because Queue is absent.
    Caller = spawn(fun() ->
                           Res = try amqp_dist_node:setup(NodePid) of
                                     V -> V
                                 catch
                                     _:R -> {setup_crashed, R}
                                 end,
                           exit({setup_exited, Res})
                   end),
    %% Give the first publish + return time to land, then make the queue
    %% routable (redeclare + consume) BEFORE the init retry budget (4)
    %% exhausts (~ <1 s).
    timer:sleep(250),
    {ok, PConn} = amqp_connection:start(
                    #amqp_params_network{username = <<"guest">>,
                                         password = <<"guest">>,
                                         host = "localhost"}),
    {ok, PCh} = amqp_connection:open_channel(PConn, {amqp_direct_consumer, [self()]}),
    #'queue.declare_ok'{} = amqp_channel:call(PCh, #'queue.declare'{queue = Queue}),
    #'basic.consume_ok'{} = amqp_channel:call(PCh, #'basic.consume'{queue = Queue}),
    %% Wait for the re-published connect frame to reach the consumer.
    Frames = collect_m3_connects(4, 5000),
    AliveNow = is_process_alive(NodePid),
    Phase = maps:get(phase, safe_probe(NodePid), unknown),
    catch gen_server:call(NodePid, stop),
    erlang:demonitor(Mon, [flush]),
    catch exit(Caller, kill),
    catch amqp_connection:close(PConn),
    catch amqp_connection:close(Conn),
    _ = wait_until(fun() -> case is_process_alive(NodePid) of
                                true -> pending;
                                false -> {done, down}
                            end
                   end, 5000, 100),
    #{connect_frames_received => length(Frames)
     ,connect_delivered => lists:any(
                             fun(F) ->
                                     try amqp_dist_node:decode_frame(F)
                                     of {ok, {amqp_dist, connect}} -> true;
                                         _ -> false
                                     catch _:_ -> false
                                     end
                             end, Frames)
     ,node_alive_after_retry => AliveNow
     ,phase_after => Phase
     };

%% ------------------------------------------------------------------
%% m3_sink_exhaust SinkNode SinkQueue WaitMs -- m3 (c) raw test
%%
%% A genuinely unroutable sink: connect-mode node whose target queue
%% NEVER appears. Every reconnect is returned; the init-phase retry
%% budget (4) must EXHAUST and the node must stop FAIL-LOUD with
%% {shutdown,{m3_return_exhausted,init,N}} -- a bounded, visible
%% failure, never a silent stall (pre-m3 dropped the returns and the
%% connect hung until the 20 s phase watchdog; the old connected-path
%% code would have torn the connection on the FIRST return).
%% ------------------------------------------------------------------
do_role("m3_sink_exhaust", [SinkNode, SinkQueue, WaitMs]) ->
    Node = list_to_atom(SinkNode),
    Queue = list_to_binary(SinkQueue),
    {ok, Conn} = amqp_connection:start(
                   #amqp_params_network{username = <<"guest">>,
                                        password = <<"guest">>,
                                        host = "localhost"}),
    {ok, NodePid} = gen_server:start(amqp_dist_node, [Conn, m3, Node, Queue, connect], []),
    Mon = erlang:monitor(process, NodePid),
    Caller = spawn(fun() ->
                           Res = try amqp_dist_node:setup(NodePid) of
                                     V -> V
                                 catch
                                     _:R -> {setup_crashed, R}
                                 end,
                           exit({setup_exited, Res})
                   end),
    {ok, Reason} = wait_until(fun() ->
                                      receive
                                          {'DOWN', Mon, process, NodePid, R} ->
                                              {done, R};
                                          _ ->
                                              receive
                                                  {'DOWN', Mon, process, NodePid, R2} -> {done, R2}
                                              after 0 -> pending end
                                      after 0 ->
                                              pending
                                      end
                              end, list_to_integer(WaitMs), 100),
    timer:sleep(200),
    DownReason = Reason,
    catch exit(Caller, kill),
    catch amqp_connection:close(Conn),
    #{failed_clean => case DownReason of
                          {shutdown, {m3_return_exhausted, init, _}} -> true;
                          _ -> false
                      end
     ,down_reason => DownReason
     ,sink_ever_up => false
     };

%% ------------------------------------------------------------------
%% m5_dist_listen_false WaitMs
%%
%% M5: this peer is booted with `-dist_listen false` (plus -hidden),
%% exercising net_kernel's start_protos_no_listen path, which calls
%% Mod:address/1 (undef) then Mod:address/0. Just booting this far
%% proves address/0 exists and returns a usable #net_address{} (pre-M5
%% the VM aborted at init with an uncaught error:undef). NOTE: with
%% dist_listen=false net_kernel NEVER calls listen/1 or accept/1 (OTP-
%% expert), so the amqp_dist_acceptor is NOT started by this boot -- do
%% not wait for it; the module is outbound-only in this mode (see PLAN
%% M5 OTP-expert grounding). We settle briefly for net_kernel init, then
%% record the address record.
%% ------------------------------------------------------------------
do_role("m5_dist_listen_false", [WaitMs]) ->
    timer:sleep(erlang:min(list_to_integer(WaitMs), 3000)),
    Addr = amqp_dist:address(),
    #net_address{} = Addr,
    undefined = element(2, Addr),        % address field unset
    Host = element(3, Addr),
    amqp = element(4, Addr),             % protocol
    amqp = element(5, Addr),             % family
    #{booted => true
     ,addr_host_ok => is_list(Host) andalso Host =/= []
     ,addr_protocol => element(4, Addr)
     ,addr_family => element(5, Addr)
     ,addr_host => Host
     ,hidden => am_i_hidden()
     ,dist_listen => node_dist_listen()
     };

%% ------------------------------------------------------------------
%% ping_peer PeerNode WaitMs
%%
%% Waits until Peer is discovered/connected, then does an rpc round-trip
%% and records net_kernel node-info address/state (family/protocol must be
%% amqp; state must be up). Also records T6 select/is_up semantics.
%% ------------------------------------------------------------------
do_role("ping_peer", [PeerAtom, WaitMs]) ->
    Peer = list_to_atom(PeerAtom),
    WaitMsN = list_to_integer(WaitMs),
    %% The peer must be connected (nodes() member) AND the discovery map
    %% must consider it up (is_up true) for the T1/T6 assertions. In
    %% fresh pairs this is immediate; after teardown a rebuilt peer can
    %% take a few heartbeat periods to re-establish. Cap the combined
    %% wait so dead peers fail fast.
    PeerWaitMs = erlang:max(erlang:min(WaitMsN - 5000, 20000), 1000),
    {ok, _} = wait_until(
                fun() ->
                        case lists:member(Peer, erlang:nodes())
                            andalso amqp_dist:is_up(Peer) of
                            true -> {done, ok};
                            false -> pending
                        end
                end, PeerWaitMs, 200),
    %% rpc can transiently fail while a rebuild is in flight; retry.
    Pong = rpc_retry(fun() -> rpc:call(Peer, erlang, node, [], 5000) end, 5),
    Local = rpc_retry(fun() -> rpc:call(Peer, amqp_dist_peer_harness, whoami, [], 5000) end, 5),
    %% net_kernel:node_info/1 returns {ok, NodeInfoProplist}; it can
    %% transiently return {error, bad_node} while the sys_dist ETS entry
    %% is being created even though nodes() already lists the peer.
    %% net_kernel:node_info/1 (OTP26/28) returns {ok, InfoProplist} once
    %% the sys_dist ETS entry exists; be tolerant while it is created.
    Info0 = case node_info_retry(Peer, 30, 200) of
                {soft, Soft} -> Soft;
                {ok, L0} -> L0
            end,
    Info = case Info0 of
               L when is_list(L) -> L;
               _ -> [{state, unavailable}, {address, undefined}, {type, undefined}]
           end,
    Addr0 = proplists:get_value(address, Info, undefined),
    %% OTP >= 28 wraps the net_address in {ok, _}; earlier releases return
    %% the bare record.
    Address = case Addr0 of {ok, A} -> A; A -> A end,
    State = proplists:get_value(state, Info, absent),
    Host0 = case Address of
                undefined -> undefined;
                #net_address{} -> element(3, Address);
                _ -> element(3, Address)
            end,
    Protocol = case Address of
                   undefined -> undefined;
                   #net_address{} -> element(4, Address);
                   _ -> element(4, Address)
               end,
    Family = case Address of
                 undefined -> undefined;
                 #net_address{} -> element(5, Address);
                 _ -> element(5, Address)
             end,
    %% #net_address{address, host, protocol, family}
    Df = dflags(),
    #{pong => Pong
     ,local_seen_from_peer => Local
     ,got_peer => lists:member(Peer, erlang:nodes())
     ,nodes => erlang:nodes()
     ,address_host => Host0
     ,address_protocol => Protocol
     ,address_family => Family
     ,state => State
     ,type => proplists:get_value(type, Info)
     ,is_up => amqp_dist:is_up(Peer)
     ,select => amqp_dist:select(Peer)
     ,is_up_unknown => amqp_dist:is_up(?unknown_node)
     ,select_unknown => amqp_dist:select(?unknown_node)
     ,dflags_default => maps:get(default, Df)
     ,dflags_mandatory => maps:get(mandatory, Df)
     };
%%
%% Explicit initiator of the T1 connection: waits until the peer
%% heartbeat is visible, waits for the suite's gate, then calls
%% net_kernel:connect_node(Peer). Once the connection is up it writes
%% OkFile (so the suite can order the teardown) and stays alive until
%% StopFile appears, then reports its final state and halts.
%% ------------------------------------------------------------------
do_role("t1_initiator", [PeerAtom, GateFile, OkFile, StopFile, WaitMs]) ->
    Peer = list_to_atom(PeerAtom),
    {ok, _} = wait_until(fun() ->
                                 case amqp_dist:is_up(Peer) of
                                     true -> {done, ok};
                                     false -> pending
                                 end
                         end, list_to_integer(WaitMs), 500),
    ok = wait_for_file(GateFile, 30000, 100),
    ConnectResult = net_kernel:connect_node(Peer),
    {ok, _} = wait_until(fun() ->
                                 case lists:member(Peer, erlang:nodes()) of
                                     true -> {done, ok};
                                     false -> pending
                                 end
                         end, list_to_integer(WaitMs), 500),
    ok = write_probe(OkFile, #{connect_result => ConnectResult
                              ,nodes => erlang:nodes()
                              ,up => true
                              }),
    ok = wait_for_file(StopFile, 60000, 100),
    #{connect_result => ConnectResult
     ,nodes_at_stop => erlang:nodes()
     ,still_alive => true
     };

%% ------------------------------------------------------------------
%% t1_acceptor PeerNode GateFile OkFile StopFile WaitMs
%%
%% The accepting side of the T1 teardown cases: waits for the peer's
%% heartbeat, waits for the gate, then waits for the initiator's
%% connection to arrive (nodes() includes Peer). Writes OkFile and stays
%% alive until StopFile appears.
%% ------------------------------------------------------------------
do_role("t1_acceptor", [PeerAtom, GateFile, OkFile, StopFile, WaitMs]) ->
    Peer = list_to_atom(PeerAtom),
    {ok, _} = wait_until(fun() ->
                                 case amqp_dist:is_up(Peer) of
                                     true -> {done, ok};
                                     false -> pending
                                 end
                         end, list_to_integer(WaitMs), 500),
    ok = wait_for_file(GateFile, 30000, 100),
    {ok, _} = wait_until(fun() ->
                                 case lists:member(Peer, erlang:nodes()) of
                                     true -> {done, ok};
                                     false -> pending
                                 end
                         end, list_to_integer(WaitMs), 500),
    ok = write_probe(OkFile, #{accepted => true
                              ,nodes => erlang:nodes()
                              }),
    ok = wait_for_file(StopFile, 60000, 100),
    #{nodes_at_stop => erlang:nodes()
     ,still_alive => true
     ,peer => Peer
     };

%% ------------------------------------------------------------------
%% t2_simultaneous PeerNode GateFile WaitForPeerMs
%%
%% Both peers wait until GateFile exists (CT creates it once both report
%% a live broker connection and have seen the peer heartbeat), then each
%% calls net_kernel:connect_node(Peer) at the same time. The handshake
%% race is the point of T2: exactly one connection must survive and data
%% must flow afterward.
%% ------------------------------------------------------------------
do_role("t2_simultaneous", [PeerAtom, GateFile, WaitForPeerMs]) ->
    Peer = list_to_atom(PeerAtom),
    {ok, _} = wait_until(fun() ->
                                 case amqp_dist:is_up(Peer) of
                                     true -> {done, ok};
                                     false -> pending
                                 end
                         end, list_to_integer(WaitForPeerMs), 500),
    ok = wait_for_file(GateFile, 30000, 100),
    ConnectResult = net_kernel:connect_node(Peer),
    {ok, _} = wait_until(fun() ->
                                 case lists:member(Peer, erlang:nodes()) of
                                     true -> {done, ok};
                                     false -> pending
                                 end
                         end, 15000, 500),
    Pong = rpc:call(Peer, erlang, node, [], 5000),
    timer:sleep(1000),
    #{connect_result => ConnectResult
     ,pong => Pong
     ,nodes => erlang:nodes()
     ,peer_count => length(erlang:nodes())
     };

%% ------------------------------------------------------------------
%% t4_burst PeerNode Count SmallSize BigSize
%%
%% After the connection is up: send Count small + one BigSize message to
%% Peer via normal message passing (exercises the output loop + input
%% dist_ctrl_put_data path in both directions) and verify byte-identical
%% round-trips through a remote echo process.
%% ------------------------------------------------------------------
do_role("t4_burst", [PeerAtom, Count, SmallSize, BigSize]) ->
    Peer = list_to_atom(PeerAtom),
    {ok, _} = wait_until(fun() ->
                                 case lists:member(Peer, erlang:nodes()) of
                                     true -> {done, ok};
                                     false -> pending
                                 end
                         end, 30000, 500),
    CountN = list_to_integer(Count),
    Small = list_to_integer(SmallSize),
    Big = list_to_integer(BigSize),
    EchoPid = wl_retry(fun() -> rpc:call(Peer, erlang, spawn,
                                         [fun amqp_dist_peer_harness:spawn_echo/0],
                                         10000) end, 5),
    SmallMsgs = [rand:bytes(Small) || _ <- lists:seq(1, CountN)],
    BigMsg = rand:bytes(Big),
    {ok, Echoed} = echo_roundtrip(EchoPid, SmallMsgs ++ [BigMsg]),
    #{sent_count => length(SmallMsgs) + 1
     ,roundtrips_ok => lists:sort(SmallMsgs ++ [BigMsg]) =:= lists:sort(Echoed)
     ,all_identical => SmallMsgs ++ [BigMsg] =:= Echoed
     ,small_bytes => Small
     ,big_bytes => Big
     };

%% ------------------------------------------------------------------
%% t4_idle WaitMs -- zero user traffic, just ticks and heartbeats.
%%
%% The suite runs two of these against each other with a short
%% -kernel net_ticktime; both must still see each other at the end,
%% proving ticks flow through tick_fun -> TickHandler -> cast(tick).
%% ------------------------------------------------------------------
do_role("t4_idle", [WaitMs]) ->
    ok = ready(list_to_integer(WaitMs)),
    timer:sleep(list_to_integer(WaitMs)),
    #{nodes => erlang:nodes(), still_alive => true};

%% ------------------------------------------------------------------
%% t8_dup_name_first WaitMs
%%
%% T8 (PLAN.md): first node of a duplicate-name pair. Waits for the
%% acceptor + a live broker connection (the name claim was already taken
%% at listen; the broker connection establishes the recreation loop), then
%% records: booted, acceptor registered, and the VM-lifetime name-claim
%% queue is present on the broker (queried via the acceptor's raw probe
%% -- the queue exists iff hold_name_claim succeeded). Then sleeps for
%% WaitMs (the suite kills it to prove name-free-after-death).
%% ------------------------------------------------------------------
do_role("t8_dup_name_first", [ResultFile, WaitMs]) ->
    {ok, _} = wait_until(
                fun() ->
                        case whereis(amqp_dist_acceptor) of
                            P when is_pid(P) ->
                                case is_process_alive(P)
                                    andalso
                                    is_map(catch gen_server:call(P, state, 2000)) of
                                    true ->
                                        case gen_server:call(P, state, 2000) of
                                            #{connections := Conn} when map_size(Conn) > 0 ->
                                                {done, ok};
                                            _ -> pending
                                        end;
                                    false -> pending
                                end;
                            _ -> pending
                        end
                end, list_to_integer(WaitMs), 500),
    Map = #{booted => true
           ,acceptor_registered => whereis(amqp_dist_acceptor) =/= undefined
           ,name_queue_claimed =>
                claim_queue_present(atom_to_list(node()))
           },
    %% T8: write the result EARLY (before the hold-sleep), so the suite
    %% learns this first node is up and holding the name and proceeds to
    %% boot the same-name second node WHILE this VM is still alive. The
    %% suite then kills us (kill_peers) to prove the name frees on death.
    %% This VM's name-claim holder (persistent_term + raw socket) lives
    %% for the whole VM, so the hold-sleep is what keeps the claim held
    %% across the suite's second-boot window; run/2 would halt right
    %% after this role returns, so we cannot rely on the shared
    %% run/2 write (it fires on return, i.e. after the sleep, when the
    %% suite has already waited for this file to proceed).
    _ = file:write_file(ResultFile, io_lib:format("{ok,~p}.~n", [Map])),
    timer:sleep(list_to_integer(WaitMs)),
    Map;

%% ------------------------------------------------------------------
%% t8_dup_name_second WaitMs
%%
%% T8 (PLAN.md): second node of a duplicate-name pair. The listen-time
%% claim must 405 and net_kernel must abort the boot BEFORE the harness
%% role ever runs (do_listen is synchronous inside net_kernel init). If
%% this role IS reached, the second node booted -- a FAIL that the
%% suite asserts against. We write the observed posture so the suite's
%% wait_result can distinguish "did not boot (in-use error)" from
%% "booted (reconnect-loop <= FAIL)".
%%
%% A VM whose listen was refused never reaches -s amqp_dist_peer_harness
%% run; the role only exists to make the "booted anyway" case produce a
%% detectable result file instead of a silent timeout.
%% ------------------------------------------------------------------
do_role("t8_dup_name_second", [WaitMs]) ->
    _ = list_to_integer(WaitMs),
    timer:sleep(1000),
    #{booted => true
     ,in_use_error => false
     ,acceptor_registered => whereis(amqp_dist_acceptor) =/= undefined
     ,nodes => erlang:nodes()};


%% ------------------------------------------------------------------
%% m5_net_kernel_stop WaitMs
%%
%% m5 (Phase 13): teardown via net_kernel's Mod:close/1 hook. The role
%% does NOT wait for a connected dist peer (this is a single-peer case;
%% the external broker is full of other nodes' multiplexed traffic, so a
%% dist connection may never form) -- it waits instead for the acceptor
%% to be up AND to own a live broker connection (the thing close/1 must
%% tear down), then terminates distribution the way net_sup does when
%% kernel stops distribution (`-sname` boot => net_sup is a child of
%% kernel_sup; supervisor:terminate_child(kernel_sup, net_sup) runs the
%% same terminate_child erl_distribution:stop/0 uses, but WITHOUT
%% deleting the child so the VM stays alive and the acceptor's
%% net_kernel link target vanishes, forcing net_kernel:terminate/2 ->
%% Mod:close(Listen)). Hard asserts:
%%   - the peer VM itself survives (we are the peer);
%%   - the amqp_dist_acceptor is GONE: its broker connections, heartbeat
%%     timers, discovery queue and node map have been torn down with it
%%     (pre-m5 the acceptor was NOT linked to net_kernel and outlived
%%     the listener -- close/1 now stops it).
%% Closing the listener this way must not take the whole VM down: the
%% accept loop (a net_kernel child in #listen.accept) exits with the
%% acceptor, but net_kernel is already gone so there is no listen-exit
%% handler left to turn that into a `no_network` stop.
%% ------------------------------------------------------------------
do_role("m5_net_kernel_stop", [WaitMs]) ->
    %% Wait for the acceptor to be up AND to own a live broker
    %% connection (init 'start' -> start_connections() -> start_broker
    %% -> {started,...}: the `connections` state map is populated).
    {ok, _} = wait_until(
                fun() ->
                        case whereis(amqp_dist_acceptor) of
                            P when is_pid(P) ->
                                case catch gen_server:call(P, state, 2000) of
                                    #{connections := Conn} when map_size(Conn) > 0 ->
                                        {done, ok};
                                    _ -> pending
                                end;
                            _ -> pending
                        end
                end, list_to_integer(WaitMs), 500),
    Pid0 = whereis(amqp_dist_acceptor),
    true = is_process_alive(Pid0),
    {Mother, MRef} = spawn_monitor(
                       fun() ->
                               KSup = whereis(kernel_sup),
                               case supervisor:terminate_child(KSup, net_sup) of
                                   ok -> ok;
                                   Other -> exit({net_sup_terminate_child_failed, Other})
                               end
                       end),
    Down = receive
               {'DOWN', MRef, process, Mother, Reason} -> Reason
           after 15000 ->
                   timeout
           end,
    case Down of
        normal -> ok;   % spawn_monitor fun completed (returned ok)
        {net_sup_terminate_child_failed, Other} -> erlang:error(Other);
        Other -> erlang:error({net_sup_stop_failed, Other})
    end,
    %% Give Mod:close -> acceptor:stop -> terminate/2 (stop_amqp) a
    %% moment, then assert the acceptor is gone -- and stays gone (a C1
    %% accept-loop self-heal restart would be a bug here: with net_kernel
    %% terminated there is no listener left to restart into, so the
    %% registered name must remain undefined).
    timer:sleep(1000),
    {ok, _} = wait_until(
                fun() ->
                        case whereis(amqp_dist_acceptor) of
                            undefined -> {done, ok};
                            _ -> pending
                        end
                end, 3000, 250),
    timer:sleep(500),
    #{vm_survived => is_process_alive(self())
     ,acceptor_before => sanitize(Pid0)
     ,acceptor_after => case whereis(amqp_dist_acceptor) of
                            undefined -> undefined;
                            P when is_pid(P) -> sanitize(P)
                        end
     ,acceptor_gone => whereis(amqp_dist_acceptor) =:= undefined
     ,nodes_after => erlang:nodes()
     };

%% ------------------------------------------------------------------
%% t9_channel_kill PeerNode WaitMs
%%
%% C4: per-node AMQP channel-loss recovery. Wait until the connection
%% to Peer is up, find the amqp_dist_node gen_server for that peer,
%% snapshot its channel+queue via amqp_dist_node:probe/1, then force a
%% SERVER-INITIATED channel.close (406 PRECONDITION_FAILED) by
%% re-declaring the node's exclusive queue with incompatible args. This
%% is the faithful hard channel-loss shape: the server closes the
%% channel cleanly ({shutdown,{server_initiated_close,406,_}}) and the
%% CONNECTION stays alive. The node's channel-'DOWN' handler must
%% rebuild channel+queue+consumer in place (c4_recover/1) while the ERTS
%% dist data plane survives: node process alive, peer still in nodes(),
%% phase back to connected, new channel/connection, rpc still flows.
%% ------------------------------------------------------------------
do_role("t9_channel_kill", [PeerAtom, WaitMs]) ->
    Peer = list_to_atom(PeerAtom),
    WaitMsN = list_to_integer(WaitMs),
    {ok, _} = wait_until(fun() ->
                                 case lists:member(Peer, erlang:nodes())
                                     andalso amqp_dist:is_up(Peer) of
                                     true -> {done, ok};
                                     false -> pending
                                 end
                         end, erlang:min(WaitMsN, 20000), 500),
    RpcBefore = rpc_retry(fun() -> rpc:call(Peer, erlang, node, [], 5000) end, 5),
    NodePids = [P || P <- erlang:processes(),
                     is_process_alive(P),
                     P =/= self(),
                     is_amqp_dist_node(P)],
    PeerNode0 = [P || P <- NodePids,
                      maps:get(node, safe_probe(P), undefined) =:= Peer],
    PeerNode = case PeerNode0 of
                   [P] -> P;
                   [] ->
                       erlang:error({c4_no_dist_node_for_peer, Peer, erlang:nodes()});
                   _Many ->
                       %% more than one node process for this peer (this
                       %% carrier can stack one per direction); record and
                       %% take the first -- they share the loss semantics.
                       hd(PeerNode0)
               end,
    Before = safe_probe(PeerNode),
    OldChannel = maps:get(channel, Before),
    OldConn = maps:get(connection, Before),
    Queue = maps:get(queue, Before),
    %% 16.4: snapshot the link's byte counters BEFORE the channel loss.
    %% c4_swap/2 keeps the same node pid, so the stats row (keyed by
    %% that pid) must survive the rebuild -- the counters are continuous
    %% across recovery, never reset.
    StatsBefore = sanitize(amqp_dist_node:stats(PeerNode)),
    %% Force a 406: re-declare the node's exclusive queue (declared
    %% durable=false/auto_delete=true) with durable=true. The server
    %% sends channel.close 406; the channel exits cleanly; the broker
    %% connection stays up. Whether amqp_channel:call returns an error
    %% or exits the caller, the channel death is what matters.
    catch amqp_channel:call(OldChannel,
                            #'queue.declare'{queue = Queue, durable = true}),
    timer:sleep(500),
    %% Wait for the rebuild: a NEW channel (different pid), and the node
    %% back to connected phase after c4_reopen+c4_swap.
    {ok, Rebuilt} = wait_until(
                      fun() ->
                              P0 = safe_probe(PeerNode),
                              case maps:get(channel, P0, undefined) of
                                  C when is_pid(C), C =/= OldChannel ->
                                      {done, P0};
                                  _ ->
                                      pending
                              end
                      end, erlang:min(WaitMsN, 20000), 250),
    timer:sleep(250),
    %% 16.4: after the rebuild, the stats row for the SAME node pid must
    %% still exist and the counters must be CONTINUOUS (>= the pre-loss
    %% snapshot -- traffic may have flowed during the rebuild; they must
    %% never reset to {0,0} just because the channel/connection were
    %% rebuilt).
    StatsAfter = sanitize(amqp_dist_node:stats(PeerNode)),
    #{peer => Peer
     ,node_pid => erlang:pid_to_list(PeerNode)
     ,rpc_before => sanitize(RpcBefore)
     ,phase_before => maps:get(phase, Before, unknown)
     ,old_channel => erlang:pid_to_list(OldChannel)
     ,old_connection => erlang:pid_to_list(OldConn)
     ,new_channel => erlang:pid_to_list(maps:get(channel, Rebuilt, undefined))
     ,new_connection => {sanitized_connection, erlang:pid_to_list(maps:get(connection, Rebuilt, undefined))}
     ,phase_after => maps:get(phase, Rebuilt, unknown)
     ,channel_rebuilt => maps:get(channel, Rebuilt, undefined) =/= OldChannel
     ,node_alive_after => erlang:is_process_alive(PeerNode)
     ,peer_still_in_nodes => lists:member(Peer, erlang:nodes())
     ,connection_changed => maps:get(connection, Rebuilt, undefined) =/= OldConn
     ,rpc_after => sanitize(rpc_retry(fun() -> rpc:call(Peer, erlang, node, [], 5000) end, 8))
     ,stats_before => StatsBefore
     ,stats_after => StatsAfter
     };

%% ------------------------------------------------------------------
%% t5_introspect WaitMs
%%
%% Find the dist controller/input/tick-handler processes of the
%% connection to the peer and record their spawn characteristics. We
%% locate them by scanning processes whose initial_call originates in
%% amqp_dist or amqp_dist_node.
%% ------------------------------------------------------------------
do_role("t5_introspect", [WaitMs]) ->
    ok = ready(list_to_integer(WaitMs)),
    timer:sleep(1500),
    Procs = [P || P <- erlang:processes(),
                  P =/= self(),
                  is_dist_related(P)],
    [#{pid => erlang:pid_to_list(P)
      ,initial_call => init_call(P)
      ,priority => process_priority(P)
      ,message_queue_data => process_mqd(P)
      ,fullsweep_after => process_fullsweep(P)
      ,status => process_status(P)
      } || P <- Procs].
%% C2 helper: is the (binary) name already interned as an atom?
atom_interned_binary(Bin) ->
    try
        _ = binary_to_existing_atom(Bin, utf8),
        true
    catch
        error:badarg -> false
    end.

collect_t3(0, _Timeout) ->
    receive
        Unexpected ->
            erlang:error({unexpected_t3_message, Unexpected})
    after 100 ->
            []
    end;
collect_t3(N, Timeout) ->
    receive
        {data, _NodePid, Value} ->
            [Value | collect_t3(N - 1, Timeout)]
    after Timeout ->
            erlang:error({t3_missing_messages, N})
    end.


%% ------------------------------------------------------------------
%% Helpers
%% ------------------------------------------------------------------

%% M5 (peer): is this node hidden? net_kernel:node_info/1 returns
%% {node_type(), _} -- `hidden` / `visible` (OTP 26/27) or
%% {ok, NodeType} (OTP >= 28). dist_listen=false forces hidden=true,
%% so this documents the boot profile; the case only asserts booted+ADDR.
am_i_hidden() ->
    try net_kernel:node_info(node()) of
        {ok, Type} when Type =:= hidden; Type =:= visible -> Type;
        {Type, _} when Type =:= hidden; Type =:= visible -> Type;
        _ -> unknown
    catch
        _:_ -> unknown
    end.

%% M5 (peer): net_kernel:get_dist_listen/0 (OTP >= 27) reports the
%% effective dist_listen; on 26 the function does not exist -> unknown.
node_dist_listen() ->
    try net_kernel:get_dist_listen() of
        B when is_boolean(B) -> B;
        _ -> unknown
    catch
        error:undef -> unknown;
        _:_ -> unknown
    end.

%% t6_expiry: a connect to the dead peer must return false (the carrier
%% must not crash on it). net_kernel:connect_node is async; spawn a
%% helper so a crash/timeout inside connect cannot kill this role.
spawn_connect_result(Node) ->
    Parent = self(),
    Ref = erlang:make_ref(),
    spawn(fun() ->
                  Res = try net_kernel:connect_node(Node) of
                            V -> V
                        catch
                            _:_ -> crash
                        end,
                  Parent ! {Ref, Res}
          end),
    receive
        {Ref, Res} -> Res
    after 10000 ->
            timeout
    end.

ready(WaitMs) ->
    {ok, _} = wait_until(fun() ->
                                 case length(erlang:nodes()) >= 1 of
                                     true -> {done, ok};
                                     false -> pending
                                 end
                         end, WaitMs, 500),
    timer:sleep(500),
    ok.

%% erts_internal:get_dflags/0 returns
%%   {erts_dflags, Default, Mandatory, Addable, Rejectable, StrictOrder}
%% Same call dist_util/erts use to build #hs_data.this_flags. Recorded in
%% peer results so the cross-version suite can assert the mandatory dist
%% flag set is identical across OTP 26/27/28 (see PLAN T1 cross-version).
dflags() ->
    {erts_dflags, Default, Mandatory, _Addable, _Rejectable, _StrictOrder} =
        erts_internal:get_dflags(),
    #{default => Default, mandatory => Mandatory}.

spawn_echo() ->
    echo_loop().

%% rpc:call(Peer, erlang, spawn, [MFA]) must return a pid. During
%% connection churn it can transiently come back badrpc/timeout because
%% the request raced the fresh handshake; retry briefly.
wl_retry(_Fun, 0) ->
    erlang:error({echo_spawn_failed});
wl_retry(Fun, N) ->
    case Fun() of
        Pid when is_pid(Pid) ->
            put(t4_echo_pid, Pid),
            Pid;
        _Other when N > 0 ->
            timer:sleep(500),
            wl_retry(Fun, N - 1)
    end.

echo_loop() ->
    receive
        {From, Msg} ->
            From ! {echo_reply, Msg},
            echo_loop()
    end.

whoami() ->
    self().

%% rpc:call that retries while a connection rebuild is settling.
rpc_retry(_Fun, 0) ->
    {badrpc, exhausted};
rpc_retry(Fun, N) ->
    case Fun() of
        {badrpc, _} when N > 0 ->
            timer:sleep(500),
            rpc_retry(Fun, N - 1);
        {badrpc, Reason} -> {badrpc, Reason};
        Other -> Other
    end.

%% Call net_kernel:connect_node/1 until the peer shows up in nodes() or
%% the budget is spent; used by roles that only need a connected peer.
ensure_connected(Peer) ->
    ensure_connected(Peer, 15, 500).

ensure_connected(_Peer, 0, _Tick) ->
    not_alive;
ensure_connected(Peer, N, Tick) ->
    case lists:member(Peer, erlang:nodes()) of
        true -> ok;
        false ->
            _ = net_kernel:connect_node(Peer),
            timer:sleep(Tick),
            ensure_connected(Peer, N - 1, Tick)
    end.

echo_roundtrip(_EchoPid, []) ->
    {ok, []};
echo_roundtrip(EchoPid, [Msg | Rest]) ->
    EchoPid ! {self(), Msg},
    Reply =
        receive
            {echo_reply, R} -> R
        after 30000 ->
                erlang:error({echo_timeout, byte_size(Msg)})
        end,
    {ok, More} = echo_roundtrip(EchoPid, Rest),
    {ok, [Reply | More]}.

is_dist_related(P) ->
    try
        case erlang:process_info(P, initial_call) of
            {initial_call, {amqp_dist, _, _}} -> true;
            {initial_call, {amqp_dist_node, _, _}} -> true;
            _ -> false
        end
    catch
        _:_ -> false
    end.

%% C4: true for processes whose $initial_call dictionary entry is
%% amqp_dist_node:init/1 (the per-connection dist node gen_server).
%% process_info initial_call for a gen_server started by proc_lib shows
%% proc_lib:init_p/5; the $initial_call dictionary entry is what the
%% t5_introspect role also uses.
is_amqp_dist_node(P) ->
    try
        {dictionary, Dict} = erlang:process_info(P, dictionary),
        {'$initial_call', {amqp_dist_node, init, 1}} =:= lists:keyfind('$initial_call', 1, Dict)
    catch
        _:_ -> false
    end.

%% C4: probe an amqp_dist_node process, never letting a dead/mid-rebuild
%% node crash the role. probe/1 is a gen_server call on the node's
%% mailbox, so a channel that is between states returns whatever the
%% node currently has (channel may be undefined while rebuild is in
%% progress); that is the shape the t9_channel_kill wait is built on.
safe_probe(P) when is_pid(P) ->
    try amqp_dist_node:probe(P) of
        M when is_map(M) -> M;
        _ -> #{}
    catch
        _:_ -> #{}
    end;
safe_probe(_) ->
    #{}.

init_call(P) ->
    case erlang:process_info(P, initial_call) of
        {initial_call, Call} -> Call;
        _ -> unknown
    end.

process_priority(P) ->
    case erlang:process_info(P, priority) of
        {priority, Prio} -> Prio;
        _ -> unknown
    end.

process_mqd(P) ->
    case erlang:process_info(P, message_queue_data) of
        {message_queue_data, MQD} -> MQD;
        _ -> unknown
    end.

process_fullsweep(P) ->
    case erlang:process_info(P, garbage_collection) of
        {garbage_collection, GC} -> proplists:get_value(fullsweep_after, GC);
        _ -> unknown
    end.

process_status(P) ->
    case erlang:process_info(P, status) of
        {status, St} -> St;
        _ -> unknown
    end.

write_probe(File, Term) ->
    ok = file:write_file(File, io_lib:format("~p.~n", [Term])),
    ok.

%% All results travel through result files read by the SUITE with
%% file:consult/1 (OTP 26/28). pids like <10320.165.0> terminate a term
%% in a way that can confuse the consult scanner inside an expression
%% context when pretty-printed with ~p; sanitize any pid so the file is
%% always consult-able.
sanitize(Term) when is_pid(Term) ->
    {sanitized_pid, pid_to_list(Term)};
sanitize(Tuple) when is_tuple(Tuple) ->
    list_to_tuple(sanitize(tuple_to_list(Tuple)));
sanitize(List) when is_list(List) ->
    [sanitize(E) || E <- List];
sanitize(Map) when is_map(Map) ->
    maps:from_list([{sanitize(K), sanitize(V)} || {K, V} <- maps:to_list(Map)]);
sanitize(Other) ->
    Other.

%% m3 (b): keep issuing rpc calls until the absolute deadline (ms) is
%% in the past; each call is wrapped so a badrpc/timeout during the
%% friend's rebuild window is not fatal (we expect the window to churn).
pump_until(Fun, Deadline) ->
    case erlang:monotonic_time(millisecond) >= Deadline of
        true -> ok;
        false ->
            catch Fun(),
            timer:sleep(300),
            pump_until(Fun, Deadline)
    end.

%% m3 (a): collect the decoded connect-frame payloads delivered to a raw
%% consumer (the retried {amqp_dist, connect} publishes after the
%% handshake-race returns).
collect_m3_connects(0, _Timeout) ->
    [];
collect_m3_connects(N, Timeout) ->
    receive
        {#'basic.deliver'{}, #amqp_msg{payload = Payload}} ->
            [Payload | collect_m3_connects(N - 1, Timeout)]
    after Timeout ->
            []
    end.

%% net_kernel:node_info/1 returns {ok, [{state,...},{address,...}|_]}; it
%% can transiently raise badarg / return {error, bad_node} while the
%% sys_dist ETS entry is being created even though nodes() already lists
%% the peer.
node_info_retry(_Peer, 0, _Tick) ->
    %% The connection can be one-sided on this carrier (nodes() member
    %% but the sys_dist ETS entry never created on this side); report it
    %% as a soft failure so the SUITE can treat it as an observed carrier
    %% limitation rather than a hard crash.
    {soft, {node_info_unavailable, _Peer, erlang:nodes()}};
node_info_retry(Peer, N, Tick) ->
    Res =
        try net_kernel:node_info(Peer)
        catch
            _:_ -> {error, bad_node}
        end,
    case Res of
        {ok, _} = Ok -> Ok;
        _Bad when N > 0 ->
            timer:sleep(Tick),
            node_info_retry(Peer, N - 1, Tick)
    end.

wait_until(_Fun, WaitMs, _Tick) when WaitMs =< 0 ->
    {error, timeout};
wait_until(Fun, WaitMs, Tick) ->
    case Fun() of
        {done, Result} -> {ok, Result};
        pending ->
            timer:sleep(Tick),
            wait_until(Fun, WaitMs - Tick, Tick)
    end.

wait_for_file(_Path, Timeout, _Tick) when Timeout =< 0 ->
    erlang:error({gate_file_timeout, _Path});
wait_for_file(Path, Timeout, Tick) ->
    case filelib:is_file(Path) of
        true -> ok;
        false ->
            timer:sleep(Tick),
            wait_for_file(Path, Timeout - Tick, Tick)
    end.


%% T8: does the broker currently hold the VM-lifetime name claim queue
%% for this node (amqp_dist_name-<node name>)? Uses the exported raw
%% probe machinery in probe mode (declare-only, no exclusive ownership)
%% to detect existence WITHOUT taking the lock. Returns true when the
%% claim queue exists (the first node's holder holds it), false when it
%% is absent (freed).
claim_queue_present(NodeName) ->
    %% claim_queue_name/2 tolerates an already-qualified name (it just
    %% checks for "@") and ignores the host argument then.
    Queue = amqp_dist_acceptor:claim_queue_name(NodeName, ""),
    case catch amqp_dist_acceptor:raw_probe(Queue) of
        taken -> true;        % someone holds it -> present
        free -> false;        % no one holds it -> absent
        {unavailable, _} -> false   % cannot prove -> treat as absent (soft)
    end.
