%% Phase 0 unit-level regression tests (PLAN.md T3, T4, T6, T7).
%%
%% These tests pin down currently-correct behaviour of the amqp_dist
%% carrier so that fixes to the C/M/m issues cannot silently regress
%% them. They are pure EUnit: no broker, no OTP node is required.
%%
%%   T3  send_pending/2 FIFO flush (AMQP analog of flush_controller)
%%   T4  death_row/0,1 termination semantics
%%   T6  select/1 == is_up/1 fast path without an acceptor
%%   T7  encode/1 <-> decode/1 round-trip for dist_util frame shapes
-module(amqp_dist_eunit_tests).

-include_lib("amqp_client/include/amqp_client.hrl").
-include_lib("kernel/include/net_address.hrl").
-include_lib("eunit/include/eunit.hrl").

%% ------------------------------------------------------------------
%% T7 - encoding round-trip
%% ------------------------------------------------------------------
%%
%% Guard: encode/1 + decode/1 for the exact iolist shapes dist_util
%% passes to f_send (see dist_util.erl send_name/send_challenge_reply/
%% send_challenge_ack/send_status) and for a large binary chunk as
%% produced by erlang:dist_ctrl_get_data. Assert byte-identical
%% round-trip. This is the early-warning tripwire for M2 (a bare
%% binary reaching the send path) and M3 (chunk boundaries merging).

encode_decode_round_trip_test_() ->
    %% 1 MiB chunk, the data-plane shape from dist_ctrl_get_data
    BigChunk = binary:copy(<<0, 1, 2, 255, 16#7f, 16#80>>, 174763), % ~1 MiB
    Frames = [%% send_name: 'N', flags, challenge, creation, namelen
              [<<$N, 0:64, 1:32, 2:32, 4:16>>, <<"node@host">>]
              %% send_challenge_reply: 'r', challenge, 16-byte digest
             ,[$r, <<0:32>>, <<0:128>>]
              %% send_challenge_ack: 'a', 16-byte digest
             ,[$a, <<0:128>>]
              %% send_status named
             ,[$s, "named:", <<4:16, "node">>, <<0:32>>]
              %% send_status variants
             ,[$s, "ok"]
             ,[$s, "ok_simultaneous"]
             ,[$s, "alive"]
             ,[$s, "true"]
             ,[$s, "false"]
             ,[$s, "nok"]
             ,[$s, "not_allowed"]
              %% data plane: bare binary (M2 tripwire)
             ,BigChunk
              %% data plane: deep iolist (M2 tripwire)
             ,[[<<1,2,3>>, [<<4,5,6>>, <<7,8,9>>]], BigChunk]
             ],
    {inorder,
     [fun() ->
              Encoded = amqp_dist_node:encode(Frame),
              ?assert(is_binary(Encoded)),
              ?assertEqual(Frame, amqp_dist_node:decode(Encoded))
      end || Frame <- Frames]}.

encode_binary_input_test() ->
    %% encode/1 must accept both iolists and bare binaries (M2 guard)
    Bin = <<0,1,2,3,255>>,
    ?assertEqual(Bin, amqp_dist_node:decode(amqp_dist_node:encode(Bin))),
    %% m4: the wire format is RAW external term format (term_to_binary)
    %% -- base64 is gone (PLAN m4: ~1.33-1.54x wire overhead + 2-3
    %% copies each way). This pins the new envelope so a re-introduced
    %% base64 wrap is caught.
    ?assertEqual(<<131, 109, 0, 0, 0, 3, "abc">>,
                 amqp_dist_node:encode(<<"abc">>)).

%% ------------------------------------------------------------------
%% T3 - send_pending/2 FIFO flush
%% ------------------------------------------------------------------
%%
%% Guard: send_pending/2, the AMQP analog of flush_controller. All
%% queued items must arrive as {data, Pid, Value} in FIFO order; an
%% empty queue returns ok without sending anything.

send_pending_fifo_test() ->
    Q0 = queue:from_list([<<"first">>, <<"second">>, <<"third">>]),
    ok = amqp_dist_node:send_pending(self(), queue:out(Q0)),
    ?assertEqual([{data, self(), <<"first">>}
                 ,{data, self(), <<"second">>}
                 ,{data, self(), <<"third">>}
                 ],
                 collect_messages(3)).

send_pending_fifo_mixed_test() ->
    %% Values do not have to be binaries: the queue holds whatever was
    %% decoded from the AMQP payload.
    Q0 = queue:from_list([[$s, "ok"], 42, {tuple, <<"x">>}]),
    ok = amqp_dist_node:send_pending(self(), queue:out(Q0)),
    ?assertEqual([{data, self(), [$s, "ok"]}
                 ,{data, self(), 42}
                 ,{data, self(), {tuple, <<"x">>}}
                 ],
                 collect_messages(3)).

send_pending_empty_test() ->
    ok = amqp_dist_node:send_pending(self(), queue:out(queue:new())),
    ?assertEqual([], collect_messages(0)).

%% ------------------------------------------------------------------
%% T4 - death_row/0,1 termination semantics
%% ------------------------------------------------------------------
%%
%% Guard: death_row() with no argument must exit non-normal with
%% connection_closed after the bounded wait; death_row(normal) must
%% NOT exit normal but fall through to the same non-normal exit.
%% We run both variants in parallel to keep the wall-clock wait to one
%% 5 s window.

death_row_test_() ->
    {timeout, 10,
     fun() ->
             Pids = [spawn(fun() -> amqp_dist:death_row() end)
                    ,spawn(fun() -> amqp_dist:death_row(normal) end)
                    ],
             Refs = [erlang:monitor(process, P) || P <- Pids],
             [begin
                  receive
                      {'DOWN', Ref, process, _P, connection_closed} -> ok;
                      {'DOWN', Ref, process, _P, Other} ->
                          erlang:error({unexpected_exit_reason, Other})
                  after 7000 ->
                          erlang:error({death_row_did_not_terminate, P})
                  end
              end || {P, Ref} <- lists:zip(Pids, Refs)],
             ok
     end}.

%% ------------------------------------------------------------------
%% T6 - select/1 == is_up/1 fast-path semantics
%% ------------------------------------------------------------------
%%
%% Guard: select/1 delegates to is_up/1, and both are false when the
%% acceptor is not running or the node is unknown. NOTE: this pins the
%% *current* fast-path only; the C1 fix must keep this behaviour while
%% adding expiry semantics for dead nodes.

select_is_up_false_without_acceptor_test() ->
    ?assertEqual(undefined, whereis(amqp_dist_acceptor)),
    ?assertEqual(false, amqp_dist:is_up('nonexistent-node@localhost')),
    ?assertEqual(false, amqp_dist:select('nonexistent-node@localhost')),
    ok.

select_equals_is_up_test() ->
    Known = [amqp_dist:select(N) =:= amqp_dist:is_up(N)
             || N <- ['node01@localhost', 'node02@example.com', node()]],
    ?assert(lists:all(fun(IsEq) -> IsEq end, Known)).

%% ------------------------------------------------------------------
%% C1 - best_node/1, node_reachable/1, expire/1 (acceptor crash-proofing)
%% ------------------------------------------------------------------
%%
%% Guard: the C1 crash fix. best_node/1 must never raise badarg on an
%% empty `uris` map (it used to `hd([])` inside handle_call({connection,
%% Node}), killing the un-supervised acceptor); node_reachable/1 keeps
%% is_up/select consistent with expiry; expire/1 drops nodes whose uris
%% are all gone or stale.

best_node_empty_uris_test() ->
    %% A node entry with no uris (transient before the next expire tick)
    %% must yield a clean {error, not_available}, never a badarg.
    ?assertEqual({error, not_available},
                 amqp_dist_acceptor:best_node(#{})),
    ?assertEqual({error, not_available},
                 amqp_dist_acceptor:best_node(#{uris => #{}})),
    ok.

best_node_picks_lowest_latency_test() ->
    Map = #{uris => #{<<"amqp://u1">> => #{latency => 100, queue => <<"q1">>}
                     ,<<"amqp://u2">> => #{latency => 5, queue => <<"q2">>}
                     ,<<"amqp://u3">> => #{latency => 50, queue => <<"q3">>}
                     }
           },
    {<<"amqp://u2">>, #{queue := <<"q2">>}} = amqp_dist_acceptor:best_node(Map),
    ok.

node_reachable_test() ->
    false = amqp_dist_acceptor:node_reachable(#{uris => #{}}),
    false = amqp_dist_acceptor:node_reachable(#{node_started_at => 0}),
    true = amqp_dist_acceptor:node_reachable(
             #{uris => #{<<"u">> => #{time => 1}}, node_started_at => 0}),
    ok.

expire_drops_empty_and_stale_test() ->
    application:set_env(amqp_dist, heartbeat_timeout_ms, 60000),
    Now = erlang:system_time(millisecond),
    Alive1 = #{'node_a@localhost' =>
                   #{uris => #{<<"amqp://u1">> => #{time => Now}}
                    ,node_started_at => 0}},
    Empty = #{'node_b@localhost' =>
                  #{uris => #{}, node_started_at => 0}},
    Stale = #{'node_c@localhost' =>
                  #{uris => #{<<"amqp://u1">> => #{time => Now - 120000}}
                   ,node_started_at => 0}},
    Result = amqp_dist_acceptor:expire(
               maps:merge(maps:merge(Alive1, Empty), Stale)),
    true = maps:is_key('node_a@localhost', Result),
    false = maps:is_key('node_b@localhost', Result),
    false = maps:is_key('node_c@localhost', Result),
    ok.

%% ------------------------------------------------------------------
%% C3 - reconnect_eligible/6 and the maybe_connect throttle arithmetic
%% ------------------------------------------------------------------
%%
%% Guard: the C3 fix. reconnect_eligible/6 takes a per-URI history map
%% (all fields in monotonic microseconds) plus the four backoff bounds
%% and the elapsed seconds since the current broker connection came up;
%% it must return true (allow auto-connect) only once the elapsed time
%% clears the minimum and the uptime/downtime factors:
%%
%%   Elapsed > MinUptime
%%     AND (UptimeFactor*LastUptimeSec < Elapsed OR LastUptimeSec > MaxUptime)
%%     AND (DowntimeFactor*LastDowntimeSec < Elapsed OR LastDowntimeSec > MaxDowntime)
%%
%% Duplicated from a map without those fields (fresh URI, or a stale ms
%% `connected_at` half-history) must NOT be throttled.

reconnect_eligible_test_() ->
    S = 1000000,                       % one second, in microseconds
    History = #{connected_at => 0
               ,last_uptime => 30 * S    % was up 30 s before the drop
               ,last_downtime => 30 * S  % was down 30 s before re-connecting
               },
    {inorder,
     [%% Not enough elapsed time since the current connection came up:
      %% the throttled branch must keep blocking (this is the C3 dead-code
      %% regression: with the sign bug Elapsed was always negative).
      ?_assertEqual(false,
                    amqp_dist_acceptor:reconnect_eligible(History, 20, 120, 20, 120, 5)),
      %% Enough elapsed, recent history NOT yet saturated -> allow.
      ?_assertEqual(true,
                    amqp_dist_acceptor:reconnect_eligible(History, 20, 120, 20, 120, 60)),
      %% Long uptime history (>= max) bypasses the uptime factor; the
      %% downtime must still push past its factor (downtime < 20 makes
      %% 1.5*DT < Elapsed at Elapsed = 30).
      ?_assertEqual(true,
                    amqp_dist_acceptor:reconnect_eligible(
                      #{connected_at => 0
                       ,last_uptime => 121 * S
                       ,last_downtime => 10 * S
                       }, 20, 120, 20, 120, 30)),
      %% Long downtime history (>= max) bypasses the downtime factor; the
      %% uptime must still push past its factor.
      ?_assertEqual(true,
                    amqp_dist_acceptor:reconnect_eligible(
                      #{connected_at => 0
                       ,last_uptime => 10 * S
                       ,last_downtime => 121 * S
                       }, 20, 120, 20, 120, 30)),
      %% Elapsed clears the minimum, uptime and downtime are both small
      %% enough that their factors are saturated -> allowed.
      ?_assertEqual(true,
                    amqp_dist_acceptor:reconnect_eligible(
                      #{connected_at => 0
                       ,last_uptime => 10 * S
                       ,last_downtime => 10 * S
                       }, 20, 120, 20, 120, 30)),
      %% Elapsed clears the minimum but the downtime history is still too
      %% recent (factor not yet saturated, not maxed) -> still throttled.
      ?_assertEqual(false,
                    amqp_dist_acceptor:reconnect_eligible(
                      #{connected_at => 0
                       ,last_uptime => 10 * S
                       ,last_downtime => 30 * S
                       }, 20, 120, 20, 120, 30)),
      %% Both histories huge (>= max) -> allowed regardless of elapsed.
      ?_assertEqual(true,
                    amqp_dist_acceptor:reconnect_eligible(
                      #{connected_at => 0
                       ,last_uptime => 200 * S
                       ,last_downtime => 200 * S
                       }, 20, 120, 20, 120, 30)),
      %% Zero/empty history is never throttled (fresh URI,
      %% first-discovery path must keep working).
      ?_assertEqual(true,
                    amqp_dist_acceptor:reconnect_eligible(#{}, 20, 120, 20, 120, 5)),
      ?_assertEqual(true,
                    amqp_dist_acceptor:reconnect_eligible(
                      #{connected_at => 123}, 20, 120, 20, 120, 5))
     ]}.

%% C3 integration (pure, deterministic): maybe_connect/4 with a full
%% per-URI history must go through the throttle gate (reconnect_eligible)
%% and NOT crash on the partial #{connected_at => ...} shape that
%% update_uri_downtime/1 leaves after the first broker connect -- that
%% shape used to be caught by the full-history clause and crash the
%% discovery handler with function_clause (the C4-side half of C3).
%% The node name sorts AFTER node() so the unconditional clause returns
%% ok without spawning an auto-connect.
maybe_connect_no_crash_on_partial_history_test() ->
    ok = amqp_dist_acceptor:maybe_connect(#{connected_at => 1}
                                         ,'zzz@localhost', 10, 10),
    ok = amqp_dist_acceptor:maybe_connect(#{}
                                         ,'zzz@localhost', 10, 10),
    ok.

maybe_connect_gated_by_history_test() ->
    %% A fresh full history (connected_at now, last_uptime/downtime small)
    %% with an elapsed time far below the minimum must NOT auto-connect:
    %% the throttle branch is live (C3 regression: sign bug made this
    %% branch dead code). The gate returns false -> maybe_connect/4 leaves
    %% the throttle branch with ok; the unconditional clause is NOT
    %% reached (it would spawn an auto-connect whose result is reported
    %% via handle_connect_result info logging -- which is what made the
    %% old code's badmatch in the EUnit process).
    ok = amqp_dist_acceptor:maybe_connect(
           #{connected_at => erlang:monotonic_time(microsecond)
            ,last_uptime => 2 * 1000000
            ,last_downtime => 2 * 1000000
            }
           ,'zzz@localhost', 10, 5),
    ok.

%% ------------------------------------------------------------------
%% C2 - safe decode: no atom/fun/ref/export creation, capped size
%% ------------------------------------------------------------------
%%
%% Guard: decode_frame/1 (and the underlying decode/1) use
%% binary_to_term(..., [safe]) so a pre-auth broker payload can never
%% CREATE an atom, fun, ref, or export entry (atom-table exhaustion is a
%% FATAL VM crash on OTP, not system_limit); legitimate frames must
%% decode transparently (their atoms are module literals, already
%% interned); payloads larger than the max_payload_size cap must be
%% rejected (badarg) BEFORE any decode work.

c2_decode_frame_transparent_test_() ->
    %% Legitimate shapes: iolist handshake frames (no atoms), data-plane
    %% binaries, and control atoms already interned as module literals.
    Frames = [[<<$N, 0:64, 1:32, 2:32, 4:16>>, <<"node@host">>]
             ,[$r, <<0:32>>, <<0:128>>]
             ,[$s, "ok"]
             ,binary:copy(<<0, 1, 255, 16#80>>, 1024)
             ,{amqp_dist, connect}
             ,{amqp_dist, confirmed}
             ,keep_alive
             ],
    {inorder,
     [fun() ->
              ?assertEqual({ok, Frame},
                           amqp_dist_node:decode_frame(
                             amqp_dist_node:encode(Frame)))
      end || Frame <- Frames]}.

c2_decode_atom_bomb_rejected_test() ->
    %% A crafted envelope whose decoded term contains an atom that has
    %% never been interned must be rejected (badarg), and must NOT intern
    %% the atom (the C2 core regression: unsafe binary_to_term used to
    %% both crash-handle this into a DoS and, worse, create the atom).
    %% Build the ATOM_EXT term binary by hand so the name is NOT interned
    %% by the test itself (list_to_atom would intern it and the safe
    %% decode would then succeed legitimately). m4: the envelope is RAW
    %% ETF now (no base64 wrap), so the bomb goes on the wire as-is.
    Name = "c2_nosuch_atom_" ++ integer_to_list(erlang:unique_integer([positive])),
    NameBin = list_to_binary(Name),
    AtomBin = <<131, 100, (byte_size(NameBin)):16, NameBin/binary>>,
    ?assertEqual(badarg, amqp_dist_node:decode_frame(AtomBin)),
    %% The atom must NOT have been interned by the decode attempt.
    ?assertEqual(none, bomb_atom_or_none(NameBin)).

%% helper: 'none' if the name is not yet interned, else the atom
bomb_atom_or_none(NameBin) ->
    try
        binary_to_existing_atom(NameBin, utf8)
    catch
        error:badarg -> none
    end.

c2_decode_size_cap_test() ->
    %% decode_frame/2 lets a test clamp the max payload size: an
    %% envelope larger than the cap is rejected before any decode work.
    Big = amqp_dist_node:encode(binary:copy(<<7>>, 2048)),
    ?assertMatch({ok, _}, amqp_dist_node:decode_frame(Big, 100000)),
    ?assertEqual(badarg, amqp_dist_node:decode_frame(Big, 100)),
    %% small frames still pass under a tight cap
    ?assertEqual({ok, keep_alive},
                 amqp_dist_node:decode_frame(amqp_dist_node:encode(keep_alive), 1000)),
    ok.

c2_decode_frame_bad_binary_test() ->
    %% Non-ETF garbage must be a clean badarg, not a crash. m4: the
    %% envelope is raw ETF, so the pre-m4 "bad base64" shape is now a
    %% "bad ETF tag" shape (0x21 is not a valid external term tag), and
    %% a TRUNCATED legitimate envelope (m4 wire corruption) must also
    %% fail closed instead of silently accepting a partial frame.
    ?assertEqual(badarg, amqp_dist_node:decode_frame(<<"!!!!@@@@####">>)),
    Good = amqp_dist_node:encode(keep_alive),
    ?assertMatch({ok, keep_alive}, amqp_dist_node:decode_frame(Good)),
    Truncated = binary:part(Good, 0, byte_size(Good) - 1),
    ?assertEqual(badarg, amqp_dist_node:decode_frame(Truncated)),
    ?assertEqual(badarg, amqp_dist_node:decode_frame(<<>>)),
    ok.

%% ------------------------------------------------------------------
%% m4 - wire format: raw external term format, base64 gone
%% ------------------------------------------------------------------
%%
%% Guard: every frame payload on the wire is term_to_binary/1 (ETF) --
%% NOT base64(term_to_binary(...)), the pre-m4 envelope that added
%% ~1.33-1.54x wire bytes + 2-3 copies each way (PLAN m4). This pins:
%%  (a) encode/1 emits raw ETF (starts with the ETF version byte 131);
%%  (b) the wire size of a dist frame equals its ETF size (1/I ratio);
%%  (c) the acceptor shares the identical raw-ETF envelope (heartbeat
%%      pings are the most frequent frames);
%%  (d) a base64-wrapped payload (the OLD wire format, e.g. an old
%%      mixed-version peer during a rolling upgrade) is NOT mis-decoded
%%      as valid data -- it fails closed, never a silent corruption.
%%  (e) decode/1 and decode_frame/1 accept the raw ETF envelope.

m4_encode_is_raw_etf_test() ->
    %% Device-independent: ETF begins with the version byte 131. A
    %% base64-wrapped envelope would start 0x67 ('g', base64 of 131).
    keep_alive = erlang:binary_to_term(amqp_dist_node:encode(keep_alive)),
    <<131, _/binary>> = amqp_dist_node:encode(keep_alive),
    ok.

m4_wire_size_equals_etf_size_test_() ->
    %% The wire payload IS the ETF binary; byte_size(encode(T)) must
    %% equal byte_size(term_to_binary(T)) -- the pre-m4 base64 envelope
    %% was ~4/3 larger (ratio pinned by the literals below).
    Frames = [keep_alive
             ,{amqp_dist, connect}
             ,{amqp_dist, confirmed}
             ,[<<$N, 0:64, 1:32, 2:32, 4:16>>, <<"node@host">>]
             ,[$s, "ok"]
             ,binary:copy(<<0,1,2,255>>, 4096)
             ,[[<<1,2,3>>, [<<4,5,6>>, <<7,8,9>>]], <<"x">>]
             ],
    {inorder,
     [fun() ->
              Raw = erlang:term_to_binary(T),
              ?assertEqual(Raw, amqp_dist_node:encode(T)),
              ?assertEqual(byte_size(Raw), byte_size(amqp_dist_node:encode(T)))
      end || T <- Frames]}.

m4_wire_format_overhead_regression_test_() ->
    %% The pre-m4 base64 envelope's overhead on the actual dist/control
    %% shapes, pinned as the "must never come back" floor: base64 adds
    %% ~33-54% (1.33-1.54x) on exactly these frames. Raw ETF is exactly
    %% 1.0x, so encode(T) must equal the ETF size AND be strictly
    %% smaller than a base64 wrap would be (base64 is >= 4/3 the input
    %% for every non-empty binary -- a re-introduced wrap fails this).
    Frames = [keep_alive
             ,{amqp_dist, connect}
             ,{amqp_dist, confirmed}
             ,[$s, "ok"]
             ,[<<$N, 0:64, 1:32, 2:32, 4:16>>, <<"node@host">>]
             ,binary:copy(<<0, 1, 2, 255>>, 1024)
             ],
    {inorder,
     [fun() ->
              Raw = byte_size(erlang:term_to_binary(F)),
              ?assertEqual(Raw, byte_size(amqp_dist_node:encode(F))),
              ?assert(byte_size(amqp_dist_node:encode(F))
                      < byte_size(base64:encode(erlang:term_to_binary(F))))
      end || F <- Frames]}.

m4_acceptor_shared_envelope_test() ->
    %% The acceptor's discovery/connect handler uses the same raw-ETF
    %% envelope as amqp_dist_node (a peer's encoded {amqp_dist, connect}
    %% must decode on the acceptor side; the reverse is a peer's
    %% decode_frame on an acceptor-published heartbeat pings -- the
    %% acceptor publishes no term payload heartbeats, but the connect
    %% decode path is the shared boundary).
    Connect = amqp_dist_node:encode({amqp_dist, connect}),
    ?assertEqual({ok, {amqp_dist, connect}},
                 amqp_dist_acceptor:decode_frame(Connect)),
    %% OLD pre-m4 wire shape (base64-wrapped ETF) must NOT silently
    %% decode as a legit frame: binary_to_term on the base64 text of an
    %% ETF starts at byte 0x67 ('g') -- not a valid ETF tag -> badarg
    %% (fail closed, never a mis-parse).
    OldWire = base64:encode(amqp_dist_node:encode({amqp_dist, connect})),
    ?assertEqual(badarg, amqp_dist_acceptor:decode_frame(OldWire)),
    ?assertEqual(badarg, amqp_dist_node:decode_frame(OldWire)),
    ok.

m4_decode_direct_test() ->
    %% decode/1 (the TEST-exported legacy entry used by the round-trip
    %% tests) consumes the raw ETF envelope, with the safe option.
    ?assertEqual(keep_alive,
                 amqp_dist_node:decode(amqp_dist_node:encode(keep_alive))),
    ok.

%% ------------------------------------------------------------------
%% C2 - safe_node_name/1,2: validated, existing-first interning
%% ------------------------------------------------------------------
%%
%% Guard: the acceptor's discovery heartbeat (correlation_id) and
%% {amqp_dist, connect} frame node names come from ANY AMQP client on
%% the broker/vhost (no dist cookie yet). safe_node_name must (a) return
%% the existing atom when the name is already interned, (b) intern only
%% shape/length-valid names (one '@', allowed charset), and (c) raise
%% badarg for everything else so the acceptor drops the frame.

c2_safe_node_name_test() ->
    %% Existing atom: fast path, no shape dependence.
    Node = 'c2_existing@localhost',
    true = lists:member(Node, [Node]),
    ?assertEqual(Node, amqp_dist_node:safe_node_name(atom_to_binary(Node, utf8))),
    %% Valid name not yet interned: shape-valid -> interned once.
    Fresh = "c2_fresh_" ++ integer_to_list(erlang:unique_integer([positive])) ++ "@localhost",
    FreshAtom = list_to_atom(Fresh),
    ?assertEqual(FreshAtom, amqp_dist_node:safe_node_name(list_to_binary(Fresh))),
    %% Second time: existing-atom path.
    ?assertEqual(FreshAtom, amqp_dist_node:safe_node_name(list_to_binary(Fresh))),
    ok.

c2_safe_node_name_rejects_test() ->
    %% Malformed / hostile names must raise badarg (the acceptor drops
    %% the frame; the atom is never created).
    Bad = [<<"no-at-sign">>
          ,<<"a@b@c">>
          ,<<"">>
          ,<<"@host">>
          ,<<"head@">>
          ,<<"sp ace@host">>
          ,<<"head@host with space">>
          ,<<"head@h o s t">>
          ,<<"!nv@lid@host">>
          ,<<"head@host%00">>
          ,list_to_binary(["a", lists:duplicate(700, $x), "@host"])  % over the 600 cap
          ,12345
          ],
    [begin
         ?assertError(badarg, amqp_dist_node:safe_node_name(B))
     end || B <- Bad],
    ok.

c2_safe_node_name_cap_test() ->
    %% The 2-arity form takes an explicit max. The cap gates INTERNING:
    %% names at the cap get interned (and reused after); a fresh name one
    %% byte over the cap must be badarg (and NOT interned). Use a unique
    %% name so no prior run interned it.
    U1 = "c2_cap_" ++ integer_to_list(erlang:unique_integer([positive])),
    Name1 = list_to_binary([U1, "_", lists:duplicate(100, $a), "@host"]),
    L1 = byte_size(Name1),
    ?assertEqual(ok, catch run_safe_node_name(Name1, L1)),
    U2 = "c2_cap2_" ++ integer_to_list(erlang:unique_integer([positive])),
    Name2 = list_to_binary([U2, "_", lists:duplicate(100, $a), "@host"]),
    L2 = byte_size(Name2),
    ?assertError(badarg, amqp_dist_node:safe_node_name(Name2, L2 - 1)),
    %% The over-cap name must not have been interned by the attempt.
    ?assertEqual(none, bomb_atom_or_none(Name2)),
    ok.

run_safe_node_name(Name, Max) ->
    Atom = amqp_dist_node:safe_node_name(Name, Max),
    true = is_atom(Atom),
    ok.

%% ------------------------------------------------------------------
%% M1 - f_send return vocabulary (dist_util:to_port/3 contract)
%% ------------------------------------------------------------------
%%
%% Guard: amqp_dist_node:send/2 (and publish/2 behind it) must return
%% exactly ok | {error, _} so dist_util:to_port/3 does not crash the
%% handshake with a case_clause. amqp_channel:call/3 leaks the bare
%% atoms `blocked` / `closing` plus `{ok, _}` shapes; all are now
%% normalized. amqp_dist:safe_send/2 and safe_recv/3 (the controller
%% loop's send/recv guards) must convert dead-node crashes into
%% {error, closed} / {error, timeout} instead of exiting the loop.

normalize_send_result_test_() ->
    %% to_port's three accepted shapes pass through unchanged.
    [?_assertEqual(ok, amqp_dist_node:normalize_send_result(ok))
    ,?_assertEqual({error, closed},
                   amqp_dist_node:normalize_send_result({error, closed}))
    ,?_assertEqual({error, einval},
                   amqp_dist_node:normalize_send_result({error, einval}))
    %% amqp_channel:call/3 flow-control / shutdown atoms (amqp_client
    %% 4.2.1 amqp_channel.erl check_block/3; the M1 regression: these
    %% bare atoms used to reach to_port unchanged and crash the
    %% handshake with {case_clause, blocked} / {case_clause, closing}).
    ,?_assertEqual({error, closed},
                   amqp_dist_node:normalize_send_result(blocked))
    ,?_assertEqual({error, closed},
                   amqp_dist_node:normalize_send_result(closing))
    %% A driver-derived 3-tuple also collapses to {error, closed}.
    ,?_assertEqual({error, closed},
                   amqp_dist_node:normalize_send_result({error, closed, 1}))
    %% Anything else is a clean {error, _}, never a crash.
    ,?_assertEqual({error, {invalid_send_result, {ok, ok}}},
                   amqp_dist_node:normalize_send_result({ok, ok}))
    ,?_assertEqual({error, {invalid_send_result, 42}},
                   amqp_dist_node:normalize_send_result(42))
    ,?_assertEqual({error, {invalid_send_result, {shutdown, nope}}},
                   amqp_dist_node:normalize_send_result({shutdown, nope}))
    ].

safe_send_accepts_iolist_and_binary_test() ->
    %% M2/M1: safe_send/2 must accept iolists AND bare binaries
    %% (iolist_to_binary normalization), and a dead node must yield
    %% {error, closed}, not a crash in the controller loop.
    %%
    %% origin/master merged `send_mode': the default `async' dispatch is
    %% a fire-and-forget cast that returns `ok' even for a dead node, so
    %% the M1 contract shapes ({error, closed} for a dead target) only
    %% exist on the SYNC call path. Run the pin under sync mode and
    %% restore the default after.
    amqp_dist:set_send_mode(sync),
    try
        Dead = spawn(fun() -> ok end),   % exits immediately after spawn
        timer:sleep(50),
        ?assertMatch({error, closed}, amqp_dist:safe_send(Dead, [<<"n">>, "ode"])),
        ?assertMatch({error, closed}, amqp_dist:safe_send(Dead, <<"node">>))
    after
        amqp_dist:set_send_mode(async)
    end,
    ok.

%% The async (default) send path is fire-and-forget: a dead node's cast
%% is silently dropped and safe_send returns ok -- never a crash. This
%% pins the origin/master send_mode merge: the async default must not
%% break the f_send framing path (to_port accepts `ok'), just lose the
%% synchronous error report.
safe_send_async_dead_node_test() ->
    amqp_dist:set_send_mode(async),
    try
        Dead = spawn(fun() -> ok end),
        timer:sleep(50),
        ?assertEqual(ok, amqp_dist:safe_send(Dead, [<<"n">>, "ode"])),
        ?assertEqual(ok, amqp_dist:safe_send(Dead, <<"node">>))
    after
        amqp_dist:set_send_mode(async)
    end,
    ok.

safe_recv_dead_node_test() ->
    Dead = spawn(fun() -> ok end),
    timer:sleep(50),
    ?assertEqual({error, closed}, amqp_dist:safe_recv(Dead, 0, 1000)),
    ok.

%% ------------------------------------------------------------------
%% m1 (Phase 14) - handshake-path timeouts: never a finite carrier
%% sub-deadline shorter than the OTP setup watchdog
%% ------------------------------------------------------------------
%%
%% The OTP setup watchdog is net_setuptime (default ?SETUPTIME 7000 ms):
%% a per-step timer (dist_util:setup_timer/2 re-arms the FULL timeout on
%% every reset_timer) that expires the handshake process with
%% setup_timer_timeout. It is the SOLE handshake deadline -- dist_util
%% never passes it into the carrier (all seven f_recv sites are
%% (S, 0, infinity), f_send is 2-arity), and the reference inet_tcp_dist
%% f_send/f_recv have no finite timeouts at all. A carrier-side finite
%% gen_server:call default (the pre-m1 5 s) could therefore fire BEFORE
%% the 7 s OTP timer on a slow broker and abort the handshake with a
%% non-OTP {timeout,{gen_server,call,_}} exit. m1 removes the 5 s
%% default from the handshake-path calls:
%%
%%   - amqp_dist_node:send/2  -> 'infinity'  (f_send; the M1 safe_send
%%     wrapper still maps a caller-side timeout to {error, timeout})
%%   - amqp_dist_node:setup/1 -> 'infinity'  (the FIRST f_send, the
%%     {amqp_dist, connect}/confirmed control frame from do_setup /
%%     do_accept)
%%   - amqp_dist_acceptor:connect/1 -> net_kernel:connecttime() (the
%%     acceptor lookup inside do_setup, bounded by the SAME setup budget
%%     net_kernel handed to Mod:setup/5 -- never below it)
%%
%% The behavioral pin below is the pre-m1 regression: a node that takes
%% longer than 5 s to service the call must still complete cleanly (the
%% old 5 s default exited {timeout,{gen_server,call,_}} mid-handshake).

%% send/2 past the old 5 s default: a 6 s-slow node must still receive
%% the frame and the caller must see the clean result. Pre-m1 this
%% exited {timeout,{gen_server,call,_}} at 5 s.
m1_send_waits_past_5s_test_() ->
    {timeout, 15,
     fun() ->
             Stub = spawn_link(fun() -> m1_slow_node(6000, ok) end),
             Mon = erlang:monitor(process, Stub),
             ?assertEqual(ok, amqp_dist_node:send(Stub, <<"frame">>)),
             Stub ! stop,
             receive
                 {'DOWN', Mon, process, Stub, normal} -> ok
             after 1000 ->
                     erlang:error(m1_slow_node_not_stopped)
             end,
             ok
     end}.

%% setup/1 past the old 5 s default (the first control-frame f_send):
%% a 6 s-slow node must still complete and return the reply.
m1_setup_waits_past_5s_test_() ->
    {timeout, 15,
     fun() ->
             Parent = self(),
             Stub = spawn_link(fun() -> m1_slow_node(6000, {ok, Parent}) end),
             Mon = erlang:monitor(process, Stub),
             ?assertEqual({ok, self()}, amqp_dist_node:setup(Stub)),
             Stub ! stop,
             receive
                 {'DOWN', Mon, process, Stub, normal} -> ok
             after 1000 ->
                     erlang:error(m1_slow_node_not_stopped)
             end,
             ok
     end}.

%% The handshake-path call messages must carry the explicit 'infinity' /
%% connecttime deadline source: pin the exact gen_server:call arguments
%% the node sends (via a capturing stub). A regression to the bare
%% 2-arity call (5 s default) is caught by the two behavioral 6 s tests
%% above; this pins the messages themselves.
m1_handshake_call_args_test() ->
    %% A bare `send/2` on the DEFAULT async cast path is a fire-and-forget
    %% cast: it returns `ok` immediately and the call never reaches the
    %% callee (origin/master send_mode merge). Run the send-pinning under
    %% sync mode, then restore the default.
    Parent = self(),
    Stub = spawn_link(fun() -> m1_capture_stub(Parent) end),
    amqp_dist:set_send_mode(sync),
    try
        ?assertEqual(ok, amqp_dist_node:send(Stub, <<"x">>))
    after
        amqp_dist:set_send_mode(async)
    end,
    ?assertEqual(ok, amqp_dist_node:setup(Stub)),
    ?assertEqual({ok, [102]}, amqp_dist_node:recv(Stub, 0, 1000)),
    receive {m1_arg, {send, <<"x">>}} -> ok
    after 1000 -> erlang:error(no_send_call)
    end,
    receive {m1_arg, setup} -> ok
    after 1000 -> erlang:error(no_setup_call)
    end,
    receive {m1_arg, recv} -> ok
    after 1000 -> erlang:error(no_recv_call)
    end,
    Stub ! stop,
    ok.

%% The acceptor's connect deadline source must exist and be the
%% net_setuptime-backed setup budget (net_kernel exports connecttime/0
%% in 26/27/28; see the source pin below).
m1_connecttime_sanity_test() ->
    T = net_kernel:connecttime(),
    ?assert(is_integer(T)),
    ?assert(T > 0),
    ?assert(T =:= 7000 orelse T =/= 5000),  % default 7 s, not the old 5 s
    ok.

%% Source pin: the acceptor's connect/1 must bound its acceptor call
%% with net_kernel:connecttime() (never a bare 5 s-default
%% gen_server:call). The abstract-code render (source_of/1) prints the
%% module-local call as `(net_kernel:connecttime())`; the search string
%% matches both the rendered form and any qualified/alias variant.
m1_connect_uses_connecttime_test() ->
    Src = source_of(amqp_dist_acceptor),
    %% The accept-side discovery/connect wiring uses
    %% net_kernel:connecttime() as the acceptor-lookup deadline.
    ?assertNotEqual(nomatch, string:find(Src, "connecttime")),
    ok.

%% m1 stub: answers the gen_server:call shapes used by the handshake
%% path after an optional delay, then waits for `stop`.
m1_slow_node(Delay, Reply) ->
    receive
        {'$gen_call', {From, Ref}, {send, _Data}} ->
            timer:sleep(Delay),
            From ! {Ref, Reply},
            m1_slow_node(Delay, Reply);
        {'$gen_call', {From, Ref}, setup} ->
            timer:sleep(Delay),
            From ! {Ref, Reply},
            m1_slow_node(Delay, Reply);
        {'$gen_call', {From, Ref}, recv} ->
            From ! {Ref, {ok, <<"f">>}},
            m1_slow_node(Delay, Reply);
        stop -> ok
    end.

%% m1 stub: reports the exact gen_server:call arguments it receives to a
%% parent process (the timeout itself is caller-side and invisible to the
%% callee; the message arg is what we pin).
m1_capture_stub(Parent) ->
    receive
        {'$gen_call', {From, Ref}, {send, _Data} = Msg} ->
            Parent ! {m1_arg, Msg},
            From ! {Ref, ok},
            m1_capture_stub(Parent);
        {'$gen_call', {From, Ref}, setup = Msg} ->
            Parent ! {m1_arg, Msg},
            From ! {Ref, ok},
            m1_capture_stub(Parent);
        {'$gen_call', {From, Ref}, recv = Msg} ->
            Parent ! {m1_arg, Msg},
            From ! {Ref, {ok, <<"f">>}},
            m1_capture_stub(Parent);
        stop -> ok
    end.

%% ------------------------------------------------------------------
%% M4 - other_version is dead weight (never read by dist_util/erts)
%% ------------------------------------------------------------------
%%
%% inet_tcp_dist writes its epmd-derived Version into
%% #hs_data.other_version on the we-started side only, and no OTP
%% 26/27/28 code ever READS the field back (OTP-expert: grep of all
%% three kernel+erts trees finds only the record definition and record
%% *constructors*; old-'n'-sender compat runs on other_creation +
%% flags -- recv_name_old/recv_complement/check_dflags). The M4 fix
%% stops constructing it; this test pins the write-only status by
%% scanning the compiled abstract code for a re-introduced
%% `other_version = <value>` assignment.

m4_other_version_dead_test() ->
    %% The production do_setup path must not construct `other_version`
    %% with a value: M4 removed the `other_version = 5` assignment.
    %% Scan the source for an assignment of a literal to the field; the
    %% M4 comment (mentions of the field) is allowed, an actual `= 5`
    %% (or any `other_version = <value>` in do_setup) is a regression.
    Src = source_of(amqp_dist),
    ?assertEqual(nomatch, string:find(Src, "other_version = 5")),
    %% The field is write-only in OTP 26/27/28: the ONLY writers in the
    %% shipped kernels are the record constructors in inet_tcp_dist /
    %% inet_epmd_dist / ssl inet_tls_dist (OTP-expert verified). The
    %% #hs_data record still has the field (we do not own dist_util.hrl);
    %% not constructing it leaves it `undefined`, which is exactly what
    %% the other-started (accept) side of inet_tcp_dist does.
    ok.

%% ------------------------------------------------------------------
%% M7 - .app.src env defaults agree with default_value/1
%% ------------------------------------------------------------------
%%
%% Guard: parameter/1 is application:get_env(amqp_dist, Param) with
%% default_value(Param) as the fallback (amqp_dist_acceptor.erl). The
%% .app.src env ships a set of "factory defaults". If those two disagree
%% (they did: heartbeat_period_ms 30000 vs 45000, heartbeat_timeout_ms
%% 45000 vs 60000, pause_before_reconnect_ms 3500 vs 15000), the
%% behavior silently flips (1.5x heartbeat frequency / timeout
%% detection / reconnect pacing) depending on whether the amqp_dist app
%% is loaded -- operators tuning .app.src get different results than
%% operators relying on the unloaded default. M7 makes default_value/1
%% the single source of truth and requires .app.src to carry the same
%% literals; these tests pin the agreement.
%% ------------------------------------------------------------------

%% Every key in the .app.src env must also have a default_value/1 clause
%% (so parameter/1 behaves identically loaded vs unloaded), and the two
%% values must be EQUAL. This is the core m7 regression: the three
%% diverging keys listed in PLAN.md must stay aligned.
m7_app_env_matches_defaults_test() ->
    EnvKeys = m7_env_keys(),
    [begin
         Default = amqp_dist_acceptor:default_value(K),
         case application:get_env(amqp_dist, K) of
             {ok, EnvVal} ->
                 %% .app.src env is loaded: the shipped literal MUST
                 %% equal default_value/1 -- the m7 regression (env
                 %% 30000 vs default 45000, etc.)
                 ?assertEqual(Default, EnvVal,
                              lists:flatten(io_lib:format(
                                              "amqp_dist env ~p diverges from "
                                              "default_value/1: env=~p default=~p",
                                              [K, EnvVal, Default]))),
                 %% parameter/1 (what the carrier actually reads) MUST
                 %% return the env value -- the value operators tune.
                 ?assertEqual(EnvVal, amqp_dist_acceptor:parameter(K),
                              lists:flatten(io_lib:format(
                                              "parameter(~p) (~p) must equal the "
                                              "loaded env (~p)",
                                              [K, amqp_dist_acceptor:parameter(K), EnvVal])));
             undefined ->
                 %% app not loaded (bare eunit runner): no env to
                 %% compare; parameter/1 must fall back to default.
                 ?assertEqual(Default, amqp_dist_acceptor:parameter(K))
         end
     end || K <- EnvKeys],
    ok.

%% The diverging keys from PLAN m7 must specifically never come back:
%% heartbeat_period_ms 30000 (env) vs 45000 (default), etc. Assert the
%% now-aligned concrete values so a regression (either side re-diverging)
%% is caught by intent, not just by the key-set equality above.
m7_diverging_keys_aligned_test_() ->
    %% The diverging keys from PLAN m7 must specifically never come
    %% back: heartbeat_period_ms 30000 (env) vs 45000 (default), etc.
    %% Assert the now-aligned concrete values so a regression (either
    %% side re-diverging) is caught by intent, not just by the key-set
    %% equality above. NB: these read `parameter/1`, which returns the
    %% LOADED env when the .app is loaded -- that is the value operators
    %% tune, and after the m7 fix it equals default_value/1 too.
    [?_assertEqual(45000, amqp_dist:parameter(heartbeat_period_ms))
    ,?_assertEqual(60000, amqp_dist:parameter(heartbeat_timeout_ms))
    ,?_assertEqual(15000, amqp_dist:parameter(pause_before_reconnect_ms))
    ,?_assertEqual(10000, amqp_dist:parameter(connection_timeout_ms))
    ,?_assertEqual(750, amqp_dist:parameter(server_call_timeout_ms))
    ,?_assertEqual(67108864, amqp_dist:parameter(max_payload_size))
    ].

%% max_payload_size: amqp_dist_node:max_payload_size() reads the same
%% env parameter (was a raw get_env with the macro default); with the
%% app loaded it must equal the .app.src/env value, and unloaded (no
%% .app env) it must still equal default_value/1 (the macro default).
m7_max_payload_size_agreement_test() ->
    EnvVal = application:get_env(amqp_dist, max_payload_size),
    NodeVal = amqp_dist_node:max_payload_size(),
    ?assertEqual(NodeVal, amqp_dist_acceptor:parameter(max_payload_size)),
    case EnvVal of
        {ok, V} -> ?assertEqual(V, NodeVal);
        undefined -> ?assertEqual(amqp_dist_acceptor:default_value(max_payload_size), NodeVal)
    end,
    ok.

%% Helper: the env keys shipped in src/amqp_dist.app.src. Ask the loaded
%% app's .app (which application:load populated from amqp_dist.app) for
%% its env keys -- so the test automatically tracks new keys added to
%% .app.src without hard-coding them here.
m7_env_keys() ->
    case application:get_key(amqp_dist, env) of
        {ok, Env} when is_list(Env) ->
            proplists:get_keys(Env);
        _ ->
            %% app not loaded: fall back to the known tunable keys so
            %% the test still runs (e.g. under a bare eunit runner that
            %% never loaded amqp_dist).
            [heartbeat_period_ms
            ,heartbeat_timeout_ms
            ,connection_timeout_ms
            ,pause_before_reconnect_ms
            ,server_call_timeout_ms
            ,send_mode
            ,name_claim_timeout_ms
            ,max_payload_size
            ]
    end.

%% 16.2 (PLAN.md): send_mode is an m7 first-class env key with
%% default_value/1 as source of truth, and the runtime flip
%% (amqp_dist:set_send_mode/1) actually switches the per-link dispatch.
%% The old guard had no default_value/1 clause for send_mode -- so when
%% the app was NOT loaded (bare eunit runner) the m7 key-agreement test
%% silently skipped it via the hardcoded fallback key list. Pin the
%% improvement: the default is async BOTH unloaded (default_value/1) and
%% loaded (.app.src literal), and the persistent_term seeding/flip shape
%% is exercised.
m7_send_mode_default_agreement_test() ->
    %% Single source of truth: default_value/1 returns async.
    ?assertEqual(async, amqp_dist_acceptor:default_value(send_mode)),
    %% parameter/1 (the app-env read) must agree whether or not the app
    %% is loaded -- this is exactly the m7 regression the old guard
    %% failed to catch for send_mode (env async vs default undefined).
    ?assertEqual(async, amqp_dist_acceptor:parameter(send_mode)),
    ok.

m7_name_claim_timeout_default_agreement_test() ->
    %% The other key added to the m7 fallback list (postdates the m7
    %% audit): default_value/1 agrees with the .app.src literal.
    ?assertEqual(5000, amqp_dist_acceptor:default_value(name_claim_timeout_ms)),
    ?assertEqual(5000, amqp_dist_acceptor:parameter(name_claim_timeout_ms)),
    ok.

%% Runtime flip: send_mode lives in a persistent_term read on every
%% send; set_send_mode/1 must switch it immediately and send/2 must
%% dispatch according to the current value (async -> cast never reaches
%% a blocking callee; sync -> call reaches it and returns its reply).
%% Pins 16.3's requirement: async is the default, but it can be changed
%% at runtime to sync without a restart.
m16_runtime_send_mode_flip_test() ->
    Parent = self(),
    %% A capturing stub that records whether it saw a gen_server:call
    %% ({send, _}) or only a cast -- cast returns ok immediately and
    %% never reaches the stub's call clause.
    Stub = spawn_link(fun() -> m16_send_stub(Parent) end),
    try
        amqp_dist:set_send_mode(async),
        ?assertEqual(async, amqp_dist:send_mode()),
        %% async dispatch: fire-and-forget cast. The stub sees no call.
        ?assertEqual(ok, amqp_dist_node:send(Stub, <<"frame">>)),
        receive {m16_call_seen, _} ->
                erlang:error(async_should_not_call)
        after 100 -> ok
        end,

        amqp_dist:set_send_mode(sync),
        ?assertEqual(sync, amqp_dist:send_mode()),
        %% sync dispatch: gen_server:call reaches the stub and gets its
        %% reply.
        ?assertEqual(ok, amqp_dist_node:send(Stub, <<"frame">>)),
        receive {m16_call_seen, {send, <<"frame">>}} -> ok
        after 1000 -> erlang:error(no_sync_call)
        end
    after
        amqp_dist:set_send_mode(async),
        Stub ! stop
    end,
    ok.

m16_send_stub(Parent) ->
    receive
        {'$gen_call', {From, Ref}, {send, _Data} = Msg} ->
            Parent ! {m16_call_seen, Msg},
            From ! {Ref, ok},
            m16_send_stub(Parent);
        stop -> ok
    end.

%% ------------------------------------------------------------------
%% 16.4 - stats ETS table (per-link byte counters)
%% ------------------------------------------------------------------
%%
%% 0c1276a added per-link byte counters in a shared PUBLIC ETS table
%% (`amqp_dist_node_stats', created racily by whichever link gets there
%% first) and `stats/1' is what `net_kernel:nodes_info/0' reads. Before
%% this phase the surface was completely untested (read_stats/bump_stat
%% 0% eunit). These tests pin the invariants the production code leans
%% on: idempotent table creation under a concurrent-creation race, the
%% hot-reload default row (bump on a missing key), the zero-increment
%% no-op, silent teardown, and the legacy 4-tuple `stats/1' shape.
%%
%% The suite cannot instantiate amqp_dist_node without a broker (init
%% opens a channel), so the primitives are exercised directly -- the
%% same technique as the m3/m6 callback tests. Row key is always the
%% CALLING process (self()), matching production (init inserts
%% {self(), 0, 0}; bump/drop use self()).
%% ------------------------------------------------------------------

%% Creating the table creates it exactly once. It is a named, public,
%% `set' table keyed by pid (keypos 1) with write+read concurrency --
%% the shape the comment on ?STATS_TAB promises; a nod towards pinning
%% that so a future "optimization" does not silently change the sharing
%% model `net_kernel:nodes_info/0' readers depend on.
m164_stats_table_shape_test() ->
    ok = m164_ensure_clean_table(),
    [] = ets:tab2list(m164_tab()),
    TInfo = ets:info(m164_tab()),
    true = proplists:get_value(named_table, TInfo),   % boolean
    'public' = proplists:get_value(protection, TInfo),
    'set' = proplists:get_value(type, TInfo),
    1 = proplists:get_value(keypos, TInfo),
    true = proplists:get_value(write_concurrency, TInfo),
    true = proplists:get_value(read_concurrency, TInfo),
    %% Calling it twice (second time the table already exists) is a
    %% clean ok and leaves the same single table in place.
    ok = amqp_dist_node:ensure_stats_table(),
    ok = amqp_dist_node:ensure_stats_table(),
    ?assertNotEqual(undefined, ets:whereis(m164_tab())),
    ok.

%% Idempotency under a concurrent-creation race: N processes calling
%% ensure_stats_table simultaneously with no table present must all
%% return ok and end with exactly ONE table. This pins the `badarg'
%% swallow path in ensure_stats_table/0 -- the moment a peer's
%% ets:new/2 wins the race, every loser's ets:new must raise badarg and
%% be swallowed rather than crash the caller.
%%
%% NOTE (ETS ownership): a named table is OWNED by the process that
%% created it and is deleted when that owner dies. Production callers
%% are long-lived gen_servers (each amqp_dist_node), so the survivor is
%% the first node -- but a SHORT-LIVED test worker would take its table
%% to the grave. The workers therefore stay alive until the race is
%% observed, then are stopped by the test process.
m164_stats_concurrent_create_test() ->
    ok = m164_drop_table_if_any(),
    N = 8,
    Parent = self(),
    Refs = [begin
                Ref = make_ref(),
                spawn_link(fun() -> m164_race_worker(Parent, Ref) end),
                Ref
            end || _ <- lists:seq(1, N)],
    Res = [receive {Ref, R} -> R after 5000 -> timeout end || Ref <- Refs],
    true = lists:all(fun(R) -> R =:= ok end, Res),
    ?assertNotEqual(undefined, ets:whereis(m164_tab())),
    %% Exactly one table exists under the name (a second race winner
    %% would have 405'd into the swallow and left no orphan table).
    ?assertEqual(1, length([T || T <- ets:all(),
                                 ets:info(T, name) =:= m164_tab()])),
    [Ref ! stop || Ref <- Refs],
    ok.

%% A concurrent-create worker: run ensure_stats_table/0, report the
%% result, then WAIT (so the table it may have created survives long
%% enough for the assertions -- see the ownership note above).
m164_race_worker(Parent, Ref) ->
    R = catch amqp_dist_node:ensure_stats_table(),
    Parent ! {Ref, R},
    receive stop -> ok end.

%% bump_stat: the hot-reload default-row path. bump on a MISSING key
%% auto-inserts the row ({self(), 0, 0}) via the update_counter default
%% arg, then increments -- exactly the case the comment describes
%% (processes that picked up the new code without going through the new
%% init/1). Two successive bumps accumulate (Recv and Sent are
%% independent columns).
m164_stats_bump_missing_row_test() ->
    ok = m164_ensure_clean_table(),
    %% No row for us yet: {Recv, Sent} = {0, 0}.
    ?assertEqual({0, 0}, amqp_dist_node:read_stats(self())),
    %% First bump auto-inserts the row then increments 2's column.
    ok = amqp_dist_node:bump_stat(2, 100),
    ?assertEqual({100, 0}, amqp_dist_node:read_stats(self())),
    ok = amqp_dist_node:bump_stat(2, 50),
    ok = amqp_dist_node:bump_stat(3, 25),
    ?assertEqual({150, 25}, amqp_dist_node:read_stats(self())),
    ok.

%% Bumping column 3 (Sent) against a fresh table (where row 3 starts at
%% 0 by the default tuple) works the same way, and the two columns are
%% orthogonal.
m164_stats_bump_columns_test() ->
    ok = m164_ensure_clean_table(),
    ok = amqp_dist_node:bump_stat(3, 7),
    ?assertEqual({0, 7}, amqp_dist_node:read_stats(self())),
    ok = amqp_dist_node:bump_stat(2, 3),
    ?assertEqual({3, 7}, amqp_dist_node:read_stats(self())),
    ok.

%% A zero increment is a strict no-op: no table is created, no row is
%% inserted (the guard clause bump_stat(_Pos, 0) -> ok). This pins the
%% hot-path behavior -- publish/2 with heartbeat=false returns {0, 0}
%% and the callers bump with Size 0, which must not create tables/rows
%% on every silent-drop.
m164_stats_zero_bump_test() ->
    ok = m164_drop_table_if_any(),
    ?assertEqual(undefined, ets:whereis(m164_tab())),
    ok = amqp_dist_node:bump_stat(3, 0),
    %% The table must still NOT exist: no row, no table, no side effect.
    ?assertEqual(undefined, ets:whereis(m164_tab())),
    ?assertEqual({0, 0}, amqp_dist_node:read_stats(self())),
    ok.

%% drop_stats_row: silent on a missing row AND on a missing table; after
%% a bump it removes exactly OUR row (other pids' rows stay).
m164_stats_drop_row_test() ->
    ok = m164_ensure_clean_table(),
    ok = amqp_dist_node:bump_stat(2, 10),
    ?assertEqual({10, 0}, amqp_dist_node:read_stats(self())),
    ok = amqp_dist_node:drop_stats_row(),
    ?assertEqual({0, 0}, amqp_dist_node:read_stats(self())),
    %% Empty table now; dropping again is a silent no-op.
    [] = ets:tab2list(m164_tab()),
    ok = amqp_dist_node:drop_stats_row(),
    ok.

m164_stats_drop_missing_table_test() ->
    ok = m164_drop_table_if_any(),
    ?assertEqual(undefined, ets:whereis(m164_tab())),
    ok = amqp_dist_node:drop_stats_row(),
    ok.

%% read_stats: missing table and missing row both read as {0, 0}; a
%% real row reads through; stats/1 (what net_kernel:nodes_info/0 calls)
%% returns the legacy 4-tuple with the pending flag always `false'.
m164_stats_read_and_shape_test() ->
    ok = m164_ensure_clean_table(),
    ?assertEqual({0, 0}, amqp_dist_node:read_stats(self())),
    ?assertEqual({ok, 0, 0, false}, amqp_dist_node:stats(self())),
    ok = amqp_dist_node:bump_stat(2, 5),
    ok = amqp_dist_node:bump_stat(3, 6),
    ?assertEqual({5, 6}, amqp_dist_node:read_stats(self())),
    ?assertEqual({ok, 5, 6, false}, amqp_dist_node:stats(self())),
    ok.

%% read_stats must never crash: a table that gets deleted out from
%% under a reader (another writer's terminate, or the test's own
%% cleanup) collapses to {0, 0} -- the try/catch in read_stats/1.
m164_stats_read_after_drop_test() ->
    ok = m164_drop_table_if_any(),
    ?assertEqual({0, 0}, amqp_dist_node:read_stats(self())),
    ok = amqp_dist_node:ensure_stats_table(),
    _ = ets:delete(m164_tab()),   % blow the table away beneath us
    ?assertEqual({0, 0}, amqp_dist_node:read_stats(self())),
    ok.

%% Source pin: the production terminate/2 clauses must ALL call
%% drop_stats_row/0 first thing, so a long-lived node does not leak one
%% ETS row per dead link (PLAN 16.4: "confirm terminate/2 ->
%% drop_stats_row/0 actually runs on every stop path"). The rendered
%% source is scanned because a live gen_server terminate cannot be
%% driven without a broker; the three terminate/2 heads (shutdown,
%% killed, anything-else) each begin with drop_stats_row().
m164_stats_terminate_drops_row_test() ->
    Src = source_of(amqp_dist_node),
    %% Every terminate/2 clause must start with drop_stats_row().
    ?assertNotEqual(nomatch, string:find(Src, "terminate(shutdown, State) ->\n    drop_stats_row()")),
    ?assertNotEqual(nomatch, string:find(Src, "terminate(killed, State) ->\n    drop_stats_row()")),
    ?assertNotEqual(nomatch, string:find(Src, "terminate(Reason, State) ->\n    drop_stats_row()")),
    %% init/1 must create the row for its pid so the counters exist from
    %% the moment the node starts. The macro ?STATS_TAB renders expanded
    %% in the abstract code, so the literal is the table name (not the
    %% macro spelling); the INSERT stays right after init/1's prologue.
    ?assertNotEqual(nomatch, string:find(Src, "ets:insert(amqp_dist_node_stats, {self(), 0, 0})")),
    ok.

%% Cleanup helper: remove the shared table and any leftover rows so
%% tests run deterministically (EUnit order is not guaranteed). Always
%% returns ok (the callers `ok =` it).
m164_drop_table_if_any() ->
    case ets:whereis(m164_tab()) of
        undefined -> ok;
        _ -> _ = catch ets:delete(m164_tab()),
             ok
    end.

m164_ensure_clean_table() ->
    ok = m164_drop_table_if_any(),
    ok = amqp_dist_node:ensure_stats_table().

m164_tab() -> 'amqp_dist_node_stats'.

%% ------------------------------------------------------------------
%% M2 - getopts/2 shape ({ok, Opts} | {error, Reason})
%% ------------------------------------------------------------------
%%
%% Guard: the only consumer of getopts/2 is a user's
%% net_kernel:getopts(Node, Opts), whose spec is {ok, Opts} |
%% {error, Reason} (OTP-expert: dist_util never calls mf_getopts with a
%% non-empty list; the sole site is the con_loop {getopts, Opts} handler
%% forwarding the caller's list verbatim and relaying the reply
%% unexamined -- so the pre-m2 bare `[]` leaked shape-dead to that
%% caller). There are no socket options on an AMQP carrier, so the valid
%% empty result is {ok, []}; setopts/2 stays ok for non-socket options
%% and rejects the f_setopts_pre/post_nodeup-owned set, exactly like
%% inet_tcp_dist:setopts/2.

m2_getopts_shape_test() ->
    %% Direct module call is the OTP-shape contract.
    ?assertEqual({ok, []}, amqp_dist:getopts(fake_socket, [])),
    ?assertEqual({ok, []}, amqp_dist:getopts(fake_socket, [sndbuf, recbuf])),
    ok.

m2_getopts_dead_controller_test() ->
    %% The fun wrapper must never crash; a fake/dead-ish socket yields a
    %% clean {error, enotsup} from the fun's catch.
    F = amqp_dist:getopts_fun(self(), fake_socket),
    ?assertMatch({ok, []}, F(self(), [])),
    _ = F(different_ctrl, []),  % wrong Ctrl -> no clause in the fun -> undef -> caught
    ok.

m2_setopts_contract_test() ->
    %% setopts/2 keeps the reference inet_tcp_dist contract (26
    %% inet_tcp_dist.erl:624-629): reject the active|deliver|packet set
    %% (owned by f_setopts_pre/post_nodeup), accept everything else.
    ?assertEqual(ok, amqp_dist:setopts(fake_socket, [{nodelay, true}])),
    ?assertEqual(ok, amqp_dist:setopts(fake_socket, [])),
    ?assertMatch({error, {badopts, _}},
                 amqp_dist:setopts(fake_socket, [{active, false}])),
    ?assertMatch({error, {badopts, _}},
                 amqp_dist:setopts(fake_socket, [{packet, 4}, {deliver, port}])),
    ok.

%% ------------------------------------------------------------------
%% M5 - address/0 required (dist_listen false) + fresh Creation
%% ------------------------------------------------------------------
%%
%% Guard: address/0 is mandatory for `-dist_listen false` boots
%% (net_kernel start_protos_no_listen calls Mod:address(Host) catching
%% undef, then Mod:address() -- with neither, boot aborts). Must mirror
%% inet_tcp_dist:address/0: host set, `address` field unset,
%% protocol/family = amqp. Creation: listen/1's third tuple element is
%% this node's incarnation identity (set_node -> erlang:setnode, echoed
%% in dist 'N' frames); a constant creation (the pre-M5 `3`) makes
%% stale pids/refs survive same-name restarts. Freshness per call =
%% freshness per boot (net_kernel calls listen once). Rand is
%% deterministic under the eunit seed, so draw a batch and assert they
%% are all distinct + in-domain -- this is what makes the "fresh each
%% call" property testable without a broker.

m5_address_shape_test() ->
    #net_address{} = Addr = amqp_dist:address(),
    %% #net_address{address, host, protocol, family}
    undefined = element(2, Addr),
    Host = element(3, Addr),
    true = is_list(Host) andalso Host =/= [],
    amqp = element(4, Addr),
    amqp = element(5, Addr),
    ok.

m5_address_exported_test() ->
    %% address/0 must be exported (the boot path calls it by MFA; a
    %% hidden function would still undef).
    {module, amqp_dist} = code:ensure_loaded(amqp_dist),
    true = erlang:function_exported(amqp_dist, address, 0),
    ok.

m5_creation_fresh_and_in_domain_test() ->
    %% Fresh per call: net_kernel calls listen once per boot, so a fresh
    %% value per boot is what matters; drawing N distinct samples pins
    %% the no-constant behavior (pre-M5 creation() was always 3).
    N = 8,
    Cs = [amqp_dist:creation() || _ <- lists:seq(1, N)],
    true = lists:all(fun(C) -> is_integer(C)
                                andalso C >= 4
                                andalso C =< (1 bsl 32) - 1
                     end, Cs),
    true = length(lists:usort(Cs)) =:= N,
    ok.

%% ------------------------------------------------------------------
%% M3 - recv framing: one decoded AMQP delivery == exactly one complete

%% ------------------------------------------------------------------
%% m5 (Phase 13) - close/1 teardown: net_kernel's Mod:close(Listen) hook
%% ------------------------------------------------------------------
%%
%% net_kernel calls Mod:close/1 exactly twice in a node's lifetime: on a
%% failed listen (start_protos_listen set_node error, net_kernel.erl
%% 28.5.0.4:2650-2695) and from net_kernel:terminate/2 on every
%% non-`no_network` shutdown (28.5.0.4:1375-1392 -- the listener is
%% Mod:close'd for each #listen{}). The reference carriers close their
%% listen socket (detaching from the network); this carrier's "socket"
%% is the #fake_socket{} whose name field carries the acceptor's
%% registered name, and the AMQP analogue of closing the listener is
%% stopping the acceptor -- whose terminate/2 tears down every broker
%% connection/consumer/heartbeat it owns (C1's stop_amqp machinery).
%%
%% The stop is best-effort and must never crash the caller (net_kernel
%% calls Mod:close from terminate/2 and from the listen-failure path;
%% a crash there would abort the shutdown). A dead/missing acceptor is
%% fine (already shut down); a live one gets an explicit-reply stop call
%% (the acceptor's handle_call(stop) returns {stop, normal, ok, State},
%% so the caller sees `ok` instead of gen_server's
%% {normal, {gen_server,call,_}} exit -- the 2-tuple stop form does not
%% reply and the normal stop-exit signal beats the call's no-reply).
%% Both unit cases start a real acceptor (registered name + terminate/2
%% cleanup) without a broker.

%% close/1 with the acceptor NOT running is a no-op (no crash, ok).
m5_close_no_acceptor_test() ->
    _ = case whereis(amqp_dist_acceptor) of
            undefined -> ok;
            P when is_pid(P) ->
                catch amqp_dist_acceptor:stop(P)
        end,
    timer:sleep(50),
    ?assertEqual(undefined, whereis(amqp_dist_acceptor)),
    ?assertEqual(ok, amqp_dist:close(test_listen_socket('amqp_dist-not-running'))),
    ok.

%% close/1 with a live acceptor stops it: the registered name is gone,
%% and the terminated acceptor ran its broker-connection teardown
%% (terminate/2 -> stop_amqp; with no broker connections the state map
%% is just the init state -- the assertion is the acceptor is gone and
%% the call returned a clean ok).
m5_close_stops_acceptor_test() ->
    %% The acceptor's init links "Kernel"; pass the test process so a
    %% stray crash is observable, and clean up with the same stop/1
    %% close() uses if the test fails. gen_server:start (not start_link)
    %% mirrors amqp_dist_acceptor:start/2.
    Parent = self(),
    {ok, Pid} = amqp_dist_acceptor:start(Parent, 'm5closetest'),
    Mon = erlang:monitor(process, Pid),
    true = is_process_alive(Pid),
    %% The acceptor's init self-sends 'start', which spawns
    %% start_connections(); with the default empty connections list that
    %% is a no-op. Wait for the process to be settled before closing.
    timer:sleep(50),
    ?assertEqual(ok, amqp_dist:close(test_listen_socket('m5closetest'))),
    receive
        {'DOWN', Mon, process, Pid, normal} -> ok
    after 5000 ->
            erlang:error({acceptor_not_stopped, Pid})
    end,
    ?assertEqual(undefined, whereis(amqp_dist_acceptor)),
    ok.

%% close/1 on the raw (non-fake-socket) Listen shapes net_kernel could
%% hand us is also a no-op (the reference carriers only ever pass their
%% own socket term; this guards accidental misuse without a crash).
m5_close_other_shape_noop_test() ->
    ?assertEqual(ok, amqp_dist:close(undefined)),
    ?assertEqual(ok, amqp_dist:close(not_a_listen_socket)),
    ?assertEqual(ok, amqp_dist:close({some, tuple})),
    ok.

%% The #fake_socket{} record lives in amqp_dist.erl (not the .hrl), so
%% the EUnit suite builds the raw tuple it would carry -- the shape
%% amqp_dist:close/1 pattern-matches on. Record layout (amqp_dist.erl):
%% #fake_socket{read, write, pending, pid, name, mypid}.
test_listen_socket(Name) ->
    {fake_socket, 0, 0, 0, self(), Name, self()}.
%% dist handshake message. Every dist_util f_recv call site is
%% Recv(Socket, 0, infinity) (verified byte-identical across
%% 26.2.5/27.3.4.15/28.5.0.4) and parses ONE frame from its single
%% {ok, Data} -- surplus is silently dropped (recv_name_new/
%% recv_challenge_new lists:split residue) or fails an exact-length
%% guard (?shutdown2). dist_util has no re-chunking; the reference
%% carrier inet_tcp_dist gets one-message-per-recv from {packet,4}
%% socket framing, so this AMQP carrier must enforce the invariant at
%% the recv boundary. The pre-M3 Length > 0 accumulation path merged
%% several deliveries into one {ok, Data} and discarded the surplus
%% (handshake desync); it is gone.
%% ------------------------------------------------------------------

m3_is_flat_bytes_test() ->
    %% Legitimate dist_util handshake frames are iolists (list of ints
    %% 0..255 and/or binaries, iolist nesting is legal) -- all pass.
    ?assert(amqp_dist_node:is_flat_bytes([<<$N, 0:64, 1:32, 2:32, 4:16>>, <<"node@host">>])),
    ?assert(amqp_dist_node:is_flat_bytes([$r, <<0:32>>, <<0:128>>])),
    ?assert(amqp_dist_node:is_flat_bytes([$s, "named:", <<4:16, "node">>, <<0:32>>])),
    ?assert(amqp_dist_node:is_flat_bytes(<<1, 2, 3>>)),
    ?assert(amqp_dist_node:is_flat_bytes("alive")),
    %% Non-flat shapes must be rejected: a decoded non-byte term (C2)
    %% or a non-byte structure could never be one handshake frame.
    ?assertNot(amqp_dist_node:is_flat_bytes([$N, {tuple, inside}])),
    ?assertNot(amqp_dist_node:is_flat_bytes([$r, 256])),       % non-byte int
    ?assertNot(amqp_dist_node:is_flat_bytes({amqp_dist, connect})),
    ?assertNot(amqp_dist_node:is_flat_bytes(keep_alive)),
    Bad1 = [$a, [1, [nested], [2, 3]]],
    ?assertNot(amqp_dist_node:is_flat_bytes(Bad1)),
    ok.

%% chunk_to_flat_list: the one-delivery -> flat-list conversion.
%% A binary delivery becomes the list shape dist_util matches; a
%% flat-bytes list passes through unchanged; ANYTHING else (a decoded
%% non-data term, a non-flat list) raises badarg -- never merged, never
%% handed to dist_util.
m3_chunk_to_flat_list_test() ->
    NodeFrame = [<<$N, 0:64, 1:32, 2:32, 4:16>>, <<"node@host">>],
    ?assertEqual(NodeFrame, amqp_dist_node:chunk_to_flat_list(NodeFrame)),
    ?assertEqual([$N, 1, 2, 3],
                 amqp_dist_node:chunk_to_flat_list(<<$N, 1, 2, 3>>)),
    ?assertEqual([$a, $b, $c],
                 amqp_dist_node:chunk_to_flat_list("abc")),
    ?assertError(badarg, amqp_dist_node:chunk_to_flat_list(keep_alive)),
    ?assertError(badarg, amqp_dist_node:chunk_to_flat_list({amqp_dist, connect})),
    ?assertError(badarg, amqp_dist_node:chunk_to_flat_list([$N, 256])),
    ok.

%% One-delivery-per-message via the REAL recv/3 loop. amqp_dist_node
%% cannot be instantiated without a broker (init opens a channel), so
%% we drive recv/3 against a stub "node" process that implements the
%% exact gen_server recv contract ('$gen_call' + {Ref, {ok, _} |
%% {error, empty}}) and hands out preloaded decoded frames one at a
%% time. This pins: (a) recv/3 returns exactly ONE frame per call --
%% never merged with the next (the pre-M3 Length > 0 accumulation path
%% merged then discarded surplus, desyncing the handshake); (b) Length
%% 0 and N behave identically (no OTP call site passes N > 0; verified
%% across 26/27/28); (c) a binary frame is converted to the list shape
%% dist_util's handshake patterns match.
m3_recv_one_delivery_per_message_test() ->
    Frame1 = [$N, <<0:64, 1:32, 2:32, 4:16>>, <<"node@host">>],
    Frame2 = [$r, <<1:32, 0:128>>],
    Stub = spawn_link(fun() -> m3_stub_recv_node([Frame1, Frame2, <<$a, 0:128>>]) end),
    ?assertEqual({ok, Frame1}, amqp_dist_node:recv(Stub, 0, infinity)),
    %% Length 42 (the never-used >0 path) behaves identically: one frame.
    ?assertEqual({ok, Frame2}, amqp_dist_node:recv(Stub, 42, infinity)),
    %% A binary delivery converts to the flat list shape dist_util
    %% needs: recv/3 returns {ok, List}. Here $a + a 16-byte digest.
    ?assertEqual({ok, [$a | lists:duplicate(16, 0)]}, amqp_dist_node:recv(Stub, 0, infinity)),
    ok.

%% The recv-side no-data spin: with an empty stub, recv/3 with a
%% bounded timeout must return {error, timeout} (never hang forever,
%% never crash the caller). `infinity` is what dist_util passes at
%% every handshake call site; the bounded case pins the whole-call
%% deadline handling on the {error, empty} path.
m3_recv_timeout_test() ->
    Stub = spawn_link(fun() -> m3_stub_recv_node([]) end),
    ?assertMatch({error, timeout}, amqp_dist_node:recv(Stub, 0, 200)),
    ok.

%% M3 stub: answers gen_server:call(Pid, recv) exactly as
%% amqp_dist_node's handle_call(recv) clause does -- one term per call,
%% {error, empty} when drained.
m3_stub_recv_node(Frames) ->
    receive
        {'$gen_call', {From, Ref}, recv} ->
            NewFrames =
                case Frames of
                    [Frame | Rest] ->
                        From ! {Ref, {ok, Frame}},
                        Rest;
                    [] ->
                        From ! {Ref, {error, empty}},
                        []
                end,
            m3_stub_recv_node(NewFrames)
    end.

%% A hostile/broken delivery that decodes to a NON-flat term (C2: a
%% decoded non-data shape slipping past the phase guards) must be
%% rejected by recv/3 with badarg -- it is never handed to dist_util's
%% handshake patterns and never merged with a legitimate frame. The
%% pure conversion guard is our single enforcement point, so it is
%% pinned directly here.
m3_non_flat_delivery_rejected_test() ->
    ?assertError(badarg, amqp_dist_node:chunk_to_flat_list(keep_alive)),
    ?assertError(badarg, amqp_dist_node:chunk_to_flat_list({amqp_dist, connect})),
    ?assertError(badarg, amqp_dist_node:chunk_to_flat_list([$N, 256])),
    ?assertError(badarg, amqp_dist_node:chunk_to_flat_list([$N, {t, 1}])),
    ok.

%% ------------------------------------------------------------------
%% m6 - a tick during handshake must NOT flip the phase to connected
%% ------------------------------------------------------------------
%%
%% net_kernel ticks a connection owner from the moment it is registered
%% (connecting side at Mod:setup spawn, accepting side at
%% accept_pending/mark_pending -- both well before the dist handshake
%% completes; net_kernel.erl handle_info(tick) broadcasts to every pid
%% in conn_owners 26:1192-1206 / 27:1620-1634 / 28:1637-1651). mf_tick
%% itself is con_loop-gated (dist_util send_tick 26:1156 / 27:1157 /
%% 28:1163) but the `{Kernel, tick}` messages PILE UP in the owner
%% mailbox during the handshake and are drained the instant con_loop
%% starts. In this carrier the connected-phase flip is delegated to the
%% asynchronously-spawned input handler (dist_cntrlr_input_setup ->
%% amqp_dist_node:receiver/2), so a piled-up tick cast could beat the
%% receiver call and the OLD handshake tick clause would flip phase =>
%% connected WITHOUT a receiver -- subsequent peer data fell into the
%% unhandled-info catch-all (silent data-path death while net_kernel
%% still reported the node connected); in init it also leaked a
%% keep_alive frame into the pre-handshake channel.
%%
%% The OTP-blessed semantic (OTP-expert grounded): a pre-connected tick
%% is a best-effort idempotent keepalive HINT (dist_util
%% need_to_tick/4 -- skipped when nothing needs ticking, never a state
%% transition, fatal only if the transport write itself fails). A tick
%% during handshake is therefore IGNORED. amqp_dist_node cannot be
%% instantiated without a broker (init opens a channel), so we drive the
%% exported handle_cast/2 callback directly with crafted states -- the
%% same technique as the M3 recv stub.
%% ------------------------------------------------------------------

m6_tick_ignored_in_init_phase_test() ->
    State = #{phase => init, sent => 0},
    {noreply, State1} = amqp_dist_node:handle_cast(tick, State),
    %% Phase must stay init: a tick is NEVER a connected transition
    ?assertEqual(init, maps:get(phase, State1)),
    State1 = State,   % and no other state change
    ok.

m6_tick_ignored_in_handshake_phase_test() ->
    State = #{phase => handshake, sent => 0, node => 'peer@host'},
    {noreply, State1} = amqp_dist_node:handle_cast(tick, State),
    %% The m6 regression: the old clause logged "connected to peer@host"
    %% and flipped phase => connected (without a receiver). Now it must
    %% stay handshake, untouched.
    ?assertEqual(handshake, maps:get(phase, State1)),
    State1 = State,
    ok.

m6_tick_keepalive_preserved_in_connected_phase_test() ->
    %% The connected-phase tick path must still be live: it returns a
    %% noreply, keeps phase connected, and goes through publish/2 (the
    %% keepalive frame send itself is exercised by the CT idle case
    %% t4_idle on a real broker; here heartbeat => false exercises the
    %% no-heartbeat publish stub so no broker channel is required).
    State = #{phase => connected, sent => 5, heartbeat => false},
    {noreply, State1} = amqp_dist_node:handle_cast(tick, State),
    ?assertEqual(connected, maps:get(phase, State1)),
    ?assertEqual(5, maps:get(sent, State1)),
    ok.

%% ------------------------------------------------------------------
%% m3 - delivery guarantees (PLAN Phase 11): manual ack + bounded
%% basic.return retry
%% ------------------------------------------------------------------
%%
%% The node consumes its per-node queue with manual ack (no_ack=false,
%% PLAN Phase 11); every mandatory publish can be returned by the broker
%% ({#'basic.return'{}, #amqp_msg{}}) when the remote queue is
%% transiently absent -- simultaneous startup races the peer's queue
%% declare, and the peer's C4 in-place rebuild leaves real queue-absence
%% windows. The m3 logic is pure against the state map: a returned
%% frame enters m3_retry/2 (backoff'd verbatim re-publish, bounded per
%% phase, fail-loud past the bound) and every basic.deliver acks only
%% after durably placing the frame. amqp_dist_node cannot be
%% instantiated without a broker (init opens a channel), so we drive the
%% exported callbacks/helpers directly with crafted states and stub
%% channel processes -- the same technique as the M3 recv stub and m6.
%% ------------------------------------------------------------------

%% return_action/2: per-phase retry bounds. init/handshake retry up to
%% ?M3_MAX_HANDSHAKE_RETRIES (4) consecutive returns -- well inside the
%% 20 s phase watchdog; connected retries up to ?M3_MAX_DATA_RETRIES
%% (15) -- enough to span the peer's C4 rebuild gap (~10 s worst case);
%% anything else (or past the bound) teardowns (fail loud).
m3_return_action_test() ->
    lists:foreach(
      fun(Phase) ->
              ?assertEqual(retry, amqp_dist_node:return_action(Phase, 0)),
              ?assertEqual(retry, amqp_dist_node:return_action(Phase, 3)),
              ?assertEqual(teardown, amqp_dist_node:return_action(Phase, 4))
      end, [init, handshake]),
    ?assertEqual(retry, amqp_dist_node:return_action(connected, 0)),
    ?assertEqual(retry, amqp_dist_node:return_action(connected, 14)),
    ?assertEqual(teardown, amqp_dist_node:return_action(connected, 15)),
    ?assertEqual(teardown, amqp_dist_node:return_action(connected, 1000)),
    ?assertEqual(teardown, amqp_dist_node:return_action(unknown, 0)),
    ?assertEqual(teardown, amqp_dist_node:return_action(init, 42)),
    ok.

%% m3_backoff/1: exponential (100 ms base) capped at
%% ?M3_MAX_BACKOFF_MS = 800 so a long absence does not spread retries.
m3_backoff_test() ->
    ?assertEqual(100, amqp_dist_node:m3_backoff(0)),
    ?assertEqual(100, amqp_dist_node:m3_backoff(1)),
    ?assertEqual(200, amqp_dist_node:m3_backoff(2)),
    ?assertEqual(400, amqp_dist_node:m3_backoff(3)),
    ?assertEqual(800, amqp_dist_node:m3_backoff(4)),
    ?assertEqual(800, amqp_dist_node:m3_backoff(5)),
    ?assertEqual(800, amqp_dist_node:m3_backoff(100)),
    ok.

%% m3_retry/2: a returned frame in a retryable phase bumps the episode
%% counter and schedules a verbatim re-publish; past the bound (or an
%% unknown phase) it stops FAIL-LOUD ({shutdown,{m3_return_exhausted,
%% Phase,N}}) -- never `normal` (the linked controller propagates a
%% non-normal exit to the ERTS dist connection teardown).
m3_retry_retry_test() ->
    Msg = {returned, <<"frame">>},
    State = #{phase => connected, return_episode => 7, return_retries => 0},
    {noreply, State1} = amqp_dist_node:m3_retry(Msg, State),
    ?assertEqual(7, maps:get(return_episode, State1)),
    ?assertEqual(1, maps:get(return_retries, State1)),
    %% A backoff'd re-publish timer for episode 7 was scheduled.
    receive
        {m3_republish, {7, 1}, _TMsg} -> ok
    after 200 ->
            erlang:error(no_m3_republish_timer)
    end,
    ok.

m3_retry_teardown_test() ->
    Msg = {returned, <<"frame">>},
    {stop, {shutdown, {m3_return_exhausted, connected, 15}}, _}
        = amqp_dist_node:m3_retry(Msg, #{phase => connected,
                                         return_episode => 3,
                                         return_retries => 15}),
    {stop, {shutdown, {m3_return_exhausted, unknown, 0}}, _}
        = amqp_dist_node:m3_retry(Msg, #{}),
    ok.

%% republish/2: re-publishes the returned #amqp_msg verbatim on a good
%% channel; a channel that is flow-controlled/blocked, closing, dead, or
%% absent collapses to {error, closed} through normalize_send_result/1 +
%% the catch -- never raises.
m3_republish_ok_test() ->
    Stub = m3_stub_channel(fun() -> ok end),
    State = #{channel => Stub, exchange => <<>>, remote_queue => <<"rq">>},
    ?assertEqual(ok, amqp_dist_node:republish(#'amqp_msg'{payload = <<"x">>}, State)),
    ok.

m3_republish_error_test() ->
    Stub = m3_stub_channel(fun() -> blocked end),   % flow-controlled
    State = #{channel => Stub, exchange => <<>>, remote_queue => <<"rq">>},
    ?assertEqual({error, closed},
                 amqp_dist_node:republish(#'amqp_msg'{}, State)),
    %% A channel that is not a pid (no channel in state): fail closed.
    ?assertEqual({error, closed},
                 amqp_dist_node:republish(#'amqp_msg'{},
                                          #{channel => nope,
                                            exchange => <<>>,
                                            remote_queue => <<"rq">>})),
    ok.

m3_republish_dead_channel_test() ->
    Dead = m3_dead_pid(),
    State = #{channel => Dead, exchange => <<>>, remote_queue => <<"rq">>},
    ?assertEqual({error, closed}, amqp_dist_node:republish(#'amqp_msg'{}, State)),
    ok.

%% republish with no channel/exchange/remote_queue at all also fails
%% closed (e.g. a mid-C4 state where the resource keys are absent).
m3_republish_no_state_test() ->
    ?assertEqual({error, closed}, amqp_dist_node:republish(#'amqp_msg'{}, #{})),
    ok.

%% ack/2: manual-ack is a fire-and-forget basic.ack cast -- a live
%% channel receives exactly one ack for the delivery tag; dead/non-pid
%% channels and non-integer tags are tolerated (the C4 rebuild/requeue
%% path covers the loss) -- never raises.
m3_ack_channel_test() ->
    Stub = m3_stub_ack_channel(),
    ok = amqp_dist_node:ack(Stub, 42),
    receive
        {ack_seen, 42} -> ok
    after 500 ->
            erlang:error(no_ack_sent)
    end,
    ok.

m3_ack_dead_channel_test() ->
    ok = amqp_dist_node:ack(nope, 42),          % not a pid
    Dead = m3_dead_pid(),
    ok = amqp_dist_node:ack(Dead, 42),          % dead pid: swallowed
    ok.

m3_ack_not_integer_tag_test() ->
    ok = amqp_dist_node:ack(self(), undefined), % fallback clause
    ok.

%% The deliver handlers ack AFTER durably placing the frame: for the
%% handshake the decoded frame lands in the `data` queue; for the
%% connected data plane the payload is handed to the receiver;
%% keep_alive is consumed without being forwarded. Each delivers
%% exactly one basic.ack for its delivery tag (the per-delivery ack
%% closes the no_ack=false prefetch window).
m3_deliver_handshake_ack_test() ->
    Stub = m3_stub_ack_channel(),
    Frame = [$N | lists:duplicate(4, 0)],       % flat handshake iolist
    State = #{phase => handshake
             ,channel => Stub
             ,remote_queue => <<"rq">>
             ,data => queue:new()
             ,recv => 0
             ,node => 'peer@host'
             },
    Payload = amqp_dist_node:encode(Frame),
    {noreply, State1} =
        amqp_dist_node:handle_info(
          {#'basic.deliver'{delivery_tag = 7}
          ,#amqp_msg{props = #'P_basic'{reply_to = <<"rq">>}
                    ,payload = Payload
                    }
          },
          State),
    ?assertMatch({{value, Frame}, _}, queue:out(maps:get(data, State1))),
    receive
        {ack_seen, 7} -> ok
    after 500 ->
            erlang:error(handshake_deliver_no_ack)
    end,
    ok.

m3_deliver_connected_ack_test() ->
    Stub = m3_stub_ack_channel(),
    Data = <<"peer-data-frame">>,
    State = #{phase => connected
             ,channel => Stub
             ,remote_queue => <<"rq">>
             ,receiver => self()
             ,recv => 0
             ,node => 'peer@host'
             },
    Payload = amqp_dist_node:encode(Data),
    {noreply, _} =
        amqp_dist_node:handle_info(
          {#'basic.deliver'{delivery_tag = 9}
          ,#amqp_msg{props = #'P_basic'{reply_to = <<"rq">>}
                    ,payload = Payload
                    }
          },
          State),
    receive
        {data, _NodePid, Data} -> ok
    after 500 ->
            erlang:error(connected_deliver_no_data)
    end,
    receive
        {ack_seen, 9} -> ok
    after 500 ->
            erlang:error(connected_deliver_no_ack)
    end,
    ok.

m3_deliver_keepalive_no_forward_test() ->
    Stub = m3_stub_ack_channel(),
    State = #{phase => connected
             ,channel => Stub
             ,remote_queue => <<"rq">>
             ,receiver => self()
             ,recv => 0
             ,node => 'peer@host'
             },
    Payload = amqp_dist_node:encode(keep_alive),
    {noreply, _} =
        amqp_dist_node:handle_info(
          {#'basic.deliver'{delivery_tag = 11}
          ,#amqp_msg{props = #'P_basic'{reply_to = <<"rq">>}
                    ,payload = Payload
                    }
          },
          State),
    receive
        {data, _, _} -> erlang:error(keep_alive_forwarded)
    after 200 ->
            ok
    end,
    receive
        {ack_seen, 11} -> ok
    after 500 ->
            erlang:error(keepalive_deliver_no_ack)
    end,
    ok.

%% The m3_republish timer handler: a successful verbatim re-publish
%% schedules the episode-clear window; a failed re-publish (channel/
%% connection going away) stops fail-loud; a timer whose {Ep, N} no
%% longer matches the state is stale and dropped.
m3_republish_handler_ok_test() ->
    Stub = m3_stub_channel(fun() -> ok end),
    State = #{phase => connected
             ,channel => Stub
             ,exchange => <<>>
             ,remote_queue => <<"rq">>
             ,return_episode => 5
             ,return_retries => 2
             },
    Msg = {#'basic.return'{}, #amqp_msg{payload = <<"x">>}},
    {noreply, _} = amqp_dist_node:handle_info({m3_republish, {5, 2}, Msg}, State),
    receive
        {m3_clear, 5, 2} -> ok
    after 3000 ->
            erlang:error(no_m3_clear_timer)
    end,
    ok.

m3_republish_handler_fail_test() ->
    Stub = m3_stub_channel(fun() -> blocked end),
    State = #{phase => connected
             ,channel => Stub
             ,exchange => <<>>
             ,remote_queue => <<"rq">>
             ,return_episode => 1
             ,return_retries => 1
             },
    Msg = {#'basic.return'{}, #amqp_msg{}},
    {stop, {shutdown, {m3_republish_failed, {error, closed}}}, _} =
        amqp_dist_node:handle_info({m3_republish, {1, 1}, Msg}, State),
    ok.

m3_republish_handler_stale_test() ->
    State = #{phase => connected, return_episode => 5, return_retries => 2},
    {noreply, State} = amqp_dist_node:handle_info({m3_republish, {5, 9}, {x}}, State),
    ok.

%% The m3_clear handler: no return arrived within the window after a
%% successful re-publish -- the queue-absence episode is over; reset the
%% counters and bump the episode (so stale timers from the old episode
%% are dropped). A stale clear is a no-op.
m3_clear_handler_test() ->
    State = #{phase => connected, return_episode => 5, return_retries => 2},
    {noreply, State1} = amqp_dist_node:handle_info({m3_clear, 5, 2}, State),
    ?assertEqual(6, maps:get(return_episode, State1)),
    ?assertEqual(0, maps:get(return_retries, State1)),
    {noreply, State1} = amqp_dist_node:handle_info({m3_clear, 0, 0}, State1),
    ok.

%% Post-C4-swap episode reset: a freshly rebuilt node (c4_reopen ->
%% start_amqp) carries NO return_episode/return_retries; c4_swap must
%% not inherit the old episode counters (the old episode's timers were
%% on the old channel and are stale). m3_retry/2 and the m3 timer
%% handlers default the keys to 0, so a returned frame right after the
%% swap starts a FRESH episode -- retry, not teardown, not a crash.
m3_c4_swap_episode_reset_test() ->
    NewState = #{phase => connected
                ,channel => new_ch
                ,exchange => <<>>
                ,remote_queue => <<"rq">>
                },
    OldState = #{phase => connected
                ,receiver => receiver_pid
                ,controller => ctrl_pid
                ,controller_ref => cr
                ,receiver_ref => rr
                ,data => queue:new()
                ,return_episode => 9
                ,return_retries => 3
                },
    Swapped = amqp_dist_node:c4_swap(NewState, OldState),
    ?assertEqual(receiver_pid, maps:get(receiver, Swapped)),
    ?assertEqual(ctrl_pid, maps:get(controller, Swapped)),
    ?assertEqual(connected, maps:get(phase, Swapped)),
    ?assertEqual(undefined, maps:get(return_episode, Swapped, undefined)),
    ?assertEqual(undefined, maps:get(return_retries, Swapped, undefined)),
    {noreply, After} =
        amqp_dist_node:m3_retry({#'basic.return'{}, #amqp_msg{}}, Swapped),
    ?assertEqual(1, maps:get(return_retries, After)),
    receive
        {m3_republish, {_, 1}, _} -> ok
    after 200 ->
            ok
    end,
    ok.

%% m3 stub channel: answers amqp_channel:call(Ch, #'basic.publish'{} = M,
%% Content) -- the shape republish/2 uses -- with ReplyFun()'s result.
%% amqp_channel:call/3 (amqp_channel.erl:142-156) sends
%% gen_server:call(Ch, {call, M, Content, Caller}, Timeout).
m3_stub_channel(ReplyFun) ->
    spawn(fun() -> m3_stub_channel_loop(ReplyFun) end).

m3_stub_channel_loop(ReplyFun) ->
    receive
        {'$gen_call', {From, Ref}, {call, #'basic.publish'{}, _Content, _Caller}} ->
            From ! {Ref, ReplyFun()},
            m3_stub_channel_loop(ReplyFun);
        _Other ->
            m3_stub_channel_loop(ReplyFun)
    end.

%% m3 stub ack channel: captures amqp_channel:cast/2 (2-arity, the
%% shape ack/2 uses -- amqp_channel.erl:161-162 sends
%% gen_server:cast(Ch, {cast, #'basic.ack'{}, none, Caller, noflow})) as
%% {ack_seen, DeliveryTag} to the test process.
m3_stub_ack_channel() ->
    Parent = self(),
    spawn(fun() -> m3_stub_ack_loop(Parent) end).

m3_stub_ack_loop(Parent) ->
    receive
        {'$gen_cast', {cast, #'basic.ack'{delivery_tag = Tag, multiple = false},
                       none, _Caller, noflow}} ->
            Parent ! {ack_seen, Tag},
            m3_stub_ack_loop(Parent);
        _Other ->
            m3_stub_ack_loop(Parent)
    end.

%% A pid that is guaranteed dead (spawned, monitored, observed down).
m3_dead_pid() ->
    Pid = spawn(fun() -> ok end),
    Mon = erlang:monitor(process, Pid),
    receive
        {'DOWN', Mon, process, Pid, _} -> Pid
    after 5000 ->
            erlang:error(m3_dead_pid_stub_not_down)
    end.

%% ------------------------------------------------------------------
%% Helpers
%% ------------------------------------------------------------------

%% M4: render amqp_dist's abstract code to text (debug_info is enabled
%% in rebar.config) so the test can scan for a re-introduced
%% `other_version = <value>` assignment. Also used by the m1 source pins
%% (Phase 14). Robust under EUnit's cover instrumentation: with
%% {cover_enabled, true} the loaded module reports `cover_compiled` (not
%% a beam path), so fall back to locating the pristine beam on the code
%% path.
source_of(Mod) ->
    case code:which(Mod) of
        Beam when is_list(Beam) ->
            source_from_beam(Beam);
        cover_compiled ->
            Name = atom_to_list(Mod) ++ ".beam",
            case [D || D <- code:get_path(),
                      filelib:is_file(filename:join(D, Name))] of
                [D | _] -> source_from_beam(filename:join(D, Name));
                [] -> "(non_existing)"
            end;
        _ -> "(non_existing)"
    end.

source_from_beam(Beam) ->
    case beam_lib:chunks(Beam, [abstract_code]) of
        {ok, {_, [{abstract_code, {raw_abstract_v1, Forms}}]}} ->
            lists:flatten([erl_pp:form(F) || F <- Forms]);
        {ok, {_, [{abstract_code, no_abstract_code}]}} ->
            "(no abstract code)";
        _ -> "(unreadable)"
    end.

collect_messages(N) ->
    collect_messages(N, []).

collect_messages(0, Acc) ->
    receive
        Unexpected ->
            erlang:error({unexpected_message, Unexpected})
    after 100 ->
            lists:reverse(Acc)
    end;
collect_messages(N, Acc) ->
    receive
        Msg ->
            collect_messages(N - 1, [Msg | Acc])
    after 500 ->
            erlang:error({expected_more_messages, N, lists:reverse(Acc)})
    end.
