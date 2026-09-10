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
    ?assertEqual(<<"g20AAAADYWJj">>,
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
%% Helpers
%% ------------------------------------------------------------------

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
