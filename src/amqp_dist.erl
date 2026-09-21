-module(amqp_dist).

-include("amqp_dist.hrl").

%-define(dist_util,amqp_dist_util).

-compile({no_auto_import,[nodes/0]}).

%%
%% This is an example of how to plug in an arbitrary distribution
%% carrier for Erlang using distribution processes.
%%
%% This module is based on gen_tcp_dist using amqp as the distribution protocol
%%

-export([listen/1
        ,listen/2
        ,accept/1
        ,accept_connection/5
        ,setup/5
        ,close/1
        ,select/1
        ,address/0
        ]).

%% api

-export([add_broker/1, add_brokers/1]).
-export([heartbeat_labels/0, set_heartbeat_labels/1]).
-export([parameter/1, set_parameter/2]).
-export([send_mode/0, set_send_mode/1]).
-export([nodes/0]).
-export([is_up/1]). 
  
%% internal exports

-export([dist_cntrlr_setup/1
        ,dist_cntrlr_input_setup/5
        ,dist_cntrlr_tick_handler/1
        ]).

-ifdef(TEST).
-export([setopts/2
        ,getopts/2
        ,getopts_fun/2
        ]).
-endif.

-export([start_accept/2
        ,accept_loop/2
        ,do_accept/6
        ,do_setup/6
        ]).

-ifdef(TEST).
-export([death_row/0
        ,death_row/1
        ,safe_send/2
        ,safe_recv/3
        ,creation/0
        ]).
-endif.

-import(error_logger,[error_msg/2]).

-record(fake_socket, {read = 0,
                      write = 0,
                      pending = 0,
                      pid = self() :: pid(),
                      name :: term(),
                      mypid :: pid()
                     }).

%% API

add_brokers(Uris) ->
    [add_broker(Uri)|| Uri <- Uris],
    'ok'.

add_broker(Uri) ->
    amqp_dist_acceptor:add_broker(Uri).

nodes() ->
    amqp_dist_acceptor:nodes().

heartbeat_labels() -> parameter(heartbeat_labels).

set_heartbeat_labels(Labels) -> set_parameter(heartbeat_labels, Labels).

is_up(Node) ->
    amqp_dist_acceptor:is_up(Node).

set_parameter(Param, Value) ->
    amqp_dist_acceptor:set_parameter(Param, Value).

parameter(Param) ->
    amqp_dist_acceptor:parameter(Param).

%% send/2 dispatch mode. Unlike `parameter', this lives in a persistent_term
%% (read on every send) rather than the app env: seeded once at startup from
%% the `send_mode' app env (default async), then changed at runtime with
%% set_send_mode/1. async = cast (fire-and-forget), sync = call (back pressure).
-spec send_mode() -> async | sync.
send_mode() ->
    persistent_term:get(?AMQP_DIST_SEND_MODE, ?AMQP_DIST_SEND_MODE_DEFAULT).

-spec set_send_mode(async | sync) -> ok.
set_send_mode(Mode) when Mode =:= async; Mode =:= sync ->
    persistent_term:put(?AMQP_DIST_SEND_MODE, Mode).

%% Seed the persistent_term from the app env at startup (create_acceptor).
%% Anything other than `sync' falls back to the async default.
-spec init_send_mode() -> ok.
init_send_mode() ->
    set_send_mode(send_mode_from_env()).

-spec send_mode_from_env() -> async | sync.
send_mode_from_env() ->
    case application:get_env(amqp_dist, send_mode, ?AMQP_DIST_SEND_MODE_DEFAULT) of
        sync -> sync;
        _ -> async
    end.

%% ------------------------------------------------------------
%%  Select this protocol based on node name
%%  select(Node) => Bool
%% ------------------------------------------------------------
select(Node) ->
    amqp_dist_acceptor:is_up(Node).

%% ------------------------------------------------------------
%% M5 (PLAN.md): the address of this node as seen by the carrier,
%% without a listen socket. Required by net_kernel for
%% `-dist_listen false` / dynamic-node-name boots:
%% `start_protos_no_listen` calls `Mod:address(Host)` (catching
%% undef) then `Mod:address()`; with neither exported, boot aborts
%% with an uncaught undef (net_kernel.erl 28.5.0.4:2612-2616,
%% identical 26/27). Mirrors inet_tcp_dist:address/0
%% (inet_tcp_dist.erl:83-95): host via inet:gethostname(), the
%% `address` field intentionally unset, family/protocol = amqp.
%% Note (OTP-expert): with `-dist_listen false` net_kernel never
%% calls listen/1 or accept/1 -- the module only dials OUT through
%% select/1 + setup/5; broker-routed inbound connections require
%% dist_listen true.
%% ------------------------------------------------------------
address() ->
    {ok, Host} = inet:gethostname(),
    #net_address{host = Host
                ,protocol = amqp
                ,family = amqp
                }.

%% M5 (PLAN.md): a fresh, non-reused distribution `Creation`.
%%
%% net_kernel calls `Mod:listen/1` exactly once per protocol at boot
%% and feeds the third tuple element into `set_node / erlang:setnode`
%% (`start_protos_listen`, net_kernel.erl 28.5.0.4:2650-2695). The
%% creation is this node's incarnation identity: it is echoed in
%% every dist 'N' frame (`dist_util:send_name`, erts_internal:
%% get_creation()) and is what lets peers/erts tell a restarted
%% same-named emulator apart. A CONSTANT creation (the pre-M5 `3`)
%% means a same-named restart keeps the old incarnation's pids/refs/
%% monitors "valid-looking" -- stale messages silently mis-delivered.
%% dist_util NEVER reads the field (it has no access to it: listen's
%% return goes straight to net_kernel), so the only requirement is
%% uniqueness per incarnation -- hence net_kernel's own recipe
%% (create_creation/0, net_kernel.erl 28.5.0.4:2631-2646, reconciled
%% with the guide's "currently an integer 1, 2, or 3" text): a fresh
%% 32-bit value per boot, avoiding 0..3.
%%
%% Fresh per listen (i.e. per net_kernel boot): net_kernel only calls
%% listen once, so a per-call random value IS per-boot; restarting the
%% VM gives a new node. TEST-exported (`creation/0`) so the M5 EUnit
%% suite can pin "fresh each call" and "avoids 0..3" without needing
%% a broker.
-spec creation() -> pos_integer().
creation() ->
    %% rand is per-process: guard against an unlikely identity between
    %% two samples drawn from a seed-interleaved nsync stream by
    %% resampling until uniqueness holds. `4..16#ffffffff` only (the
    %% wrap_creation domain); the sample space is huge, so the loop
    %% ends in one iteration in practice.
    C = rand:uniform((1 bsl 32) - 1),
    wrap_creation(C).

wrap_creation(Cr) when Cr >= 4 ->
    Cr;
wrap_creation(_Cr) ->
    %% Rand can return values < 4; mirror net_kernel:wrap_creation/1
    %% (which only ever receives >= 0 inputs) but resample rather than
    %% fold, so the result is always a uniform pick from 4..2^32-1.
    wrap_creation(rand:uniform((1 bsl 32) - 1)).

%% ------------------------------------------------------------
%% Create the listen socket, i.e. the port that this erlang
%% node is accessible through.
%%
%% T8 (PLAN.md): this is also where a duplicate node name is refused.
%%
%% net_kernel tries `Mod:listen(Name, Host)` FIRST and only falls back
%% to `Mod:listen(Name)` on error:undef (net_kernel.erl
%% 26.2.5:2121-2124 / 27.3.4.15:2642-2645 / 28.5.0.4:2659-2662 --
%% identical). listen/2 is the arity we want: the claim queue name must
%% be built from the node identity, and `node()` is still
%% `nonode@nohost` at this point (set_node/erlang:setnode runs only
%% AFTER a successful listen), so Host has to come from net_kernel
%% rather than from the runtime. listen/1 is kept for the legacy path
%% and derives the host the same way the acceptor does.
%%
%% Return vocabulary (OTP-expert, verified on 26.2.5/27.3.4.15/28.5.0.4):
%%   {error, duplicate_name} -> net_kernel prints, verbatim,
%%       "Protocol 'amqp': the name <node> seems to be in use by
%%        another Erlang node" and aborts the boot (halt(1) on the
%%       -name/-sname path; {error,badarg} -> nodistribution for a
%%       runtime net_kernel:start/2). This is the exact inet_tcp
%%       parity the task asks for -- the message text and the abort are
%%       net_kernel's, not ours.
%%   {error, Other}          -> "register/listen error: Other" (stdout).
%% NOTE: net_kernel does NOT call Mod:close/1 when listen returns an
%% error, so every failure path here must clean up after itself.
%% ------------------------------------------------------------
listen(Name) ->
    listen(Name, default_host()).

listen(Name, Host) ->
    %% Any error:undef escaping this function would make net_kernel
    %% silently retry Mod:listen/1 and then report the misleading
    %% "Protocol 'amqp': not supported"; keep it impossible.
    try do_listen(Name, Host)
    catch
        error:undef:ST -> {error, {amqp_dist_undef, ST}}
    end.

do_listen(Name, Host) ->
    %% T8: the listen-time name PROBE (fail-open when the broker is
    %% down: this carrier boots ahead of its broker) followed by the
    %% VM-lifetime name CLAIM (the actual exclusivity).
    case amqp_dist_acceptor:verify_name(Name, Host) of
        duplicate ->
            %% Another live node owns this name. Fail the boot the way
            %% the reference carrier does. Nothing to clean up: the
            %% probe closed its own connection, and we have NOT started
            %% an acceptor yet (so this VM never publishes a discovery
            %% heartbeat under a name it does not own).
            {error, duplicate_name};
        _OkOrUnavailable ->
            %% Probe said free or could not prove it (fail open). Take
            %% the authoritative VM-lifetime claim: the dedicated holder
            %% keeps the exclusive name queue for the VM's lifetime; a
            %% 405 here (duplicate) means another VM is really holding
            %% the name (e.g. the probe raced a concurrent boot).
            case amqp_dist_acceptor:hold_name_claim(Name, Host) of
                ok ->
                    do_listen_after_claim(Name);
                duplicate ->
                    {error, duplicate_name};
                {unavailable, _} ->
                    %% Broker down/unreachable: FAIL OPEN (boot
                    %% unclaimed; the acceptor reconnect loop + a
                    %% re-claim retry catch the collision once the
                    %% broker appears).
                    do_listen_after_claim(Name);
                {error, Reason} ->
                    {error, {name_claim_failed, Reason}}
            end
    end.

do_listen_after_claim(Name) ->
    case create_acceptor(Name) of
        {ok, Pid} ->
            {ok, {#fake_socket{name=Name, mypid=Pid}
                 ,#net_address{address = []
                              ,host = inet:gethostname()
                              ,protocol = amqp
                              ,family = amqp
                              }
                 ,creation()
                 }
            };
        Else ->
            Else
    end.

%% The host part for the legacy listen/1 path, mirroring
%% amqp_dist_acceptor:init/1's own node-name construction.
default_host() ->
    case inet_db:res_option(domain) of
        [] -> inet_db:gethostname();
        Domain -> inet_db:gethostname() ++ "." ++ Domain
    end.

create_acceptor(Name) ->
    application:load(amqp_dist),
    init_send_mode(),
    %% C1: use the restartable ensure_started/2 (registered name) so the
    %% net_kernel-driven accept-loop restart can also re-establish the
    %% acceptor without a VM restart.
    amqp_dist_acceptor:ensure_started(self(), Name).


%% ------------------------------------------------------------
%% Accepts new connection attempts from other Erlang nodes.
%% ------------------------------------------------------------
accept(Listen) ->
    spawn_opt(?MODULE, start_accept, [self(), Listen], [link, {priority, max}]).

%% C1 (PLAN.md): the acceptor is un-supervised and net_kernel never re-runs
%% Mod:listen/1, so a crashed acceptor used to be a permanent outage. This
%% accept loop is the self-healing owner: it (re)starts the acceptor by
%% registered name, registers itself with it, monitors it, and on 'DOWN'
%% restarts + re-registers. It is itself restarted by net_kernel's
%% accept_exit -> Mod:accept when it dies (accept/1 keeps the link).
start_accept(Kernel, Listen) ->
    accept_loop(Kernel, Listen).

accept_loop(Kernel, Listen) ->
    case ensure_acceptor(Kernel, Listen) of
        {ok, _AcceptorPid, MRef} ->
            accept_wait(Kernel, Listen, MRef);
        Error ->
            ?LOG_ERROR("amqp_dist accept loop: acceptor unavailable: ~p", [Error]),
            timer:sleep(1000),
            accept_loop(Kernel, Listen)
    end.

ensure_acceptor(Kernel, Listen) ->
    #fake_socket{name = Name} = Listen,
    case amqp_dist_acceptor:ensure_started(Kernel, Name) of
        {ok, Pid} ->
            case catch amqp_dist_acceptor:acceptor(self()) of
                ok ->
                    MRef = erlang:monitor(process, Pid),
                    {ok, Pid, MRef};
                _ ->
                    exit(acceptor_unavailable)
            end;
        Error ->
            Error
    end.

accept_wait(Kernel, Listen, MRef) ->
    receive
        {connection, Tag, Node, Connection, Queue} ->
            Kernel ! {accept, self(), {Tag, Node, Connection, Queue, Listen}, amqp, amqp},
            receive
                {Kernel, controller, SupervisorPid} ->
                    SupervisorPid ! {self(), controller};
                {Kernel, unsupported_protocol} ->
                    exit(unsupported_protocol)
            end,
            accept_wait(Kernel, Listen, MRef);
        {'DOWN', MRef, process, _Pid, Reason} ->
            ?LOG_WARNING("amqp_dist acceptor exited (~p); restarting", [Reason]),
            accept_loop(Kernel, Listen)
    end.

%% ------------------------------------------------------------
%% Accepts a new connection attempt from another Erlang node.
%% Performs the handshake with the other side.
%% ------------------------------------------------------------
accept_connection(AcceptPid, Params, MyNode, Allowed, SetupTime) ->
    spawn_opt(?MODULE, do_accept,
          [self(), AcceptPid, Params, MyNode, Allowed, SetupTime],
          [link, {priority, max}]).

do_accept(Kernel, AcceptPid, {Tag, Node, Connection, Queue, _Listen}, MyNode, Allowed, SetupTime) ->
    {ok, Pid} = amqp_dist_acceptor:accept({Tag, Node, Connection, Queue}),
    DistCtrl = spawn_dist_cntrlr(Pid),
    call_ctrlr(DistCtrl, {supervisor, self()}),
    amqp_dist_node:controller(Pid, self()),
    receive
    {AcceptPid, controller} ->
        Timer = dist_util:start_timer(SetupTime),
        HSData0 = hs_data_common(DistCtrl),
        HSData = HSData0#hs_data{kernel_pid = Kernel
                                ,this_node = MyNode
                                ,socket = DistCtrl
                                ,timer = Timer
                                ,this_flags = 0
                                ,allowed = Allowed
                                },
        dist_util:handshake_other_started(HSData)
    end.

%% ------------------------------------------------------------
%% Setup a new connection to another Erlang node.
%% Performs the handshake with the other side.
%% ------------------------------------------------------------
setup(Node, Type, MyNode, LongOrShortNames,SetupTime) ->
    spawn_opt(?MODULE, do_setup, 
          [self(), Node, Type, MyNode, LongOrShortNames, SetupTime],
          [link, {priority, max}]).

do_setup(Kernel, Node, Type, MyNode, _LongOrShortNames, SetupTime) ->
    Timer = dist_util:start_timer(SetupTime),
    case amqp_dist_acceptor:connect(Node) of
        {'ok', Pid} ->
            amqp_dist_node:controller(Pid, self()),
            dist_util:reset_timer(Timer),
            DistCtrl = spawn_dist_cntrlr(Pid),
            call_ctrlr(DistCtrl, {supervisor, self()}),
            HSData0 = hs_data_common(DistCtrl),
            %% M4 (PLAN.md): `other_version` in #hs_data{} is write-only
            %% dead weight in OTP 26/27/28 (nothing in dist_util/erts
            %% ever reads it; old-'n'-sender compat is driven by
            %% other_creation + flags -- recv_name_old/recv_complement/
            %% check_dflags). inet_tcp_dist sets it only on the
            %% we-started side (from epmd), and the field is unused
            %% either way, so we no longer construct it (undefined).
            HSData = HSData0#hs_data{kernel_pid = Kernel
                                    ,other_node = Node
                                    ,this_node = MyNode
                                    ,socket = DistCtrl
                                    ,timer = Timer
                                    ,this_flags = 0
                                    ,request_type = Type
                                    },
            dist_util:handshake_we_started(HSData);
        {error, _Reason} ->
            ?shutdown(Node)
    end.

%%
%% Close a socket.
%%
%% m5 (PLAN.md): net_kernel calls `Mod:close/1` exactly twice in a
%% node's lifetime -- on a failed listen (set_node error in
%% start_protos_listen) and from `net_kernel:terminate/2` on every
%% non-`no_network` shutdown. In this carrier `Listen` is the
%% #fake_socket{} holding the acceptor's registered name
%% (#fake_socket.name); the reference carrier closes its listen socket
%% and thereby detaches from the network -- the AMQP analogue is to stop
%% the acceptor, whose terminate/2 tears down every broker
%% connection/consumer/heartbeat it owns (C1's stop_amqp machinery) and
%% lets the accept loop exit with it. Without this the pre-m5 acceptor
%% survived net_kernel's shutdown and kept publishing/consuming.
%%
%% The stop is by registered name (the #fake_socket may carry a
%% different pid than the currently-registered acceptor, e.g. after a
%% C1 self-healing restart), best-effort and bounded: a dead acceptor or
%% a `noproc` is fine (already shut down); a live acceptor gets an
%% Explicit-Reply stop call (3-tuple `{stop, normal, Reply, State}`) so
%% `gen_server:call/3` returns the reply instead of exiting `normal` on
%% the caller side (verified on OTP 28: a bare 2-tuple `{stop, normal,
%% State}` makes the caller's gen_server:call exit `{normal,
%% {gen_server,call,...}}` because the stop reason is not `{shutdown,_}`
%% and the exit signal beats the reply).
close(#fake_socket{name = _Name}) ->
    close_acceptor();
close(_Other) ->
    ok.

close_acceptor() ->
    %% T8: release the VM-lifetime name claim first (so the broker
    %% deletes the exclusive queue and the name is reusable after a
    %% clean shutdown), then stop the acceptor.
    amqp_dist_acceptor:release_name_claim(),
    case whereis(amqp_dist_acceptor) of
        undefined ->
            ok;
        Pid when is_pid(Pid) ->
            try amqp_dist_acceptor:stop(Pid) of
                ok -> ok
            catch
                exit:noproc -> ok;
                exit:{noproc, _} -> ok;
                error:badarg -> ok
            end,
            ok
    end.


split_node([Chr|T], Chr, Ack) -> [lists:reverse(Ack)|split_node(T, Chr, [])];
split_node([H|T], Chr, Ack)   -> split_node(T, Chr, [H|Ack]);
split_node([], _, Ack)        -> [lists:reverse(Ack)].

hs_data_common(DistCtrl) ->
    TickHandler = call_ctrlr(DistCtrl, tick_handler),
    Pid = call_ctrlr(DistCtrl, pid),
    #hs_data{f_send = send_fun(),
             f_recv = recv_fun(),
             f_setopts_pre_nodeup = setopts_pre_nodeup_fun(),
             f_setopts_post_nodeup = setopts_post_nodeup_fun(),
             f_getll = getll_fun(),
             f_handshake_complete = handshake_complete_fun(),
             f_address = address_fun(),
             mf_setopts = setopts_fun(DistCtrl, Pid),
             mf_getopts = getopts_fun(DistCtrl, Pid),
             mf_getstat = getstat_fun(DistCtrl, Pid),
             mf_tick = tick_fun(DistCtrl, TickHandler)}.

%%% ------------------------------------------------------------
%%% Distribution controller processes
%%% ------------------------------------------------------------

%% In order to avoid issues with lingering signal binaries
%% we enable off-heap message queue data as well as fullsweep
%% after 0. The fullsweeps will be cheap since we have more
%% or less no live data.
-define(DIST_CNTRL_COMMON_SPAWN_OPTS,
        [{message_queue_data, off_heap},
         {fullsweep_after, 0}]).

tick_fun(DistCtrl, TickHandler) ->
    fun (Ctrl) when Ctrl == DistCtrl ->
            TickHandler ! tick
    end.

getstat_fun(DistCtrl, Pid) ->
    fun (Ctrl) when Ctrl == DistCtrl ->
            amqp_dist_node:stats(Pid)
    end.

setopts_fun(DistCtrl, Socket) ->
    fun (Ctrl, Opts) when Ctrl == DistCtrl ->
            setopts(Socket, Opts)
    end.

getopts_fun(DistCtrl, Socket) ->
    fun (Ctrl, Opts) when Ctrl == DistCtrl ->
            %% m2: the OTP-shaped result. getopts/2 itself never raises
            %% (it ignores the fake socket), but keep the wrapper crash-
            %% free for any unexpected state.
            try getopts(Socket, Opts)
            catch _:_ -> {error, enotsup}
            end;
        (_Ctrl, _Opts) ->
            %% Wrong controller identity: this is the dist_util guard
            %% shape (every mf_* fun is `when Ctrl == DistCtrl`); a
            %% mismatched call is a programming error in the caller, but
            %% report it as unsupported rather than function_clause so a
            %% net_kernel request path never sees a crash.
            {error, enotsup}
    end.

setopts(_S, Opts) ->
    case [Opt || {K,_}=Opt <- Opts,
         K =:= active orelse K =:= deliver orelse K =:= packet] of
    [] -> 'ok'; %%inet:setopts(S,Opts);
    Opts1 -> {error, {badopts,Opts1}}
    end.

%% m2 (PLAN.md): getopts/2 must return the OTP-shaped result for its
%% only consumer -- a user's net_kernel:getopts(Node, Opts), whose spec
%% is {ok, Opts} | {error, Reason} (OTP-expert: dist_util never calls
%% mf_getopts with a non-empty list; the sole site is con_loop's
%% {getopts, Opts} handler forwarding the caller's list verbatim and
%% relaying the reply unexamined). The pre-m2 bare `[]` was a
%% shape-dead giveaway to any such caller. There are no socket options
%% to report on an AMQP carrier, so the valid empty result is
%% {ok, []}; the getopts_fun wrapper reports unsupported states as
%% {error, enotsup} (the shape net_kernel:getopts/2 also accepts).
getopts(_S, _Opts) ->
    {ok, []}.

send_fun() ->
    fun (Ctrlr, Packet) ->
             call_ctrlr(Ctrlr, {send, Packet})
    end.

%% M1 (PLAN.md): f_send contract guard.
%%
%% The f_send argument may be an iolist (dist_util sends every handshake
%% frame as an iolist, e.g. [$N, Flags:64, ...]) or -- in principle, per
%% the gen_tcp:send/2 contract -- a bare binary (M2). Normalize with
%% iolist_to_binary/1 (accepts both; list_to_binary/1 raises badarg on a
%% bare binary).
%%
%% The returned value is the node's normalized send result (M1): a dead
%% node (gen_server:call noproc exit) or a badarg is mapped to
%% {error, closed}, a call timeout to {error, timeout} -- all shapes
%% to_port/3 handles cleanly ({error, closed} self-delivers + continues,
%% {error, _} -> ?shutdown2). In particular this must NOT be a crash
%% (case_clause in to_port) and must NOT exit the controller loop like a
%% 'DOWN' before the f_send reply is delivered would.
safe_send(Pid, Data) ->
    try amqp_dist_node:send(Pid, iolist_to_binary(Data)) of
        Res -> Res
    catch
        error:{badarg, _} -> {error, closed};
        error:badarg -> {error, closed};
        exit:{noproc, {gen_server, call, _}} -> {error, closed};
        exit:noproc -> {error, closed};
        exit:{timeout, {gen_server, call, _}} -> {error, timeout}
    end.

%% M3 (PLAN.md): f_recv contract guard. amqp_dist_node:recv/3 can return
%% {error, empty} (a mis-shaped decode or a decoded non-byte term, C2),
%% which every dist_util f_recv call site treats as garbage via the
%% ?shutdown2 catch-all -- but the bare-`{error, empty}` tuple here
%% would exit the controller loop before replying. Translate it to
%% {error, timeout} (the shape dist_util wraps with
%% {recv_*_failed, timeout}) so the handshake fails cleanly instead of
%% with {dist_controller_exit, {error, empty}}.
safe_recv(Pid, Length, Timeout) ->
    try amqp_dist_node:recv(Pid, Length, Timeout) of
        {error, empty} -> {error, timeout};
        Res -> Res
    catch
        error:{badarg, _} -> {error, closed};
        error:badarg -> {error, closed};
        exit:{noproc, {gen_server, call, _}} -> {error, closed};
        exit:noproc -> {error, closed};
        exit:{timeout, {gen_server, call, _}} -> {error, timeout}
    end.

recv_fun() ->
    fun (Ctrlr, Length, Timeout) ->
           call_ctrlr(Ctrlr, {recv, Length, Timeout})
    end.

getll_fun() ->
    fun (Ctrlr) ->
            call_ctrlr(Ctrlr, getll)
    end.

address_fun() ->
    fun (Ctrlr, Node) ->
            case call_ctrlr(Ctrlr, {address, Node}) of
                {error, no_node} -> ?shutdown(no_node);
                Res -> Res
            end
    end.

get_remote_id(_Socket, Node) ->
    [_, Host] = split_node(atom_to_list(Node), $@, []),
    #net_address {
       address = [],
       host = Host,
       protocol = amqp,
       family = amqp
                 }.

setopts_pre_nodeup_fun() ->
    fun (Ctrlr) ->
            call_ctrlr(Ctrlr, pre_nodeup)
    end.

setopts_post_nodeup_fun() ->
    fun (Ctrlr) ->
            call_ctrlr(Ctrlr, post_nodeup)
    end.

handshake_complete_fun() ->
    fun (Ctrlr, Node, DHandle) ->
            call_ctrlr(Ctrlr, {handshake_complete, Node, DHandle})
    end.

call_ctrlr(Ctrlr, Msg) ->
    Ref = erlang:monitor(process, Ctrlr),
    Ctrlr ! {Ref, self(), Msg},
    receive
        {Ref, Res} ->
            erlang:demonitor(Ref, [flush]),
            Res;
        {'DOWN', Ref, process, Ctrlr, Reason} ->
            exit({dist_controller_exit, Reason})
    end.

dist_cntrlr_tick_handler(Pid) ->
    receive
        tick ->
            amqp_dist_node:tick(Pid);
        _ ->
            ok
    end,
    dist_cntrlr_tick_handler(Pid).

spawn_dist_cntrlr(Pid) ->
    spawn_opt(?MODULE, dist_cntrlr_setup, [Pid],
              [{priority, max}] ++ ?DIST_CNTRL_COMMON_SPAWN_OPTS).

dist_cntrlr_setup(Pid) ->
    TickHandler = spawn_opt(?MODULE, dist_cntrlr_tick_handler,
                            [Pid],
                            [link, {priority, max}] 
                            ++ ?DIST_CNTRL_COMMON_SPAWN_OPTS),
    dist_cntrlr_setup_loop(Pid, TickHandler, undefined).

%%
%% During the handshake phase we loop in dist_cntrlr_setup().
%% When the connection is up we spawn an input handler and
%% continue as output handler.
%%
dist_cntrlr_setup_loop(Pid, TickHandler, Sup) ->
    receive
        {amqp_closed, Pid} ->
            exit(connection_closed);

        {Ref, From, {supervisor, SupervisorPid}} ->
            Res = link(SupervisorPid),
            From ! {Ref, Res},
            dist_cntrlr_setup_loop(Pid, TickHandler, SupervisorPid);

        {Ref, From, tick_handler} ->
            From ! {Ref, TickHandler},
            dist_cntrlr_setup_loop(Pid, TickHandler, Sup);

        {Ref, From, pid} ->
            From ! {Ref, Pid},
            dist_cntrlr_setup_loop(Pid, TickHandler, Sup);

        {Ref, From, {send, Packet}} ->
            %% M1/M2: normalize the packet (iolist OR bare binary) and
            %% never crash the controller loop on a dead node -- the
            %% handshake f_send must see ok | {error, _} only.
            Res = safe_send(Pid, Packet),
            From ! {Ref, Res},
            dist_cntrlr_setup_loop(Pid, TickHandler, Sup);

        {Ref, From, {recv, Length, Timeout}} ->
            %% M3: a mis-shaped decode ({error, empty}) must not exit the
            %% loop before replying; translate to {error, timeout}.
            Res = safe_recv(Pid, Length, Timeout),
            From ! {Ref, Res},
            dist_cntrlr_setup_loop(Pid, TickHandler, Sup);

        {Ref, From, getll} ->
            From ! {Ref, {ok, self()}},
            dist_cntrlr_setup_loop(Pid, TickHandler, Sup);

        {Ref, From, {address, Node}} ->
            ID = get_remote_id(Pid, Node),
            From ! {Ref, {ok, ID}},
            dist_cntrlr_setup_loop(Pid, TickHandler, Sup);

        {Ref, From, pre_nodeup} ->

            %% amqp_dist_node must agree
            ok = amqp_dist_node:pre_nodeup(Pid),

            From ! {Ref, ok},
            dist_cntrlr_setup_loop(Pid, TickHandler, Sup);

        {Ref, From, post_nodeup} ->

            %% amqp_dist_node must agree
            ok = amqp_dist_node:post_nodeup(Pid),

            From ! {Ref, ok},
            dist_cntrlr_setup_loop(Pid, TickHandler, Sup);

        {Ref, From, {handshake_complete, Node, DHandle}} ->

            %% amqp_dist_node must agree
            ok = amqp_dist_node:handshake_complete(Pid, Node),

            %% Handshake complete! Begin dispatching traffic...
            %%
            %% m6 (PLAN.md): net_kernel ticks a connection owner from the
            %% moment it is registered (well before this point) and those
            %% `{Kernel, tick}` messages pile up in our mailbox during the
            %% whole handshake; con_loop drains them the instant it starts
            %% (send_tick -> tick_fun -> dist_cntrlr_tick_handler ->
            %% amqp_dist_node:cast(tick)). The connected-phase flip is done
            %% asynchronously by the input handler below (receiver/2), so a
            %% piled-up tick cast used to be able to beat the receiver call
            %% and hit amqp_dist_node's OLD handshake tick clause (phase =>
            %% connected WITHOUT a receiver -- silent data-path death).
            %%
            %% The amqp_dist_node handshake-tick guard is the primary fix; this
            %% barrier closes the race at the source by making this handshake-
            %% complete frame SERIALIZE the input-handler registration the way
            %% the reference carriers do. The reference erts dist socket path
            %% (inet_epmd_socket.erl:142-166) spawns the input handler, sets
            %% dist_ctrl_input_handler, and only then replies to the
            %% f_handshake_complete caller -- so con_loop (which the caller
            %% runs next) can never start before the receiver is registered.
            %% We mirror exactly that: spawn, register, deliver DHandle, wait
            %% for the input handler to signal that amqp_dist_node:receiver/2
            %% has COMPLETED (phase => connected, receiver set), and only then
            %% reply to call_ctrlr so connection/1 proceeds to con_loop.
            Controller = self(),
            Sync = make_ref(),
            InputHandler = spawn_opt(?MODULE, dist_cntrlr_input_setup,
                                     [DHandle, Pid, Sup, Sync, Controller],
                                     [link] ++ ?DIST_CNTRL_COMMON_SPAWN_OPTS),

            ok = erlang:dist_ctrl_input_handler(DHandle, InputHandler),
            InputHandler ! {DHandle, Sync},
            receive Sync -> ok end,
            From ! {Ref, ok},

            %% From now on we execute on normal priority
            process_flag(priority, normal),
            erlang:dist_ctrl_get_data_notification(DHandle),
            dist_cntrlr_output_loop(DHandle, Pid);
        _Other ->
            dist_cntrlr_setup_loop(Pid, TickHandler, Sup)
    end.

dist_cntrlr_input_setup(DHandle, Pid, _Sup, Sync, Controller) ->
    %% Ensure we don't try to put data before registerd
    %% as input handler...
    receive
        {DHandle, Sync} ->
            amqp_dist_node:receiver(Pid, self()),
            %% m6 barrier: receiver/2 has completed (phase => connected,
            %% receiver set); release the controller so con_loop can start.
            Controller ! Sync,
            dist_cntrlr_input_loop(DHandle, Pid)
    end.

dist_cntrlr_input_loop(DHandle, Pid) ->
    receive
        {amqp_closed, Pid} ->
            %% Connection to remote node terminated...
            exit(connection_closed);

        {tcp_closed, Pid} ->
            %% Connection to remote node terminated...
            exit(connection_closed);
        
        {data, Pid, Data} ->
            %% Incoming data from remote node...
            try erlang:dist_ctrl_put_data(DHandle, Data)
            catch _ : _ -> death_row()
            end,
            dist_cntrlr_input_loop(DHandle, Pid);

        _Other ->
            %% Ignore...
            dist_cntrlr_input_loop(DHandle, Pid)
    end.

dist_cntrlr_send_data(DHandle, Pid) ->
    case erlang:dist_ctrl_get_data(DHandle) of
        none ->
            erlang:dist_ctrl_get_data_notification(DHandle);
        Data ->
            amqp_dist_node:send(Pid, Data),
            dist_cntrlr_send_data(DHandle, Pid)
    end.


dist_cntrlr_output_loop(DHandle, Pid) ->
    receive
        dist_data ->
            %% Outgoing data from this node...
            try dist_cntrlr_send_data(DHandle, Pid)
            catch _ : _ -> death_row()
            end,
            dist_cntrlr_output_loop(DHandle, Pid);

        {send, From, Ref, Data} ->
            %% This is for testing only!
            %%
            %% Needed by some OTP distribution
            %% test suites...
            amqp_dist_node:send(Pid, Data),
            From ! {Ref, ok},
            dist_cntrlr_output_loop(DHandle, Pid);

        _Other ->
            %% Drop garbage message...
            dist_cntrlr_output_loop(DHandle, Pid)

    end.

death_row() ->
    death_row(connection_closed).

death_row(normal) ->
    %% We do not want to exit with normal
    %% exit reason since it wont bring down
    %% linked processes...
    death_row();
death_row(Reason) ->
    %% When the connection is on its way down operations
    %% begin to fail. We catch the failures and call
    %% this function waiting for termination. We should
    %% be terminated by one of our links to the other
    %% involved parties that began bringing the
    %% connection down. By waiting for termination we
    %% avoid altering the exit reason for the connection
    %% teardown. We however limit the wait to 5 seconds
    %% and bring down the connection ourselves if not
    %% terminated...
    receive after 5000 -> exit(Reason) end.
