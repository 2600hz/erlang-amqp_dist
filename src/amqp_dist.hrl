-ifndef(AMQP_DIST_HRL).

-include_lib("amqp_client/include/amqp_client.hrl").
-include_lib("kernel/include/logger.hrl").
-include_lib("kernel/include/net_address.hrl").
-include_lib("kernel/include/dist.hrl").
-include_lib("kernel/include/dist_util.hrl").

%% persistent_term key for the send/2 dispatch mode (async = gen_server:cast,
%% sync = gen_server:call). Read on the hot send path, so it lives in a
%% persistent_term rather than the app env `parameter' mechanism. Seeded from
%% the app env (send_mode, default async) at startup; changeable at runtime
%% via amqp_dist:set_send_mode/1.
-define(AMQP_DIST_SEND_MODE, {amqp_dist, send_mode}).
-define(AMQP_DIST_SEND_MODE_DEFAULT, async).

-define(AMQP_DIST_HRL, true).

%% C2 (PLAN.md): decode boundary. `binary_to_term(Term, [safe])` still
%% allocates proportional to the decoded payload (it only forbids atom/
%% fun/ref/export-entry *creation*), and broker frame_max is a per-frame
%% AMQP limit, NOT a message-size bound (bodies are reassembled across
%% frames). So the carrier enforces its own maximum decoded-payload size;
%% `max_payload_size` env overrides (default 64 MiB). m7: this macro is
%% the default used by amqp_dist_acceptor:default_value/1; the `.app.src`
%% env ships the same literal (m7 EUnit asserts the agreement).
-define(AMQP_DIST_MAX_PAYLOAD_DEFAULT, 67108864).
-endif.
