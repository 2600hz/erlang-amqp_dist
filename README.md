# amqp_dist — Erlang distribution over AMQP

`amqp_dist` is an [alternative Erlang distribution
carrier](https://www.erlang.org/doc/apps/erts/alt_dist.html): it replaces
the default EPMD/TCP transport for inter-node messages with an AMQP broker
(RabbitMQ or any AMQP 0-9-1 broker). Instead of nodes dialing each other
directly, every node connects to the broker, announces itself, and exchanges
distribution traffic through broker queues — with the Erlang distribution
handshake and cookie authentication still enforced by OTP.

## Why AMQP

- **No epmd.** The default transport relies on the OS-level `epmd` daemon for
  name registration and lookup. With AMQP the broker is the registry, which
  fits container/Kubernetes deployments that want one process per container.
- **The broker is usually already there.** If a cluster already runs
  RabbitMQ, using it for distribution adds no new infrastructure or trust
  domain — the broker becomes the single place to observe inter-node
  communication.
- **Security posture.** A broker can terminate TLS from the first byte, and
  access control can be applied at the AMQP layer (vhosts, users, ACLs)
  before anything crosses a wire.
- **Routing flexibility.** Node discovery and delivery are plain AMQP
  exchanges, queues, and bindings, so routing and observability are
  customizable rather than fixed IP/port semantics.

## How it works

- **Node discovery.** On startup each node declares an exclusive queue bound
  to the `amq.headers` exchange and publishes periodic heartbeat messages
  matched by header bindings. Seeing a heartbeat for an unknown peer triggers
  `net_kernel:connect_node/1`.
- **Per-node channels.** Once two nodes connect, the Erlang distribution
  handshake (`dist_util`) runs over a per-node `amqp_dist_node` gen_server.
  Controllers call `dist_ctrl_get_data` and publish the resulting dist frames
  to the peer's queue; inbound frames are delivered to the input handler.
- **Wire format.** Each AMQP message carries exactly one complete dist frame,
  encoded as raw external term format (`term_to_binary/1`) and decoded with
  `binary_to_term(Bin, [safe])` under a configurable `max_payload_size` cap.
  Handshake frames are flat byte lists, matching what `dist_util` expects.

The cookie set with `-setcookie` is still required: the OTP distribution
challenge/response runs on the accepting side before any connection is
established.

## Requirements

- Erlang/OTP **26, 27, or 28** (the project targets `require_otp_vsn, "26"`)
- `rebar3` (a working copy is vendored as `./rebar3`)
- A reachable AMQP broker, e.g. RabbitMQ on `localhost:5672` with default
  `guest/guest` credentials
- `amqp_client` 4.2.1, pulled in automatically by rebar3

## Building

```sh
./rebar3 compile
# or, with a system rebar3:
rebar3 compile
```

Because OTP ≥ 28 writes a new atom-encoding chunk that older OTP runtimes
cannot load, `_build/` is **not portable across OTP majors**. The project
ships one rebar3 profile per major, each with its own `_build/<profile>`:

```sh
PATH=/path/to/otp/26.2.5/bin:$PATH rebar3 as otp26 compile
PATH=/path/to/otp/27.3.4.15/bin:$PATH rebar3 as otp27 compile
PATH=/path/to/otp/28.5.0.4/bin:$PATH rebar3 as otp28 compile
```

## Running a node

Set the broker URIs in `config/sys.config`:

```erlang
[{amqp_dist, [
    {connections, [
        "amqp://guest:guest@localhost:5672"
    ]}
]}].
```

Then boot a node with `-proto_dist amqp` (and `-no_epmd`, since there is no
epmd to use):

```sh
erl -pa _build/default/lib/*/ebin \
    -proto_dist amqp -no_epmd \
    -name node-01@your.host.com \
    -setcookie change_me \
    -config ./config/sys.config
```

Start two or more nodes; after a few seconds `erlang:nodes().` in any shell
should list the peers, and `rpc`/message passing works as usual.

> `-name` (short or long) is required, and the same distribution cookie must
> be used on every node. `amqp_dist` must be on the code path (`-pa`) before
> distribution starts, per the alt_dist contract.

### `-dist_listen false` / outbound-only nodes

`amqp_dist` is also usable in outbound-only mode with `-dist_listen false`
(see the `_dist` callback `address/0`). Inbound broker-routed connections
require `dist_listen true`; the two flags are independent of hidden-node
status.

## Configuration

These keys are read from the `amqp_dist` application env. Defaults shown are
the single source of truth (`amqp_dist_acceptor:default_value/1`); the
`.app.src` env ships the same literals.

| Key | Default | Purpose |
|-----|---------|---------|
| `connections` | `[]` | List of broker URIs `"amqp://user:pass@host:port"` or `{Label, Uri}` pairs. Empty falls back to `amqp://guest:guest@localhost:5672`. |
| `heartbeat_period_ms` | `45000` | Discovery heartbeat interval. |
| `heartbeat_timeout_ms` | `60000` | Time before a silent peer is considered expired. |
| `connection_timeout_ms` | `10000` | AMQP connection setup timeout. |
| `pause_before_reconnect_ms` | `15000` | Broker reconnect pause. |
| `server_call_timeout_ms` | `750` | Timeout for AMQP channel calls. |
| `send_mode` | `async` | `async` (fire-and-forget cast) or `sync` (back-pressured call) dispatch of data-plane frames. Handshake sends are always synchronous. |
| `name_claim_timeout_ms` | `5000` | Deadline for the boot-time node-name claim on the broker. |
| `max_payload_size` | `67108864` | Maximum decoded dist-frame size (bytes); enforced before decode. |
| `auto_connect_nodes` | `true` | Auto-connect to discovered peers. |
| `heartbeat_labels` | `undefined` | Optional extra headers published on discovery heartbeats. |
| `min/max_uptime_on_reconnect_sec`, `min/max_downtime_on_reconnect_sec`, `uptime_factor`, `downtime_factor` | `20`/`120`, `20`/`120`, `1.5`, `1.5` | Backoff throttling for reconnect after a broker outage. |

Keys not listed (e.g. `log_publishing_ping_to_label`) have sane defaults and
are documented in the module source.

## Runtime API

| Function | Description |
|----------|-------------|
| `amqp_dist:add_broker(Uri)` / `add_brokers(Uris)` | Add a broker (or `{Label, Uri}`) at runtime, e.g. `amqp_dist:add_broker("guest:guest@rabbitmq").` |
| `amqp_dist:nodes()` | Nodes currently known to the acceptor. |
| `amqp_dist:is_up(Node)` | Whether a peer is reachable through a live broker connection. |
| `amqp_dist:send_mode()` / `set_send_mode(async\|sync)` | Read/change the send dispatch mode at runtime — no restart needed. |
| `amqp_dist:parameter(Key)` / `set_parameter(Key, Value)` | Read/override an env parameter. |
| `amqp_dist:heartbeat_labels()` / `set_heartbeat_labels(Labels)` | Read/override discovery heartbeat headers. |

## Testing

The suite is EUnit + multi-node Common Test and needs a live RabbitMQ on
`localhost:5672` with the default vhost (`config/sys.config`).

```sh
./rebar3 as otp28 eunit
./rebar3 as otp28 ct
```

Run the same under `as otp26`/`as otp27` for the full cross-version matrix
(with `PATH` pointing at each OTP's `bin/`). The CT suite includes a
cross-version case (OTP 26 ↔ 28, and 27 ↔ 28 under the otp27 run), broker
restart, reconnect, security, and teardown scenarios.

## Operational notes

- The AMQP broker is a single point of failure for distribution — by design.
  It is only a new risk if the broker is not already part of your
  infrastructure.
- The broker is on the trust path for node discovery (`amqp_dist_acceptor`
  publishes and consumes heartbeats before any handshake). Lock down the
  broker/vhost with credentials and ACLs appropriate to production traffic;
  the carrier decodes discovery and handshake frames under the OTP
  `[safe]` boundary and a payload-size cap, but the broker itself should be
  treated as trusted infrastructure.
- One AMQP message is exactly one dist frame; there is no in-message
  framing. Keep `frame_max`/large-payload behavior in mind for very large
  RPC payloads (up to `max_payload_size`).
- Same-name nodes on one host are refused at boot (epmd parity): the first
  node claims the name on the broker, a second same-name boot aborts with a
  "name seems to be in use" error.

## Further reading

- OTP `alt_dist` documentation for the distribution-module contract this
  library implements.
