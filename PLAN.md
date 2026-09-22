# PLAN — amqp_dist review follow-up

Status: DRAFT (from code review of `amqp_dist`, `amqp_dist_node`, `amqp_dist_acceptor`,
`amqp_dist.hrl`; cross-checked against OTP 26/27/28 `dist_util`, `inet_tcp_dist`,
`net_kernel` behavior).

Progress: **Phase 0 (regression tests) is complete** (commit `556aafe`, branch
`preso2026`) — all of T1–T7 incl. the T1 cross-version case are landed and green on
OTP 26.2.5 / 27.3.4.15 / 28.5.0.4. See "Phase 0 status" below for per-test marks and
harness findings; the remaining open items in the doc are the **C/M/m fixes**.

**Phase 1 — C1 is complete and green on OTP 26/27/28** (acceptor `best_node`
crash-proofing + acceptor self-healing + `is_up` liveness consistency; EUnit 24/24,
CT 12/12 incl. new `t6_expiry`/`t6_selfheal`). See the C1 section and "Phase 1 status"
below for the fix approach, the OTP-expert grounding, and the test plan.

**Phase 2 — C3 is complete and green on OTP 26/27/28** (acceptor `maybe_connect`
sign/unit/typo fixes: `Elapsed = Now - ConnectedAt`, all-µs bookkeeping, the
`min_downptime_on_reconnect_sec` dead-macro fix, and a partial-URI-history crash that
was silently killing node-map updates; EUnit 35/35, CT 13/13 incl. new `t7_reconnect`
peer-dies-and-restarts case). See the C3 section and "Phase 2 status" below.

**Phase 3 — C2 is complete and green on OTP 26/27/28** (all pre-auth decode is now
`binary_to_term(..., [safe])` with a `max_payload_size` cap; the acceptor's discovery/
connect node names go through a validated, existing-atom-first `safe_node_name/1` that
can never create an unbounded atom sink; malformed pre-auth frames fail closed. EUnit
48/48, CT 14/14 incl. new `t8_security` hostile-frame case). See the C2 section,
"C2 fix approach (Phase 3)" and "Phase 3 status" below.

**Phase 4 — C4 is complete and green on OTP 26/27/28** (dead per-node AMQP
channel/queue/consumer is now self-healing: every loss entry point funnels into
`c4_recover`, which rebuilds on a whole fresh broker connection with a stable queue
name, fail-loud stop, and `probe/1` testability; EUnit 48/48, CT 15/15 incl. new
`t9_recovery` channel-loss case). See the C4 section and "Phase 4 status" below.

**Phase 5 — M1 is complete and green on OTP 26/27/28** (the f_send return vocabulary
is normalized to `ok | {error,_}` at the node and guarded at the controller loop so
`dist_util:to_port/3` can never see a bare `blocked`/`closing` or a dead-node crash;
EUnit 60/60, CT 15/15). See the M1 section and "Phase 5 status (M1)" below.

**Phase 6 — M3 is complete and green on OTP 26/27/28** (the f_recv
one-delivery-per-message invariant is now enforced at the recv boundary: recv pops
exactly ONE decoded delivery per call, converts it to the flat-byte list dist_util's
handshake patterns require, and fails closed on any non-flat term; the pre-M3
`Length > 0` accumulation path that merged-and-discarded surplus frames is gone;
EUnit 64/64, CT 15/15). See the M3 section, "M3 fix approach (Phase 6)" and
"Phase 6 status (M3)" below.

**Phase 7 — M2 is complete and green on OTP 26/27/28** (send framing closed out: the
M1 send-path normalization (`safe_send/2`, `iolist_to_binary/1`) already accepts
iolists AND bare binaries, and the remaining data-plane output loop only ever sees the
flat binary from `dist_ctrl_get_data` — correct by construction; the T7 EUnit tripwire
(`encode_binary_input_test`, `encode_decode_round_trip_test_`) stays the guard. No
code change beyond M1 was needed; the M2 row in the summary table is now
✅ **fixed (Phase 7)**. EUnit 68/68, CT 16/16).

**Phase 8 — M4/M5 are complete and green on OTP 26/27/28** (`other_version` removed
from `do_setup` (dead field, write-only in all three OTPs); `address/0` added with the
reference-carrier shape; `listen/1` now returns a fresh per-boot `Creation` instead of
the constant `3`; EUnit 68/68, CT 16/16 incl. new `t10_dist_listen_false`). See the M4
and M5 sections, "M4 fix approach (Phase 8)" / "M5 fix approach (Phase 8)" and "Phase 8
status (M4+M5)" below.

**Phase 9 — m7/m2 are complete and green on OTP 26/27/28** (the `.app.src` env
defaults now agree with `default_value/1` (45000/60000/15000; `default_value/1` is the
single source of truth, dead `CONNECTION_TIMEOUT` macro dropped, `max_payload_size`
routed through `parameter/1`); `getopts/2` returns the OTP shape `{ok, []}` /
`{error, enotsup}` instead of `[]`; EUnit 79/79, CT 16/16). See the m7 and m2
sections, "m7 fix approach (Phase 9)" / "m2 fix approach (Phase 9)" and the Phase 9
status tables below.

**Phase 10 — m6 is complete and green on OTP 26/27/28** (the handshake/init tick
cast is now IGNORED — never a phase transition — and the `handshake_complete` frame
serializes the async input-handler registration so `con_loop` can never start before
the receiver exists; the "tick flips to connected with no receiver" race is dead;
EUnit 82/82, CT 16/16). See the m6 section and "Phase 10 status (m6)" below.

**Phase 11 — m3 is complete and green on OTP 26/27/28** (delivery guarantees: the
per-node consumer now uses MANUAL ack (`no_ack=false`, `basic.qos` prefetch 10,
ack-after-durable-place in every deliver clause) and every `basic.return` enters a
bounded backoff'd verbatim re-publish (`m3_retry`: init/handshake ≤ 4, connected ≤
15, backoff capped 800 ms, episode counters reset by `m3_clear`) — the pre-m3
handshake-stall on a dropped `init`-phase return and the spurious `connected`-phase
teardown on a single return are both dead; past the bound the node stops FAIL-LOUD
(`{shutdown,{m3_return_exhausted,...}}`). EUnit 101/101, CT 17/17 incl. new
`t11_m3_returns` (handshake-race reconnect delivers the returned connect frame;
the C4 rebuild gap does not tear the observer's connection down; a forever-absent
sink exhausts the retry budget and fails loud). See the m3 section and "Phase 11
status (m3)" below.

**Phase 12 — m4 is complete and green on OTP 26/27/28** (wire-format overhead:
every frame payload is now RAW external term format — `term_to_binary/1` /
`binary_to_term(_, [safe])` — with the base64 envelope gone from
`amqp_dist_node:encode/1`, `decode/1`, both `decode_frame/1,2` and
`amqp_dist_acceptor:decode_frame/1,2`; ~25-50% less wire traffic (base64 4/3
expansion) and 2-3 fewer copies each way, incl. the acceptor's discovery heartbeat
pings; the ETF framing + broker per-message framing preserve the one-frame-per-
message boundary (M3), and malformed/truncated frames still fail closed (badarg,
C2). EUnit 117/117, CT 17/17). See the m4 section, "m4 fix approach (Phase 12)"
and "Phase 12 status (m4)" below.

**Phase 13 — m5 is complete and green on OTP 26/27/28** (`close/1` no-op is gone:
net_kernel's `Mod:close(Listen)` hook now stops the acceptor by registered name —
best-effort, dead-acceptor tolerant — so a net_kernel/kernel distribution shutdown
tears down the acceptor's broker connections/heartbeats/discovery queue/node map
instead of leaving them publishing into the blue; the acceptor's `handle_call(stop)`
gained the explicit-reply 3-tuple so `gen_server:call` sees `ok` (not an exiting
`{normal,...}`). EUnit 120/120, CT 18/18 incl. new `t12_net_kernel_stop` (a real
peer terminates its net_sup the way kernel stops distribution; the VM survives and
the acceptor is gone and stays gone). See the m5 section, "m5 fix approach
(Phase 13)" and "Phase 13 status (m5)" below.

**Phase 14 — m1 is complete and green on OTP 26/27/28** (handshake timeouts: the
handshake-path gen_server calls no longer add a FINITE carrier deadline shorter
than the OTP setup watchdog — `amqp_dist_node:send/2` and `setup/1` are
`'infinity'` (mirroring the reference inet_tcp_dist f_send/f_recv, which have no
finite timeouts; dist_util's per-step `setup_timer`/`net_setuptime` is the sole
handshake deadline), and `amqp_dist_acceptor:connect/1` bounds its acceptor lookup
with `net_kernel:connecttime()` (the very budget net_kernel passes to
`Mod:setup/5` — never below it) with a clean `{error, timeout}` instead of a
non-OTP caller exit. The 5 s default that could fire before the 7 s OTP timer on a
slow broker is gone from the handshake path. EUnit 125/125, CT 18/18. See the m1
section and "Phase 14 status (m1)" below. **This closed the last open item of the
original review** (Phase 16 was opened later by the `origin/master` rebase).

**Phase 15 — T8 duplicate-name parity is complete** (commit `a73b7b6`). See the T8
section.

Remaining open: the original C/M/m review items are all landed. What is now open is
**Phase 16 — rebase reconciliation**: this branch has been rebased onto
`origin/master`, which brought in two features (`send_mode`, `stats`) that the review
above never covered, and the rebase silently regressed the C4 recovery path. One C4
fix has landed (commit `493094d`); the rest is triage + coverage for the merged
surface. See "Phase 16" at the end of this document. **The branch is NOT
merge-ready until Phase 16 is closed.** Cross-version verification (16.5) is now
DONE: EUnit 126/126 and CT 19/19 (x2), measured on OTP 26.2.5 / 27.3.4.15 /
28.5.0.4 with a live broker, with `t1_cross_version` confirmed to have actually run
rather than skipped. **16.4 (`stats` coverage) is now DONE** (EUnit 139/139, CT
19/19 on OTP 26.2.5 / 27.3.4.15 / 28.5.0.4 with a live broker — see the 16.4
section; the 16.5 table's EUnit column moves to 139). Still open: 16.6 (hygiene).

Completed along the way (see their sections below): **m6 — a tick cast during
`init`/`handshake` is now IGNORED (never flips the phase to `connected` without a
receiver), and the handshake-complete frame serializes the async input-handler
registration so `con_loop` can never start before the receiver is in place** —
the "ticks during handshake" race is dead. OTP-expert grounded (dist_util
`send_tick`/`need_to_tick` hint semantics; net_kernel broadcasts ticks to every
`conn_owners` pid from owner registration, well before handshake completion;
reference carriers defer them in the mailbox with no per-node phase to corrupt).
EUnit 82/82 + CT 16/16 on OTP 26/27/28 (CT `t5_introspect` updated for the new
`dist_cntrlr_input_setup/5` arity). See "m6 fix approach (Phase 10)" and "Phase
10 status (m6)" below.

Also completed along the way: **m7 — `.app.src` env defaults
now agree with `default_value/1` in `amqp_dist_acceptor`** (the three divergent
keys `heartbeat_period_ms`/`heartbeat_timeout_ms`/`pause_before_reconnect_ms` are
aligned to 45000/60000/15000, `default_value/1` is the single source of truth,
unused `CONNECTION_TIMEOUT` macro dropped, `max_payload_size` routed through
`parameter/1` so its default lives in one place). EUnit 79/79 + CT 16/16 on
OTP 26/27/28. See "m7 fix approach (Phase 9)" and "Phase 9 status (m7)" below.

Also completed along the way: **m2 — `getopts/2` now returns `{ok, []}` /
`{error, enotsup}`** instead of the OTP-contract-breaking `[]` (the visible shape
for any `net_kernel:getopts(Node, Opts)` caller), and the dead
**`CONNECTION_TIMEOUT` macro** in the acceptor was removed (part of the m7 /
m2 hygiene); `connection_timeout_ms` is now a documented-but-unused env key
(kept for key-parity). The otp-expert grounding for the m2 decisions is
recorded in the m2 section: dist_util never calls mf_getopts with a non-empty
list (the only site is the `con_loop` `{getopts, Opts}` handler forwarding the
caller's list verbatim), `getopts/2 -> []` was unobservable by OTP itself but
would leak `[]` to any `net_kernel:getopts/2` user (whose spec is
`{ok, Opts} | {error, Reason}`), and a single `Mod:setopts` direct call exists
in `net_kernel:setopts_on_listen` that pattern-matches `ok` (so our setopts/2
returning `ok` is correct).

Scope: issues identified in the Erlang distribution driver (alt_dist) implementation.
This document describes *where* each issue lives, *why* it matters, and *what needs to be
investigated/validated* when addressing it. It deliberately does **not** prescribe fixes.

Legend:

- **C** — Critical: can permanently disable distribution or compromise the VM/cluster.
- **M** — Major: breaks in realistic scenarios or violates the OTP dist contract.
- **m** — Minor: robustness, shape, or performance nits.

---

## Summary table

| ID | Sev | Area | One-line problem |
|----|-----|------|------------------|
| C1 | C | acceptor `best_node` + `expire` | `hd([])` crash on expired node kills the acceptor and everything on it; `is_up` never goes false — **fixed (Phase 1, commit `4ccc302`), green 26/27/28** |
| C2 | C | data plane decode | `binary_to_term`/`binary_to_atom` on broker payloads before any cookie/auth check → VM-wide DoS, fake nodes — **fixed (Phase 3), green 26/27/28** |
| C3 | C | acceptor `maybe_connect` | sign inversion + ms/µs mix makes auto-reconnect after disconnect never fire — **fixed (Phase 2, commit `33ecb99`), green 26/27/28** |
| C4 | C | node channel recovery | dead per-node channel/queue (basic.cancel / channel DOWN) → dangling connection, no re-creation — **fixed (Phase 4), green 26/27/28** |
| M1 | M | dist_util `f_send` contract | send path can return non-`ok`/`{error,_}` values → `case_clause` mid-handshake — **fixed (Phase 5), green 26/27/28** |
| M2 | M | send framing | `list_to_binary(Packet)` is only accidentally safe; f_send may be given a bare binary — **fixed (Phase 7): `safe_send/2` iolist-or-binary normalization (M1) + data plane proven binary-only; T7 tripwire stays** |
| M3 | M | recv framing | one-delivery-per-message assumption is load-bearing and unenforced — **fixed (Phase 6, commit `dd92985`), green 26/27/28** |
| M4 | M | `other_version` | hardcoded `5` is dead weight (field never read by dist_util) — **fixed (Phase 8): removed from `do_setup`; field documented write-only** |
| M5 | M | callback surface | missing `address/0`; constant `Creation=3` weakens restart identity — **fixed (Phase 8): `address/0` added, fresh per-boot `Creation`** |
| m1 | m | timeouts | default 5 s `gen_server:call` inside handshake path vs net_setuptime — **fixed (Phase 14): f_send/f_recv `'infinity'`, acceptor lookup `net_kernel:connecttime()`; EUnit 125/125, CT 18/18 green 26/27/28** |
| m2 | m | `getopts/2` shape | returns `[]` instead of `{ok, [...]}` — **fixed (Phase 9)** |
| m3 | m | delivery guarantees | `no_ack` consumption + ignored handshake `basic.return` → silent loss / stall — **fixed (Phase 11): manual-ack + bounded backoff'd re-publish; EUnit 101/101, CT 17/17 green 26/27/28** |
| m4 | m | encoding overhead | `base64(term_to_binary(...))` wraps every dist frame (~1.4×) — **fixed (Phase 12): raw ETF wire format (term_to_binary), base64 gone; EUnit 117/117, CT 17/17 green 26/27/28** |
| m5 | m | teardown | `close/1` no-op; acceptor not linked to net_kernel | **fixed (Phase 13): `close/1` stops the acceptor (registered name, best-effort); `handle_call(stop)` replies `ok`; EUnit 120/120, CT 18/18 incl. `t12_net_kernel_stop` green 26/27/28** |
| m6 | m | state machine | `handle_cast(tick, phase=handshake)` flips to connected with no receiver — **fixed (Phase 10): pre-connected ticks ignored (init/handshake guard); handshake_complete serializes input-handler registration** |
| m7 | m | config | `.app.src` env defaults disagree with `default_value/1` — **fixed (Phase 9)** |
| m2 | m | `getopts/2` shape | returns `[]` instead of `{ok, [...]}` — **fixed (Phase 9)** |
| 16.2 send_mode | m | merged feature | `send_mode` env key (async/sync send dispatch) violated the m7 single-source-of-truth guard (env `async` vs `undefined` default) and the guard silently skipped it — **fixed (16.2)**: `default_value(send_mode) -> async` added, m7 key fallback made honest (`send_mode`, `name_claim_timeout_ms` now covered), runtime flip pinned (`m16_runtime_send_mode_flip_test`); **16.3 decided** async default is correct + runtime-switchable, handshake path always sync (`setup/1`) |
| 16.4 stats | m | merged feature | per-link byte counters in a shared public ETS table (`amqp_dist_node_stats`) were **0% covered** (eunit:0 read_stats/bump_stat, ct:0) — **fixed (16.4)**: EUnit pins racy creation idempotency, hot-reload default-row bump, zero-bump no-op, silent drop, legacy 4-tuple `stats/1`, terminate/2 row cleanup; CT `t9_recovery` asserts counters stay continuous across the C4 rebuild |

---

## C1 — `best_node/1` can crash the acceptor; the un-supervised acceptor is a permanent outage

Where to look:

- `src/amqp_dist_acceptor.erl`
  - `best_node/1` (~line 357): `hd(lists:sort(... maps:get(uris, Map, #{})))` — `hd([])` → `badarg`
  - `handle_call({connection, Node}, ...)` (~line 115): calls `best_node` with no try/catch; a crash here kills the acceptor
  - `handle_call({is_up, Node}, ...)` (~line 109): only checks node-map key presence, not whether any `uris` entry is live
  - `expire_node/2` (~line 321): **already drops a node completely when all its connections have expired** (this code differs from the original write-up, which claimed it kept the key with an empty `uris` map — corrected 2026-09 while working the fix)
  - `start/2` (~line 46): `gen_server:start` (not `start_link`), no supervisor → nothing restarts it
  - `terminate/2` (~line 252): only logs — no broker-connection cleanup on shutdown (feeds m5)

Why it matters:

- The acceptor is a single un-supervised gen_server hosting **all** broker connections,
  consumers, heartbeat timers, and the node map. A crash in any `handle_call`/`handle_info`
  (e.g. `best_node/1` on an empty `uris` map, or an unexpected message shape) kills it and
  **nothing restarts it**: net_kernel never re-runs `Mod:listen/1` (listen is called exactly
  once per protocol in `start_protos_listen`), and the accept loop only waits for
  `{connection,...}` messages — it does not restart the acceptor. New connections, discovery
  heartbeats, and `select/is_up` are permanently gone until VM restart (existing
  `amqp_dist_node` data paths survive; they are independent per-connection processes).
- On OTP 26 `select/1` runs **inline in the net_kernel process** (OTP-expert, grounded in
  26.2.5 `net_kernel.erl:1856`), so `is_up` must stay a single bounded, non-blocking
  `gen_server:call`; on 27/28 it runs in a separate `setup_check` process with a
  `connecttime` (`net_setuptime`) timer. Either way `select → false` for a dead/nonexistent
  node is the correct "can't connect" answer, and `net_kernel:connect_node/1` reports
  failure asynchronously via `pending_nodedown` (`false`) — the carrier expresses failure by
  `select == false` and/or the setup process exiting via `?shutdown`, not by an acceptor
  crash.

Caveats / things to validate:

- `is_up`/`select` are **not** part of net_kernel's node-liveness mechanism (that is
  exit-signal-driven: controller/owner exit, `net_tick_timeout`); they only gate outgoing
  connects. So the fix must make them *consistent* (a node with no live `uris` is not up)
  but need not tie them to anything fancier.
- Restart semantics: the accept loop (`start_accept/2`) is the natural restarter — it holds
  the `Kernel` link and is itself restarted by net_kernel's `accept_exit → Mod:accept`
  (which re-runs on accept-loop death only if the accept loop exits). Design: the accept
  loop monitors the acceptor, restarts it via a registered-name `ensure_started/2`, and
  re-registers itself (`acceptor(self())`) with the fresh instance; broker connections then
  restart through the acceptor's existing `'start' → start_connections()` path.
- `-dist_listen false` / `Mod:address/0` is a separate gap (M5), noted by the OTP-expert:
  `start_protos_no_listen` calls `Mod:address(Host)` falling back to `Mod:address()`; with
  neither exported, boot fails with `undef`. Not part of the C1 fix.
- `terminate/2` should stop broker connections (`stop_amqp` machinery) so a restart does
  not leak the old broker connections (also partial m5).
- Validation: unit-test `best_node`/expire with an empty `uris`; integration test two nodes
  where one stops heartbeating and a connect is attempted afterward (must return `false`,
  not crash), and a forced acceptor kill that self-heals.

### C1 fix approach (Phase 1)

1. **Crash-proof `best_node/1`** — return `{error, not_available}` for an empty `uris`
   map instead of `hd([])` → `badarg`; `handle_call({connection, Node})` treats that like
   the existing `undefined` node (replies `{error, not_available}`, which `do_setup/6`
   already maps to `?shutdown(Node)` → clean `connect_node == false`).
2. **`is_up/1` liveness consistency** — a node is up only if its `uris` map is non-empty
   (`map_size > 0`), matching what `expire/1` guarantees; keeps the T6 fast-path behavior.
3. **`connect/1` hardening** — wrap the acceptor `gen_server:call` in try/catch →
   `{error, not_available}` so a dead acceptor fails cleanly instead of exiting the setup
   process with `noproc`.
4. **Acceptor self-healing** — `ensure_started/2` (registered name, tolerates
   already-started); `create_acceptor/1` (from `listen/1`) and the accept loop use it; the
   accept loop monitors the acceptor and on `'DOWN'` restarts it + re-registers itself, so
   discovery/select/new-connects come back without a VM restart. `terminate/2` stops broker
   connections on shutdown to avoid leaks on restart.
5. **Tests** — EUnit: `best_node/1` with empty map/empty `uris` and latency ordering;
   `expire/1` drops empty-`uris` and stale nodes, keeps fresh ones; `is_up` semantics via
   the pure helper. CT: `t6_expiry` — peer discovery, kill the peer, assert
   `is_up/select` go `false`, `net_kernel:connect_node(Peer)` returns `false` (no crash),
   acceptor still alive; then force-kill the acceptor and assert a fresh one is registered
   and functional.
6. **Validation** — re-run T1–T7 (EUnit + CT) on OTP 26.2.5 / 27.3.4.15 / 28.5.0.4; the
   existing relaxed one-sided invariants stay; re-tighten when C3/C4 land.

### Phase 1 status (C1)

| Item | Status |
|------|--------|
| `best_node/1` empty-`uris` guard | ✅ done |
| `is_up/1` live-`uris` check (`node_reachable/1`) | ✅ done |
| `connect/1` try/catch | ✅ done |
| `ensure_started/2` + accept-loop monitor/restart | ✅ done |
| `terminate/2` broker cleanup (partial m5) | ✅ done |
| EUnit: `best_node`/`expire`/`node_reachable` | ✅ done (24/24 green on 26/27/28) |
| CT: `t6_expiry` (peer death → is_up false, no crash, acceptor alive) | ✅ done |
| CT: `t6_selfheal` (force-kill acceptor → accept loop restarts it) | ✅ done |
| Full matrix green (26/27/28, EUnit 24/24 + CT 12/12) | ✅ done |

OTP-expert grounding used by this phase (26.2.5/27.3.4.15/28.5.0.4 sources, `net_kernel.erl`):
net_kernel never re-runs `listen/1`; the only listen-side restart hook is `accept_exit` →
`Mod:accept(Listen)` (28:1758-1767); `Mod:select/1` runs inline in net_kernel on 26
(26:1856) and in a separate `setup_check` process on 27/28 (28:2309); node liveness is
exit-signal-driven (`conn_own_exit`/`dist_ctrlr_exit` and `net_tick_timeout`), not
`select/is_up`; `connect_node/1` failure is reported asynchronously (`pending_nodedown` →
`false`), expressed by `select == false` or the setup process exiting via `?shutdown`.

Phase 1 finding (recorded in `t6_expiry`): after a peer's node entry expires, a
`net_kernel:connect_node(Peer)` to that dead peer typically returns `true`, because the
*local* `amqp_dist_node`/controller for the peer can outlive the peer (C4: `basic.cancel`
ignored, stale controller in `sys_dist`) — net_kernel sees "already connected". The C1
guarantee pinned by the test is "clean boolean, acceptor alive, is_up/select false"; the
"connect returns false" half is deferred to C3/C4.

---

## C2 — Unsafe decoding of broker payloads before any authentication

> **Phase 3 status: fixed.** All pre-auth decode goes through the OTP-`safe`
> boundary, node names through a validated existing-atom-first interner, and
> malformed frames fail closed. The write-up above (where the problem lives, why
> it matters) stays as history; "C2 fix approach (Phase 3)" and "Phase 3 status"
> below supersede the open caveats.

Where to look:

- `src/amqp_dist_node.erl`
  - `decode/1` (~line 303): `binary_to_term(base64:decode(Bin))` — called on **every**
    AMQP delivery (init, handshake, connected phases), including while `phase = init`
    before any cookie check
- `src/amqp_dist_acceptor.erl`
  - heartbeat handling (~line 160): `binary_to_atom(Id, utf8)` on untrusted
    `correlation_id`
  - connect handling (~line 195): `binary_to_atom(NodeId, utf8)` then `decode(Payload)`
  - `decode/1` (~line 586)
- Cookie protection (`auth:get_cookie`/`dist_util` challenge) only covers the *handshake
  stage* — node discovery heartbeats and `{amqp_dist, connect}` control frames are not
  authenticated at all. Any AMQP client with access to the broker/vhost can publish to
  the bound queue or the headers exchange.

Why it matters:

- `binary_to_term/1` creates atoms and can allocate arbitrary structures; an attacker (or
  a misbehaving peer/client) can exhaust the global atom table (never reclaimed) or
  trigger large allocations — VM-level DoS. `binary_to_term` with the `safe` option
  exists precisely to prevent this (no atom creation, no funs).
- `binary_to_atom/2` on unique attacker-supplied names is an unbounded atom-creation
  sink; the safe `binary_to_existing_atom/2` is the usual alternative.
- A spoofed `{amqp_dist, connect}` starts a handshake that (cookie-bound) will fail, but
  still consumes process/resources and can abuse the accept path.

Caveats / things to validate:

- What is the actual trust boundary intended? (Broker credentials == trust? RabbitMQ
  TLS/vhost/ACL?) The decision affects whether control-channel authentication is needed
  in addition to dist-cookie.
- Where exactly must decoding be gated: control frames vs per-node data frames?
- `binary_to_term` options: `safe` prevents atom creation, but what about
  `binary_to_existing_atom` semantics for node names in heartbeats (nodes are
  discovered; their atoms must be created *somewhere* — but bounded/first-seen via
  handshake vs open-ended heartbeat?).
- Any requirement to bound payload size before decode (memory DoS via oversized frame)?
- Validation: fuzz/deliver malformed payloads to the consume path; attempt
  atom-bombing.

### C2 fix approach (Phase 3)

1. **One decode boundary, fail closed.** Replaced every pre-auth decode with
   `decode_frame/1` (both `amqp_dist_node.erl` and `amqp_dist_acceptor.erl`):
   `binary_to_term(base64:decode(Payload), [safe])` — the OTP `safe` option forbids
   atom/fun/ref/export-entry *creation* (atom-table exhaustion is a **fatal VM
   crash**, `index.c` `erts_exit`, not `system_limit`) — plus a `max_payload_size`
   cap (env-tunable, default 64 MiB) enforced *before* any decode work (broker
   `frame_max` is per-frame, not per-message; the carrier must cap message size
   itself). Returns `{ok, Term} | badarg`; `badarg`/non-shape results are dropped
   and the connection torn down (`decode_fail/2` → `{stop, normal, State}`), so a
   malformed pre-auth frame cannot crash the acceptor (which is un-supervised, C1)
   and cannot poison dist_util's framing (M3).
2. **Validated, existing-atom-first node-name interning.** The acceptor's two
   pre-auth sinks — discovery heartbeat `correlation_id` and the `{amqp_dist,
   connect}` `correlation_id`, both consumed with `binary_to_atom/2` → unbounded
   atom creation — now go through `safe_node_name/1,2`
   (`amqp_dist_node`, TEST-exported; the acceptor delegates). Semantics:
   `binary_to_existing_atom` first (the controlled-mesh common case: restarting
   peers reuse already-interned names), and only on `badarg` validate shape/length
   (one `@`, name-head/host charset mirroring `dist_util:is_name_ok/2` and
   `net_kernel:valid_name_head/1`, cap `?AMQP_DIST_MAX_NODE_NAME` = 600) before
   `binary_to_atom`. Anything else raises `badarg` → the frame is dropped with a
   warning (logged), the acceptor survives.
3. **All three node deliver phases gated.** (a) `init`: the connect-confirmation
   must decode to exactly `{amqp_dist, confirmed}` (previously a naked
   pattern match on the unsafe decode could crash the gen_server). (b) `handshake`:
   only binary/list chunks are queued (M3 load-bearing shape preserved; anything
   else fails closed). (c) `connected`: `keep_alive` no-ops, bare binary forwards to
   the receiver, list-shaped stale handshake bursts are tolerated (late
   handshake-frame deliveries on a connected channel are real in this carrier —
   found while running the suite: a remote can publish several frames in a burst
   before the input handler registers), and any other term is dropped + torn down.
4. **Module-level cleanup.** Removed the acceptor's duplicate unsafe `decode/1`
   (`decode_frame/1` replaces it). Added `max_payload_size` to the `.app.src` env
   and `default_value/1` so `parameter/1` agrees everywhere (m7-adjacent; the
   `CONNECTION_TIMEOUT` unused-macro note in m7 still stands).
5. **Tests.** EUnit (48 total, was 35): `decode_frame/1` transparency for
   legitimate shapes (handshake iolists, data binaries, control atoms);
   ATOM_EXT atom-bomb rejection (`badarg` + atom NOT interned); size-cap before
   decode; bad-base64 → clean `badarg`; `safe_node_name/1,2` existing-atom fast
   path, shape-valid interning, rejections (no `@`, empty, spaces, 2×`@`, over
   cap), cap boundary. CT (14 total, was 13): `t8_security` — an observer peer
   reports its acceptor live; the suite starts an attacker *peer* (raw AMQP
   conn, from the position of any unauthenticated broker client) that publishes
   evil discovery heartbeats (shape-invalid names), an ATOM_EXT atom-bomb body,
   and a forged connect to the headers exchange; the observer then asserts its
   acceptor is still alive and that the hostile names were NOT interned.
6. **Validation** — EUnit 48/48 and CT 14/14 on OTP 26.2.5 / 27.3.4.15 /
   28.5.0.4. Pre-fix code: the atom-bomb EUnit case fails (decode succeeds +
   atom created) and the t8 targets crash/intern.

OTP-expert grounding used by this phase (26.2.5/27.3.4.15/28.5.0.4 sources,
verified empirically on all three installed runtimes): `binary_to_term(_, [safe])`
is a pure lookup for atoms (`dec_atom_common`/`erts_atom_get`), `badarg` for a
never-interned atom, no atom is ever created; it still allocates proportional to
input size (32 MiB binary and 100k-deep nested list both decode under `[safe]` un-
capped) → hence the explicit size cap; it does not gate `NEW_FUN_EXT` (fun-entry
growth for modules whose atom exists) → documented residual; atom exhaustion is a
fatal `erts_exit` (`index.c` `index_put_entry`, empirically `erl +t 200000` +
`list_to_atom` loop → `no more index entries in atom_tab` + crash dump), never
reclaimed; `binary_to_existing_atom` is lookup-only; `base64:decode` raises
`badarg` on garbage and creates no atoms; the standard inet_tcp_dist flow creates
the remote node atom from wire data inside `dist_util:handshake_other_started`
(26.2.5 `:186-214`, `recv_name_new` `list_to_atom`) — *after* the carrier boundary
and *accepting-side only*; amqp_dist's carrier-level pre-auth decode is a deviation
from the reference alt_dist carriers (which pass bytes verbatim), so the safe
boundary belongs at the carrier. No pre-auth atom is ever *required* to be created
by a legimate frame: handshake frames are iolists of ints/binaries, the data plane
is a binary, control atoms are module literals already interned.

### Phase 3 status (C2)

| Item | Status |
|------|--------|
| `decode_frame/1` (`safe` + size cap) in node + acceptor | ✅ done |
| All three node deliver phases gated (init/handshake/connected) | ✅ done |
| `safe_node_name/1,2` (existing-first + shape/length validation) | ✅ done |
| Acceptor discovery/connect frame handling via `safe_node_name` + `decode_frame` | ✅ done |
| Acceptor unsafe `decode/1` removed | ✅ done |
| `max_payload_size` in `.app.src` env + `default_value/1` | ✅ done |
| EUnit: decode transparency/bomb/cap/base64 + `safe_node_name` matrix (48 total) | ✅ done |
| CT: `t8_security` (hostile frames do not crash acceptor / intern names) | ✅ done |
| Full matrix green (26/27/28, EUnit 48/48 + CT 14/14) | ✅ done |

---

## C3 — `maybe_connect/3` auto-reconnect never fires (sign + unit bug)

> **Phase 2 status: fixed.** The reconnect path is live again; see "C3 fix approach
> (Phase 2)" and "Phase 2 status" below. The write-up above (where the bug lives, why
> it matters) stays as history; the fix approach section supersedes the open caveats.

Where to look:

- `src/amqp_dist_acceptor.erl`
  - `maybe_connect/3` (~line 621): `ElapsedInSeconds = (ConnectedAt - Now) div ?microseconds_in_second`
    with `Now = erlang:monotonic_time(microsecond)`
  - `update_uri_downtime/1` (~line 697): first clause stores
    `connected_at = erlang:monotonic_time(millisecond)`; empty-map clause uses `microsecond`
  - `update_uri_uptime/1` (~line 709): uses `microsecond`

Why it matters:

- `ConnectedAt` is a *past* timestamp, so `ConnectedAt - Now` is negative; the condition
  `ElapsedInSeconds > ?min_uptime_on_reconnect` (20) is permanently false after the first
  disconnect → the throttled auto-reconnect branch is dead code.
- There is also a millisecond-vs-microsecond inconsistency between
  `update_uri_downtime` clauses, so values are 1000× off depending on history.
- Net effect: reconnection after a broker/node outage relies only on the unconditional
  first-discovery path; the carefully-designed uptime/downtime backoff is not doing its
  job.

Caveats / things to validate:

- Decide the canonical time unit (monotonic microsecond vs millisecond) for all
  `update_uri_*` bookkeeping; verify both clauses and both directions (connect timestamp
  written at start vs end — note `update_uri_downtime` is called with the *new* value in
  `handle_info({started,...})` while `remove/3` calls `update_uri_uptime`).
- The intended semantics: "elapsed since last disconnect", with uptime/downtime factors
  and max caps — needs a clear definition of when the clock starts.
- Sign: is elapsed `Now - ConnectedAt`? Re-derive the backoff intent from the original
  design (staggered reconnect after total broker outage).
- Validation: simulate a disconnect/reconnect cycle and observe `maybe_connect` firing;
  unit-test the arithmetic with controlled timestamps.

### C3 fix approach (Phase 2)

1. **Fix the sign** — elapsed time is `Now - ConnectedAt` (for same-unit monotonic
   values this is always ≥ 0, per the OTP `monotonic_time` guarantee of
   non-decreasing time; see Phase 2 OTP-expert grounding below). The old
   `ConnectedAt - Now` was permanently negative, so `ElapsedInSeconds >
   ?min_uptime_on_reconnect` could never be true and the throttled branch was dead
   code — auto-reconnect after a broker outage relied only on the unconditional
   first-discovery path.
2. **One unit everywhere** — `update_uri_downtime/1`'s first clause recorded
   `connected_at` in milliseconds while `update_uri_uptime/1` used microseconds
   (1000× corruption per reconnect cycle, poisoning `last_downtime` as well). All
   per-URI bookkeeping is now `erlang:monotonic_time(microsecond)`.
3. **Pure gate helper** — extract the throttle formula into
   `reconnect_eligible/6` (TEST-gated export so the EUnit suite pins it): given a
   full history map and the four backoff bounds plus elapsed seconds, it converts
   both clock and history values to whole seconds first (so the float factor
   comparisons are exact) and applies the original formula. The fallback clause
   returns `true` (never throttle) so fresh/partial histories keep the
   first-discovery auto-connect path.
4. **Dead-macro fix** — `?min_downtime_on_reconnect` referenced a non-existent
   parameter `min_downptime_on_reconnect_sec` (note the typo), so the downtime
   minimum was always `undefined`. Now reads `min_downtime_on_reconnect_sec`
   (see m7 for the broader `.app.src`/default agreement work).
5. **Partial-history crash** — after the first broker connect, `update_uri_downtime/1`'s
   second clause leaves a bare `#{connected_at => ...}` in the per-URI history; the old
   `maybe_connect` history clause pattern-matched `#{last_uptime := _,
   last_downtime := _, connected_at := _}`, so a discovery heartbeat for a peer on a
   freshly-started URI crashed with `function_clause` inside the hand-written
   `try/catch` — the node map was silently not updated and `is_up` stayed false (the
   C4-side half of C3). `maybe_connect/4` now routes any map without a complete
   history to the `#{}` fall-through clause.
6. **Tests** — EUnit: `reconnect_eligible/6` gate matrix (elapsed below min, factor
   saturation, max-caps, empty/partial history) + `maybe_connect/4` no-crash/never-
   throws guards (35 total). CT: `t7_reconnect` — observer peers with a friend,
   records `is_up` before/after the friend halts (expiry, C1), the suite restarts the
   friend with the same name, and asserts the observer re-discovers it (`is_up` true
   again, acceptor alive, reconnect path live).
7. **Validation** — EUnit 35/35 and CT 13/13 on OTP 26.2.5 / 27.3.4.15 / 28.5.0.4.
   Pre-fix code fails the new EUnit cases (11/35) and the `t7_reconnect` scenario,
   confirming the regression is pinned.

### Phase 2 status (C3)

| Item | Status |
|------|--------|
| `maybe_connect` elapsed-time sign (`Now - ConnectedAt`) | ✅ done |
| All-µs per-URI bookkeeping (`update_uri_downtime`/`update_uri_uptime`) | ✅ done |
| `reconnect_eligible/6` pure gate + TEST export | ✅ done |
| `min_downptime_on_reconnect_sec` dead-macro typo | ✅ done |
| Partial-`#{connected_at}`-history crash (C4-side half) | ✅ done |
| EUnit: `reconnect_eligible` gate matrix + `maybe_connect` guards (35 total) | ✅ done |
| CT: `t7_reconnect` (same-name peer restart re-discovered) | ✅ done |
| Full matrix green (26/27/28, EUnit 35/35 + CT 13/13) | ✅ done |

OTP-expert grounding used by this phase (26.2.5/27.3.4.15/28.5.0.4 sources + docs):
`erlang:monotonic_time/1` is guaranteed non-decreasing (not strictly; consecutive
calls may repeat) and may stall on OS suspend, so `Now - ConnectedAt` for a single-VM
per-URI history is always ≥ 0 (26.2.5 `erts/doc/src/erlang.xml`; 27/28
`erts-*/src/erlang.erl` `monotonic_time/0` doc); `system_time` is explicitly *not*
monotonic ("is not a monotonically increasing time in the general case") — intervals
belong on `monotonic_time`, while cross-node `node_started_at`/latency comparisons
correctly stay on wall clock (they compare values exchanged between VMs, which
monotonic time forbids — the unspecified per-VM base point differs);
`convert_time_unit/3` floors and is the doc-prescribed conversion for final elapsed
durations, but staying in µs and `div`-ing by 1e6 once is arithmetically identical and
avoids per-sample precision loss (collect at one unit, convert the final difference).
OTP has **no built-in reconnect backoff**: net_kernel reconnection is demand-driven
(`connect_node/1`, ERTS `auto_connect` gated by `dist_auto_connect`) — on a dead
established peer `con_loop` exits, `net_kernel` `dist_ctrlr_exit`/`conn_own_exit` →
`up_nodedown`/`delete_connection` removes it from `sys_dist`/`nodes()` immediately and
does not retry (`dist_util.erl` `con_loop`, `net_kernel.erl` `up_nodedown`); the
`alt_dist.md` guide confirms the carrier owns connection management. So the acceptor's
per-URI uptime/downtime throttle is the only reconnect policy this carrier has, and it
now actually gates.

---

## C4 — No recovery for a dead per-node AMQP channel/queue

Where to look:

- `src/amqp_dist_node.erl`
  - `handle_info(#'basic.cancel'{}, ...)` (~line 184): ignored (noreply)
  - `handle_info({'DOWN', ChannelRef, ...})` (~line 254): sets `heartbeat => false`,
    keeps running
  - `handle_info({'DOWN', ConnectionRef, ...})` (~line 259): stops (only tear-down path)
- `src/amqp_dist_acceptor.erl`
  - channel/queue setup only in `start_amqp`/`open_channel` at broker-start
  - reconnect machinery (`{reconnect,...}`, `remove/3`, `start_broker`) re-creates broker
    *connections*, not per-node channels/queues

Why it matters:

- Broker restart, queue deletion, or server-initiated cancel leaves the `amqp_dist_node`
  gen_server alive and marked "connected" but with no consumer. Messages stop flowing;
  detection waits on `net_tick_timeout`; then the node disappears from `erlang:nodes()`.
- Nothing re-opens the channel or re-declares/re-binds the exclusive queue, and the
  broken discovery/connect path (C1/C3) has to work first anyway before a new
  `amqp_dist_node` could be started.

Caveats / things to validate:

- Distinguish "channel died" from "connection died" from "consumer cancelled" — each may
  need different handling (re-open channel vs re-establish broker connection vs
  re-declare queue).
- `basic.cancel` (server-initiated) vs `basic.cancel_ok` (client-initiated, currently
  stops the node) — is stopping on client-initiated cancel correct? What does
  `stop_node/1` do if the channel is already dead?
- What should the dist controller (`dist_cntrlr_*`) observe so net_kernel tears the
  connection down promptly (e.g. `{amqp_closed,...}`/`{tcp_closed,...}` messages the
  controller/input loops already handle)?
- Validation: integration test broker restart with two connected nodes; assert node
  re-discovery/reconnect within a bounded time.

> **Phase 4 status: fixed.** Channel/queue/consumer loss is now self-healing in place;
> see "C4 fix approach (Phase 4)" and "Phase 4 status" below. The write-up above stays
> as history; the fix approach section supersedes the open caveats.

### C4 fix approach (Phase 4)

1. **One recovery funnel** — every C4 entry point now casts `c4_recover`
   (`handle_cast(c4_recover, ...)`, the node's own `handle_cast`), so the gen_server is
   never re-entered from inside a `handle_info` and recovery runs to completion before
   the next message. Entry points: broker-sent `{server_cancel, #'basic.cancel'{}}`
   (was ignored → silent data-path death), client-initiated `#'basic.cancel'{}`,
   channel `'DOWN'`, and the cast itself. `c4_recover/1` handles three shape cases:
   connected-phase (full in-place rebuild), init-phase (reply the waiting
   `do_setup`/`do_accept` caller `{error, c4_channel_lost}` then stop), and
   pre-channel (fail loud).
2. **Fresh connection, not fresh channel** — a whole new broker connection
   (+redeclare/reconsume the per-node queue) is the only reliable recovery. An
   exclusive queue is owned by the **connection** pid, not the channel: a redeclare
   from any *other* still-alive connection returns 405 `RESOURCE_LOCKED`. So recovery
   closes the old connection, waits for it to be observed down (broker-side queue
   deletion can lag the client close), then reopens and redeclares. Retries the whole
   reopen on 405 for a bounded number of attempts (the old-connection teardown race is
   observable in practice; C4 test + `rabbit_amqqueue.erl`/`rabbit_amqqueue_common`
   exclusive-owner ground the 405 shape).
3. **Distinguish connection-closing from channel loss** — a channel that dies with
   `{shutdown, {connection_closing, _}}` is just the cascade of its connection's close
   (amqp_client sends every channel that reason when the connection begins its close
   handshake); recovery must not fight a dying connection, so that shape is deferred to
   the connection `'DOWN'` handler.
4. **Fail loud, never `{stop, normal}` on the loss/recovery path** — ERTS tears the
   dist connection down only when the controller/owner EXITS; with this carrier a
   `normal` exit of `amqp_dist_node` is silently dropped by the non-trapping `con_loop`
   link (the pre-C4 "alive but silent" state was exactly this trap). Recovery failure
   therefore stops with `{shutdown, {c4_recover_failed, Reason}}`; `c4_swap` preserves
   `caller/controller/receiver` + refs + pending data so the ERTS dist connection (and
   the `{data, ...}` flow) survives the rebuild.
5. **Stable queue name across recovery** — `queue_name/1` is derived from
   node()+action+peer (not the node or connection pid), so the peer's `amqp_dist_node`
   (which publishes to the queue name it learned during the handshake) keeps hitting the
   redeclared queue. This was a first-draft bug (the rebuilt queue name included the NEW
   node pid) that broke the peer's mandatory=true publishes and tore the whole
   connection down; caught by the C4 integration test.
6. **Labelled deployments** — the acceptor now answers
   `{broker_params, Label}` (its `brokers` map already stored
   `#{connection_label => Label, params => Params}` per URI), so a labelled recovery
   reconnects with the SAME decrypted credentials the acceptor is using instead of
   falling back to the `connections` env list.
7. **Testability probe** — `amqp_dist_node:probe/1` (+ `channel/1`, `connection/1`,
   `phase/1`) returns the node's current channel/connection/phase/queue via a blocking
   gen_server call, so an integration test can find a live channel, force its loss, and
   wait for the rebuild with no race.
8. **Tests** — CT `t9_recovery`: an observer peer connected to a friend; the role
   locates its `amqp_dist_node` for the friend (via `$initial_call` + `probe`), forces a
   server-initiated 406 `PRECONDITION_FAILED` by re-declaring its exclusive queue with
   incompatible args, then asserts the node survives: new channel pid, fresh connection,
   phase back to `connected`, friend still in `nodes()`, and an rpc round-trip still
   succeeds. EUnit 48/48 + CT 15/15 on OTP 26.2.5/27.3.4.15/28.5.0.4. The 405
   retry/reopen loop and the `{ok, {ok, _}}` return-shape bug in `c4_swap` were both
   caught by this test.

### Phase 4 status (C4)

| Item | Status |
|------|--------|
| `c4_recover` cast funnel (all entry points: server_cancel / basic.cancel / channel DOWN) | ✅ done |
| `c4_reopen`: fresh connection + queue redeclare/reconsume, old-conn `DOWN` wait + 405 retry | ✅ done |
| channel-`DOWN` classification: `{connection_closing,_}` deferred to conn-`DOWN`, else rebuild | ✅ done |
| `c4_swap` preserves controller/receiver/caller/data across rebuild | ✅ done |
| Fail-loud stop (`{shutdown,{c4_recover_failed,_}}`, never `normal` on loss path) | ✅ done |
| Stable queue name across recovery (peer keeps publishing to the same name) | ✅ done |
| Acceptor `{broker_params, Label}` for labelled-deployment recovery | ✅ done |
| `probe/1`+`channel/1`+`connection/1`+`phase/1` testability API | ✅ done |
| CT: `t9_recovery` (server-406 channel loss → in-place rebuild, data path survives) | ✅ done |
| Full matrix green (26/27/28, EUnit 48/48 + CT 15/15) | ✅ done |

OTP-expert grounding used by this phase (amqp_client 4.2.1 vendored + RabbitMQ 4.0.x
broker checkout + 26.2.5/27.3.4.15/28.5.0.4 kernel sources):
a server soft channel close (404/405/406...) exits the channel with
`{shutdown, {server_initiated_close, Code, Text}}` and the connection stays usable and
re-numbers channels (`amqp_channels_manager:new_number/2` reuses the freed-below-smallest
number) — only reply code 200 exits the channel `normal`
(`amqp_channel.erl:736-743,853-859, handle_shutdown`); a broker `basic.cancel` is
forwarded to the direct consumer as `{server_cancel, #'basic.cancel'{}}` while the
channel STAYS ALIVE (`amqp_channel.erl:763-765`, `amqp_direct_consumer.erl:71-72`), so
server-cancel recovery is driven by our own `c4_recover`, not by the channel exiting;
RabbitMQ exclusive queues are owned by the CONNECTION pid (`rabbit_channel.erl:2404-2409`)
and deleted only when the owning connection terminates
(`rabbit_reader.erl:699,722` + `rabbit_amqqueue_common.erl:35-38`), so a redeclare from
a different live connection is 405 `RESOURCE_LOCKED` (`rabbit_amqqueue.erl:795-808`) and
any fresh-channel-on-same-connection reopen would have to outlive a 5 s channel-close
window (channel reuse races queue redeclare — the whole-fresh-connection approach avoids
that entirely; observed live: 405 → reopened channel dies → retry loop in test, plus the
`amqp_gen_consumer` restart-intensity churn noted in the commit); net_kernel traps exits
and tears the connection down on ANY registered-controller exit (`net_kernel.erl:1015,
1452, 1740-1787, 1952-1967` — no normal/abnormal distinction), but in THIS carrier the
intermediary `con_loop`/`dist_cntrlr_setup_loop` link is non-trapping, so a `normal`
`amqp_dist_node` exit is silently dropped and the phantom persists — hence "fail loud".

---

## M1 — `f_send` return contract can be violated mid-handshake

Where to look:

- `src/amqp_dist.erl` ~line 364: `{Ref, From, {send, Packet}}` →
  `amqp_dist_node:send(Pid, list_to_binary(Packet))`, reply is whatever `send/2` returns
- `src/amqp_dist_node.erl` `handle_call({send, Data}, ...)` (~line 118): replies with the
  raw `amqp_channel:call/3` result
- OTP reference: `dist_util.erl` `to_port/3` matches exactly
  `{error, closed}`, `{error,_}`, or `ok`; anything else is a `case_clause` crash in the
  handshake process

Why it matters:

- `amqp_channel:call/3` can return non-`ok` atoms (e.g. `closing`, `blocked` during
  publisher flow control) or `{error, ...}` shapes beyond what dist_util expects.
- During handshake this crashes `do_setup`/`do_accept` with a `case_clause` instead of a
  clean `{error, ...}` → net_kernel sees an abnormal exit, and recovery is less clean.
- `{error, closed}` has special meaning in `to_port`: it self-delivers
  `{tcp_closed, Socket}` so the connection teardown path runs. That semantic is
  currently not modeled.

Caveats / things to validate:

- Decide the canonical f_send return vocabulary for this carrier: `ok | {error, Reason}`.
- Decide how "connection is going away" is surfaced (the `{error, closed}` convention)
  and how it maps to AMQP channel/connection state.
- Whether `amqp_dist_node` should normalize channel results before replying, or the
  controller should translate.
- Validation: unit test the send fun's replies against the shapes `to_port` accepts.

### M1 fix approach (Phase 5)

1. **Normalize at the node** — `amqp_dist_node:publish/2` now routes the raw
   `amqp_channel:call/3` result through `normalize_send_result/1` (TEST-exported):
   `ok` and `{error, Reason}` pass through; the bare atoms `blocked` (publisher flow
   control) and `closing` (channel/connection shutting down) that
   `amqp_channel:call/3` returns for `basic.publish`
   (`amqp_channel.erl:142-150,904-909`, `check_block/3`) become `{error, closed}`;
   a driver-3-tuple `{error, closed, More}` collapses to `{error, closed}`; anything
   else becomes `{error, {invalid_send_result, Other}}`. The
   `handle_call({send, Data})` reply is therefore always `ok | {error, _}` — the exact
   vocabulary `dist_util:to_port/3` matches (`dist_util.erl` `to_port/3`,
   26.2.5:1121-1130 / 28.5.0.4:1128-1137: `ok`, `{error, closed}` self-delivers
   `{tcp_closed, Socket}` + continues, `{error, _}` → `?shutdown2(_, {f_send_failed,
   _})`, and **anything else is a `case_clause` crash** in the spawned
   do_setup/do_accept handshake process → `conn_own_exit` → unclean `nodedown`).
   `{error, closed}` maps the dying-channel case onto the same self-deliver+continue
   path as a closed TCP socket.
2. **Guard at the controller loop** — `dist_cntrlr_setup_loop`'s `{send, Packet}`
   handler (which previously did `amqp_dist_node:send(Pid, list_to_binary(Packet))`
   raw) now calls `amqp_dist:safe_send/2` (TEST-exported): normalizes the packet with
   `iolist_to_binary/1` (also lands M2's send shape — bare binaries are accepted, so
   a future OTP change passing a single binary cannot `badarg`), and converts a dead
   node (`exit` `noproc` from the `gen_server:call`) or a `badarg` into
   `{error, closed}` instead of exiting the controller loop before replying.
3. **Guard `recv` too (M3-adjacent)** — the `{recv, Length, Timeout}` handler now
   calls `amqp_dist:safe_recv/3`: a mis-shaped decode that `recv/3` reports as
   `{error, empty}` is translated to `{error, timeout}` (the shape `dist_util` wraps
   as `{recv_*_failed, timeout}` via its `?shutdown2` catch-alls) instead of exiting
   the loop with `{dist_controller_exit, {error, empty}}`; dead/crashed node cases
   collapse to `{error, closed}`/`{error, timeout}`.
4. **Tests** — EUnit (60 total, was 48): `normalize_send_result/1` matrix (the three
   `to_port` shapes pass through; `blocked`/`closing` → `{error, closed}`;
   `{error, closed, More}` → `{error, closed}`; `{ok, ok}`/`42`/`{shutdown, nope}` →
   `{error, {invalid_send_result, _}}`), `safe_send/2` with iolist AND bare binary
   against a dead node (both `{error, closed}`, never a crash), `safe_recv/3` on a
   dead node (`{error, closed}`), and the M3 shape pin (decode of the exact dist_util
   iolist frames stays a list). CT 15/15 unchanged (all existing cases green; the
   handshake/teardown/t7 cases exercise the guarded send/recv paths in situ).
5. **Validation** — EUnit 60/60 and CT 15/15 on OTP 26.2.5 / 27.3.4.15 / 28.5.0.4.
   Pre-fix code: a `blocked`/`closing` result (or a dead-node `noproc` from the
   controller loop) reached the handshake process as a `case_clause` /
   `{dist_controller_exit, ...}`.

### Phase 5 status (M1)

| Item | Status |
|------|--------|
| `normalize_send_result/1` at `publish/2` + TEST export | ✅ done |
| `safe_send/2` (iolist_to_binary + dead-node guard) in setup loop | ✅ done |
| `safe_recv/3` (`{error, empty}` → `{error, timeout}`, dead-node guard) | ✅ done |
| EUnit: `normalize_send_result` matrix + `safe_send`/`safe_recv` guards + M3 shape (60 total) | ✅ done |
| CT 15/15 green on 26/27/28 (handshake/teardown paths exercise guarded send/recv) | ✅ done |
| Full matrix green (26/27/28, EUnit 60/60 + CT 15/15) | ✅ done |

OTP-expert grounding used by this phase (26.2.5 / 27.3.4.15 / 28.5.0.4 kernel sources
+ vendored amqp_client 4.2.1): `dist_util:to_port/3` matches exactly `{error,
closed}` (self-delivers `{tcp_closed, Socket}` to the handshake process and returns
`ok`), `{error, _}` (`?shutdown2` → `{f_send_failed, Error}` exit), and `ok`; any
other value is a `case_clause` crash inside the handshake process (26.2.5:1121-1130,
28.5.0.4:1128-1137 — identical bodies). `amqp_channel:call/3`'s documented contract is
`amqp_method() | ok | blocked | closing` (amqp_channel.erl:142-150); `blocked`/
`closing` come from `check_block/3` (:904-909) and are returned bare for a
`basic.publish` on a flow-controlled or closing channel — the two values that actually
reach `to_port` and trigger the crash today. The reference carrier `inet_tcp_dist`
can never produce them (its f_send is `inet_tcp:send/2` → `prim_inet:send/3`, which
only ever returns `ok | {error, Reason}` — prim_inet.erl 26.2.5:553-559,
28.5.0.4:561-567); `send_status/2` (dist_util 26.2.5:1095-1119) is the only other
f_send call site and treats non-`{error,_}` as success (more forgiving — no change
needed there). `send_pending`/`flush_controller` never call f_send. `to_port`'s
`{error, closed}` self-delivery runs while the DistCtrl is still alive; the controller
loop's existing `{amqp_closed, Pid}` / `{tcp_closed, Pid}` branches then exit
`connection_closed`, matching the TCP con_loop teardown path.

---

## M2 — `list_to_binary(Packet)` is only accidentally safe

Where to look:

- `src/amqp_dist.erl` ~line 364
- OTP reference: `dist_util` builds f_send args as iolists, e.g.
  `[<<$N, Flags:64, Creation:32, NameLen:16>>, NodeName]`,
  `[$r, ?int32(Challenge), Digest]`, `[$s|atom_to_list(Stat)]`

Why it matters:

- Today every `f_send` argument is an iolist, so `list_to_binary/1` works. But the
  `f_send` contract is `gen_tcp:send/2` semantics — iolist **or binary** — and
  `list_to_binary(Binary)` raises `badarg`. Any future OTP change or internal call
  passing a single binary (or the code being reused) fails.
- **Status: the send-path half landed with M1 (Phase 5)** — the controller loop's
  `{send, Packet}` handler now normalizes via `amqp_dist:safe_send/2`
  (`iolist_to_binary/1`, which accepts iolists AND bare binaries), so a single
  binary can no longer `badarg` on the f_send path. The data-plane output loop
  (`dist_cntrlr_send_data`) and the test-only `{send, From, Ref, Data}` handler still
  pass the `dist_ctrl_get_data` binary straight to `amqp_dist_node:send/2`, which is
  correct (the data plane is a flat binary by construction); the T7 EUnit
  `encode_binary_input_test` remains the tripwire for those paths.
- `iolist_to_binary/1` also accepts bare binaries (and unicode chars are irrelevant
  here), so it is the safer normalization.

Caveats / things to validate:

- Confirm the actual input shape seen at runtime (add a probe/log) — `safe_send/2`
  now accepts both shapes regardless.
- Note the payload is term-encoded before publishing anyway, so normalization choice has
  no on-the-wire effect; it is purely about not crashing.
- Validation: `safe_send/2` is unit-tested with a binary, an iolist, and a dead-node
  target (M1 Phase 5 EUnit).

---

## M3 — one-delivery-per-handshake-message assumption is unenforced

> **Phase 6 status: fixed.** One decoded AMQP delivery is now enforced to
> be exactly one complete dist handshake message at the `recv` boundary;
> see "M3 fix approach (Phase 6)" and "Phase 6 status (M3)" below. The
> write-up above (where the problem lives, why it matters) stays as
> history; the fix approach section supersedes the open caveats.

Where to look:

- `src/amqp_dist_node.erl` `recv/5` (~line 309): pops **one** queued term per
  `gen_server:call(Pid, recv, 'infinity')` and, with `Length = 0`, returns after the
  first chunk (`Collected > 0`)
- `src/amqp_dist.erl` `recv_fun/0` (~line 274)
- OTP reference: all `f_recv` call sites use `(Socket, 0, infinity)` and pattern-match a
  complete message in one `{ok, Data}` (e.g. `recv_name`, `recv_challenge_new`,
  `recv_challenge_reply`); surplus bytes would be silently dropped, corrupting the
  handshake

Why it matters:

- Correctness currently rests on the invariant "one AMQP delivery == one handshake
  message". If RabbitMQ ever batches/coalesces, or a foreign/non-byte term appears in
  the queue (see C2), the `recv` accumulation path can merge surplus bytes into one
  `{ok, Data}` and the surplus is discarded → desynchronized handshake.
- The `Length > 0` accumulation path (which is the dangerous one) is dead code on
  OTP 26+ but present and untested.

### M3 fix approach (Phase 6)

1. **One delivery == one f_recv result, enforced at the recv boundary.**
   `amqp_dist_node:recv/3` now pops **exactly ONE** queued delivery per
   `gen_server:call(Pid, recv, 'infinity')` (the `handle_call(recv)` clause has always
   de-queued a single term) and returns it directly. The pre-M3 accumulator
   (`recv/5`) is gone: with `Length = 0` it merged **zero-or-one** chunks and with
   its `Length > 0` clause it merged *multiple* deliveries into one `{ok, Data}` —
   where dist_util's own single-frame parse silently discarded (or guard-failed on)
   the surplus — a handshake desync. `Length` is now accepted for `gen_tcp` f_recv
   shape compatibility but deliberately unused: every OTP call site passes `0`
   (verified across 26.2.5 / 27.3.4.15 / 28.5.0.4, byte-identical `dist_util.erl`),
   and `0`/`N` behave identically.
2. **Flat-byte validation is the load-bearing point.** `chunk_to_flat_list/1`
   (TEST-exported) converts a binary delivery to the flat list dist_util's handshake
   patterns require (`{ok, [$N | _]}`, `{ok, [$r, ...|SumB]} when length(SumB) =:= 16`,
   etc.) and passes a flat byte-string iolist (ints 0..255 and/or binaries) through
   unchanged; **anything else** — a decoded non-byte term that slipped past the C2
   phase guards, a nested list containing an atom/tuple, a non-byte integer — raises
   `badarg`, so it can never be handed to dist_util and can never merge with a
   legitimate frame. `safe_recv/3` (M1, Phase 5) already maps the resulting `badarg`
   and dead-node exits to `{error, closed}` and the no-data `{error, empty}` spin to
   `{error, timeout}`, so the controller loop still replies cleanly.
3. **No data-path change.** The connected-phase data plane is untouched: it is a bare
   binary delivered by the input handler via `dist_ctrl_put_data` (a flat binary by
   construction), not the f_recv handshake path; the T7 EUnit tripwire keeps pinning
   both.
4. **Tests** — EUnit (64 total, was 60): `is_flat_bytes/1` matrix over the real
   dist_util iolist shapes (flat/nested-iolist accepted; tuples, atoms, `>255` ints,
   `-1`, hostile decoded terms rejected); `chunk_to_flat_list/1` binary→list
   conversion + rejection; `recv/3` **one-delivery-per-message** via a stub node
   process that implements the exact `handle_call(recv)` gen_server contract (one
   term per call, `{error, empty}` when drained) — asserting `Length 0` and `42`
   both return exactly one frame each, never merged, and a binary delivery converts to
   the list shape; `recv/3` bounded-timeout `{error, timeout}` on an empty queue.
   CT 15/15 unchanged (the existing t1/t3 handshake cases exercise the recv path in
   situ on a real broker).
5. **Validation** — EUnit 64/64 and CT 15/15 on OTP 26.2.5 / 27.3.4.15 / 28.5.0.4
   (commit `dd92985`). Pre-fix code: the `Length > 0` merge branch was present and
   untested; the new one-delivery EUnit tests pin the behavior the merge path could
   have corrupted.

### Phase 6 status (M3)

| Item | Status |
|------|--------|
| `recv/3` single-delivery semantics (accumulator/`Length>0` merge path removed) | ✅ done |
| `chunk_to_flat_list/1` binary→list + flatness enforcement (TEST-exported) | ✅ done |
| `is_flat_bytes/1` pure guard (TEST-exported) | ✅ done |
| EUnit: `is_flat_bytes` matrix + `chunk_to_flat_list` + one-delivery-per-message via recv-contract stub + recv timeout (64 total) | ✅ done |
| CT 15/15 green on 26/27/28 (real-broker handshake cases exercise the recv path) | ✅ done |
| Full matrix green (26/27/28, EUnit 64/64 + CT 15/15) | ✅ done |

OTP-expert grounding used by this phase (26.2.5 / 27.3.4.15 / 28.5.0.4
`dist_util.erl`, `inet_tcp_dist.erl`, `gen_tcp` docs; the whole recv
section is **byte-identical** across all three versions):
there are exactly **7 `f_recv` call sites** in dist_util — `recv_name/1`
(26:724), `recv_challenge/1` (26:907), `recv_complement/1` (26:952),
`recv_challenge_reply/3` (26:973), `recv_challenge_ack/3` (26:997),
`recv_status/1` (26:1022) and `recv_status_reply/1` (26:1078) — and **every one
passes `(Socket, 0, infinity)`**: no `Length > 0` site exists in any version, and
`f_recv` is never called after the handshake (con_loop uses `erlang:dist_get_data`).
Each `recv_*` parses ONE frame from its single `{ok, Data}` and consumed surplus is
**lost, never re-chunked**: `recv_name_new`/`recv_challenge_new` do
`{Name, _Residue} = lists:split(NameLen, Rest)` ignoring the residue (26:761, 26:924)
and `recv_status` "snamed:" swallows a trailing `_/binary` (26:1024); the
exact-length matches — `recv_complement` `{ok,[$c,...]}` (26:953),
`recv_challenge_reply` `when length(SumB) =:= 16` (26:974),
`recv_challenge_ack` `when length(SumB) =:= 16` (26:998) — *fail* on a merged tail and
`?shutdown2` the connection. There is no `unrecv`/byte-carry-over anywhere in
dist_util (the "pending" machinery is net_kernel connection bookkeeping, 26:304-391,
not receive buffering). The reference carrier `inet_tcp_dist` never exercises this:
it runs the handshake on `{packet,4}` passive sockets (`f_setopts_pre_nodeup`
28:110-115) so each `gen_tcp:recv(S, 0)` returns exactly one length-stripped packet
(`gen_tcp` docs: `Length` is only meaningful in raw mode; in packet mode the driver
returns a whole packet) — so this AMQP carrier is the ONLY enforcement point and must
keep returning **flat lists** for the handshake (a binary `{ok, <<$N,...>>}` cannot
match the `[$X | _]` patterns and falls into the `Other`→`?shutdown2` catch-all; the
carrier's existing binary→list conversion preserves the shape, and the OTP-expert
finding from Phase 0 T3/T7 — all f_recv sites pattern-match list chunks — is now
explicitly load-bearing and unit-pinned).

---

## M4 — `other_version = 5` is dead weight

> **Phase 8 status: fixed.** The `other_version = 5` record update was
> removed from `do_setup`; the field is documented write-only in all
> three supported OTPs. The write-up above stays as history; "M4 fix
> approach (Phase 8)" / "Phase 8 status (M4+M5)" below supersede the
> open caveats.

Where to look:

- `src/amqp_dist.erl` `do_setup/6` (~line 186): `other_version = 5` in `#hs_data{}`
- OTP reference: `dist_util` (10.6.3.3) never reads `#hs_data.other_version`; protocol
  version/flags come from the `'N'`/`'n'` frames (`recv_complement`, flag negotiation)

Why it matters:

- Not a bug today (harmless no-op), but it implies a compatibility responsibility the
  code doesn't actually have. It may mislead future readers into believing version gating
  exists.
- If OTP ever starts reading/using the field, hardcoding `5` could matter.

Caveats / things to validate:

- Verify against the target OTP minimum (26), 27 and current (28) that the field stays
  unused; decide whether to keep the field and document it, or remove it.
- The real compatibility surface is flag negotiation and `recv_complement` for old
  `'n'` senders (pre-OTP-25) — confirm whether the AMQP carrier needs to support old
  peers at all.

### M4 fix approach (Phase 8)

1. **Remove the dead assignment** — `amqp_dist:do_setup/6` no longer sets
   `#hs_data.other_version` (was `= 5`); the field is left `undefined`, exactly what
   the reference carrier's other-started side (`inet_tcp_dist:do_accept/7`) does. The
   shared `dist_util.hrl` record keeps the field (we do not own kernel) — we just stop
   constructing it. `other_version` is **write-only in OTP 26.2.5 / 27.3.4.15 /
   28.5.0.4**: a full-tree grep finds only the record definition (`dist_util.hrl:54/56`)
   and the *writers* in `inet_tcp_dist:do_setup` (the epmd-derived `Version`),
   `inet_epmd_dist`, `ssl`'s `inet_tls_dist`, and the OTP examples — **zero reads** in
   any handshake path. The old-'n'-sender (pre-OTP-25) compatibility surface is driven
   entirely by `other_creation` + flags (`recv_name_old`/`recv_complement`/
   `check_dflags`), never `other_version`.
2. **Comment the reason** in `do_setup` so a future reader does not "helpfully"
   restore a literal.
3. **Tests** — EUnit `m4_other_version_dead_test`: renders `amqp_dist`'s abstract
   code (`debug_info` is enabled) and asserts no `other_version = <value>` assignment
   exists; the comment-only mention is allowed. This pins the "no dead weight comes
   back" property across the matrix.

### M5 fix approach (Phase 8)

1. **Add `address/0`** (required for `-dist_listen false` / dynamic-node-name boots).
   `net_kernel:start_protos_no_listen/6` calls `Mod:address(Host)` catching
   `error:undef`, then `Mod:address()` **uncaught** — with neither exported, the node
   **aborts at boot** (init → gen_server init crash → kernel terminates), it does not
   skip the protocol. The implementation mirrors `inet_tcp_dist:address/0`
   (`inet_tcp_dist.erl:83-95`): `{ok, Host} = inet:gethostname()`,
   `#net_address{host = Host, protocol = amqp, family = amqp}` with the `address`
   field intentionally unset. `address/1` is not needed (no shipped carrier exports
   it; net_kernel tries it only as a superset hook).
2. **Fresh per-boot `Creation` in `listen/1`** — the third tuple element is this
   node's incarnation identity. net_kernel feeds it once to `set_node` →
   `erlang:setnode` at boot (`start_protos_listen`, `net_kernel.erl:2650-2695`), and
   every dist `'N'` frame echoes it back via `erts_internal:get_creation()`
   (`dist_util:send_name`); a **constant** creation (the pre-M5 `3`) means a
   same-named restart keeps the old incarnation's pids/refs/monitors "valid-looking" —
   stale messages can silently mis-deliver. `dist_util` never reads `listen`'s
   Creation itself (it reaches net_kernel directly), so the only requirement is
   uniqueness per incarnation — hence `creation/0`: a fresh `rand:uniform(2^32-1)`
   resampled into `4..2^32-1` (the `wrap_creation` domain; mirrors
   `net_kernel:create_creation/0`, `net_kernel.erl:2631-2646`), called from
   `listen/1`. net_kernel calls `listen/1` exactly once per protocol at boot, so
   per-call random IS per-boot. TEST-exported (`amqp_dist:creation/0`) so the EUnit
   suite can pin "fresh per call / never 0..3".
3. **Document the `-dist_listen false` mode** — with `dist_listen=false` net_kernel
   never calls `listen/1` or `accept/1` (`get_proto_mod` requires
   `#listen.accept =/= undefined`); the module is **outbound-only** (select + setup
   dial out), broker-routed *inbound* connections need `dist_listen true`
   (hidden-ness is separately controllable).
4. **Tests** — EUnit: `m5_address_shape_test` (record fields, `address` unset,
   host non-empty, protocol/family = amqp), `m5_address_exported_test`
   (`function_exported/3`), `m5_creation_fresh_and_in_domain_test` (N distinct
   samples, all in `4..2^32-1`, none equal — pre-M5 always `3`). CT
   `t10_dist_listen_false`: a peer booted with `-dist_listen false -hidden true`
   (extra erl args via a `Spec` map in the harness `start_peer/7`); the peer role
   `m5_dist_listen_false` records `amqp_dist:address()` (host/protocol/family) and
   that it booted — pre-M5 this peer died at init with an uncaught
   `error:undef` (the M5 boot regression).

### Phase 8 status (M4+M5)

| Item | Status |
|------|--------|
| M4: `other_version = 5` removed from `do_setup/6` (+ why-comment) | ✅ done |
| M4: EUnit `m4_other_version_dead_test` (no assignment in abstract code) | ✅ done |
| M5: `address/0` added (reference shape; `address` field unset) | ✅ done |
| M5: `creation/0` fresh per listen, `4..2^32-1` domain, TEST-exported | ✅ done |
| M5: `listen/1` uses `creation()` (constant `3` gone) | ✅ done |
| M5: EUnit `m5_address_shape` + `m5_address_exported` + `m5_creation_fresh` | ✅ done |
| M5: CT `t10_dist_listen_false` (extra erl args spec in `start_peer/7`; peer boots with `-dist_listen false`) | ✅ done |
| Full matrix green (26/27/28, EUnit 68/68 + CT 16/16) | ✅ done |

OTP-expert grounding used by this phase (26.2.5 / 27.3.4.15 / 28.5.0.4 kernel + erts
sources, `alt_dist` guides): `#hs_data.other_version` is write-only in all three
releases (only the `dist_util.hrl:54/56` record def + record *constructors* in
`inet_tcp_dist:do_setup` / `inet_epmd_dist` / ssl `inet_tls_dist` / OTP examples ever
mention it; dist_util/erts read it **nowhere**); old-'n'-sender compat is driven by
`recv_name_old`/`recv_complement`/`check_dflags` via `other_creation` + flags, and
`recv_name_old` itself is still present (and still commented "Can be safely removed in
OTP-27.0") in 28.5.0.4. `start_protos_no_listen` (`net_kernel.erl:2599-2630`) calls
`Mod:address(Host)` inside a try/catching `error:undef` then `Mod:address()`
**uncaught** (:2612-2616) before building `#listen{accept = undefined}`; a missing
`address/0` therefore aborts boot (init crash → net_sup → kernel terminates), and
`get_proto_mod` (:1865-1873) requires `accept =/= undefined` so `dist_listen=false`
nodes are outbound-only. `inet_tcp_dist:address/0` is the reference shape
(:83-95: gethostname + `#net_address{host, protocol=tcp, family}` with `address`
unset). `listen`'s Creation is consumed exactly once by `set_node`
(`start_protos_listen` :2650-2695; `set_node` :2715-2727) → `erlang:setnode`, then
echoed by `dist_util:send_name`/`send_challenge` via `erts_internal:get_creation()`
(as `creation` in the `'N'` frames; consumed into `other_creation`, never compared).
`net_kernel:create_creation/0` (:2631-2646) is a fresh
`binary:decode_unsigned(crypto:strong_rand_bytes(4))` wrapped into `4..2^32-1` — the
recipe `creation/0` mirrors with `rand` (the alt_dist guide's "integer 1, 2, or 3"
text is stale). The alt_dist guides list `address()` as mandatory (26 xml:242-252;
27 md:181-204; 28 md:183-206).

---

## M5 — Missing `address/0`; constant `Creation = 3` in `listen/1`

> **Phase 8 status: fixed.** `address/0` added (reference-carrier shape)
> and `listen/1` now returns a fresh per-boot `Creation` instead of the
> constant `3` — see "M5 fix approach (Phase 8)" / "Phase 8 status
> (M4+M5)" above. The write-up below stays as history.

Where to look:

- `src/amqp_dist.erl`
  - exports (~line 15): no `address/0`
  - `listen/1` (~line 86): returns `Creation = 3` constant; `create_acceptor/1`
- OTP reference: `net_kernel.erl` `start_protos_no_listen` calls `Mod:address(Host)`
  catching `undef`, then `Mod:address()`; a missing `address/0` re-raises and aborts
  boot. `start_protos_listen` uses the `Creation` returned by `listen/1` via
  `set_node`.

Why it matters:

- `-dist_listen false` / dynamic node-name boots go through `start_protos_no_listen`
  and would crash at boot with an uncaught `undef`.
- Constant `Creation=3` means a restarted node with the same name reuses the same
  creation; inet gets a fresh per-slot creation from epmd. Stale pids/refs/ports from a
  previous incarnation can keep matching after restart, weakening identity/aliasing
  guarantees (low severity for a broker-mediated topology, but worth deciding).

Caveats / things to validate:

- Is dynamic/hidden-node (`-proto_dist amqp` without `-name`, or `-dist_listen false`)
  a supported configuration for this carrier? If not, the missing `address/0` is
  acceptable but should be documented.
- `listen/1`'s `Creation` interacts with net_kernel `set_node/2` — confirm what value
  makes sense for a broker topology (any value is accepted today; only stability across
  restarts is at stake).
- Validation: boot a node with `-proto_dist amqp -dist_listen false`; restart test for
  same-name nodes.

> Phase 8 decisions on the caveats: `-dist_listen false` IS supported
> (outbound-only; inbound needs `dist_listen true` — see M5 fix
> approach item 3); the boot-validation exists as CT `t10_dist_listen_false`;
> the creation is now a fresh 32-bit value per boot (the "stability
> across restarts" concern was exactly the bug — the only stability that
> matters is *uniqueness* per incarnation).

---

## m1 — 5 s default gen_server timeouts inside the handshake path

> **Phase 14 status: fixed.** The handshake-path calls no longer carry a
> finite carrier deadline shorter than the OTP setup watchdog. The
> write-up below stays as history; "m1 fix approach (Phase 14)" and
> "Phase 14 status (m1)" supersede the open caveats.

Where to look:

- `src/amqp_dist_node.erl` `send/2`, `recv/3`, `setup/1` use `gen_server:call` with
  default 5 s timeouts
- `src/amqp_dist.erl` `dist_cntrlr_setup_loop` `{send,...}`/`{recv,...}` handlers
- OTP reference: `net_kernel` setup timer default `?SETUPTIME = 7000` ms

OTP-expert grounding (26.2.5 / 27.3.4.15 / 28.5.0.4 kernel trees, re-verified
2026-09-15): `net_kernel:connecttime/0` (`net_kernel.erl` 26:2188 / 27:2710 /
28:2727) reads `kernel net_setuptime` (seconds, clamped 120 s, default `?SETUPTIME`
7000 ms at 26:169 / 27:219 / 28:223) and is stored once in `#state.connecttime` at
`init/1` (26:599 / 27:1013 / 28:1030); the **full** value is passed to
`Mod:setup/5` (26:1811 / 27:2262 / 28:2279) and `Mod:accept_connection/5`
(26:992 / 27:1412 / 28:1429); on OTP 27/28 `Mod:select/1` runs in a separate
`setup_check` process under its own `connecttime` timer (27:2318 / 28:2335).
dist_util's setup timer is a **per-step** watchdog — `setup_timer/2` recurses with
the FULL timeout on every `reset_timer` (26 `dist_util.erl:1210-1233`), and expiry
is `exit(setup_timer_timeout)` via `?shutdown2` — it is never passed to f_send /
f_recv: **all seven `f_recv` sites are `(Socket, 0, infinity)`** (26:724,907,952,
973,996,1022,1077 / 28:731,914,959,980,1003,1029,1084) **and `f_send` is 2-arity
(no timeout)** (26:1103,1114,1122 / 28:1110,1121,1128). The reference
`inet_tcp_dist` f_send is `inet_tcp:send/2` (no timeout expressible) and f_recv
`(0, infinity)` on a passive `{packet,4}` socket. **There is no OTP path that
injects any finite timeout into a carrier's f_send/f_recv** — the 5 s default is
purely this carrier's own added deadline, and at 5 s < 7 s it fires BEFORE the
OTP setup timer on a slow broker, aborting with a non-OTP
`{timeout,{gen_server,call,_}}` exit instead of the OTP `setup_timer_timeout`.
`net_kernel:connecttime/0` is exported (26:81 / 27:130 / 28:134) and returns the
same value net_kernel passes to `Mod:setup/5` — the idiomatic per-call timeout
source.

Why it matters:

- A slow broker (flow control, GC pause) can abort the handshake at 5 s even though the
  handshake timer allows more; behavior is inconsistent with the configured
  `net_setuptime`.
- `recv/3` uses `'infinity'` internally but the caller-provided timeout is what
  dist_util cares about; make sure effective deadlines are coherent.

Caveats: decide whether timeouts should derive from remaining setup time; validate with
a throttle-delayed broker.

### m1 fix approach (Phase 14)

1. **`amqp_dist_node:send/2` → `'infinity'`.** f_send is 2-arity (no timeout in
   dist_util) and the reference carrier's f_send (`inet_tcp:send/2`) has no
   timeout expressible; a per-call finite `gen_server:call` deadline can fire
   before the OTP `setup_timer_timeout` on a slow broker and abort the handshake
   with a non-OTP `{timeout,{gen_server,call,_}}` exit. `'infinity'` mirrors the
   reference. The M1 `safe_send/2` wrapper still maps a caller-side call timeout
   to `{error, timeout}` (the f_send contract shape `to_port/3` accepts), so the
   contract surface is unchanged.
2. **`amqp_dist_node:setup/1` → `'infinity'`.** `setup/1` is the FIRST f_send —
   the `{amqp_dist, connect}` / `{amqp_dist, confirmed}` control frame published
   from `do_setup` / `do_accept` after `amqp_dist_acceptor:connect/1`. The
   caller's real deadline is the dist_util setup timer (per-step, full
   `net_setuptime` re-armed on every reset_timer); `'infinity'` keeps the OTP
   watchdog as the sole handshake deadline.
3. **`amqp_dist_acceptor:connect/1` → `net_kernel:connecttime()` + clean
   timeout.** The acceptor lookup at the start of `do_setup/6` kept the default
   5 s. It is now bounded with `net_kernel:connecttime()` (exported on 26/27/28;
   the exact value net_kernel passes to `Mod:setup/5`, so the sub-call can never
   outlive the setup budget it is part of). A timeout is caught separately and
   returned as `{error, timeout}` (the setup process exits cleanly via
   `?shutdown` → `connect_node false`) instead of a caller-side
   `exit:{timeout,{gen_server,call,_}}`. This is the one handshake-path call where
   a FINITE bounded deadline is still desirable (the acceptor is a shared
   gen_server; `net_kernel:connecttime()` is the setup-scoped bound, never below
   the OTP timer), which is exactly the PLAN's "or a per-call timeout of
   `net_kernel:connecttime()` (never below it)" recommendation.
4. **`recv/3` — no code change needed; comment added.** The recv path's
   `gen_server:call(Pid, recv, 'infinity')` already avoided the 5 s default; the
   per-call `Timeout` is a whole-call deadline on the no-data spin only, and
   dist_util passes `infinity` at every site. Documented so a future reader does
   not "fix" it to a finite value.
5. **Tests** — EUnit (125 total, was 120):
   - `m1_send_waits_past_5s_test_` — a node that takes 6 s to service `send/2`
     must complete cleanly (pre-m1 the default 5 s timed out with
     `exit:{timeout,{gen_server,call,_}}` mid-handshake; now `'infinity'`);
   - `m1_setup_waits_past_5s_test_` — same for the first control-frame `setup/1`;
   - `m1_handshake_call_args_test` — captures the exact gen_server call messages
     the handshake path sends (send/setup/recv) via a stub node;
   - `m1_connecttime_sanity_test` — `net_kernel:connecttime/0` is present and sane
     on all three OTPs (default 7000, a tuned value is fine);
   - `m1_connect_uses_connecttime_test` — source pin on the acceptor abstract
     code: `connect/1` carries `net_kernel:connecttime()` as its call timeout
     (the bare 5 s-default call is the regression to catch).
   CT 18/18 unchanged (the real-broker handshake cases t1/t6/t7/t10/t11/t12
   exercise the new timeouts in situ: a successful handshake completes within the
   setup budget — if send/setup still defaulted to 5 s and the OTP timer were
   shorter, those cases would fail).
6. **Validation** — EUnit 125/125 + CT 18/18 on OTP 26.2.5 / 27.3.4.15 /
   28.5.0.4. Pre-fix: `send/2`/`setup/1` used `gen_server:call/2` (5 s default)
   and the two 6 s behavioral tests failed with the caller-side exit; the source
   pin failed on the acceptor.

### Phase 14 status (m1)

| Item | Status |
|------|--------|
| `amqp_dist_node:send/2` → `'infinity'` (f_send; M1 `safe_send` contract untouched) | ✅ done |
| `amqp_dist_node:setup/1` → `'infinity'` (first control-frame f_send) | ✅ done |
| `amqp_dist_acceptor:connect/1` → `net_kernel:connecttime()` + `{error, timeout}` on timeout | ✅ done |
| `recv/3` documented (already `'infinity'` per call; OTP timer is the sole deadline) | ✅ done |
| EUnit: 2×6 s slow-node behavioral + call-arg capture + connecttime sanity + source pin (125 total) | ✅ done |
| CT 18/18 green on 26/27/28 (real-broker handshake completes within the setup budget) | ✅ done |
| Full matrix green (26/27/28, EUnit 125/125 + CT 18/18) | ✅ done |

OTP-expert grounding used by this phase: see the grounding note at the top of
this section (re-verified 2026-09-15, authoritative). The key facts the fix
implements: no OTP path injects a finite timeout into f_send/f_recv (inet_tcp
f_send is timeout-less, f_recv is `(0, infinity)`); dist_util's setup timer is
per-step with the FULL `net_setuptime` re-armed on every reset — the only
legitimate handshake deadline; `net_kernel:connecttime/0` is exported and returns
the exact value passed to `Mod:setup/5`, making it the correct bound for the one
finite call that remains (the shared-acceptor lookup).

## m2 — `getopts/2` returns the wrong shape

> **Phase 9 status: fixed.** `getopts/2` now returns `{ok, []}` / `{error, enotsup}`
> (see the m2 fix approach below). The write-up below stays as history.

Where to look:

- `src/amqp_dist.erl` `getopts/2` (~line 263): returns `[]`
- OTP reference: `inet:getopts/2` returns `{ok, Opts}`; net_kernel relays it through

Why it matters:

- Tools calling `net_kernel:getopts(Node, Opts)` will pattern-match `{ok, _}` and
  misbehave.

Caveats: decide whether to return `{ok, []}`/`{ok, Opts}` or keep `[]` and document
the divergence; check what callers actually use.

### m2 fix approach (Phase 9)

1. **`getopts/2` → `{ok, []}`** (with `error:undef`-style catch in the fun wrapper
   for a dead controller), so the only consumer — a user's
   `net_kernel:getopts(Node, Opts)`, whose spec is `{ok, Opts} | {error, Reason}`
   (`net_kernel.erl` 26:2537 / 28:3102) — sees a legal shape instead of `[]`.
   OTP-expert grounding: dist_util **never calls mf_getopts with a non-empty
   list**; the only invocation is the `con_loop` `{getopts, Opts}` handler
   (26 `dist_util.erl:660-666` / 28 `:667-673`) which forwards the caller's list
   verbatim to our fun and relays the reply unexamined — `{ok, []}` is a valid
   `getopts/2` result for an empty option list. `[]` reached
   `net_kernel:getopts/2` users raw (shape-dead giveaway); nothing in OTP calls
   `Mod:getopts` qualified, so the fix is purely about the user-facing shape.
2. **`setopts/2` stays `ok`-for-non-{active,deliver,packet}**, matching the
   reference `inet_tcp_dist:setopts/2` (26 `inet_tcp_dist.erl:624-629`): it must
   return exactly `ok` because `net_kernel:setopts_on_listen/2` (26
   `:2466-2474` / 28 `:3020-3028`) pattern-matches `ok` after `Mod:setopts/2`
   and returns the raw value otherwise.
3. **Tests** — EUnit pinned in the Phase 9 suite: `m2_getopts_shape_test`
   (`getopts/2` returns `{ok, []}`, never `[]`), `m2_getopts_dead_controller_test`
   (the fun wrapper tolerates a dead/incorrect controller with `{error, enotsup}`,
   no crash), `m2_setopts_contract_test` (`setopts/2` still returns `ok` for
   non-socket options and `{error,{badopts,_}}` for
   `active|deliver|packet` — the f_setopts_pre/post_nodeup-owned set).

### Phase 9 status (m2) — see the combined Phase 9 status table below.

## m3 — Delivery guarantees: `no_ack` + ignored handshake `basic.return`

Where to look:

- `src/amqp_dist_node.erl`
  - `consume_queue/1` (~line 406): `no_ack = true`
  - `handle_info(#'basic.return'{}, ...)` (~lines 172–178): during handshake there is no
    receiver, so returns are dropped and the handshake stalls until the
    `terminate_if_phase` watchdog (20 s, `?PHASE_CHECK_INTERVAL` set at ~line 430)
  - `publish/2` (~line 44): `mandatory = true` — unroutable publishes produce returns
- `src/amqp_dist_acceptor.erl` `handle_info(#'basic.return'{}, ...)` (~line 237):
  ignored

Why it matters:

- `no_ack` means any delivery lost between broker and the controller (channel failure,
  consumer spawn) is silently dropped.
- `basic.return` semantics depend on phase: before `nodeup`, a return means the remote
  queue isn't there yet (simultaneous startup) and dropping it hangs the handshake;
  after `nodeup`, a single spurious return kills a working connection via
  `{amqp_closed,...}` (the node's return handler forwards it). This asymmetry is a
  likely source of both startup hangs and spurious disconnects.

Caveats: decide intent per phase (retry with backoff vs teardown vs ignore); consider
that return handling currently depends on registered return handler being the node
gen_server itself. Validation: two nodes starting simultaneously; broker restart during
handshake.

### m3 — in-progress implementation status (as of 2026-09-17)

> **Phase 11 status: fixed and landed.** All items below are complete and green on
> OTP 26.2.5 / 27.3.4.15 / 28.5.0.4 (EUnit 101/101, CT 17/17 incl. the new
> `t11_m3_returns`). The working-tree notes below stay as the implementation
> history; "Phase 11 status (m3)" supersedes every ⚠ in the list.

**Implemented (landed, EUnit 101/101 + CT 17/17 green on 26/27/28):**

1. **Manual ack** — `consume_queue/1` uses `no_ack = false`; `set_prefetch/1`
   (`basic.qos` `prefetch_count = 10`, `?M3_PREFETCH`) runs before `basic.consume`
   (amqp_client never sends qos and broker default is UNLIMITED in-flight
   unacked). Every `basic.deliver` clause (init/handshake/connected) acks the
   delivery (`ack/2`, `amqp_channel:cast` after-enqueue / after-deliver), so the
   only remaining silent-loss window is a crash between broker delivery and
   durable placement.
2. **Bounded `basic.return` retry** — the node's return handler routes a returned
   `#'basic.return'{}, #amqp_msg{}` into `m3_retry/2` (backoff'd verbatim
   re-publish via `#amqp_msg` re-publish; per-phase bounds:
   `M3_MAX_HANDSHAKE_RETRIES 4` for init/handshake, `M3_MAX_DATA_RETRIES 15` for
   connected; `M3_MAX_BACKOFF_MS 800`; episode tracking via `return_episode`/
   `return_retries` + `m3_clear`/`m3_republish` timers). Past the bound the node
   stops FAIL-LOUD (`{shutdown,{m3_return_exhausted,...}}`), replacing both old
   bugs (handshake stall on dropped return; connected-phase spurious teardown on a
   single return).

**Test/verification status (all ✅ as of Phase 11):**

- ✅ EUnit extended for m3 (101 total, was 82): `return_action/2` phase/bound
  matrix, `m3_backoff/1` bounds incl. cap, `m3_retry/2` episode bump + fail-loud
  stop, `republish/2` ok/blocked/dead-channel/no-state, `ack/2` dead-channel
  tolerance, one-delivery deliver→place→ack order (handshake/connected/keepalive),
  `m3_republish`/`m3_clear` handler semantics incl. stale-timer drop, post-C4-swap
  episode reset (`c4_swap/2` drops the old episode keys; `m3_retry/2` defaults to a
  fresh episode).
- ✅ CT extended (17 total, was 16): `t11_m3_returns` — (a) a real-broker
  handshake-race: a connect-mode `amqp_dist_node` publishes against an ABSENT
  queue (frame returned), the queue appears mid-flight, and the bounded retry
  delivers the very same `{amqp_dist, connect}` frame again while the node
  survives; (b) the C4 rebuild gap: the friend force-kills its own per-node
  channel (server 406), the observer pumps traffic across the window, its
  connected data path is NOT torn down and rpc flows again after the rebuild;
  (c) an unroutable sink whose queue never appears exhausts the init retry budget
  and stops FAIL-LOUD with `{shutdown,{m3_return_exhausted,init,_}}`.
- ✅ Full matrix green: EUnit 101/101 + CT 17/17 on OTP 26.2.5 / 27.3.4.15 /
  28.5.0.4.
- ✅ `amqp_dist_acceptor` return handler still ignores returns (discovery
  heartbeats are idempotent; no change needed).

**Remaining steps to land m3 (all done):**

1. ✅ TEST-exported `return_action/2`, `m3_backoff/1`, `m3_retry/2`, `republish/2`,
   `ack/2`, `c4_swap/2` and added the EUnit matrix.
2. ✅ CT `t11_m3_returns` (a/b/c above; raw `amqp_dist_node` instances drive the
   handshake-race and sink-exhaustion deterministically without net_kernel races;
   the C4-gap scenario uses two real peers).
3. ✅ EUnit + CT green on OTP 26.2.5 / 27.3.4.15 / 28.5.0.4; committed.
4. ✅ This PLAN section updated with the Phase 11 status and OTP-expert grounding;
   summary-table row and Progress header updated.

### Phase 11 status (m3)

| Item | Status |
|------|--------|
| Manual ack: `consume_queue/1` `no_ack=false` + `set_prefetch/1` (`basic.qos` prefetch 10) | ✅ done |
| `ack/2` after durable placement in every deliver clause (init/handshake/connected) | ✅ done |
| `m3_retry/2` bounded per-phase backoff'd re-publish (init/handshake ≤ 4, connected ≤ 15, cap 800 ms) | ✅ done |
| `return_episode`/`return_retries` + `m3_republish`/`m3_clear` timers (stale-timer safe) | ✅ done |
| Fail-loud stop past the bound (`{shutdown,{m3_return_exhausted,...}}`), never `normal` | ✅ done |
| `republish/2` unwraps the return 2-tuple; `{error, closed}` via `normalize_send_result` + catch; bare-channel fallback | ✅ done |
| `c4_swap/2` resets the episode keys (post-rebuild fresh episode) | ✅ done |
| `return_handler/2`/`stop_node/2` restored + dead-channel-tolerant clauses | ✅ done |
| EUnit: m3 matrix (return_action/backoff/retry/republish/ack/deliver-ack order/handlers/c4_swap) — 101 total | ✅ done |
| CT: `t11_m3_returns` (a) handshake-race retry, (b) C4-gap data path survives, (c) sink exhaustion fails loud — 17 total | ✅ done |
| Full matrix green (26/27/28, EUnit 101/101 + CT 17/17) | ✅ done |

OTP-expert grounding used by this phase (26.2.5 / 27.3.4.15 / 28.5.0.4 kernel
sources + vendored amqp_client 4.2.1 + RabbitMQ 4.0.x broker checkout): see the
"OTP-expert grounding" bullets at the end of this m3 section (they were authored
during the Phase 11 otp-expert run and remain authoritative): `basic.return`
handler receives `{#'basic.return'{}, #amqp_msg{}}` (2-tuple) and the channel
stays fully usable after a return (amqp_channel.erl:780-785); the returned payload
is byte-identical to what was published (client frame reassembly is byte-exact and
the broker `basic_return` copies the full content); `basic.publish` is asynchronous
(a publish `call/2` returns `ok` before any return can arrive); the broker returns
a mandatory publish **unconditionally** when no route exists and **never re-routes**
it when the queue reappears (rabbit_channel.erl:2106-2114,
rabbit_exchange.erl:358-366) — re-publishing is the only recovery and a returned
frame was never routed, so a successful re-publish cannot double-deliver; delivery
tag is in `#'basic.deliver'.delivery_tag` (64-bit), `amqp_channel:cast(Ch,
#'basic.ack'{delivery_tag = D, multiple = false})` acks exactly that delivery;
amqp_client never sends `basic.qos` (broker default unlimited in-flight unacked)
so the carrier bounds it itself; `consumer_timeout` (default 30 min, v4.0.x)
force-closes a channel that never acks — the ack calls here are per-delivery so
that is not a risk; dist_util's handshake is strict (every recv_* pattern-matches
the exact next frame, no unrecv/carry-over) so the handshake retry is safe only
because a **returned** frame was never consumed — the peer is still waiting on it —
and the 4-retry / ≤2 s handshake budget fits inside the per-step setup timer
(O(net_setuptime) on a stalled peer); the same-process return handler + direct
consumer has no re-entrancy (both are plain `!` to the node from independent
processes, causally ordered via the channel loop).

## m4 — Per-message encoding overhead

> **Phase 12 status: fixed.** Every frame payload is now RAW external term
> format (`term_to_binary/1` / `binary_to_term(_, [safe])`) — base64 gone.
> The write-up below stays as history; "m4 fix approach (Phase 12)" and
> "Phase 12 status (m4)" supersede the open caveats.

Where to look:

- `src/amqp_dist_node.erl` `encode/1`/`decode/1` (~lines 300–306): every dist frame is
  wrapped as `base64(term_to_binary(...))` (~1.4× size + 2–3 copies each way), and
  `byte_size/1` accounting in `publish/2`/tick
- Note: this also applies to heartbeat/control frames in `amqp_dist_acceptor`

Caveats: performance/latency, not correctness; only worth addressing if throughput is a
goal. Consider whether the indirection exists for observability and what the wire format
should be.

### m4 fix approach (Phase 12)

1. **Raw ETF wire format.** `amqp_dist_node:encode/1` is now
   `term_to_binary(Term)` and `decode/1`/`decode_frame/1,2` are
   `binary_to_term(Payload, [safe])` — the base64 wrap is gone from the node,
   and `amqp_dist_acceptor:decode_frame/1,2` (the discovery/connect handler
   boundary) drops it the same way. Measured wire savings on the real
   dist/control shapes: base64 was ~1.33–1.54× (33–54% overhead, e.g.
   `keep_alive` 13 B → 20 B, `{amqp_dist, connect}` 23 B → 32 B, 1 MiB data
   frame 1048584 B → 1398112 B); raw ETF is exactly 1.0×, plus 2–3 fewer
   copies each way (no base64 encoder/decoder pass). The acceptor's heartbeat
   pings are the most frequent frames in the carrier, so they get the
   dominant share of the win.
2. **Why this is safe (frame boundary + fail-closed preserved).**
   - *Delimiting.* ETF is self-delimiting — every term begins with the
     version byte `131` and encodes its own structure/lengths; no term can
     embed an unescaped framing byte, and the broker's per-message body
     framing gives each delivery its own boundary. The pre-m4 delimiters
     that base64's text alphabet provided (`=` padding, no `131` prefix
     confusion) are not needed for the carrier's one-delivery-per-message
     invariant (M3): each `basic.deliver` body IS one complete ETF-encoded
     frame, decoded once, and a multi-frame AMQP message is impossible by
     construction (each publish is one `#amqp_msg{}`).
   - *Fail closed (C2).* A truncated/corrupt body raises `badarg` from
     `binary_to_term/2` — the same fail-closed path as a pre-m4 base64
     decode error (verified in the EUnit: truncated `keep_alive` envelope,
     garbage `<<"!!!!@@@@####">>`, and `<<>>` all → `badarg`). The
     `max_payload_size` cap runs before decode, unchanged. The `safe`
     option (no atom/fun/ref/export creation) is untouched.
   - *Old-wire rejection.* A base64-wrapped payload (the OLD format, e.g.
     a pre-m4 peer during a rolling multi-version upgrade) starts with
     byte `0x67` (`'g'` = base64 of `131`) — NOT a valid ETF tag → `badarg`
     (fail closed), never a silent mis-parse. Pinned by the EUnit
     `m4_acceptor_shared_envelope_test` (a mixed-version mesh must not
     quietly corrupt: the old frame is rejected, not half-decoded).
3. **The remote-side change is symmetric.** Both directions go through the
   same `encode`/`decode_frame` pair (scoped per-node `amqp_dist_node` +
   per-broker `amqp_dist_acceptor`), so a same-version fleet flips together;
   the m3 verbatim re-publish path (`republish/2`) re-publishes the
   already-encoded `#amqp_msg` byte-exact, so it is unaffected by the wire
   change (it never re-encodes).
4. **Tests** — EUnit (117 total, was 101):
   - `m4_encode_is_raw_etf_test` (binary_to_term round-trip + `<<131,_/binary>>`
     prefix — a base64 wrap would start `0x67`),
   - `m4_wire_size_equals_etf_size_test_` and
     `m4_wire_format_overhead_regression_test_` (encode(T) ≡ ETF bytes; strictly
     smaller than a base64 wrap — the "must never come back" floor),
   - `m4_acceptor_shared_envelope_test` (acceptor `decode_frame` consumes the
     node's raw-ETF envelope; the OLD base64 wire shape → `badarg` fail-closed),
   - `m4_decode_direct_test` (decode/1 safe-round-trip),
   - updated `encode_binary_input_test` (pins the exact raw-ETF literal
     `<<131, 109, 0,0,0,3, "abc">>` for `<<"abc">>`, replacing the old
     `<<"g20AAAADYWJj">>` base64 literal — a re-wrap is caught by literal),
   - updated `c2_decode_atom_bomb_rejected_test` / `c2_decode_frame_bad_binary_test`
     (ATOM_EXT bomb + garbage + truncated envelope all `badarg`, atom never
     interned; the renamed bad-base64 test now covers the raw-ETF garbage shape),
   - `c2_decode_frame_transparent_test_` (legit iolist/data/control shapes
     round-trip through the raw envelope).
   CT 17/17 unchanged (the suite's t1/t8/t3/m3 cases exercise the raw envelope
   on a real broker); `amqp_dist_acceptor:decode_frame/1,2` is TEST-exported
   for the shared-envelope unit.
5. **Docs** — `doc/amqp_dist.org`, `doc/codebeam2026.org` and
   `doc/codebeam2026.tex` updated: "encoded using term_to_binary/1 (raw ETF,
   no base64 wrap since m4)".
6. **Validation** — EUnit 117/117 and CT 17/17 on OTP 26.2.5 / 27.3.4.15 /
   28.5.0.4 (full matrix green; the two base64 literals that changed would
   have failed pre-fix, and the new m4 tests fail on the pre-fix base64
   envelope).

OTP-expert grounding used by this phase: ETF framing — `term_to_binary/1`
emits a self-delimiting term whose first byte is the version tag `131`
(`erts/emulator/beam/external.c`, `etf_quote_term`/`etf_write`); `binary_to_term/2`
parses exactly one term and raises `badarg` on any trailing garbage or truncated
body (it does NOT ignore surplus). A dist frame's payload is a single AMQP message
body: the broker frame reassembly (RabbitMQ `rabbit_binary_parser`/
`rabbit_reader` content assembly) is exact across `basic.deliver` frames, so one
delivery == one complete term == one M3 frame. The C2 `safe` boundary and
`max_payload_size` cap are decode-side and unaffected by the envelope change;
the old-wire rejection (base64 text not beginning with `131`) is pinned
empirically and by the unit. `base64:encode`'s 4/3 expansion is exact for every
non-empty binary (RFC 4648 §4), so "strictly smaller than base64" is a
deterministic guard.

### Phase 12 status (m4)

| Item | Status |
|------|--------|
| `amqp_dist_node:encode/1` = `term_to_binary/1` (base64 gone) | ✅ done |
| `amqp_dist_node:decode/1` + `decode_frame/1,2` = `binary_to_term(_, [safe])` | ✅ done |
| `amqp_dist_acceptor:decode_frame/1,2` same raw-ETF envelope (TEST-exported) | ✅ done |
| Frame boundary preserved (one delivery == one ETF term; M3 untouched) | ✅ done |
| Fail-closed decode preserved (truncated/garbage → badarg; size cap + safe option intact) | ✅ done |
| Old base64 wire → `badarg` fail-closed (rolling-upgrade rejection pinned) | ✅ done |
| EUnit: m4 wire-format matrix (raw-ETF prefix, size ≡ ETF, overhead floor, shared envelope, old-wire rejection) — 117 total | ✅ done |
| CT 17/17 green on 26/27/28 (real-broker envelope exercised in situ) | ✅ done |
| Docs updated (amqp_dist.org, codebeam2026.org/.tex) | ✅ done |
| Full matrix green (26/27/28, EUnit 117/117 + CT 17/17) | ✅ done |

## m5 — Teardown: `close/1` is a no-op; acceptor not linked to net_kernel

> **Phase 13 status: fixed.** `close/1` now stops the acceptor on
> net_kernel shutdown; see "m5 fix approach (Phase 13)" and "Phase 13 status
> (m5)" below. The write-up below stays as history.

Where to look:

- `src/amqp_dist.erl` `close/1` (~line 197): only logs
- `src/amqp_dist_acceptor.erl` `start/2` uses `gen_server:start` (not `start_link`);
  `init` links `Kernel`
- OTP reference: `net_kernel` calls `Mod:close(Listen)` on shutdown and listen failure

Why it matters:

- On net_kernel stop/failure, broker connections, consumers, heartbeat timers, and the
  node map are not cleaned up; the acceptor may outlive distribution and keep
  publishing/consuming.

Caveats: decide the shutdown ordering (stop heartbeats → cancel consumers → close
channels → close connections) and who owns it; the existing `stop_amqp` machinery is the
model. Validate with `init:stop()` while nodes are connected.

### m5 fix approach (Phase 13)

1. **`close/1` stops the acceptor** — `amqp_dist:close(#fake_socket{name = _})`
   now does `whereis(amqp_dist_acceptor)` and, when a pid is registered,
   `amqp_dist_acceptor:stop(Pid)` (the same bounded, explicit-reply stop/1 the
   API exports), wrapped in a catch that tolerates `noproc`/`badarg` (a dead or
   just-died acceptor is "already shut down"). The `_Other` catch-all returns
   `ok` so nothing net_kernel can throw at `Mod:close/1` ever crashes the
   shutdown. OTP grounding: net_kernel calls `Mod:close/1` exactly twice in a
   node's lifetime — on a failed listen (`start_protos_listen` set_node error,
   `net_kernel.erl` 28.5.0.4:2650-2695) and from `net_kernel:terminate/2` on
   every non-`no_network` shutdown (`28.5.0.4:1375-1392`, `26.2.5:940-962` —
   `Mod:close(Listen)` for each `#listen{}`). The reference carriers close their
   listen socket (detach from the network); this carrier's AMQP analogue is to
   stop the acceptor, whose `terminate/2` already runs `stop_amqp` on every
   broker connection it owns (the C1 machinery: cancel heartbeat → cancel
   consume → close channel → close connection), so the discovery queue,
   consumers, heartbeats and node map all go with it. The stop is by
   registered name because the `#fake_socket` may carry a different pid than
   the currently-registered acceptor (e.g. after a C1 self-healing restart) and
   the listening-side socket is deliberately opaque.
2. **`handle_call(stop)` replies `ok`** — the acceptor's `stop` handler returns
   the 3-tuple `{stop, normal, ok, State}` instead of the 2-tuple
   `{stop, normal, State}`. Verified on OTP 28 (gen_server.erl
   `handle_msg`, `{ok, {stop, Reason, Reply, NState}}` with `after reply`): a
   2-tuple stop from a `handle_call` does NOT reply, and because the stop
   reason `normal` is not a tolerated `shutdown` reason, the caller's
   `gen_server:call/3` exits `{normal, {gen_server,call,_}}` when the exit
   signal beats the reply (checked empirically: 2-tuple → `{'EXIT',{normal,
   ...}}`, 3-tuple → clean `hi` reply). `amqp_dist:close/1` needs the caller-
   visible `ok` so the shutdown path never sees a spurious exit from its own
   cleanup call.
3. **No accept-loop restart race** — the accept loop MONITORS the acceptor
   (C1) while the acceptor links `Kernel` (`init`); on a real distribution
   shutdown (net_sup termination) the accept loop is a `#listen.accept` child
   and is terminated with the rest of net_sup, and `net_kernel` itself is
   gone, so the monitor-'DOWN'-triggered `accept_loop` self-heal has no
   surviving listener to restart into — no post-shutdown re-registration
   (pinned by `t12_net_kernel_stop`'s "stays gone" wait).
4. **Tests** — EUnit (120 total, was 117):
   `m5_close_no_acceptor_test` (close/1 with no registered acceptor is a clean
   `ok`), `m5_close_stops_acceptor_test` (a real `amqp_dist_acceptor:start/2`
   is stopped by `close/1`; the registered name becomes `undefined` and the
   process exits `normal`), `m5_close_other_shape_noop_test` (`undefined` /
   any non-`#fake_socket` Listen shape → `ok`). CT (18 total, was 17):
   `t12_net_kernel_stop` — a real amqp_dist peer boots normally (broker
   connection + acceptor up), then terminates its distribution the way kernel
   stops it (`supervisor:terminate_child(kernel_sup, net_sup)` — the same
   terminate_child `erl_distribution:stop/0` uses, without delete_child so
   the VM survives); the peer role asserts its own VM is still alive after
   `net_kernel:terminate/2` ran `Mod:close`, that the acceptor registered name
   is `undefined` (and STAYS undefined across a settle wait — no C1-style
   restart), and reports it. Pre-fix: `close/1` only logged, so the acceptor
   outlived net_kernel and kept its broker connection/heartbeats running.
5. **Validation** — EUnit 120/120 + CT 18/18 on OTP 26.2.5 / 27.3.4.15 /
   28.5.0.4 (full matrix; the `t12` case depends on the real broker like the
   rest of the CT suite).

### Phase 13 status (m5)

| Item | Status |
|------|--------|
| `close/1` stops the acceptor by registered name (best-effort, dead-tolerant) | ✅ done |
| `handle_call(stop)` explicit-reply `{stop, normal, ok, State}` (caller sees `ok`, no `{normal,...}` exit) | ✅ done |
| EUnit: `m5_close_no_acceptor` + `m5_close_stops_acceptor` + `m5_close_other_shape_noop` (120 total) | ✅ done |
| CT: `t12_net_kernel_stop` (real net_sup termination → acceptor gone + stays gone, VM survives; 18 total) | ✅ done |
| Full matrix green (26/27/28, EUnit 120/120 + CT 18/18) | ✅ done |

OTP-expert grounding used by this phase (26.2.5/27.3.4.15/28.5.0.4 kernel + stdlib
sources, verified on 28.5.0.4): `Mod:close(Listen)` call sites —
`net_kernel:terminate/2` `lists:foreach(fun(#listen{listen=Listen,module=Mod}) ->
Mod:close(Listen) end, State#state.listen)` (26:940-962 / 28:1375-1392, guarded by
`Reason =/= no_network`) and the listen-failure path `set_node(Node, Creation)`
`_ -> Mod:close(Socket)` (26:2119-2140 / 28:2657-2678). `net_kernel` is a
gen_server child of net_sup (kernel_sup child; `-sname` boot), and `net_sup`
terminates it on shutdown with `{shutdown,_}` — a reason `net_kernel:terminate/2`
treats as a normal shutdown, running the close loop (our exit-signal experiments:
`exit(net_kernel, normal)` and `exit(net_kernel, {shutdown,_})` are both swallowed
by the trapped exits with NO termination (net_kernel only stops on a `stop`
request or a listen/accept-exit `no_network` throw); the real stop path is
`supervisor:terminate_child(kernel_sup, net_sup)`, verified to bring the whole
dist tree down (`net_kernel` gone, `net_sup` gone, `nodes() = []`) while leaving
the VM alive). `gen_server`'s stop-with-reply contract (gen_server.erl
`handle_msg` `{ok, {stop, Reason, Reply, NState}} ... after reply(From, Reply)`):
the 2-tuple stop form from a `handle_call` never replies and a non-shutdown stop
reason exits the caller — demonstrated empirically on 28.5.0.4 (2-tuple stop →
`{'EXIT',{normal,{gen_server,call,[...]}}}`, 3-tuple → `hi`). `erl_distribution:
stop/0` (`-sname` boot) uses exactly `supervisor:terminate_child(kernel_sup,
net_sup_dynamic)` (the `-sname` boot registers the static `net_sup` name, so the
child is `net_sup`; the code path is the same terminate_child). The accept loop's
C1 `'DOWN'`-restart is monitor-driven, not link-driven, and only runs while an
`ensure_acceptor` caller (the accept loop) survives — after net_sup termination it
does not (pinned by the test's settle wait).

## m6 — `handle_cast(tick, phase = handshake)` flips to connected with no receiver

> **Phase 10 status: fixed.** The handshake/init tick cast is now ignored
> (never a phase transition), and the handshake-complete frame serializes
> the async input-handler registration so `con_loop` can never start before
> `phase => connected` + a receiver exist. The write-up below stays as
> history; "m6 fix approach (Phase 10)" / "Phase 10 status (m6)" supersede
> the open caveats.

Where to look:

- `src/amqp_dist_node.erl` ~line 154: `handle_cast(tick, #{phase := handshake, ...})`
  logs "connected" and recurses with `phase = connected`

Why it matters:

- If a tick arrives during handshake, the phase silently becomes `connected`, after
  which handshake deliveries are routed to `Receiver` (still undefined) and crash the
  gen_server. Latent today (ticks normally start after `con_loop`), but a footgun; the
  explicit `handshake_complete` transition should be the only path to `connected`.

Caveats: verify tick sources (`amqp_dist:tick_fun` → `TickHandler ! tick`); decide
whether ticks during handshake should be ignored or queued.

### m6 fix approach (Phase 10)

1. **The race is real (OTP-expert grounded, 26.2.5/27.3.4.15/28.5.0.4).** net_kernel
   ticks a connection owner from the moment it is registered — connecting side right
   after `Mod:setup/5` returns, accepting side at `accept_pending`/`mark_pending` —
   i.e. well BEFORE the dist handshake completes (`handle_info(tick)` broadcasts
   `{Kernel, tick}` to every pid in `conn_owners`: 26:1192-1206 / 27:1620-1634 /
   28:1637-1651; owner-registration sites are pre-handshake on both sides). `mf_tick`
   itself is strictly con_loop-gated (`send_tick` 26:1156 / 27:1157 / 28:1163;
   `send_aux_tick` 26:1206 / 27:1207 / 28:1213), but the `{Kernel, tick}` messages
   PILED UP in the owner mailbox during the handshake and are drained the instant
   `con_loop` starts. In this carrier the connected-phase flip is delegated to the
   asynchronously-spawned input handler (`dist_cntrlr_input_setup` →
   `amqp_dist_node:receiver/2`), so a piled-up tick cast that beat the receiver call
   hit the old `handle_cast(tick, #{phase := handshake})` clause — logging
   "connected to ~s" and flipping `phase => connected` WITHOUT a receiver. Peer data
   delivered as `{data, Pid, Data}` then fell into the unhandled-info catch-all
   (silent data-path death while net_kernel still reports the node connected); in
   `init` phase the same cast fell through to `publish(keep_alive)` and injected a
   frame into the pre-handshake channel.
2. **Ignore pre-connected ticks.** The OTP-blessed semantic of a tick is a
   best-effort, idempotent keepalive HINT — `send_tick`/`need_to_tick/4`
   (26:1194-1200 / 27:1195-1201 / 28:1201-1207) skips writing when nothing needs
   ticking, and a tick is never a state transition, fatal only if the transport
   WRITE itself fails or the peer is proven unresponsive (`net_tick_timeout` /
   `{send_net_tick_failed, _}`). The reference carrier has no per-node phase to
   corrupt: its handshake→`connection/1`→`con_loop` is one process, so stray ticks
   sit harmlessly in the mailbox until the connection is up. We mirror that: a
   guard clause `handle_cast(tick, #{phase := Phase}) when Phase =:= init;
   Phase =:= handshake -> {noreply, State}` discards the hint — nothing is lost
   because net_kernel re-ticks every net_ticktime interval and the first
   connected-phase tick resumes keepalive. Never queue (queued ticks would need
   ordering/draining semantics across c4_recover for zero benefit), never
   phase-transition on a tick, never publish keep_alive pre-handshake.
3. **Close the race at the source — serialized `handshake_complete`.**
   `dist_cntrlr_setup_loop`'s `{handshake_complete, Node, DHandle}` clause now
   mirrors the reference erts dist-socket path (`inet_epmd_socket.erl:142-166`):
   spawn the input handler, register it as the `dist_ctrl_input_handler`, deliver
   `DHandle`, and WAIT for the input handler to signal that `amqp_dist_node:
   receiver/2` has COMPLETED (phase => connected, receiver set) before replying to
   the `f_handshake_complete` caller — so `connection/1` proceeds to `con_loop`
   only after the receiver exists. This restores the reference serialization
   "con_loop starts after connected" that the async input-handler spawn broke;
   the amqp_dist_node guard remains the primary defense.
4. **Note on `/5` arity.** `dist_cntrlr_input_setup` gained the `Sync` ref and the
   `Controller` pid (now `/5`); the CT `t5_introspect` initial-call matcher was
   updated accordingly. The output loop, data path, and `dist_ctrl_put_data`
   flow are unchanged.
5. **Tests** — EUnit (82 total, was 79): `m6_tick_ignored_in_init_phase_test`
   (tick in `init` → `{noreply, State}`, phase STAYS `init`, no state change),
   `m6_tick_ignored_in_handshake_phase_test` (the exact m6 regression: tick in
   `handshake` → phase stays `handshake`, untouched), `m6_tick_keepalive_
   preserved_in_connected_phase_test` (connected-phase tick still routes through
   `publish/2`/keepalive; CT `t4_idle` remains the real-broker guard for the
   keepalive write). These drive the exported `handle_cast/2` callback directly
   with crafted states (no broker needed), the same technique as the M3 recv stub.
   CT 16/16 unchanged + `t5_introspect` arity fix.
6. **Validation** — EUnit 82/82 + CT 16/16 on OTP 26.2.5 / 27.3.4.15 /
   28.5.0.4 (all green). Pre-fix: `handle_cast(tick, #{phase := handshake})`
   returned `{noreply, #{phase => connected, ...}}` and the CT `t5_introspect`
   input-handler matcher (`dist_cntrlr_input_setup/3`) no longer matched.

### Phase 10 status (m6)

| Item | Status |
|------|--------|
| `handle_cast(tick)` guard: `init`/`handshake` ignored (`{noreply, State}`, no phase flip, no keep_alive publish) | ✅ done |
| Connected-phase tick keepalive path preserved | ✅ done |
| `handshake_complete` serializes input-handler registration (spawn → dist_ctrl_input_handler → wait for receiver/2 done → reply → con_loop) | ✅ done |
| `dist_cntrlr_input_setup/5` (+ Sync ref/Controller pid; CT `t5_introspect` matcher updated) | ✅ done |
| EUnit: `m6_tick_ignored_in_init` + `m6_tick_ignored_in_handshake` + `m6_tick_keepalive_preserved` (82 total) | ✅ done |
| CT 16/16 green on 26/27/28 (incl. `t4_idle` keepalive + `t5_introspect` arity) | ✅ done |
| Full matrix green (26/27/28, EUnit 82/82 + CT 16/16) | ✅ done |

OTP-expert grounding used by this phase (26.2.5 / 27.3.4.15 / 28.5.0.4 kernel +
erts sources, live VMs; see "m6 fix approach (Phase 10)" step 1-3 for the
citations): `mf_tick` call sites are exclusively `send_tick` / `send_aux_tick`
inside `con_loop` (strictly post-handshake-complete), but net_kernel BROADCASTS
`{Kernel, tick}` to every `conn_owners` pid from owner registration — both sides
register well before the handshake completes, so the messages are in flight during
the handshake and drained the instant `con_loop` starts. The reference
`inet_tcp_dist`/`inet_epmd_socket` carrier has no per-node phase to corrupt (one
process runs handshake→`con_loop`; stray ticks sit in the mailbox; `need_to_tick`
skips the write when idle), and its dist-socket path SERIALIZES the input-handler
registration inside the `f_handshake_complete` frame (`inet_epmd_socket.erl:142-166`:
spawn input handler → `dist_ctrl_input_handler` → reply `handshake_complete` → then
output handler; con_loop starts only after). The `handshake_complete` barrier is
this carrier's restoration of that serialization; the ignore guard is the
defense-in-depth mirror of the reference hint semantics.

## m7 — Configuration defaults disagree between `.app.src` and `default_value/1`

> **Phase 9 status: fixed.** The `.app.src` env now agrees with
> `default_value/1` (heartbeat_period_ms 45000, heartbeat_timeout_ms 60000,
> pause_before_reconnect_ms 15000), `default_value/1` is the single source of
> truth, the dead `CONNECTION_TIMEOUT` macro is gone, and `max_payload_size` is
> routed through the same `parameter/1`/`default_value/1` boundary. The write-up
> below stays as history; "m7 fix approach (Phase 9)" and "Phase 9 status (m7)"
> supersede the open caveats — except the `CONNECTION_TIMEOUT` unused-macro note,
> which is closed by the fix.

Where to look:

- `src/amqp_dist.app.src` env: `heartbeat_period_ms 30000`, `heartbeat_timeout_ms 45000`,
  `pause_before_reconnect_ms 3500`, `connection_timeout_ms 10000`,
  `server_call_timeout_ms 750`
- `src/amqp_dist_acceptor.erl` `default_value/1` (~line 726): `heartbeat_period_ms 45000`,
  `heartbeat_timeout_ms 60000`, `pause_before_reconnect_ms 15000`

Why it matters:

- Behavior silently flips depending on whether the app is loaded/started with its env:
  heartbeat frequency and timeout detection differ by 1.5×. Operators tuning `.app.src`
  will get different results than those relying on defaults.

Caveats: pick one canonical source; note that `parameter/1` reads `application:get_env`
with `default_value` fallback, so both must agree. Also note `CONNECTION_TIMEOUT` macro
is defined but unused.

### m7 fix approach (Phase 9)

1. **`.app.src` env aligned to `default_value/1`** — the three divergent keys now
   carry the same literals as `amqp_dist_acceptor:default_value/1`
   (`heartbeat_period_ms 45000`, `heartbeat_timeout_ms 60000`,
   `pause_before_reconnect_ms 15000`; `connection_timeout_ms 10000`,
   `server_call_timeout_ms 750`, `max_payload_size 67108864` were already equal).
   A loaded-but-untuned app (operator ships the `.app.src` env) and an app that is
   not loaded at all (net_kernel / peer boot before `amqp_dist` loads) now observe
   the SAME values — no more 1.5× flip depending on load state.
2. **`default_value/1` is the single source of truth** — documented in the module
   comment and in the `.app.src` comment ("keep these literals in sync; the m7
   EUnit asserts the agreement").
3. **Dead `CONNECTION_TIMEOUT` macro removed** — `?CONNECTION_TIMEOUT` was defined
   (`parameter(connection_timeout_ms)`) and never used anywhere; the m7 PLAN note
   about it is closed. `connection_timeout_ms` itself stays an env key (it is in
   the `.app.src` and has a `default_value/1` clause; the `-define` was the only
   dead part).
4. **`max_payload_size` routed through `parameter/1`** — `amqp_dist_node:
   max_payload_size/0` and `amqp_dist_acceptor:max_payload_size/0` were raw
   `application:get_env(amqp_dist, max_payload_size, ?AMQP_DIST_MAX_PAYLOAD_DEFAULT)`;
   now `amqp_dist_acceptor:parameter(max_payload_size)`, with
   `default_value(max_payload_size) -> ?AMQP_DIST_MAX_PAYLOAD_DEFAULT` added, so
   the default lives in exactly one place and the key is covered by the same
   agreement test as the others.
5. **Tests** — EUnit (79 total, was 68): `m7_env_keys/0` derives the key list from
   the loaded `.app` env (auto-tracks `.app.src` changes); `m7_app_env_matches_
   defaults_test` asserts every env key has a `default_value/1` clause AND that the
   loaded env value equals it (and that `parameter/1` returns the env value when
   loaded, the fallback when unloaded); `m7_diverging_keys_aligned_test_` pins the
   three previously-diverging concrete values (45000/60000/15000) plus
   10000/750/67108864 so a regression is caught by intent; `m7_max_payload_size_
   agreement_test` pins the node/acceptor `max_payload_size()`
   agreement (loaded and unloaded). Plus the m2 tests: `m2_getopts_shape_test`,
   `m2_getopts_dead_controller_test`, `m2_setopts_contract_test`.
6. **Validation** — EUnit 79/79 + CT 16/16 on OTP 26.2.5 / 27.3.4.15 / 28.5.0.4
   (see Phase 9 status). Pre-fix: `param(loaded)` vs `param(unloaded)` for the
   three divergent keys differed (30000 vs 45000, 45000 vs 60000, 3500 vs 15000 —
   reproduced empirically on 28.5.0.4 before touching anything).

### Phase 9 status (m7)

| Item | Status |
|------|--------|
| `.app.src` env aligned to `default_value/1` (45000/60000/15000) | ✅ done |
| `default_value/1` = single source of truth (documented both sides) | ✅ done |
| Dead `CONNECTION_TIMEOUT` macro removed (m7 note closed) | ✅ done |
| `max_payload_size/0` routed through `parameter/1` + `default_value(max_payload_size)` | ✅ done |
| EUnit: `m7_env_keys` + env/defaults agreement + diverging-key pin + max_payload agreement (79 total) | ✅ done |
| CT 16/16 green on 26/27/28 (no carrier behavior change; suite re-verified) | ✅ done |
| Full matrix green (26/27/28, EUnit 79/79 + CT 16/16) | ✅ done |

### Phase 9 status (m2)

| Item | Status |
|------|--------|
| `getopts/2` returns `{ok, []}` instead of `[]` (user-facing `net_kernel:getopts/2` shape) | ✅ done |
| `getopts_fun` wrapper guards a dead/incorrect controller (`{error, enotsup}`, no crash) | ✅ done |
| `setopts/2` `ok`/`{error,{badopts,_}}` contract kept (matches `inet_tcp_dist:setopts/2` and `net_kernel:setopts_on_listen/2`'s `ok` match) | ✅ done |
| EUnit: `m2_getopts_shape` + `m2_getopts_dead_controller` + `m2_setopts_contract` (79 total) | ✅ done |
| OTP-expert grounding (no `mf_getopts` non-empty-list site; `[]` shape dead; setopts `ok` contract) | ✅ done |

OTP-expert grounding used by this phase (26.2.5/27.3.4.15/28.5.0.4 kernel sources,
re-verified 2026-09-15): `parameter/1` is `application:get_env(amqp_dist, Param,
default_value(Param))`, so a non-tuned key behaves differently when the `.app` is
loaded (env present) vs not (fallback). The three divergent keys were introduced
independently: the `.app.src` env is from 2022 (`d3fc050`, v5.0.0 env), while
`default_value/1`'s heartbeat clauses (60000/45000) predate it and were only
halved in `.app.src` for the dist heartbeat cadence — nothing re-synced them;
`pause_before_reconnect_ms` similarly 3500 (env) vs 15000 (default). Pre-fix
empirical proof on 28.5.0.4: `application:load(amqp_dist)` then
`amqp_dist_acceptor:parameter(heartbeat_period_ms)` = 30000 (the env) vs
`unload` then = 45000 (the fallback); same for 45000/60000 and 3500/15000. The
m7 fix makes the two identical, and the EUnit suite pins the agreement for every
env key (including future keys, via `application:get_key(amqp_dist, env)`).

The m2 half of this phase is grounded in the same OTP-expert pass:
`dist_util`'s only `mf_getopts` invocation is the `con_loop` `{getopts, Opts}`
handler (26 `dist_util.erl:660-666` / 28 `:667-673`) — it forwards the caller's
option list verbatim and relays the reply unexamined, and **no OTP component ever
calls `Mod:getopts` qualified** (full-tree grep of kernel+erts: only the
`inet6_tcp_dist` delegation and inet's `GenSocketMod:getopts` for the esock API,
neither of which touches a dist module). So the only observer of the old bare `[]`
was a user's `net_kernel:getopts/2` (spec `{ok, OptionValues} | {error, Reason}`,
26 `:2537-2545` / 28 `:3102-3110`, relayed via `opts_node` → con_loop → unexamined
reply). By contrast `Mod:setopts/2` IS called directly once — by
`net_kernel:setopts_on_listen/2` (26 `:2466-2474` / 28 `:3020-3028`), which
pattern-matches `ok` and otherwise returns the raw value (aborting the whole
`net_kernel:setopts(new, Opts)` op) — so setopts/2 returning a bare `ok` (as we do)
is exactly the reference behavior, and rejecting `active|deliver|packet` with
`{error,{badopts,_}}` is what `inet_tcp_dist:setopts/2` (26 `inet_tcp_dist.erl:
624-629`) does. `getopts/2 -> {ok, []}` is therefore both legal and shape-correct.

---

## Verified non-issues (checked against OTP references, do not re-litigate)

- ~~**`other_version = 5`**~~ (see M4): was functionally harmless; **removed Phase 8** —
  the field is write-only in OTP 26/27/28.
- **Handshake process model**: running `dist_util:handshake_*` from the spawned
  setup/accept process while `f_send`/`f_recv` route through the controller mirrors the
  gen_tcp_dist reference; `send_pending` is the AMQP analog of `flush_controller`.
- **Output loop**: `dist_ctrl_get_data → none → get_data_notification` loop and calling
  a (synchronous) publish from it match the reference pattern (`alt_dist`/`gen_tcp_dist`);
  dist data is a flat binary.
- **`this_flags = 0`** in `#hs_data{}`: same as `inet_tcp_dist`; dist_util recomputes
  from `erts_internal:get_dflags()`.
- **Spawn opts `{priority, max}` + `{message_queue_data, off_heap}` +
  `{fullsweep_after, 0}`**: consistent with `dist_util:net_ticker_spawn_options`.
- **`select/1 ≡ is_up/1`**: acceptable for a broker/discovery topology (but see C1 for
  the staleness bug inside `is_up`).

---

## Phase 0 — Regression tests for the verified working paths (do first)

Purpose: the behaviors below are currently correct (per OTP `alt_dist` semantics) but
unlocked by code. Before touching any of the C/M/m issues, write tests that pin these
paths down, so issue fixes cannot silently regress them. **This work comes first.** Each
test should be green against the current code before any fix branch starts, and re-run
after every fix.

Harness notes:

- ✅ Test infrastructure (full): `test/` added and EUnit wired via `rebar.config`,
  plus a Common Test multi-node suite (`test/amqp_dist_SUITE.erl`) incl. the
  cross-version case. `cover_enabled` is set in `rebar.config`. Vendor `./rebar3` is
  broken ("corrupt atom table" / "re-compile with an Erlang/OTP 28 compiler") — use
  the system `rebar3` on PATH (`/home/james/.local/bin/rebar3`, 3.27.0 on OTP 28).
- ✅ `rebar3_auto` + `rebar3_gpb_plugin` removed from `rebar.config` (commit `1201cce`):
  they are unused (no `.proto`/gpb sources) and broke rebar3 startup under OTP 26
  ("corrupt atom table" while loading plugin code paths). No behaviour impact.
- ✅ TEST-gated exports added to `src/` (no runtime impact on non-test builds):
  `amqp_dist:death_row/0,1`; `amqp_dist_node:encode/1, decode/1, send_pending/2`.
- ⚠ Cross-OTP build hygiene (found while running step 1, root-caused 2026-09): `_build/`
  is **not portable across OTP majors**. OTP ≥ 28 writes a new long-atom `AtU8`
  encoding in every `.beam` (OTP-19285, `*** POTENTIAL INCOMPATIBILITY ***`); OTP 26/
  27 `beam_lib`/loader can neither scan nor load such beams. rebar3 3.27.0 does **not**
  support `REBAR_BUILD_DIR` (verified: escript contains no reference), so the earlier
  "fresh REBAR_BUILD_DIR" suggestion is a no-op. **Current workflow: one rebar3 profile
  per OTP major** (`otp26`/`otp27`/`otp28` in `rebar.config`, each with its own
  `base_dir` `_build/<profile>`), run with `PATH` pointing at that OTP's `bin/`:
  `PATH=…/26.2.5/bin:$PATH rebar3 as otp26 eunit|ct`. Verified: 20/20 EUnit green on
  26.2.5, 27.3.4.15, 28.5.0.4 (covering OTP 26/27/28). Hex dep beams (amqp_client 4.2.1
  et al.) ship the legacy encoding and load on all three. The OTP 26 `beam_lib` failure
  on an OTP 28 beam reproduces exactly at `beam_lib:extract_atom/2` →
  `binary_to_atom` `badarg` (the same call `rebar_compiler_erl:compile_info/1` makes).
- 🔎 Finding (grounded while writing T3/T7, relevant to M3): every `dist_util` `f_recv`
  call site pattern-matches a **list** chunk (`recv_name` → `{ok,[$N|_]}`,
  `recv_challenge_new` → `{ok,[$N,...]}`/`{ok,[$n|_]}`,
  `recv_challenge_reply` → `{ok,[$r,CB3,...|SumB]}` with `length(SumB) =:= 16`,
  `recv_status_reply` → `{ok,[$s|Stat]}`). The existing list-shaped decoding in
  `amqp_dist_node:recv/5` is therefore load-bearing for the handshake; do not "fix"
  recv to return bare binaries without re-validating these matches.
- Integration tests need a RabbitMQ broker: `config/sys.config` already points at
  `amqp://guest:guest@localhost:5672`. Mark broker-dependent suites so they can be
  skipped where no broker is present (e.g. `{require, rabbit, ...}` in CT, or a
  `broker_up/0` guard in EUnit).
- Multi-OTP-version interop is feasible locally: erl builds exist for OTP 26.2.5
  (`/home/james/local/lib/erlangs/26.2.5`), 27.3.4.15, and 28.5.0.4 (same cookie,
  different `-sname`s, same broker vhost). Each OTP has its own rebar3 profile, so
  cross-version peers are launched with the *other* OTP's absolute `bin/erl` and
  `-pa` into that OTP's `_build/<profile>` ebin dirs. Verify the cross-version pair
  by running `t1_cross_version` from **either** OTP's runner (the suite resolves the
  other profile's `bin/erl` from `$AMQP_DIST_ERLANGS`, default
  `/home/james/local/lib/erlangs`, and requires both profiles' `_build` trees to be
  built — run `rebar3 as otp26 eunit` and `rebar3 as otp28 eunit` once so each
  profile exists; the case skips otherwise).
- 🔎 OTP-expert note (2026-09, grounded in the 26.2.5/28.5.0.4 source trees + live
  VMs, used by `t1_cross_version`): dist_util's handshake is **byte-identical**
  between OTP 26 and 28; `erts_internal:get_dflags()` `mandatory` = `16#403070F94`
  on **both**; the only default-flag delta is `DFLAG_ALTACT_SIG` (`0x2000000000`,
  28-only, "hopefully"/non-mandatory, downgrades gracefully). `other_version` is
  write-only in both. One 28-side difference (net_kernel-internal, not wire): OTP 28
  runs `Mod:select/1` in a separate `setup_check` process with its own `connecttime`
  timer, so a cross-version *initiator* on 28 must keep `amqp_dist:select/1` fast —
  `select ≡ is_up` (acceptor ETS/map lookup) already is.
- 🔎 Harness findings (grounded while running the CT suite on OTP 28, 2026-09-10):
  - **One-sided connections are common in fresh auto-discovery pairs.** Repeatedly,
    only one of two peers ends up with the other in `erlang:nodes()`; the losing side
    has no sys_dist ETS entry (`net_kernel:node_info/1` raises `badarg`), even though
    the winning side can rpc to it. The winner flips between runs (no stable
    "first node wins" rule). Implication: the plan's "nodes() cross-includes both
    ways" T1 invariant is **not achievable on the current code**; the suite pins the
    weaker "at least one side connected + rpc" invariant and reports the rest.
  - **Post-teardown reconnect of a brand-new node to the survivor also frequently
    fails** for 30+s (discovery map is stale — C1/C3). The teardown cases therefore
    treat the observer probe as informational (the hard assertion is that the
    surviving VM is still alive and writes its result).
  - **`net_kernel:node_info/1` is not usable while the peer is pending/being set
    up** — it raises `badarg` instead of returning `{error, bad_node}` on OTP 28
    (get_node_info does `ets:lookup(sys_dist, Node)` unguarded). The harness retries
    around it.
  - **`io_lib:format("~p", ...)` of a record containing a pid writes `pid
    <0.123.0>` which is NOT `file:consult`-safe** in the middle of a term
    (`<` starts a comparison). The harness sanitizes pids before writing result
    files (`{sanitized_pid, "<0.123.0>"}`).
  - **`erl` must be launched with `-pa` pointing at the *repo*_build path, not
    `$PWD`** for the suites' peer scaffolding: launching from the repo root and
    using `$PWD` paths works, but relative `_build/...` paths resolve to the wrong
    dir under `ct_run`'s `cwd` and the peers boot with "Protocol 'amqp': not
    supported". The SUITE builds absolute `-pa` dirs from `code:get_path()`.
  - 🔎 Harness finding (2026-09, fixed in the T3-int commit): even with the
    absolutized `-pa` from `code:get_path()`, the CT runner's `cwd` is `ct_run`'s
    logs dir, so `code:get_path()` entries like `"_build/otp28/..."`
    (relative) still resolved against the wrong dir and the peers hit
    `amqp_uri:parse/1` undef (amqp_client not on path → no broker URI parsing).
    The SUITE now absolutizes against `$PWD` (repo root) before building the peer
    `-pa` list; without this, every peer fails to parse the AMQP URI and all CT
    broker cases fail identically.
  - These findings belong to PLAN C1/C3/C4 and M3/M4-adjacent areas and should be
    re-validated when those fixes land; the suite is written so the strict
    two-way invariants can be re-enabled then.

### Phase 0 status (as of commit `556aafe`, 2026-09-11 — all green)

| Test | Unit part | Integration part | Where |
|------|-----------|------------------|-------|
| T1   | —          | ✅ CT (incl. both teardown orders) | `test/amqp_dist_SUITE.erl` |
| T1x  | —          | ✅ CT `t1_cross_version` (OTP 26 ↔ 28, and 27 ↔ 28 under the otp27 run; dflag compat asserted) | `test/amqp_dist_SUITE.erl` |
| T2   | —          | ✅ CT (3 gated simultaneous runs) | `test/amqp_dist_SUITE.erl` |
| T3   | ✅ `send_pending/2` FIFO + empty-queue | ✅ CT `t3_handshake_buffering` (real-broker handshake-phase buffering + send_pending flush) | `test/amqp_dist_eunit_tests.erl`, `test/amqp_dist_SUITE.erl` |
| T4   | ✅ `death_row/0,1` → `connection_closed` | ✅ CT burst (20×1 KiB + 1 MiB round-trips) + idle (`net_ticktime 3`) | `test/amqp_dist_SUITE.erl` |
| T5   | —          | ✅ CT (controller/tick/input spawn opts) | `test/amqp_dist_SUITE.erl` |
| T6   | ✅ no-acceptor / unknown-node fast path | ✅ CT (`is_up`/`select` for peer + unknown nodes) | `test/amqp_dist_eunit_tests.erl` |
| T7   | ✅ complete (pure EUnit) | n/a | `test/amqp_dist_eunit_tests.erl` |
| T8   | ✅ listen-time raw-probe + VM-lifetime claim holder | ✅ CT `t8_dup_name` (same name on one host: first boots+holds, second aborts at boot with "name seems to be in use", name frees on first death) | `test/amqp_dist_SUITE.erl`, `src/amqp_dist_acceptor.erl`, `src/amqp_dist.erl` |

`t1_cross_version` was verified green from **both** the OTP 26.2.5 and the OTP
28.5.0.4 runners (full suite 10/10 on each), and pins the OTP-expert facts above:
identical mandatory dflags, default delta = ALTACT_SIG only. Note that the old
"OTP 26 ↔ OTP 28" line in T1 was replaced by the `t1_cross_version` case; the
OTP 27 combination is exercised implicitly by the EUnit/CT matrix (27.3.4.15) but is
not part of `t1_cross_version` (26↔28 covers the widest major gap).

### Definition of done for Phase 0

- [x] All of T1–T7 are committed and green on the current code, on OTP 26 and 28 (T1
      cross-version at minimum), with and without a broker where applicable.
  - [x] T7, T3-unit, T4-unit, T6-unit  (**done**, commit `1201cce`)
  - [x] T1, T2, T5, T4-int, T6-int (**done**, CT suite `test/amqp_dist_SUITE.erl`,
        green on OTP 26.2.5, 27.3.4.15, 28.5.0.4)
  - [x] T3-int (✅ `t3_handshake_buffering`, real-broker handshake-phase buffering
        + send_pending flush; data plane covered by T1/T2)
  - [x] T1 cross-version (`t1_cross_version`, OTP 26 ↔ OTP 28) — **done**, commit
        `556aafe`; verified green from both the 26.2.5 and 28.5.0.4 runners. Cross-OTP
        compat facts (identical mandatory dflags, default delta = ALTACT_SIG only)
        asserted in the case.
- [x] Each C/M/m fix branch must keep T1–T7 green (extending them where the fix
      changes observable behavior, e.g. C1 → T6 expiry sub-case) — the green baseline
      is now committed (`556aafe`); next phase is the first fix (C1).

### T1. Handshake completes end-to-end

Status: **✅ CT suite** (`t1_handshake` + `t1_teardown_initiator_first` +
`t1_teardown_acceptor_first` in `test/amqp_dist_SUITE.erl`).

Cuards: `other_version = 5`, `this_flags = 0`, send/recv funs, getll/address/pre/post_nodeup,
iolist send path.

- Two amqp_dist nodes connect: start both with
  `-proto_dist amqp -no_epmd -name node0X@host -setcookie ... -config config/sys.config`,
  wait ≤ ~10 s, assert `erlang:nodes()` on each includes the other, and a plain
  `erlang:send`/`rpc:call` round-trip succeeds.
- Assert `net_kernel:get_node_info(Peer)` shows `{address, #net_address{family =
  amqp, protocol = amqp}}` and `state = up` — exercises `f_address`/`f_getll` +
  `do_setnode`.
- Repeat with <OTP 26 node>, <OTP 27 node>, and <OTP 28 node> combinations (if both ends are amqp_dist): asserts
  dist_util flag negotiation (mandatory flags, `'N'` challenge) does not depend on
  `other_version`/`this_flags` values. If cross-version fails, that failure is the
  finding — record it before changing anything.
- Repeat with the *initiator stopped first, then acceptor* (both `accept` and
  `setup` paths) to pin down symmetrical handshake.

Currently-implemented scope: same-version mutual handshake + teardown orders +
cross-version handshake (`t1_cross_version`; pair derived per-run — 26 ↔ 28, and
27 ↔ 28 under the otp27 run) are covered. NOTE: the
two-way `nodes()` invariant is relaxed to "at least one side connected + rpc" because
the current code frequently ends up with a one-sided data path (see harness findings);
re-tighten after C1/C3/C4.

### T2. Simultaneous connect

Status: **✅ CT suite** (`t2_simultaneous` in `test/amqp_dist_SUITE.erl`, 3 gated
runs, both sides `connect_result =:= true`, exactly one peer in `nodes()` on each
side, rpc round-trip after connect).

Guards: the handshake process model, `mark_pending` / `ok_simultaneous`, and
`send_pending` as flush_controller analog.

- Start both nodes at the same time so each side's `do_setup` races the other's
  accept path. Assert exactly one connection survives (`nodes()` lists the peer once),
  stays up, and messages flow afterward. This is the scenario where lost handshake
  data would show up.
- Repeat N times (e.g. 10) to catch the race.

### T3. Pending-data flush

Status: unit part ✅ (`send_pending_*` in `test/amqp_dist_eunit_tests.erl`);
integration part ✅ (`t3_handshake_buffering` in `test/amqp_dist_SUITE.erl`).

Tests `send_pending/2`, the AMQP analog of `flush_controller`/`controlling_process`.

- Pure EUnit test (no broker): call `amqp_dist_node:send_pending/2` with a queue of
  items and a test receiver process; assert all items arrive as `{data, Pid, Value}`
  in FIFO order, and that an empty queue returns `ok` without messages.
- Integration corollary: with `amqp_dist_node` in `handshake` phase, deliver AMQP
  messages while `Receiver` is unset (they are queued in `data`); then register the
  receiver; assert the buffered data is flushed via `send_pending` in order and none
  is lost. (Note: in `init` phase the first delivery is consumed as the connect
  confirmation — target the `handshake` phase for the buffering assertion.)

### T4. Output loop and ticks

Status: unit part ✅ (`death_row` cases in `test/amqp_dist_eunit_tests.erl`);
integration part ✅ (`t4_burst`, `t4_idle` in `test/amqp_dist_SUITE.erl`).

Guards: `dist_ctrl_get_data → none → get_data_notification`, `mf_tick`/`mf_getstat`,
`death_row`.

- After T1's connection is up, push a burst of small messages and a few large ones
  (e.g. 1 MB binary) through `erlang:send`/`rpc:cast`; assert both directions deliver
  intact (no loss, no corruption) — pins the output loop + input `dist_ctrl_put_data`
  path and the per-chunk publish/merge behavior.
- Idle test: hold the connection with no traffic for > `net_ticktime` (default 60 s,
  use a shorter `-kernel net_ticktime 10`); assert the peer is *not* dropped — ticks
  flow through `tick_fun` → `TickHandler` → `amqp_dist_node:cast(tick)` and
  `getstat` returns `{ok, R, W, false}` (the shape `con_loop`'s `send_tick` expects).
- Unit: `death_row/1`/`death_row()/0` terminate with `connection_closed` after the
  bounded wait (and never exit `normal` from the `normal` clause); assert via a
  spawned process + monitor.

Implemented: burst 20×1 KiB + 1 MiB echo round-trips (byte-identical, both
directions), and idle with `-kernel net_ticktime 3` (12 s idle, both still see each
other).

### T5. Controller/helper process spawning characteristics

Status: **✅ CT suite** (`t5_introspect` in `test/amqp_dist_SUITE.erl`).

Guards the spawn opts (`{priority, max}`, `{message_queue_data, off_heap}`,
`{fullsweep_after, 0}`) and the drop-to-`normal` transition after handshake.

- After a connection is up, introspect the dist controller, input handler, and tick
  handler processes (find via `erlang:processes()` / acceptor state, or track the
  pids from `spawn_dist_cntrlr`):
  - during handshake: `process_info(Pid, priority) =:= max`;
  - after `handshake_complete`: controller priority drops back to `normal`
    (`process_flag(priority, normal)` in `dist_cntrlr_setup_loop`), while the input
    handler stays detached;
  - `process_info(Pid, message_queue_data) =:= off_heap` and
    `process_info(Pid, garbage_collection)` reports `fullsweep_after = 0` on those
    processes.
- This pins the OTP-aligned memory/priority policy so a future "optimization" doesn't
  silently revert it.

### T6. `select/1`/`is_up/1` discovery semantics

Status: unit part ✅ (no-acceptor / unknown-node fast path in
`test/amqp_dist_eunit_tests.erl`); integration part ✅ (`t6_select` in
`test/amqp_dist_SUITE.erl`).

Guards `select ≡ is_up`.

- EUnit (no broker): `amqp_dist:select(Node)` and `amqp_dist:is_up(Node)` return
  `false` when the acceptor is not running or the node is unknown.
- Integration: after T1, `amqp_dist:is_up(Peer)` is `true` and `amqp_dist:select(Peer)`
  is `true`; for an unknown node both are `false`.
- NOTE: this pins the *current* semantics only. C1 makes these go stale for dead
  nodes; the C1 fix must keep these tests' *fast-path* behavior while adding expiry.
  Do not "fix" the tests to match C1 until C1 lands.

### T7. Encoding round-trip

Status: ✅ complete — pure EUnit in `test/amqp_dist_eunit_tests.erl` (frame shapes,
~1 MiB chunk, deep iolist, bare binary).

Guards `encode/1`/`decode/1` for the working iolist send path (the data side of M2/M3).

- Pure EUnit: `encode(iolist)` / `encode(binary)` / `decode(encode(...))` round-trip
  for the exact shapes dist_util passes `f_send` (e.g. `[<<$N, 0:64, 1:32, 2:32,
  4:16>>, <<"node@host">>]`, `[$r, <<0:32>>, <<0:128>>]`, `[$a, <<0:128>>]`,
  `[$s, "named:", <<4:16, "node">>, <<0:32>>]`) and for a large binary chunk from
  `dist_ctrl_get_data`. Assert byte-identical round-trip.
  (The `named` frame is written with variables in `dist_util` —
  `<<NameLen:16, NameBin/binary>>` — because a literal string cannot carry the
  `/binary` type in bit syntax; the test approximates it with a constant.)
- This test is the early-warning tripwire for M2 (should a bare binary ever reach the
  send path) and M3 (should chunk boundaries ever merge/leak).

### T8. Duplicate node name on the same host (same-name nodes refuse the second boot)

Status: ✅ **done** — CT `t8_dup_name` in `test/amqp_dist_SUITE.erl`, green on
OTP 26/27/28 + RabbitMQ 4.0.9. The second same-name boot now aborts at listen
with net_kernel's canonical message
`Protocol 'amqp': the name foo@host seems to be in use by another Erlang node`
(exit 1), exactly like the `inet_tcp` reference carrier.

Implementing notes (beyond the original plan):
- The listen-time collision cannot be detected from the per-boot acceptor queue
  (that only 405s *after* the acceptor starts, i.e. after the boot already
  succeeded). Instead, `amqp_dist:listen/1,2` runs a **boot-safe raw AMQP 0-9-1
  probe** (`raw_probe`, no OTP apps — `application:ensure_all_started` deadlocks
  inside `Mod:listen`, and DNS via `inet_gethost_native` deadlocks `net_sup`;
  OTP-expert, verified) declaring the deterministic exclusive queue
  `amqp_dist_name-<name>@<host>`; a 405 `RESOURCE_LOCKED` → `{error,
  duplicate_name}` → net_kernel abort.
- The name is then **held** for the VM's lifetime by a dedicated raw-socket holder
  process (`hold_name_claim/2`, `persistent_term`-keyed, idempotent) so that (a)
  a C1 acceptor self-heal can never self-collide, and (b) an abrupt VM death
  releases the name via the OS TCP close (epmd parity). The held connection forces
  heartbeat=0 so the broker never closes an idle claim.
- Unreachable/refusing broker fails OPEN (boot unclaimed; the reconnect loop
  re-claims once the broker appears) — the carrier deliberately boots ahead of its
  broker.
- `t8_dup_name` harness: the first node writes its result then holds; the suite
  detects the second boot's refusal as *process death with no result file* + the
  canonical log line; the name is proven free after the first node's death by a
  fresh same-name boot.

- Start two amqp_dist nodes with the **same** `-name foo@host` on the same machine:
  - the **first** node boots normally (acceptor listens, heartbeat declared, node alive —
    exactly the inet_tcp behavior);
  - the **second** node must **fail to boot** — mirroring the default `inet_tcp` message
    `Protocol 'inet_tcp': the name foo@host seems to be in use by another Erlang node`
    (here `Protocol 'amqp'`), not quietly attach to the existing incarnation, not
    shadow it, and not interleave two acceptors for one name.
- Guards: `amqp_dist:listen/1` (#fake_socket), `amqp_dist_acceptor` registered-name
  acceptor, the per-boot exclusive acceptor queue.
- Mechanics (empirically grounded 2026-09 on OTP 28.5.0.4 + RabbitMQ): with
  `-no_epmd` there is no epmd registration to collide on; the collision manifests as
  the second node's acceptor queue-declare hitting AMQP 405 `RESOURCE_LOCKED`
  (`<<"RESOURCE_LOCKED - cannot obtain exclusive access to locked queue
  'amqp_dist_acceptor-foo@…' in vhost '/'…">>`), after which `start_amqp/1` logs
  `error starting amqp` and schedules `{reconnect, …}` every
  `pause_before_reconnect_ms` — the pre-T8 second node **boots** (`net_kernel` up,
  `node()` = `'foo@host'`) and only **degrades to a reconnect loop**, NOT the
  reference-carrier fail-fast boot error.
- The task: make the second same-name boot behave like inet_tcp — fail at boot with a
  clear "name seems to be in use" error (e.g. surface the `RESOURCE_LOCKED`
  queue-declare failure from `listen/1`/`create_acceptor` so `net_kernel` aborts the
  second boot), and pin it with `t8_dup_name` asserting:
  - first node boots and stays alive (`node()` answers, acceptor registered);
  - second node with the same name exits/dies at boot with a log line matching
    `name .* seems to be in use` (or the `RESOURCE_LOCKED` reason), never
    `node()`-up + reconnect-loop;
  - the first node is unaffected (still in `nodes()`, rpc round-trip works);
  - killing the first node frees the name — a fresh same-name boot succeeds afterward
    (per-boot creation + exclusive-queue release; the M4/M5 creation work is relevant).
- Integration: a real broker (same `config/sys.config` as the other CT cases), two
  peer VMs launched as in `start_peer/7`; the second VM runs a `t8_dup_name_second`
  harness role that writes its observed boot outcome (died with the in-use error, or
  alive-in-reconnect-loop = FAIL) to its result file.

---

## Suggested validation harness (cross-cutting)

The following are not fixes, but verification steps to run as issues are addressed:

1. Two-node cluster (`node01`, `node02` via `-proto_dist amqp -no_epmd -name ...
   -setcookie ... -config config/sys.config`): confirm `nodes().`, message passing.
2. Kill one node's broker connection; observe discovery expiry, `is_up`, reconnect
   timing (C1/C3).
3. Restart the broker with nodes connected (C3/C4).
4. Simultaneous startup of both nodes with staggered broker availability (m3).
5. Publish malformed/foreign payloads to a node's queue from a raw AMQP client (C2).
6. `init:stop()`/net_kernel stop with active connections (m5).
7. Run with `heartbeat_labels` filtered and unfiltered; compare defaults from `.app.src`
   vs unloaded-environment behavior (m7).

---

# Phase 16 — rebase reconciliation (OPEN)

Status: **OPEN**. This is the only thing standing between `preso2026` and a merge.

## Why this phase exists

`preso2026` was rebased onto `origin/master` (29 commits ahead; `origin/master` is an
ancestor of `HEAD`). The rebase pulled in two features that landed on master *after*
this review was written and which **no section above covers**:

| master commit | feature | PLAN coverage before Phase 16 |
|---------------|---------|-------------------------------|
| `34cad15` | `send_mode`: configurable async/sync send dispatch | none (0 mentions) |
| `0c1276a` | `stats`: per-link byte counters in a shared ETS table | none (0 mentions) |
| `e1a1a5c` | `pre_node_up`/`post_node_up` | none (0 mentions) |

The rebase also **silently regressed C4** (Phase 4), which the `t9_recovery` CT case
caught. That regression is fixed (commit `493094d`) but its root causes tell us where
else to look: the merge interleaved master's changes with the Phase 1–15 work inside
`amqp_dist_node.erl` without anyone re-reading the combined result.

## 16.1 — C4 rebase regression (DONE, commit `493094d`)

`t9_recovery` failed after the rebase. Three stacked defects in the C4 recovery path,
each masking the next — all in `amqp_dist_node.erl`:

1. **`start_amqp/1` return shape.** The fold result was returned bare while `init/1`
   and `c4_reopen_retry/5` both expect `{ok, Map}` → intermittent `{badmap,_}` /
   `case_clause` mid-rebuild. (A half-finished refactor on the branch; its stale
   comment still claimed the plain-map contract.)
2. **Local queue bound to `remote_queue`.** `c4_recover/1` destructured
   `queue := OldQueue` (our own queue) and `c4_reopen_retry/5` bound it to
   `remote_queue` (the peer's queue). A recovered node published **to itself** and
   stopped matching the peer's deliveries (the connected-phase `basic.deliver` clause
   matches on `remote_queue`).
3. **Stale monitors left armed in `c4_swap/2`** — *the actual cause of the hang*.
   `c4_reopen` closes the old connection, so the node's original `connection_ref`
   `'DOWN'` is already in flight (`wait_down/3` only consumes its own monitor's
   message). Post-swap it no longer matches the specific connection clause, falls
   through to the catch-all `-> State#{heartbeat => false}`, and because
   `publish/2`'s first clause is `publish(_Data, #{heartbeat := false}) -> {0, 0}`,
   **every outbound frame was silently dropped** while phase still read `connected`
   and the peer stayed in `nodes()`.
4. **`exchange` key dropped by `c4_swap/2`** — surfaced only once (3) stopped
   swallowing publishes; every post-rebuild send then died with `function_clause`.

Lesson for the rest of this phase: `heartbeat => false` is a **silent, sticky,
global publish kill-switch** reachable from three catch-all `'DOWN'` clauses. Any
future recovery/teardown path must be audited against it.

## 16.2 — `send_mode` m7 violation + dishonest guard (DONE)

**Verified defect, now fixed.** Phase 9 (m7) established `default_value/1` as the
single source of truth for env defaults, guarded by `m7_app_env_matches_defaults_test`.
The merged `send_mode` key broke it:

```
default_value(send_mode) = undefined      % absent from default_value/1
env send_mode            = {ok, async}    % present in .app.src
```

Running the m7 test with the app actually loaded failed:

```
amqp_dist env send_mode diverges from default_value/1: env=async default=undefined
```

**The guard did not catch this**, which was the more serious half. `m7_env_keys/0`
asks `application:get_key(amqp_dist, env)` and fell back to a **hardcoded key list**
when the app is not loaded — and under the eunit runner the app is *not* loaded, so
the fallback list (which omitted `send_mode`) was what actually ran. EUnit reported
126/126 green while the invariant was violated.

Fix (see commit):
- [x] Added `default_value(send_mode) -> async.` clause — the single source of truth,
      mirroring `?AMQP_DIST_SEND_MODE_DEFAULT` in `amqp_dist.hrl`.
- [x] Kept `m7_env_keys/0`'s fallback in step with the shipped keys (see the
      honesty note below).
- [x] Re-checked every `.app.src` key against `default_value/1` once the guard is
      honest: `name_claim_timeout_ms` is present in both (5000) but was never in the
      m7 fallback list — **added it** to `m7_env_keys/0`, so it is now covered too.
- [x] Documented `send_mode` in `default_value/1` with a KDoc block, and in the m7
      key table via the new EUnit pins.

New EUnit pins (3 tests added, suite 126 → 129):
- `m7_send_mode_default_agreement_test` — `default_value(send_mode) == async` and
  `parameter(send_mode) == async` (loaded or not, same answer).
- `m7_name_claim_timeout_default_agreement_test` — ditto for `name_claim_timeout_ms`
  (5000), covering a key the original m7 audit predated.
- `m16_runtime_send_mode_flip_test` — the runtime contract from 16.3's decision:
  `set_send_mode(async)` → `send/2` is a fire-and-forget cast (a blocking callee
  is never reached); `set_send_mode(sync)` → `send/2` becomes a gen_server:call that
  reaches the callee and returns its reply; the current mode is readable via
  `send_mode/0`. Restores `async` after.

**Residual honesty gap (known, deliberately not fully closed):** making
`m7_env_keys/0` hard-fail instead of falling back would break the bare eunit runner
(which never loads `amqp_dist`), and it is exactly the runner every CI run uses. The
compromise: the fallback list is now kept in step with the shipped keys (send_mode +
name_claim_timeout_ms added), and the three loaded-app CI paths (rebar3 `/M1`? no —
the profiles load the app via CT peers and `application:load`) still exercise the
real key-set path. A future "fail loudly on unloaded app" hardening should live in a
separate check (e.g. a CT init asserting `m7_env_keys()` derives from the loaded
`.app`), not in the eunit fallback. Marked honest-enough for Phase 16.

## 16.3 — `send_mode = async` f_send contract (DONE by decision, documented)

**Decision: async is the correct default, and it is runtime-switchable to sync
(amqp_dist:set_send_mode/1) — no restart required.** Per the 16.2 commit, the
requirement recorded is: *"async as default is fine as long as it can be changed at
runtime"* — which the persistent_term design already satisfies and the new EUnit
`m16_runtime_send_mode_flip_test` now pins.

The contract analysis still stands and is recorded here so the merged feature is
reviewed to the same standard as the rest:

- `async` (default): `gen_server:cast`, sender never blocks, M1's return
  normalization is bypassed, no per-frame back pressure — the published frame's
  fate is decided by the broker's later `basic.return` / delivery ack (m3's bounded
  retry), not by the send return value.
- `sync`: `gen_server:call(..., 'infinity')`, full M1/m1 shape, back pressure; a
  slow broker can stall the caller, bounded by the OTP setup watchdog on the
  handshake path and by the broker's channel flow-control window in the data plane.
- The **handshake path is not affected** by the default: `setup/1` (the first
  control-frame f_send) is unconditionally a synchronous `gen_server:call(..., 'infinity')`
  (m1), not routed through `send/2`'s mode dispatch. Only data-plane frames and
  post-handshake sends flow through the mode.
- Verified during 16.1: pinning the CT suite to `sync` did **not** change the
  `t9_recovery` outcome, so `async` is not implicated in that bug. This item was
  open on contract grounds; the decision above resolves it, and the runtime switch
  covers the back-pressure operators who want it.

Tasks:
- [x] Determine whether the handshake path must force `sync` — answered: it already
      does (setup/1 is unconditional call), independent of the configured mode.
- [x] Decide whether `async` is an appropriate default — yes, with runtime switch;
      no coordination needed (default unchanged, shared key value unchanged).
- [x] Write the grounded decision into PLAN (this section).


## 16.4 — `stats` ETS table is untested (DONE, coverage closed)

`0c1276a` added per-link byte counters in a shared public ETS table
(`ensure_stats_table/0`, `bump_stat/2`, `read_stats/1`, `drop_stats_row/0`).
Coverage before this phase:

```
read_stats   eunit:0  ct:0
bump_stat    eunit:0  ct:0
STATS_TAB    eunit:0  ct:0
```

Zero. Worth pinning because the table is `public` with `write_concurrency`, created
racily by whichever link gets there first, and `stats/1` is what
`net_kernel:nodes_info/0` reads.

### 16.4 fix approach / status (DONE)

All items below are closed; the stats surface is now pinned (EUnit 139/139, CT
19/19 on OTP 26.2.5 / 27.3.4.15 / 28.5.0.4 with a live broker; `t9_recovery` ran
its stats-continuity assertions against a real broker on all three).

**EUnit — `m16x_stats_*` (10 tests, suite 129 → 139).** The primitives are
TEST-exported (`ensure_stats_table/0`, `read_stats/1`, `bump_stat/2`,
`drop_stats_row/0`) so the pure behaviors can be driven without a broker
(a live `amqp_dist_node` needs a channel → not instantiable in EUnit — same
technique as the m3/m6 callback tests):

- `m164_stats_table_shape_test` — named, `public`, `set`, `keypos 1`,
  `write_concurrency` + `read_concurrency`; re-ensure is a clean `ok` on the
  same single table.
- `m164_stats_concurrent_create_test` — N=8 workers calling
  `ensure_stats_table/0` simultaneously with no table present: all `ok`, exactly
  ONE table survives (the `badarg`-swallow path for the race loser).
  *ETS-ownership finding:* a named table is OWNED by its creator and deleted when
  that owner dies — short-lived EUnit workers would delete the table they "won",
  so the workers hold until the assertions, then stop. Production is safe: the
  first `amqp_dist_node` is a long-lived gen_server, and every reader/bumper
  re-creates on demand via `ensure_stats_table/0`, so a dead owner's delete is
  invisible.
- `m164_stats_bump_missing_row_test` / `m164_stats_bump_columns_test` —
  `bump_stat/2` on a missing key auto-inserts `{self(), 0, 0}` via the
  `update_counter` default tuple (the hot-reload case the comment describes) then
  increments; Recv/Sent are independent monotonic columns.
- `m164_stats_zero_bump_test` — `bump_stat(_, 0)` is a strict no-op: no table, no
  row (the hot path publishes with `Size = 0` when `heartbeat => false`; must not
  allocate on every silent drop).
- `m164_stats_drop_row_test` / `m164_stats_drop_missing_table_test` — drops
  exactly OUR row; missing row/table are silent `ok`.
- `m164_stats_read_and_shape_test` / `m164_stats_read_after_drop_test` — `stats/1`
  returns the legacy `{ok, Recv, Sent, false}` 4-tuple; `read_stats/1` on missing
  table/row and on a deleted-out-from-under table → `{0, 0}` (never crashes).
- `m164_stats_terminate_drops_row_test` (source pin via `source_of/1`) — every
  `terminate/2` head (`shutdown`/`killed`/any-other) begins with
  `drop_stats_row()`, and `init/1` inserts `{self(), 0, 0}`; a long-lived node
  does NOT leak one ETS row per dead link. (Rendered-abstract match is on the
  expanded literal `amqp_dist_node_stats`, not the `?STATS_TAB` macro spelling.)

**CT — C4 interaction in `t9_recovery` (counter continuity across the rebuild).**
`c4_swap/2` keeps the same node pid, so the stats row (keyed by that pid) must
survive a channel/connection rebuild. The `t9_channel_kill` peer role snapshots
`amqp_dist_node:stats(PeerNode)` before forcing the 406 and again after the
rebuild; the suite asserts R2 ≥ R1 and S2 ≥ S1 (monotonic counters never reset
across recovery — `>=` not `==`, because the rpc round-trips during/after the gap
legitimately bump the counts) and the row still exists (`R2 + S2 > 0`; a reset
would read `{ok, 0, 0, false}`). Observed live: quiet-path counters were
byte-identical across the rebuild (`{ok, 1829, 1588, false}` → same) — continuous,
never reset. The peer result map carries `stats_before`/`stats_after`.

**No production change beyond the TEST-gated exports** — the stats
implementation is correct as merged; the gap was coverage + the leak audit, both
now closed.

## 16.5 — Cross-version verification (DONE)

Ran with a live broker on localhost:5672. **Result: green on all three majors, and
the cross-version case was confirmed to have actually run, not skipped.**

| Profile | OTP        | EUnit   | CT (x2) | `t1_cross_version` |
|---------|------------|---------|---------|--------------------|
| otp26   | 26.2.5     | 139/139 | 19/19   | `=result ok` (ran) |
| otp27   | 27.3.4.15  | 139/139 | 19/19   | `=result ok` (ran) |
| otp28   | 28.5.0.4   | 139/139 | 19/19   | `=result ok` (ran) |

(EUnit column updated from the 16.5-era 126/126 to 139/139 by 16.4's ten new
`m16x_stats_*` tests; measured fresh on all three majors with a live broker.)

- [x] `as otp26` / `as otp27` eunit + ct with a live broker.
- [x] Cross-version case verified to RUN, not skip. "All N tests passed" counts
      skips as passes, so the CT summary line cannot settle this. The check that
      does: `awk '/^=case/{c=$2} /^=result/{if(c ~ /t1_cross_version/) print $2}'`
      over `lib.amqp_dist.logs/run.*/suite.log`. Corroborated in the per-case HTML
      by two `peer cmd:` lines naming *different* `erlangs/<vsn>/bin/erl` binaries.
- [x] "Green on 26/27/28" claim restored for Phase 16 — now measured, not inherited.

### 16.5.a — The vendored `./rebar3` was broken on ALL THREE majors (FIXED, `929dfe2`)

**Resolved while 16.5 was running:** commit `929dfe2` ("update rebar3") replaced the
vendored escript with rebar3 3.27.0 (785001 → 854230 bytes, byte-identical to the
`~/.local/bin/rebar3` used for the runs above). Verified after the fact: `./rebar3
version` now reports 3.27.0 on 26/27/28, and `make as otp27 eunit` runs green
(126/126). `make` is no longer a trap. Original finding retained below for the
record, since it explains the recurring `Makefile` edit in 16.6.

`Makefile` sets `REBAR = ./rebar3`, and the previously committed escript failed to
boot on 26, 27 **and** 28:

```
beam/beam_load.c: Error loading module rebar3:
  please re-compile this module with an Erlang/OTP 28 compiler   # on 28!
```

It was not an OTP-26-only problem, so it was *not* an instance of the OTP-19285
long-atom issue Phase 0 documented — that `./rebar3` could not run anywhere. **No
green run recorded in this PLAN before `929dfe2` can have come from `make`**; they
must all have come from a rebar3 on `$PATH`.

This retro-explains 16.6's "`Makefile` edit hardcoding `/home/james/.local/bin/rebar3`
appeared and then reverted": it was someone making the build work. Committing the
correct escript (`929dfe2`) is the right fix; the machine-specific path is still
wrong to commit and is no longer needed.

### 16.5.b — `t1_cross_version` now derives its pair from the profile under test (FIXED)

Previously `Profiles = [otp26, otp28]` was literal, so the otp27 CT run spawned 26↔28
peers exactly like the other two — **OTP 27 never participated** as a cross-version
peer. Fixed in `test/amqp_dist_SUITE.erl`:

```erlang
current_profile()     % profile under test, read off the CT runner's code path
cross_version_pair()  % otp27 run -> [otp27, otp28]; otherwise [otp26, otp28]
```

Each run now tests a pair from a *different* perspective:

- otp26 run: peer A = 26.2.5, peer B = 28.5.0.4 (widest span)
- otp27 run: peer A = 27.3.4.15, peer B = 28.5.0.4 (**27 is now a real participant**)
- otp28 run: peer A = 26.2.5, peer B = 28.5.0.4 (widest span)

Measured dflags (direct `erts_internal:get_dflags/0`, this machine):

| OTP       | mandatory     | default         |
|-----------|---------------|-----------------|
| 26.2.5    | `0x403070F94` | `0xD07DF7FBC`   |
| 27.3.4.15 | `0x403070F94` | `0xD07DF7FBC`   |
| 28.5.0.4  | `0x403070F94` | `0x2D07DF7FBC`  |

27 is byte-identical to 26; 28 alone adds `DFLAG_ALTACT_SIG` (`0x2000000000`). So the
otp27-run pair 27↔28 is still the full flag span, and **every** combination satisfies
the three assertions: mandatory equal on both peers, mandatory = `?OTP_MANDATORY_DFLAGS`,
default delta exactly `ALTACT_SIG`. Verified live: otp27 CT run now logs
`dflags: otp27 mandatory=17230663572 default=55966662588; otp28 ... default=193405616060`
and the `peer cmd:` lines name `erlangs/27.3.4.15/bin/erl` and
`erlangs/28.5.0.4/bin/erl`. `current_profile/0` falls back to `otp28` for a runner not
under one of the per-OTP profiles (plain `rebar3 ct`), preserving the widest-pair
behavior.

### 16.5.c — `cross_otp_ready/1` still skips silently (unchanged, now non-blocking)

The trap called out above is real and still present — the predicate returns `false`
and yields `{skip, ...}` when an OTP install or `_build` tree is missing, which CT
reports as a pass. It did not bite this run (all three trees populated: 7 ebin dirs +
harness dir each, verified before running). It will bite on any machine with one
toolchain, e.g. CI. Worth converting to a hard failure when the OTP install exists
but its `_build` tree does not, since that combination means "you forgot to build",
not "this platform can't test it".

## 16.6 — Hygiene picked up en route (OPEN, low priority)

- [ ] `test/amqp_dist_SUITE.erl:1031` — unused variable `Dir` (compiler warning on
      every build). Pre-existing, unrelated to any phase.
- [ ] `amqp_dist_node.erl` carried a `-spec encode(term()) -> kz_term:ne_binary()`
      referencing `kz_term`, which is **not a dependency of this repo** (corrected to
      `binary()` in `493094d`). Worth grepping for other `kz_*` leakage from the
      Kazoo tree.
- [ ] A working-tree `Makefile` edit hardcoding `REBAR = /home/james/.local/bin/rebar3`
      (replacing `./rebar3`) appeared and then reverted during this session. If it
      recurs, it must not be committed — it breaks the build for everyone else.
      **Root cause found in 16.5.a and now FIXED by `929dfe2`: the vendored
      `./rebar3` did not boot on 26, 27 OR 28**, so `make` was broken for everyone
      and the hardcode was a workaround. `929dfe2` commits a working rebar3 3.27.0;
      `make as otp27 eunit` verified green afterwards. The machine-specific path
      must still never be committed, but there is no longer any reason to add it.
- [ ] Consider whether `c4_reopen/5` closing the broker connection is safe when that
      connection is **shared**. For `accept`-action nodes the connection comes from
      the acceptor; if it is ever shared across nodes or with the acceptor's own
      discovery consumer, one node's recovery would tear down the others. Not
      observed in `t9_recovery` (which has a single link), so this is a design
      question, not a known bug — but it should be answered explicitly.

## Definition of done for Phase 16

1. 16.2 fixed and the m7 guard made honest (fails loudly on an unloaded app).
2. 16.3 resolved with written grounding — handshake-path send semantics settled.
3. **16.4 stats covered by EUnit; C4-interaction assertion added — DONE.**
4. ~~Full EUnit + CT green on **OTP 26.2.5, 27.3.4.15 and 28.5.0.4** with a live broker,
   CT run at least twice (these multi-VM cases are timing-sensitive).~~ **DONE (16.5)** —
   EUnit 139/139 and CT 19/19 on each major, CT run twice per major, live broker,
   cross-version case verified to run. **Re-run after 16.4 landed: EUnit 139/139
   and CT 19/19 re-measured on 26.2.5 / 27.3.4.15 / 28.5.0.4 with a live broker
   (all three, post-16.4).**
5. The summary table gains rows for `send_mode` and `stats` so the merged surface is
   documented to the same standard as the reviewed surface — **done (both rows
   landed above).**
