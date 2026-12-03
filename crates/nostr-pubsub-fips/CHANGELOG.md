# Changelog

## 0.6.11 - 2026-12-04

- Optimize high-peer FIPS pubsub paths:
  - Track active/close-wait state and pending retries incrementally in `WireTcpDriver` (`try_refresh_touched_active`, `ServiceRetry::is_settled_connected`) so steady-state receives touch only affected peers instead of scanning all 500+ connections.
  - Add bounded `identity_cache` and thread `source_npub` through frame dispatch (eliminating repeated `bech32` encode/decode per inbound frame).
  - Short-circuit `ClientRole::Full` outbound validation (avoiding redundant Schnorr re-verification on outbound frames).
  - Eliminate `fmt::format_inner`, per-peer `HashMap` allocations, and redundant `String` clones in `select_policy_peers` live-event fanout.
  - Use O(1) `HashSet` lookup for `local_instance_npubs` in `connected_peer_links`.
- Update to `nvpn-fips-core` `=0.4.127`, `nvpn-fips-tcp` `=0.2.7`, `nvpn-fips-tcp-endpoint` `=0.2.61`, and `nostr-pubsub-social-graph` `0.3.4` (with bounded pubkey parse caching).

## 0.6.10 - 2026-12-03

- Optimize `WireTcpDriver` for high-peer seeds: zero-alloc active-peer fast path, `HashMap` peer/connection tables with O(1) peer index, targeted `pending_read_peers` polling, reused `write_scratch`, and bounded `npub_cache`.
- Update to `nvpn-fips-core` `=0.4.126` and `nvpn-fips-tcp-endpoint` `=0.2.60`.
- Keep `nostr-pubsub` (`0.1.24`), `nostr-pubsub-reconcile` (`0.1.4`), and `nostr-pubsub-social-graph` (`0.3.2`) caret-compatible with both `0.1.24`/`0.1.25` consumers.

## 0.6.9 - 2026-12-03

- Harden FIPS pubsub stream, TCP wire, peer feed, and pending-want security boundaries.
- Update to `nostr-pubsub` 0.1.25, `nostr-pubsub-reconcile` 0.1.5, and `nostr-pubsub-social-graph` 0.3.3, narrow `tokio` features, drop unused dev `nostr-sdk`, and exclude tests/examples/changelog from the published `.crate` archive.

## 0.6.6 - 2026-11-16

- Add public peer feeds with Negentropy catch-up, wire-compatible with the
  TypeScript client: `subscribe_feed`, `FipsPubsubSubscription::set_feed_peers`
  and the `feed` module (`FEED-SYNC/1` frames, `wf1-ts-N`/`cf1-ts-N` request
  ids, feed windows and sessions). Feed sessions use
  `nostr-pubsub-reconcile` 0.1.4.
- Ordinary requests, replay and other frames are unchanged.

## 0.6.5 - 2026-11-16

Use the shared FIPS core 0.4.123 and TCP endpoint 0.2.57.

## 0.6.4 - 2026-11-11

- Accept kind 1060 message envelopes that name no recipient.
  `FipsAnonymousPublisher` used to require exactly one `p` tag on kind 1060; it
  now also sends a message with no `p` tag when it has exactly one `["v","2"]`
  and one non-empty `header` tag, the shape `nostr-double-ratchet` 0.0.177
  produces. Messages with one `p` are sent exactly as before. Kinds 1059 and
  21111 still need exactly one `p`.
- The refusal text is now "anonymous publisher requires a private encrypted
  envelope" instead of "…one recipient-bound private envelope".
- Matching, subscriptions, forwarding and serving are unchanged, as are wire
  frames. A receiver finds a message without a `p` through an `authors` filter
  on the sender key.

## 0.5.51

- Use FIPS core 0.4.119 and TCP endpoint 0.2.54 so receiver reports from
  strict client neighbors do not trigger ancestry repair traffic.
  Preserve pubsub behavior and TCP wire 0.2.6.

## 0.5.50

- Reserve room for a receive batch in the bounded retained-history queue,
  preventing small peer limits from dropping simultaneous discovery and
  application history requests. The default capacity remains unchanged.

- Use FIPS core 0.4.118 and TCP endpoint 0.2.53 for application-owned
  strict client endpoints, peer admission and authenticated accepting UDP hints.

## 0.5.49

- Use FIPS core 0.4.117 and TCP endpoint 0.2.52 to support peer recovery
  when the underlying FIPS connection switches from UDP to WebSocket.

## 0.5.48

- Use FIPS core 0.4.116 and TCP endpoint 0.2.51 so applications can pass
  their existing FIPS endpoint to the pubsub provider.

## 0.5.46 - 2026-10-28

- Use FIPS core 0.4.115 and TCP endpoint 0.2.50 for the verified
  allocation improvement while preserving FIPS protocol behavior.
- Use social-graph 0.2.4 to reuse verified rating parsing in publication
  decisions, replay, and recording.

## 0.5.45 - 2026-10-27

- Use FIPS core 0.4.114 and TCP endpoint 0.2.49 for the route-refresh
  allocation improvement while preserving FIPS protocol behavior.

## 0.5.44 - 2026-10-27

- Use FIPS core 0.4.113 and TCP endpoint 0.2.48 for the control-handler
  allocation improvement and safe Tokio descriptor registration.

## 0.5.42 - 2026-10-27

- Release remote TCP state before explicit client shutdown completes, so a
  replacement client restores subscriptions on an existing FIPS connection.
- Use FIPS core 0.4.111 and TCP endpoint 0.2.46 for immediate service
  re-registration after shutdown. Preserve the existing wire protocol.

## 0.5.41 - 2026-10-26

- Rotate equally rated live inventory recipients by event and local identity,
  preserving quality ranking and unknown-peer exploration. Keep connection
  selection stable so fair event forwarding does not churn FIPS streams.

## 0.5.40 - 2026-10-26

- Use FIPS core 0.4.110 and TCP endpoint 0.2.45 for the DTLS cryptography
  security update. Preserve pubsub wire formats, privacy roles, and resource bounds.

## 0.5.37 - 2026-10-21

- Use FIPS core 0.4.107 and TCP endpoint 0.2.42 for BLE reconnect recovery.
  Preserve pubsub wire formats, privacy roles, provider receipts, and resource bounds.

## 0.5.36 - 2026-10-20

- Require an explicit public-author allowlist for every identified receiver EVENT and INV export, including cached public profiles, endpoint adverts, unknown kinds and retained exact-ID replay. Keep the full public-gossip role unchanged.

## 0.5.35 - 2026-10-20

- Add consuming, anonymous one-event publisher operations with provider-bound OK receipts. Older or unreachable providers cannot acknowledge a local cache-only send.
- Add receive-only and one-subject anonymous discovery roles. Block private cache, inventory and retained replay export from identified receivers.
- Opt public providers into bounded anonymous submissions without adding unknown senders to the provider roster. Keep default admission closed.

## 0.5.34 - 2026-10-18

- Use FIPS core 0.4.106 and TCP endpoint 0.2.41 to retain the refreshed WebRTC
  and mDNS fixes. Keep pubsub wire formats, authentication, and resource bounds.

## 0.5.33 - 2026-10-18

- Use FIPS core 0.4.105 and TCP endpoint 0.2.40 for handshake reply hardening,
  failed tree announcement recovery, and DNS query screening. Keep pubsub wire
  formats, event authentication, and resource bounds.

## 0.5.31 - 2026-10-18

- Use FIPS core 0.4.103 and TCP endpoint 0.2.38 for routing-role status,
  initial connection-message recovery, and less repeated discovery verification.
  Preserve pubsub wire formats, event authentication, and resource bounds.

## 0.5.30 - 2026-10-17

- Use FIPS core 0.4.102 and TCP endpoint 0.2.37 for negotiated client-only
  routing. Preserve pubsub wire formats, event verification, and resource bounds.

## 0.5.29 - 2026-10-14

- Use FIPS core 0.4.101 and TCP endpoint 0.2.36 for confirmed fallback recovery
  after a lost initial UDP handshake reply and to retain received packets across
  bounded processing turns. Keep the relay verification cache and existing pubsub
  wire formats and resource bounds.

## 0.5.28 - 2026-10-14

- Use FIPS core 0.4.100 and TCP endpoint 0.2.35 to reduce mobile crypto-worker
  wakeups for isolated small packets while preserving pubsub behavior, wire
  formats, authentication, and resource bounds.

## 0.5.27 - 2026-10-13

- Require FIPS core 0.4.99 and TCP endpoint 0.2.34 for application-owned carrier
  sockets and host name resolution. Preserve pubsub wire formats, resource bounds,
  and cryptographic event verification.

## 0.5.26 - 2026-10-12

- Keep events with exhausted hop budgets available to local subscriptions, but
  omit them from peer replay before applying the request limit. This prevents
  invalid zero-hop inventory frames and leaves room for forwardable events.

## 0.5.24 - 2026-10-11

- Wake TCP processing at retransmission, probe, and close deadlines instead of
  polling idle streams. Continue buffered application work immediately and
  retain the independent peer-discovery cadence and retry backoff.
- Select on input readiness, then finish the selected receive batch without
  cancellation by another command or timer.
- Compare cached binary event IDs directly and avoid rebuilding peer identities
  just to format a publish receipt.
- Require FIPS core 0.4.97, TCP core 0.2.6, and TCP endpoint 0.2.32. Preserve the
  pubsub wire format, resource bounds, and cryptographic event verification.

## 0.5.23 - 2026-10-10

- Require FIPS core 0.4.96 and TCP endpoint 0.2.31 for bounded handshake retries
  and control processing. Preserve pubsub behavior, query deadlines, and wire formats.

## 0.5.22 - 2026-10-08

- Require FIPS core 0.4.95, TCP core 0.2.5, and TCP endpoint 0.2.30 to bound idle
  control work and retransmission attempts while preserving packet and loss accounting.
- Refresh idle peer selection once per second independently of TCP timers,
  and skip TCP timer wakeups when there are no connections. Keep startup,
  inbound traffic, and application sends immediate.
- Start failed-service retry delays when the connection fails, with bounded
  backoff and wakeups at the actual deadline. Preserve queued messages and
  resume faster retries after a stable connection or fresh service discovery.
  Retain the failure backoff when a peer accepts TCP and immediately closes it.
- Include corrected TCP acknowledgment recovery while preserving the pubsub
  wire format, query deadlines, and TCP timer cadence.

## 0.5.21 - 2026-10-08

- Require TCP/FIPS 0.2.4 to avoid false fast retransmission on receiver window
  updates and to reset stale duplicate acknowledgment counts. Keep FIPS core
  0.4.94, TCP endpoint 0.2.29, discovery policy, and pubsub behavior unchanged.

## 0.5.20 - 2026-10-06

- Preserve pending replies and peer subscriptions when an inbound pubsub peer
  becomes a discovered outgoing peer; add local subscriptions on its existing
  stream.
- Preserve streams when a connected direct peer gains a local service advert.
  Physical link changes and advertised service restarts still reset streams.
- Keep query deadlines, resource limits, wire format, and dependency versions
  unchanged.

## 0.5.19 - 2026-10-04

- Preserve signed events in a bounded FIFO when a local subscription channel
  fills. Consumer progress refills the channel without losing pending events,
  reordering newer arrivals, or replacing fresh source provenance with replay.
- Expose sticky `Lagged` delivery status when both local delivery bounds fill,
  stop only the affected wire subscription, and drain admitted events before
  EOF. Callback subscriptions also finish draining when asynchronously closed
  after lag or client shutdown.
- Require `nostr-pubsub` 0.1.16 for delivery status. Callers must reconcile missed
  events against authoritative history or an event store; reopening resumes live
  delivery but cannot guarantee recovery after replay-cache eviction.
- Keep FIPS core 0.4.94, TCP 0.2.3, TCP endpoint 0.2.29, and the pubsub wire
  format unchanged.

## 0.5.18 - 2026-10-04

- Require FIPS core 0.4.94 and TCP endpoint 0.2.29 for bounded concurrent
  discovery. Keep the pubsub wire format, External peerfinding guard, and
  opt-in inbound provider defaults unchanged.

## 0.5.17 - 2026-10-04

- Let public providers reserve bounded inbound connections for authenticated
  routed clients, without requiring a preconfigured client roster. Admission
  remains disabled by default.
- Release all peer TCP state when a client disconnects or its idle lease
  expires; replay local subscriptions when an inbound client becomes selected.
- Use TCP 0.2.3 and TCP endpoint 0.2.28 for early datagram admission and complete
  peer cleanup. FIPS core remains 0.4.93 and the pubsub wire format is unchanged.

## 0.5.14 - 2026-10-03

- Use FIPS core 0.4.91 and TCP endpoint 0.2.24 so unanswered WebRTC offers
  retry after an authenticated peer restart, retaining their original deadline.

## 0.5.13 - 2026-10-02

- Accept a valid response from any already-requested provider after retrying
  another peer, preserving its subscription and propagation budget.
- Penalize expired requests only for providers that were actually asked.
- Apply selected-peer and application admission policies before incoming TCP
  handshakes can allocate connection state.
- Serve bounded historical peer requests from an application-owned local event
  store without expanding the transport's memory cache or blocking live traffic.
- Let fresh subscriptions refetch evicted bodies whose IDs are still remembered,
  including responses carried by an older overlapping subscription.
- Combine batched filters' replay budgets within the existing client cap, so
  requesting one event from each filter can return every requested event.
- Release the attached event store on shutdown even when applications retain
  the stopped client.
- Preserve bounded event-ID observations across subscription close, so repeated
  answers already in flight do not penalize an honest provider.
- Flush ready output after bounded command batches and received frames, avoiding
  a wait for the next poll while preserving byte limits and backpressure.
- Allow repeated event-store detachment after shutdown, and release replaced
  stores outside internal locks.
- Require FIPS core 0.4.90 and TCP endpoint 0.2.23 for handshake and lookup
  recovery under load.

## 0.5.12 - 2026-10-01

- Add `fresh_subscriber()` to observe new peer responses over an existing client
  without replaying its local cache. Matching new peer inventory can confirm a
  cached signed event; ordinary subscription replay and deduplication are unchanged.
- Keep the shared client alive while the fresh subscription provider is retained.

## 0.5.11 - 2026-10-01

- Bound deduplication bookkeeping during event, peer, and subscription churn.
  Preserve FIFO eviction, generation checks, and peer/subscription scoping.

## 0.5.10 - 2026-10-01

- Update to FIPS core 0.4.89 and TCP endpoint 0.2.22. Pubsub wire behavior
  is unchanged.

## 0.5.9 - 2026-10-01

- Update to FIPS core 0.4.88 and TCP endpoint 0.2.21 for incremental pending
  Bloom deadlines under peer load. Pubsub wire behavior is unchanged.

## 0.5.8 - 2026-09-30

- Update to FIPS core 0.4.87 and TCP endpoint 0.2.20 for shared Bloom-filter
  aggregation under peer load. Pubsub wire behavior is unchanged.

## 0.5.7 - 2026-09-30

- Update to FIPS core 0.4.86 and TCP endpoint 0.2.19 for linear peer snapshots
  and routing recovery under load. Pubsub wire behavior is unchanged.

## 0.5.6 - 2026-09-28

- Update to FIPS core 0.4.83 and TCP endpoint 0.2.18 for connection lifecycle,
  discovery, and identity recovery improvements. Pubsub wire behavior is unchanged.

## 0.5.5 - 2026-09-15

- Update to FIPS core 0.4.82 and TCP endpoint 0.2.17 for recovery of
  unanswered sparse traffic and interrupted UDP path handshakes.

## 0.5.4 - 2026-09-10

- Bound repeated service connection attempts to one per three seconds per
  selected peer, including subscription-triggered sends. First attempts remain
  immediate; retained subscriptions recover when a late service becomes ready.
  The default 500 ms one-shot query timeout can expire during this retry window.
- Validate peer identities after admission checks and borrow temporary selection
  keys to remove repeated decoding and copies without caching trust decisions.
- Update to FIPS core 0.4.81 and TCP endpoint 0.2.16. FIPS sizes initial crypto
  work allocations to admitted batches while retaining full-batch capacity,
  continuation growth, packet ordering and the existing wire protocols.
- Request missing route coordinates through existing bounded lookup when a
  session needs to rekey. Key rotation can recover after coordinate cache
  eviction while an existing data route remains active.

## 0.5.3 - 2026-09-10

- Add `shutdown_shared()` so applications can close subscriptions and join owned
  tasks while providers still retain the client. Reject new work after shutdown
  starts and preserve unfinished joins across cancellation.

## 0.5.2 - 2026-09-10

- Apply the shared bounded peer selector and optional trusted-rater policy in
  high-level clients. Trust entrypoints default to empty; service quality alone
  does not grant authority to rate peers or access application data.
- Manage the bounded rating subscription and paced publication with the client.
- Update to FIPS core 0.4.79 and TCP endpoint 0.2.15 for quieter idle feedback.

## 0.5.1 - 2026-09-09

- Restore and announce an evicted payload when a local application explicitly
  retries the original signed event. A durable outbox can now recover messages
  beyond the live replay window after a peer arrives.
- Keep inbound gossip deduplication and payload/seen-ID bounds unchanged.
  Applications should pace retry batches within their configured replay window.
- Reject oversized record prefixes immediately and close only the offending
  stream, preserving healthy peers' frames. Expose framing and transport
  failures through `transport_error_count()`.
- Update to FIPS 0.4.78, TCP 0.2.2 and TCP endpoint 0.2.14 for retained-route
  recovery and bounded repair of a flight of packets lost during an outage.
  Real WebSocket regressions recover through an uninterested restarted router,
  including 70 signed events against a 64-event replay window.

## 0.5.0 - 2026-09-09

- Reach known application service identities through ordinary FIPS routing,
  including intermediates that run no pubsub client. Replace the bounded routed
  roster without rebuilding application subscriptions.
- Add `routed_peers` to `FipsPubsubClientOptions`. Existing explicit struct
  literals must add this field or use `..Default::default()`; this source change
  is why the release advances to 0.5. The wire protocol is unchanged.
- Preserve a stable bounded subset when the endpoint has more physical peers
  than pubsub capacity. Release all old peer state and queue capacity on
  selection turnover; retain/replay subscriptions across recovered streams.
- Update to `nvpn-fips-core` 0.4.77 and `nvpn-fips-tcp-endpoint` 0.2.13,
  including bounded future timestamp skew for signed routing ratings.

## 0.4.19 - 2026-09-08

- Update to `nvpn-fips-core` 0.4.76 and `nvpn-fips-tcp-endpoint` 0.2.12
  for UDP receive error backoff. Wire formats are unchanged.

## 0.4.18 - 2026-09-07

- Update to `nvpn-fips-core` 0.4.75 and `nvpn-fips-tcp-endpoint` 0.2.11 so
  authenticated pubsub carriers recover automatically after a same-identity
  recipient restarts and loses its previous encrypted session.
- Pubsub, FIPS, and TCP/FIPS wire formats are unchanged.

## 0.4.17 - 2026-09-05

- Update to `nvpn-fips-core` 0.4.74 and `nvpn-fips-tcp-endpoint` 0.2.10 for
  bounded replay bookkeeping, authenticated direct-path updates, and correct
  delivery-feedback timing when a quiet path becomes active.
- Inherit corrected simultaneous-handshake ownership and bounded retries for
  the first queued payload while mesh reachability is still arriving.
- Pubsub, FIPS, and TCP/FIPS wire formats are unchanged.

## 0.4.16 - 2026-09-04

- Update to `nvpn-fips-core` 0.4.73 and `nvpn-fips-tcp-endpoint` 0.2.9 so
  authenticated pubsub carriers inherit the routing, transport cleanup, and
  BLE identity hardening.
- Pubsub, FIPS, and TCP/FIPS runtime and wire behavior are unchanged.

## 0.4.15 - 2026-08-31

- Update to `nvpn-fips-core` 0.4.72 and `nvpn-fips-tcp-endpoint` 0.2.8 so
  release verification uses the corrected configured-peer cache fixtures.
- Pubsub, FIPS, and TCP/FIPS runtime and wire behavior are unchanged.

## 0.4.14 - 2026-08-31

- Update to `nvpn-fips-core` 0.4.71 and `nvpn-fips-tcp-endpoint` 0.2.7 so
  authenticated pubsub carriers reuse validated configured-peer identities
  during liveness recovery.
- Pubsub and FIPS wire formats and retry timing are unchanged.

## 0.4.13 - 2026-08-31

- Update to `nvpn-fips-core` 0.4.70 and `nvpn-fips-tcp-endpoint` 0.2.6 so
  authenticated pubsub carriers retry recovered direct paths promptly across
  repeated outages.
- Pubsub and FIPS wire formats are unchanged.

## 0.4.12 - 2026-08-31

- Update to `nvpn-fips-core` 0.4.69 and `nvpn-fips-tcp-endpoint` 0.2.5 so
  authenticated pubsub carriers recover across consecutive outages without
  stale loss feedback immediately degrading the restored direct route.
- Pubsub and FIPS wire formats are unchanged.

## 0.4.11 - 2026-08-28

- Update to `nvpn-fips-core` 0.4.68 and `nvpn-fips-tcp-endpoint` 0.2.4 so
  pubsub streams share repeated roaming, rekey, and live-rebind recovery fixes.
- Pubsub and TCP/FIPS wire formats are unchanged.

## 0.4.10 - 2026-08-28

- Update to `nvpn-fips-core` 0.4.67 and `nvpn-fips-tcp-endpoint` 0.2.3 so
  direct-path payload validation survives in-flight fallback traffic during a
  live network rebind. The pub/sub API and FIPS/TCP wire behavior are
  unchanged.

## 0.4.9 - 2026-08-28

- Update to `nvpn-fips-core` 0.4.66 and `nvpn-fips-tcp-endpoint` 0.2.2 so
  repeated underlay outages and live source-address changes re-arm an
  exhausted direct-path handshake without changing the pub/sub API or FIPS
  wire behavior.

## 0.4.8 - 2026-08-25

- Use the Nostr VPN-maintained `nvpn-fips-core` 0.4.65, `nvpn-fips-tcp` 0.2.1,
  and `nvpn-fips-tcp-endpoint` 0.2.1 packages while preserving the existing
  Rust API names and FIPS wire behavior.

## 0.4.7 - 2026-07-21

- Stop driving an empty TCP/FIPS state machine after the authenticated carrier
  link disappears. Active, connecting, and closing streams retain the 200 ms
  retransmission cadence while idle mobile clients avoid needless polls.

## 0.4.6 - 2026-07-21

- Keep stable authenticated FIPS peer identities out of the 200 ms TCP timer
  path. Decode an npub only when its authenticated link changes, preserving
  retransmission timing while reducing mobile idle CPU and allocation churn.
- Raise the FIPS dependency floor to 0.4.34 for the roaming, reconnect,
  liveness, and rekey repairs.

## 0.4.5 - 2026-07-20

- Bound live `INV` propagation to a deterministic per-event peer fanout. The
  same signed event selects a stable peer set while fresh event IDs rotate the
  load, preserving ordinary multi-hop gossip and late-peer replay without
  multiplying every announcement across every connected adjacency.

## 0.4.4 - 2026-07-20

- Subscribe every high-level FIPS pubsub client to default `fips-overlay-v1`
  kind `37195` endpoint adverts, publish the local signed advert into bounded
  replay, refresh it at half its signed TTL (at most every 30 minutes), and
  ingest received adverts through the transport-neutral FIPS validator without
  opening Nostr relay sockets. Reserve this internal subscription in addition
  to the configured application subscription limit.
- Add optional shared social-graph event admission at the FIPS pubsub boundary,
  before a received event enters local delivery, replay, or multi-hop gossip.

## 0.4.3 - 2026-07-19

- Keep separate bounded accepted-event and observed-ID caches. Structurally
  valid full events and inventory claims are observed per authenticated peer
  and subscription epoch before policy acceptance, with 1,024 IDs per scope
  and a 16,384-ID aggregate ceiling.
- Suppress repeated out-of-filter delivery, score objective provider
  misbehavior with decay, and disconnect providers behind a bounded reconnect
  cooldown after sustained abuse. Malformed records count more strongly;
  isolated filter races do not affect event authors or social reputation.
- Quiesce idle FIPS pubsub transport work, bound provider retries, and expose
  wire/TCP/cooldown counters without changing the reliable INV/WANT/EVENT
  protocol.
- Expose policy checks for already verified Nostr events so callers retain the
  verified object across admission and avoid duplicate signature validation.

## 0.4.2 - 2026-07-18

- Retry `WANT` against its sole advertised provider until the ordinary
  addressed `EVENT` arrives; alternate providers still rotate first. This
  closes live mesh delivery gaps when a queued request coincides with a
  FIPS-TCP connection transition.

## 0.4.1 - 2026-07-18

- Use grouped `INV`, one-event `WANT`, and ordinary addressed `EVENT` for both
  bounded historical replay and new live events over reliable FIPS-TCP.
- Depend on `nostr-pubsub` 0.1.13 so FIPS sources compose with the shared
  historical/live router used by Hashtree indexes and traditional relays.

## 0.4.0 - 2026-07-18

- Carry ordinary Nostr `REQ`, `EVENT`, and `CLOSE` frames exclusively over
  reliable `fips-tcp` on FIPS service port 7368; remove the raw-FSP datagram
  carrier and compatibility fallback.
- Add grouped subscription-scoped `INV`/`WANT` live delivery: duplicate inventories
  from many peers and open subscriptions select one provider and fetch one
  ordinary `EVENT`, then fan it out to every matching local subscription.
- Bound pending inventory, alternate-provider retry, replay, peer, record, and
  byte state; expose delivery counters for deterministic mesh observability.
- Preserve the low-level generic Inv/WANT TCP driver for applications that do
  not use Nostr subscription semantics.

## 0.3.2 - 2026-07-18

- Add an explicit excluded-transport set for applications whose FIPS pubsub
  carrier must not recursively select the transport it is carrying.
- Keep every other authenticated connected peer eligible; default clients
  retain the existing all-transport behavior.

## 0.3.1 - 2026-07-16

- Add a bounded, sans-I/O Inv/WANT record layer for reliable `fips-tcp`
  carriers, with split/coalesced large records and bounded retained input.
- Apply event admission before cache, delivery, or forwarding and peer policy
  before queueing traffic.
- Restore verified durable snapshots into the existing bounded mesh cache and
  replay inventories on every peer connection or reconnection.
- Add the manually driven `fips-tcp-endpoint` production carrier with generic
  service namespace/version, bounded partial-write queues, deterministic
  duplicate-stream selection, and explicit reconnect ownership.
- Exercise two real FIPS endpoints through large split records, coalesced
  records, simultaneous and late connection, forced reconnect, replay, and
  queue pressure.

## 0.3.0 - 2026-07-15

- Move the adapter to `fips-core 0.4.0` without changing its bounded FSP
  datagram protocol.
- Keep external peerfinding on the application-provided `EventBus`; the
  adapter neither opens relay sockets nor adds an adapter-local workaround.
- Advertise `nostr.pubsub/1` only for the lifetime of the registered FSP
  service.
