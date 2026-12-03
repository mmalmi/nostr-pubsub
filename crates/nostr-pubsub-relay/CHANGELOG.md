# Changelog

## 0.1.17 - 2026-12-03

- Harden relay session and live recovery boundaries and bump `nostr-pubsub` to 0.1.25.
- Drop unused `thiserror` dependency, narrow `tokio` features to `macros`/`rt`/`sync`/`time`, and exclude test/changelog files from the published `.crate` archive.

## 0.1.16 - 2026-11-02

- Scope historical queries to each bus’s configured relays when multiple buses share an SDK client. Preserve filtering, verification, deduplication, ordering, and limits.
- Verify query isolation with two actual relays and one shared client.

## 0.1.14 - 2026-10-14

- Reuse successful signature checks for live events repeated across relays or subscriptions, while preserving duplicate callbacks, filter checks, and tamper rejection.

## 0.1.13 - 2026-09-30

- Recover live notification gaps with bounded replay of the original configured relay filters, preserving limits, expiry, duplicate callbacks, and client keys.
- Add optional admission feedback for direct consumers to request replay after transient downstream queue rejection.
- Coalesce repeated gaps, back off failed recovery, and stop replay before closing subscriptions. Recovery remains best effort within relay-retained history.

## 0.1.12 - 2026-09-30

- Share relay reconnect, heartbeat, and subscription replay through `RelaySession` for applications with their own persistent stores and NIP-77 reconciliation.
- Preserve exact relay acknowledgments, history completion and reconciliation frames; report notification gaps explicitly.
- Verify event signatures and subscription filters, and discard forged duplicate events without interrupting other subscriptions.

## 0.1.11 - 2026-07-18

- Implement the shared live-source contract over ordinary relay
  `REQ`/`EVENT`/`CLOSE`, with owned-subscription filtering, signature
  verification, relay provenance, and explicit close fanout.
- Align historical relay reads with NIP-01 OR-filter limits, empty match-all
  queries, global event-ID deduplication, deterministic ordering, and the
  router-wide result limit.

## 0.1.10 - 2026-07-18

- Queue published events to every configured relay without waiting for every
  relay to acknowledge them, preventing an unavailable relay from blocking
  otherwise healthy pubsub delivery.
