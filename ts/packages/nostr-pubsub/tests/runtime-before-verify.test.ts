import { afterEach, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { finalizeEvent, verifyEvent } from 'nostr-tools/pure';
import {
  MemoryEventStore,
  NostrRuntime,
  compileNostrFilter,
  matchCompiledFilter,
  matchCompiledFilterHeader,
  type NostrEvent,
  type NostrRuntimeOptions,
  type QueryEvent,
  type RuntimeSource,
} from '../src/index.js';
import { extractRawEventHeader } from '../src/raw-event-filter.js';
import { RuntimeRelayFixture, until } from './runtime-relay-fixture.js';
import { ReconciliationRelayFixture } from './runtime-reconciliation-fixture.js';

const cleanup: Array<() => Promise<void>> = [];
afterEach(async () => {
  for (const stop of cleanup.splice(0).reverse()) await stop();
});

const inGraphSecret = new Uint8Array(32).fill(11);
const strangerSecret = new Uint8Array(32).fill(22);

function makeEvent(secret: Uint8Array, content: string, kind = 1, created_at = 1_000, tags: string[][] = []): NostrEvent {
  return finalizeEvent({ content, kind, created_at, tags }, secret);
}

const IN_GRAPH_PUBKEY = makeEvent(inGraphSecret, 'seed').pubkey;

function makeRuntime(options: NostrRuntimeOptions = {}): NostrRuntime {
  const client = new NostrRuntime({
    websocketImplementation: WebSocket as unknown as typeof globalThis.WebSocket,
    historyTimeoutMs: 1500,
    reconnectDelayMs: 10,
    ...options,
  });
  cleanup.push(() => client.close());
  return client;
}

async function makeRelay(): Promise<RuntimeRelayFixture> {
  const server = new RuntimeRelayFixture();
  await server.url();
  cleanup.push(() => server.close());
  return server;
}

describe('NostrRuntime beforeVerify pre-verification filter', () => {
  it('skips crypto, storage, and errors for rejected relay events while still verifying spoofed accepted events', async () => {
    const server = await makeRelay();
    const store = new MemoryEventStore();
    let verifyCalls = 0;
    let preFilterCalls = 0;
    const errors: Error[] = [];

    const client = makeRuntime({
      relays: [await server.url()],
      store,
      beforeVerify: (ev) => {
        preFilterCalls++;
        return ev.pubkey === IN_GRAPH_PUBKEY;
      },
      verifyEvent: (ev) => {
        verifyCalls++;
        return verifyEvent(ev);
      },
      onError: (err) => errors.push(err),
    });

    const trusted = makeEvent(inGraphSecret, 'hello from graph', 1, 100);
    const stranger = makeEvent(strangerSecret, 'noise outside graph', 1, 101);
    const strangerBadSig: NostrEvent = { ...makeEvent(strangerSecret, 'forged outside', 1, 102), sig: '0'.repeat(128) };
    const spoofedTrusted: NostrEvent = { ...makeEvent(inGraphSecret, 'spoofed author', 1, 103), content: 'tampered' };

    server.events.push(trusted, stranger, strangerBadSig, spoofedTrusted);

    const result = await client.query([{ kinds: [1] }], { cache: 'network-only' });

    expect(result.complete).toBe(true);
    expect(result.events.map((e) => e.id)).toEqual([trusted.id]);
    expect(preFilterCalls).toBe(4);
    expect(verifyCalls).toBe(2); // trusted + spoofedTrusted only; neither stranger reached verifyEvent
    expect(errors).toEqual([]);
    expect(client.metrics().filteredEvents).toBe(2);
    expect(client.metrics().verificationFailures).toBe(1);
    expect((await store.query([{ kinds: [1] }])).map((e) => e.id)).toEqual([trusted.id]);
  });

  it('supports per-subscription overrides and null opt-out on a shared batched runtime without cross-delivery leaks', async () => {
    const server = await makeRelay();
    let verifyCalls = 0;
    let sharedPredicateCalls = 0;

    const inGraphOnly = (ev: NostrEvent): boolean => {
      sharedPredicateCalls++;
      return ev.pubkey === IN_GRAPH_PUBKEY;
    };

    const client = makeRuntime({
      relays: [await server.url()],
      beforeVerify: inGraphOnly,
      verifyEvent: (ev) => {
        verifyCalls++;
        return verifyEvent(ev);
      },
    });

    const gotDefaultA: string[] = [];
    const gotDefaultB: string[] = [];
    const gotUnfiltered: string[] = [];
    const gotKind7Only: string[] = [];
    let eoseCount = 0;
    const onEose = () => { eoseCount++; };

    // All four share one batched relay REQ window.
    client.subscribe([{ kinds: [1, 7] }], { onEvent: (e) => gotDefaultA.push(e.id), onEose }, { cache: 'network-only' });
    client.subscribe([{ kinds: [1, 7] }], { onEvent: (e) => gotDefaultB.push(e.id), onEose }, { cache: 'network-only' });
    client.subscribe(
      [{ kinds: [1, 7] }],
      { onEvent: (e) => gotUnfiltered.push(e.id), onEose },
      { cache: 'network-only', beforeVerify: null },
    );
    client.subscribe(
      [{ kinds: [1, 7] }],
      { onEvent: (e) => gotKind7Only.push(e.id), onEose },
      { cache: 'network-only', beforeVerify: (ev) => ev.kind === 7 },
    );

    await until(() => eoseCount === 4);

    const trustedNote = makeEvent(inGraphSecret, 'trusted note', 1, 200);
    const strangerNote = makeEvent(strangerSecret, 'stranger note', 1, 201);
    const strangerReaction = makeEvent(strangerSecret, '+', 7, 202);

    server.emit(trustedNote);
    server.emit(strangerNote);
    server.emit(strangerReaction);

    await until(() => gotUnfiltered.length === 3);
    await new Promise((resolve) => setTimeout(resolve, 25));

    expect(gotDefaultA).toEqual([trustedNote.id]);
    expect(gotDefaultB).toEqual([trustedNote.id]);
    expect(gotUnfiltered).toEqual([trustedNote.id, strangerNote.id, strangerReaction.id]);
    expect(gotKind7Only).toEqual([strangerReaction.id]);
    // Shared predicate was deduplicated across both matching default listeners (3 relay + 3 admit fanout = 6, not 12).
    expect(sharedPredicateCalls).toBeLessThanOrEqual(6);
    // Each event was verified once across all four subscriptions.
    expect(verifyCalls).toBe(3);
  });

  it('evaluates a shared beforeVerify once across many batched subscribers and skips verification when none accept', async () => {
    const server = await makeRelay();
    let verifyCalls = 0;
    let predicateCalls = 0;

    const inGraphOnly = (ev: NostrEvent): boolean => {
      predicateCalls++;
      return ev.pubkey === IN_GRAPH_PUBKEY;
    };

    const client = makeRuntime({
      relays: [await server.url()],
      beforeVerify: inGraphOnly,
      verifyEvent: (ev) => {
        verifyCalls++;
        return verifyEvent(ev);
      },
    });

    let ready = 0;
    const delivered: string[] = [];
    for (let i = 0; i < 10; i++) {
      client.subscribe(
        [{ kinds: [1] }],
        { onEvent: (e) => delivered.push(e.id), onEose: () => { ready++; } },
        { cache: 'network-only' },
      );
    }
    await until(() => ready === 10);

    server.emit(makeEvent(strangerSecret, 'spam-1', 1, 300));
    server.emit(makeEvent(strangerSecret, 'spam-2', 1, 301));
    await until(() => client.metrics().filteredEvents === 2);

    expect(verifyCalls).toBe(0);
    expect(predicateCalls).toBe(2);
    expect(delivered).toEqual([]);
  });

  it('filters live and historical custom RuntimeSource events without verificationFailures or query errors', async () => {
    let verifyCalls = 0;
    const errors: Error[] = [];
    let emitLive!: (event: QueryEvent) => void;

    const histTrusted = makeEvent(inGraphSecret, 'hist-trusted', 1, 400);
    const histStranger = makeEvent(strangerSecret, 'hist-stranger', 1, 401);
    const liveStranger = makeEvent(strangerSecret, 'live-stranger', 1, 402);
    const liveTrusted = makeEvent(inGraphSecret, 'live-trusted', 1, 403);

    const peer: RuntimeSource = {
      id: 'p2p-feed',
      subscribe: (_filters, handler) => {
        emitLive = handler;
        return { close() {} };
      },
      query: async () => ({
        complete: true,
        events: [
          { event: histTrusted as never, source: { id: 'p2p-feed', kind: 'peer' }, priority: 100 },
          { event: histStranger as never, source: { id: 'p2p-feed', kind: 'peer' }, priority: 100 },
        ],
      }),
    };

    const client = makeRuntime({
      relays: [],
      sources: [peer],
      beforeVerify: (ev) => ev.pubkey === IN_GRAPH_PUBKEY,
      verifyEvent: (ev) => {
        verifyCalls++;
        return verifyEvent(ev);
      },
      onError: (err) => errors.push(err),
    });

    const received: string[] = [];
    let completion: { complete: boolean; reason: string } | undefined;
    client.subscribe(
      [{ kinds: [1] }],
      {
        onEvent: (e) => received.push(e.id),
        onEose: (status) => { completion = status; },
      },
      { cache: 'network-only' },
    );

    await until(() => completion !== undefined);
    expect(completion).toMatchObject({ complete: true, reason: 'eose' });
    expect(received).toEqual([histTrusted.id]);
    expect(verifyCalls).toBe(1);

    emitLive({ event: liveStranger as never, source: { id: 'p2p-feed', kind: 'peer' }, priority: 100 });
    emitLive({ event: liveTrusted as never, source: { id: 'p2p-feed', kind: 'peer' }, priority: 100 });

    await until(() => received.length === 2);
    expect(received).toEqual([histTrusted.id, liveTrusted.id]);
    expect(verifyCalls).toBe(2);
    expect(errors).toEqual([]);
    expect(client.metrics().verificationFailures).toBe(0);
    expect(client.metrics().filteredEvents).toBe(2);
  });

  it('applies beforeVerify on local cache replay while allowing direct ingest and publish', async () => {
    const server = await makeRelay();
    const store = new MemoryEventStore();
    let verifyCalls = 0;

    const trusted = makeEvent(inGraphSecret, 'cached trusted', 1, 500);
    const stranger = makeEvent(strangerSecret, 'cached stranger', 1, 501);
    const published = makeEvent(strangerSecret, 'explicit publish', 1, 502);
    await store.put(trusted);
    await store.put(stranger);

    const client = makeRuntime({
      relays: [await server.url()],
      store,
      beforeVerify: (ev) => ev.pubkey === IN_GRAPH_PUBKEY,
      verifyEvent: (ev) => {
        verifyCalls++;
        return verifyEvent(ev);
      },
    });

    const filteredCache = await client.query([{ kinds: [1] }], { cache: 'cache-only' });
    expect(filteredCache.events.map((e) => e.id)).toEqual([trusted.id]);
    expect(verifyCalls).toBe(1); // stranger in cache was never verified

    const unfilteredCache = await client.query([{ kinds: [1] }], { cache: 'cache-only', beforeVerify: null });
    expect(unfilteredCache.events.map((e) => e.id).sort()).toEqual([trusted.id, stranger.id].sort());
    expect(verifyCalls).toBe(2);

    // Direct ingest and publish bypass default beforeVerify, but filtered listeners still exclude rejected fanout.
    const liveFiltered: string[] = [];
    const liveAll: string[] = [];
    client.subscribe([{ kinds: [1] }], { onEvent: (e) => liveFiltered.push(e.id) }, { cache: 'network-only' });
    client.subscribe([{ kinds: [1] }], { onEvent: (e) => liveAll.push(e.id) }, { cache: 'network-only', beforeVerify: null });

    const pubReport = await client.publish(published, { requireAck: true });
    expect(pubReport.accepted).toBe(true);

    const ingested = makeEvent(strangerSecret, 'explicit ingest', 1, 503);
    expect(await client.ingest(ingested)).toBe(true);

    await until(() => liveAll.includes(published.id) && liveAll.includes(ingested.id));
    expect(liveFiltered).toEqual([]);
  });

  it('respects beforeVerify inheritance, override, and null opt-out in queryTransientRelay', async () => {
    const server = await makeRelay();
    let verifyCalls = 0;
    const trusted = makeEvent(inGraphSecret, 'transient trusted', 0, 600);
    const stranger = makeEvent(strangerSecret, 'transient stranger', 0, 601);
    server.events.push(trusted, stranger);

    const client = makeRuntime({
      relays: [],
      beforeVerify: (ev) => ev.pubkey === IN_GRAPH_PUBKEY,
      verifyEvent: (ev) => {
        verifyCalls++;
        return verifyEvent(ev);
      },
    });

    const url = await server.url();
    const inherited = await client.queryTransientRelay(url, [{ kinds: [0] }]);
    expect(inherited.events.map((e) => e.id)).toEqual([trusted.id]);
    expect(verifyCalls).toBe(1);

    const optedOut = await client.queryTransientRelay(url, [{ kinds: [0] }], { beforeVerify: null });
    expect(optedOut.events.map((e) => e.id).sort()).toEqual([trusted.id, stranger.id].sort());
    expect(verifyCalls).toBe(2);

    const overridden = await client.queryTransientRelay(url, [{ kinds: [0] }], {
      beforeVerify: (ev) => ev.pubkey !== IN_GRAPH_PUBKEY,
    });
    expect(overridden.events.map((e) => e.id)).toEqual([stranger.id]);
  });

  it('skips NIP-77 reconciliation for pre-filtered batches and keeps it for unfiltered subscriptions', async () => {
    const relay = new ReconciliationRelayFixture();
    const url = await relay.url();
    cleanup.push(() => relay.close());

    const now = Math.floor(Date.now() / 1000);
    relay.events.push(makeEvent(strangerSecret, 'stranger-history', 1, now - 30));

    const client = makeRuntime({
      relays: [url],
      reconciliation: { timeoutMs: 400, capabilityTimeoutMs: 100 },
    });

    let filteredEose = false;
    const sub1 = client.subscribe(
      [{ kinds: [1] }],
      { onEvent() {}, onEose: () => { filteredEose = true; } },
      { beforeVerify: (ev) => ev.pubkey === IN_GRAPH_PUBKEY },
    );
    await until(() => filteredEose);
    await new Promise((resolve) => setTimeout(resolve, 40));
    expect(relay.metadataRequests).toBe(0);
    expect(relay.frames.some((frame) => frame[0] === 'NEG-OPEN')).toBe(false);
    sub1.close();

    // An unfiltered subscription on the same runtime still reconciles normally.
    const recovered: string[] = [];
    client.subscribe([{ kinds: [1] }], { onEvent: (e) => recovered.push(e.id) });
    await until(() => relay.frames.some((frame) => frame[0] === 'NEG-OPEN'));
    expect(relay.metadataRequests).toBe(1);
  });

  it('fails closed when beforeVerify throws, rejects invalid options, and drops malformed relay frames before beforeVerify', async () => {
    expect(() => makeRuntime({ beforeVerify: 'bad' as unknown as NostrRuntimeOptions['beforeVerify'] })).toThrow(TypeError);

    const server = await makeRelay();
    const errors: Error[] = [];
    let verifyCalls = 0;
    let preFilterCalls = 0;

    const client = makeRuntime({
      relays: [await server.url()],
      verifyEvent: (ev) => {
        verifyCalls++;
        return verifyEvent(ev);
      },
      onError: (err) => errors.push(err),
    });

    expect(() => client.subscribe([{ kinds: [1] }], { onEvent() {} }, { beforeVerify: 42 as unknown as null })).toThrow(TypeError);

    const delivered: string[] = [];
    let eosed = false;
    client.subscribe(
      [{ kinds: [1] }],
      { onEvent: (e) => delivered.push(e.id), onEose: () => { eosed = true; } },
      {
        cache: 'network-only',
        beforeVerify: (ev) => {
          preFilterCalls++;
          if (ev.content === 'boom') throw new Error('predicate exploded');
          return ev.pubkey === IN_GRAPH_PUBKEY;
        },
      },
    );
    await until(() => eosed);

    // Send a hostile malformed frame directly on the socket (non-array tag entry + short id).
    for (const [socket, subs] of server.clients) {
      for (const id of subs.keys()) {
        socket.send(JSON.stringify(['EVENT', id, {
          id: 'short', pubkey: IN_GRAPH_PUBKEY, created_at: 100, kind: 1, tags: [null], content: 'malformed', sig: '0'.repeat(128),
        }]));
        // Out-of-filter event (kind 999) should skip both beforeVerify and verifyEvent.
        socket.send(JSON.stringify(['EVENT', id, makeEvent(inGraphSecret, 'wrong kind', 999, 700)]));
      }
    }

    const exploding = makeEvent(inGraphSecret, 'boom', 1, 701);
    const healthy = makeEvent(inGraphSecret, 'healthy', 1, 702);
    server.emit(exploding);
    server.emit(healthy);

    await until(() => delivered.length === 1);
    expect(delivered).toEqual([healthy.id]);
    expect(preFilterCalls).toBe(2); // exploding + healthy only
    expect(verifyCalls).toBe(1); // healthy only
    expect(errors.map((e) => e.message)).toEqual(['predicate exploded']);
  });

  it('skips JSON.parse on relays via beforeParse (with rawJson) and out-of-filter headers, and ignores embedded content keys', async () => {
    const server = await makeRelay();
    const trusted = makeEvent(inGraphSecret, JSON.stringify({ pubkey: makeEvent(strangerSecret, 'x').pubkey, kind: 999, id: '0'.repeat(64) }), 1, 800);
    const stranger = makeEvent(strangerSecret, 'noise '.repeat(200), 1, 801);
    const wrongKind = makeEvent(inGraphSecret, 'wrong kind', 7, 802);

    // Soundness check: alphabetically-sorted JSON with embedded fake "pubkey" in content still reads the real top-level header.
    const alphaJson = JSON.stringify([
      'EVENT',
      'pubsub-9',
      {
        content: trusted.content,
        created_at: trusted.created_at,
        id: trusted.id,
        kind: trusted.kind,
        pubkey: trusted.pubkey,
        sig: trusted.sig,
        tags: trusted.tags,
      },
    ]);
    expect(extractRawEventHeader(alphaJson)).toEqual({
      subId: 'pubsub-9',
      id: trusted.id,
      pubkey: trusted.pubkey,
      kind: 1,
      created_at: 800,
    });
    expect(extractRawEventHeader('["EOSE","pubsub-9"]')).toBeNull();

    let beforeParseCalls = 0;
    let sawRawJson = 0;
    let verifyCalls = 0;
    let parsedEventFrames = 0;
    const origParse = JSON.parse;
    JSON.parse = ((text: string, reviver?: Parameters<typeof JSON.parse>[1]) => {
      if (typeof text === 'string' && text.startsWith('["EVENT"')) parsedEventFrames++;
      return origParse(text, reviver);
    }) as typeof JSON.parse;

    try {
      const client = makeRuntime({
        relays: [await server.url()],
        beforeParse: (header, rawJson) => {
          beforeParseCalls++;
          if (typeof rawJson === 'string') sawRawJson++;
          return header.pubkey === IN_GRAPH_PUBKEY;
        },
        verifyEvent: (ev) => {
          verifyCalls++;
          return verifyEvent(ev);
        },
      });

      const delivered: string[] = [];
      let eosed = false;
      client.subscribe(
        [{ kinds: [1] }],
        { onEvent: (e) => delivered.push(e.id), onEose: () => { eosed = true; } },
        { cache: 'network-only' },
      );
      await until(() => eosed);

      // Send 3 frames directly (alphabetical trusted, normal stranger, out-of-filter kind 7).
      for (const [socket, subs] of server.clients) {
        for (const id of subs.keys()) {
          socket.send(JSON.stringify(['EVENT', id, {
            content: trusted.content,
            created_at: trusted.created_at,
            id: trusted.id,
            kind: trusted.kind,
            pubkey: trusted.pubkey,
            sig: trusted.sig,
            tags: trusted.tags,
          }]));
          socket.send(JSON.stringify(['EVENT', id, stranger]));
          socket.send(JSON.stringify(['EVENT', id, wrongKind]));
        }
      }

      await until(() => delivered.length === 1 && client.metrics().filteredEvents === 1);
      await new Promise((resolve) => setTimeout(resolve, 25));

      expect(delivered).toEqual([trusted.id]);
      // Only the single accepted trusted event was JSON.parse'd; both stranger and wrongKind skipped JSON.parse.
      expect(parsedEventFrames).toBe(1);
      expect(beforeParseCalls).toBe(2); // trusted + stranger (wrongKind dropped by compiled header filter before beforeParse)
      expect(sawRawJson).toBe(2);
      expect(verifyCalls).toBe(1);
    } finally {
      JSON.parse = origParse;
    }
  });

  it('supports beforeParse opt-out (null), custom rawJson tag check, and compiled filter edge cases', async () => {
    const server = await makeRelay();
    const mentioned = makeEvent(strangerSecret, 'hi star', 1, 900, [['p', IN_GRAPH_PUBKEY]]);
    const unrelated = makeEvent(strangerSecret, 'unrelated', 1, 901, [['p', 'f'.repeat(64)]]);
    server.events.push(mentioned, unrelated);

    const client = makeRuntime({
      relays: [await server.url()],
      beforeParse: (header, rawJson) => {
        if (header.pubkey === IN_GRAPH_PUBKEY) return true;
        return typeof rawJson === 'string' ? rawJson.includes(IN_GRAPH_PUBKEY) : true;
      },
    });

    const filtered = await client.query([{ kinds: [1] }], { cache: 'network-only' });
    expect(filtered.events.map((e) => e.id)).toEqual([mentioned.id]);
    expect(client.metrics().filteredEvents).toBe(1);

    const optedOut = await client.query([{ kinds: [1] }], { cache: 'network-only', beforeParse: null });
    expect(optedOut.events.map((e) => e.id).sort()).toEqual([mentioned.id, unrelated.id].sort());

    // Compiled filter edge cases: until: 0, empty arrays, large tag list (>16), since > until.
    const zeroTs = makeEvent(inGraphSecret, 'epoch', 1, 0, Array.from({ length: 24 }, (_, i) => ['p', i === 20 ? IN_GRAPH_PUBKEY : i.toString(16).padStart(64, '0')]));
    expect(matchCompiledFilter(compileNostrFilter({ until: 0, '#p': [IN_GRAPH_PUBKEY] }), zeroTs)).toBe(true);
    expect(matchCompiledFilter(compileNostrFilter({ until: 0 }), mentioned)).toBe(false);
    expect(matchCompiledFilter(compileNostrFilter({ authors: [] }), zeroTs)).toBe(false);
    expect(matchCompiledFilter(compileNostrFilter({ since: 10, until: 5 }), zeroTs)).toBe(false);
    expect(matchCompiledFilterHeader(compileNostrFilter({ kinds: [1], authors: [IN_GRAPH_PUBKEY] }), zeroTs)).toBe(true);
  });
});
