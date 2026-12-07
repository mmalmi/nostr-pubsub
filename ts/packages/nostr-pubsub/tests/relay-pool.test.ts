import { afterEach, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { finalizeEvent, generateSecretKey } from 'nostr-tools/pure';
import {
  normalizeRelayUrlKey,
  RelayPool,
  RelayRateLimitError,
} from '../src/pool.js';
import { compileNostrFilter, matchCompiledFilter } from '../src/filter.js';
import { RuntimeRelayFixture, until } from './runtime-relay-fixture.js';

const wsImpl = WebSocket as unknown as typeof globalThis.WebSocket;
const cleanup: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  for (const stop of cleanup.splice(0).reverse()) await stop();
});

async function makeRelay(): Promise<{ server: RuntimeRelayFixture; url: string }> {
  const server = new RuntimeRelayFixture();
  const url = await server.url();
  cleanup.push(() => server.close());
  return { server, url };
}

describe('native RelayPool and RelayConnection', () => {
  it('sends multi-filter REQ in one frame, deduplicates across relays, tracks seenOn, and supports querySync', async () => {
    const r1 = await makeRelay();
    const r2 = await makeRelay();
    const sk = generateSecretKey();
    const e1 = finalizeEvent({ kind: 1, created_at: 100, tags: [['t', 'a']], content: 'one' }, sk);
    const e2 = finalizeEvent({ kind: 7, created_at: 101, tags: [['t', 'b']], content: '+' }, sk);
    r1.server.events.push(e1, e2);
    r2.server.events.push(e1);

    const pool = new RelayPool({ websocketImplementation: wsImpl, trackRelays: true });
    cleanup.push(() => pool.destroy());

    const results = await pool.querySync([r1.url, r2.url], [{ kinds: [1] }, { kinds: [7] }]);
    expect(results.map((e) => e.id).sort()).toEqual([e1.id, e2.id].sort());
    expect(r1.server.requests).toHaveLength(1);
    expect(r1.server.requests[0]).toEqual([{ kinds: [1] }, { kinds: [7] }]);
    expect(pool.seenOn.get(e1.id)?.size).toBe(2);
    expect(pool.listConnectionStatus().get(normalizeRelayUrlKey(r1.url))).toBe(true);
  });

  it('publishes, drops invalid/unmatched events, and destroys mid-connect cleanly without uncaught errors', async () => {
    const r1 = await makeRelay();
    const sk = generateSecretKey();
    const valid = finalizeEvent({ kind: 1, created_at: 200, tags: [], content: 'hello' }, sk);
    const pool = new RelayPool({ websocketImplementation: wsImpl });
    cleanup.push(() => pool.destroy());

    const received: string[] = [];
    let eosed = false;
    const sub = pool.subscribe([r1.url], { kinds: [1] }, {
      onevent: (ev) => received.push(ev.id),
      oneose: () => { eosed = true; },
    });
    await until(() => eosed);

    // Emit forged and wrong-kind events directly over the socket.
    for (const [socket, subs] of r1.server.clients) {
      for (const id of subs.keys()) {
        socket.send(JSON.stringify(['EVENT', id, { ...valid, sig: '0'.repeat(128) }]));
        socket.send(JSON.stringify(['EVENT', id, finalizeEvent({ kind: 9, created_at: 201, tags: [], content: 'wrong' }, sk)]));
      }
    }
    await Promise.all(pool.publish([r1.url], valid));
    await until(() => received.includes(valid.id));
    expect(received).toEqual([valid.id]);
    sub.close();

    // Closing an in-flight connection attempt must not emit uncaught WebSocket errors.
    const transientPool = new RelayPool({ websocketImplementation: wsImpl, maxWaitForConnection: 5000 });
    const pending = transientPool.ensureRelay('ws://127.0.0.1:1').catch((e) => e);
    transientPool.destroy();
    expect(await pending).toBeInstanceOf(Error);
  });

  it('normalizes relay URLs and extracts structured rate limits from CLOSED frames', async () => {
    expect(normalizeRelayUrlKey('relay.example.com:443///')).toBe('wss://relay.example.com/');
    expect(normalizeRelayUrlKey('https://relay.example.com/ws/?b=2&a=1#frag')).toBe('wss://relay.example.com/ws?a=1&b=2');
    expect(matchCompiledFilter(compileNostrFilter({ kinds: [1] }), finalizeEvent({ kind: 1, created_at: 1, tags: [], content: '' }, generateSecretKey()))).toBe(true);

    class ClosedRateLimitSocket {
      static OPEN = 1;
      readyState = 1;
      onopen?: () => void;
      onmessage?: (ev: MessageEvent) => void;
      onclose?: () => void;
      onerror?: () => void;
      constructor(readonly url: string) { queueMicrotask(() => this.onopen?.()); }
      send(raw: string) {
        const [type, id] = JSON.parse(raw);
        if (type === 'REQ') {
          queueMicrotask(() => {
            this.onmessage?.(new MessageEvent('message', {
              data: JSON.stringify(['CLOSED', id, 'rate-limited: slow down', '1500']),
            }));
          });
        }
      }
      close() { this.readyState = 3; this.onclose?.(); }
    }

    const pool = new RelayPool({ websocketImplementation: ClosedRateLimitSocket as unknown as typeof WebSocket });
    cleanup.push(() => pool.destroy());
    const relay = await pool.ensureRelay('wss://rl.example/');
    const rateLimit = await new Promise<RelayRateLimitError | undefined>((resolve) => {
      relay.subscribe([{ kinds: [1] }], {
        onclose: (_reason, rl) => resolve(rl),
      });
    });
    expect(rateLimit).toBeInstanceOf(RelayRateLimitError);
    expect(rateLimit?.retryAfterMs).toBe(1500);
  });

  it('resolves querySync cleanly without TDZ error when allowConnectingToRelay declines every relay', async () => {
    const r1 = await makeRelay();
    const r2 = await makeRelay();
    const pool = new RelayPool({
      websocketImplementation: wsImpl,
      allowConnectingToRelay: () => false,
    });
    cleanup.push(() => pool.destroy());

    const results = await pool.querySync([r1.url, r2.url], { kinds: [1] });
    expect(results).toEqual([]);
    expect(r1.server.clients.size).toBe(0);
    expect(r2.server.clients.size).toBe(0);
  });

  it('returns one publish promise per input URL including duplicates and malformed entries', async () => {
    const r1 = await makeRelay();
    const sk = generateSecretKey();
    const ev = finalizeEvent({ kind: 1, created_at: 300, tags: [], content: 'indexed' }, sk);
    const pool = new RelayPool({ websocketImplementation: wsImpl });
    cleanup.push(() => pool.destroy());

    const promises = pool.publish([r1.url, 'not a valid url:///', r1.url], ev);
    expect(promises).toHaveLength(3);
    const settled = await Promise.allSettled(promises);
    expect(settled[0]?.status).toBe('fulfilled');
    expect(settled[1]?.status).toBe('rejected');
    expect(settled[2]?.status).toBe('fulfilled');
    expect(r1.server.events.filter((item) => item.id === ev.id)).toHaveLength(1);
  });

  it('omits CLOSE for non-REQ control subscriptions and re-answers rotated AUTH challenges', async () => {
    const sentFrames: unknown[][] = [];
    let socketRef: MockAuthSocket | undefined;
    class MockAuthSocket {
      static OPEN = 1;
      readyState = 1;
      onopen?: () => void;
      onmessage?: (ev: MessageEvent) => void;
      onclose?: () => void;
      onerror?: () => void;
      constructor(readonly url: string) {
        socketRef = this;
        queueMicrotask(() => {
          this.onopen?.();
          this.onmessage?.(new MessageEvent('message', { data: JSON.stringify(['AUTH', 'challenge-1']) }));
        });
      }
      send(raw: string) {
        const frame = JSON.parse(raw) as unknown[];
        sentFrames.push(frame);
        if (frame[0] === 'AUTH') {
          const signed = frame[1] as { id: string; tags: string[][] };
          const ch = signed.tags.find((t) => t[0] === 'challenge')?.[1] ?? '';
          queueMicrotask(() => {
            this.onmessage?.(new MessageEvent('message', { data: JSON.stringify(['OK', signed.id, true, `ok:${ch}`]) }));
          });
        } else if (frame[0] === 'EVENT') {
          const ev = frame[1] as { id: string };
          queueMicrotask(() => {
            this.onmessage?.(new MessageEvent('message', {
              data: JSON.stringify(['OK', ev.id, false, 'rate-limited: slow down', '2500']),
            }));
          });
        }
      }
      close() { this.readyState = 3; this.onclose?.(); }
    }

    const sk = generateSecretKey();
    const pool = new RelayPool({ websocketImplementation: MockAuthSocket as unknown as typeof WebSocket });
    cleanup.push(() => pool.destroy());
    const relay = await pool.ensureRelay('wss://auth.example/');

    // Non-REQ control subscription must not send wire CLOSE.
    const control = relay.openSubscription({ id: 'neg-1', oncustom: () => {} });
    control.close();
    expect(sentFrames.some((frame) => frame[0] === 'CLOSE' && frame[1] === 'neg-1')).toBe(false);

    // Replacing an open subscription ID closes the previous handle without sending wire CLOSE.
    const closeReasons: string[] = [];
    relay.openSubscription({ id: 'dup-id', onclose: (r) => closeReasons.push(r) });
    const replacement = relay.openSubscription({ id: 'dup-id' });
    expect(closeReasons).toEqual(['subscription replaced']);
    replacement.close();

    // First AUTH challenge succeeds; rotated second challenge must re-sign and succeed.
    const firstAuth = await relay.auth((tpl) => finalizeEvent(tpl, sk));
    expect(firstAuth).toBe('ok:challenge-1');
    socketRef!.onmessage?.(new MessageEvent('message', { data: JSON.stringify(['AUTH', 'challenge-2']) }));
    const secondAuth = await relay.auth((tpl) => finalizeEvent(tpl, sk));
    expect(secondAuth).toBe('ok:challenge-2');

    // OK rate-limit rejection surfaces RelayRateLimitError.
    const ev = finalizeEvent({ kind: 1, created_at: 301, tags: [], content: 'rl' }, sk);
    await expect(relay.publish(ev)).rejects.toMatchObject({ name: 'RelayRateLimitError', retryAfterMs: 2500 });
  });

  it('isolates throwing onclose callbacks during disconnect and cleans up pool relay state', async () => {
    const r1 = await makeRelay();
    const pool = new RelayPool({ websocketImplementation: wsImpl });
    cleanup.push(() => pool.destroy());
    const relay = await pool.ensureRelay(r1.url);
    const normalized = normalizeRelayUrlKey(r1.url);
    let secondClosed = false;

    relay.subscribe([{ kinds: [1] }], {
      id: 'sub-throws',
      onclose: () => { throw new Error('boom'); },
    });
    relay.subscribe([{ kinds: [1] }], {
      id: 'sub-survives',
      onclose: () => { secondClosed = true; },
    });

    await r1.server.close();
    await until(() => secondClosed && !pool.listConnectionStatus().has(normalized));
    expect(secondClosed).toBe(true);
    expect(pool.listConnectionStatus().has(normalized)).toBe(false);
  });

  it('never pollutes seenOn with unverified event IDs and bounds seenOn/seenIds sizes', async () => {
    const r1 = await makeRelay();
    const sk = generateSecretKey();
    const valid1 = finalizeEvent({ kind: 1, created_at: 400, tags: [], content: 'v1' }, sk);
    const valid2 = finalizeEvent({ kind: 1, created_at: 401, tags: [], content: 'v2' }, sk);
    const valid3 = finalizeEvent({ kind: 1, created_at: 402, tags: [], content: 'v3' }, sk);
    const forgedId = 'f'.repeat(64);

    const pool = new RelayPool({
      websocketImplementation: wsImpl,
      trackRelays: true,
      maxSeenOn: 2,
      maxSeenIds: 2,
    });
    cleanup.push(() => pool.destroy());

    const received: string[] = [];
    let eosed = false;
    const sub = pool.subscribe([r1.url], { kinds: [1] }, {
      onevent: (ev) => received.push(ev.id),
      oneose: () => { eosed = true; },
    });
    await until(() => eosed);

    for (const [socket, subs] of r1.server.clients) {
      for (const id of subs.keys()) {
        socket.send(JSON.stringify(['EVENT', id, { ...valid1, id: forgedId, sig: '0'.repeat(128) }]));
        socket.send(JSON.stringify(['EVENT', id, valid1]));
        socket.send(JSON.stringify(['EVENT', id, valid2]));
        socket.send(JSON.stringify(['EVENT', id, valid3]));
      }
    }
    await until(() => received.length === 3);
    expect(pool.seenOn.has(forgedId)).toBe(false);
    expect(pool.seenOn.size).toBe(2);
    expect(pool.seenOn.has(valid1.id)).toBe(false);
    expect(pool.seenOn.has(valid2.id)).toBe(true);
    expect(pool.seenOn.has(valid3.id)).toBe(true);
    sub.close();
  });

  it('isolates per-caller connect() abort/timeout without breaking concurrent waiters', async () => {
    let openSocket!: () => void;
    let closeCount = 0;
    class DeferredSocket {
      static OPEN = 1;
      readyState = 0;
      onopen?: () => void;
      onmessage?: (ev: MessageEvent) => void;
      onclose?: () => void;
      onerror?: () => void;
      constructor(readonly url: string) {
        openSocket = () => {
          this.readyState = 1;
          this.onopen?.();
        };
      }
      send() {}
      close() { closeCount++; this.readyState = 3; }
    }

    const pool = new RelayPool({
      websocketImplementation: DeferredSocket as unknown as typeof WebSocket,
      maxWaitForConnection: 5_000,
    });
    cleanup.push(() => pool.destroy());

    const abort1 = new AbortController();
    const p1 = pool.ensureRelay('wss://slow.example/', { abort: abort1.signal });
    const p2 = pool.ensureRelay('wss://slow.example/', { connectionTimeout: 5_000 });
    abort1.abort(new Error('caller 1 cancelled'));
    await expect(p1).rejects.toThrow('caller 1 cancelled');
    expect(closeCount).toBe(0);

    openSocket();
    const relay = await p2;
    expect(relay.connected).toBe(true);
  });

  it('reuses warm unconfigured sockets across rapid transient queries and closes them once idle', async () => {
    const r1 = await makeRelay();
    const sk = generateSecretKey();
    const ev = finalizeEvent({ kind: 1, created_at: 500, tags: [], content: 'transient' }, sk);
    r1.server.events.push(ev);
    let connections = 0;
    r1.server.server.on('connection', () => { connections += 1; });

    const { NostrRuntime } = await import('../src/runtime.js');
    const rt = new NostrRuntime({
      relays: [],
      websocketImplementation: wsImpl,
      historyTimeoutMs: 1_000,
      transientIdleTimeoutMs: 60,
    });
    cleanup.push(() => rt.close());

    const streamed: string[] = [];
    const first = await rt.queryTransientRelay(r1.url, [{ kinds: [1] }], {
      onEvent: (item) => streamed.push(item.id),
    });
    expect(first.events.map((item) => item.id)).toEqual([ev.id]);
    expect(streamed).toEqual([ev.id]);

    const second = await rt.queryTransientRelay(r1.url, [{ kinds: [1] }]);
    expect(second.events.map((item) => item.id)).toEqual([ev.id]);
    expect(connections).toBe(1);

    await until(() => r1.server.clients.size === 0);
    expect(r1.server.clients.size).toBe(0);
  });

  it('preserves in-flight REQ on early sibling close, streams runtime.query onEvent, and shares failure backoff', async () => {
    const r1 = await makeRelay();
    const sk = generateSecretKey();
    const e1 = finalizeEvent({ kind: 1, created_at: 600, tags: [['t', 'alpha']], content: 'a' }, sk);
    const e2 = finalizeEvent({ kind: 1, created_at: 601, tags: [['t', 'beta']], content: 'b' }, sk);
    r1.server.events.push(e1, e2);
    r1.server.eoseDelay = 80;

    const { NostrRuntime } = await import('../src/runtime.js');
    const rt = new NostrRuntime({
      relays: [r1.url],
      websocketImplementation: wsImpl,
      batchWindowMs: 10,
      reconnectDelayMs: 250,
      historyTimeoutMs: 1_000,
    });
    cleanup.push(() => rt.close());

    // Two batched queries: first closes mid-flight before EOSE, second must still complete on the same single REQ.
    const streamed: string[] = [];
    const subA = rt.subscribe([{ kinds: [1], '#t': ['alpha'] }], { onEvent: () => {} }, { cache: 'network-only' });
    const queryB = rt.query([{ kinds: [1], '#t': ['beta'] }], {
      cache: 'network-only',
      onEvent: (ev) => streamed.push(ev.id),
    });
    await until(() => r1.server.requests.length === 1);
    subA.close();
    const resultB = await queryB;
    expect(resultB.events.map((item) => item.id)).toEqual([e2.id]);
    expect(streamed).toEqual([e2.id]);
    expect(r1.server.requests).toHaveLength(1);

    // Dead relay shared backoff prevents subsequent batches from hammering the socket.
    let deadAttempts = 0;
    class AlwaysFailSocket {
      static OPEN = 1;
      readyState = 0;
      onopen?: () => void;
      onmessage?: (ev: MessageEvent) => void;
      onclose?: () => void;
      onerror?: () => void;
      constructor(readonly url: string) {
        deadAttempts += 1;
        queueMicrotask(() => this.onerror?.());
      }
      send() {}
      close() { this.readyState = 3; }
    }
    const deadRt = new NostrRuntime({
      relays: ['wss://dead.example/'],
      websocketImplementation: AlwaysFailSocket as unknown as typeof WebSocket,
      batchWindowMs: 0,
      reconnectDelayMs: 500,
      historyTimeoutMs: 1_000,
    });
    cleanup.push(() => deadRt.close());
    await deadRt.query([{ kinds: [1] }], { cache: 'network-only' });
    await deadRt.query([{ kinds: [0] }], { cache: 'network-only' });
    await deadRt.query([{ kinds: [3] }], { cache: 'network-only' });
    expect(deadAttempts).toBe(1);
  });

  it('never injects a synthetic since cursor onto NIP-59 kind 1059 gift-wrap subscriptions on reopen', async () => {
    const r1 = await makeRelay();
    const sk = generateSecretKey();
    const recipient = 'b'.repeat(64);
    const now = Math.floor(Date.now() / 1_000);
    const firstWrap = finalizeEvent(
      { kind: 1059, created_at: now - 10_000, tags: [['p', recipient]], content: 'wrap-1' },
      sk,
    );
    const secondEarlierWrap = finalizeEvent(
      { kind: 1059, created_at: now - 100_000, tags: [['p', recipient]], content: 'wrap-2' },
      sk,
    );
    r1.server.events.push(firstWrap);

    const { NostrRuntime } = await import('../src/runtime.js');
    const rt = new NostrRuntime({
      relays: [r1.url],
      websocketImplementation: wsImpl,
      batchWindowMs: 10,
      historyTimeoutMs: 1_000,
    });
    cleanup.push(() => rt.close());

    const received: string[] = [];
    const live = rt.subscribe(
      [{ kinds: [1059], '#p': [recipient] }],
      { onEvent: (ev) => received.push(ev.id) },
      { cache: 'network-only' },
    );
    let backfillClosed = false;
    const backfill = rt.subscribe(
      [{ kinds: [1059], '#p': [recipient], limit: 200 }],
      {
        onEvent: () => {},
        onEose: () => {
          backfill.close();
          backfillClosed = true;
        },
      },
      { cache: 'network-only' },
    );
    await until(() => backfillClosed && received.includes(firstWrap.id) && r1.server.requests.length >= 2);
    // Reopened live REQ must NOT clamp kind 1059 with a synthetic `since`.
    expect(r1.server.requests.at(-1)?.[0]).toEqual({ kinds: [1059], '#p': [recipient] });

    // A later-arriving NIP-59 gift wrap with an earlier randomized created_at must still be delivered.
    r1.server.events.push(secondEarlierWrap);
    r1.server.emit(secondEarlierWrap);
    await until(() => received.includes(secondEarlierWrap.id));
    expect(received).toContain(secondEarlierWrap.id);
    live.close();
  });

  it('deduplicates concurrent dead-relay failures, shares backoff across isolated runtimes, preserves unchanged backoff on setRelays, and gates publish retries', async () => {
    const { NostrRuntime } = await import('../src/runtime.js');
    const { createPrivateRelayPublisher } = await import('../src/private-relay-publisher.js');
    const deadUrl = 'wss://dead-shared.example/';
    const otherUrl = 'wss://other-relay.example/';
    const sharedBackoff = new Map<string, { attempts: number; nextRetryAt: number; reason: string }>();
    let deadAttempts = 0;

    class SlowFailSocket {
      static OPEN = 1;
      readyState = 0;
      onopen?: () => void;
      onmessage?: (ev: MessageEvent) => void;
      onclose?: () => void;
      onerror?: () => void;
      constructor(readonly url: string) {
        if (url === deadUrl) deadAttempts += 1;
        setTimeout(() => this.onerror?.(), 20);
      }
      send() {}
      close() { this.readyState = 3; }
    }

    const rtA = new NostrRuntime({
      relays: [deadUrl],
      websocketImplementation: SlowFailSocket as unknown as typeof WebSocket,
      batchWindowMs: 0,
      reconnectDelayMs: 500,
      maxReconnectDelayMs: 60_000,
      historyTimeoutMs: 1_000,
      publishTimeoutMs: 500,
      relayBackoff: sharedBackoff,
    });
    const rtB = new NostrRuntime({
      relays: [deadUrl],
      websocketImplementation: SlowFailSocket as unknown as typeof WebSocket,
      batchWindowMs: 0,
      reconnectDelayMs: 500,
      maxReconnectDelayMs: 60_000,
      historyTimeoutMs: 1_000,
      publishTimeoutMs: 500,
      relayBackoff: sharedBackoff,
    });
    const privateSender = createPrivateRelayPublisher({
      relays: [deadUrl],
      websocketImplementation: SlowFailSocket as unknown as typeof WebSocket,
      reconnectDelayMs: 500,
      maxReconnectDelayMs: 60_000,
      publishTimeoutMs: 500,
      relayBackoff: sharedBackoff,
    });
    cleanup.push(() => rtA.close(), () => rtB.close(), () => privateSender.close());

    // Two concurrent isolated batches in rtA failing on one handshake increment backoff only once.
    await Promise.all([
      rtA.query([{ kinds: [1] }], { cache: 'network-only', isolated: true }),
      rtA.query([{ kinds: [0] }], { cache: 'network-only', isolated: true }),
    ]);
    expect(deadAttempts).toBe(1);
    expect(sharedBackoff.get(deadUrl)?.attempts).toBe(0);

    // Separate isolated runtime rtB and publish attempts honor the shared backoff without redialing.
    await rtB.query([{ kinds: [3] }], { cache: 'network-only' });
    const sk = generateSecretKey();
    const note = finalizeEvent({ kind: 1, created_at: Math.floor(Date.now() / 1_000), tags: [], content: 'hello' }, sk);
    await rtA.publish(note, { queue: false });
    const wrap = finalizeEvent({
      kind: 1059, created_at: Math.floor(Date.now() / 1_000), tags: [['p', 'a'.repeat(64)]], content: 'cipher',
    }, sk);
    await privateSender.publish(wrap, { queue: false });
    expect(deadAttempts).toBe(1);

    // Adding an unrelated relay via setRelays must preserve backoff for unchanged deadUrl.
    rtA.setRelays([deadUrl, otherUrl]);
    expect(sharedBackoff.has(deadUrl)).toBe(true);
    await rtA.query([{ kinds: [1] }], { relays: [deadUrl], cache: 'network-only' });
    expect(deadAttempts).toBe(1);

    // Removing deadUrl clears its backoff so re-adding tries fresh.
    rtA.setRelays([otherUrl]);
    expect(sharedBackoff.has(deadUrl)).toBe(false);
  });
});
