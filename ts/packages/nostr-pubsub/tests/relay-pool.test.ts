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
});
