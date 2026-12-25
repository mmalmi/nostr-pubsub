import { describe, expect, it, vi } from 'vitest';
import { generateSecretKey, finalizeEvent } from 'nostr-tools/pure';
import {
  NostrRuntime, parseRelayRateLimit, RateLimitAwarePool, RelayRateLimitError, SimplePoolNostrRelayTransport,
} from '../src/index.js';

const slow = 'wss://slow.example/', fast = 'wss://fast.example/';
const event = finalizeEvent({ kind: 1, content: 'test', created_at: 1, tags: [] }, generateSecretKey());

class Wire extends EventTarget {
  static OPEN = 1;
  readyState = 1;
  onopen?: () => void;
  onclose?: (ev: Event) => void;
  onmessage?: (msg: MessageEvent) => void;
  constructor(readonly url: string) { super(); queueMicrotask(() => this.onopen?.()); }
  send(raw: string) {
    const [type, payload] = JSON.parse(raw);
    if (type !== 'EVENT') return;
    queueMicrotask(() => {
      const frame = this.url === slow ? ['OK', payload.id, false, 'rate-limited: retry in 7s', '2500']
        : ['OK', payload.id, true, ''];
      const msg = new MessageEvent('message', { data: JSON.stringify(frame) });
      this.dispatchEvent(msg);
      this.onmessage?.(msg);
    });
  }
  close() { this.readyState = 3; this.onclose?.(new Event('close')); }
}
const websocketImplementation = Wire as unknown as typeof WebSocket;

describe('structured relay rate limits', () => {
  it('preserves the relay and wire delay and still succeeds when another relay accepts', async () => {
    const pool = new RateLimitAwarePool({ websocketImplementation });
    try {
      const transport = new SimplePoolNostrRelayTransport({ pool, getRelays: () => [slow] });
      const error = await transport.publish(event).catch(error => error);
      expect(error).toBeInstanceOf(RelayRateLimitError);
      expect(error).toMatchObject({ relay: slow, message: 'rate-limited: retry in 7s', retryAfterMs: 2500 });
      await expect(new SimplePoolNostrRelayTransport({ pool, getRelays: () => [slow, fast] }).publish(event)).resolves.toBeUndefined();
    } finally { pool.destroy(); }
  });

  it('includes the hint in the runtime per-source publication outcome', async () => {
    const client = new NostrRuntime({ relays: [slow], websocketImplementation });
    try {
      const report = await client.publish(event, { requireAck: true });
      expect(report.sources).toEqual([{ id: slow, accepted: false, rateLimited: true, retryAfterMs: 2500, error: 'rate-limited: retry in 7s' }]);
    } finally { await client.close(); }
  });

  it('classifies text-only rejections and leaves the default wait to the caller', () => {
    expect(parseRelayRateLimit(slow, 'rate-limited: retry in 4s')?.retryAfterMs).toBe(4000);
    expect(parseRelayRateLimit(slow, Error('rate-limited: slow down'), '0')).toMatchObject({ relay: slow, retryAfterMs: undefined });
    expect(parseRelayRateLimit(slow, 'ERROR: rate-limited: read bandwidth budget exhausted (1048570 bytes/min per IP) (retry in 3730ms)')?.retryAfterMs).toBe(3730);
    expect(parseRelayRateLimit(slow, 'banned: too many rate-limit violations, try again later')).toMatchObject({ relay: slow, retryAfterMs: undefined });
    expect(parseRelayRateLimit(slow, 'blocked: try again', '300')).toBeUndefined();
    expect(parseRelayRateLimit(slow, 'banned: you are not welcome')).toBeUndefined();
  });

  it('asks a relay for nothing while it limits reading, then again, and keeps publishing', async () => {
    const url = 'wss://limited.example/', asked: number[] = [];
    let limited = true, published = 0;
    class LimitedSocket {
      static OPEN = 1;
      readyState = 0;
      onopen?: () => void;
      onmessage?: (event: MessageEvent) => void;
      onclose?: () => void;
      onerror?: () => void;
      constructor(readonly url: string) { queueMicrotask(() => { this.readyState = 1; this.onopen?.(); }); }
      send(raw: string) {
        const [type, payload] = JSON.parse(raw);
        const reply = (...frame: unknown[]) => queueMicrotask(() => this.onmessage?.({ data: JSON.stringify(frame) } as MessageEvent));
        if (type === 'EVENT') { published++; reply('OK', payload.id, true, ''); }
        if (type !== 'REQ') return;
        asked.push(Date.now());
        if (limited) reply('CLOSED', payload, 'ERROR: rate-limited: read bandwidth budget exhausted (retry in 400ms)');
        else reply('EOSE', payload);
      }
      close() { this.readyState = 3; }
    }
    const runtime = new NostrRuntime({
      relays: [url], websocketImplementation: LimitedSocket as unknown as typeof WebSocket, batchWindowMs: 0, reconnectDelayMs: 10,
    });
    try {
      const live = runtime.subscribe([{ kinds: [1] }], { onEvent() {} });
      await vi.waitFor(() => expect(asked.length).toBe(1));
      for (const kind of [2, 3, 4]) {
        expect((await runtime.query([{ kinds: [kind] }], { cache: 'network-only', isolated: true })).complete).toBe(false);
      }
      expect(asked.length).toBe(1);
      const note = finalizeEvent({ kind: 1, created_at: 1, tags: [], content: 'still sent' }, generateSecretKey());
      expect((await runtime.publish(note, { queue: false })).sources).toEqual([expect.objectContaining({ accepted: true })]);
      expect(published).toBe(1);
      expect(asked.length).toBe(1);
      limited = false;
      await vi.waitFor(() => expect(asked.length).toBe(2), { timeout: 2000 });
      expect(asked[1]! - asked[0]!).toBeGreaterThanOrEqual(395);
      expect((await runtime.query([{ kinds: [5] }], { cache: 'network-only', isolated: true })).complete).toBe(true);
      live.close();
    } finally { runtime.close(); }
  });
});
