import { describe, expect, it, vi } from 'vitest';
import { finalizeEvent, generateSecretKey } from 'nostr-tools/pure';
import type { FipsDatagramEndpoint, FipsServiceContext } from '@fips/tcp';
import { FipsPubsubTcpTransport } from '../src/fips-pubsub-tcp-transport.js';
import { createNostrRuntime } from '../src/runtime.js';
import { MemoryEventStore } from '../src/runtime-store.js';

function makeInMemoryDatagramPair() {
  const handlers = new Map<string, (ctx: FipsServiceContext) => Promise<void> | void>();
  const endpoint = (selfId: string): FipsDatagramEndpoint => ({
    registerService(_port, handler) {
      handlers.set(selfId, handler);
      return () => handlers.delete(selfId);
    },
    async sendDatagram({ dst, srcPort, dstPort, payload }) {
      queueMicrotask(() => {
        void handlers.get(dst)?.({ src: selfId, srcPort: srcPort ?? dstPort, dstPort, payload });
      });
    },
  });
  return { endpoint };
}

describe('idle wakeup budgets', () => {
  it('fires zero idle timer wakeups on an established FipsPubsubTcpTransport', async () => {
    const alice = '02' + '11'.repeat(32);
    const bob = '02' + '22'.repeat(32);
    const { endpoint } = makeInMemoryDatagramPair();
    let aliceTicks = 0;
    let bobTicks = 0;
    const received: Uint8Array[] = [];
    const options = {
      servicePort: 39017,
      maxPeers: 8,
      maxFrameBytes: 64 * 1024,
      maxQueuedRecordsPerPeer: 16,
      maxQueuedBytesPerPeer: 256 * 1024,
      maxIoBytesPerDrive: 512 * 1024,
      maxFramesPerDrive: 64,
    };
    const left = new FipsPubsubTcpTransport(endpoint(alice), alice, options, {
      frame: () => {},
      connected: () => {},
      disconnected: () => {},
      tick: () => { aliceTicks += 1; },
      nextTickAt: () => undefined,
      error: (err) => { throw err; },
    });
    const right = new FipsPubsubTcpTransport(endpoint(bob), bob, options, {
      frame: (_peer, frame) => { received.push(frame); },
      connected: () => {},
      disconnected: () => {},
      tick: () => { bobTicks += 1; },
      nextTickAt: () => undefined,
      error: (err) => { throw err; },
    });
    try {
      await left.connectPeer(bob);
      await vi.waitFor(() => {
        expect(left.isConnected(bob)).toBe(true);
        expect(right.isConnected(alice)).toBe(true);
      });
      left.queueFrame(bob, new Uint8Array([1, 2, 3, 4]));
      await vi.waitFor(() => expect(received).toHaveLength(1));
      // Allow ACK microtasks to settle, then observe 150ms of complete idle.
      await new Promise((resolve) => setTimeout(resolve, 20));
      const beforeAlice = aliceTicks;
      const beforeBob = bobTicks;
      await new Promise((resolve) => setTimeout(resolve, 150));
      expect(aliceTicks - beforeAlice).toBe(0);
      expect(bobTicks - beforeBob).toBe(0);
    } finally {
      await left.dispose();
      await right.dispose();
    }
  });

  it('does not poll store.listPending() every 5s when NostrRuntime outbox is empty', async () => {
    vi.useFakeTimers();
    try {
      const base = new MemoryEventStore();
      const listPending = vi.fn(() => base.listPending());
      const store = {
        query: base.query.bind(base),
        put: base.put.bind(base),
        delete: base.delete.bind(base),
        listPending,
        putPending: base.putPending.bind(base),
        deletePending: base.deletePending.bind(base),
      };
      let accept = false;
      const runtime = createNostrRuntime({
        relays: [],
        store,
        sources: [{
          id: 'peer',
          publish: async () => ({ accepted: accept, remoteAccepted: accept, priority: 100 }),
        }],
      });
      try {
        await vi.advanceTimersByTimeAsync(15_000);
        // Only the initial startup check ran; zero periodic polls while outbox is empty.
        expect(listPending).toHaveBeenCalledTimes(1);

        const signed = finalizeEvent({
          kind: 1,
          created_at: 1_700_000_000,
          tags: [],
          content: 'queued',
        }, generateSecretKey());
        await runtime.publish(signed);
        const callsAfterQueue = listPending.mock.calls.length;

        // While queued, 5s retry runs and retries delivery.
        accept = true;
        await vi.advanceTimersByTimeAsync(5_000);
        expect(await base.listPending()).toEqual([]);
        const callsAfterRetire = listPending.mock.calls.length;
        expect(callsAfterRetire).toBeGreaterThan(callsAfterQueue);

        // Once retired, timer disarms: zero additional polls over the next 15s.
        await vi.advanceTimersByTimeAsync(15_000);
        expect(listPending.mock.calls.length).toBe(callsAfterRetire);
      } finally {
        await runtime.close();
      }
    } finally {
      vi.useRealTimers();
    }
  });
});
