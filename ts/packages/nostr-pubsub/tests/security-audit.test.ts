import { afterEach, describe, expect, it } from 'vitest';
import { WebSocket, WebSocketServer } from 'ws';
import { finalizeEvent, generateSecretKey, getPublicKey } from 'nostr-tools/pure';
import {
  InvWantCodec,
  InvWantMesh,
  MemoryEventStore,
  NostrRuntime,
  PubsubError,
  normalizeRelayUrl,
  parseRelayRateLimit,
  publicationLaneStore,
  verifyNostrEvent,
  type NostrEvent,
} from '../src/index.js';
import { matchNostrFilter } from '../src/filter.js';
import { FipsPrivacyRolePolicy } from '../src/fips-privacy-role.js';
import { FipsPubsubInvWantState } from '../src/fips-pubsub-invwant.js';
import { InvWantRecordDecoder } from '../src/fips-invwant-record.js';
import { privateEnvelopeAllowed } from '../src/private-relay-publisher.js';
import { privatePeerEvent } from '../src/public-peer-source.js';
import { MAX_RELAY_RATE_LIMIT_MS } from '../src/relay-rate-limit.js';
import { RelayReconciliationCapabilities } from '../src/runtime-relay-capabilities.js';

const cleanups: Array<() => Promise<void> | void> = [];
afterEach(async () => {
  for (const fn of cleanups.splice(0).reverse()) await fn();
});

const wsImpl = WebSocket as unknown as typeof globalThis.WebSocket;
const encoder = new TextEncoder();

function sign(
  kind: number,
  content: string,
  tags: string[][] = [],
  created_at = 1_700_000_000,
  sk = generateSecretKey(),
): NostrEvent {
  return finalizeEvent({ kind, content, tags, created_at }, sk);
}

describe('security audit regressions', () => {
  it('enforces until: 0 and indexed tag matching in matchNostrFilter', () => {
    const atZero = sign(1, 'epoch', [['t', 'alpha']], 0);
    const atOne = sign(1, 'after', [['t', 'alpha']], 1);
    expect(matchNostrFilter({ until: 0, '#t': ['alpha'] }, atZero)).toBe(true);
    expect(matchNostrFilter({ until: 0, '#t': ['alpha'] }, atOne)).toBe(false);
    expect(matchNostrFilter({ until: 0, '#t': ['beta'] }, atZero)).toBe(false);
    // NIP-50 search queries allow out-of-order / stemmed / tag matches evaluated by the relay or index.
    const nip50 = sign(1, 'marketplace for iris', [], 900);
    expect(matchNostrFilter({ kinds: [1], search: 'iris marketplace', until: 1000 }, nip50)).toBe(true);
  });

  it('isolates custom verifiers from the default verifyNostrEvent cache', () => {
    const forged: NostrEvent = {
      id: '1'.repeat(64),
      pubkey: '2'.repeat(64),
      created_at: 1_700_000_000,
      kind: 1,
      tags: [],
      content: 'forged',
      sig: '3'.repeat(128),
    };
    const customAdmitted = verifyNostrEvent(forged, () => true);
    expect(() => verifyNostrEvent(customAdmitted)).toThrow(PubsubError);

    const real = verifyNostrEvent(sign(1, 'real'));
    let called = false;
    expect(() => verifyNostrEvent(real, () => { called = true; return false; })).toThrow(PubsubError);
    expect(called).toBe(true);
  });

  it('handles hostile codec payloads safely and rejects uppercase hex', () => {
    const codec = new InvWantCodec('nvpn.control.pubsub', 1, 60_000);
    const badProtocol = encoder.encode(JSON.stringify({
      protocol: { toString: null, valueOf: null },
      version: 1,
      message: { type: 'want', event_id: 'a'.repeat(64) },
    }));
    expect(() => codec.decode(badProtocol)).toThrow(PubsubError);

    const upperHex = encoder.encode(JSON.stringify({
      protocol: 'nvpn.control.pubsub',
      version: 1,
      message: { type: 'want', event_id: 'A'.repeat(64) },
    }));
    expect(() => codec.decode(upperHex)).toThrow(PubsubError);
  });

  it('prevents cross-peer metadata squatting and score farming in InvWantMesh', () => {
    const publisher = new InvWantMesh();
    const victim = new InvWantMesh();
    const peers = [{ id: 'attacker' }, { id: 'honest' }];

    for (let idx = 0; idx < 3; idx += 1) {
      const event = verifyNostrEvent(sign(1, `honest note ${idx}`, [], 1_700_000_010 + idx));
      const realInv = publisher.publish(event, [{ id: 'victim' }], 1 + idx * 100)
        .find((action) => action.type === 'send')!.message;
      if (realInv.type !== 'inventory') throw new Error('expected inventory');

      // Attacker squats eventId first with forged kind/size.
      victim.receive('attacker', {
        type: 'inventory',
        eventId: realInv.eventId,
        eventKind: realInv.eventKind + 9,
        payloadBytes: realInv.payloadBytes + 999,
        hopLimit: 4,
      }, peers, 10 + idx * 100);
      victim.receive('honest', realInv, peers, 11 + idx * 100);

      const delivered = victim.receive('honest', {
        type: 'frame',
        eventId: realInv.eventId,
        event,
      }, peers, 12 + idx * 100);
      expect(delivered.some((action) => action.type === 'deliver' && action.event.id === event.id)).toBe(true);
    }

    expect(victim.peerBehaviorScore('honest')).toBeGreaterThan(0);
    expect(victim.peerBehaviorScore('attacker')).toBeLessThan(0);

    // Duplicate INV/Frame for already-delivered event must not farm score.
    const dupEvent = verifyNostrEvent(sign(1, 'dup-check', [], 1_700_000_500));
    const dupInv = publisher.publish(dupEvent, [{ id: 'victim' }], 500)
      .find((action) => action.type === 'send')!.message;
    if (dupInv.type !== 'inventory') throw new Error('expected inventory');
    victim.receive('honest', dupInv, peers, 501);
    victim.receive('honest', { type: 'frame', eventId: dupEvent.id, event: dupEvent }, peers, 502);
    const scoreBeforeDup = victim.peerBehaviorScore('honest');
    expect(victim.receive('honest', dupInv, peers, 503)).toEqual([]);
    expect(victim.receive('honest', { type: 'frame', eventId: dupEvent.id, event: dupEvent }, peers, 504)).toEqual([]);
    expect(victim.peerBehaviorScore('honest')).toBe(scoreBeforeDup);
  });

  it('rejects non-canonical IPv4/reserved-TLD relay SSRF inputs and non-ws capability URLs', () => {
    for (const bad of [
      'wss://0177.0.0.1../',
      'wss://127.1../',
      'wss://0x7f.1../',
      'wss://hidden.onion/',
      'wss://corp.private/',
      'wss://user:pass@relay.example/',
    ]) {
      expect(normalizeRelayUrl(bad), bad).toBeUndefined();
    }
    expect(normalizeRelayUrl('wss://relay.damus.io/')).toBe('wss://relay.damus.io');

    const caps = new RelayReconciliationCapabilities();
    expect(() => caps.shouldAttempt('file:///etc/passwd')).toThrow();
    expect(() => caps.shouldAttempt('data:text/plain,hi')).toThrow();
  });

  it('clamps relay-supplied rate-limit backoff delays', () => {
    const error = parseRelayRateLimit('wss://relay.example', 'rate-limited: slow down', '999999999999');
    expect(error?.retryAfterMs).toBe(MAX_RELAY_RATE_LIMIT_MS);
  });

  it('enforces publicationLaneStore on requireAck/queue:false and tightens privateEnvelopeAllowed', async () => {
    const recipient = getPublicKey(generateSecretKey());
    expect(privateEnvelopeAllowed(sign(1060, 'ct', [['p', recipient], ['v', '2', 'leak']]))).toBe(false);
    expect(privateEnvelopeAllowed(sign(1060, 'ct', [['p', recipient], ['v', '2'], ['header', 'h', 'leak']]))).toBe(false);
    expect(privateEnvelopeAllowed(sign(1060, 'ct', [['p', recipient], ['v', '2'], ['expiration', 'nan']]))).toBe(false);

    const runtime = new NostrRuntime({ store: publicationLaneStore(new MemoryEventStore(), 'public') });
    cleanups.push(() => runtime.close());
    const priv = sign(1060, 'ct', [['v', '2'], ['header', 'enc']]);
    const rosterByD = sign(37368, 'roster', [['d', 'group_roster:1']]);
    await expect(runtime.publish(priv, { requireAck: true })).rejects.toThrow(/different connection lane/);
    await expect(runtime.publish(priv, { queue: false })).rejects.toThrow(/different connection lane/);
    await expect(runtime.publish(rosterByD, { requireAck: true })).rejects.toThrow(/different connection lane/);
  });

  it('does not hang on malformed NIP-42 AUTH challenges or throwing signers', async () => {
    const server = new WebSocketServer({ host: '127.0.0.1', port: 0 });
    await new Promise<void>((resolve) => server.once('listening', resolve));
    cleanups.push(() => new Promise<void>((resolve) => server.close(() => resolve())));
    server.on('connection', (socket) => {
      // Malformed non-string AUTH challenge: nostr-tools would otherwise wedge authPromise forever.
      socket.send(JSON.stringify(['AUTH', 12345]));
      socket.on('message', (raw) => {
        const frame = JSON.parse(raw.toString()) as unknown[];
        if (frame[0] === 'EVENT') {
          socket.send(JSON.stringify(['OK', (frame[1] as NostrEvent).id, false, 'auth-required: login']));
        }
      });
    });
    const address = server.address() as { port: number };
    const runtime = new NostrRuntime({
      relays: [`ws://127.0.0.1:${address.port}`],
      websocketImplementation: wsImpl,
      publishTimeoutMs: 400,
      signAuthEvent: async (_url, template) => finalizeEvent(template, generateSecretKey()),
    });
    cleanups.push(() => runtime.close());

    const result = await runtime.publish(sign(1, 'hello'), { requireAck: true });
    expect(result.accepted).toBe(false);
    expect(result.sources[0]?.error).toMatch(/invalid AUTH challenge/i);
  });

  it('blocks group_roster d-tags and DM kinds on FIPS receiver role, isolates INV metadata, and flags oversized record headers', () => {
    const sk = generateSecretKey();
    const author = getPublicKey(sk);
    const policy = new FipsPrivacyRolePolicy('receiver', () => [author]);
    const roster = sign(37368, 'roster', [['d', 'group_roster:abc']], 1_700_000_000, sk);
    expect(privatePeerEvent(roster)).toBe(true);
    expect(policy.canExport(roster)).toBe(false);
    for (const dmKind of [4, 13, 14]) {
      const dm = sign(dmKind, 'secret', [], 1_700_000_000, sk);
      expect(privatePeerEvent(dm)).toBe(true);
      expect(policy.canExport(dm)).toBe(false);
    }

    const wants = new FipsPubsubInvWantState(16, 4);
    const eventId = 'ab'.repeat(32);
    wants.accept('attacker', { type: 'inv', subscriptionIds: ['s'], eventId, eventKind: 999, payloadBytes: 9999, hopLimit: 4 }, ['s'], 10);
    wants.accept('honest', { type: 'inv', subscriptionIds: ['s'], eventId, eventKind: 1, payloadBytes: 128, hopLimit: 3 }, ['s'], 11);
    expect(wants.retryDue(600, 500)).toEqual([{ peerId: 'honest', eventId }]);
    expect(wants.complete('honest', 's', eventId, 1, 128)).toBe(2);

    const decoder = new InvWantRecordDecoder(128);
    const header = new Uint8Array(4);
    new DataView(header.buffer).setUint32(0, 1024, false);
    expect(decoder.push(header, 0)).toEqual([]);
    expect(decoder.hasCompleteRecord).toBe(true);
    expect(() => decoder.push(new Uint8Array(), 1)).toThrow(PubsubError);
  });
});
