import { describe, expect, it } from 'vitest';
import {
  legacyContactRelayEntries, normalizeRelayUrl, planAuthorRelays, rankRelays, relayListEntries,
  type NostrEvent,
} from '../src/index.js';

let serial = 0;
const key = (name: string) => name.repeat(64);
function list(author: string, relays: Array<string | [string, string]>, created_at = 1_700_000_000): NostrEvent {
  const tags = relays.map(relay => typeof relay === 'string' ? ['r', relay] : ['r', ...relay]);
  return { kind: 10002, pubkey: key(author), created_at, tags, content: '', sig: '',
    id: (++serial).toString(16).padStart(64, '0') };
}

describe('relay list parsing', () => {
  it('canonicalizes public secure relay URLs', () => {
    expect(normalizeRelayUrl('WSS://Relay.Example.com:443/')).toBe('wss://relay.example.com');
    expect(normalizeRelayUrl('wss://relay.example.com/inbox/')).toBe('wss://relay.example.com/inbox');
    expect(normalizeRelayUrl('wss://relay.example.com:8443')).toBe('wss://relay.example.com:8443');
  });

  it.each([
    'ws://relay.example.com', 'https://relay.example.com', 'wss://user:pw@relay.example.com',
    'wss://relay.example.com/#x', 'wss://localhost', 'wss://printer.local', 'wss://router.lan',
    'wss://127.0.0.1', 'wss://10.1.2.3', 'wss://192.168.1.1', 'wss://172.16.0.1', 'wss://169.254.1.1',
    'wss://100.64.0.1', 'wss://2130706433', 'wss://0x7f.1', 'wss://[::1]', 'wss://[fe80::1]',
    'wss://[fd00::1]', 'wss://[::ffff:10.0.0.1]', 'wss://singlelabel', `wss://${'a'.repeat(260)}.com`,
    'not a url', '', undefined, 7,
  ])('rejects %s', value => { expect(normalizeRelayUrl(value)).toBeUndefined(); });

  it('reads markers, merges duplicates and ignores other kinds and tags', () => {
    const event = list('a', ['wss://both.example.com', ['wss://in.example.com', 'read'],
      ['wss://out.example.com', 'write'], ['wss://out.example.com/', 'read'],
      ['wss://odd.example.com', 'archive'], 'wss://192.168.0.2']);
    event.tags.push(['p', 'wss://tagged.example.com']);
    expect(relayListEntries(event)).toEqual([
      { url: 'wss://both.example.com', read: true, write: true },
      { url: 'wss://in.example.com', read: true, write: false },
      { url: 'wss://out.example.com', read: true, write: true },
    ]);
    expect(relayListEntries({ ...event, kind: 3 })).toEqual([]);
  });
});

describe('relay ranking', () => {
  const big = 'wss://big.example.com', mid = 'wss://mid.example.com', small = 'wss://small.example.com';

  it('orders by distinct announcing authors and applies the author threshold', () => {
    const events = [list('a', [big, mid]), list('b', [big, mid]), list('c', [big, small]), list('d', [big])];
    expect(rankRelays(events, { minAuthors: 1 })).toEqual([
      { url: big, authors: 4 }, { url: mid, authors: 2 }, { url: small, authors: 1 }]);
    expect(rankRelays(events, { minAuthors: 2 })).toEqual([{ url: big, authors: 4 }, { url: mid, authors: 2 }]);
    expect(rankRelays(events)).toEqual([{ url: big, authors: 4 }]);
    expect(rankRelays(events, { minAuthors: 1, limit: 1 })).toEqual([{ url: big, authors: 4 }]);
    expect(rankRelays(events, { minAuthors: 1, exclude: ['wss://BIG.example.com/'] }).map(relay => relay.url))
      .toEqual([mid, small]);
  });

  it('counts only the requested authors and each author once', () => {
    const events = [list('a', [big, `${big}/`]), list('b', [big]), list('z', [big, mid])];
    expect(rankRelays(events, { minAuthors: 1, authors: [key('a'), key('b')] })).toEqual([{ url: big, authors: 2 }]);
  });

  it('uses only the newest list per author', () => {
    const events = [list('a', [mid], 200), list('a', [big], 100), list('a', [small], 150)];
    expect(rankRelays(events, { minAuthors: 1 })).toEqual([{ url: mid, authors: 1 }]);
    const tied = [list('b', [big], 300), list('b', [small], 300)];
    expect(rankRelays(tied, { minAuthors: 1 })).toEqual([{ url: big, authors: 1 }]);
    expect(rankRelays(tied.reverse(), { minAuthors: 1 })).toEqual([{ url: big, authors: 1 }]);
  });

  it('separates where authors publish from where they receive', () => {
    const events = [list('a', [[big, 'write'], [mid, 'read']]), list('b', [[big, 'read'], small])];
    expect(rankRelays(events, { minAuthors: 1 }).map(relay => relay.url)).toEqual([big, small]);
    expect(rankRelays(events, { minAuthors: 1, use: 'read' }).map(relay => relay.url)).toEqual([big, mid, small]);
  });

  it('ignores oversized lists', () => {
    const spam = Array.from({ length: 11 }, (_, index) => `wss://r${index}.example.com`);
    const events = [list('a', spam), list('b', [big])];
    expect(rankRelays(events, { minAuthors: 1 })).toEqual([{ url: big, authors: 1 }]);
    expect(rankRelays(events, { minAuthors: 1, maxRelaysPerAuthor: 11 })).toHaveLength(12);
  });

  it('orders by newly reached authors and stops when nothing new is reached', () => {
    // big reaches a-d; mid duplicates a,b; small adds e,f.
    const events = [list('a', [big, mid]), list('b', [big, mid]), list('c', [big, mid]), list('d', [big]),
      list('e', [small]), list('f', [small])];
    expect(rankRelays(events, { minAuthors: 2 }).map(relay => relay.url)).toEqual([big, mid, small]);
    expect(rankRelays(events, { minAuthors: 2, order: 'coverage' })).toEqual([
      { url: big, authors: 4 }, { url: small, authors: 2 }]);
    expect(rankRelays(events, { minAuthors: 2, order: 'coverage', limit: 1 })).toEqual([{ url: big, authors: 4 }]);
  });

  it('rejects invalid bounds', () => {
    for (const options of [{ minAuthors: 0 }, { maxRelaysPerAuthor: 1.5 }, { limit: 0 }])
      expect(() => rankRelays([], options)).toThrow(RangeError);
    for (const options of [{ relaysPerAuthor: 0 }, { maxRelays: 0 }, { maxRelaysPerAuthor: 0 }])
      expect(() => planAuthorRelays([], options)).toThrow(RangeError);
  });
});

describe('legacy kind-3 parsing and outbox author planning', () => {
  function contacts(author: string, content: string, created_at = 1_700_000_000): NostrEvent {
    return {
      kind: 3, pubkey: key(author), created_at, tags: [], content, sig: '',
      id: (++serial).toString(16).padStart(64, '0'),
    };
  }

  it('parses legacy kind-3 content JSON and ignores invalid entries', () => {
    const event = contacts('a', JSON.stringify({
      'WSS://Legacy.Example.com/': { read: false, write: true },
      'wss://read.example.com': { read: true, write: false },
      'wss://127.0.0.1': { read: true, write: true },
      'wss://disabled.example.com': { read: false, write: false },
    }));
    expect(legacyContactRelayEntries(event)).toEqual([
      { url: 'wss://legacy.example.com', read: false, write: true },
      { url: 'wss://read.example.com', read: true, write: false },
    ]);
    expect(legacyContactRelayEntries(contacts('a', 'not-json'))).toEqual([]);
  });

  it('plans bounded per-author write relays with greedy coverage and optional kind-3 fallback', () => {
    const core = 'wss://core.example.com';
    const shared = 'wss://shared.example.com';
    const second = 'wss://second.example.com';
    const niche = 'wss://niche.example.com';
    const stale = 'wss://stale.example.com';
    const legacy = 'wss://legacy.example.com';

    const events = [
      list('a', [core, [shared, 'write'], second, niche], 200),
      list('b', [shared, [second, 'write'], [niche, 'read']], 200),
      // `c` has a NIP-65 with only core relay; older kind 3 must not override NIP-65.
      list('c', [[core, 'write']], 300),
      contacts('c', JSON.stringify({ [stale]: { read: true, write: true } }), 100),
      // `d` has no kind 10002, only legacy kind 3.
      contacts('d', JSON.stringify({ [`${legacy}/`]: { read: false, write: true }, 'wss://ro.example.com': { read: true, write: false } }), 150),
    ];

    const plan = planAuthorRelays(events, {
      relaysPerAuthor: 2,
      maxRelays: 10,
      exclude: ['WSS://CORE.example.com/'],
      fallbackToContactList: true,
    });

    expect(plan.relays).toEqual([second, shared, legacy]);
    expect(plan.byAuthor[key('a')]).toEqual([second, shared]);
    expect(plan.byAuthor[key('b')]).toEqual([second, shared]);
    expect(plan.byAuthor[key('c')]).toBeUndefined();
    expect(plan.byAuthor[key('d')]).toEqual([legacy]);
    expect(plan.byRelay[legacy]).toEqual([key('d')]);
  });
});
