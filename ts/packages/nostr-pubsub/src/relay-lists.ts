import { verifyNostrEvent, type NostrEvent } from './types.js';

/** NIP-65 relay list metadata. */
export const RELAY_LIST_KIND = 10002;
/** Legacy NIP-02 contact list kind whose JSON content may carry `{ read, write }` relay entries. */
export const CONTACT_LIST_KIND = 3;
export const MAX_RELAY_URL_LENGTH = 256;

export type RelayListUse = 'read' | 'write';
export interface RelayListEntry { url: string; read: boolean; write: boolean; }
export interface RankedRelay {
  url: string;
  /** Distinct counted authors announcing this relay for the requested use. */
  authors: number;
}
export interface RelayRankOptions {
  /** Count only these authors, typically the caller's follows. Omit to count every list supplied. */
  authors?: Iterable<string>;
  /** `write` is where authors publish, `read` where they receive. Default `write`. */
  use?: RelayListUse;
  /** Omit relays announced by fewer counted authors. Default 3. */
  minAuthors?: number;
  /** Ignore lists naming more relays than this; they carry no routing signal. Default 10. */
  maxRelaysPerAuthor?: number;
  /** `popularity` orders by announcing authors. `coverage` orders by authors not yet
   * reached through an earlier relay and stops once nothing new is reached. Default `popularity`. */
  order?: 'popularity' | 'coverage';
  /** Relay URLs to leave out, such as those already configured. */
  exclude?: Iterable<string>;
  limit?: number;
  /** Fall back to legacy `kind: 3` content JSON only when an author has no `kind: 10002` event. Default `false`. */
  fallbackToContactList?: boolean;
}
export interface AuthorRelayPlanOptions {
  /** Plan only for these authors. Omit to plan for every author present in `events`. */
  authors?: Iterable<string>;
  /** `write` for outbox reads, `read` for inbox writes. Default `write`. */
  use?: RelayListUse;
  /** Target supplemental relays per author (greedy coverage). Default 2. */
  relaysPerAuthor?: number;
  /** Maximum distinct relays selected across the plan. Default 24. */
  maxRelays?: number;
  /** Ignore lists naming more relays than this; they carry no routing signal. Default 10. */
  maxRelaysPerAuthor?: number;
  /** Relay URLs to leave out, such as those already configured. */
  exclude?: Iterable<string>;
  /** Fall back to legacy `kind: 3` content JSON only when an author has no `kind: 10002` event. Default `false`. */
  fallbackToContactList?: boolean;
}
export interface AuthorRelayPlan {
  /** Selected relays in greedy coverage priority order. */
  relays: string[];
  /** Selected relay URL -> sorted authors routed to that relay. */
  byRelay: Record<string, string[]>;
  /** Author -> assigned relay URLs in greedy priority order. */
  byAuthor: Record<string, string[]>;
}

/** Canonical public `wss:` relay URL, or undefined for anything a stranger should not make us dial. */
export function normalizeRelayUrl(value: unknown): string | undefined {
  if (typeof value !== 'string' || value.length > MAX_RELAY_URL_LENGTH) return undefined;
  let url: URL;
  try { url = new URL(value); } catch { return undefined; }
  if (url.protocol !== 'wss:' || url.username || url.password || url.href.includes('#')
    || !isPublicHost(url.hostname)) return undefined;
  const href = url.href.replace(/\/$/, '');
  return href.length > MAX_RELAY_URL_LENGTH ? undefined : href;
}

/** The valid relays one relay-list event announces, in list order. Pass verified events. */
export function relayListEntries(event: NostrEvent): RelayListEntry[] {
  if (event.kind !== RELAY_LIST_KIND) return [];
  const entries = new Map<string, RelayListEntry>();
  for (const [name, value, marker] of event.tags) {
    if (name !== 'r' || marker !== undefined && marker !== 'read' && marker !== 'write') continue;
    const url = normalizeRelayUrl(value);
    if (!url) continue;
    const entry = entries.get(url) ?? { url, read: false, write: false };
    entry.read ||= marker !== 'write';
    entry.write ||= marker !== 'read';
    entries.set(url, entry);
  }
  return [...entries.values()];
}

/** Add the author's signed NIP-65 write relays to explicit publication destinations.
 * Pass the active account's latest cached relay list to opt in. No network lookup. */
export function publicationRelays(
  configured: readonly string[], pubkey: string | undefined, ownRelayList?: NostrEvent,
): string[] {
  const relays = [...new Set(configured)];
  if (!pubkey || ownRelayList?.pubkey !== pubkey || ownRelayList.kind !== RELAY_LIST_KIND) return relays;
  let verified: NostrEvent;
  try { verified = verifyNostrEvent(ownRelayList); } catch { return relays; }
  const explicit = new Set(relays.map(normalizeRelayUrl));
  for (const { url, write } of relayListEntries(verified)) {
    if (write && !explicit.has(url)) relays.push(url);
  }
  return relays;
}

/** Valid relays parsed from a legacy `kind: 3` contact-list JSON content map. Pass verified events. */
export function legacyContactRelayEntries(event: NostrEvent): RelayListEntry[] {
  if (event.kind !== CONTACT_LIST_KIND) return [];
  const trimmed = event.content.trim();
  if (!trimmed.startsWith('{')) return [];
  let parsed: unknown;
  try { parsed = JSON.parse(trimmed); } catch { return []; }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return [];
  const entries = new Map<string, RelayListEntry>();
  for (const [rawUrl, policy] of Object.entries(parsed as Record<string, unknown>)) {
    if (!policy || typeof policy !== 'object' || Array.isArray(policy)) continue;
    const record = policy as Record<string, unknown>;
    const read = record.read === true;
    const write = record.write === true;
    if (!read && !write) continue;
    const url = normalizeRelayUrl(rawUrl);
    if (!url) continue;
    const entry = entries.get(url) ?? { url, read: false, write: false };
    entry.read ||= read;
    entry.write ||= write;
    entries.set(url, entry);
  }
  return [...entries.values()].sort((a, b) => a.url < b.url ? -1 : a.url > b.url ? 1 : 0);
}

function isNewerReplaceable(candidate: NostrEvent, current: NostrEvent): boolean {
  return candidate.created_at > current.created_at
    || candidate.created_at === current.created_at && candidate.id < current.id;
}

function collectAuthorCandidates(
  events: Iterable<NostrEvent>,
  authors: Iterable<string> | undefined,
  use: RelayListUse,
  maxRelaysPerAuthor: number,
  exclude: Iterable<string> | undefined,
  fallbackToContactList: boolean,
): Map<string, Set<string>> {
  const counted = authors && new Set(authors);
  const excluded = new Set([...exclude ?? []].map(url => normalizeRelayUrl(url) ?? url));
  const newestNip65 = new Map<string, NostrEvent>();
  const newestContact = new Map<string, NostrEvent>();
  for (const event of events) {
    if (counted && !counted.has(event.pubkey)) continue;
    if (event.kind === RELAY_LIST_KIND) {
      const current = newestNip65.get(event.pubkey);
      if (!current || isNewerReplaceable(event, current)) newestNip65.set(event.pubkey, event);
    } else if (fallbackToContactList && event.kind === CONTACT_LIST_KIND) {
      const current = newestContact.get(event.pubkey);
      if (!current || isNewerReplaceable(event, current)) newestContact.set(event.pubkey, event);
    }
  }

  const allAuthors = new Set(newestNip65.keys());
  if (fallbackToContactList) for (const pubkey of newestContact.keys()) allAuthors.add(pubkey);

  const announcers = new Map<string, Set<string>>();
  for (const pubkey of allAuthors) {
    const nip65 = newestNip65.get(pubkey);
    const contact = newestContact.get(pubkey);
    const entries = nip65 ? relayListEntries(nip65) : contact ? legacyContactRelayEntries(contact) : [];
    if (entries.length > maxRelaysPerAuthor) continue;
    for (const entry of entries) {
      if (!entry[use] || excluded.has(entry.url)) continue;
      const set = announcers.get(entry.url);
      if (set) set.add(pubkey); else announcers.set(entry.url, new Set([pubkey]));
    }
  }
  return announcers;
}

/**
 * Rank relays by how many of the given authors currently announce them. Only each
 * author's newest list counts. The result is a suggestion: nothing here connects
 * anywhere, and the caller decides whether to use any of it.
 */
export function rankRelays(events: Iterable<NostrEvent>, options: RelayRankOptions = {}): RankedRelay[] {
  const use = options.use ?? 'write';
  const minAuthors = bound(options.minAuthors ?? 3, 'minAuthors');
  const maxRelaysPerAuthor = bound(options.maxRelaysPerAuthor ?? 10, 'maxRelaysPerAuthor');
  const limit = options.limit === undefined ? Infinity : bound(options.limit, 'limit');
  const announcers = collectAuthorCandidates(
    events, options.authors, use, maxRelaysPerAuthor, options.exclude, options.fallbackToContactList ?? false,
  );

  const ranked = [...announcers].filter(([, authors]) => authors.size >= minAuthors)
    .sort(([a, x], [b, y]) => y.size - x.size || (a < b ? -1 : 1));
  if (options.order !== 'coverage') return ranked.slice(0, limit).map(([url, authors]) => ({ url, authors: authors.size }));

  const reached = new Set<string>();
  const cover: RankedRelay[] = [];
  while (cover.length < limit) {
    // `ranked` is already in popularity order, so the first best gain also wins ties.
    let best: [string, Set<string>] | undefined, gain = 0;
    for (const candidate of ranked) {
      let added = 0;
      for (const author of candidate[1]) if (!reached.has(author)) added++;
      if (added > gain) { best = candidate; gain = added; }
    }
    if (!best) break;
    for (const author of best[1]) reached.add(author);
    cover.push({ url: best[0], authors: best[1].size });
  }
  return cover;
}

/**
 * Build a bounded, deterministic per-author and per-relay outbox/inbox plan
 * using greedy coverage. Pure: never opens connections or mutates relay config.
 */
export function planAuthorRelays(
  events: Iterable<NostrEvent>, options: AuthorRelayPlanOptions = {},
): AuthorRelayPlan {
  const use = options.use ?? 'write';
  const relaysPerAuthor = bound(options.relaysPerAuthor ?? 2, 'relaysPerAuthor');
  const maxRelays = bound(options.maxRelays ?? 24, 'maxRelays');
  const maxRelaysPerAuthor = bound(options.maxRelaysPerAuthor ?? 10, 'maxRelaysPerAuthor');
  const announcers = collectAuthorCandidates(
    events, options.authors, use, maxRelaysPerAuthor, options.exclude, options.fallbackToContactList ?? false,
  );

  const candidates = [...announcers].sort(([a, x], [b, y]) => y.size - x.size || (a < b ? -1 : 1));
  const used = new Set<number>();
  const relays: string[] = [];
  const byRelay: Record<string, string[]> = {};
  const byAuthor: Record<string, string[]> = {};

  while (relays.length < maxRelays) {
    let bestIdx = -1, bestGain = 0;
    for (let i = 0; i < candidates.length; i++) {
      if (used.has(i)) continue;
      let gain = 0;
      for (const author of candidates[i]![1]) {
        if ((byAuthor[author]?.length ?? 0) < relaysPerAuthor) gain++;
      }
      if (gain > bestGain) { bestGain = gain; bestIdx = i; }
    }
    if (bestIdx === -1) break;
    used.add(bestIdx);
    const [url, authors] = candidates[bestIdx]!;
    const assigned: string[] = [];
    for (const author of [...authors].sort()) {
      const list = byAuthor[author] ?? (byAuthor[author] = []);
      if (list.length < relaysPerAuthor) { list.push(url); assigned.push(author); }
    }
    if (assigned.length) { relays.push(url); byRelay[url] = assigned; }
  }
  return { relays, byRelay, byAuthor };
}

function bound(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 1) throw new RangeError(`Invalid ${name}`);
  return value;
}

// URL canonicalizes integer, hexadecimal and abbreviated IPv4 literals before this check.
function isPublicHost(host: string): boolean {
  if (host.startsWith('[')) {
    // Native global unicast only: mapped IPv4, ULA, link-local and multicast fall outside
    // 2000::/3. Protocol assignments (including Teredo), documentation and 6to4 are excluded.
    const [prefix, subnet] = host.slice(1, -1).split(':');
    const first = parseInt(prefix!, 16), second = parseInt(subnet || '0', 16);
    return first >= 0x2000 && first < 0x4000 && first !== 0x2002
      && !(first === 0x2001 && (second < 0x200 || second === 0xdb8))
      && !(first === 0x3fff && second < 0x1000);
  }
  if (host.endsWith('.') || host.includes('..')) return false;
  if (/^\d+\.\d+\.\d+\.\d+$/.test(host)) {
    const [a, b, c] = host.split('.').map(Number) as [number, number, number];
    return !(a === 0 || a === 10 || a === 127 || a >= 224
      || a === 100 && b >= 64 && b <= 127
      || a === 169 && b === 254
      || a === 172 && b >= 16 && b <= 31
      || a === 192 && b === 168
      || a === 192 && b === 0 && (c === 0 || c === 2)
      || a === 192 && b === 88 && c === 99
      || a === 198 && (b === 18 || b === 19 || b === 51 && c === 100)
      || a === 203 && b === 0 && c === 113);
  }
  const labels = host.split('.');
  if (labels.length < 2 || host.length > 253) return false;
  if (!labels.every(label => /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(label))) return false;
  const tld = labels[labels.length - 1]!;
  if (!/^(?:[a-z]{2,63}|xn--[a-z0-9-]{2,59})$/.test(tld)) return false;
  return !/(?:^|\.)(?:localhost|local|localdomain|localnet|lan|internal|home|corp|intranet|arpa|private|alt|onion|test|invalid|example)$/.test(host);
}
