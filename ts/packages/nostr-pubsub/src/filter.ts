import type { NostrEvent, NostrFilter, NostrVerifiedEvent } from './types.js';

const SMALL_ARRAY_LIMIT = 4;
const SMALL_KIND_LIMIT = 8;
const SMALL_EVENT_TAGS_LIMIT = 16;

const eventTagIndexCache = new WeakMap<NostrEvent, Map<string, Set<string>>>();
const stringSetCache = new WeakMap<readonly string[], Set<string>>();
const numberSetCache = new WeakMap<readonly number[], Set<number>>();

export interface EventHeaderFields {
  readonly id: string;
  readonly pubkey: string;
  readonly kind: number;
  readonly created_at: number;
}

export interface CompiledTagFilter {
  readonly name: string;
  readonly single?: string;
  readonly values?: readonly string[];
  readonly set?: ReadonlySet<string>;
}

export interface CompiledNostrFilter {
  readonly empty: boolean;
  readonly since?: number;
  readonly until?: number;
  readonly singleKind?: number;
  readonly kinds?: readonly number[];
  readonly kindSet?: ReadonlySet<number>;
  readonly singleId?: string;
  readonly ids?: readonly string[];
  readonly idSet?: ReadonlySet<string>;
  readonly singleAuthor?: string;
  readonly authors?: readonly string[];
  readonly authorSet?: ReadonlySet<string>;
  readonly tags: readonly CompiledTagFilter[];
}

function cachedStringSet(values: readonly string[]): Set<string> {
  let set = stringSetCache.get(values);
  if (set !== undefined) return set;
  set = new Set(values);
  stringSetCache.set(values, set);
  return set;
}

function cachedNumberSet(values: readonly number[]): Set<number> {
  let set = numberSetCache.get(values);
  if (set !== undefined) return set;
  set = new Set(values);
  numberSetCache.set(values, set);
  return set;
}

function matchStringList(values: readonly string[], target: string): boolean {
  const len = values.length;
  if (len === 0) return false;
  if (len === 1) return values[0] === target;
  if (len <= SMALL_ARRAY_LIMIT) {
    for (let i = 0; i < len; i++) if (values[i] === target) return true;
    return false;
  }
  return cachedStringSet(values).has(target);
}

function matchNumberList(values: readonly number[], target: number): boolean {
  const len = values.length;
  if (len === 0) return false;
  if (len === 1) return values[0] === target;
  if (len <= SMALL_KIND_LIMIT) {
    for (let i = 0; i < len; i++) if (values[i] === target) return true;
    return false;
  }
  return cachedNumberSet(values).has(target);
}

function eventTagIndex(event: NostrEvent): Map<string, Set<string>> {
  let index = eventTagIndexCache.get(event);
  if (index !== undefined) return index;
  index = new Map();
  const tags = event.tags;
  for (let i = 0; i < tags.length; i++) {
    const tag = tags[i];
    if (!Array.isArray(tag) || tag.length < 2) continue;
    const name = tag[0];
    const value = tag[1];
    if (typeof name !== 'string' || typeof value !== 'string') continue;
    let values = index.get(name);
    if (values === undefined) {
      values = new Set();
      index.set(name, values);
    }
    values.add(value);
  }
  eventTagIndexCache.set(event, index);
  return index;
}

function matchCompiledTag(
  check: CompiledTagFilter,
  tags: readonly string[][],
  event: NostrEvent,
  getIndex: () => Map<string, Set<string>>,
): boolean {
  if (tags.length === 0) return false;
  if (tags.length <= SMALL_EVENT_TAGS_LIMIT) {
    const { name, single, values, set } = check;
    for (let i = 0; i < tags.length; i++) {
      const tag = tags[i];
      if (!Array.isArray(tag) || tag.length < 2 || tag[0] !== name) continue;
      const value = tag[1];
      if (typeof value !== 'string') continue;
      if (single !== undefined) {
        if (value === single) return true;
      } else if (set !== undefined) {
        if (set.has(value)) return true;
      } else if (values !== undefined) {
        for (let j = 0; j < values.length; j++) if (values[j] === value) return true;
      }
    }
    return false;
  }
  const present = getIndex().get(check.name);
  if (present === undefined) return false;
  if (check.single !== undefined) return present.has(check.single);
  if (check.set !== undefined) {
    if (present.size <= check.set.size) {
      for (const value of present) if (check.set.has(value)) return true;
      return false;
    }
    for (const value of check.set) if (present.has(value)) return true;
    return false;
  }
  const values = check.values!;
  for (let j = 0; j < values.length; j++) if (present.has(values[j]!)) return true;
  return false;
}

/** Precompile a NIP-01 filter for repeated O(1) matching without per-event key enumeration. */
export function compileNostrFilter(filter: NostrFilter): CompiledNostrFilter {
  let empty = false;
  let singleKind: number | undefined;
  let kinds: readonly number[] | undefined;
  let kindSet: ReadonlySet<number> | undefined;
  if (filter.kinds !== undefined) {
    if (filter.kinds.length === 0) empty = true;
    else if (filter.kinds.length === 1) singleKind = filter.kinds[0];
    else if (filter.kinds.length <= SMALL_KIND_LIMIT) kinds = filter.kinds;
    else kindSet = new Set(filter.kinds);
  }

  let singleId: string | undefined;
  let ids: readonly string[] | undefined;
  let idSet: ReadonlySet<string> | undefined;
  if (filter.ids !== undefined) {
    if (filter.ids.length === 0) empty = true;
    else if (filter.ids.length === 1) singleId = filter.ids[0];
    else if (filter.ids.length <= SMALL_ARRAY_LIMIT) ids = filter.ids;
    else idSet = new Set(filter.ids);
  }

  let singleAuthor: string | undefined;
  let authors: readonly string[] | undefined;
  let authorSet: ReadonlySet<string> | undefined;
  if (filter.authors !== undefined) {
    if (filter.authors.length === 0) empty = true;
    else if (filter.authors.length === 1) singleAuthor = filter.authors[0];
    else if (filter.authors.length <= SMALL_ARRAY_LIMIT) authors = filter.authors;
    else authorSet = new Set(filter.authors);
  }

  if (filter.since !== undefined && filter.until !== undefined && filter.since > filter.until) {
    empty = true;
  }

  const tags: CompiledTagFilter[] = [];
  for (const key in filter) {
    if (!key.startsWith('#') || !Object.prototype.hasOwnProperty.call(filter, key)) continue;
    const wanted = (filter as Record<string, unknown>)[key];
    if (wanted === undefined) continue;
    if (!Array.isArray(wanted)) { empty = true; continue; }
    const strings: string[] = [];
    for (let i = 0; i < wanted.length; i++) if (typeof wanted[i] === 'string') strings.push(wanted[i] as string);
    if (strings.length === 0) { empty = true; continue; }
    const name = key.slice(1);
    if (strings.length === 1) tags.push({ name, single: strings[0] });
    else if (strings.length <= SMALL_ARRAY_LIMIT) tags.push({ name, values: strings });
    else tags.push({ name, set: new Set(strings) });
  }

  return {
    empty,
    since: filter.since,
    until: filter.until,
    singleKind, kinds, kindSet,
    singleId, ids, idSet,
    singleAuthor, authors, authorSet,
    tags,
  };
}

/** Match only header fields (`created_at`, `kind`, `id`, `pubkey`) — safe before `JSON.parse`. */
export function matchCompiledFilterHeader(
  filter: CompiledNostrFilter,
  header: EventHeaderFields,
): boolean {
  if (filter.empty) return false;
  if (filter.since !== undefined && header.created_at < filter.since) return false;
  if (filter.until !== undefined && header.created_at > filter.until) return false;
  if (filter.singleKind !== undefined) {
    if (header.kind !== filter.singleKind) return false;
  } else if (filter.kindSet !== undefined) {
    if (!filter.kindSet.has(header.kind)) return false;
  } else if (filter.kinds !== undefined) {
    let ok = false;
    for (let i = 0; i < filter.kinds.length; i++) if (filter.kinds[i] === header.kind) { ok = true; break; }
    if (!ok) return false;
  }
  if (filter.singleId !== undefined) {
    if (header.id !== filter.singleId) return false;
  } else if (filter.idSet !== undefined) {
    if (!filter.idSet.has(header.id)) return false;
  } else if (filter.ids !== undefined) {
    let ok = false;
    for (let i = 0; i < filter.ids.length; i++) if (filter.ids[i] === header.id) { ok = true; break; }
    if (!ok) return false;
  }
  if (filter.singleAuthor !== undefined) {
    if (header.pubkey !== filter.singleAuthor) return false;
  } else if (filter.authorSet !== undefined) {
    if (!filter.authorSet.has(header.pubkey)) return false;
  } else if (filter.authors !== undefined) {
    let ok = false;
    for (let i = 0; i < filter.authors.length; i++) if (filter.authors[i] === header.pubkey) { ok = true; break; }
    if (!ok) return false;
  }
  return true;
}

/** Match a complete event against a precompiled NIP-01 filter. */
export function matchCompiledFilter(
  filter: CompiledNostrFilter,
  event: NostrEvent | NostrVerifiedEvent,
): boolean {
  if (!matchCompiledFilterHeader(filter, event)) return false;
  const tagChecks = filter.tags;
  if (tagChecks.length === 0) return true;
  const eventTags = event.tags;
  let index: Map<string, Set<string>> | undefined;
  const getIndex = () => (index ??= eventTagIndex(event));
  for (let i = 0; i < tagChecks.length; i++) {
    if (!matchCompiledTag(tagChecks[i]!, eventTags, event, getIndex)) return false;
  }
  return true;
}

export function matchCompiledFilters(
  filters: readonly CompiledNostrFilter[],
  event: NostrEvent | NostrVerifiedEvent,
): boolean {
  for (let i = 0; i < filters.length; i++) {
    if (matchCompiledFilter(filters[i]!, event)) return true;
  }
  return false;
}

/** Strict, indexed NIP-01 matcher handling `until: 0` and avoiding quadratic tag scans.
 * NIP-50 `search` matching is evaluated by search relays/indexes (multi-word, tag, and stemmed queries). */
export function matchNostrFilter(
  filter: NostrFilter,
  event: NostrEvent | NostrVerifiedEvent,
): boolean {
  if (filter.since !== undefined && event.created_at < filter.since) return false;
  if (filter.until !== undefined && event.created_at > filter.until) return false;
  if (filter.kinds !== undefined && !matchNumberList(filter.kinds, event.kind)) return false;
  if (filter.ids !== undefined && !matchStringList(filter.ids, event.id)) return false;
  if (filter.authors !== undefined && !matchStringList(filter.authors, event.pubkey)) return false;
  let index: Map<string, Set<string>> | undefined;
  const eventTags = event.tags;
  for (const key in filter) {
    if (!key.startsWith('#') || !Object.prototype.hasOwnProperty.call(filter, key)) continue;
    const wanted = (filter as Record<string, unknown>)[key];
    if (wanted === undefined) continue;
    if (!Array.isArray(wanted) || wanted.length === 0) return false;
    const tagName = key.slice(1);
    if (eventTags.length <= SMALL_EVENT_TAGS_LIMIT) {
      let matched = false;
      const wantedSet = wanted.length > SMALL_ARRAY_LIMIT ? cachedStringSet(wanted as string[]) : undefined;
      for (let i = 0; i < eventTags.length; i++) {
        const tag = eventTags[i];
        if (!Array.isArray(tag) || tag.length < 2 || tag[0] !== tagName) continue;
        const value = tag[1];
        if (typeof value !== 'string') continue;
        if (wantedSet !== undefined ? wantedSet.has(value) : wanted.includes(value)) {
          matched = true; break;
        }
      }
      if (!matched) return false;
    } else {
      index ??= eventTagIndex(event);
      const present = index.get(tagName);
      if (present === undefined) return false;
      if (present.size <= wanted.length) {
        const wantedSet = cachedStringSet(wanted as string[]);
        let matched = false;
        for (const value of present) if (wantedSet.has(value)) { matched = true; break; }
        if (!matched) return false;
      } else if (!wanted.some((value) => typeof value === 'string' && present.has(value))) {
        return false;
      }
    }
  }
  return true;
}

export interface EventRetentionPolicy {
  filters: NostrFilter[];
  maxEvents: number;
}

export function createEventRetentionPolicy(
  maxEvents: number,
  filters: NostrFilter[],
): EventRetentionPolicy {
  return { maxEvents, filters: filters.map(cloneFilter) };
}

export function retentionAcceptsEvent(
  policy: EventRetentionPolicy,
  event: NostrEvent | NostrVerifiedEvent,
): boolean {
  return policy.maxEvents > 0 && filtersMatch(policy.filters, event);
}

export function filtersMatch(filters: NostrFilter[], event: NostrEvent | NostrVerifiedEvent): boolean {
  return filters.length === 0 || subscriptionFiltersMatch(filters, event);
}

export function subscriptionFiltersMatch(
  filters: NostrFilter[],
  event: NostrEvent | NostrVerifiedEvent,
): boolean {
  for (let i = 0; i < filters.length; i++) if (matchNostrFilter(filters[i]!, event)) return true;
  return false;
}

export function filterLimit(filters: NostrFilter[]): number | undefined {
  // There is no correct aggregate for an OR of multiple NIP-01 filters: each
  // filter owns its own initial-result limit. Keep the helper safe for legacy
  // single-filter callers instead of silently under-returning multi-filter REQs.
  return filters.length === 1 && typeof filters[0].limit === 'number'
    ? filters[0].limit
    : undefined;
}

export function cloneFilter(filter: NostrFilter): NostrFilter {
  const cloned: NostrFilter = { ...filter };
  for (const [key, value] of Object.entries(filter)) {
    if (Array.isArray(value)) {
      (cloned as Record<string, unknown>)[key] = [...value];
    }
  }
  return cloned;
}
