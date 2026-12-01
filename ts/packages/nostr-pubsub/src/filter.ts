import type { NostrEvent, NostrFilter, NostrVerifiedEvent } from './types.js';

const eventTagIndexCache = new WeakMap<NostrEvent, Map<string, Set<string>>>();
const stringSetCache = new WeakMap<readonly string[], Set<string>>();

function cachedStringSet(values: readonly string[]): Set<string> {
  let set = stringSetCache.get(values);
  if (set !== undefined) return set;
  set = new Set(values);
  stringSetCache.set(values, set);
  return set;
}

function eventTagIndex(event: NostrEvent): Map<string, Set<string>> {
  let index = eventTagIndexCache.get(event);
  if (index !== undefined) return index;
  index = new Map();
  for (const tag of event.tags) {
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

/** Strict, indexed NIP-01 + NIP-50 matcher handling `until: 0` and avoiding quadratic tag scans. */
export function matchNostrFilter(
  filter: NostrFilter,
  event: NostrEvent | NostrVerifiedEvent,
): boolean {
  if (filter.ids !== undefined && !cachedStringSet(filter.ids).has(event.id)) return false;
  if (filter.kinds !== undefined && !filter.kinds.includes(event.kind)) return false;
  if (filter.authors !== undefined && !cachedStringSet(filter.authors).has(event.pubkey)) return false;
  if (filter.since !== undefined && event.created_at < filter.since) return false;
  if (filter.until !== undefined && event.created_at > filter.until) return false;
  if (
    typeof filter.search === 'string' &&
    filter.search.length > 0 &&
    !event.content.toLowerCase().includes(filter.search.toLowerCase())
  ) {
    return false;
  }
  let index: Map<string, Set<string>> | undefined;
  for (const key in filter) {
    if (!key.startsWith('#') || !Object.prototype.hasOwnProperty.call(filter, key)) continue;
    const wanted = (filter as Record<string, unknown>)[key];
    if (wanted === undefined) continue;
    if (!Array.isArray(wanted)) return false;
    index ??= eventTagIndex(event);
    const present = index.get(key.slice(1));
    if (present === undefined) return false;
    if (present.size <= wanted.length) {
      const wantedSet = cachedStringSet(wanted as string[]);
      let matched = false;
      for (const value of present) {
        if (wantedSet.has(value)) { matched = true; break; }
      }
      if (!matched) return false;
    } else if (!wanted.some((value) => typeof value === 'string' && present.has(value))) {
      return false;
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
  return filters.length > 0 && filters.some((filter) => matchNostrFilter(filter, event));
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
