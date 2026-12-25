import type { RelayConnection } from './relay-connection.js';
import { compileNostrFilter, type CompiledNostrFilter } from './filter.js';
import { RuntimeInterests } from './runtime-interests.js';
import { verifyNostrEvent, type NostrFilter } from './types.js';
import type { NostrRuntimeOptions, RuntimeRelayBackoffState } from './runtime-types.js';

const utf8Encoder = new TextEncoder();

export interface BatchFilterEntry {
  readonly filters: NostrFilter[];
  readonly closed: boolean;
}

export interface BatchPlan<TEntry extends BatchFilterEntry> {
  readonly original: NostrFilter[];
  readonly keys: string[];
  readonly compiled: CompiledNostrFilter[];
  readonly owners: TEntry[][];
  readonly batchIndex?: RuntimeInterests<number>;
  readonly allIndices: number[];
}

export function uniqueFilters<TEntry extends BatchFilterEntry>(entries: readonly TEntry[]): NostrFilter[] {
  const filters = new Map<string, NostrFilter>();
  for (const entry of entries) {
    if (entry.closed) continue;
    for (const filter of entry.filters) filters.set(filterKey(filter), filter);
  }
  return [...filters.values()];
}

export function buildBatchPlan<TEntry extends BatchFilterEntry>(entries: readonly TEntry[]): BatchPlan<TEntry> {
  const byKey = new Map<string, number>();
  const original: NostrFilter[] = [];
  const keys: string[] = [];
  const compiled: CompiledNostrFilter[] = [];
  const owners: TEntry[][] = [];
  for (const entry of entries) {
    if (entry.closed) continue;
    for (const filter of entry.filters) {
      const key = filterKey(filter);
      let index = byKey.get(key);
      if (index === undefined) {
        index = original.length;
        byKey.set(key, index);
        original.push(filter);
        keys.push(key);
        compiled.push(compileNostrFilter(filter));
        owners.push([entry]);
      } else if (!owners[index]!.includes(entry)) {
        owners[index]!.push(entry);
      }
    }
  }
  const batchIndex = original.length > 4 ? buildBatchIndex(original) : undefined;
  const allIndices = original.map((_, index) => index);
  return { original, keys, compiled, owners, batchIndex, allIndices };
}

export function sameStringArray(a: readonly string[], b: readonly string[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}

/**
 * Returns whether a filter may safely advance its `since` cursor on reconnect/reopen.
 * NIP-59 gift wraps (kind 1059) randomize `created_at` up to 48 hours in the past,
 * so injecting a synthetic `since` onto kind-1059 or wildcard-kind filters drops future events.
 */
export function canAdvanceSinceCursor(filter: NostrFilter): boolean {
  if (filter.ids?.length) return false;
  return Array.isArray(filter.kinds) && filter.kinds.length > 0 && !filter.kinds.includes(1059);
}

function buildBatchIndex(filters: readonly NostrFilter[]): RuntimeInterests<number> {
  const index = new RuntimeInterests<number>();
  for (let i = 0; i < filters.length; i++) index.add(i, [filters[i]!]);
  return index;
}

export function filterKey(filter: NostrFilter): string {
  const ordered = Object.entries(filter)
    .filter(([, value]) => value !== undefined)
    .sort(([a], [b]) => a.localeCompare(b));
  return JSON.stringify(Object.fromEntries(ordered));
}

export function jsonBytes(value: unknown): number {
  return utf8Encoder.encode(JSON.stringify(value)).byteLength;
}

export function positive(value: number | undefined, fallback: number): number {
  const result = value ?? fallback;
  if (!Number.isSafeInteger(result) || result < 1) throw new RangeError('Invalid runtime bounds');
  return result;
}

export function normalizeRelays(urls: readonly string[]): string[] {
  return [...new Set(urls.map((url) => {
    const parsed = new URL(url);
    if (parsed.protocol !== 'ws:' && parsed.protocol !== 'wss:') {
      throw new Error('Nostr relay must use ws or wss');
    }
    return parsed.toString();
  }))];
}

export function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

export function boundedPromise<T>(promise: Promise<T>, timeout: number): Promise<T> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('Nostr source publication timed out')), timeout);
    promise.then(
      (value) => { clearTimeout(timer); resolve(value); },
      (error) => { clearTimeout(timer); reject(error); },
    );
  });
}

export function recordRelayConnectionBackoff(
  backoff: Map<string, RuntimeRelayBackoffState>,
  url: string,
  reason: string,
  baseDelayMs: number,
  maxDelayMs: number,
  now = Date.now(),
): number {
  const prev = backoff.get(url);
  if (prev && now < prev.nextRetryAt) {
    return Math.max(1, prev.nextRetryAt - now);
  }
  const attempts = prev ? prev.attempts + 1 : 0;
  const delay = Math.min(maxDelayMs, baseDelayMs * 2 ** Math.min(attempts, 10));
  backoff.set(url, { attempts, nextRetryAt: now + delay, reason });
  return delay;
}

/** One rejected request pauses all reading from that relay, and longer when it happens again. */
export function recordRelayReadLimit(
  backoff: Map<string, RuntimeRelayBackoffState>,
  url: string,
  limit: { message: string; retryAfterMs?: number },
  baseDelayMs: number,
  maxDelayMs: number,
  now = Date.now(),
): void {
  const prev = backoff.get(url);
  if (prev && now < prev.nextRetryAt) return;
  const attempts = prev?.readLimited ? prev.attempts + 1 : 0;
  const delay = Math.max(limit.retryAfterMs ?? 0, Math.min(maxDelayMs, baseDelayMs * 2 ** Math.min(attempts, 10)));
  backoff.set(url, { attempts, nextRetryAt: now + delay, reason: limit.message, readLimited: true });
}

export function clearChangedRelayBackoff(
  backoff: Map<string, RuntimeRelayBackoffState>,
  previousRelays: readonly string[],
  nextRelays: readonly string[],
): void {
  const previous = new Set(previousRelays);
  const next = new Set(nextRelays);
  for (const url of previous) if (!next.has(url)) backoff.delete(url);
  for (const url of next) if (!previous.has(url)) backoff.delete(url);
}

export async function authenticateRelay(
  relay: RelayConnection,
  url: string,
  signAuthEvent: NonNullable<NostrRuntimeOptions['signAuthEvent']>,
  timeoutMs: number,
): Promise<void> {
  await relay.auth(
    async (template) => verifyNostrEvent(await signAuthEvent(url, template)),
    timeoutMs,
  );
}
