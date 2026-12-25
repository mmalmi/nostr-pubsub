import { compileNostrFilter } from './filter.js';
import { RuntimeInterests } from './runtime-interests.js';
import { verifyNostrEvent } from './types.js';
const utf8Encoder = new TextEncoder();
export function uniqueFilters(entries) {
    const filters = new Map();
    for (const entry of entries) {
        if (entry.closed)
            continue;
        for (const filter of entry.filters)
            filters.set(filterKey(filter), filter);
    }
    return [...filters.values()];
}
export function buildBatchPlan(entries) {
    const byKey = new Map();
    const original = [];
    const keys = [];
    const compiled = [];
    const owners = [];
    for (const entry of entries) {
        if (entry.closed)
            continue;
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
            }
            else if (!owners[index].includes(entry)) {
                owners[index].push(entry);
            }
        }
    }
    const batchIndex = original.length > 4 ? buildBatchIndex(original) : undefined;
    const allIndices = original.map((_, index) => index);
    return { original, keys, compiled, owners, batchIndex, allIndices };
}
export function sameStringArray(a, b) {
    if (a.length !== b.length)
        return false;
    for (let i = 0; i < a.length; i++)
        if (a[i] !== b[i])
            return false;
    return true;
}
/**
 * Returns whether a filter may safely advance its `since` cursor on reconnect/reopen.
 * NIP-59 gift wraps (kind 1059) randomize `created_at` up to 48 hours in the past,
 * so injecting a synthetic `since` onto kind-1059 or wildcard-kind filters drops future events.
 */
export function canAdvanceSinceCursor(filter) {
    if (filter.ids?.length)
        return false;
    return Array.isArray(filter.kinds) && filter.kinds.length > 0 && !filter.kinds.includes(1059);
}
function buildBatchIndex(filters) {
    const index = new RuntimeInterests();
    for (let i = 0; i < filters.length; i++)
        index.add(i, [filters[i]]);
    return index;
}
export function filterKey(filter) {
    const ordered = Object.entries(filter)
        .filter(([, value]) => value !== undefined)
        .sort(([a], [b]) => a.localeCompare(b));
    return JSON.stringify(Object.fromEntries(ordered));
}
export function jsonBytes(value) {
    return utf8Encoder.encode(JSON.stringify(value)).byteLength;
}
export function positive(value, fallback) {
    const result = value ?? fallback;
    if (!Number.isSafeInteger(result) || result < 1)
        throw new RangeError('Invalid runtime bounds');
    return result;
}
export function normalizeRelays(urls) {
    return [...new Set(urls.map((url) => {
            const parsed = new URL(url);
            if (parsed.protocol !== 'ws:' && parsed.protocol !== 'wss:') {
                throw new Error('Nostr relay must use ws or wss');
            }
            return parsed.toString();
        }))];
}
export function errorText(error) {
    return error instanceof Error ? error.message : String(error);
}
export function asError(error) {
    return error instanceof Error ? error : new Error(String(error));
}
export function boundedPromise(promise, timeout) {
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('Nostr source publication timed out')), timeout);
        promise.then((value) => { clearTimeout(timer); resolve(value); }, (error) => { clearTimeout(timer); reject(error); });
    });
}
export function recordRelayConnectionBackoff(backoff, url, reason, baseDelayMs, maxDelayMs, now = Date.now()) {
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
export function recordRelayReadLimit(backoff, url, limit, baseDelayMs, maxDelayMs, now = Date.now()) {
    const prev = backoff.get(url);
    if (prev && now < prev.nextRetryAt)
        return;
    const attempts = prev?.readLimited ? prev.attempts + 1 : 0;
    const delay = Math.max(limit.retryAfterMs ?? 0, Math.min(maxDelayMs, baseDelayMs * 2 ** Math.min(attempts, 10)));
    backoff.set(url, { attempts, nextRetryAt: now + delay, reason: limit.message, readLimited: true });
}
export function clearChangedRelayBackoff(backoff, previousRelays, nextRelays) {
    const previous = new Set(previousRelays);
    const next = new Set(nextRelays);
    for (const url of previous)
        if (!next.has(url))
            backoff.delete(url);
    for (const url of next)
        if (!previous.has(url))
            backoff.delete(url);
}
export async function authenticateRelay(relay, url, signAuthEvent, timeoutMs) {
    await relay.auth(async (template) => verifyNostrEvent(await signAuthEvent(url, template)), timeoutMs);
}
