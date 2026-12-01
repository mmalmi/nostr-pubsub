import { retentionAcceptsEvent } from './filter.js';
import { eventAddress, eventOrder, selectStoredEvents } from './runtime-store.js';
import { validateQueryOptions, verifyNostrEvent } from './types.js';
export const MAX_RETAINED_EVENT_BYTES = 64 * 1024;
export const MAX_RETAINED_SNAPSHOT_BYTES = 16 * 1024 * 1024;
export const MAX_RETAINED_EVENTS = 4096;
const utf8Encoder = new TextEncoder();
/** A local snapshot of explicitly selected public events; never peer authorization. */
export class RetainedEvents {
    policy;
    events = [];
    constructor(policy) {
        this.policy = policy;
        if (!Number.isSafeInteger(policy.maxEvents) || policy.maxEvents < 1 ||
            policy.maxEvents > MAX_RETAINED_EVENTS || policy.filters.length === 0)
            throw new RangeError('Retention requires filters and 1..=4096 events');
        this.policy = structuredClone(policy);
    }
    restore(events) {
        const batchLimit = Math.min(this.policy.maxEvents, 256);
        let candidates = [...this.events];
        let pending = [];
        const compact = () => {
            if (!pending.length)
                return;
            candidates.push(...pending);
            pending = [];
            candidates.sort(eventOrder);
            const seen = new Set();
            const next = [];
            for (const event of candidates) {
                const key = eventAddress(event) ?? event.id;
                if (seen.has(key) || !retainedEventIsCurrent(event))
                    continue;
                seen.add(key);
                next.push(event);
                if (next.length === this.policy.maxEvents)
                    break;
            }
            candidates = next;
        };
        for (const input of events) {
            try {
                const event = verifyNostrEvent(input);
                if (bytes(event) > MAX_RETAINED_EVENT_BYTES)
                    continue;
                if (retentionAcceptsEvent(this.policy, event) && retainedEventIsCurrent(event)) {
                    pending.push(event);
                    if (pending.length === batchLimit)
                        compact();
                }
            }
            catch { /* Persistent bytes must pass signature admission again. */ }
        }
        compact();
        const retained = [];
        let size = 128;
        for (const event of candidates) {
            if (!retainedEventIsCurrent(event))
                continue;
            size += bytes(event) + 1;
            if (retained.length === this.policy.maxEvents || size > MAX_RETAINED_SNAPSHOT_BYTES)
                break;
            retained.push(event);
        }
        this.events = retained;
    }
    insert(input) {
        const event = verifyNostrEvent(input);
        if (!retentionAcceptsEvent(this.policy, event) || !retainedEventIsCurrent(event) ||
            this.events.some(old => old.id === event.id))
            return false;
        if (bytes(event) > MAX_RETAINED_EVENT_BYTES)
            return false;
        const key = eventAddress(event);
        if (key && this.events.some(old => eventAddress(old) === key && eventOrder(old, event) <= 0))
            return false;
        const next = this.events.filter(old => retainedEventIsCurrent(old) && (!key || eventAddress(old) !== key));
        next.push(event);
        next.sort(eventOrder);
        next.length = Math.min(next.length, this.policy.maxEvents);
        let size = next.reduce((sum, item) => sum + bytes(item) + 1, 128);
        while (size > MAX_RETAINED_SNAPSHOT_BYTES)
            size -= bytes(next.pop()) + 1;
        if (!next.some(item => item.id === event.id))
            return false;
        this.events = next;
        return true;
    }
    snapshot() { return this.events.filter(retainedEventIsCurrent).map(event => structuredClone(event)); }
    query(filters, options = {}) {
        validateQueryOptions(options);
        return selectStoredEvents(this.events.filter(retainedEventIsCurrent), filters, options).map(event => verifyNostrEvent(event));
    }
}
export function retainedEventIsCurrent(event) {
    const now = Math.floor(Date.now() / 1000);
    const nowBig = BigInt(now);
    for (const tag of event.tags) {
        if (tag[0] !== 'expiration')
            continue;
        const value = tag[1];
        if (value === undefined || !/^\d{1,20}$/.test(value))
            return false;
        const expiration = BigInt(value);
        if (expiration <= nowBig || expiration > 18446744073709551615n)
            return false;
    }
    return !(event.kind >= 20000 && event.kind < 30000) && event.created_at <= now + 300;
}
function bytes(event) { return utf8Encoder.encode(JSON.stringify(event)).length; }
//# sourceMappingURL=retained-events.js.map