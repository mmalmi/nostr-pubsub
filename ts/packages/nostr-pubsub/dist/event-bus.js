import { matchNostrFilter } from './filter.js';
import { allowWithPriority, reportParts } from './policy.js';
import { verifyNostrEvent, validateQueryOptions, } from './types.js';
export class InMemoryEventBus {
    policy;
    events = new Map();
    subscriptions = new Set();
    constructor(policy) {
        this.policy = policy;
    }
    async publish(event, source) {
        const verifiedEvent = verifyNostrEvent(event);
        const decision = this.policy === undefined
            ? allowWithPriority(0)
            : await this.policy.checkEvent({ event: verifiedEvent, source });
        const report = reportParts(decision);
        if (report.accepted) {
            const stored = { event: verifiedEvent, source, priority: report.priority };
            if (!this.events.has(verifiedEvent.id))
                this.events.set(verifiedEvent.id, stored);
            for (const subscription of this.subscriptions) {
                if (subscription.filters.some((filter) => matchNostrFilter(filter, verifiedEvent))) {
                    subscription.handler({ ...stored });
                }
            }
        }
        return report;
    }
    async query(filters, options = {}) {
        validateQueryOptions(options);
        throwIfQueryStopped(options);
        const ordered = [...this.events.values()].sort((left, right) => right.event.created_at - left.event.created_at || compareText(left.event.id, right.event.id));
        const byId = new Map();
        const effectiveFilters = filters.length === 0 ? [{}] : filters;
        for (const filter of effectiveFilters) {
            let matched = 0;
            const filterResultLimit = filter.limit === undefined
                ? undefined
                : Number.isSafeInteger(filter.limit) && filter.limit >= 0
                    ? filter.limit
                    : (() => {
                        throw new RangeError('Query filter limit must be a non-negative safe integer');
                    })();
            for (const stored of ordered) {
                if (filterResultLimit !== undefined && matched >= filterResultLimit)
                    break;
                if (!matchNostrFilter(filter, stored.event))
                    continue;
                matched += 1;
                if (!byId.has(stored.event.id))
                    byId.set(stored.event.id, { ...stored });
            }
            throwIfQueryStopped(options);
        }
        const events = [...byId.values()].sort((left, right) => right.event.created_at - left.event.created_at || compareText(left.event.id, right.event.id));
        return { events: options.limit === undefined ? events : events.slice(0, options.limit) };
    }
    subscribe(filters, handler) {
        const subscription = { filters: filters.length === 0 ? [{}] : filters, handler };
        this.subscriptions.add(subscription);
        return { close: () => this.subscriptions.delete(subscription) };
    }
}
function throwIfQueryStopped(options) {
    if (options.signal?.aborted)
        throw abortError(options.signal.reason);
    if (options.deadline !== undefined && Date.now() >= options.deadline) {
        throw new DOMException('Nostr event query deadline exceeded', 'TimeoutError');
    }
}
function abortError(reason) {
    const message = typeof reason === 'string' ? reason : 'Nostr event query cancelled';
    return new DOMException(message, 'AbortError');
}
function compareText(left, right) {
    return left < right ? -1 : left > right ? 1 : 0;
}
//# sourceMappingURL=event-bus.js.map