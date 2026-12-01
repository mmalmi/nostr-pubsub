import type { NostrEvent, NostrFilter, NostrVerifiedEvent } from './types.js';
/** Strict, indexed NIP-01 matcher handling `until: 0` and avoiding quadratic tag scans.
 * NIP-50 `search` matching is evaluated by search relays/indexes (multi-word, tag, and stemmed queries). */
export declare function matchNostrFilter(filter: NostrFilter, event: NostrEvent | NostrVerifiedEvent): boolean;
export interface EventRetentionPolicy {
    filters: NostrFilter[];
    maxEvents: number;
}
export declare function createEventRetentionPolicy(maxEvents: number, filters: NostrFilter[]): EventRetentionPolicy;
export declare function retentionAcceptsEvent(policy: EventRetentionPolicy, event: NostrEvent | NostrVerifiedEvent): boolean;
export declare function filtersMatch(filters: NostrFilter[], event: NostrEvent | NostrVerifiedEvent): boolean;
export declare function subscriptionFiltersMatch(filters: NostrFilter[], event: NostrEvent | NostrVerifiedEvent): boolean;
export declare function filterLimit(filters: NostrFilter[]): number | undefined;
export declare function cloneFilter(filter: NostrFilter): NostrFilter;
//# sourceMappingURL=filter.d.ts.map