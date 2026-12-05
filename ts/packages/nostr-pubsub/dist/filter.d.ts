import type { NostrEvent, NostrFilter, NostrVerifiedEvent } from './types.js';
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
/** Precompile a NIP-01 filter for repeated O(1) matching without per-event key enumeration. */
export declare function compileNostrFilter(filter: NostrFilter): CompiledNostrFilter;
/** Match only header fields (`created_at`, `kind`, `id`, `pubkey`) — safe before `JSON.parse`. */
export declare function matchCompiledFilterHeader(filter: CompiledNostrFilter, header: EventHeaderFields): boolean;
/** Match a complete event against a precompiled NIP-01 filter. */
export declare function matchCompiledFilter(filter: CompiledNostrFilter, event: NostrEvent | NostrVerifiedEvent): boolean;
export declare function matchCompiledFilters(filters: readonly CompiledNostrFilter[], event: NostrEvent | NostrVerifiedEvent): boolean;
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
