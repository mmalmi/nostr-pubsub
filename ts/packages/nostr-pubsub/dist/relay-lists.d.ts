import { type NostrEvent } from './types.js';
/** NIP-65 relay list metadata. */
export declare const RELAY_LIST_KIND = 10002;
/** Legacy NIP-02 contact list kind whose JSON content may carry `{ read, write }` relay entries. */
export declare const CONTACT_LIST_KIND = 3;
export declare const MAX_RELAY_URL_LENGTH = 256;
export type RelayListUse = 'read' | 'write';
export interface RelayListEntry {
    url: string;
    read: boolean;
    write: boolean;
}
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
export declare function normalizeRelayUrl(value: unknown): string | undefined;
/** The valid relays one relay-list event announces, in list order. Pass verified events. */
export declare function relayListEntries(event: NostrEvent): RelayListEntry[];
/** Add the author's signed NIP-65 write relays to explicit publication destinations.
 * Pass the active account's latest cached relay list to opt in. No network lookup. */
export declare function publicationRelays(configured: readonly string[], pubkey: string | undefined, ownRelayList?: NostrEvent): string[];
/** Valid relays parsed from a legacy `kind: 3` contact-list JSON content map. Pass verified events. */
export declare function legacyContactRelayEntries(event: NostrEvent): RelayListEntry[];
/**
 * Rank relays by how many of the given authors currently announce them. Only each
 * author's newest list counts. The result is a suggestion: nothing here connects
 * anywhere, and the caller decides whether to use any of it.
 */
export declare function rankRelays(events: Iterable<NostrEvent>, options?: RelayRankOptions): RankedRelay[];
/**
 * Build a bounded, deterministic per-author and per-relay outbox/inbox plan
 * using greedy coverage. Pure: never opens connections or mutates relay config.
 */
export declare function planAuthorRelays(events: Iterable<NostrEvent>, options?: AuthorRelayPlanOptions): AuthorRelayPlan;
