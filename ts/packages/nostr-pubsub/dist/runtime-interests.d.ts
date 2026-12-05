import type { EventHeaderFields } from './filter.js';
import type { NostrEvent, NostrFilter } from './types.js';
/** Candidate dispatch index only; the caller still applies every original filter. */
export declare class RuntimeInterests<T> {
    private readonly wildcard;
    private readonly byId;
    private readonly byAuthor;
    private readonly byKind;
    private readonly byTag;
    private readonly memberships;
    add(value: T, filters: readonly NostrFilter[]): void;
    remove(value: T): void;
    /** Fast candidate set for a full event with zero string concatenation. */
    candidates(event: NostrEvent): ReadonlySet<T>;
    /** Candidate set for a pre-parse header (includes any tag-indexed entries since tags are not parsed yet). */
    candidatesForHeader(header: EventHeaderFields): ReadonlySet<T>;
}
