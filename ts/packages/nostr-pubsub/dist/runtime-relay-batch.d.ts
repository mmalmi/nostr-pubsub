import type { RelayConnection } from './relay-connection.js';
import { type CompiledNostrFilter } from './filter.js';
import { RuntimeInterests } from './runtime-interests.js';
import { type NostrFilter } from './types.js';
import type { NostrRuntimeOptions, RuntimeRelayBackoffState } from './runtime-types.js';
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
export declare function uniqueFilters<TEntry extends BatchFilterEntry>(entries: readonly TEntry[]): NostrFilter[];
export declare function buildBatchPlan<TEntry extends BatchFilterEntry>(entries: readonly TEntry[]): BatchPlan<TEntry>;
export declare function sameStringArray(a: readonly string[], b: readonly string[]): boolean;
/**
 * Returns whether a filter may safely advance its `since` cursor on reconnect/reopen.
 * NIP-59 gift wraps (kind 1059) randomize `created_at` up to 48 hours in the past,
 * so injecting a synthetic `since` onto kind-1059 or wildcard-kind filters drops future events.
 */
export declare function canAdvanceSinceCursor(filter: NostrFilter): boolean;
export declare function filterKey(filter: NostrFilter): string;
export declare function jsonBytes(value: unknown): number;
export declare function positive(value: number | undefined, fallback: number): number;
export declare function normalizeRelays(urls: readonly string[]): string[];
export declare function errorText(error: unknown): string;
export declare function asError(error: unknown): Error;
export declare function boundedPromise<T>(promise: Promise<T>, timeout: number): Promise<T>;
export declare function recordRelayConnectionBackoff(backoff: Map<string, RuntimeRelayBackoffState>, url: string, reason: string, baseDelayMs: number, maxDelayMs: number, now?: number): number;
/** One rejected request pauses all reading from that relay, and longer when it happens again. */
export declare function recordRelayReadLimit(backoff: Map<string, RuntimeRelayBackoffState>, url: string, limit: {
    message: string;
    retryAfterMs?: number;
}, baseDelayMs: number, maxDelayMs: number, now?: number): void;
export declare function clearChangedRelayBackoff(backoff: Map<string, RuntimeRelayBackoffState>, previousRelays: readonly string[], nextRelays: readonly string[]): void;
export declare function authenticateRelay(relay: RelayConnection, url: string, signAuthEvent: NonNullable<NostrRuntimeOptions['signAuthEvent']>, timeoutMs: number): Promise<void>;
