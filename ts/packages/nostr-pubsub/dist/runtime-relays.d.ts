import { type SubCloser } from './relay-pool.js';
import { type NostrEvent, type NostrEventVerifier, type NostrFilter, type NostrVerifiedEvent } from './types.js';
import type { NostrRuntimeOptions, RuntimeBeforeParse, RuntimeBeforeVerify, RuntimeQueryResult, RuntimeRelayStats, RuntimeTransientQueryOptions } from './runtime-types.js';
import { boundedVerifier } from './runtime-verifier.js';
import { filterKey, type BatchPlan } from './runtime-relay-batch.js';
export { boundedVerifier, filterKey };
type Scope = {
    relays?: readonly string[];
    isolated?: boolean;
    transient?: boolean;
    beforeParse?: RuntimeBeforeParse;
    beforeVerify?: RuntimeBeforeVerify;
    hasSeen?: (id: string, relay: string) => boolean;
};
type Entry = {
    isolated: boolean;
    transient: boolean;
    relays?: readonly string[];
    filters: NostrFilter[];
    beforeParse?: RuntimeBeforeParse;
    beforeVerify?: RuntimeBeforeVerify;
    hasSeen?: (id: string, relay: string) => boolean;
    event: (event: NostrVerifiedEvent, relay: string) => void;
    state: (relay: string, complete: boolean, error?: string) => void;
    closed: boolean;
    batch?: Batch;
};
type Hooks = {
    onFiltered?: () => void;
    onVerificationFailure?: () => void;
    onDuplicate?: () => void;
};
type Link = {
    generation: number;
    close?: () => void;
    timer?: ReturnType<typeof setTimeout>;
    attempts: number;
    eosed: boolean;
    authenticating?: boolean;
    needsNarrowing?: boolean;
    latest: Map<string, number>;
};
type Batch = {
    entries: Entry[];
    links: Map<string, Link>;
    plan?: BatchPlan<Entry>;
    closed: boolean;
    reopenTimer?: ReturnType<typeof setTimeout>;
};
/** Batches OR filters without merging their fields, preserving recipient/author intersections. */
export declare class RuntimeRelays {
    private readonly options;
    private readonly hooks;
    private readonly pool;
    private readonly verifier;
    private readonly reconciliation?;
    private relays;
    private readonly batches;
    private readonly transientQueries;
    private readonly relayBackoff;
    private readonly ownsRelayBackoff;
    private readonly maxReconnectDelayMs;
    private pending;
    private timer?;
    private stopped;
    private serial;
    private readonly maxFilters;
    private readonly maxBytes;
    private readonly transientIdleMs;
    constructor(options: NostrRuntimeOptions, verifier?: NostrEventVerifier, hooks?: Hooks);
    urls(): readonly string[];
    stats(): RuntimeRelayStats[];
    count(): number;
    transientCount(): number;
    queryTransient(relay: string, filters: NostrFilter[], options: RuntimeTransientQueryOptions): Promise<RuntimeQueryResult>;
    subscribe(filters: NostrFilter[], event: Entry['event'], state: Entry['state'], { relays, isolated, transient, beforeParse, beforeVerify, hasSeen }?: Scope): SubCloser;
    setRelays(urls: readonly string[]): void;
    publishAttempts(event: NostrEvent, urls?: readonly string[]): Array<{
        id: string;
        result: Promise<void>;
    }>;
    private connected;
    private publishOne;
    close(): void;
    private usesRelay;
    private scheduleIdleClose;
    private scheduleReopen;
    private flush;
    private startBatch;
    private reopen;
    private connect;
    private retry;
    private closeLink;
    private closeBatch;
}
