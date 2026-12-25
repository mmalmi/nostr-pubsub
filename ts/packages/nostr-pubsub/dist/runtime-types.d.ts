import type { NostrEvent, NostrFilter, QueryOptions, NostrEventVerifier } from './types.js';
import type { NostrEventPublisher, NostrEventReader, NostrEventSubscriber } from './event-bus.js';
export type RuntimeCacheMode = 'cache-first' | 'network-only' | 'cache-only';
/** Unverified top-level event header fields extracted before `JSON.parse` on relay frames. */
export interface RuntimeEventHeader {
    readonly id: string;
    readonly pubkey: string;
    readonly kind: number;
    readonly created_at: number;
}
/**
 * Optional pre-parse filter evaluated on unverified top-level event header fields
 * (`id`, `pubkey`, `kind`, `created_at`) and (for WebSocket relay frames) the raw
 * unparsed JSON string before `JSON.parse`. Also runs before verification on
 * non-relay sources and local cache (`rawJson` is `undefined` there).
 * Returning `false` skips `JSON.parse`, cloning, and crypto; returning `true` never
 * bypasses cryptographic verification.
 */
export type RuntimeBeforeParse = (header: RuntimeEventHeader, rawJson?: string) => boolean;
/**
 * Optional pre-verification filter evaluated on raw, unverified incoming events
 * before event cloning, hash checks, or Schnorr signature verification.
 * Returning `false` skips verification without recording an error; returning `true`
 * never bypasses cryptographic verification.
 */
export type RuntimeBeforeVerify = (event: NostrEvent) => boolean;
export interface RuntimePendingScope {
    attempts: number;
    updatedAt: number;
    relays?: readonly string[];
    sources?: readonly string[];
}
export interface RuntimeOutboxEntry extends RuntimePendingScope {
    event: NostrEvent;
    additionalScopes?: RuntimePendingScope[];
}
/** Storage only; the runtime owns signature admission and event replacement/deletion rules. */
export interface RuntimeEventStore {
    query(filters: NostrFilter[], options?: QueryOptions): Promise<NostrEvent[]>;
    put(event: NostrEvent): Promise<void>;
    delete(ids: string[]): Promise<void>;
    listPending(): Promise<RuntimeOutboxEntry[]>;
    putPending(entry: RuntimeOutboxEntry): Promise<void>;
    deletePending(id: string): Promise<void>;
    /** Atomic row update for stores with multiple independent writers (e.g. browser tabs). */
    updatePending?(id: string, update: (row: RuntimeOutboxEntry | undefined) => RuntimeOutboxEntry | undefined): Promise<void>;
    close?(): void | Promise<void>;
}
export interface RuntimeSource extends Partial<NostrEventReader>, Partial<NostrEventPublisher>, Partial<NostrEventSubscriber> {
    id: string;
    /** Return false to skip filters this source cannot answer instead of reporting it unavailable. */
    supports?(filters: NostrFilter[]): boolean;
    /**
     * Set when this source's events already persist elsewhere, such as a local
     * index. They are verified and delivered without runtime-store admission.
     */
    durable?: boolean;
    /** Set queued for mesh transports which accept sending without a remote acknowledgment. */
    publishAcceptance?: 'remote' | 'queued';
}
export interface RuntimeCompletion {
    complete: boolean;
    reason: 'eose' | 'cache' | 'timeout' | 'closed' | 'unavailable';
    sources: Array<{
        id: string;
        complete: boolean;
        error?: string;
    }>;
}
export interface RuntimeEventInfo {
    source: string;
    cached: boolean;
}
export interface RuntimeSubscriptionHandlers {
    onEvent(event: NostrEvent, info: RuntimeEventInfo): void;
    /** Initial history status. Live subscriptions continue after this callback. */
    onEose?(status: RuntimeCompletion): void;
    /** Called as each relay or source finishes its history, before onEose. */
    onSource?(status: {
        id: string;
        complete: boolean;
        error?: string;
    }): void;
    onError?(error: Error): void;
}
export interface RuntimeSubscribeOptions {
    cache?: RuntimeCacheMode;
    /** Keep historical cursors scoped to their own relay requests and sources. */
    isolated?: boolean;
    /** Deliver older replaceable versions returned by the network without caching them.
     * Requires cache: 'network-only'; deletion and expiration checks still apply. */
    includeSuperseded?: boolean;
    /** Exclude optimistic local publication; later matching relay evidence still delivers. */
    localEcho?: boolean;
    /** Explicit relay scope also excludes additional sources unless sources is supplied. */
    relays?: readonly string[];
    sources?: readonly string[];
    signal?: AbortSignal;
    /** History bound only; never closes a live subscription. */
    deadline?: number;
    /**
     * 'background' delivers verified events before store admission and reports history
     * completion without waiting for pending writes. Events are still persisted. Deletion
     * and replaceable-version checks then apply to later reads, not to this delivery.
     */
    persist?: 'await' | 'background';
    /**
     * End history early: after `sources` relays/sources finish, wait `graceMs` (default 300)
     * for the rest. With `ids`, also end as soon as every requested id was delivered.
     */
    settle?: {
        sources?: number;
        graceMs?: number;
        ids?: boolean;
    };
    /**
     * Per-subscription pre-parse filter evaluated on `{ id, pubkey, kind, created_at }`
     * before `JSON.parse` on relay frames. Pass `null` to disable a runtime-level default.
     */
    beforeParse?: RuntimeBeforeParse | null;
    /**
     * Per-subscription pre-verification filter evaluated on raw incoming events before
     * hash/signature verification. Pass `null` to disable a runtime-level `beforeVerify` default.
     */
    beforeVerify?: RuntimeBeforeVerify | null;
}
export interface RuntimeSubscription {
    close(): void;
}
export interface RuntimeQueryOptions extends QueryOptions, RuntimeSubscribeOptions {
    /** Optional progressive callback invoked for each matching event before query completion. */
    onEvent?: RuntimeSubscriptionHandlers['onEvent'];
}
export interface RuntimeTransientQueryOptions extends QueryOptions {
    /** Optional progressive callback invoked for each matching event before EOSE. */
    onEvent?: (event: NostrEvent) => void;
    /** Per-query pre-parse filter; pass `null` to disable a runtime-level `beforeParse` default. */
    beforeParse?: RuntimeBeforeParse | null;
    /** Per-query pre-verification filter; pass `null` to disable a runtime-level `beforeVerify` default. */
    beforeVerify?: RuntimeBeforeVerify | null;
}
export interface RuntimePublishOptions {
    relays?: readonly string[];
    sources?: readonly string[];
    /** Commit locally only after a positive remote acknowledgment. Implies queue:false and localEcho:false until accepted. */
    requireAck?: boolean;
    localEcho?: boolean;
    queue?: boolean;
}
export interface RuntimeQueryResult extends RuntimeCompletion {
    events: NostrEvent[];
}
export interface RuntimePublishResult {
    /** True only when at least one remote source accepted publication. */
    accepted: boolean;
    remoteAccepted: boolean;
    queued: boolean;
    sources: Array<{
        id: string;
        accepted: boolean;
        pending?: boolean;
        queued?: boolean;
        error?: string;
        rateLimited?: true;
        retryAfterMs?: number;
    }>;
}
export interface RuntimeRelayStats {
    url: string;
    connected: boolean;
}
export interface RuntimeMetrics {
    subscriptions: number;
    relaySubscriptions: number;
    receivedEvents: number;
    deliveredEvents: number;
    duplicateEvents: number;
    filteredEvents: number;
    verificationFailures: number;
}
/** Optional, best-effort NIP-77 gap recovery alongside normal cache/live subscriptions.
 * Inventory comparison never changes history-completion status or publishes events. */
export interface RuntimeReconciliationOptions {
    /** Bound each comparison to this many recent seconds within the original filter (default 86400). */
    lookbackSeconds?: number;
    /** Overall comparison and missing-event download deadline (default 3000 ms). */
    timeoutMs?: number;
    capabilityTimeoutMs?: number;
    /** Minimum delay before retrying the same relay/filter (default 300000 ms). */
    cooldownMs?: number;
    maxConcurrent?: number;
    maxRecords?: number;
    maxNeedIds?: number;
    maxFrameBytes?: number;
    maxRounds?: number;
    /** Override NIP-11 retrieval, e.g. in a worker with a controlled network adapter. */
    fetch?: typeof globalThis.fetch;
}
export interface RuntimeRelayBackoffState {
    attempts: number;
    nextRetryAt: number;
    reason: string;
    /** The relay is reachable but asked for fewer requests. Publishing goes on. */
    readLimited?: true;
}
export interface NostrRuntimeOptions {
    relays?: readonly string[];
    store?: RuntimeEventStore;
    sources?: readonly RuntimeSource[];
    websocketImplementation?: typeof WebSocket;
    reconciliation?: RuntimeReconciliationOptions;
    /** Default pre-parse filter for incoming subscription/query events (runs before `JSON.parse` on relays). */
    beforeParse?: RuntimeBeforeParse;
    /** Default pre-verification filter for incoming subscription/query events. */
    beforeVerify?: RuntimeBeforeVerify;
    verifyEvent?: NostrEventVerifier;
    signAuthEvent?: (relay: string, event: import('nostr-tools/pure').EventTemplate) => Promise<NostrEvent>;
    batchWindowMs?: number;
    /** Maximum OR filters per relay REQ (default 20); raise only for relays that accept larger batches. */
    maxFiltersPerBatch?: number;
    maxFilterBytesPerBatch?: number;
    maxSubscriptions?: number;
    maxSeenEventsPerSubscription?: number;
    historyTimeoutMs?: number;
    publishTimeoutMs?: number;
    reconnectDelayMs?: number;
    /** Maximum exponential backoff delay (ms) for unreachable relays (default 60000). */
    maxReconnectDelayMs?: number;
    /** Optional shared connection-failure backoff map across isolated NostrRuntime scopes. */
    relayBackoff?: Map<string, RuntimeRelayBackoffState>;
    /** Idle grace period (ms) before closing sockets opened only for transient/unconfigured relays (default 30000). */
    transientIdleTimeoutMs?: number;
    onError?: (error: Error) => void;
}
