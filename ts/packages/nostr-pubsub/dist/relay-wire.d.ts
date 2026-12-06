import type { RawEventFrameHeader } from './raw-event-filter.js';
import type { NostrEvent, NostrFilter } from './types.js';
/** Maximum relay-supplied rate-limit delay honored (1 hour). */
export declare const MAX_RELAY_RATE_LIMIT_MS = 3600000;
/** The relay may ask for backoff without specifying a duration. */
export declare class RelayRateLimitError extends Error {
    readonly relay: string;
    readonly retryAfterMs?: number | undefined;
    readonly name = "RelayRateLimitError";
    constructor(relay: string, reason: string, retryAfterMs?: number | undefined);
}
export declare function parseRelayRateLimit(relay: string, reason: unknown, hint?: unknown): RelayRateLimitError | undefined;
/** Normalize a relay WebSocket URL to a canonical map key. */
export declare function normalizeRelayUrlKey(url: string): string;
export interface RelayAuthEventTemplate {
    kind: number;
    created_at: number;
    tags: string[][];
    content: string;
}
export interface RelayConnectionOptions {
    verifyEvent?: (event: NostrEvent) => boolean;
    websocketImplementation?: typeof WebSocket;
    publishTimeout?: number;
    shouldProcessMessage?: (data: string) => boolean;
    onnotice?: (message: string) => void;
    onauth?: (challenge: string) => void;
    onclose?: () => void;
}
export interface RelayOpenSubscriptionOptions<TRelay = unknown> {
    id?: string;
    /** Wire filters to send in a `REQ` frame. Omit for non-REQ control subscriptions (e.g. NIP-77). */
    wireFilters?: readonly NostrFilter[];
    /** Filters to match inbound events against. Defaults to `wireFilters` unless `skipFilterMatching` is true. */
    matchFilters?: readonly NostrFilter[];
    /** Skip per-subscription filter matching when the caller performs indexed batch matching. */
    skipFilterMatching?: boolean;
    /** Send `["CLOSE", id]` on client-initiated close. Defaults to `true` when `wireFilters` is provided. */
    sendClose?: boolean;
    /** Pre-parse raw EVENT gate invoked before `JSON.parse`. */
    shouldProcessRaw?: (header: RawEventFrameHeader, rawJson: string) => boolean;
    /** Optional seen-ID short-circuit invoked before `JSON.parse`. */
    alreadyHaveEvent?: (id: string) => boolean;
    /** Optional per-event observer invoked when an event ID arrives on this relay. */
    receivedEvent?: (relay: TRelay, id: string) => void;
    /** Optional per-subscription verifier override. */
    verifyEvent?: (event: NostrEvent) => boolean;
    onevent?: (event: NostrEvent) => void;
    oneose?: () => void;
    onclose?: (reason: string, rateLimit?: RelayRateLimitError) => void;
    oncustom?: (frame: unknown[]) => void;
}
export interface RelaySubscription {
    readonly id: string;
    readonly closed: boolean;
    onclose?: (reason: string, rateLimit?: RelayRateLimitError) => void;
    oncustom?: (frame: unknown[]) => void;
    close(reason?: string): void;
}
/** Detach callbacks and close a WebSocket without letting Node `ws` emit uncaught pre-open errors. */
export declare function closeSocketSilently(ws: WebSocket | undefined): void;
export declare function createAuthTemplate(relayUrl: string, challenge: string): RelayAuthEventTemplate;
export declare function abortErrorFromSignal(signal: AbortSignal): Error;
/** Isolate one caller's timeout and AbortSignal around a shared handshake promise. */
export declare function awaitSharedConnect(url: string, handshake: Promise<void>, options: {
    timeoutMs?: number;
    abort?: AbortSignal;
}, onRelease: (callerError?: Error) => void): Promise<void>;
