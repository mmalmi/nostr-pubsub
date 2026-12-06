import type { RelayConnection } from './relay-connection.js';
import { type SubCloser } from './relay-pool.js';
import { type NostrEvent, type NostrFilter, type NostrVerifiedEvent } from './types.js';
import { createSimplePoolNostrRelayVerificationBoundary, type SimplePoolNostrRelayVerificationBoundary } from './relay-verification-boundary.js';
import type { NostrRelaySubscription, NostrRelayTransport, NostrRelayTransportHandlers, NostrRelayTransportSubscribeOptions } from './relay-event-source.js';
export { createSimplePoolNostrRelayVerificationBoundary, type SimplePoolNostrRelayVerificationBoundary, };
interface ExternalRelayLike {
    openSubs: {
        has(id: string): boolean;
    };
    ongoingOperations: number;
    idleSince?: number;
    publishTimeout: number;
    publish(event: NostrEvent): Promise<string>;
    send(data: string): Promise<void>;
    prepareSubscription(filters: NostrFilter[], params: {
        onevent?(event: NostrEvent): void;
        oneose?(): void;
        onclose?(reason: string): void;
        receivedEvent?(relay: unknown, id: string): void;
    }): {
        id: string;
        close(reason?: string): void;
    };
}
type RelayPoolLike = {
    publish(relays: string[], event: NostrEvent, params?: {
        maxWait?: number;
    }): Promise<string>[];
    subscribeMany(relays: string[], filter: NostrFilter, params: {
        maxWait?: number;
        onevent?(event: NostrEvent): void;
        oneose?(): void;
        onclose?(reasons: string[]): void;
    }): SubCloser;
    ensureRelay?(url: string, params?: {
        connectionTimeout?: number;
    }): Promise<RelayConnection | ExternalRelayLike>;
    allowConnectingToRelay?(url: string, operation: ['read', NostrFilter[]] | ['write', NostrEvent]): boolean;
    onRelayConnectionFailure?(url: string): void;
    onRelayConnectionSuccess?(url: string): void;
    trackRelays?: boolean;
    seenOn?: Map<string, Set<unknown>>;
    maxWaitForConnection?: number;
};
export interface SimplePoolNostrRelayTransportOptions {
    /** Read the application's configured relay URLs when each operation starts. */
    getRelays(): readonly string[];
    /** Opt in to including the active account's advertised write relays on its own publications. */
    getOwnRelayList?(): NostrEvent | undefined;
    /** Supply a shared pool (`RelayPool` or `nostr-tools` `SimplePool`) when the application already owns one. */
    pool?: RelayPoolLike;
    /**
     * Opaque proof paired with `new RelayPool({ verifyEvent: boundary.verifyEvent })` (or `SimplePool`).
     * This prevents the adapter from repeating the pool's signature verification.
     */
    verificationBoundary?: SimplePoolNostrRelayVerificationBoundary;
    /** Inactivity bound for historical queries; live subscriptions do not use it. */
    queryQuietWindowMs?: number;
    /** Per-relay publication bound. */
    publishTimeoutMs?: number;
}
/** Browser/WebSocket Nostr relay carrier backed by native RelayPool (or an injected SimplePool). */
export declare class SimplePoolNostrRelayTransport implements NostrRelayTransport {
    private readonly getRelays;
    private readonly getOwnRelayList?;
    private readonly pool;
    private readonly verificationBoundary?;
    private readonly queryQuietWindowMs;
    private readonly publishTimeoutMs;
    constructor(options: SimplePoolNostrRelayTransportOptions);
    subscribe(filters: NostrFilter[], handlers: NostrRelayTransportHandlers, options?: NostrRelayTransportSubscribeOptions): NostrRelaySubscription;
    private subscribeHistory;
    publish(event: NostrVerifiedEvent): Promise<void>;
}
