import { SimplePool } from 'nostr-tools/pool';
import { type NostrEvent, type NostrFilter, type NostrVerifiedEvent } from './types.js';
import { createSimplePoolNostrRelayVerificationBoundary, type SimplePoolNostrRelayVerificationBoundary } from './relay-verification-boundary.js';
import type { NostrRelaySubscription, NostrRelayTransport, NostrRelayTransportHandlers, NostrRelayTransportSubscribeOptions } from './relay-event-source.js';
export { createSimplePoolNostrRelayVerificationBoundary, type SimplePoolNostrRelayVerificationBoundary, };
type RelayPool = Pick<SimplePool, 'publish' | 'subscribeMany'> & Partial<Pick<SimplePool, 'ensureRelay' | 'allowConnectingToRelay' | 'onRelayConnectionFailure' | 'onRelayConnectionSuccess' | 'trackRelays' | 'seenOn' | 'maxWaitForConnection'>>;
export interface SimplePoolNostrRelayTransportOptions {
    /** Read the application's configured relay URLs when each operation starts. */
    getRelays(): readonly string[];
    /** Opt in to including the active account's advertised write relays on its own publications. */
    getOwnRelayList?(): NostrEvent | undefined;
    /** Supply a shared pool when the application already owns one. */
    pool?: RelayPool;
    /**
     * Opaque proof paired with `new SimplePool({ verifyEvent: boundary.verifyEvent })`.
     * This prevents the adapter from repeating the pool's signature verification.
     */
    verificationBoundary?: SimplePoolNostrRelayVerificationBoundary;
    /** Inactivity bound for historical queries; live subscriptions do not use it. */
    queryQuietWindowMs?: number;
    /** Per-relay publication bound. */
    publishTimeoutMs?: number;
}
/** Browser/WebSocket Nostr relay carrier backed by nostr-tools SimplePool. */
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
