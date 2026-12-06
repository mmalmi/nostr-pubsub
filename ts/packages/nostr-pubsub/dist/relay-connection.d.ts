import { MAX_RELAY_RATE_LIMIT_MS, normalizeRelayUrlKey, parseRelayRateLimit, RelayRateLimitError, type RelayAuthEventTemplate, type RelayConnectionOptions, type RelayOpenSubscriptionOptions, type RelaySubscription } from './relay-wire.js';
import type { NostrEvent, NostrFilter, NostrVerifiedEvent } from './types.js';
export { MAX_RELAY_RATE_LIMIT_MS, normalizeRelayUrlKey, parseRelayRateLimit, RelayRateLimitError, type RelayAuthEventTemplate, type RelayConnectionOptions, type RelayOpenSubscriptionOptions, type RelaySubscription, };
/** Fast, zero-slice single-relay WebSocket client with native rate-limit, AUTH, and NIP-77 hooks. */
export declare class RelayConnection {
    readonly url: string;
    publishTimeout: number;
    challenge?: string;
    onnotice?: (message: string) => void;
    onauth?: (challenge: string) => void;
    onclose?: () => void;
    private readonly verifyEventFn;
    private readonly WebSocketCtor;
    private readonly shouldProcessMessage?;
    private readonly openSubs;
    private readonly pendingOk;
    private ws?;
    private handshakePromise?;
    private abortHandshake?;
    private connectWaiters;
    private authPromise?;
    private authChallenge?;
    private isConnected;
    private subSerial;
    constructor(url: string, options?: RelayConnectionOptions);
    get connected(): boolean;
    get connecting(): boolean;
    get isIdle(): boolean;
    hasSubscription(id: string): boolean;
    connect(options?: {
        timeoutMs?: number;
        abort?: AbortSignal;
    }): Promise<void>;
    private ensureHandshake;
    send(raw: string): void;
    trySend(raw: string): boolean;
    openSubscription(options: RelayOpenSubscriptionOptions<RelayConnection>): RelaySubscription;
    subscribe(filters: readonly NostrFilter[], options: Omit<RelayOpenSubscriptionOptions<RelayConnection>, 'wireFilters' | 'matchFilters'>): RelaySubscription;
    publish(event: NostrEvent, timeoutMs?: number): Promise<string>;
    auth(signAuthEvent: (template: RelayAuthEventTemplate) => Promise<NostrVerifiedEvent> | NostrVerifiedEvent, timeoutMs?: number): Promise<string>;
    close(reason?: string): void;
    private sendAndAwaitOk;
    private closeInternal;
    private handleDisconnect;
    private handleMessage;
    private deliverEvent;
}
