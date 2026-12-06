import { RelayConnection } from './relay-connection.js';
import type { NostrEvent, NostrFilter } from './types.js';
export interface SubCloser {
    close(reason?: string): void;
}
export interface RelayPoolOptions {
    verifyEvent?: (event: NostrEvent) => boolean;
    maxWaitForConnection?: number;
    publishTimeout?: number;
    websocketImplementation?: typeof WebSocket;
    shouldProcessMessage?: (data: string) => boolean;
    allowConnectingToRelay?: (url: string, operation: ['read', NostrFilter[]] | ['write', NostrEvent]) => boolean;
    onRelayConnectionSuccess?: (url: string) => void;
    onRelayConnectionFailure?: (url: string) => void;
    trackRelays?: boolean;
    maxSeenIds?: number;
    maxSeenOn?: number;
    onnotice?: (url: string, message: string) => void;
}
export interface RelayPoolSubscribeParams {
    id?: string;
    maxWait?: number;
    onevent?: (event: NostrEvent) => void;
    oneose?: () => void;
    onclose?: (reasons: string[]) => void;
    alreadyHaveEvent?: (id: string) => boolean;
    receivedEvent?: (relay: RelayConnection, id: string) => void;
}
/** Lean multi-relay WebSocket pool backed by RelayConnection, compiled filters, and WASM verification. */
export declare class RelayPool {
    readonly seenOn: Map<string, Set<RelayConnection>>;
    readonly trackRelays: boolean;
    maxWaitForConnection: number;
    allowConnectingToRelay?: RelayPoolOptions['allowConnectingToRelay'];
    onRelayConnectionSuccess?: (url: string) => void;
    onRelayConnectionFailure?: (url: string) => void;
    private readonly relays;
    private readonly idleTimers;
    private readonly verifyEventFn;
    private readonly publishTimeout;
    private readonly maxSeenIds;
    private readonly maxSeenOn;
    private readonly websocketImplementation?;
    private readonly shouldProcessMessage?;
    private readonly onnotice?;
    constructor(options?: RelayPoolOptions);
    ensureRelay(url: string, params?: {
        connectionTimeout?: number;
        abort?: AbortSignal;
    }): Promise<RelayConnection>;
    subscribe(relays: readonly string[], filterOrFilters: NostrFilter | readonly NostrFilter[], params: RelayPoolSubscribeParams): SubCloser;
    subscribeMany(relays: readonly string[], filterOrFilters: NostrFilter | readonly NostrFilter[], params: RelayPoolSubscribeParams): SubCloser;
    querySync(relays: readonly string[], filterOrFilters: NostrFilter | readonly NostrFilter[], params?: {
        id?: string;
        maxWait?: number;
    }): Promise<NostrEvent[]>;
    publish(relays: readonly string[], event: NostrEvent, params?: {
        maxWait?: number;
    }): Promise<string>[];
    closeIfIdle(rawUrl: string): boolean;
    cancelIdleClose(rawUrl: string): void;
    scheduleIdleClose(rawUrl: string, delayMs?: number, shouldClose?: () => boolean): void;
    listConnectionStatus(): Map<string, boolean>;
    close(relays: readonly string[]): void;
    destroy(): void;
}
