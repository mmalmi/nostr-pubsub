import { AbstractSimplePool, type AbstractPoolConstructorOptions } from 'nostr-tools/abstract-pool';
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
type Reply = 'OK' | 'CLOSED';
export interface RateLimitAwarePoolOptions extends Partial<AbstractPoolConstructorOptions> {
    /** Optional raw-frame gate invoked on incoming string WebSocket messages before `JSON.parse`. */
    shouldProcessMessage?: (data: string) => boolean;
}
/** A shared nostr-tools pool that retains optional wire parameters for in-flight replies. */
export declare class RateLimitAwarePool extends AbstractSimplePool {
    private readonly observers;
    constructor(options?: RateLimitAwarePoolOptions);
    /** Register before sending a raw operation. Call the returned function on every exit. */
    watchRateLimit(url: string, type: Reply, id: string): (reason?: unknown) => RelayRateLimitError | undefined;
}
/** Release the wire observer on success, rejection and caller-supplied timeout. */
export declare function withPublishRateLimit<T>(pool: object, url: string, id: string, publish: () => Promise<T>): Promise<T>;
export {};
