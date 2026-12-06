import { MAX_RELAY_RATE_LIMIT_MS, parseRelayRateLimit, RelayRateLimitError } from './relay-connection.js';
import { RelayPool, type RelayPoolOptions } from './relay-pool.js';
export { MAX_RELAY_RATE_LIMIT_MS, parseRelayRateLimit, RelayRateLimitError };
export type RateLimitAwarePoolOptions = RelayPoolOptions;
/**
 * Shared relay pool with native NIP-01 `OK`/`CLOSED` rate-limit extraction and pre-parse gating.
 * Retained as a named alias of `RelayPool` for backwards compatibility.
 */
export declare class RateLimitAwarePool extends RelayPool {
    constructor(options?: RateLimitAwarePoolOptions);
}
/** Normalize rate-limit rejections from either native `RelayPool` or external `SimplePool` adapters. */
export declare function withPublishRateLimit<T>(_pool: object, url: string, _id: string, publish: () => Promise<T>): Promise<T>;
