import { MAX_RELAY_RATE_LIMIT_MS, parseRelayRateLimit, RelayRateLimitError, } from './relay-connection.js';
import { RelayPool } from './relay-pool.js';
export { MAX_RELAY_RATE_LIMIT_MS, parseRelayRateLimit, RelayRateLimitError };
/**
 * Shared relay pool with native NIP-01 `OK`/`CLOSED` rate-limit extraction and pre-parse gating.
 * Retained as a named alias of `RelayPool` for backwards compatibility.
 */
export class RateLimitAwarePool extends RelayPool {
    constructor(options = {}) {
        super(options);
    }
}
/** Normalize rate-limit rejections from either native `RelayPool` or external `SimplePool` adapters. */
export async function withPublishRateLimit(_pool, url, _id, publish) {
    try {
        return await publish();
    }
    catch (error) {
        throw parseRelayRateLimit(url, error) ?? error;
    }
}
