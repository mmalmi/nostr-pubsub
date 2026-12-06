import type { NostrEvent } from './types.js';
/**
 * Bound duplicate verification work without trusting event IDs or public verified
 * markers, and without serializing every event to JSON on cache checks.
 */
export declare function boundedVerifier(verify: (event: NostrEvent) => boolean, maxEntries?: number, maxBytes?: number): (event: NostrEvent) => boolean;
