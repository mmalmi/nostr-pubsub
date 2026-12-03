import { type NostrEvent, type NostrEventVerifier, type NostrVerifiedEvent } from './types.js';
export interface SimplePoolNostrRelayVerificationBoundary {
    /** Pass this exact function to the shared SimplePool constructor. */
    readonly verifyEvent: NostrEventVerifier;
    /** Canonically admits only the exact object accepted by that function. */
    readonly admitEvent: (event: NostrEvent) => NostrVerifiedEvent;
}
export declare function isSimplePoolVerificationBoundary(boundary: SimplePoolNostrRelayVerificationBoundary): boolean;
/**
 * Couple SimplePool's synchronous verification with this adapter's canonical
 * admission without a duplicate signature check or a spoofable public marker.
 */
export declare function createSimplePoolNostrRelayVerificationBoundary(verifier?: NostrEventVerifier): SimplePoolNostrRelayVerificationBoundary;
