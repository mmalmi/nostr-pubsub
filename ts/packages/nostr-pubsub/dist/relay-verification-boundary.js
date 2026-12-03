import { copyVerifiedNostrEvent, PubsubError, verifyNostrEvent, } from './types.js';
const verificationBoundaries = new WeakSet();
export function isSimplePoolVerificationBoundary(boundary) {
    return verificationBoundaries.has(boundary);
}
/**
 * Couple SimplePool's synchronous verification with this adapter's canonical
 * admission without a duplicate signature check or a spoofable public marker.
 */
export function createSimplePoolNostrRelayVerificationBoundary(verifier) {
    const admitted = new WeakMap();
    const boundary = Object.freeze({
        verifyEvent(event) {
            admitted.delete(event);
            try {
                admitted.set(event, verifyNostrEvent(event, verifier));
                return true;
            }
            catch {
                return false;
            }
        },
        admitEvent(event) {
            const verified = admitted.get(event);
            if (!verified) {
                throw PubsubError.validation('relay event was not admitted by the configured SimplePool boundary');
            }
            return copyVerifiedNostrEvent(verified);
        },
    });
    verificationBoundaries.add(boundary);
    return boundary;
}
