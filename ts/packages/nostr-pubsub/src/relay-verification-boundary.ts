import {
  copyVerifiedNostrEvent,
  PubsubError,
  verifyNostrEvent,
  type NostrEvent,
  type NostrEventVerifier,
  type NostrVerifiedEvent,
} from './types.js';

const verificationBoundaries = new WeakSet<SimplePoolNostrRelayVerificationBoundary>();

export interface SimplePoolNostrRelayVerificationBoundary {
  /** Pass this exact function to the shared SimplePool constructor. */
  readonly verifyEvent: NostrEventVerifier;
  /** Canonically admits only the exact object accepted by that function. */
  readonly admitEvent: (event: NostrEvent) => NostrVerifiedEvent;
}

export function isSimplePoolVerificationBoundary(
  boundary: SimplePoolNostrRelayVerificationBoundary,
): boolean {
  return verificationBoundaries.has(boundary);
}

/**
 * Couple SimplePool's synchronous verification with this adapter's canonical
 * admission without a duplicate signature check or a spoofable public marker.
 */
export function createSimplePoolNostrRelayVerificationBoundary(
  verifier?: NostrEventVerifier,
): SimplePoolNostrRelayVerificationBoundary {
  const admitted = new WeakMap<NostrEvent, NostrVerifiedEvent>();
  const boundary = Object.freeze({
    verifyEvent(event: NostrEvent): boolean {
      admitted.delete(event);
      try {
        admitted.set(event, verifyNostrEvent(event, verifier));
        return true;
      } catch {
        return false;
      }
    },
    admitEvent(event: NostrEvent): NostrVerifiedEvent {
      const verified = admitted.get(event);
      if (!verified) {
        throw PubsubError.validation(
          'relay event was not admitted by the configured SimplePool boundary',
        );
      }
      return copyVerifiedNostrEvent(verified);
    },
  });
  verificationBoundaries.add(boundary);
  return boundary;
}
