import { publicationRelays } from './relay-lists.js';
import { withPublishRateLimit } from './relay-rate-limit.js';
import type { RelayConnection } from './relay-connection.js';
import { RelayPool, type SubCloser } from './relay-pool.js';
import {
  verifyNostrEvent,
  type NostrEvent,
  type NostrFilter,
  type NostrVerifiedEvent,
} from './types.js';
import {
  createSimplePoolNostrRelayVerificationBoundary,
  isSimplePoolVerificationBoundary,
  type SimplePoolNostrRelayVerificationBoundary,
} from './relay-verification-boundary.js';
import type {
  NostrRelaySubscription,
  NostrRelayTransport,
  NostrRelayTransportHandlers,
  NostrRelayTransportSubscribeOptions,
} from './relay-event-source.js';

export {
  createSimplePoolNostrRelayVerificationBoundary,
  type SimplePoolNostrRelayVerificationBoundary,
};

interface ExternalRelayLike {
  openSubs: { has(id: string): boolean };
  ongoingOperations: number;
  idleSince?: number;
  publishTimeout: number;
  publish(event: NostrEvent): Promise<string>;
  send(data: string): Promise<void>;
  prepareSubscription(filters: NostrFilter[], params: {
    onevent?(event: NostrEvent): void;
    oneose?(): void;
    onclose?(reason: string): void;
    receivedEvent?(relay: unknown, id: string): void;
  }): { id: string; close(reason?: string): void };
}

type RelayPoolLike = {
  publish(relays: string[], event: NostrEvent, params?: { maxWait?: number }): Promise<string>[];
  subscribeMany(relays: string[], filter: NostrFilter, params: {
    maxWait?: number;
    onevent?(event: NostrEvent): void;
    oneose?(): void;
    onclose?(reasons: string[]): void;
  }): SubCloser;
  ensureRelay?(url: string, params?: { connectionTimeout?: number }): Promise<RelayConnection | ExternalRelayLike>;
  allowConnectingToRelay?(url: string, operation: ['read', NostrFilter[]] | ['write', NostrEvent]): boolean;
  onRelayConnectionFailure?(url: string): void;
  onRelayConnectionSuccess?(url: string): void;
  trackRelays?: boolean;
  seenOn?: Map<string, Set<unknown>>;
  maxWaitForConnection?: number;
};

type RelayPoolSubscription = SubCloser;

export interface SimplePoolNostrRelayTransportOptions {
  /** Read the application's configured relay URLs when each operation starts. */
  getRelays(): readonly string[];
  /** Opt in to including the active account's advertised write relays on its own publications. */
  getOwnRelayList?(): NostrEvent | undefined;
  /** Supply a shared pool (`RelayPool` or `nostr-tools` `SimplePool`) when the application already owns one. */
  pool?: RelayPoolLike;
  /**
   * Opaque proof paired with `new RelayPool({ verifyEvent: boundary.verifyEvent })` (or `SimplePool`).
   * This prevents the adapter from repeating the pool's signature verification.
   */
  verificationBoundary?: SimplePoolNostrRelayVerificationBoundary;
  /** Inactivity bound for historical queries; live subscriptions do not use it. */
  queryQuietWindowMs?: number;
  /** Per-relay publication bound. */
  publishTimeoutMs?: number;
}

/** Browser/WebSocket Nostr relay carrier backed by native RelayPool (or an injected SimplePool). */
export class SimplePoolNostrRelayTransport implements NostrRelayTransport {
  private readonly getRelays: () => readonly string[];
  private readonly getOwnRelayList?: SimplePoolNostrRelayTransportOptions['getOwnRelayList'];
  private readonly pool: RelayPoolLike;
  private readonly verificationBoundary?: SimplePoolNostrRelayVerificationBoundary;
  private readonly queryQuietWindowMs: number;
  private readonly publishTimeoutMs: number;

  constructor(options: SimplePoolNostrRelayTransportOptions) {
    if (
      options.verificationBoundary !== undefined
      && !isSimplePoolVerificationBoundary(options.verificationBoundary)
    ) {
      throw new TypeError('invalid SimplePool Nostr relay verification boundary');
    }
    if (options.verificationBoundary !== undefined && options.pool === undefined) {
      throw new TypeError('SimplePool verification boundary requires its paired shared pool');
    }
    this.getRelays = options.getRelays;
    this.getOwnRelayList = options.getOwnRelayList;
    this.pool = options.pool ?? new RelayPool();
    this.verificationBoundary = options.verificationBoundary;
    this.queryQuietWindowMs = positiveMilliseconds(options.queryQuietWindowMs, 600);
    this.publishTimeoutMs = positiveMilliseconds(options.publishTimeoutMs, 4_500);
  }

  subscribe(
    filters: NostrFilter[],
    handlers: NostrRelayTransportHandlers,
    options: NostrRelayTransportSubscribeOptions = {},
  ): NostrRelaySubscription {
    if (filters.length === 0) {
      throw new Error('Nostr relay subscriptions require at least one filter');
    }
    const relays = uniqueRelays(this.getRelays());
    if (relays.length === 0) {
      handlers.onClose?.(['No Nostr relays configured'], false);
      return { close: () => undefined };
    }

    const historical = options.closeOnEose === true;
    let closed = false;
    let quietTimer: ReturnType<typeof setTimeout> | undefined;
    let subscriptions: RelayPoolSubscription[] = [];
    let remaining = historical ? filters.length * relays.length : filters.length;
    let allEosed = true;
    const closeReasons: string[] = [];
    const finish = (reasons: readonly string[], reason: string, complete = false): void => {
      if (closed) return;
      closed = true;
      if (quietTimer !== undefined) clearTimeout(quietTimer);
      quietTimer = undefined;
      for (const subscription of subscriptions) void subscription.close(reason);
      handlers.onClose?.(reasons, complete);
    };
    const armQuietWindow = (): void => {
      if (!historical || closed) return;
      if (quietTimer !== undefined) clearTimeout(quietTimer);
      quietTimer = setTimeout(() => {
        const reason = 'Nostr relay query quiet window elapsed';
        finish([reason], reason);
      }, this.queryQuietWindowMs);
    };

    const onEvent = (event: NostrEvent): boolean => {
      if (closed) return false;
      let verified: NostrVerifiedEvent;
      try {
        verified = this.verificationBoundary?.admitEvent(event) ?? verifyNostrEvent(event);
      } catch { return false; }
      handlers.onEvent(verified);
      armQuietWindow();
      return true;
    };
    const ended = (eosed: boolean, reasons: readonly string[]): void => {
      allEosed &&= eosed;
      closeReasons.push(...reasons);
      if (--remaining > 0) return;
      const reason = allEosed ? 'Nostr relay query reached EOSE' : 'Nostr relay subscription closed';
      finish(allEosed ? [reason] : closeReasons, reason, allEosed);
    };
    subscriptions = historical
      ? filters.flatMap(filter => {
        const seen = new Set<string>();
        return relays.map(url => this.subscribeHistory(url, filter, event => {
          if (seen.has(event.id)) return;
          if (onEvent(event)) seen.add(event.id);
        }, ended));
      })
      : filters.map(filter => this.pool.subscribeMany(relays, filter, {
        onevent: onEvent, onclose: reasons => ended(false, reasons),
      }));

    if (closed) {
      for (const subscription of subscriptions) {
        void subscription.close('Nostr relay subscription already complete');
      }
    } else {
      armQuietWindow();
    }
    return {
      close: (reason?: string) => {
        const closeReason = reason ?? 'Nostr relay subscription closed';
        finish(reason === undefined ? [] : [reason], closeReason);
      },
    };
  }

  private subscribeHistory(
    url: string, filter: NostrFilter, onEvent: (event: NostrEvent) => void,
    ended: (eosed: boolean, reasons: readonly string[]) => void,
  ): RelayPoolSubscription {
    let done = false;
    const end = (complete: boolean, reasons: readonly string[]) => {
      if (!done) { done = true; ended(complete, reasons); }
    };
    if (!this.pool.ensureRelay) {
      // A pool facade can emit EOSE during close or from its own wait timer.
      const maxWait = Math.max(this.queryQuietWindowMs, 4500);
      const deadline = Date.now() + maxWait;
      return this.pool.subscribeMany([url], filter, {
        maxWait, onevent: onEvent,
        oneose: () => queueMicrotask(() => end(Date.now() < deadline, [])),
        onclose: reasons => end(false, reasons),
      });
    }
    // A concrete pool's aggregate EOSE includes failures and expired timers. Observe the wire EOSE.
    let close: ((reason?: string) => void) | undefined;
    const start = async () => {
      if (this.pool.allowConnectingToRelay?.(url, ['read', [filter]]) === false) {
        end(false, ['Relay connection declined']); return;
      }
      const relay = await this.pool.ensureRelay!(url, { connectionTimeout: this.pool.maxWaitForConnection }).catch(error => {
        this.pool.onRelayConnectionFailure?.(url); throw error;
      });
      this.pool.onRelayConnectionSuccess?.(url);
      if (done) return;
      const recordSeenOn = this.pool.trackRelays ? (source: unknown, id: string) => {
        const seen = this.pool.seenOn;
        if (seen && !seen.has(id)) seen.set(id, new Set());
        seen?.get(id)?.add(source);
      } : undefined;
      if ('openSubscription' in relay) {
        const subscription = relay.openSubscription({
          wireFilters: [filter],
          matchFilters: [filter],
          onevent: onEvent,
          oneose: () => end(true, []),
          onclose: reason => end(false, [reason]),
          receivedEvent: recordSeenOn,
        });
        close = reason => { if (!subscription.closed) subscription.close(reason); };
        return;
      }
      const subscription = relay.prepareSubscription([filter], {
        onevent: onEvent, oneose: () => end(true, []), onclose: reason => end(false, [reason]),
        receivedEvent: recordSeenOn,
      });
      relay.ongoingOperations++;
      relay.idleSince = undefined;
      close = reason => { if (relay.openSubs.has(subscription.id)) subscription.close(reason); };
      await relay.send(JSON.stringify(['REQ', subscription.id, filter]));
    };
    void start().catch(error => end(false, [String(error)]));
    return { close: reason => { done = true; close?.(reason); } };
  }

  async publish(event: NostrVerifiedEvent): Promise<void> {
    const verified = verifyNostrEvent(event);
    const relays = publicationRelays(this.getRelays(), verified.pubkey, this.getOwnRelayList?.());
    if (relays.length === 0) throw new Error('No Nostr relays configured');
    // Pool.publish can resolve a connection-failure message instead of rejecting.
    // A concrete relay publish resolves only after its positive OK response.
    const attempts = this.pool.ensureRelay
      ? relays.map(async (url) => {
        if (this.pool.allowConnectingToRelay?.(url, ['write', verified]) === false) {
          throw new Error('Relay connection declined');
        }
        const relay = await this.pool.ensureRelay!(url, { connectionTimeout: this.publishTimeoutMs });
        relay.publishTimeout = this.publishTimeoutMs;
        return relay.publish(verified);
      })
      : this.pool.publish(relays, verified, { maxWait: this.publishTimeoutMs }).map(async (attempt) => {
        const result = await attempt;
        if (result.startsWith('connection failure:')) throw new Error(result);
        return result;
      });
    try {
      await Promise.any(attempts.map((attempt, index) =>
        withPublishRateLimit(this.pool, relays[index]!, verified.id, () => withTimeout(attempt, this.publishTimeoutMs))));
    } catch (error) {
      if (!(error instanceof AggregateError)) throw error;
      const first = error.errors[0];
      if (first instanceof Error) throw first;
      throw new Error(first === undefined ? 'Nostr relay publish failed' : String(first));
    }
  }
}

function uniqueRelays(relays: readonly string[]): string[] {
  return [...new Set(relays)];
}

function positiveMilliseconds(value: number | undefined, fallback: number): number {
  if (value === undefined) return fallback;
  if (!Number.isFinite(value) || value <= 0) {
    throw new RangeError('Nostr relay timeouts must be positive finite milliseconds');
  }
  return Math.max(1, Math.trunc(value));
}

function withTimeout<T>(promise: Promise<T>, timeoutMs: number): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('Nostr relay publish timed out')), timeoutMs);
    promise.then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (error) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}
