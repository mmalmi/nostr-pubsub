import { compileNostrFilter, matchCompiledFilters, type CompiledNostrFilter } from './filter.js';
import { extractRawEventHeader, type RawEventFrameHeader } from './raw-event-filter.js';
import {
  closeSocketSilently,
  MAX_RELAY_RATE_LIMIT_MS,
  normalizeRelayUrlKey,
  parseRelayRateLimit,
  RelayRateLimitError,
  type RelayAuthEventTemplate,
  type RelayConnectionOptions,
  type RelayOpenSubscriptionOptions,
  type RelaySubscription,
} from './relay-wire.js';
import type { NostrEvent, NostrFilter, NostrVerifiedEvent } from './types.js';
import { verifyEvent as defaultVerifyEvent } from './verify.js';

export {
  MAX_RELAY_RATE_LIMIT_MS,
  normalizeRelayUrlKey,
  parseRelayRateLimit,
  RelayRateLimitError,
  type RelayAuthEventTemplate,
  type RelayConnectionOptions,
  type RelayOpenSubscriptionOptions,
  type RelaySubscription,
};

const CLIENT_AUTH_KIND = 22242;

interface InternalSubscription {
  readonly id: string;
  readonly compiledFilters?: readonly CompiledNostrFilter[];
  readonly sendClose: boolean;
  readonly shouldProcessRaw?: (header: RawEventFrameHeader, rawJson: string) => boolean;
  readonly alreadyHaveEvent?: (id: string) => boolean;
  readonly receivedEvent?: (relay: RelayConnection, id: string) => void;
  readonly verifyEvent?: (event: NostrEvent) => boolean;
  readonly onevent?: (event: NostrEvent) => void;
  readonly oneose?: () => void;
  onclose?: (reason: string, rateLimit?: RelayRateLimitError) => void;
  oncustom?: (frame: unknown[]) => void;
  closed: boolean;
}

interface PendingOk {
  resolve: (message: string) => void;
  reject: (error: Error) => void;
  timer: ReturnType<typeof setTimeout>;
}

/** Fast, zero-slice single-relay WebSocket client with native rate-limit, AUTH, and NIP-77 hooks. */
export class RelayConnection {
  readonly url: string;
  publishTimeout: number;
  challenge?: string;
  onnotice?: (message: string) => void;
  onauth?: (challenge: string) => void;
  onclose?: () => void;

  private readonly verifyEventFn: (event: NostrEvent) => boolean;
  private readonly WebSocketCtor: typeof WebSocket;
  private readonly shouldProcessMessage?: (data: string) => boolean;
  private readonly openSubs = new Map<string, InternalSubscription>();
  private readonly pendingOk = new Map<string, PendingOk>();
  private ws?: WebSocket;
  private connectPromise?: Promise<void>;
  private failPendingConnect?: (error: Error) => void;
  private authPromise?: Promise<string>;
  private isConnected = false;
  private subSerial = 0;

  constructor(url: string, options: RelayConnectionOptions = {}) {
    this.url = normalizeRelayUrlKey(url);
    this.verifyEventFn = options.verifyEvent ?? defaultVerifyEvent;
    this.WebSocketCtor = options.websocketImplementation ?? globalThis.WebSocket;
    this.publishTimeout = options.publishTimeout ?? 4_500;
    this.shouldProcessMessage = options.shouldProcessMessage;
    this.onnotice = options.onnotice;
    this.onauth = options.onauth;
    this.onclose = options.onclose;
  }

  get connected(): boolean {
    return this.isConnected;
  }

  hasSubscription(id: string): boolean {
    return this.openSubs.has(id);
  }

  connect(options: { timeoutMs?: number; abort?: AbortSignal } = {}): Promise<void> {
    if (this.isConnected) return Promise.resolve();
    if (this.connectPromise) return this.connectPromise;

    const timeoutMs = options.timeoutMs;
    const abortSignal = options.abort;

    const promise = new Promise<void>((resolve, reject) => {
      if (abortSignal?.aborted) {
        reject(abortSignal.reason instanceof Error ? abortSignal.reason : new Error('connection aborted'));
        return;
      }
      if (!this.WebSocketCtor) {
        reject(new Error('WebSocket implementation is unavailable'));
        return;
      }

      let settled = false;
      let timer: ReturnType<typeof setTimeout> | undefined;
      let ws: WebSocket;

      const clearConnectHooks = (): void => {
        if (timer !== undefined) {
          clearTimeout(timer);
          timer = undefined;
        }
        abortSignal?.removeEventListener('abort', onAbort);
      };

      const failConnect = (error: Error): void => {
        if (settled) return;
        settled = true;
        clearConnectHooks();
        this.connectPromise = undefined;
        this.failPendingConnect = undefined;
        this.isConnected = false;
        this.ws = undefined;
        closeSocketSilently(ws);
        reject(error);
      };
      this.failPendingConnect = failConnect;

      const onAbort = (): void => {
        failConnect(abortSignal?.reason instanceof Error ? abortSignal.reason : new Error('connection aborted'));
      };
      abortSignal?.addEventListener('abort', onAbort, { once: true });

      if (timeoutMs !== undefined && Number.isFinite(timeoutMs) && timeoutMs > 0) {
        timer = setTimeout(() => failConnect(new Error(`connection to ${this.url} timed out`)), timeoutMs);
      }

      try {
        ws = new this.WebSocketCtor(this.url);
      } catch (error) {
        failConnect(error instanceof Error ? error : new Error(String(error)));
        return;
      }
      this.ws = ws;

      ws.onopen = () => {
        if (settled) {
          try { ws.close(); } catch { /* ignore */ }
          return;
        }
        settled = true;
        clearConnectHooks();
        this.failPendingConnect = undefined;
        this.isConnected = true;
        this.connectPromise = undefined;
        resolve();
      };

      ws.onmessage = (event: MessageEvent) => {
        if (typeof event.data === 'string') this.handleMessage(event.data);
      };

      ws.onerror = () => {
        if (!settled) failConnect(new Error(`connection to ${this.url} failed`));
      };

      ws.onclose = () => {
        if (!settled) {
          failConnect(new Error(`connection to ${this.url} closed`));
          return;
        }
        if (this.ws !== ws) return;
        this.handleDisconnect('connection closed by relay');
      };
    });

    this.connectPromise = promise;
    return promise;
  }

  send(raw: string): void {
    const ws = this.ws;
    if (!this.isConnected || !ws) {
      throw new Error(`relay ${this.url} is not connected`);
    }
    ws.send(raw);
  }

  trySend(raw: string): boolean {
    const ws = this.ws;
    if (!this.isConnected || !ws) return false;
    try {
      ws.send(raw);
      return true;
    } catch {
      return false;
    }
  }

  openSubscription(options: RelayOpenSubscriptionOptions<RelayConnection>): RelaySubscription {
    const id = options.id ?? `sub-${++this.subSerial}`;
    const filtersForMatch = options.skipFilterMatching
      ? undefined
      : (options.matchFilters ?? options.wireFilters);
    const compiledFilters = filtersForMatch && filtersForMatch.length > 0
      ? filtersForMatch.map((filter) => compileNostrFilter(filter))
      : undefined;
    const sendClose = options.sendClose ?? true;

    const internal: InternalSubscription = {
      id,
      compiledFilters,
      sendClose,
      shouldProcessRaw: options.shouldProcessRaw,
      alreadyHaveEvent: options.alreadyHaveEvent,
      receivedEvent: options.receivedEvent,
      verifyEvent: options.verifyEvent,
      onevent: options.onevent,
      oneose: options.oneose,
      onclose: options.onclose,
      oncustom: options.oncustom,
      closed: false,
    };

    const existing = this.openSubs.get(id);
    if (existing) this.closeInternal(existing, 'subscription replaced', false);
    this.openSubs.set(id, internal);

    if (options.wireFilters !== undefined) {
      try {
        this.send(JSON.stringify(['REQ', id, ...options.wireFilters]));
      } catch (error) {
        this.openSubs.delete(id);
        internal.closed = true;
        throw error;
      }
    }

    const handle: RelaySubscription = {
      id,
      get closed() { return internal.closed; },
      get onclose() { return internal.onclose; },
      set onclose(fn) { internal.onclose = fn; },
      get oncustom() { return internal.oncustom; },
      set oncustom(fn) { internal.oncustom = fn; },
      close: (reason = 'subscription closed by client') => {
        this.closeInternal(internal, reason, internal.sendClose);
      },
    };
    return handle;
  }

  subscribe(
    filters: readonly NostrFilter[],
    options: Omit<RelayOpenSubscriptionOptions<RelayConnection>, 'wireFilters' | 'matchFilters'>,
  ): RelaySubscription {
    return this.openSubscription({ ...options, wireFilters: filters, matchFilters: filters });
  }

  publish(event: NostrEvent, timeoutMs = this.publishTimeout): Promise<string> {
    return this.sendAndAwaitOk(event.id, JSON.stringify(['EVENT', event]), timeoutMs);
  }

  async auth(
    signAuthEvent: (template: RelayAuthEventTemplate) => Promise<NostrVerifiedEvent> | NostrVerifiedEvent,
    timeoutMs = this.publishTimeout,
  ): Promise<string> {
    if (this.authPromise) return this.authPromise;
    const challenge = this.challenge;
    if (typeof challenge !== 'string' || !challenge) {
      throw new Error('Relay sent an invalid AUTH challenge');
    }
    let timer: ReturnType<typeof setTimeout> | undefined;
    const deadline = new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => reject(new Error('auth timed out')), timeoutMs);
    });
    void deadline.catch(() => {});
    const attempt = (async () => {
      const signed = await Promise.race([
        Promise.resolve(signAuthEvent({
          kind: CLIENT_AUTH_KIND,
          created_at: Math.floor(Date.now() / 1000),
          tags: [
            ['relay', this.url],
            ['challenge', challenge],
          ],
          content: '',
        })),
        deadline,
      ]);
      return Promise.race([
        this.sendAndAwaitOk(signed.id, JSON.stringify(['AUTH', signed]), timeoutMs),
        deadline,
      ]);
    })();
    this.authPromise = attempt;
    try {
      return await attempt;
    } catch (error) {
      if (this.authPromise === attempt) this.authPromise = undefined;
      throw error;
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }

  close(reason = 'connection closed by client'): void {
    const ws = this.ws;
    this.ws = undefined;
    this.handleDisconnect(reason);
    closeSocketSilently(ws);
  }

  private sendAndAwaitOk(eventId: string, payload: string, timeoutMs: number): Promise<string> {
    if (!this.isConnected || !this.ws) {
      return Promise.reject(new Error(`relay ${this.url} is not connected`));
    }
    return new Promise<string>((resolve, reject) => {
      const previous = this.pendingOk.get(eventId);
      if (previous) {
        clearTimeout(previous.timer);
        previous.reject(new Error('superseded by duplicate publish'));
      }
      const timer = setTimeout(() => {
        if (this.pendingOk.get(eventId)?.timer === timer) {
          this.pendingOk.delete(eventId);
          reject(new Error(`publish to ${this.url} timed out`));
        }
      }, timeoutMs);
      this.pendingOk.set(eventId, { resolve, reject, timer });
      try {
        this.ws!.send(payload);
      } catch (error) {
        clearTimeout(timer);
        this.pendingOk.delete(eventId);
        reject(error instanceof Error ? error : new Error(String(error)));
      }
    });
  }

  private closeInternal(sub: InternalSubscription, reason: string, sendWireClose: boolean, rateLimit?: RelayRateLimitError): void {
    if (sub.closed) return;
    sub.closed = true;
    if (this.openSubs.get(sub.id) === sub) this.openSubs.delete(sub.id);
    if (sendWireClose) this.trySend(JSON.stringify(['CLOSE', sub.id]));
    sub.onclose?.(reason, rateLimit);
  }

  private handleDisconnect(reason: string): void {
    const wasConnected = this.isConnected;
    const failConnect = this.failPendingConnect;
    this.failPendingConnect = undefined;
    this.isConnected = false;
    this.connectPromise = undefined;
    this.authPromise = undefined;
    this.challenge = undefined;
    this.ws = undefined;
    failConnect?.(new Error(reason));

    for (const pending of this.pendingOk.values()) {
      clearTimeout(pending.timer);
      pending.reject(new Error(reason));
    }
    this.pendingOk.clear();

    const subs = [...this.openSubs.values()];
    this.openSubs.clear();
    for (const sub of subs) {
      if (!sub.closed) {
        sub.closed = true;
        sub.onclose?.(reason);
      }
    }

    if (wasConnected) this.onclose?.();
  }

  private handleMessage(raw: string): void {
    if (this.shouldProcessMessage && !this.shouldProcessMessage(raw)) return;

    // Zero-slice fast path for standard NIP-01 EVENT frames: run subscription lookup,
    // seen-ID short-circuit, and raw-frame header gates before calling JSON.parse.
    const header = extractRawEventHeader(raw);
    if (header !== null) {
      const sub = this.openSubs.get(header.subId);
      if (!sub || sub.closed) return;
      const alreadyHave = sub.alreadyHaveEvent?.(header.id);
      sub.receivedEvent?.(this, header.id);
      if (alreadyHave) return;
      if (sub.shouldProcessRaw && !sub.shouldProcessRaw(header, raw)) return;
      let frame: unknown;
      try { frame = JSON.parse(raw); } catch { return; }
      if (!Array.isArray(frame) || frame[0] !== 'EVENT') return;
      this.deliverEvent(sub, frame[2]);
      return;
    }

    let frame: unknown;
    try { frame = JSON.parse(raw); } catch { return; }
    if (!Array.isArray(frame) || typeof frame[0] !== 'string') return;

    switch (frame[0]) {
      case 'EVENT': {
        const subId = frame[1];
        if (typeof subId !== 'string') return;
        const sub = this.openSubs.get(subId);
        if (!sub || sub.closed) return;
        const rawEvent = frame[2];
        const eventId = rawEvent && typeof rawEvent === 'object' && typeof (rawEvent as { id?: unknown }).id === 'string'
          ? (rawEvent as { id: string }).id
          : undefined;
        if (eventId !== undefined) {
          const alreadyHave = sub.alreadyHaveEvent?.(eventId);
          sub.receivedEvent?.(this, eventId);
          if (alreadyHave) return;
        }
        this.deliverEvent(sub, rawEvent);
        return;
      }
      case 'EOSE': {
        const subId = frame[1];
        if (typeof subId !== 'string') return;
        const sub = this.openSubs.get(subId);
        if (sub && !sub.closed) sub.oneose?.();
        return;
      }
      case 'OK': {
        const eventId = frame[1];
        if (typeof eventId !== 'string') return;
        const pending = this.pendingOk.get(eventId);
        if (!pending) return;
        this.pendingOk.delete(eventId);
        clearTimeout(pending.timer);
        const accepted = frame[2] === true;
        const message = typeof frame[3] === 'string' ? frame[3] : '';
        if (accepted) {
          pending.resolve(message);
        } else {
          const rateLimit = parseRelayRateLimit(this.url, message, frame[4]);
          pending.reject(rateLimit ?? new Error(message || 'Relay rejected event'));
        }
        return;
      }
      case 'CLOSED': {
        const subId = frame[1];
        if (typeof subId !== 'string') return;
        const sub = this.openSubs.get(subId);
        if (!sub || sub.closed) return;
        const reason = typeof frame[2] === 'string' ? frame[2] : '';
        const rateLimit = parseRelayRateLimit(this.url, reason, frame[3]);
        this.closeInternal(sub, reason, false, rateLimit);
        return;
      }
      case 'AUTH': {
        const challenge = frame[1];
        if (typeof challenge === 'string' && challenge.length > 0) {
          this.challenge = challenge;
          this.onauth?.(challenge);
        } else {
          this.challenge = undefined;
        }
        return;
      }
      case 'NOTICE': {
        if (typeof frame[1] === 'string') this.onnotice?.(frame[1]);
        return;
      }
      default: {
        const subId = frame[1];
        if (typeof subId !== 'string') return;
        const sub = this.openSubs.get(subId);
        if (sub && !sub.closed) sub.oncustom?.(frame);
      }
    }
  }

  private deliverEvent(sub: InternalSubscription, candidate: unknown): void {
    if (!candidate || typeof candidate !== 'object') return;
    const event = candidate as NostrEvent;
    const verify = sub.verifyEvent ?? this.verifyEventFn;
    let valid = false;
    try { valid = verify(event); } catch { valid = false; }
    if (!valid) return;
    if (sub.compiledFilters && !matchCompiledFilters(sub.compiledFilters, event)) return;
    sub.onevent?.(event);
  }
}
