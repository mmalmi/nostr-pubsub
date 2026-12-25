import type { RawEventFrameHeader } from './raw-event-filter.js';
import type { NostrEvent, NostrFilter } from './types.js';

/** Maximum relay-supplied rate-limit delay honored (1 hour). */
export const MAX_RELAY_RATE_LIMIT_MS = 3_600_000;

/** The relay may ask for backoff without specifying a duration. */
export class RelayRateLimitError extends Error {
  readonly name = 'RelayRateLimitError';
  constructor(readonly relay: string, reason: string, readonly retryAfterMs?: number) {
    super(reason);
  }
}

export function parseRelayRateLimit(relay: string, reason: unknown, hint?: unknown): RelayRateLimitError | undefined {
  if (reason instanceof RelayRateLimitError) return reason;
  const message = reason instanceof Error ? reason.message : reason;
  // Some relays put "ERROR: " in front, or then refuse with "banned: too many rate-limit violations".
  if (typeof message !== 'string' || !/^(?:error:\s*)?(?:rate-limited:|banned:.*\brate-limit)/i.test(message.trim())) return;
  // Prefer the NIP-01 millisecond parameter. Older relays sometimes give a unit in the reason.
  const legacy = /\bretry (?:in|after) (\d+)\s*(ms|milliseconds?|s|seconds?)\b/i.exec(message);
  const delay = typeof hint === 'string' && /^[1-9]\d*$/.test(hint) ? Number(hint)
    : legacy ? Number(legacy[1]) * (/^m/i.test(legacy[2]!) ? 1 : 1000) : 0;
  return new RelayRateLimitError(
    relay,
    message,
    delay > 0 && Number.isFinite(delay) ? Math.min(delay, MAX_RELAY_RATE_LIMIT_MS) : undefined,
  );
}

/** Normalize a relay WebSocket URL to a canonical map key. */
export function normalizeRelayUrlKey(url: string): string {
  try {
    const raw = url.indexOf('://') === -1 ? `wss://${url}` : url;
    const parsed = new URL(raw);
    if (parsed.protocol === 'http:') parsed.protocol = 'ws:';
    else if (parsed.protocol === 'https:') parsed.protocol = 'wss:';
    if (parsed.protocol !== 'ws:' && parsed.protocol !== 'wss:') {
      throw new Error(`Invalid relay URL protocol: ${url}`);
    }
    parsed.pathname = parsed.pathname.replace(/\/+/g, '/');
    if (parsed.pathname.endsWith('/')) parsed.pathname = parsed.pathname.slice(0, -1);
    if ((parsed.port === '80' && parsed.protocol === 'ws:') || (parsed.port === '443' && parsed.protocol === 'wss:')) {
      parsed.port = '';
    }
    parsed.searchParams.sort();
    parsed.hash = '';
    return parsed.toString();
  } catch {
    throw new Error(`Invalid URL: ${url}`);
  }
}

export interface RelayAuthEventTemplate {
  kind: number;
  created_at: number;
  tags: string[][];
  content: string;
}

export interface RelayConnectionOptions {
  verifyEvent?: (event: NostrEvent) => boolean;
  websocketImplementation?: typeof WebSocket;
  publishTimeout?: number;
  shouldProcessMessage?: (data: string) => boolean;
  onnotice?: (message: string) => void;
  onauth?: (challenge: string) => void;
  onclose?: () => void;
}

export interface RelayOpenSubscriptionOptions<TRelay = unknown> {
  id?: string;
  /** Wire filters to send in a `REQ` frame. Omit for non-REQ control subscriptions (e.g. NIP-77). */
  wireFilters?: readonly NostrFilter[];
  /** Filters to match inbound events against. Defaults to `wireFilters` unless `skipFilterMatching` is true. */
  matchFilters?: readonly NostrFilter[];
  /** Skip per-subscription filter matching when the caller performs indexed batch matching. */
  skipFilterMatching?: boolean;
  /** Send `["CLOSE", id]` on client-initiated close. Defaults to `true` when `wireFilters` is provided. */
  sendClose?: boolean;
  /** Pre-parse raw EVENT gate invoked before `JSON.parse`. */
  shouldProcessRaw?: (header: RawEventFrameHeader, rawJson: string) => boolean;
  /** Optional seen-ID short-circuit invoked before `JSON.parse`. */
  alreadyHaveEvent?: (id: string) => boolean;
  /** Optional per-event observer invoked when an event ID arrives on this relay. */
  receivedEvent?: (relay: TRelay, id: string) => void;
  /** Optional per-subscription verifier override. */
  verifyEvent?: (event: NostrEvent) => boolean;
  onevent?: (event: NostrEvent) => void;
  oneose?: () => void;
  onclose?: (reason: string, rateLimit?: RelayRateLimitError) => void;
  oncustom?: (frame: unknown[]) => void;
}

export interface RelaySubscription {
  readonly id: string;
  readonly closed: boolean;
  onclose?: (reason: string, rateLimit?: RelayRateLimitError) => void;
  oncustom?: (frame: unknown[]) => void;
  close(reason?: string): void;
}

/** Detach callbacks and close a WebSocket without letting Node `ws` emit uncaught pre-open errors. */
export function closeSocketSilently(ws: WebSocket | undefined): void {
  if (!ws) return;
  ws.onopen = null;
  ws.onmessage = null;
  ws.onclose = null;
  ws.onerror = () => {};
  try { ws.close(); } catch { /* ignore */ }
}

export function createAuthTemplate(relayUrl: string, challenge: string): RelayAuthEventTemplate {
  return {
    kind: 22242,
    created_at: Math.floor(Date.now() / 1000),
    tags: [
      ['relay', relayUrl],
      ['challenge', challenge],
    ],
    content: '',
  };
}

export function abortErrorFromSignal(signal: AbortSignal): Error {
  return signal.reason instanceof Error ? signal.reason : new Error('connection aborted');
}

/** Isolate one caller's timeout and AbortSignal around a shared handshake promise. */
export function awaitSharedConnect(
  url: string,
  handshake: Promise<void>,
  options: { timeoutMs?: number; abort?: AbortSignal },
  onRelease: (callerError?: Error) => void,
): Promise<void> {
  const { timeoutMs, abort: abortSignal } = options;
  return new Promise<void>((resolve, reject) => {
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const release = (callerError?: Error): void => {
      if (settled) return;
      settled = true;
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
      abortSignal?.removeEventListener('abort', onAbort);
      onRelease(callerError);
    };

    const onAbort = (): void => {
      const error = abortErrorFromSignal(abortSignal!);
      release(error);
      reject(error);
    };

    abortSignal?.addEventListener('abort', onAbort, { once: true });
    if (timeoutMs !== undefined && Number.isFinite(timeoutMs) && timeoutMs > 0) {
      timer = setTimeout(() => {
        const error = new Error(`connection to ${url} timed out`);
        release(error);
        reject(error);
      }, timeoutMs);
    }

    handshake.then(
      () => {
        release();
        resolve();
      },
      (error: unknown) => {
        release();
        reject(error instanceof Error ? error : new Error(String(error)));
      },
    );
  });
}
