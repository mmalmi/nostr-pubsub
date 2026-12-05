import type { Event, VerifiedEvent } from 'nostr-tools/core';
import { verifiedSymbol, verifyEvent as verifyEventWithJs } from 'nostr-tools/pure';
import { decodeNostrVerifyWasmBytes } from './verify-wasm-bytes.js';
import {
  MAX_NOSTR_VERIFY_BATCH_CHUNK_EVENTS,
  MAX_NOSTR_VERIFY_EVENT_BYTES,
  parseAndSerializeEvent,
  utf8Encoder,
  WasmVerifyRuntime,
  type ParsedVerifyEvent,
  type PendingVerifyItem,
} from './verify-wasm-runtime.js';

export { MAX_NOSTR_VERIFY_BATCH_CHUNK_EVENTS, MAX_NOSTR_VERIFY_EVENT_BYTES };

const DEFAULT_YIELD_MS = 8;
const FALLBACK_YIELD_MS = 4;

export interface VerifyEventsBatchOptions {
  signal?: AbortSignal;
  /** Wait for async WASM warmup before verifying the batch (default `true`). */
  awaitWarmup?: boolean;
  /** Yield to the task queue after this many ms of batch work (0 disables yielding). */
  yieldMs?: number;
}

export interface CreateNostrVerifierOptions {
  /** Override async WASM instantiation for testing or custom loading. */
  instantiateWasm?: () => Promise<WebAssembly.Instance | null>;
  /** Override JS fallback verifier for differential or failure testing. */
  jsFallback?: (event: Event) => boolean;
  /** Override explicit maximum serialized UTF-8 byte length per event. */
  maxEventBytes?: number;
}

export interface NostrVerifier {
  verifyEvent(event: Event): event is VerifiedEvent;
  verifyEventsBatch(events: readonly Event[], options?: Readonly<VerifyEventsBatchOptions>): Promise<boolean[]>;
  verifyEventsBatchSync(events: readonly Event[]): boolean[];
  warmup(): Promise<boolean>;
  isWasmReady(): boolean;
}

function nowMs(): number {
  return typeof performance === 'object' && typeof performance.now === 'function'
    ? performance.now()
    : Date.now();
}

function cacheVerifiedSymbol(event: object, valid: boolean): void {
  if (!Object.isExtensible(event)) return;
  try {
    (event as Record<symbol, unknown>)[verifiedSymbol] = valid;
  } catch {
    // Ignore frozen or proxy objects that forbid symbol assignment.
  }
}

function readCachedSymbol(event: unknown): boolean | undefined {
  if (event === null || typeof event !== 'object') return undefined;
  const cached = (event as Record<symbol, unknown>)[verifiedSymbol];
  return typeof cached === 'boolean' ? cached : undefined;
}

function abortError(signal: AbortSignal): DOMException {
  return new DOMException(
    typeof signal.reason === 'string' ? signal.reason : 'Nostr event verification cancelled',
    'AbortError',
  );
}

function yieldToQueue(): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, 0);
  });
}

async function defaultInstantiateWasm(): Promise<WebAssembly.Instance | null> {
  if (typeof WebAssembly === 'undefined' || typeof WebAssembly.instantiate !== 'function') {
    return null;
  }
  const bytes = decodeNostrVerifyWasmBytes();
  const result = await WebAssembly.instantiate(bytes as BufferSource, {});
  return result.instance;
}

function collectPendingItems(
  events: readonly Event[],
  out: boolean[],
  maxEventBytes: number,
): PendingVerifyItem[] {
  const pending: PendingVerifyItem[] = [];
  for (let i = 0; i < events.length; i += 1) {
    const event = events[i];
    if (event === null || typeof event !== 'object') continue;
    const cached = readCachedSymbol(event);
    if (cached !== undefined) {
      out[i] = cached;
      continue;
    }
    const parsed = parseAndSerializeEvent(event, maxEventBytes);
    if (parsed === null) {
      cacheVerifiedSymbol(event, false);
      continue;
    }
    pending.push({ index: i, parsed });
  }
  return pending;
}

export function createNostrVerifier(options: CreateNostrVerifierOptions = {}): NostrVerifier {
  const instantiateWasm = options.instantiateWasm ?? defaultInstantiateWasm;
  const jsFallback = options.jsFallback ?? verifyEventWithJs;
  const maxEventBytes = options.maxEventBytes ?? MAX_NOSTR_VERIFY_EVENT_BYTES;
  if (!Number.isSafeInteger(maxEventBytes) || maxEventBytes < 1024) {
    throw new RangeError('maxEventBytes must be a safe integer >= 1024');
  }

  let runtime: WasmVerifyRuntime | null | undefined;
  let warmupPromise: Promise<boolean> | null = null;

  const warmup = (): Promise<boolean> => {
    if (runtime !== undefined) {
      return Promise.resolve(runtime !== null);
    }
    warmupPromise ??= instantiateWasm().then(
      (instance) => {
        if (!instance) {
          runtime = null;
          return false;
        }
        try {
          runtime = new WasmVerifyRuntime(instance, maxEventBytes);
          return true;
        } catch {
          runtime = null;
          return false;
        }
      },
      () => {
        runtime = null;
        return false;
      },
    );
    return warmupPromise;
  };

  const verifyWithJsSafe = (parsed: ParsedVerifyEvent): boolean => {
    if (
      parsed.serialized.length * 3 > maxEventBytes
      && utf8Encoder.encode(parsed.serialized).byteLength > maxEventBytes
    ) {
      return false;
    }
    try {
      return jsFallback({
        id: parsed.id,
        pubkey: parsed.pubkey,
        created_at: parsed.createdAt,
        kind: parsed.kind,
        tags: parsed.tags,
        content: parsed.content,
        sig: parsed.sig,
      });
    } catch {
      return false;
    }
  };

  const verifyEvent = (event: Event): event is VerifiedEvent => {
    if (event === null || typeof event !== 'object') return false;
    const cached = readCachedSymbol(event);
    if (cached !== undefined) return cached;

    if (runtime === undefined) {
      void warmup();
    }
    const parsed = parseAndSerializeEvent(event, maxEventBytes);
    const valid = parsed !== null && (runtime ? runtime.verifySingle(parsed) : verifyWithJsSafe(parsed));
    cacheVerifiedSymbol(event, valid);
    return valid;
  };

  const verifyEventsBatchSync = (events: readonly Event[]): boolean[] => {
    if (!Array.isArray(events)) {
      throw new TypeError('verifyEventsBatchSync requires an event array');
    }
    if (events.length === 0) return [];
    if (runtime === undefined) {
      void warmup();
    }
    const out = new Array<boolean>(events.length).fill(false);
    const pending = collectPendingItems(events, out, maxEventBytes);
    if (runtime) {
      for (let offset = 0; offset < pending.length; ) {
        const processed = runtime.verifyChunk(pending.slice(offset, offset + runtime.maxBatchEvents), out);
        if (processed <= 0) {
          const item = pending[offset]!;
          out[item.index] = runtime.verifySingle(item.parsed);
          offset += 1;
        } else {
          offset += processed;
        }
      }
    } else {
      for (const item of pending) {
        out[item.index] = verifyWithJsSafe(item.parsed);
      }
    }
    for (const item of pending) {
      cacheVerifiedSymbol(events[item.index]!, out[item.index]!);
    }
    return out;
  };

  const verifyEventsBatch = async (
    events: readonly Event[],
    batchOptions: Readonly<VerifyEventsBatchOptions> = {},
  ): Promise<boolean[]> => {
    if (!Array.isArray(events)) {
      throw new TypeError('verifyEventsBatch requires an event array');
    }
    const signal = batchOptions.signal;
    if (signal?.aborted) throw abortError(signal);
    if (events.length === 0) return [];

    if (batchOptions.awaitWarmup !== false && runtime === undefined) {
      await warmup();
      if (signal?.aborted) throw abortError(signal);
    } else if (runtime === undefined) {
      void warmup();
    }

    const out = new Array<boolean>(events.length).fill(false);
    const pending = collectPendingItems(events, out, maxEventBytes);
    const yieldMs = batchOptions.yieldMs ?? (runtime ? DEFAULT_YIELD_MS : FALLBACK_YIELD_MS);
    let sliceStart = nowMs();

    if (runtime) {
      for (let offset = 0; offset < pending.length; ) {
        if (signal?.aborted) throw abortError(signal);
        if (yieldMs > 0 && offset > 0 && nowMs() - sliceStart >= yieldMs) {
          await yieldToQueue();
          if (signal?.aborted) throw abortError(signal);
          sliceStart = nowMs();
        }
        const chunk = pending.slice(offset, offset + runtime.maxBatchEvents);
        const processed = runtime.verifyChunk(chunk, out);
        if (processed <= 0) {
          const item = pending[offset]!;
          out[item.index] = runtime.verifySingle(item.parsed);
          offset += 1;
        } else {
          offset += processed;
        }
      }
    } else {
      for (let i = 0; i < pending.length; i += 1) {
        if (signal?.aborted) throw abortError(signal);
        if (yieldMs > 0 && i > 0 && nowMs() - sliceStart >= yieldMs) {
          await yieldToQueue();
          if (signal?.aborted) throw abortError(signal);
          sliceStart = nowMs();
        }
        const item = pending[i]!;
        out[item.index] = verifyWithJsSafe(item.parsed);
      }
    }

    for (const item of pending) {
      cacheVerifiedSymbol(events[item.index]!, out[item.index]!);
    }
    return out;
  };

  return {
    verifyEvent,
    verifyEventsBatch,
    verifyEventsBatchSync,
    warmup,
    isWasmReady: () => runtime !== undefined && runtime !== null,
  };
}

const defaultVerifier = createNostrVerifier();

export const verifyEvent = defaultVerifier.verifyEvent;
export const verifyEventsBatch = defaultVerifier.verifyEventsBatch;
export const verifyEventsBatchSync = defaultVerifier.verifyEventsBatchSync;
export const warmupVerifier = defaultVerifier.warmup;
export const isWasmVerifierReady = defaultVerifier.isWasmReady;
