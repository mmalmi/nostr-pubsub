import { RateLimitAwarePool, withPublishRateLimit } from './relay-rate-limit.js';
import type { SubCloser } from 'nostr-tools/abstract-pool';
import { verifyEvent } from './verify.js';
import { matchNostrFilter, subscriptionFiltersMatch } from './filter.js';
import { verifyNostrEvent, validateQueryOptions, type NostrEvent, type NostrEventVerifier, type NostrFilter, type NostrVerifiedEvent } from './types.js';
import type { NostrRuntimeOptions, RuntimeBeforeVerify, RuntimeQueryResult, RuntimeRelayStats, RuntimeTransientQueryOptions } from './runtime-types.js';
import { RuntimeReconciliation } from './runtime-reconciliation.js';
import { abortError, expired, selectStoredEvents } from './runtime-store.js';

type Scope = { relays?: readonly string[]; isolated?: boolean; transient?: boolean; beforeVerify?: RuntimeBeforeVerify };
type Entry = { isolated: boolean; transient: boolean; relays?: readonly string[]; filters: NostrFilter[]; beforeVerify?: RuntimeBeforeVerify; event: (event: NostrVerifiedEvent, relay: string) => void; state: (relay: string, complete: boolean, error?: string) => void; closed: boolean; batch?: Batch };
type Hooks = { onFiltered?: () => void; onVerificationFailure?: () => void };
type Link = { generation: number; close?: () => void; timer?: ReturnType<typeof setTimeout>; attempts: number; eosed: boolean; authenticating?: boolean; latest: Map<string, number> };
type Batch = { entries: Entry[]; links: Map<string, Link>; closed: boolean; reopenTimer?: ReturnType<typeof setTimeout> };
const MAX_TRANSIENT_RESULTS = 256;
const MAX_TIMER_MS = 2_147_483_647;
const utf8Encoder = new TextEncoder();

/** Batches OR filters without merging their fields, preserving recipient/author intersections. */
export class RuntimeRelays {
  private readonly pool: RateLimitAwarePool;
  private readonly verifier: NostrEventVerifier;
  private readonly reconciliation?: RuntimeReconciliation;
  private relays: string[];
  private readonly batches = new Set<Batch>();
  private readonly transientQueries = new Set<() => void>();
  private pending: Entry[] = [];
  private timer?: ReturnType<typeof setTimeout>;
  private stopped = false;
  private serial = 0;
  private readonly maxFilters: number;
  private readonly maxBytes: number;
  constructor(private readonly options: NostrRuntimeOptions, verifier?: NostrEventVerifier, private readonly hooks: Hooks = {}) {
    if (options.reconciliation && options.store) this.reconciliation = new RuntimeReconciliation(options.reconciliation, options.store);
    this.verifier = verifier ?? boundedVerifier(options.verifyEvent ?? verifyEvent);
    this.relays = normalizeRelays(options.relays ?? []);
    this.maxFilters = positive(options.maxFiltersPerBatch, 20);
    this.maxBytes = positive(options.maxFilterBytesPerBatch, 32768);
    this.pool = new RateLimitAwarePool({
      maxWaitForConnection: options.historyTimeoutMs ?? 3000,
      websocketImplementation: options.websocketImplementation,
      // Defer cryptographic verification until after per-subscription filter & beforeVerify checks.
      verifyEvent: isRawEventShape,
      // Own reconnect so replay overlaps the last timestamp instead of skipping its second.
      enableReconnect: false,
      // Authenticate explicitly below. nostr-tools' fire-and-forget automatic
      // AUTH can reject without a handler when a short-lived scope closes.
    });
  }
  urls(): readonly string[] { return this.relays; }
  stats(): RuntimeRelayStats[] {
    const statuses = this.pool.listConnectionStatus();
    return this.relays.map((url) => ({ url, connected: statuses.get(url) ?? false }));
  }
  count(): number { return [...this.batches].reduce((total, batch) => total + batch.links.size, 0); }
  transientCount(): number { return this.transientQueries.size; }
  async queryTransient(relay: string, filters: NostrFilter[], options: RuntimeTransientQueryOptions): Promise<RuntimeQueryResult> {
    validateQueryOptions(options);
    const beforeVerify = resolveBeforeVerify(options.beforeVerify, this.options.beforeVerify);
    if (options.signal?.aborted) throw abortError(options.signal.reason);
    if (filters.length === 0) throw new RangeError('Nostr queries require at least one filter');
    const limit = options.limit ?? MAX_TRANSIENT_RESULTS;
    if (limit < 1 || limit > MAX_TRANSIENT_RESULTS) throw new RangeError('Transient query limit must be between 1 and 256');
    const deadline = options.deadline ?? Date.now() + (this.options.historyTimeoutMs ?? 10_000);
    if (deadline <= Date.now()) return { events: [], complete: false, reason: 'timeout', sources: [] };
    const url = normalizeRelays([relay])[0]!;
    const boundedFilters = filters.map((filter) => {
      validateQueryOptions({ limit: filter.limit });
      return { ...filter, limit: Math.min(filter.limit ?? limit, limit) };
    });
    return new Promise((resolve, reject) => {
      const events = new Map<string, NostrEvent>();
      const onClose = (): void => finish('closed');
      const onAbort = (): void => {
        cleanup();
        reject(abortError(options.signal?.reason));
      };
      const cleanup = (): void => {
        subscription.close();
        clearTimeout(timer);
        this.transientQueries.delete(onClose);
        options.signal?.removeEventListener('abort', onAbort);
      };
      const finish = (reason: RuntimeQueryResult['reason'], error?: string): void => {
        cleanup();
        const complete = reason === 'eose';
        resolve({
          events: selectStoredEvents(events.values(), boundedFilters, { limit }),
          complete, reason, sources: [{ id: url, complete, ...(error && { error }) }],
        });
      };
      const subscription = this.subscribe(boundedFilters, (event) => {
        if (events.size < limit && !events.has(event.id) && !expired(event)) events.set(event.id, event);
      }, (_source, complete, error) => {
        finish(complete ? 'eose' : events.size ? 'closed' : 'unavailable', error);
      }, { relays: [url], isolated: true, transient: true, beforeVerify });
      const timer = setTimeout(() => finish('timeout'), Math.min(MAX_TIMER_MS, Math.max(0, deadline - Date.now())));
      this.transientQueries.add(onClose);
      options.signal?.addEventListener('abort', onAbort, { once: true });
    });
  }
  subscribe(filters: NostrFilter[], event: Entry['event'], state: Entry['state'], { relays, isolated = false, transient = false, beforeVerify }: Scope = {}): SubCloser {
    if (this.stopped) throw new Error('Nostr runtime is closed');
    if (filters.length > this.maxFilters || jsonBytes(filters) > this.maxBytes) throw new RangeError('Nostr subscription exceeds filter batch bounds');
    const entry: Entry = { isolated, transient, relays: relays === undefined ? undefined : normalizeRelays(relays), filters: structuredClone(filters), beforeVerify, event, state, closed: false };
    this.pending.push(entry);
    if (!this.timer) this.timer = setTimeout(() => this.flush(), this.options.batchWindowMs ?? 10);
    return { close: () => {
      if (entry.closed) return;
      entry.closed = true;
      const batch = entry.batch;
      if (!batch) return;
      if (batch.entries.every((entry) => entry.closed)) { this.closeBatch(batch); return; }
      // UI unsubscriptions arrive as separate worker tasks. Debounce teardown
      // within the batch window so mid-burst closes do not cause a REQ storm.
      if (batch.reopenTimer) clearTimeout(batch.reopenTimer);
      batch.reopenTimer = setTimeout(() => {
        batch.reopenTimer = undefined;
        if (!batch.closed) this.reopen(batch);
      }, this.options.batchWindowMs ?? 10);
    } };
  }
  setRelays(urls: readonly string[]): void {
    const next = normalizeRelays(urls);
    const removed = this.relays.filter((url) => !next.includes(url));
    this.relays = next;
    for (const batch of this.batches) if (batch.entries[0]?.relays === undefined) this.reopen(batch);
    const scoped = new Set([...this.batches].flatMap((batch) => [...(batch.entries[0]?.relays ?? [])]));
    this.pool.close(removed.filter((url) => !scoped.has(url)));
  }
  publishAttempts(event: NostrEvent, urls?: readonly string[]): Array<{ id: string; result: Promise<void> }> {
    return (urls === undefined ? this.relays : normalizeRelays(urls)).map((url) => ({
      id: url,
      result: this.publishOne(url, event),
    }));
  }
  private async publishOne(url: string, event: NostrEvent): Promise<void> {
    const timeout = this.options.publishTimeoutMs ?? 5000;
    const relay = await this.pool.ensureRelay(url, { connectionTimeout: timeout });
    relay.publishTimeout = timeout;
    const publish = () => withPublishRateLimit(this.pool, url, event.id, () => relay.publish(event));
    try { await publish(); }
    catch (error) {
      if (!errorText(error).startsWith('auth-required:') || !this.options.signAuthEvent) throw error;
      await authenticateRelay(relay, url, this.options.signAuthEvent, timeout);
      await publish();
    }
  }
  close(): void {
    this.stopped = true;
    for (const close of this.transientQueries) close();
    if (this.timer) clearTimeout(this.timer);
    this.pending = [];
    for (const batch of [...this.batches]) this.closeBatch(batch);
    this.reconciliation?.close();
    this.pool.destroy();
  }
  private flush(): void {
    this.timer = undefined;
    const entries = this.pending.filter((entry) => !entry.closed);
    this.pending = [];
    const groups = new Map<string, { entries: Entry[]; keys: Set<string>; bytes: number }>();
    for (const entry of entries) {
      if (entry.isolated) { this.startBatch([entry]); continue; }
      const scope = entry.relays === undefined ? '' : JSON.stringify([...entry.relays].sort());
      let group = groups.get(scope) ?? { entries: [], keys: new Set<string>(), bytes: 2 };
      const encoded = new Map(entry.filters.map((filter) => [filterKey(filter), jsonBytes(filter)]));
      let nextBytes = group.bytes, count = group.keys.size;
      for (const [key, size] of encoded) if (!group.keys.has(key)) { nextBytes += size + (count > 0 ? 1 : 0); count++; }
      if (group.entries.length && (count > this.maxFilters || nextBytes > this.maxBytes)) {
        this.startBatch(group.entries);
        group = { entries: [], keys: new Set(), bytes: 2 };
      }
      for (const [key, size] of encoded) if (!group.keys.has(key)) {
        group.bytes += size + (group.keys.size ? 1 : 0);
        group.keys.add(key);
      }
      group.entries.push(entry);
      groups.set(scope, group);
    }
    for (const group of groups.values()) this.startBatch(group.entries);
  }
  private startBatch(entries: Entry[]): void {
    const batch: Batch = { entries, links: new Map(), closed: false };
    for (const entry of entries) entry.batch = batch;
    this.batches.add(batch);
    this.reopen(batch);
  }
  private reopen(batch: Batch): void {
    if (batch.reopenTimer) clearTimeout(batch.reopenTimer);
    batch.reopenTimer = undefined;
    for (const link of batch.links.values()) this.closeLink(link);
    batch.links.clear();
    batch.entries = batch.entries.filter((entry) => !entry.closed);
    if (!batch.entries.length) { this.closeBatch(batch); return; }
    for (const url of batch.entries[0]!.relays ?? this.relays) {
      const link: Link = { generation: 0, attempts: 0, eosed: false, latest: new Map() };
      batch.links.set(url, link);
      void this.connect(batch, url, link);
    }
  }
  private async connect(batch: Batch, url: string, link: Link): Promise<void> {
    const generation = ++link.generation;
    const current = (): boolean => !this.stopped && !batch.closed && generation === link.generation;
    try {
      const relay = await this.pool.ensureRelay(url);
      if (!current()) return;
      const transient = batch.entries[0]!.transient;
      const original = uniqueFilters(batch.entries);
      const keys = original.map(filterKey);
      const filters = original.map((filter, index) => {
        const latest = link.latest.get(keys[index]!);
        return link.eosed && latest !== undefined
          ? { ...filter, since: Math.max(filter.since ?? 0, latest - 1) }
          : structuredClone(filter);
      });
      // prepareSubscription is public. Sending REQ ourselves avoids nostr-tools' timer
      // which labels a timeout as EOSE; only a relay's actual EOSE is complete here.
      const deliver = (raw: NostrEvent): void => {
        if (!current()) return;
        const targets: Entry[] = [];
        let matchedAnyFilter = false;
        let check: ((fn: RuntimeBeforeVerify) => boolean) | undefined;
        for (const entry of batch.entries) {
          if (entry.closed || !subscriptionFiltersMatch(entry.filters, raw)) continue;
          matchedAnyFilter = true;
          if (entry.beforeVerify && !(check ??= beforeVerifyChecker(raw, this.options.onError))(entry.beforeVerify)) continue;
          targets.push(entry);
        }
        if (!targets.length) {
          if (matchedAnyFilter) this.hooks.onFiltered?.();
          return;
        }
        let event: NostrVerifiedEvent;
        try { event = verifyNostrEvent(raw, this.verifier); }
        catch { this.hooks.onVerificationFailure?.(); return; }
        const nowSeconds = Math.floor(Date.now() / 1000);
        for (const [index, filter] of original.entries()) if (matchNostrFilter(filter, event)) {
          const key = keys[index]!;
          link.latest.set(key, Math.max(link.latest.get(key) ?? 0, Math.min(event.created_at, nowSeconds)));
        }
        for (const entry of targets) if (!entry.closed) entry.event(event, url);
      };
      const subscription = relay.prepareSubscription(filters, {
        id: `pubsub-${++this.serial}`,
        onevent: deliver,
        oneose: () => {
          if (!current()) return;
          link.eosed = true; link.attempts = 0; link.authenticating = false;
          for (const entry of batch.entries) if (!entry.closed) entry.state(url, true);
        },
        onclose: (reason) => {
          if (!current()) return;
          if (!transient && reason.startsWith('auth-required:') && this.options.signAuthEvent && !link.authenticating) {
            link.authenticating = true;
            // AUTH is initial setup, not a failed historical result. Keep the
            // caller's deadline active while awaiting its acknowledgment.
            void authenticateRelay(relay, url, this.options.signAuthEvent, this.options.publishTimeoutMs ?? 5000)
              .then(() => { if (current()) void this.connect(batch, url, link); })
              .catch(error => { if (current()) this.retry(batch, url, link, errorText(error)); });
          } else this.retry(batch, url, link, reason);
        },
      });
      relay.ongoingOperations++;
      relay.idleSince = undefined;
      link.close = () => { if (relay.openSubs.has(subscription.id)) subscription.close('Nostr runtime subscription closed'); };
      await relay.send(JSON.stringify(['REQ', subscription.id, ...filters]));
      if (current() && !transient && this.reconciliation) {
        const reconcilable = uniqueFilters(batch.entries.filter((entry) => !entry.closed && !entry.beforeVerify));
        if (reconcilable.length) {
          const stop = this.reconciliation.start(relay, reconcilable, deliver);
          const close = link.close;
          link.close = () => { stop(); close?.(); };
        }
      }
    } catch (error) { if (current()) this.retry(batch, url, link, errorText(error)); }
  }
  private retry(batch: Batch, url: string, link: Link, reason: string): void {
    this.closeLink(link);
    for (const entry of batch.entries) if (!entry.closed) entry.state(url, false, reason);
    if (batch.closed) return;
    const delay = Math.min(30000, (this.options.reconnectDelayMs ?? 500) * 2 ** Math.min(link.attempts++, 6));
    link.timer = setTimeout(() => { link.timer = undefined; link.authenticating = false; void this.connect(batch, url, link); }, delay);
  }
  private closeLink(link: Link): void {
    link.generation++;
    if (link.timer) clearTimeout(link.timer);
    link.timer = undefined;
    const close = link.close; link.close = undefined; close?.();
  }
  private closeBatch(batch: Batch): void {
    batch.closed = true;
    if (batch.reopenTimer) clearTimeout(batch.reopenTimer);
    batch.reopenTimer = undefined;
    for (const link of batch.links.values()) this.closeLink(link);
    batch.links.clear(); this.batches.delete(batch);
  }
}
function uniqueFilters(entries: Entry[]): NostrFilter[] {
  const filters = new Map<string, NostrFilter>();
  for (const entry of entries) if (!entry.closed) for (const filter of entry.filters) filters.set(filterKey(filter), filter);
  return [...filters.values()];
}
export function filterKey(filter: NostrFilter): string {
  return JSON.stringify(Object.fromEntries(Object.entries(filter).filter(([, value]) => value !== undefined).sort(([a], [b]) => a.localeCompare(b))));
}
function jsonBytes(value: unknown): number { return utf8Encoder.encode(JSON.stringify(value)).byteLength; }
function positive(value: number | undefined, fallback: number): number {
  const result = value ?? fallback;
  if (!Number.isSafeInteger(result) || result < 1) throw new RangeError('Invalid runtime bounds');
  return result;
}
function normalizeRelays(urls: readonly string[]): string[] {
  return [...new Set(urls.map((url) => {
    const parsed = new URL(url);
    if (parsed.protocol !== 'ws:' && parsed.protocol !== 'wss:') throw new Error('Nostr relay must use ws or wss');
    return parsed.toString();
  }))];
}
function errorText(error: unknown): string { return error instanceof Error ? error.message : String(error); }

type RelayConnection = Awaited<ReturnType<RateLimitAwarePool['ensureRelay']>>;

async function authenticateRelay(
  relay: RelayConnection,
  url: string,
  signAuthEvent: NonNullable<NostrRuntimeOptions['signAuthEvent']>,
  timeoutMs: number,
): Promise<void> {
  const internal = relay as unknown as { challenge?: unknown; authPromise?: Promise<string> };
  if (typeof internal.challenge !== 'string' || !internal.challenge) throw new Error('Relay sent an invalid AUTH challenge');
  relay.publishTimeout = timeoutMs;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let rejectAttempt!: (error: unknown) => void;
  const aborted = new Promise<never>((_resolve, reject) => { rejectAttempt = reject; });
  try {
    await Promise.race([
      relay.auth(async (template) => {
        try { return verifyNostrEvent(await signAuthEvent(url, template)); }
        catch (error) { rejectAttempt(error); throw error; }
      }),
      aborted,
      new Promise<never>((_resolve, reject) => { timer = setTimeout(() => reject(new Error('auth timed out')), timeoutMs); }),
    ]);
  } catch (error) {
    internal.authPromise = undefined;
    throw error;
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

/** Bound duplicate verification work without trusting event IDs or public verified markers. */
export function boundedVerifier(verify: (event: NostrEvent) => boolean): (event: NostrEvent) => boolean {
  const known = new Map<string, string>();
  let retainedBytes = 0;
  return (event) => {
    const key = JSON.stringify([event.id, event.pubkey, event.sig, event.kind, event.created_at, event.tags, event.content]);
    if (known.get(event.id) === key) { known.delete(event.id); known.set(event.id, key); return true; }
    if (!verify(event)) return false;
    const previous = known.get(event.id);
    if (previous) retainedBytes -= previous.length * 2;
    known.delete(event.id); known.set(event.id, key); retainedBytes += key.length * 2;
    while (known.size > 2048 || retainedBytes > 8 * 1024 * 1024) {
      const id = known.keys().next().value!;
      retainedBytes -= known.get(id)!.length * 2; known.delete(id);
    }
    return true;
  };
}

export function resolveBeforeVerify(
  override: RuntimeBeforeVerify | null | undefined,
  fallback: RuntimeBeforeVerify | undefined,
): RuntimeBeforeVerify | undefined {
  if (override === null) return undefined;
  const candidate = override ?? fallback;
  if (candidate !== undefined && typeof candidate !== 'function') {
    throw new TypeError('beforeVerify must be a function, null, or undefined');
  }
  return candidate;
}

export function allowBeforeVerify(
  predicate: RuntimeBeforeVerify,
  event: NostrEvent,
  onError?: (error: Error) => void,
): boolean {
  try { return Boolean(predicate(event)); }
  catch (error) {
    try { onError?.(error instanceof Error ? error : new Error(String(error))); }
    catch { /* consumer errors do not stop network processing */ }
    return false;
  }
}

export function beforeVerifyChecker(
  event: NostrEvent,
  onError?: (error: Error) => void,
): (predicate: RuntimeBeforeVerify) => boolean {
  let firstFn: RuntimeBeforeVerify | undefined;
  let firstOk = false;
  let extra: Map<RuntimeBeforeVerify, boolean> | undefined;
  return (predicate) => {
    if (predicate === firstFn) return firstOk;
    if (extra?.has(predicate)) return extra.get(predicate)!;
    const ok = allowBeforeVerify(predicate, event, onError);
    if (firstFn === undefined) { firstFn = predicate; firstOk = ok; }
    else (extra ??= new Map([[firstFn, firstOk]])).set(predicate, ok);
    return ok;
  };
}

function isRawEventShape(event: unknown): event is NostrVerifiedEvent {
  if (event === null || typeof event !== 'object') return false;
  const candidate = event as Record<string, unknown>;
  if (
    typeof candidate.id !== 'string' || candidate.id.length !== 64
    || typeof candidate.pubkey !== 'string' || candidate.pubkey.length !== 64
    || typeof candidate.sig !== 'string' || candidate.sig.length !== 128
    || typeof candidate.content !== 'string'
    || !Number.isSafeInteger(candidate.created_at) || (candidate.created_at as number) < 0
    || !Number.isSafeInteger(candidate.kind) || (candidate.kind as number) < 0 || (candidate.kind as number) > 65_535
    || !Array.isArray(candidate.tags)
  ) return false;
  const tags = candidate.tags as unknown[];
  for (let i = 0; i < tags.length; i++) if (!Array.isArray(tags[i])) return false;
  return true;
}
