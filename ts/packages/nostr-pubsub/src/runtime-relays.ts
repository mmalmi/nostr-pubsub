import type { RelayConnection } from './relay-connection.js';
import { RelayPool, type SubCloser } from './relay-pool.js';
import { verifyEvent } from './verify.js';
import { matchCompiledFilter, matchCompiledFilterHeader } from './filter.js';
import { isRawEventShape, predicateChecker, resolvePredicate, type RawEventFrameHeader } from './raw-event-filter.js';
import { verifyNostrEvent, validateQueryOptions, type NostrEvent, type NostrEventVerifier, type NostrFilter, type NostrVerifiedEvent } from './types.js';
import type { NostrRuntimeOptions, RuntimeBeforeParse, RuntimeBeforeVerify, RuntimeQueryResult, RuntimeRelayBackoffState, RuntimeRelayStats, RuntimeTransientQueryOptions } from './runtime-types.js';
import { RuntimeReconciliation } from './runtime-reconciliation.js';
import { abortError, expired, selectStoredEvents } from './runtime-store.js';
import { boundedVerifier } from './runtime-verifier.js';
import {
  authenticateRelay, buildBatchPlan, canAdvanceSinceCursor, clearChangedRelayBackoff, errorText, filterKey,
  jsonBytes, normalizeRelays, positive, recordRelayConnectionBackoff, recordRelayReadLimit, sameStringArray, uniqueFilters, type BatchPlan,
} from './runtime-relay-batch.js';

export { boundedVerifier, filterKey };

type Scope = {
  relays?: readonly string[];
  isolated?: boolean;
  transient?: boolean;
  beforeParse?: RuntimeBeforeParse;
  beforeVerify?: RuntimeBeforeVerify;
  hasSeen?: (id: string, relay: string) => boolean;
};
type Entry = {
  isolated: boolean;
  transient: boolean;
  relays?: readonly string[];
  filters: NostrFilter[];
  beforeParse?: RuntimeBeforeParse;
  beforeVerify?: RuntimeBeforeVerify;
  hasSeen?: (id: string, relay: string) => boolean;
  event: (event: NostrVerifiedEvent, relay: string) => void;
  state: (relay: string, complete: boolean, error?: string) => void;
  closed: boolean;
  batch?: Batch;
};
type Hooks = { onFiltered?: () => void; onVerificationFailure?: () => void; onDuplicate?: () => void };
type Link = {
  generation: number;
  close?: () => void;
  timer?: ReturnType<typeof setTimeout>;
  attempts: number;
  eosed: boolean;
  authenticating?: boolean;
  needsNarrowing?: boolean;
  latest: Map<string, number>;
};
type Batch = {
  entries: Entry[];
  links: Map<string, Link>;
  plan?: BatchPlan<Entry>;
  closed: boolean;
  reopenTimer?: ReturnType<typeof setTimeout>;
};
const MAX_TRANSIENT_RESULTS = 256;
const MAX_TIMER_MS = 2_147_483_647;

/** Batches OR filters without merging their fields, preserving recipient/author intersections. */
export class RuntimeRelays {
  private readonly pool: RelayPool;
  private readonly verifier: NostrEventVerifier;
  private readonly reconciliation?: RuntimeReconciliation;
  private relays: string[];
  private readonly batches = new Set<Batch>();
  private readonly transientQueries = new Set<() => void>();
  private readonly relayBackoff: Map<string, RuntimeRelayBackoffState>;
  private readonly ownsRelayBackoff: boolean;
  private readonly maxReconnectDelayMs: number;
  private pending: Entry[] = [];
  private timer?: ReturnType<typeof setTimeout>;
  private stopped = false;
  private serial = 0;
  private readonly maxFilters: number;
  private readonly maxBytes: number;
  private readonly transientIdleMs: number;
  constructor(private readonly options: NostrRuntimeOptions, verifier?: NostrEventVerifier, private readonly hooks: Hooks = {}) {
    if (options.reconciliation && options.store) this.reconciliation = new RuntimeReconciliation(options.reconciliation, options.store);
    this.verifier = verifier ?? boundedVerifier(options.verifyEvent ?? verifyEvent);
    this.relays = normalizeRelays(options.relays ?? []);
    this.relayBackoff = options.relayBackoff ?? new Map();
    this.ownsRelayBackoff = options.relayBackoff === undefined;
    this.maxReconnectDelayMs = positive(options.maxReconnectDelayMs, 60_000);
    this.maxFilters = positive(options.maxFiltersPerBatch, 20);
    this.maxBytes = positive(options.maxFilterBytesPerBatch, 32768);
    this.transientIdleMs = Math.max(0, Math.floor(options.transientIdleTimeoutMs ?? 30_000));
    this.pool = new RelayPool({
      maxWaitForConnection: options.historyTimeoutMs ?? 3000,
      websocketImplementation: options.websocketImplementation,
      // Defer cryptographic verification until after compiled filter & pre-verify checks.
      verifyEvent: isRawEventShape,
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
    const beforeParse = resolvePredicate(options.beforeParse, this.options.beforeParse, 'beforeParse');
    const beforeVerify = resolvePredicate(options.beforeVerify, this.options.beforeVerify, 'beforeVerify');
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
        this.scheduleIdleClose(url);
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
        if (events.size < limit && !events.has(event.id) && !expired(event)) {
          events.set(event.id, event);
          options.onEvent?.(event);
        }
      }, (_source, complete, error) => {
        finish(complete ? 'eose' : events.size ? 'closed' : 'unavailable', error);
      }, { relays: [url], isolated: true, transient: true, beforeParse, beforeVerify });
      const timer = setTimeout(() => finish('timeout'), Math.min(MAX_TIMER_MS, Math.max(0, deadline - Date.now())));
      this.transientQueries.add(onClose);
      options.signal?.addEventListener('abort', onAbort, { once: true });
    });
  }
  subscribe(filters: NostrFilter[], event: Entry['event'], state: Entry['state'], { relays, isolated = false, transient = false, beforeParse, beforeVerify, hasSeen }: Scope = {}): SubCloser {
    if (this.stopped) throw new Error('Nostr runtime is closed');
    if (filters.length > this.maxFilters || jsonBytes(filters) > this.maxBytes) throw new RangeError('Nostr subscription exceeds filter batch bounds');
    const entry: Entry = {
      isolated, transient,
      relays: relays === undefined ? undefined : normalizeRelays(relays),
      filters: structuredClone(filters),
      beforeParse, beforeVerify, hasSeen, event, state, closed: false,
    };
    this.pending.push(entry);
    if (!this.timer) this.timer = setTimeout(() => this.flush(), this.options.batchWindowMs ?? 10);
    return { close: () => {
      if (entry.closed) return;
      entry.closed = true;
      const batch = entry.batch;
      if (!batch) return;
      if (batch.entries.every((item) => item.closed)) { this.closeBatch(batch); return; }
      this.scheduleReopen(batch);
    } };
  }
  setRelays(urls: readonly string[]): void {
    const previous = this.relays;
    const next = normalizeRelays(urls);
    const removed = previous.filter((url) => !next.includes(url));
    this.relays = next;
    for (const url of next) this.pool.cancelIdleClose(url);
    clearChangedRelayBackoff(this.relayBackoff, previous, next);
    for (const batch of this.batches) if (batch.entries[0]?.relays === undefined) this.reopen(batch, true);
    const scoped = new Set([...this.batches].flatMap((batch) => [...(batch.entries[0]?.relays ?? [])]));
    this.pool.close(removed.filter((url) => !scoped.has(url)));
  }
  publishAttempts(event: NostrEvent, urls?: readonly string[]): Array<{ id: string; result: Promise<void> }> {
    return (urls === undefined ? this.relays : normalizeRelays(urls)).map((url) => ({
      id: url,
      result: this.publishOne(url, event),
    }));
  }
  private connected(url: string): void {
    if (!this.relayBackoff.get(url)?.readLimited) this.relayBackoff.delete(url);
  }
  private async publishOne(url: string, event: NostrEvent): Promise<void> {
    const backoff = this.relayBackoff.get(url);
    if (backoff && !backoff.readLimited && Date.now() < backoff.nextRetryAt) throw new Error(backoff.reason);
    const timeout = this.options.publishTimeoutMs ?? 5000;
    try {
      const relay = await this.pool.ensureRelay(url, { connectionTimeout: timeout });
      this.connected(url);
      try { await relay.publish(event, timeout); }
      catch (error) {
        if (!errorText(error).startsWith('auth-required:') || !this.options.signAuthEvent) throw error;
        await authenticateRelay(relay, url, this.options.signAuthEvent, timeout);
        await relay.publish(event, timeout);
      }
    } catch (error) {
      if (!this.pool.listConnectionStatus().get(url)) recordRelayConnectionBackoff(this.relayBackoff, url, errorText(error), this.options.reconnectDelayMs ?? 500, this.maxReconnectDelayMs);
      throw error;
    } finally { this.scheduleIdleClose(url); }
  }
  close(): void {
    this.stopped = true;
    for (const close of this.transientQueries) close();
    if (this.timer) clearTimeout(this.timer);
    this.pending = [];
    for (const batch of [...this.batches]) this.closeBatch(batch);
    if (this.ownsRelayBackoff) this.relayBackoff.clear();
    this.reconciliation?.close();
    this.pool.destroy();
  }
  private usesRelay(url: string): boolean {
    for (const entry of this.pending) {
      if (!entry.closed && (entry.relays === undefined ? this.relays.includes(url) : entry.relays.includes(url))) return true;
    }
    for (const batch of this.batches) {
      if (!batch.closed && batch.links.has(url)) return true;
    }
    return false;
  }
  private scheduleIdleClose(url: string): void {
    if (this.stopped || this.relays.includes(url) || this.usesRelay(url)) return;
    this.pool.scheduleIdleClose(url, this.transientIdleMs, () => !this.stopped && !this.relays.includes(url) && !this.usesRelay(url));
  }
  private scheduleReopen(batch: Batch): void {
    // UI unsubscriptions arrive as separate worker tasks. Debounce teardown
    // within the batch window so mid-burst closes do not cause a REQ storm.
    if (batch.reopenTimer) clearTimeout(batch.reopenTimer);
    batch.reopenTimer = setTimeout(() => {
      batch.reopenTimer = undefined;
      if (!batch.closed) this.reopen(batch, false);
    }, this.options.batchWindowMs ?? 10);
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
    this.reopen(batch, true);
  }
  private reopen(batch: Batch, forceRelays: boolean): void {
    if (batch.reopenTimer) clearTimeout(batch.reopenTimer);
    batch.reopenTimer = undefined;
    batch.entries = batch.entries.filter((entry) => !entry.closed);
    if (!batch.entries.length) { this.closeBatch(batch); return; }

    const nextPlan = buildBatchPlan(batch.entries);
    const sameKeys = batch.plan !== undefined && sameStringArray(batch.plan.keys, nextPlan.keys);
    const targetUrls = batch.entries[0]!.relays ?? this.relays;
    const targetSet = new Set(targetUrls);
    const sameRelays = targetUrls.length === batch.links.size && targetUrls.every((url) => batch.links.has(url));
    batch.plan = nextPlan;

    if (!forceRelays && sameKeys && sameRelays) return;

    for (const [url, link] of [...batch.links]) {
      if (!targetSet.has(url)) {
        this.closeLink(link);
        batch.links.delete(url);
      }
    }
    for (const url of targetUrls) {
      const existing = batch.links.get(url);
      if (existing) {
        if (!forceRelays && !existing.eosed) {
          // Avoid cancelling an in-flight historical REQ mid-stream; narrow once after EOSE.
          existing.needsNarrowing = true;
          continue;
        }
        this.closeLink(existing);
        existing.needsNarrowing = false;
        void this.connect(batch, url, existing);
      } else {
        const link: Link = { generation: 0, attempts: 0, eosed: false, latest: new Map() };
        batch.links.set(url, link);
        void this.connect(batch, url, link);
      }
    }
  }
  private async connect(batch: Batch, url: string, link: Link): Promise<void> {
    const generation = ++link.generation;
    const current = (): boolean => !this.stopped && !batch.closed && generation === link.generation;
    const transient = batch.entries[0]?.transient === true;
    const backoff = this.relayBackoff.get(url);
    if (backoff && Date.now() < backoff.nextRetryAt) {
      for (const entry of batch.entries) if (!entry.closed) entry.state(url, false, backoff.reason);
      if (!transient && current()) {
        link.timer = setTimeout(() => {
          link.timer = undefined;
          link.authenticating = false;
          if (current()) void this.connect(batch, url, link);
        }, Math.max(1, backoff.nextRetryAt - Date.now()));
      }
      return;
    }
    try {
      const relay = await this.pool.ensureRelay(url);
      this.connected(url);
      if (!current()) return;
      const initialPlan = batch.plan ?? buildBatchPlan(batch.entries);
      if (!initialPlan.original.length) return;
      const filters = initialPlan.original.map((filter, index) => {
        const latest = link.latest.get(initialPlan.keys[index]!);
        return link.eosed && latest !== undefined && canAdvanceSinceCursor(filter)
          ? { ...filter, since: Math.max(filter.since ?? 0, latest - 1) }
          : filter;
      });
      const subId = `pubsub-${++this.serial}`;
      let lastRawCheck: { id: string; pubkey: string; kind: number; created_at: number; check: (fn: RuntimeBeforeParse) => boolean } | undefined;
      const alreadyHave = (id: string): boolean => {
        if (!current()) return true;
        let anyActive = false;
        for (let i = 0; i < batch.entries.length; i++) {
          const entry = batch.entries[i]!;
          if (entry.closed) continue;
          anyActive = true;
          if (!entry.hasSeen || !entry.hasSeen(id, url)) return false;
        }
        if (anyActive) this.hooks.onDuplicate?.();
        return anyActive;
      };
      const rawGate = (header: RawEventFrameHeader, rawJson: string): boolean => {
        if (!current()) return false;
        const plan = batch.plan ?? initialPlan;
        const indices = plan.batchIndex ? plan.batchIndex.candidatesForHeader(header) : plan.allIndices;
        let matchedAnyHeader = false;
        let check: ((fn: RuntimeBeforeParse) => boolean) | undefined;
        for (const idx of indices) {
          if (!matchCompiledFilterHeader(plan.compiled[idx]!, header)) continue;
          const filterOwners = plan.owners[idx]!;
          for (let j = 0; j < filterOwners.length; j++) {
            const entry = filterOwners[j]!;
            if (entry.closed) continue;
            matchedAnyHeader = true;
            const fn = entry.beforeParse;
            if (!fn) {
              lastRawCheck = check ? { id: header.id, pubkey: header.pubkey, kind: header.kind, created_at: header.created_at, check } : undefined;
              return true;
            }
            if ((check ??= predicateChecker(header, this.options.onError, rawJson))(fn)) {
              lastRawCheck = { id: header.id, pubkey: header.pubkey, kind: header.kind, created_at: header.created_at, check };
              return true;
            }
          }
        }
        lastRawCheck = undefined;
        if (matchedAnyHeader) this.hooks.onFiltered?.();
        return false;
      };
      // Open the subscription directly on RelayConnection: alreadyHave skips seen verified IDs
      // and rawGate filters frames before JSON.parse; deliver owns compiled matching + verification.
      const deliver = (raw: NostrEvent): void => {
        if (!current()) return;
        const plan = batch.plan ?? initialPlan;
        const prevRaw = lastRawCheck;
        lastRawCheck = undefined;
        let parseCheck: ((fn: RuntimeBeforeParse) => boolean) | undefined =
          prevRaw && prevRaw.id === raw.id && prevRaw.pubkey === raw.pubkey && prevRaw.kind === raw.kind && prevRaw.created_at === raw.created_at
            ? prevRaw.check
            : undefined;
        let verifyCheck: ((fn: RuntimeBeforeVerify) => boolean) | undefined;
        const indices = plan.batchIndex ? plan.batchIndex.candidates(raw) : plan.allIndices;
        const matchedFilters: number[] = [];
        const targets: Entry[] = [];
        let seenTarget: Entry | undefined;
        let targetSet: Set<Entry> | undefined;
        let matchedAnyFilter = false;
        for (const idx of indices) {
          if (!matchCompiledFilter(plan.compiled[idx]!, raw)) continue;
          matchedFilters.push(idx);
          const filterOwners = plan.owners[idx]!;
          for (let j = 0; j < filterOwners.length; j++) {
            const entry = filterOwners[j]!;
            if (entry.closed || entry === seenTarget || targetSet?.has(entry)) continue;
            matchedAnyFilter = true;
            if (entry.beforeParse && !(parseCheck ??= predicateChecker(raw, this.options.onError))(entry.beforeParse)) continue;
            if (entry.beforeVerify && !(verifyCheck ??= predicateChecker(raw, this.options.onError))(entry.beforeVerify)) continue;
            if (seenTarget === undefined) seenTarget = entry;
            else if (targetSet === undefined) targetSet = new Set([seenTarget, entry]);
            else targetSet.add(entry);
            targets.push(entry);
          }
        }
        if (!targets.length) {
          if (matchedAnyFilter) this.hooks.onFiltered?.();
          return;
        }
        let event: NostrVerifiedEvent;
        try { event = verifyNostrEvent(raw, this.verifier); }
        catch { this.hooks.onVerificationFailure?.(); return; }
        const nowSeconds = Math.floor(Date.now() / 1000);
        for (let i = 0; i < matchedFilters.length; i++) {
          const key = plan.keys[matchedFilters[i]!]!;
          link.latest.set(key, Math.max(link.latest.get(key) ?? 0, Math.min(event.created_at, nowSeconds)));
        }
        for (let i = 0; i < targets.length; i++) if (!targets[i]!.closed) targets[i]!.event(event, url);
      };
      const subscription = relay.openSubscription({
        id: subId,
        wireFilters: filters,
        skipFilterMatching: true,
        alreadyHaveEvent: alreadyHave,
        shouldProcessRaw: rawGate,
        onevent: deliver,
        oneose: () => {
          if (!current()) return;
          link.eosed = true; link.attempts = 0; link.authenticating = false;
          if (Date.now() >= (this.relayBackoff.get(url)?.nextRetryAt ?? 0)) this.relayBackoff.delete(url); // Not by an answer to an earlier request.
          for (const entry of batch.entries) if (!entry.closed) entry.state(url, true);
          if (link.needsNarrowing && current()) {
            link.needsNarrowing = false;
            this.scheduleReopen(batch);
          }
        },
        onclose: (reason, rateLimit) => {
          if (rateLimit) recordRelayReadLimit(this.relayBackoff, url, rateLimit, this.options.reconnectDelayMs ?? 500, this.maxReconnectDelayMs);
          if (!current()) return;
          if (!transient && reason.startsWith('auth-required:') && this.options.signAuthEvent && !link.authenticating) {
            link.authenticating = true;
            // AUTH is initial setup, not a failed historical result. Keep the
            // caller's deadline active while awaiting its acknowledgment.
            void authenticateRelay(relay, url, this.options.signAuthEvent, this.options.publishTimeoutMs ?? 5000)
              .then(() => { if (current()) void this.connect(batch, url, link); })
              .catch(error => { if (current()) this.retry(batch, url, link, errorText(error), false); });
          } else this.retry(batch, url, link, reason, false);
        },
      });
      link.close = () => {
        if (!subscription.closed) subscription.close('Nostr runtime subscription closed');
      };
      if (current() && !transient && this.reconciliation) {
        const reconcilable = uniqueFilters(batch.entries.filter((entry) => !entry.closed && !entry.beforeParse && !entry.beforeVerify));
        if (reconcilable.length) {
          const stop = this.reconciliation.start(relay, reconcilable, deliver);
          const close = link.close;
          link.close = () => { stop(); close?.(); };
        }
      }
    } catch (error) {
      if (current()) this.retry(batch, url, link, errorText(error), !this.pool.listConnectionStatus().get(url));
    }
  }
  private retry(batch: Batch, url: string, link: Link, reason: string, recordConnectionFailure: boolean): void {
    this.closeLink(link);
    for (const entry of batch.entries) if (!entry.closed) entry.state(url, false, reason);
    const base = this.options.reconnectDelayMs ?? 500;
    const delay = recordConnectionFailure
      ? recordRelayConnectionBackoff(this.relayBackoff, url, reason, base, this.maxReconnectDelayMs)
      : Math.min(this.maxReconnectDelayMs, base * 2 ** Math.min(link.attempts++, 10));
    if (batch.closed || batch.entries[0]?.transient) return;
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
    const urls = [...batch.links.keys()];
    for (const link of batch.links.values()) this.closeLink(link);
    batch.links.clear(); this.batches.delete(batch);
    for (const url of urls) this.scheduleIdleClose(url);
  }
}
