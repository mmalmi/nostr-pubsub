import { RateLimitAwarePool, withPublishRateLimit } from './relay-rate-limit.js';
import { verifyEvent } from './verify.js';
import { compileNostrFilter, matchCompiledFilter, matchCompiledFilterHeader } from './filter.js';
import { extractRawEventHeader, isRawEventShape, predicateChecker, resolvePredicate } from './raw-event-filter.js';
import { RuntimeInterests } from './runtime-interests.js';
import { verifyNostrEvent, validateQueryOptions } from './types.js';
import { RuntimeReconciliation } from './runtime-reconciliation.js';
import { abortError, expired, selectStoredEvents } from './runtime-store.js';
const MAX_TRANSIENT_RESULTS = 256;
const MAX_TIMER_MS = 2_147_483_647;
const utf8Encoder = new TextEncoder();
/** Batches OR filters without merging their fields, preserving recipient/author intersections. */
export class RuntimeRelays {
    options;
    hooks;
    pool;
    verifier;
    reconciliation;
    rawGates = new Map();
    relays;
    batches = new Set();
    transientQueries = new Set();
    pending = [];
    timer;
    stopped = false;
    serial = 0;
    maxFilters;
    maxBytes;
    constructor(options, verifier, hooks = {}) {
        this.options = options;
        this.hooks = hooks;
        if (options.reconciliation && options.store)
            this.reconciliation = new RuntimeReconciliation(options.reconciliation, options.store);
        this.verifier = verifier ?? boundedVerifier(options.verifyEvent ?? verifyEvent);
        this.relays = normalizeRelays(options.relays ?? []);
        this.maxFilters = positive(options.maxFiltersPerBatch, 20);
        this.maxBytes = positive(options.maxFilterBytesPerBatch, 32768);
        this.pool = new RateLimitAwarePool({
            maxWaitForConnection: options.historyTimeoutMs ?? 3000,
            websocketImplementation: options.websocketImplementation,
            // Defer cryptographic verification until after compiled filter & pre-verify checks.
            verifyEvent: isRawEventShape,
            // Pre-parse raw WebSocket EVENT frames against compiled filter headers and beforeParse.
            shouldProcessMessage: (data) => {
                if (!this.rawGates.size)
                    return true;
                const header = extractRawEventHeader(data);
                if (!header)
                    return true;
                const gate = this.rawGates.get(header.subId);
                return gate ? gate(header, data) : true;
            },
            // Own reconnect so replay overlaps the last timestamp instead of skipping its second.
            enableReconnect: false,
            // Authenticate explicitly below. nostr-tools' fire-and-forget automatic
            // AUTH can reject without a handler when a short-lived scope closes.
        });
    }
    urls() { return this.relays; }
    stats() {
        const statuses = this.pool.listConnectionStatus();
        return this.relays.map((url) => ({ url, connected: statuses.get(url) ?? false }));
    }
    count() { return [...this.batches].reduce((total, batch) => total + batch.links.size, 0); }
    transientCount() { return this.transientQueries.size; }
    async queryTransient(relay, filters, options) {
        validateQueryOptions(options);
        const beforeParse = resolvePredicate(options.beforeParse, this.options.beforeParse, 'beforeParse');
        const beforeVerify = resolvePredicate(options.beforeVerify, this.options.beforeVerify, 'beforeVerify');
        if (options.signal?.aborted)
            throw abortError(options.signal.reason);
        if (filters.length === 0)
            throw new RangeError('Nostr queries require at least one filter');
        const limit = options.limit ?? MAX_TRANSIENT_RESULTS;
        if (limit < 1 || limit > MAX_TRANSIENT_RESULTS)
            throw new RangeError('Transient query limit must be between 1 and 256');
        const deadline = options.deadline ?? Date.now() + (this.options.historyTimeoutMs ?? 10_000);
        if (deadline <= Date.now())
            return { events: [], complete: false, reason: 'timeout', sources: [] };
        const url = normalizeRelays([relay])[0];
        const boundedFilters = filters.map((filter) => {
            validateQueryOptions({ limit: filter.limit });
            return { ...filter, limit: Math.min(filter.limit ?? limit, limit) };
        });
        return new Promise((resolve, reject) => {
            const events = new Map();
            const onClose = () => finish('closed');
            const onAbort = () => {
                cleanup();
                reject(abortError(options.signal?.reason));
            };
            const cleanup = () => {
                subscription.close();
                clearTimeout(timer);
                this.transientQueries.delete(onClose);
                options.signal?.removeEventListener('abort', onAbort);
            };
            const finish = (reason, error) => {
                cleanup();
                const complete = reason === 'eose';
                resolve({
                    events: selectStoredEvents(events.values(), boundedFilters, { limit }),
                    complete, reason, sources: [{ id: url, complete, ...(error && { error }) }],
                });
            };
            const subscription = this.subscribe(boundedFilters, (event) => {
                if (events.size < limit && !events.has(event.id) && !expired(event))
                    events.set(event.id, event);
            }, (_source, complete, error) => {
                finish(complete ? 'eose' : events.size ? 'closed' : 'unavailable', error);
            }, { relays: [url], isolated: true, transient: true, beforeParse, beforeVerify });
            const timer = setTimeout(() => finish('timeout'), Math.min(MAX_TIMER_MS, Math.max(0, deadline - Date.now())));
            this.transientQueries.add(onClose);
            options.signal?.addEventListener('abort', onAbort, { once: true });
        });
    }
    subscribe(filters, event, state, { relays, isolated = false, transient = false, beforeParse, beforeVerify } = {}) {
        if (this.stopped)
            throw new Error('Nostr runtime is closed');
        if (filters.length > this.maxFilters || jsonBytes(filters) > this.maxBytes)
            throw new RangeError('Nostr subscription exceeds filter batch bounds');
        const entry = { isolated, transient, relays: relays === undefined ? undefined : normalizeRelays(relays), filters: structuredClone(filters), beforeParse, beforeVerify, event, state, closed: false };
        this.pending.push(entry);
        if (!this.timer)
            this.timer = setTimeout(() => this.flush(), this.options.batchWindowMs ?? 10);
        return { close: () => {
                if (entry.closed)
                    return;
                entry.closed = true;
                const batch = entry.batch;
                if (!batch)
                    return;
                if (batch.entries.every((entry) => entry.closed)) {
                    this.closeBatch(batch);
                    return;
                }
                // UI unsubscriptions arrive as separate worker tasks. Debounce teardown
                // within the batch window so mid-burst closes do not cause a REQ storm.
                if (batch.reopenTimer)
                    clearTimeout(batch.reopenTimer);
                batch.reopenTimer = setTimeout(() => {
                    batch.reopenTimer = undefined;
                    if (!batch.closed)
                        this.reopen(batch);
                }, this.options.batchWindowMs ?? 10);
            } };
    }
    setRelays(urls) {
        const next = normalizeRelays(urls);
        const removed = this.relays.filter((url) => !next.includes(url));
        this.relays = next;
        for (const batch of this.batches)
            if (batch.entries[0]?.relays === undefined)
                this.reopen(batch);
        const scoped = new Set([...this.batches].flatMap((batch) => [...(batch.entries[0]?.relays ?? [])]));
        this.pool.close(removed.filter((url) => !scoped.has(url)));
    }
    publishAttempts(event, urls) {
        return (urls === undefined ? this.relays : normalizeRelays(urls)).map((url) => ({
            id: url,
            result: this.publishOne(url, event),
        }));
    }
    async publishOne(url, event) {
        const timeout = this.options.publishTimeoutMs ?? 5000;
        const relay = await this.pool.ensureRelay(url, { connectionTimeout: timeout });
        relay.publishTimeout = timeout;
        const publish = () => withPublishRateLimit(this.pool, url, event.id, () => relay.publish(event));
        try {
            await publish();
        }
        catch (error) {
            if (!errorText(error).startsWith('auth-required:') || !this.options.signAuthEvent)
                throw error;
            await authenticateRelay(relay, url, this.options.signAuthEvent, timeout);
            await publish();
        }
    }
    close() {
        this.stopped = true;
        for (const close of this.transientQueries)
            close();
        if (this.timer)
            clearTimeout(this.timer);
        this.pending = [];
        for (const batch of [...this.batches])
            this.closeBatch(batch);
        this.rawGates.clear();
        this.reconciliation?.close();
        this.pool.destroy();
    }
    flush() {
        this.timer = undefined;
        const entries = this.pending.filter((entry) => !entry.closed);
        this.pending = [];
        const groups = new Map();
        for (const entry of entries) {
            if (entry.isolated) {
                this.startBatch([entry]);
                continue;
            }
            const scope = entry.relays === undefined ? '' : JSON.stringify([...entry.relays].sort());
            let group = groups.get(scope) ?? { entries: [], keys: new Set(), bytes: 2 };
            const encoded = new Map(entry.filters.map((filter) => [filterKey(filter), jsonBytes(filter)]));
            let nextBytes = group.bytes, count = group.keys.size;
            for (const [key, size] of encoded)
                if (!group.keys.has(key)) {
                    nextBytes += size + (count > 0 ? 1 : 0);
                    count++;
                }
            if (group.entries.length && (count > this.maxFilters || nextBytes > this.maxBytes)) {
                this.startBatch(group.entries);
                group = { entries: [], keys: new Set(), bytes: 2 };
            }
            for (const [key, size] of encoded)
                if (!group.keys.has(key)) {
                    group.bytes += size + (group.keys.size ? 1 : 0);
                    group.keys.add(key);
                }
            group.entries.push(entry);
            groups.set(scope, group);
        }
        for (const group of groups.values())
            this.startBatch(group.entries);
    }
    startBatch(entries) {
        const batch = { entries, links: new Map(), closed: false };
        for (const entry of entries)
            entry.batch = batch;
        this.batches.add(batch);
        this.reopen(batch);
    }
    reopen(batch) {
        if (batch.reopenTimer)
            clearTimeout(batch.reopenTimer);
        batch.reopenTimer = undefined;
        for (const link of batch.links.values())
            this.closeLink(link);
        batch.links.clear();
        batch.entries = batch.entries.filter((entry) => !entry.closed);
        if (!batch.entries.length) {
            this.closeBatch(batch);
            return;
        }
        for (const url of batch.entries[0].relays ?? this.relays) {
            const link = { generation: 0, attempts: 0, eosed: false, latest: new Map() };
            batch.links.set(url, link);
            void this.connect(batch, url, link);
        }
    }
    async connect(batch, url, link) {
        const generation = ++link.generation;
        const current = () => !this.stopped && !batch.closed && generation === link.generation;
        try {
            const relay = await this.pool.ensureRelay(url);
            if (!current())
                return;
            const transient = batch.entries[0].transient;
            const { original, keys, compiled, owners } = indexBatchFilters(batch.entries);
            if (!original.length)
                return;
            const batchIndex = original.length > 4 ? buildBatchIndex(original) : undefined;
            const allIndices = original.map((_, index) => index);
            const filters = original.map((filter, index) => {
                const latest = link.latest.get(keys[index]);
                return link.eosed && latest !== undefined
                    ? { ...filter, since: Math.max(filter.since ?? 0, latest - 1) }
                    : structuredClone(filter);
            });
            const subId = `pubsub-${++this.serial}`;
            let lastRawCheck;
            const rawGate = (header, rawJson) => {
                if (!current())
                    return false;
                const indices = batchIndex ? batchIndex.candidatesForHeader(header) : allIndices;
                let matchedAnyHeader = false;
                let check;
                for (const idx of indices) {
                    if (!matchCompiledFilterHeader(compiled[idx], header))
                        continue;
                    const filterOwners = owners[idx];
                    for (let j = 0; j < filterOwners.length; j++) {
                        const entry = filterOwners[j];
                        if (entry.closed)
                            continue;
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
                if (matchedAnyHeader)
                    this.hooks.onFiltered?.();
                return false;
            };
            // prepareSubscription is public. Pass [{}] so nostr-tools skips its O(n)/O(t*v)
            // matchFilters while our compiled, indexed matcher owns exact NIP-01 filtering,
            // and send the real REQ filters directly on the wire.
            const deliver = (raw) => {
                if (!current())
                    return;
                const prevRaw = lastRawCheck;
                lastRawCheck = undefined;
                let parseCheck = prevRaw && prevRaw.id === raw.id && prevRaw.pubkey === raw.pubkey && prevRaw.kind === raw.kind && prevRaw.created_at === raw.created_at
                    ? prevRaw.check
                    : undefined;
                let verifyCheck;
                const indices = batchIndex ? batchIndex.candidates(raw) : allIndices;
                const matchedFilters = [];
                const targets = [];
                let seenTarget;
                let targetSet;
                let matchedAnyFilter = false;
                for (const idx of indices) {
                    if (!matchCompiledFilter(compiled[idx], raw))
                        continue;
                    matchedFilters.push(idx);
                    const filterOwners = owners[idx];
                    for (let j = 0; j < filterOwners.length; j++) {
                        const entry = filterOwners[j];
                        if (entry.closed || entry === seenTarget || targetSet?.has(entry))
                            continue;
                        matchedAnyFilter = true;
                        if (entry.beforeParse && !(parseCheck ??= predicateChecker(raw, this.options.onError))(entry.beforeParse))
                            continue;
                        if (entry.beforeVerify && !(verifyCheck ??= predicateChecker(raw, this.options.onError))(entry.beforeVerify))
                            continue;
                        if (seenTarget === undefined)
                            seenTarget = entry;
                        else if (targetSet === undefined)
                            targetSet = new Set([seenTarget, entry]);
                        else
                            targetSet.add(entry);
                        targets.push(entry);
                    }
                }
                if (!targets.length) {
                    if (matchedAnyFilter)
                        this.hooks.onFiltered?.();
                    return;
                }
                let event;
                try {
                    event = verifyNostrEvent(raw, this.verifier);
                }
                catch {
                    this.hooks.onVerificationFailure?.();
                    return;
                }
                const nowSeconds = Math.floor(Date.now() / 1000);
                for (let i = 0; i < matchedFilters.length; i++) {
                    const key = keys[matchedFilters[i]];
                    link.latest.set(key, Math.max(link.latest.get(key) ?? 0, Math.min(event.created_at, nowSeconds)));
                }
                for (let i = 0; i < targets.length; i++)
                    if (!targets[i].closed)
                        targets[i].event(event, url);
            };
            this.rawGates.set(subId, rawGate);
            const subscription = relay.prepareSubscription([{}], {
                id: subId,
                onevent: deliver,
                oneose: () => {
                    if (!current())
                        return;
                    link.eosed = true;
                    link.attempts = 0;
                    link.authenticating = false;
                    for (const entry of batch.entries)
                        if (!entry.closed)
                            entry.state(url, true);
                },
                onclose: (reason) => {
                    this.rawGates.delete(subId);
                    if (!current())
                        return;
                    if (!transient && reason.startsWith('auth-required:') && this.options.signAuthEvent && !link.authenticating) {
                        link.authenticating = true;
                        // AUTH is initial setup, not a failed historical result. Keep the
                        // caller's deadline active while awaiting its acknowledgment.
                        void authenticateRelay(relay, url, this.options.signAuthEvent, this.options.publishTimeoutMs ?? 5000)
                            .then(() => { if (current())
                            void this.connect(batch, url, link); })
                            .catch(error => { if (current())
                            this.retry(batch, url, link, errorText(error)); });
                    }
                    else
                        this.retry(batch, url, link, reason);
                },
            });
            relay.ongoingOperations++;
            relay.idleSince = undefined;
            link.close = () => {
                this.rawGates.delete(subId);
                if (relay.openSubs.has(subscription.id))
                    subscription.close('Nostr runtime subscription closed');
            };
            await relay.send(JSON.stringify(['REQ', subscription.id, ...filters]));
            if (current() && !transient && this.reconciliation) {
                const reconcilable = uniqueFilters(batch.entries.filter((entry) => !entry.closed && !entry.beforeParse && !entry.beforeVerify));
                if (reconcilable.length) {
                    const stop = this.reconciliation.start(relay, reconcilable, deliver);
                    const close = link.close;
                    link.close = () => { stop(); close?.(); };
                }
            }
        }
        catch (error) {
            if (current())
                this.retry(batch, url, link, errorText(error));
        }
    }
    retry(batch, url, link, reason) {
        this.closeLink(link);
        for (const entry of batch.entries)
            if (!entry.closed)
                entry.state(url, false, reason);
        if (batch.closed)
            return;
        const delay = Math.min(30000, (this.options.reconnectDelayMs ?? 500) * 2 ** Math.min(link.attempts++, 6));
        link.timer = setTimeout(() => { link.timer = undefined; link.authenticating = false; void this.connect(batch, url, link); }, delay);
    }
    closeLink(link) {
        link.generation++;
        if (link.timer)
            clearTimeout(link.timer);
        link.timer = undefined;
        const close = link.close;
        link.close = undefined;
        close?.();
    }
    closeBatch(batch) {
        batch.closed = true;
        if (batch.reopenTimer)
            clearTimeout(batch.reopenTimer);
        batch.reopenTimer = undefined;
        for (const link of batch.links.values())
            this.closeLink(link);
        batch.links.clear();
        this.batches.delete(batch);
    }
}
function uniqueFilters(entries) {
    const filters = new Map();
    for (const entry of entries)
        if (!entry.closed)
            for (const filter of entry.filters)
                filters.set(filterKey(filter), filter);
    return [...filters.values()];
}
function indexBatchFilters(entries) {
    const byKey = new Map();
    const original = [];
    const keys = [];
    const compiled = [];
    const owners = [];
    for (const entry of entries) {
        if (entry.closed)
            continue;
        for (const filter of entry.filters) {
            const key = filterKey(filter);
            let index = byKey.get(key);
            if (index === undefined) {
                index = original.length;
                byKey.set(key, index);
                original.push(filter);
                keys.push(key);
                compiled.push(compileNostrFilter(filter));
                owners.push([entry]);
            }
            else if (!owners[index].includes(entry)) {
                owners[index].push(entry);
            }
        }
    }
    return { original, keys, compiled, owners };
}
function buildBatchIndex(filters) {
    const index = new RuntimeInterests();
    for (let i = 0; i < filters.length; i++)
        index.add(i, [filters[i]]);
    return index;
}
export function filterKey(filter) {
    return JSON.stringify(Object.fromEntries(Object.entries(filter).filter(([, value]) => value !== undefined).sort(([a], [b]) => a.localeCompare(b))));
}
function jsonBytes(value) { return utf8Encoder.encode(JSON.stringify(value)).byteLength; }
function positive(value, fallback) {
    const result = value ?? fallback;
    if (!Number.isSafeInteger(result) || result < 1)
        throw new RangeError('Invalid runtime bounds');
    return result;
}
function normalizeRelays(urls) {
    return [...new Set(urls.map((url) => {
            const parsed = new URL(url);
            if (parsed.protocol !== 'ws:' && parsed.protocol !== 'wss:')
                throw new Error('Nostr relay must use ws or wss');
            return parsed.toString();
        }))];
}
function errorText(error) { return error instanceof Error ? error.message : String(error); }
async function authenticateRelay(relay, url, signAuthEvent, timeoutMs) {
    const internal = relay;
    if (typeof internal.challenge !== 'string' || !internal.challenge)
        throw new Error('Relay sent an invalid AUTH challenge');
    relay.publishTimeout = timeoutMs;
    let timer;
    let rejectAttempt;
    const aborted = new Promise((_resolve, reject) => { rejectAttempt = reject; });
    try {
        await Promise.race([
            relay.auth(async (template) => {
                try {
                    return verifyNostrEvent(await signAuthEvent(url, template));
                }
                catch (error) {
                    rejectAttempt(error);
                    throw error;
                }
            }),
            aborted,
            new Promise((_resolve, reject) => { timer = setTimeout(() => reject(new Error('auth timed out')), timeoutMs); }),
        ]);
    }
    catch (error) {
        internal.authPromise = undefined;
        throw error;
    }
    finally {
        if (timer !== undefined)
            clearTimeout(timer);
    }
}
/** Bound duplicate verification work without trusting event IDs or public verified markers. */
export function boundedVerifier(verify) {
    const known = new Map();
    let retainedBytes = 0;
    return (event) => {
        const key = JSON.stringify([event.id, event.pubkey, event.sig, event.kind, event.created_at, event.tags, event.content]);
        if (known.get(event.id) === key) {
            known.delete(event.id);
            known.set(event.id, key);
            return true;
        }
        if (!verify(event))
            return false;
        const previous = known.get(event.id);
        if (previous)
            retainedBytes -= previous.length * 2;
        known.delete(event.id);
        known.set(event.id, key);
        retainedBytes += key.length * 2;
        while (known.size > 2048 || retainedBytes > 8 * 1024 * 1024) {
            const id = known.keys().next().value;
            retainedBytes -= known.get(id).length * 2;
            known.delete(id);
        }
        return true;
    };
}
