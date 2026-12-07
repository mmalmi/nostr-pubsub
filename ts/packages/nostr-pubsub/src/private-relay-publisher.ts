import { pendingPublications, publicationOptions, registerPublicationLanePolicy, updatePublicationScope, updatePending } from './runtime-outbox.js';
import { finalizeEvent, generateSecretKey } from 'nostr-tools/pure';
import { NostrRuntime } from './runtime.js';
import { MemoryEventStore } from './runtime-store.js';
import { verifyNostrEvent, type NostrEvent } from './types.js';
import type { NostrRuntimeOptions, RuntimeEventStore, RuntimeSource } from './runtime-types.js';

/** Classify before validation so malformed private traffic cannot fall back to public publication. */
export function isPrivateRelayEvent(event: Pick<NostrEvent, 'kind'>): boolean {
  return event.kind === 1059 || event.kind === 1060 || event.kind === 21111;
}

/**
 * Shape check for private sends, including queued retries. Invite responses
 * (1059) and wakes (21111) carry exactly one `p`. A kind 1060 message may carry
 * one `p` or none: without it, the envelope needs its `header` tag, and the
 * recipient finds it through the sender key it already follows. Whether a
 * message should name its recipient is decided by the protocol library, not here.
 */
export function privateEnvelopeAllowed(event: NostrEvent): boolean {
  if (!isPrivateRelayEvent(event) || !Array.isArray(event.tags)
    || !event.tags.every(tag => Array.isArray(tag) && tag.every(part => typeof part === 'string'))) return false;
  const recipients = event.tags.filter(tag => tag[0] === 'p');
  const headers = event.tags.filter(tag => tag[0] === 'header');
  const versions = event.tags.filter(tag => tag[0] === 'v');
  const wks = event.tags.filter(tag => tag[0] === 'wk');
  const expirations = event.tags.filter(tag => tag[0] === 'expiration');
  const proofs = event.tags.filter(tag => tag[0] === 'owner-proof');
  const addressed = recipients.length === 1 && recipients[0]?.length === 2 && /^[0-9a-f]{64}$/.test(recipients[0]?.[1] ?? '');
  const unaddressedMessage = event.kind === 1060 && recipients.length === 0
    && headers.length === 1 && headers[0]?.length === 2 && !!headers[0]?.[1];
  return (addressed || unaddressedMessage)
    && headers.length <= 1 && headers.every(tag => tag.length === 2 && !!tag[1])
    && versions.length <= 1 && versions.every(tag => tag.length === 2 && !!tag[1])
    && wks.length <= 1 && wks.every(tag => tag.length === 2 && !!tag[1])
    && expirations.length <= 1 && expirations.every(tag => tag.length === 2 && /^\d{1,20}$/.test(tag[1] ?? ''))
    && proofs.length <= 1
    && (event.kind !== 1060 || (versions.length === 1 && versions[0]?.[1] === '2'))
    && event.tags.every(tag => ['p', 'header', 'v', 'wk', 'expiration'].includes(tag[0] ?? '')
      || event.kind === 1059 && tag[0] === 'owner-proof' && encryptedOwnerProof(tag));
}

function encryptedOwnerProof(tag: string[]): boolean {
  const value = tag[1] ?? '';
  if (tag.length !== 2 || value.length < 132 || value.length > 65536 || value.length % 4
    || !/^[A-Za-z0-9+/]+={0,2}$/.test(value)) return false;
  try {
    const bytes = atob(value);
    return bytes.length >= 99 && bytes.charCodeAt(0) === 2;
  } catch { return false; }
}

function privateRoster(event: NostrEvent): boolean {
  return event.kind === 37368 && Array.isArray(event.tags)
    && event.tags.some(tag => Array.isArray(tag) && (
      (tag[0] === 'type' && tag[1] === 'group_roster')
      || (tag[0] === 'd' && typeof tag[1] === 'string' && tag[1].startsWith('group_roster'))
    ));
}

/**
 * Keep retry queues in their intended connection lane, retaining quarantined
 * records in storage. Historical received events remain locally readable.
 * Supply separate underlying stores for public reception and private sending.
 */
export function publicationLaneStore(store: RuntimeEventStore, lane: 'public' | 'private'): RuntimeEventStore {
  const allowed = (event: NostrEvent): boolean => lane === 'private'
    ? privateEnvelopeAllowed(event) : !isPrivateRelayEvent(event) && !privateRoster(event);
  const wrapped: RuntimeEventStore = {
    query: (filters, options) => store.query(filters, options),
    put: event => store.put(event),
    delete: ids => store.delete(ids),
    listPending: async () => (await store.listPending()).filter(entry => allowed(entry.event)),
    putPending: entry => {
      if (!allowed(entry.event)) return Promise.reject(new Error('Publication belongs to a different connection lane'));
      return store.putPending(entry);
    },
    deletePending: id => store.deletePending(id),
    updatePending: (id, update) => updatePending(store, id, current => {
      if (current && !allowed(current.event)) throw new Error('Publication belongs to a different connection lane');
      const next = update(current);
      if (next && !allowed(next.event)) throw new Error('Publication belongs to a different connection lane');
      return next;
    }),
    ...(store.close ? { close: () => store.close!() } : {}),
  };
  registerPublicationLanePolicy(wrapped, allowed);
  return wrapped;
}

export type PrivatePublicationSource = Pick<RuntimeSource, 'id' | 'publishAcceptance'>
  & Required<Pick<RuntimeSource, 'publish'>>;
export type PrivateRelayPublisherOptions = Pick<NostrRuntimeOptions,
  'relays' | 'store' | 'websocketImplementation' | 'publishTimeoutMs' | 'historyTimeoutMs'
  | 'reconnectDelayMs' | 'maxReconnectDelayMs' | 'relayBackoff' | 'onError'>
  & { sources?: readonly PrivatePublicationSource[] };
export type PrivateRelayPublisher = Pick<NostrRuntime,
  'publish' | 'retryPending' | 'setRelays' | 'getRelayStats' | 'removeSource' | 'close'>
  & { addSource(source: PrivatePublicationSource): void };

function publishOnly(source: PrivatePublicationSource): RuntimeSource {
  if (typeof source.publish !== 'function') throw new Error('Private source requires a publisher');
  return { id: source.id, publishAcceptance: source.publishAcceptance,
    publish: (...args) => source.publish(...args) };
}

/**
 * An EVENT-only relay connection owner with a fresh NIP-42 signer per attempt.
 * It cannot expose an account signer or issue subscriptions, queries or inventories.
 * Supplied storage remains caller-owned. This isolates protocol identities; it
 * does not hide network addresses or timing.
 */
export function createPrivateRelayPublisher(options: PrivateRelayPublisherOptions = {}): PrivateRelayPublisher {
  const store = publicationLaneStore(options.store ?? new MemoryEventStore(), 'private');
  const sources = new Map(options.sources?.map(source => [source.id, publishOnly(source)]));
  const active = new Map<string, { runtime: NostrRuntime; result: ReturnType<NostrRuntime['publish']> }>();
  let relays = options.relays;
  let stopped = false;
  let retrying = false;
  const report = (error: unknown) => options.onError?.(error instanceof Error ? error : new Error(String(error)));
  const publish: NostrRuntime['publish'] = (event, publishOptions = {}) => {
    if (stopped) return Promise.reject(new Error('Private publisher is closed'));
    if (!privateEnvelopeAllowed(event)) return Promise.reject(new Error('Private publisher requires a private encrypted envelope'));
    try { event = verifyNostrEvent(event); }
    catch (error) { return Promise.reject(error); }
    // A peer-only attempt cannot supply a relay receipt for the same envelope.
    // Match NostrRuntime's per-event/options coalescing boundary.
    publishOptions = publicationOptions(publishOptions);
    const operationKey = JSON.stringify([event.id, publishOptions]);
    const existing = active.get(operationKey);
    if (existing) return existing.result;
    // An operation may write its durable intent, but can never discover/retry any
    // pending row itself. Every relay AUTH acquires a fresh ephemeral key.
    const operationStore: RuntimeEventStore = {
      query: (filters, queryOptions) => store.query(filters, queryOptions),
      put: value => store.put(value), delete: ids => store.delete(ids), listPending: async () => [],
      putPending: entry => store.putPending(entry), deletePending: id => store.deletePending(id),
    };
    registerPublicationLanePolicy(operationStore, privateEnvelopeAllowed);
    const runtime = new NostrRuntime({
      relays, store: operationStore, sources: [...sources.values()],
      websocketImplementation: options.websocketImplementation,
      publishTimeoutMs: options.publishTimeoutMs, historyTimeoutMs: options.historyTimeoutMs,
      reconnectDelayMs: options.reconnectDelayMs, maxReconnectDelayMs: options.maxReconnectDelayMs,
      relayBackoff: options.relayBackoff,
      onError: options.onError,
      signAuthEvent: async (_relay, template) => finalizeEvent(template, generateSecretKey()),
    });
    const result = (async () => {
      const queue = !publishOptions.requireAck && publishOptions.queue !== false;
      if (queue) await updatePublicationScope(store, event, publishOptions, 'queue');
      // Queue ownership stays outside the disposable operation. Hosts may extend
      // ordinary runtime publication to return after local persistence; queue:false
      // still awaits delivery before this event's connection can be closed.
      const report = await runtime.publish(event, { ...publishOptions, queue: false });
      const retired = report.sources.some(source => source.id === 'local-cache' && !!source.error);
      if (queue && (report.accepted || retired)) await updatePublicationScope(store, event, publishOptions, 'retire');
      return { ...report, queued: queue && !report.accepted && !retired };
    })().finally(async () => {
      try { await runtime.close(); }
      finally {
        if (active.get(operationKey)?.runtime === runtime) active.delete(operationKey);
      }
    });
    active.set(operationKey, { runtime, result });
    return result;
  };
  const retryPending = async () => {
    if (stopped || retrying) return;
    retrying = true;
    try {
      const pending = pendingPublications(await store.listPending());
      for (let offset = 0; offset < pending.length && !stopped; offset += 4) {
        await Promise.all(pending.slice(offset, offset + 4).map(entry =>
          publish(entry.event, { relays: entry.relays, sources: entry.sources }).catch(report)));
      }
    } finally { retrying = false; }
  };
  const timer = setInterval(() => { void retryPending().catch(report); }, 5000);
  return {
    publish, retryPending,
    setRelays(urls) {
      if (stopped) throw new Error('Private publisher is closed');
      relays = [...urls]; void retryPending().catch(report);
    },
    getRelayStats: () => [...active.values()].flatMap(({ runtime }) => runtime.getRelayStats()),
    addSource(source) {
      if (stopped) throw new Error('Private publisher is closed');
      sources.set(source.id, publishOnly(source)); void retryPending().catch(report);
    },
    removeSource(id) {
      sources.delete(id);
      for (const { runtime } of active.values()) runtime.removeSource(id);
    },
    async close() {
      stopped = true; clearInterval(timer);
      await Promise.allSettled([...active.values()].map(({ runtime }) => runtime.close()));
      await Promise.allSettled([...active.values()].map(({ result }) => result));
    },
  };
}
