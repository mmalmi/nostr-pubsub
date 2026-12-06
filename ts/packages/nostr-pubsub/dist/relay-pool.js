import { normalizeRelayUrlKey, RelayConnection, } from './relay-connection.js';
import { verifyEvent as defaultVerifyEvent } from './verify.js';
/** Lean multi-relay WebSocket pool backed by RelayConnection, compiled filters, and WASM verification. */
export class RelayPool {
    seenOn = new Map();
    trackRelays;
    maxWaitForConnection;
    allowConnectingToRelay;
    onRelayConnectionSuccess;
    onRelayConnectionFailure;
    relays = new Map();
    idleTimers = new Map();
    verifyEventFn;
    publishTimeout;
    maxSeenIds;
    maxSeenOn;
    websocketImplementation;
    shouldProcessMessage;
    onnotice;
    constructor(options = {}) {
        this.verifyEventFn = options.verifyEvent ?? defaultVerifyEvent;
        this.maxWaitForConnection = options.maxWaitForConnection ?? 3_000;
        this.publishTimeout = options.publishTimeout ?? 4_500;
        this.maxSeenIds = Math.max(1, options.maxSeenIds ?? 50_000);
        this.maxSeenOn = Math.max(1, options.maxSeenOn ?? 20_000);
        this.websocketImplementation = options.websocketImplementation;
        this.shouldProcessMessage = options.shouldProcessMessage;
        this.allowConnectingToRelay = options.allowConnectingToRelay;
        this.onRelayConnectionSuccess = options.onRelayConnectionSuccess;
        this.onRelayConnectionFailure = options.onRelayConnectionFailure;
        this.trackRelays = options.trackRelays ?? false;
        this.onnotice = options.onnotice;
    }
    async ensureRelay(url, params = {}) {
        const normalized = normalizeRelayUrlKey(url);
        this.cancelIdleClose(normalized);
        let relay = this.relays.get(normalized);
        if (!relay) {
            relay = new RelayConnection(normalized, {
                verifyEvent: this.verifyEventFn,
                websocketImplementation: this.websocketImplementation,
                publishTimeout: this.publishTimeout,
                shouldProcessMessage: this.shouldProcessMessage,
                onnotice: this.onnotice ? (msg) => this.onnotice(normalized, msg) : undefined,
                onclose: () => {
                    if (this.relays.get(normalized) === relay)
                        this.relays.delete(normalized);
                },
            });
            this.relays.set(normalized, relay);
        }
        try {
            await relay.connect({
                timeoutMs: params.connectionTimeout ?? this.maxWaitForConnection,
                abort: params.abort,
            });
            return relay;
        }
        catch (error) {
            if (this.relays.get(normalized) === relay && !relay.connected && !relay.connecting) {
                this.relays.delete(normalized);
            }
            throw error;
        }
    }
    subscribe(relays, filterOrFilters, params) {
        const filters = Array.isArray(filterOrFilters)
            ? filterOrFilters
            : [filterOrFilters];
        const uniqueUrls = dedupeRelayUrls(relays);
        let closed = false;
        let eoseFired = false;
        let remainingEose = uniqueUrls.length;
        let remainingOpen = uniqueUrls.length;
        const closeReasons = [];
        const seenIds = new Set();
        const activeSubs = new Set();
        let maxWaitTimer;
        const clearTimer = () => {
            if (maxWaitTimer !== undefined) {
                clearTimeout(maxWaitTimer);
                maxWaitTimer = undefined;
            }
        };
        const fireEose = () => {
            if (eoseFired || closed)
                return;
            eoseFired = true;
            clearTimer();
            params.oneose?.();
        };
        const finishOne = (hadEose, reason) => {
            if (reason !== undefined)
                closeReasons.push(reason);
            if (!hadEose && --remainingEose <= 0)
                fireEose();
            if (--remainingOpen <= 0 && !closed) {
                closed = true;
                clearTimer();
                params.onclose?.(closeReasons);
            }
        };
        if (uniqueUrls.length === 0) {
            queueMicrotask(() => {
                if (closed)
                    return;
                fireEose();
                if (!closed) {
                    closed = true;
                    params.onclose?.([]);
                }
            });
            return {
                close: () => {
                    closed = true;
                    clearTimer();
                },
            };
        }
        if (params.maxWait !== undefined && Number.isFinite(params.maxWait) && params.maxWait > 0) {
            maxWaitTimer = setTimeout(() => fireEose(), params.maxWait);
        }
        const recordSeenOn = this.trackRelays
            ? (relay, id) => {
                let set = this.seenOn.get(id);
                if (!set) {
                    if (this.seenOn.size >= this.maxSeenOn) {
                        const oldest = this.seenOn.keys().next().value;
                        if (oldest !== undefined)
                            this.seenOn.delete(oldest);
                    }
                    set = new Set();
                    this.seenOn.set(id, set);
                }
                set.add(relay);
                params.receivedEvent?.(relay, id);
            }
            : params.receivedEvent;
        const recordSeenId = (id) => {
            if (seenIds.size >= this.maxSeenIds) {
                const oldest = seenIds.values().next().value;
                if (oldest !== undefined)
                    seenIds.delete(oldest);
            }
            seenIds.add(id);
        };
        let declinedCount = 0;
        for (const url of uniqueUrls) {
            if (this.allowConnectingToRelay?.(url, ['read', [...filters]]) === false) {
                declinedCount += 1;
                continue;
            }
            void this.ensureRelay(url)
                .then((relay) => {
                this.onRelayConnectionSuccess?.(url);
                if (closed) {
                    finishOne(false);
                    return;
                }
                let relayEosed = false;
                let relayClosed = false;
                const sub = relay.subscribe(filters, {
                    id: params.id,
                    alreadyHaveEvent: (id) => seenIds.has(id) || (params.alreadyHaveEvent?.(id) ?? false),
                    receivedEvent: recordSeenOn,
                    onevent: (event) => {
                        if (closed || seenIds.has(event.id))
                            return;
                        recordSeenId(event.id);
                        params.onevent?.(event);
                    },
                    oneose: () => {
                        if (relayEosed || closed)
                            return;
                        relayEosed = true;
                        if (--remainingEose <= 0)
                            fireEose();
                    },
                    onclose: (reason) => {
                        if (relayClosed)
                            return;
                        relayClosed = true;
                        activeSubs.delete(sub);
                        finishOne(relayEosed, reason);
                    },
                });
                activeSubs.add(sub);
            })
                .catch((error) => {
                this.onRelayConnectionFailure?.(url);
                finishOne(false, error instanceof Error ? error.message : String(error));
            });
        }
        if (declinedCount > 0) {
            const count = declinedCount;
            queueMicrotask(() => {
                for (let i = 0; i < count && !closed; i++) {
                    finishOne(false, 'connection declined');
                }
            });
        }
        return {
            close: (reason = 'closed by caller') => {
                if (closed)
                    return;
                closed = true;
                clearTimer();
                const subs = [...activeSubs];
                activeSubs.clear();
                for (const sub of subs)
                    sub.close(reason);
                params.onclose?.([reason]);
            },
        };
    }
    subscribeMany(relays, filterOrFilters, params) {
        return this.subscribe(relays, filterOrFilters, params);
    }
    querySync(relays, filterOrFilters, params = {}) {
        return new Promise((resolve) => {
            const events = [];
            let done = false;
            let sub;
            const finish = () => {
                if (done)
                    return;
                done = true;
                sub?.close('query complete');
                resolve(events);
            };
            sub = this.subscribe(relays, filterOrFilters, {
                id: params.id,
                maxWait: params.maxWait,
                onevent: (event) => events.push(event),
                oneose: finish,
                onclose: finish,
            });
            if (done)
                sub.close('query complete');
        });
    }
    publish(relays, event, params = {}) {
        const timeoutMs = params.maxWait ?? this.publishTimeout;
        const inFlight = new Map();
        return relays.map((rawUrl) => {
            let url;
            try {
                url = normalizeRelayUrlKey(rawUrl);
            }
            catch (error) {
                return Promise.reject(error instanceof Error ? error : new Error(String(error)));
            }
            const existing = inFlight.get(url);
            if (existing)
                return existing;
            const attempt = (async () => {
                if (this.allowConnectingToRelay?.(url, ['write', event]) === false) {
                    throw new Error('Relay connection declined');
                }
                const relay = await this.ensureRelay(url, { connectionTimeout: timeoutMs }).catch((error) => {
                    this.onRelayConnectionFailure?.(url);
                    throw error;
                });
                this.onRelayConnectionSuccess?.(url);
                return relay.publish(event, timeoutMs);
            })();
            inFlight.set(url, attempt);
            return attempt;
        });
    }
    closeIfIdle(rawUrl) {
        let normalized;
        try {
            normalized = normalizeRelayUrlKey(rawUrl);
        }
        catch {
            return false;
        }
        this.cancelIdleClose(normalized);
        const relay = this.relays.get(normalized);
        if (!relay || !relay.isIdle || relay.connecting)
            return false;
        this.relays.delete(normalized);
        relay.close('idle relay closed');
        return true;
    }
    cancelIdleClose(rawUrl) {
        let normalized;
        try {
            normalized = normalizeRelayUrlKey(rawUrl);
        }
        catch {
            return;
        }
        const timer = this.idleTimers.get(normalized);
        if (!timer)
            return;
        clearTimeout(timer);
        this.idleTimers.delete(normalized);
    }
    scheduleIdleClose(rawUrl, delayMs = 30_000, shouldClose) {
        let normalized;
        try {
            normalized = normalizeRelayUrlKey(rawUrl);
        }
        catch {
            return;
        }
        this.cancelIdleClose(normalized);
        if (delayMs <= 0) {
            if (!shouldClose || shouldClose())
                this.closeIfIdle(normalized);
            return;
        }
        const timer = setTimeout(() => {
            this.idleTimers.delete(normalized);
            if (!shouldClose || shouldClose())
                this.closeIfIdle(normalized);
        }, delayMs);
        timer.unref?.();
        this.idleTimers.set(normalized, timer);
    }
    listConnectionStatus() {
        const statuses = new Map();
        for (const [url, relay] of this.relays) {
            statuses.set(url, relay.connected);
        }
        return statuses;
    }
    close(relays) {
        for (const rawUrl of relays) {
            let normalized;
            try {
                normalized = normalizeRelayUrlKey(rawUrl);
            }
            catch {
                continue;
            }
            this.cancelIdleClose(normalized);
            const relay = this.relays.get(normalized);
            if (relay) {
                this.relays.delete(normalized);
                relay.close('pool closed relay');
            }
        }
    }
    destroy() {
        for (const timer of this.idleTimers.values())
            clearTimeout(timer);
        this.idleTimers.clear();
        const all = [...this.relays.values()];
        this.relays.clear();
        this.seenOn.clear();
        for (const relay of all)
            relay.close('pool destroyed');
    }
}
function dedupeRelayUrls(urls) {
    const seen = new Set();
    const result = [];
    for (let i = 0; i < urls.length; i++) {
        try {
            const normalized = normalizeRelayUrlKey(urls[i]);
            if (!seen.has(normalized)) {
                seen.add(normalized);
                result.push(normalized);
            }
        }
        catch { /* skip malformed URLs */ }
    }
    return result;
}
