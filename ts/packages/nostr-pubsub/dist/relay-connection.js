import { compileNostrFilter, matchCompiledFilters } from './filter.js';
import { extractRawEventHeader } from './raw-event-filter.js';
import { abortErrorFromSignal, awaitSharedConnect, closeSocketSilently, createAuthTemplate, MAX_RELAY_RATE_LIMIT_MS, normalizeRelayUrlKey, parseRelayRateLimit, RelayRateLimitError, } from './relay-wire.js';
import { verifyEvent as defaultVerifyEvent } from './verify.js';
export { MAX_RELAY_RATE_LIMIT_MS, normalizeRelayUrlKey, parseRelayRateLimit, RelayRateLimitError, };
/** Fast, zero-slice single-relay WebSocket client with native rate-limit, AUTH, and NIP-77 hooks. */
export class RelayConnection {
    url;
    publishTimeout;
    challenge;
    onnotice;
    onauth;
    onclose;
    verifyEventFn;
    WebSocketCtor;
    shouldProcessMessage;
    openSubs = new Map();
    pendingOk = new Map();
    ws;
    handshakePromise;
    abortHandshake;
    connectWaiters = 0;
    authPromise;
    authChallenge;
    isConnected = false;
    subSerial = 0;
    constructor(url, options = {}) {
        this.url = normalizeRelayUrlKey(url);
        this.verifyEventFn = options.verifyEvent ?? defaultVerifyEvent;
        this.WebSocketCtor = options.websocketImplementation ?? globalThis.WebSocket;
        this.publishTimeout = options.publishTimeout ?? 4_500;
        this.shouldProcessMessage = options.shouldProcessMessage;
        this.onnotice = options.onnotice;
        this.onauth = options.onauth;
        this.onclose = options.onclose;
    }
    get connected() {
        return this.isConnected;
    }
    get connecting() {
        return this.handshakePromise !== undefined;
    }
    get isIdle() {
        return this.openSubs.size === 0 && this.pendingOk.size === 0;
    }
    hasSubscription(id) {
        return this.openSubs.has(id);
    }
    connect(options = {}) {
        if (this.isConnected)
            return Promise.resolve();
        if (options.abort?.aborted) {
            return Promise.reject(abortErrorFromSignal(options.abort));
        }
        const handshake = this.ensureHandshake();
        this.connectWaiters += 1;
        return awaitSharedConnect(this.url, handshake, options, (callerError) => {
            this.connectWaiters = Math.max(0, this.connectWaiters - 1);
            if (callerError && this.connectWaiters === 0) {
                this.abortHandshake?.(callerError);
            }
        });
    }
    ensureHandshake() {
        if (this.handshakePromise)
            return this.handshakePromise;
        const promise = new Promise((resolve, reject) => {
            if (!this.WebSocketCtor) {
                reject(new Error('WebSocket implementation is unavailable'));
                return;
            }
            let settled = false;
            let ws;
            const failConnect = (error) => {
                if (settled)
                    return;
                settled = true;
                this.handshakePromise = undefined;
                this.abortHandshake = undefined;
                this.isConnected = false;
                this.ws = undefined;
                closeSocketSilently(ws);
                reject(error);
            };
            this.abortHandshake = failConnect;
            try {
                ws = new this.WebSocketCtor(this.url);
            }
            catch (error) {
                failConnect(error instanceof Error ? error : new Error(String(error)));
                return;
            }
            this.ws = ws;
            ws.onopen = () => {
                if (settled) {
                    closeSocketSilently(ws);
                    return;
                }
                settled = true;
                this.abortHandshake = undefined;
                this.isConnected = true;
                this.handshakePromise = undefined;
                resolve();
            };
            ws.onmessage = (event) => {
                if (typeof event.data === 'string')
                    this.handleMessage(event.data);
            };
            ws.onerror = () => {
                if (!settled)
                    failConnect(new Error(`connection to ${this.url} failed`));
            };
            ws.onclose = () => {
                if (!settled) {
                    failConnect(new Error(`connection to ${this.url} closed`));
                    return;
                }
                if (this.ws !== ws)
                    return;
                this.handleDisconnect('connection closed by relay');
            };
        });
        // Prevent unhandled rejections if every caller already timed out or aborted.
        void promise.catch(() => { });
        this.handshakePromise = promise;
        return promise;
    }
    send(raw) {
        const ws = this.ws;
        if (!this.isConnected || !ws) {
            throw new Error(`relay ${this.url} is not connected`);
        }
        ws.send(raw);
    }
    trySend(raw) {
        const ws = this.ws;
        if (!this.isConnected || !ws)
            return false;
        try {
            ws.send(raw);
            return true;
        }
        catch {
            return false;
        }
    }
    openSubscription(options) {
        const id = options.id ?? `sub-${++this.subSerial}`;
        const filtersForMatch = options.skipFilterMatching
            ? undefined
            : (options.matchFilters ?? options.wireFilters);
        const compiledFilters = filtersForMatch && filtersForMatch.length > 0
            ? filtersForMatch.map((filter) => compileNostrFilter(filter))
            : undefined;
        const sendClose = options.sendClose ?? (options.wireFilters !== undefined);
        const internal = {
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
        if (existing)
            this.closeInternal(existing, 'subscription replaced', false);
        this.openSubs.set(id, internal);
        if (options.wireFilters !== undefined) {
            try {
                this.send(JSON.stringify(['REQ', id, ...options.wireFilters]));
            }
            catch (error) {
                this.openSubs.delete(id);
                internal.closed = true;
                throw error;
            }
        }
        const handle = {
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
    subscribe(filters, options) {
        return this.openSubscription({ ...options, wireFilters: filters, matchFilters: filters });
    }
    publish(event, timeoutMs = this.publishTimeout) {
        return this.sendAndAwaitOk(event.id, JSON.stringify(['EVENT', event]), timeoutMs);
    }
    async auth(signAuthEvent, timeoutMs = this.publishTimeout) {
        const challenge = this.challenge;
        if (typeof challenge !== 'string' || !challenge) {
            throw new Error('Relay sent an invalid AUTH challenge');
        }
        if (this.authPromise && this.authChallenge === challenge)
            return this.authPromise;
        let timer;
        const deadline = new Promise((_resolve, reject) => {
            timer = setTimeout(() => reject(new Error('auth timed out')), timeoutMs);
        });
        void deadline.catch(() => { });
        const attempt = (async () => {
            const signed = await Promise.race([
                Promise.resolve(signAuthEvent(createAuthTemplate(this.url, challenge))),
                deadline,
            ]);
            return Promise.race([
                this.sendAndAwaitOk(signed.id, JSON.stringify(['AUTH', signed]), timeoutMs),
                deadline,
            ]);
        })();
        this.authPromise = attempt;
        this.authChallenge = challenge;
        try {
            return await attempt;
        }
        catch (error) {
            if (this.authPromise === attempt) {
                this.authPromise = undefined;
                this.authChallenge = undefined;
            }
            throw error;
        }
        finally {
            if (timer !== undefined)
                clearTimeout(timer);
        }
    }
    close(reason = 'connection closed by client') {
        const ws = this.ws;
        this.ws = undefined;
        this.handleDisconnect(reason);
        closeSocketSilently(ws);
    }
    sendAndAwaitOk(eventId, payload, timeoutMs) {
        if (!this.isConnected || !this.ws) {
            return Promise.reject(new Error(`relay ${this.url} is not connected`));
        }
        return new Promise((resolve, reject) => {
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
                this.ws.send(payload);
            }
            catch (error) {
                clearTimeout(timer);
                this.pendingOk.delete(eventId);
                reject(error instanceof Error ? error : new Error(String(error)));
            }
        });
    }
    closeInternal(sub, reason, sendWireClose, rateLimit) {
        if (sub.closed)
            return;
        sub.closed = true;
        if (this.openSubs.get(sub.id) === sub)
            this.openSubs.delete(sub.id);
        if (sendWireClose)
            this.trySend(JSON.stringify(['CLOSE', sub.id]));
        try {
            sub.onclose?.(reason, rateLimit);
        }
        catch { /* isolate subscriber errors */ }
    }
    handleDisconnect(reason) {
        const wasConnected = this.isConnected;
        const failConnect = this.abortHandshake;
        this.abortHandshake = undefined;
        this.isConnected = false;
        this.handshakePromise = undefined;
        this.authPromise = undefined;
        this.authChallenge = undefined;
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
                try {
                    sub.onclose?.(reason);
                }
                catch { /* isolate subscriber errors during disconnect */ }
            }
        }
        if (wasConnected) {
            try {
                this.onclose?.();
            }
            catch { /* isolate connection close hook */ }
        }
    }
    handleMessage(raw) {
        if (this.shouldProcessMessage && !this.shouldProcessMessage(raw))
            return;
        // Zero-slice fast path for standard NIP-01 EVENT frames: run subscription lookup,
        // seen-ID short-circuit, and raw-frame header gates before calling JSON.parse.
        const header = extractRawEventHeader(raw);
        if (header !== null) {
            const sub = this.openSubs.get(header.subId);
            if (!sub || sub.closed)
                return;
            if (sub.alreadyHaveEvent?.(header.id)) {
                sub.receivedEvent?.(this, header.id);
                return;
            }
            if (sub.shouldProcessRaw && !sub.shouldProcessRaw(header, raw))
                return;
            let frame;
            try {
                frame = JSON.parse(raw);
            }
            catch {
                return;
            }
            if (!Array.isArray(frame) || frame[0] !== 'EVENT')
                return;
            this.deliverEvent(sub, frame[2]);
            return;
        }
        let frame;
        try {
            frame = JSON.parse(raw);
        }
        catch {
            return;
        }
        if (!Array.isArray(frame) || typeof frame[0] !== 'string')
            return;
        switch (frame[0]) {
            case 'EVENT': {
                const subId = frame[1];
                if (typeof subId !== 'string')
                    return;
                const sub = this.openSubs.get(subId);
                if (!sub || sub.closed)
                    return;
                const rawEvent = frame[2];
                const eventId = rawEvent && typeof rawEvent === 'object' && typeof rawEvent.id === 'string'
                    ? rawEvent.id
                    : undefined;
                if (eventId !== undefined && sub.alreadyHaveEvent?.(eventId)) {
                    sub.receivedEvent?.(this, eventId);
                    return;
                }
                this.deliverEvent(sub, rawEvent);
                return;
            }
            case 'EOSE': {
                const subId = frame[1];
                if (typeof subId !== 'string')
                    return;
                const sub = this.openSubs.get(subId);
                if (sub && !sub.closed)
                    sub.oneose?.();
                return;
            }
            case 'OK': {
                const eventId = frame[1];
                if (typeof eventId !== 'string')
                    return;
                const pending = this.pendingOk.get(eventId);
                if (!pending)
                    return;
                this.pendingOk.delete(eventId);
                clearTimeout(pending.timer);
                const accepted = frame[2] === true;
                const message = typeof frame[3] === 'string' ? frame[3] : '';
                if (accepted) {
                    pending.resolve(message);
                }
                else {
                    const rateLimit = parseRelayRateLimit(this.url, message, frame[4]);
                    pending.reject(rateLimit ?? new Error(message || 'Relay rejected event'));
                }
                return;
            }
            case 'CLOSED': {
                const subId = frame[1];
                if (typeof subId !== 'string')
                    return;
                const sub = this.openSubs.get(subId);
                if (!sub || sub.closed)
                    return;
                const reason = typeof frame[2] === 'string' ? frame[2] : '';
                const rateLimit = parseRelayRateLimit(this.url, reason, frame[3]);
                this.closeInternal(sub, reason, false, rateLimit);
                return;
            }
            case 'AUTH': {
                const challenge = frame[1];
                if (typeof challenge === 'string' && challenge.length > 0) {
                    if (challenge !== this.challenge) {
                        this.authPromise = undefined;
                        this.authChallenge = undefined;
                    }
                    this.challenge = challenge;
                    try {
                        this.onauth?.(challenge);
                    }
                    catch { /* isolate auth hook errors */ }
                }
                else {
                    this.challenge = undefined;
                    this.authPromise = undefined;
                    this.authChallenge = undefined;
                }
                return;
            }
            case 'NOTICE': {
                if (typeof frame[1] === 'string') {
                    try {
                        this.onnotice?.(frame[1]);
                    }
                    catch { /* isolate notice hook errors */ }
                }
                return;
            }
            default: {
                const subId = frame[1];
                if (typeof subId !== 'string')
                    return;
                const sub = this.openSubs.get(subId);
                if (sub && !sub.closed)
                    sub.oncustom?.(frame);
            }
        }
    }
    deliverEvent(sub, candidate) {
        if (!candidate || typeof candidate !== 'object')
            return;
        const event = candidate;
        const verify = sub.verifyEvent ?? this.verifyEventFn;
        let valid = false;
        try {
            valid = verify(event);
        }
        catch {
            valid = false;
        }
        if (!valid)
            return;
        sub.receivedEvent?.(this, event.id);
        if (sub.compiledFilters && !matchCompiledFilters(sub.compiledFilters, event))
            return;
        sub.onevent?.(event);
    }
}
