import { AbstractSimplePool } from 'nostr-tools/abstract-pool';
import { verifyEvent } from './verify.js';
import { normalizeURL } from 'nostr-tools/utils';
/** Maximum relay-supplied rate-limit delay honored (1 hour). */
export const MAX_RELAY_RATE_LIMIT_MS = 3_600_000;
/** The relay may ask for backoff without specifying a duration. */
export class RelayRateLimitError extends Error {
    relay;
    retryAfterMs;
    name = 'RelayRateLimitError';
    constructor(relay, reason, retryAfterMs) {
        super(reason);
        this.relay = relay;
        this.retryAfterMs = retryAfterMs;
    }
}
export function parseRelayRateLimit(relay, reason, hint) {
    if (reason instanceof RelayRateLimitError)
        return reason;
    const message = reason instanceof Error ? reason.message : reason;
    if (typeof message !== 'string' || !/^rate-limited:/i.test(message.trim()))
        return;
    // Prefer the NIP-01 millisecond parameter. Older relays sometimes give a unit in the reason.
    const legacy = /\bretry (?:in|after) (\d+)\s*(ms|milliseconds?|s|seconds?)\b/i.exec(message);
    const delay = typeof hint === 'string' && /^[1-9]\d*$/.test(hint) ? Number(hint)
        : legacy ? Number(legacy[1]) * (/^m/i.test(legacy[2]) ? 1 : 1000) : 0;
    return new RelayRateLimitError(relay, message, delay > 0 && Number.isFinite(delay) ? Math.min(delay, MAX_RELAY_RATE_LIMIT_MS) : undefined);
}
const replyKey = (url, type, id) => JSON.stringify([normalizeURL(url), type, id]);
/** A shared nostr-tools pool that retains optional wire parameters for in-flight replies. */
export class RateLimitAwarePool extends AbstractSimplePool {
    observers;
    constructor(options = {}) {
        const observers = new Map();
        const { shouldProcessMessage, ...poolOptions } = options;
        const Socket = poolOptions.websocketImplementation ?? globalThis.WebSocket;
        const protoDesc = Socket && shouldProcessMessage ? findPropertyDescriptor(Socket.prototype, 'onmessage') : undefined;
        const attachRateLimit = (socket, url) => {
            socket.addEventListener?.('message', ({ data }) => {
                if (!observers.size || typeof data !== 'string' || !/^\s*\[\s*"(OK|CLOSED)"/.test(data))
                    return;
                let frame;
                try {
                    frame = JSON.parse(data);
                }
                catch {
                    return;
                }
                const [type, id] = frame;
                if (typeof id !== 'string' || (type === 'OK' && frame[2] !== false))
                    return;
                const waiting = observers.get(replyKey(String(url), type, id));
                if (!waiting)
                    return;
                const error = type === 'CLOSED' ? parseRelayRateLimit(String(url), frame[2], frame[3])
                    : parseRelayRateLimit(String(url), frame[3], frame[4]);
                if (error)
                    for (const notify of waiting)
                        notify(error);
            });
        };
        const gate = shouldProcessMessage;
        const WrappedSocket = !Socket ? undefined : !gate
            ? class extends Socket {
                constructor(url, protocols) {
                    super(url, protocols);
                    attachRateLimit(this, url);
                }
            }
            : protoDesc?.set
                ? class extends Socket {
                    _rawOnMessage = null;
                    constructor(url, protocols) {
                        super(url, protocols);
                        attachRateLimit(this, url);
                    }
                    get onmessage() {
                        return this._rawOnMessage;
                    }
                    set onmessage(handler) {
                        this._rawOnMessage = handler;
                        super.onmessage = handler ? wrapRawGate(handler, gate) : null;
                    }
                }
                : class extends Socket {
                    constructor(url, protocols) {
                        super(url, protocols);
                        let wrapped = null;
                        Object.defineProperty(this, 'onmessage', {
                            configurable: true,
                            enumerable: true,
                            get: () => wrapped,
                            set: (handler) => {
                                wrapped = handler ? wrapRawGate(handler, gate) : null;
                            },
                        });
                        attachRateLimit(this, url);
                    }
                };
        super({
            maxWaitForConnection: 3000, verifyEvent, ...poolOptions,
            websocketImplementation: WrappedSocket,
        });
        this.observers = observers;
    }
    /** Register before sending a raw operation. Call the returned function on every exit. */
    watchRateLimit(url, type, id) {
        const key = replyKey(url, type, id);
        const waiting = this.observers.get(key) ?? new Set();
        this.observers.set(key, waiting);
        let error;
        const notify = (reply) => { error = reply; };
        waiting.add(notify);
        return (reason) => {
            waiting.delete(notify);
            if (!waiting.size && this.observers.get(key) === waiting)
                this.observers.delete(key);
            return error ?? parseRelayRateLimit(url, reason);
        };
    }
}
/** Release the wire observer on success, rejection and caller-supplied timeout. */
export async function withPublishRateLimit(pool, url, id, publish) {
    const finish = pool instanceof RateLimitAwarePool ? pool.watchRateLimit(url, 'OK', id)
        : (reason) => parseRelayRateLimit(url, reason);
    try {
        const result = await publish();
        finish();
        return result;
    }
    catch (error) {
        throw finish(error) ?? error;
    }
}
function findPropertyDescriptor(obj, prop) {
    let current = obj;
    while (current) {
        const desc = Object.getOwnPropertyDescriptor(current, prop);
        if (desc)
            return desc;
        current = Object.getPrototypeOf(current);
    }
    return undefined;
}
function wrapRawGate(handler, gate) {
    return function (ev) {
        if (typeof ev.data === 'string' && !gate(ev.data))
            return;
        return handler.call(this, ev);
    };
}
