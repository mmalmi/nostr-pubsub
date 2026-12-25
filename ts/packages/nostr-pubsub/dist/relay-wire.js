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
    // Some relays put "ERROR: " in front, or then refuse with "banned: too many rate-limit violations".
    if (typeof message !== 'string' || !/^(?:error:\s*)?(?:rate-limited:|banned:.*\brate-limit)/i.test(message.trim()))
        return;
    // Prefer the NIP-01 millisecond parameter. Older relays sometimes give a unit in the reason.
    const legacy = /\bretry (?:in|after) (\d+)\s*(ms|milliseconds?|s|seconds?)\b/i.exec(message);
    const delay = typeof hint === 'string' && /^[1-9]\d*$/.test(hint) ? Number(hint)
        : legacy ? Number(legacy[1]) * (/^m/i.test(legacy[2]) ? 1 : 1000) : 0;
    return new RelayRateLimitError(relay, message, delay > 0 && Number.isFinite(delay) ? Math.min(delay, MAX_RELAY_RATE_LIMIT_MS) : undefined);
}
/** Normalize a relay WebSocket URL to a canonical map key. */
export function normalizeRelayUrlKey(url) {
    try {
        const raw = url.indexOf('://') === -1 ? `wss://${url}` : url;
        const parsed = new URL(raw);
        if (parsed.protocol === 'http:')
            parsed.protocol = 'ws:';
        else if (parsed.protocol === 'https:')
            parsed.protocol = 'wss:';
        if (parsed.protocol !== 'ws:' && parsed.protocol !== 'wss:') {
            throw new Error(`Invalid relay URL protocol: ${url}`);
        }
        parsed.pathname = parsed.pathname.replace(/\/+/g, '/');
        if (parsed.pathname.endsWith('/'))
            parsed.pathname = parsed.pathname.slice(0, -1);
        if ((parsed.port === '80' && parsed.protocol === 'ws:') || (parsed.port === '443' && parsed.protocol === 'wss:')) {
            parsed.port = '';
        }
        parsed.searchParams.sort();
        parsed.hash = '';
        return parsed.toString();
    }
    catch {
        throw new Error(`Invalid URL: ${url}`);
    }
}
/** Detach callbacks and close a WebSocket without letting Node `ws` emit uncaught pre-open errors. */
export function closeSocketSilently(ws) {
    if (!ws)
        return;
    ws.onopen = null;
    ws.onmessage = null;
    ws.onclose = null;
    ws.onerror = () => { };
    try {
        ws.close();
    }
    catch { /* ignore */ }
}
export function createAuthTemplate(relayUrl, challenge) {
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
export function abortErrorFromSignal(signal) {
    return signal.reason instanceof Error ? signal.reason : new Error('connection aborted');
}
/** Isolate one caller's timeout and AbortSignal around a shared handshake promise. */
export function awaitSharedConnect(url, handshake, options, onRelease) {
    const { timeoutMs, abort: abortSignal } = options;
    return new Promise((resolve, reject) => {
        let settled = false;
        let timer;
        const release = (callerError) => {
            if (settled)
                return;
            settled = true;
            if (timer !== undefined) {
                clearTimeout(timer);
                timer = undefined;
            }
            abortSignal?.removeEventListener('abort', onAbort);
            onRelease(callerError);
        };
        const onAbort = () => {
            const error = abortErrorFromSignal(abortSignal);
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
        handshake.then(() => {
            release();
            resolve();
        }, (error) => {
            release();
            reject(error instanceof Error ? error : new Error(String(error)));
        });
    });
}
