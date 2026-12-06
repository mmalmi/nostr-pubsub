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
