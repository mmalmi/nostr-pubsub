/**
 * Sound, zero-allocation top-level JSON scanner for incoming NIP-01 `["EVENT", subId, {...}]`
 * WebSocket frames. Extracts `{ subId, id, pubkey, kind, created_at }` before `JSON.parse`
 * without decoding or unescaping `content` or `tags`, and falls back (`null`) on any escaped,
 * malformed, or non-EVENT frame so standard `JSON.parse` always handles edge cases safely.
 */
const HEX_LUT = new Int8Array(128).fill(-1);
for (let i = 0; i < 10; i++)
    HEX_LUT[48 + i] = i;
for (let i = 0; i < 6; i++)
    HEX_LUT[97 + i] = 10 + i;
function isLowerHex64At(s, start) {
    const end = start + 64;
    if (end > s.length)
        return false;
    for (let i = start; i < end; i++) {
        const code = s.charCodeAt(i);
        if (code > 127 || HEX_LUT[code] < 0)
            return false;
    }
    return true;
}
function hasBackslash(s, start, end) {
    for (let i = start; i < end; i++) {
        if (s.charCodeAt(i) === 92)
            return true;
    }
    return false;
}
function skipWs(s, pos) {
    const len = s.length;
    while (pos < len) {
        const c = s.charCodeAt(pos);
        if (c !== 32 && c !== 9 && c !== 10 && c !== 13)
            break;
        pos++;
    }
    return pos;
}
function skipJsonString(s, pos) {
    const len = s.length;
    pos++; // opening '"'
    while (pos < len) {
        const q = s.indexOf('"', pos);
        if (q === -1)
            return -1;
        let backslashes = 0;
        for (let j = q - 1; j >= pos && s.charCodeAt(j) === 92; j--)
            backslashes++;
        if ((backslashes & 1) === 0)
            return q + 1;
        pos = q + 1;
    }
    return -1;
}
function skipJsonValue(s, pos) {
    const len = s.length;
    pos = skipWs(s, pos);
    if (pos >= len)
        return -1;
    const ch = s.charCodeAt(pos);
    if (ch === 34)
        return skipJsonString(s, pos);
    if (ch === 91 || ch === 123) {
        let depth = 1;
        pos++;
        while (pos < len && depth > 0) {
            const c = s.charCodeAt(pos);
            if (c === 34) {
                pos = skipJsonString(s, pos);
                if (pos === -1)
                    return -1;
                continue;
            }
            if (c === 91 || c === 123)
                depth++;
            else if (c === 93 || c === 125)
                depth--;
            pos++;
        }
        return depth === 0 ? pos : -1;
    }
    while (pos < len) {
        const c = s.charCodeAt(pos);
        if (c === 44 || c === 125 || c === 93 || c === 32 || c === 9 || c === 10 || c === 13)
            break;
        pos++;
    }
    return pos;
}
function readUnsignedInt(s, pos, max) {
    const len = s.length;
    let value = 0;
    let digits = 0;
    while (pos < len) {
        const d = s.charCodeAt(pos) - 48;
        if (d < 0 || d > 9)
            break;
        value = value * 10 + d;
        if (value > max)
            return null;
        digits++;
        pos++;
    }
    if (digits === 0)
        return null;
    // Bail out on fractional/exponential numbers (e.g. 1e2 or 1.5) so JSON.parse handles them.
    if (pos < len) {
        const next = s.charCodeAt(pos);
        if (next === 46 || next === 101 || next === 69)
            return null;
    }
    return { value, next: pos };
}
/**
 * Extract the top-level event header from a raw relay `EVENT` JSON frame without calling
 * `JSON.parse`. Returns `null` for non-`EVENT` frames or any non-trivial JSON syntax.
 */
export function extractRawEventHeader(json) {
    const len = json.length;
    let pos = skipWs(json, 0);
    if (pos >= len || json.charCodeAt(pos) !== 91)
        return null; // '['
    pos = skipWs(json, pos + 1);
    if (!json.startsWith('"EVENT"', pos))
        return null;
    pos = skipWs(json, pos + 7);
    if (pos >= len || json.charCodeAt(pos) !== 44)
        return null; // ','
    pos = skipWs(json, pos + 1);
    if (pos >= len || json.charCodeAt(pos) !== 34)
        return null; // '"'
    const subStart = pos + 1;
    const subEnd = json.indexOf('"', subStart);
    if (subEnd === -1)
        return null;
    // Bail out on escaped subscription IDs without scanning past subEnd.
    if (hasBackslash(json, subStart, subEnd))
        return null;
    const subId = json.slice(subStart, subEnd);
    pos = skipWs(json, subEnd + 1);
    if (pos >= len || json.charCodeAt(pos) !== 44)
        return null; // ','
    pos = skipWs(json, pos + 1);
    if (pos >= len || json.charCodeAt(pos) !== 123)
        return null; // '{'
    pos++;
    let id = '';
    let pubkey = '';
    let kind = -1;
    let createdAt = -1;
    let seenMask = 0;
    while (pos < len && seenMask !== 0b1111) {
        pos = skipWs(json, pos);
        if (pos >= len)
            return null;
        let c = json.charCodeAt(pos);
        if (c === 125)
            break; // '}'
        if (c === 44) {
            pos = skipWs(json, pos + 1);
            if (pos >= len)
                return null;
            c = json.charCodeAt(pos);
        }
        if (c !== 34)
            return null;
        const keyStart = pos + 1;
        const keyEnd = json.indexOf('"', keyStart);
        if (keyEnd === -1)
            return null;
        if (hasBackslash(json, keyStart, keyEnd))
            return null;
        const keyLen = keyEnd - keyStart;
        pos = skipWs(json, keyEnd + 1);
        if (pos >= len || json.charCodeAt(pos) !== 58)
            return null; // ':'
        pos = skipWs(json, pos + 1);
        if (keyLen === 2 && json.startsWith('id', keyStart)) {
            if ((seenMask & 1) !== 0)
                return null;
            if (json.charCodeAt(pos) !== 34 || json.charCodeAt(pos + 65) !== 34 || !isLowerHex64At(json, pos + 1))
                return null;
            id = json.slice(pos + 1, pos + 65);
            pos += 66;
            seenMask |= 1;
        }
        else if (keyLen === 6 && json.startsWith('pubkey', keyStart)) {
            if ((seenMask & 2) !== 0)
                return null;
            if (json.charCodeAt(pos) !== 34 || json.charCodeAt(pos + 65) !== 34 || !isLowerHex64At(json, pos + 1))
                return null;
            pubkey = json.slice(pos + 1, pos + 65);
            pos += 66;
            seenMask |= 2;
        }
        else if (keyLen === 4 && json.startsWith('kind', keyStart)) {
            if ((seenMask & 4) !== 0)
                return null;
            const parsed = readUnsignedInt(json, pos, 65_535);
            if (!parsed)
                return null;
            kind = parsed.value;
            pos = parsed.next;
            seenMask |= 4;
        }
        else if (keyLen === 10 && json.startsWith('created_at', keyStart)) {
            if ((seenMask & 8) !== 0)
                return null;
            const parsed = readUnsignedInt(json, pos, Number.MAX_SAFE_INTEGER);
            if (!parsed)
                return null;
            createdAt = parsed.value;
            pos = parsed.next;
            seenMask |= 8;
        }
        else {
            pos = skipJsonValue(json, pos);
            if (pos === -1)
                return null;
        }
    }
    return seenMask === 0b1111 ? { subId, id, pubkey, kind, created_at: createdAt } : null;
}
export function resolvePredicate(override, fallback, name) {
    if (override === null)
        return undefined;
    const candidate = override ?? fallback;
    if (candidate !== undefined && typeof candidate !== 'function') {
        throw new TypeError(`${name} must be a function, null, or undefined`);
    }
    return candidate;
}
export function runPredicate(predicate, arg, onError, extra) {
    try {
        return Boolean(extra === undefined ? predicate(arg) : predicate(arg, extra));
    }
    catch (error) {
        try {
            onError?.(error instanceof Error ? error : new Error(String(error)));
        }
        catch { /* consumer errors do not stop network processing */ }
        return false;
    }
}
export function predicateChecker(arg, onError, extra) {
    let firstFn;
    let firstOk = false;
    let extraMap;
    return (predicate) => {
        if (predicate === firstFn)
            return firstOk;
        if (extraMap?.has(predicate))
            return extraMap.get(predicate);
        const ok = runPredicate(predicate, arg, onError, extra);
        if (firstFn === undefined) {
            firstFn = predicate;
            firstOk = ok;
        }
        else
            (extraMap ??= new Map([[firstFn, firstOk]])).set(predicate, ok);
        return ok;
    };
}
export function isRawEventShape(event) {
    if (event === null || typeof event !== 'object')
        return false;
    const candidate = event;
    if (typeof candidate.id !== 'string' || candidate.id.length !== 64
        || typeof candidate.pubkey !== 'string' || candidate.pubkey.length !== 64
        || typeof candidate.sig !== 'string' || candidate.sig.length !== 128
        || typeof candidate.content !== 'string'
        || !Number.isSafeInteger(candidate.created_at) || candidate.created_at < 0
        || !Number.isSafeInteger(candidate.kind) || candidate.kind < 0 || candidate.kind > 65_535
        || !Array.isArray(candidate.tags))
        return false;
    const tags = candidate.tags;
    for (let i = 0; i < tags.length; i++)
        if (!Array.isArray(tags[i]))
            return false;
    return true;
}
