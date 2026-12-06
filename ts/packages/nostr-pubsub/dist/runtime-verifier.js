function tagsEqual(cached, candidate) {
    if (!Array.isArray(candidate) || candidate.length !== cached.length)
        return false;
    for (let i = 0; i < cached.length; i++) {
        const a = cached[i];
        const b = candidate[i];
        if (!Array.isArray(b) || b.length !== a.length)
            return false;
        for (let j = 0; j < a.length; j++) {
            if (b[j] !== a[j])
                return false;
        }
    }
    return true;
}
function snapshotTags(tags) {
    const copy = new Array(tags.length);
    let bytes = 0;
    for (let i = 0; i < tags.length; i++) {
        const row = tags[i];
        const rowCopy = new Array(row.length);
        for (let j = 0; j < row.length; j++) {
            const item = row[j];
            rowCopy[j] = item;
            bytes += item.length * 2;
        }
        copy[i] = rowCopy;
    }
    return { copy, bytes };
}
/**
 * Bound duplicate verification work without trusting event IDs or public verified
 * markers, and without serializing every event to JSON on cache checks.
 */
export function boundedVerifier(verify, maxEntries = 8_192, maxBytes = 8 * 1024 * 1024) {
    const known = new Map();
    let retainedBytes = 0;
    return (event) => {
        const cached = known.get(event.id);
        if (cached !== undefined
            && cached.pubkey === event.pubkey
            && cached.created_at === event.created_at
            && cached.kind === event.kind
            && cached.sig === event.sig
            && cached.content === event.content
            && tagsEqual(cached.tags, event.tags)) {
            known.delete(event.id);
            known.set(event.id, cached);
            return true;
        }
        if (!verify(event))
            return false;
        const { copy: tags, bytes: tagBytes } = snapshotTags(event.tags);
        const entryBytes = (event.id.length + event.pubkey.length + event.sig.length + event.content.length) * 2 + tagBytes + 64;
        if (entryBytes > maxBytes)
            return true;
        const previous = known.get(event.id);
        if (previous)
            retainedBytes -= previous.bytes;
        known.delete(event.id);
        known.set(event.id, {
            pubkey: event.pubkey,
            created_at: event.created_at,
            kind: event.kind,
            sig: event.sig,
            content: event.content,
            tags,
            bytes: entryBytes,
        });
        retainedBytes += entryBytes;
        while (known.size > maxEntries || retainedBytes > maxBytes) {
            const oldestId = known.keys().next().value;
            retainedBytes -= known.get(oldestId).bytes;
            known.delete(oldestId);
        }
        return true;
    };
}
