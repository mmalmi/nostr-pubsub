/** Candidate dispatch index only; the caller still applies every original filter. */
export class RuntimeInterests {
    wildcard = new Set();
    byId = new Map();
    byAuthor = new Map();
    byKind = new Map();
    byTag = new Map();
    memberships = new Map();
    add(value, filters) {
        this.remove(value);
        const membership = { wildcard: false, value };
        let idSet;
        let authorSet;
        let kindSet;
        let tagPairs;
        for (let i = 0; i < filters.length; i++) {
            const filter = filters[i];
            if (filter.ids?.length && filter.ids.every((id) => id.length === 64)) {
                idSet ??= new Set();
                for (const id of filter.ids)
                    idSet.add(id);
                continue;
            }
            const tagged = smallestTagEntry(filter);
            if (tagged) {
                tagPairs ??= new Map();
                let vals = tagPairs.get(tagged[0]);
                if (!vals) {
                    vals = new Set();
                    tagPairs.set(tagged[0], vals);
                }
                for (const v of tagged[1])
                    if (typeof v === 'string')
                        vals.add(v);
                continue;
            }
            if (filter.authors?.length && filter.authors.every((author) => author.length === 64)) {
                authorSet ??= new Set();
                for (const author of filter.authors)
                    authorSet.add(author);
                continue;
            }
            if (filter.kinds?.length) {
                kindSet ??= new Set();
                for (const kind of filter.kinds)
                    kindSet.add(kind);
                continue;
            }
            membership.wildcard = true;
        }
        if (membership.wildcard)
            this.wildcard.add(value);
        if (idSet?.size) {
            membership.ids = [...idSet];
            for (const id of membership.ids)
                addToBucket(this.byId, id, value);
        }
        if (authorSet?.size) {
            membership.authors = [...authorSet];
            for (const author of membership.authors)
                addToBucket(this.byAuthor, author, value);
        }
        if (kindSet?.size) {
            membership.kinds = [...kindSet];
            for (const kind of membership.kinds)
                addToBucket(this.byKind, kind, value);
        }
        if (tagPairs?.size) {
            const list = [];
            for (const [name, vals] of tagPairs) {
                let nameMap = this.byTag.get(name);
                if (!nameMap) {
                    nameMap = new Map();
                    this.byTag.set(name, nameMap);
                }
                for (const v of vals) {
                    addToBucket(nameMap, v, value);
                    list.push([name, v]);
                }
            }
            membership.tags = list;
        }
        this.memberships.set(value, membership);
    }
    remove(value) {
        const membership = this.memberships.get(value);
        if (!membership)
            return;
        this.memberships.delete(value);
        if (membership.wildcard)
            this.wildcard.delete(value);
        if (membership.ids)
            for (const id of membership.ids)
                removeFromBucket(this.byId, id, value);
        if (membership.authors)
            for (const author of membership.authors)
                removeFromBucket(this.byAuthor, author, value);
        if (membership.kinds)
            for (const kind of membership.kinds)
                removeFromBucket(this.byKind, kind, value);
        if (membership.tags) {
            for (const [name, v] of membership.tags) {
                const nameMap = this.byTag.get(name);
                if (nameMap) {
                    removeFromBucket(nameMap, v, value);
                    if (!nameMap.size)
                        this.byTag.delete(name);
                }
            }
        }
    }
    /** Fast candidate set for a full event with zero string concatenation. */
    candidates(event) {
        let single;
        let combined;
        const include = (bucket) => {
            if (!bucket || bucket.size === 0)
                return;
            if (combined !== undefined) {
                for (const item of bucket)
                    combined.add(item);
            }
            else if (single === undefined) {
                single = bucket;
            }
            else if (single !== bucket) {
                combined = new Set(single);
                for (const item of bucket)
                    combined.add(item);
            }
        };
        if (this.wildcard.size)
            include(this.wildcard);
        if (this.byId.size)
            include(this.byId.get(event.id));
        if (this.byAuthor.size)
            include(this.byAuthor.get(event.pubkey));
        if (this.byKind.size)
            include(this.byKind.get(event.kind));
        if (this.byTag.size) {
            const tags = event.tags;
            for (let i = 0; i < tags.length; i++) {
                const tag = tags[i];
                if (!Array.isArray(tag) || tag.length < 2)
                    continue;
                const nameMap = this.byTag.get(tag[0]);
                if (nameMap)
                    include(nameMap.get(tag[1]));
            }
        }
        return combined ?? single ?? EMPTY_SET;
    }
    /** Candidate set for a pre-parse header (includes any tag-indexed entries since tags are not parsed yet). */
    candidatesForHeader(header) {
        let single;
        let combined;
        const include = (bucket) => {
            if (!bucket || bucket.size === 0)
                return;
            if (combined !== undefined) {
                for (const item of bucket)
                    combined.add(item);
            }
            else if (single === undefined) {
                single = bucket;
            }
            else if (single !== bucket) {
                combined = new Set(single);
                for (const item of bucket)
                    combined.add(item);
            }
        };
        if (this.wildcard.size)
            include(this.wildcard);
        if (this.byId.size)
            include(this.byId.get(header.id));
        if (this.byAuthor.size)
            include(this.byAuthor.get(header.pubkey));
        if (this.byKind.size)
            include(this.byKind.get(header.kind));
        if (this.byTag.size) {
            for (const nameMap of this.byTag.values()) {
                for (const bucket of nameMap.values())
                    include(bucket);
            }
        }
        return combined ?? single ?? EMPTY_SET;
    }
}
const EMPTY_SET = new Set();
function addToBucket(map, key, value) {
    let bucket = map.get(key);
    if (!bucket) {
        bucket = new Set();
        map.set(key, bucket);
    }
    bucket.add(value);
}
function removeFromBucket(map, key, value) {
    const bucket = map.get(key);
    if (bucket && bucket.delete(value) && !bucket.size)
        map.delete(key);
}
function smallestTagEntry(filter) {
    let bestName;
    let bestValues;
    for (const key in filter) {
        if (!key.startsWith('#') || !Object.prototype.hasOwnProperty.call(filter, key))
            continue;
        const value = filter[key];
        if (!Array.isArray(value) || value.length === 0)
            continue;
        if (bestValues === undefined || value.length < bestValues.length) {
            bestName = key.slice(1);
            bestValues = value;
        }
    }
    return bestName !== undefined && bestValues !== undefined ? [bestName, bestValues] : undefined;
}
