import { cloneFilter, subscriptionFiltersMatch } from './filter.js';
import { PubsubError } from './types.js';
import { compareUtf8 } from './utf8-order.js';
const utf8Encoder = new TextEncoder();
const MAX_SUBSCRIPTION_ID_BYTES = 256;
const MAX_SUBSCRIPTION_REQ_BYTES = 64 * 1024;
const MAX_PEER_REQ_BYTES = 256 * 1024;
const MAX_TOTAL_REQ_BYTES = 16 * 1024 * 1024;
export function defaultPubsubSubscriptionLimits() {
    return {
        maxPeers: 1024,
        maxSubscriptionsPerPeer: 64,
        maxFiltersPerSubscription: 16,
    };
}
export function createPeerSubscription(subscriptionId, filters) {
    return { subscriptionId, filters: filters.map(cloneFilter) };
}
class PeerSubscriptionSet {
    subscriptions = new Map();
    bytesBySubscription = new Map();
    order = [];
    totalBytes = 0;
    upsert(subscription, bytes, limits) {
        const subscriptionId = subscription.subscriptionId;
        removeFromArray(this.order, subscriptionId);
        this.order.push(subscriptionId);
        const oldBytes = this.bytesBySubscription.get(subscriptionId) ?? 0;
        const replaced = this.subscriptions.has(subscriptionId);
        this.subscriptions.set(subscriptionId, subscription);
        this.bytesBySubscription.set(subscriptionId, bytes);
        this.totalBytes = this.totalBytes - oldBytes + bytes;
        let deltaBytes = bytes - oldBytes;
        const evicted = replaced ? undefined : this.evictOldestOverLimit(limits.maxSubscriptionsPerPeer);
        if (evicted !== undefined)
            deltaBytes -= evicted.bytes;
        return { evicted: evicted?.subscription, deltaBytes };
    }
    remove(subscriptionId) {
        removeFromArray(this.order, subscriptionId);
        const removed = this.subscriptions.get(subscriptionId);
        if (removed === undefined)
            return undefined;
        const bytes = this.bytesBySubscription.get(subscriptionId) ?? 0;
        this.subscriptions.delete(subscriptionId);
        this.bytesBySubscription.delete(subscriptionId);
        this.totalBytes -= bytes;
        return { subscription: removed, bytes };
    }
    isEmpty() {
        return this.subscriptions.size === 0;
    }
    evictOldestOverLimit(limit) {
        while (this.subscriptions.size > limit) {
            const subscriptionId = this.order.shift();
            if (subscriptionId === undefined)
                break;
            const removed = this.subscriptions.get(subscriptionId);
            if (removed !== undefined) {
                const bytes = this.bytesBySubscription.get(subscriptionId) ?? 0;
                this.subscriptions.delete(subscriptionId);
                this.bytesBySubscription.delete(subscriptionId);
                this.totalBytes -= bytes;
                return { subscription: removed, bytes };
            }
        }
        return undefined;
    }
}
export class PubsubPeerSubscriptionStore {
    limitsValue;
    peers = new Map();
    peerOrder = [];
    totalBytes = 0;
    constructor(limits = defaultPubsubSubscriptionLimits()) {
        this.limitsValue = { ...limits };
    }
    limits() {
        return { ...this.limitsValue };
    }
    peerCount() {
        return this.peers.size;
    }
    subscriptionCount() {
        let count = 0;
        for (const peer of this.peers.values()) {
            count += peer.subscriptions.size;
        }
        return count;
    }
    peerSubscriptionCount(peerId) {
        return this.peers.get(peerId)?.subscriptions.size ?? 0;
    }
    applyClientMessage(peerId, message) {
        if (!Array.isArray(message))
            return 'ignored';
        if (message[0] === 'REQ' && typeof message[1] === 'string') {
            const rawFilters = message.slice(2);
            if (rawFilters.length === 0 || !rawFilters.every(isFilterLike)) {
                throw PubsubError.validation('REQ requires at least one valid filter object');
            }
            const filters = rawFilters.map((filter) => cloneFilter(filter));
            this.upsertFilters(peerId, message[1], filters);
            return 'subscribed';
        }
        if (message[0] === 'CLOSE' && typeof message[1] === 'string') {
            this.remove(peerId, message[1]);
            return 'closed';
        }
        return 'ignored';
    }
    upsertFilters(peerId, subscriptionId, filters) {
        return this.upsert(peerId, createPeerSubscription(subscriptionId, filters));
    }
    upsert(peerId, subscription) {
        const addedBytes = this.validate(peerId, subscription);
        const isNewPeer = !this.peers.has(peerId);
        this.touchPeer(peerId);
        if (isNewPeer) {
            this.evictPeersOverLimit();
        }
        let peer = this.peers.get(peerId);
        if (peer === undefined) {
            peer = new PeerSubscriptionSet();
            this.peers.set(peerId, peer);
        }
        const { evicted, deltaBytes } = peer.upsert(subscription, addedBytes, this.limitsValue);
        this.totalBytes += deltaBytes;
        return evicted;
    }
    remove(peerId, subscriptionId) {
        const peer = this.peers.get(peerId);
        const removed = peer?.remove(subscriptionId);
        if (removed !== undefined)
            this.totalBytes -= removed.bytes;
        if (peer?.isEmpty()) {
            this.removePeer(peerId);
        }
        return removed?.subscription;
    }
    removePeer(peerId) {
        removeFromArray(this.peerOrder, peerId);
        const peer = this.peers.get(peerId);
        if (peer !== undefined)
            this.totalBytes -= peer.totalBytes;
        this.peers.delete(peerId);
        return peer === undefined
            ? []
            : [...peer.subscriptions.values()].sort(compareSubscriptionsById);
    }
    peerInterest(peerId, event) {
        const peer = this.peers.get(peerId);
        if (peer === undefined)
            return 'unknown';
        for (const subscription of peer.subscriptions.values()) {
            if (subscriptionFiltersMatch(subscription.filters, event)) {
                return 'subscribed';
            }
        }
        return 'unsubscribed';
    }
    matchingSubscriptions(peerId, event) {
        const peer = this.peers.get(peerId);
        if (peer === undefined)
            return [];
        return [...peer.subscriptions.values()]
            .filter((subscription) => subscriptionFiltersMatch(subscription.filters, event))
            .sort(compareSubscriptionsById);
    }
    interestedPeers(event) {
        return [...this.peers.entries()]
            .filter(([, peer]) => {
            for (const subscription of peer.subscriptions.values()) {
                if (subscriptionFiltersMatch(subscription.filters, event))
                    return true;
            }
            return false;
        })
            .map(([peerId]) => peerId)
            .sort(compareUtf8);
    }
    validate(peerId, subscription) {
        if (this.limitsValue.maxPeers === 0) {
            throw PubsubError.validation('peer subscription store maxPeers must be greater than zero');
        }
        if (this.limitsValue.maxSubscriptionsPerPeer === 0) {
            throw PubsubError.validation('peer subscription store maxSubscriptionsPerPeer must be greater than zero');
        }
        if (utf8Encoder.encode(subscription.subscriptionId).byteLength > MAX_SUBSCRIPTION_ID_BYTES) {
            throw PubsubError.validation(`subscription id exceeds ${MAX_SUBSCRIPTION_ID_BYTES} bytes`);
        }
        if (subscription.filters.length > this.limitsValue.maxFiltersPerSubscription) {
            throw PubsubError.validation(`subscription ${subscription.subscriptionId} has ${subscription.filters.length} filters, limit is ${this.limitsValue.maxFiltersPerSubscription}`);
        }
        for (const filter of subscription.filters)
            validateFilterShape(filter);
        const addedBytes = utf8Encoder.encode(JSON.stringify(['REQ', subscription.subscriptionId, ...subscription.filters])).byteLength;
        if (addedBytes > MAX_SUBSCRIPTION_REQ_BYTES) {
            throw PubsubError.validation(`subscription ${subscription.subscriptionId} encoded REQ exceeds ${MAX_SUBSCRIPTION_REQ_BYTES} bytes`);
        }
        const existingPeer = this.peers.get(peerId);
        const replacedBytes = existingPeer?.bytesBySubscription.get(subscription.subscriptionId) ?? 0;
        const evictedSubBytes = existingPeer !== undefined &&
            !existingPeer.subscriptions.has(subscription.subscriptionId) &&
            existingPeer.subscriptions.size >= this.limitsValue.maxSubscriptionsPerPeer
            ? existingPeer.bytesBySubscription.get(existingPeer.order[0]) ?? 0
            : 0;
        const peerBytesAfter = (existingPeer?.totalBytes ?? 0) - replacedBytes - evictedSubBytes + addedBytes;
        if (peerBytesAfter > MAX_PEER_REQ_BYTES) {
            throw PubsubError.validation(`peer retained subscriptions exceed ${MAX_PEER_REQ_BYTES} bytes`);
        }
        const evictedPeerBytes = existingPeer === undefined && this.peers.size >= this.limitsValue.maxPeers
            ? this.peers.get(this.peerOrder[0])?.totalBytes ?? 0
            : 0;
        if (this.totalBytes - replacedBytes - evictedSubBytes - evictedPeerBytes + addedBytes > MAX_TOTAL_REQ_BYTES) {
            throw PubsubError.validation(`total retained subscriptions exceed ${MAX_TOTAL_REQ_BYTES} bytes`);
        }
        return addedBytes;
    }
    touchPeer(peerId) {
        removeFromArray(this.peerOrder, peerId);
        this.peerOrder.push(peerId);
    }
    evictPeersOverLimit() {
        while (this.peers.size >= this.limitsValue.maxPeers) {
            const peerId = this.peerOrder.shift();
            if (peerId === undefined)
                break;
            const removed = this.peers.get(peerId);
            if (removed !== undefined) {
                this.totalBytes -= removed.totalBytes;
                this.peers.delete(peerId);
                break;
            }
        }
    }
}
function validateFilterShape(filter) {
    if (!isFilterLike(filter))
        throw PubsubError.validation('subscription filter must be an object');
    if (filter.ids !== undefined && (!Array.isArray(filter.ids) || filter.ids.some((v) => typeof v !== 'string'))) {
        throw PubsubError.validation('filter ids must be a string array');
    }
    if (filter.authors !== undefined && (!Array.isArray(filter.authors) || filter.authors.some((v) => typeof v !== 'string'))) {
        throw PubsubError.validation('filter authors must be a string array');
    }
    if (filter.kinds !== undefined && (!Array.isArray(filter.kinds) || filter.kinds.some((v) => !Number.isSafeInteger(v) || v < 0 || v > 65_535))) {
        throw PubsubError.validation('filter kinds must be an array of valid kind integers');
    }
    if (filter.search !== undefined && typeof filter.search !== 'string') {
        throw PubsubError.validation('filter search must be a string');
    }
    for (const key of ['since', 'until', 'limit']) {
        const val = filter[key];
        if (val !== undefined && (!Number.isSafeInteger(val) || val < 0)) {
            throw PubsubError.validation(`filter ${key} must be a non-negative safe integer`);
        }
    }
    for (const [key, value] of Object.entries(filter)) {
        if (!key.startsWith('#') || value === undefined)
            continue;
        if (!Array.isArray(value) || value.some((v) => typeof v !== 'string')) {
            throw PubsubError.validation(`filter ${key} must be a string array`);
        }
    }
}
function removeFromArray(values, value) {
    let index = values.indexOf(value);
    while (index !== -1) {
        values.splice(index, 1);
        index = values.indexOf(value);
    }
}
function compareSubscriptionsById(left, right) {
    return compareUtf8(left.subscriptionId, right.subscriptionId);
}
function isFilterLike(value) {
    return value !== null && typeof value === 'object' && !Array.isArray(value);
}
//# sourceMappingURL=subscription.js.map