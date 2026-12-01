import { meshEventJsonBytes, } from './mesh-codec.js';
import { PeerBehaviorTracker } from './mesh-behavior.js';
import { meshPeer, selectMeshPeers } from './mesh-peer.js';
import { BoundedEventCache } from './mesh-resources.js';
import { clamp, requireEventId, requireKind, requireNow, requireUnsignedByte, retainMap, retainOrder, routeHasProvider, saturatingAdd, send, validation, } from './mesh-state.js';
import { INVALID_MESSAGE_PENALTY, MAX_UPSTREAM_PROVIDERS_PER_EVENT, UNSERVED_INVENTORY_PENALTY, VALID_FRAME_REWARD, defaultInvWantMeshOptions, normalizeInvWantMeshOptions, } from './mesh-types.js';
import { copyVerifiedNostrEvent, verifyNostrEvent } from './types.js';
import { compareUtf8 } from './utf8-order.js';
export { defaultInvWantMeshOptions };
/** Transport-neutral bounded inv/want state machine matching Rust's `InvWantMesh`. */
export class InvWantMesh {
    options;
    cachedEvents;
    seenInventories = new Map();
    seenOrder = [];
    deliveredEvents = new Map();
    deliveredOrder = [];
    upstreamRoutes = new Map();
    pendingDownstream = new Map();
    pendingPeerCount = 0;
    wantForwarded = new Map();
    peerBehaviors = new PeerBehaviorTracker();
    prunedAtMs = -1;
    constructor(options = {}) {
        this.options = normalizeInvWantMeshOptions(options);
        this.cachedEvents = new BoundedEventCache(this.options.maxCachedEvents, this.options.maxCachedEventBytes, this.options.eventTtlMs);
    }
    retainedState() {
        return {
            cachedEvents: this.cachedEvents.size,
            cachedEventBytes: this.cachedEvents.payloadBytes,
            seenInventories: this.seenInventories.size,
            deliveredEvents: this.deliveredEvents.size,
            upstreamRoutes: this.upstreamRoutes.size,
            transportDisruptedRoutePeers: [...this.upstreamRoutes.values()]
                .reduce((total, route) => total + route.transportDisruptedPeerIds.size, 0),
            pendingEvents: this.pendingDownstream.size,
            pendingPeers: this.pendingPeerCount,
            forwardedWants: this.wantForwarded.size,
            peerBehaviors: this.peerBehaviors.size,
        };
    }
    peerBehaviorScore(peerId) {
        return this.peerBehaviors.score(peerId);
    }
    peerBehaviorObservation(peerId) {
        return this.peerBehaviors.observation(peerId);
    }
    recordInvalidMessage(peerId) {
        this.peerBehaviors.record(peerId, INVALID_MESSAGE_PENALTY, 'invalidMessages');
    }
    /** Prune expired state and score requested inventories that were never served. */
    maintain(nowMs) {
        requireNow(nowMs);
        this.prune(nowMs);
    }
    dismissFrame(peerId, eventId) {
        const route = this.upstreamRoutes.get(eventId);
        if (route !== undefined && routeHasProvider(route, peerId)) {
            route.fulfilled = true;
            route.deliveredPeerIds.add(peerId);
            route.transportDisruptedPeerIds.clear();
            this.removePendingEvent(eventId);
        }
    }
    /** Mark a locally confirmed request failure; another want clears it. */
    recordTransportDisruption(peerId, eventId) {
        const route = this.upstreamRoutes.get(eventId);
        if (route === undefined || route.fulfilled || !routeHasProvider(route, peerId))
            return false;
        const before = route.transportDisruptedPeerIds.size;
        route.transportDisruptedPeerIds.add(peerId);
        return route.transportDisruptedPeerIds.size !== before;
    }
    publish(event, peers, nowMs) {
        return this.publishEvent(event, peers, nowMs, false);
    }
    /** Publish an event whose signature was already checked at the trust boundary. */
    publishVerified(event, peers, nowMs) {
        return this.publishEvent(event, peers, nowMs, true);
    }
    /** Restore verified durable state without manufacturing transport traffic. */
    seedVerified(event, nowMs) {
        requireNow(nowMs);
        this.prune(nowMs);
        const { verified, payloadBytes } = this.acceptEvent(event, true);
        this.cachedEvents.store(verified, payloadBytes, this.options.maxHops, nowMs);
    }
    /** Replay bounded cached inventories after a peer connects or reconnects. */
    replayCachedToPeer(peerId, nowMs) {
        requireNow(nowMs);
        this.prune(nowMs);
        return this.cachedEvents.orderedEventsForReplay(peerId).map(({ event, payloadBytes, remainingHopLimit }) => send(peerId, {
            type: 'inventory',
            eventId: event.id,
            eventKind: event.kind,
            payloadBytes,
            hopLimit: remainingHopLimit,
        }));
    }
    publishEvent(event, peers, nowMs, alreadyVerified) {
        requireNow(nowMs);
        this.prune(nowMs);
        const { verified, payloadBytes } = this.acceptEvent(event, alreadyVerified);
        this.cachedEvents.store(verified, payloadBytes, this.options.maxHops, nowMs);
        if (!this.rememberInventory(verified.id, nowMs))
            return [];
        return this.sendToSelectedPeers(peers, undefined, {
            type: 'inventory',
            eventId: verified.id,
            eventKind: verified.kind,
            payloadBytes,
            hopLimit: this.options.maxHops,
        });
    }
    replayToPeer(event, peerId, nowMs) {
        return this.replayEventToPeer(event, peerId, nowMs, false);
    }
    /** Replay a verified event without repeating signature verification. */
    replayVerifiedToPeer(event, peerId, nowMs) {
        return this.replayEventToPeer(event, peerId, nowMs, true);
    }
    replayEventToPeer(event, peerId, nowMs, alreadyVerified) {
        requireNow(nowMs);
        this.prune(nowMs);
        const { verified, payloadBytes } = this.acceptEvent(event, alreadyVerified);
        this.cachedEvents.store(verified, payloadBytes, this.options.maxHops, nowMs);
        return [send(peerId, {
                type: 'inventory',
                eventId: verified.id,
                eventKind: verified.kind,
                payloadBytes,
                hopLimit: this.options.maxHops,
            })];
    }
    receive(sourcePeer, message, peers, nowMs) {
        requireNow(nowMs);
        this.prune(nowMs);
        try {
            switch (message.type) {
                case 'inventory':
                    return this.receiveInventory(sourcePeer, message, nowMs);
                case 'want':
                    return this.receiveWant(sourcePeer, message.eventId, nowMs);
                case 'frame':
                    return this.receiveFrame(sourcePeer, message.eventId, message.event, peers, nowMs, false);
            }
        }
        catch (error) {
            this.recordInvalidMessage(sourcePeer);
            throw error;
        }
    }
    /** Admit a frame already verified by event policy at the trust boundary. */
    receiveVerifiedFrame(sourcePeer, eventId, event, peers, nowMs) {
        requireNow(nowMs);
        this.prune(nowMs);
        try {
            return this.receiveFrame(sourcePeer, eventId, event, peers, nowMs, true);
        }
        catch (error) {
            this.recordInvalidMessage(sourcePeer);
            throw error;
        }
    }
    receiveInventory(sourcePeer, message, nowMs) {
        requireEventId(message.eventId);
        this.validateKind(message.eventKind);
        if (message.payloadBytes === 0)
            throw validation('inv/want payload size must be greater than zero');
        this.validateEventLength(message.payloadBytes);
        requireUnsignedByte(message.hopLimit, 'hop limit');
        if (message.hopLimit === 0)
            return [];
        if (message.hopLimit > this.options.maxHops) {
            throw validation(`inv/want hop limit ${message.hopLimit} exceeds local maximum ${this.options.maxHops}`);
        }
        if (this.cachedEvents.has(message.eventId) || this.deliveredEvents.has(message.eventId))
            return [];
        if ((this.seenInventories.get(message.eventId) ?? 0) > nowMs) {
            const route = this.upstreamRoutes.get(message.eventId);
            if (route === undefined || route.fulfilled)
                return [];
            const claim = route.providers.get(sourcePeer);
            if (claim !== undefined) {
                if (claim.eventKind !== message.eventKind || claim.payloadBytes !== message.payloadBytes) {
                    throw validation('retried inv/want inventory changed kind or size');
                }
                claim.hopLimit = Math.max(claim.hopLimit, message.hopLimit);
            }
            else {
                if (route.providers.size >= MAX_UPSTREAM_PROVIDERS_PER_EVENT || this.peerUnfulfilledLimitReached(sourcePeer))
                    return [];
                route.providers.set(sourcePeer, { eventKind: message.eventKind, payloadBytes: message.payloadBytes, hopLimit: message.hopLimit });
                const extendedExpiry = saturatingAdd(nowMs, this.options.routeTtlMs);
                route.expiresAtMs = extendedExpiry;
                this.seenInventories.set(message.eventId, extendedExpiry);
                this.wantForwarded.set(message.eventId, extendedExpiry);
            }
            route.transportDisruptedPeerIds.delete(sourcePeer);
            return [send(sourcePeer, { type: 'want', eventId: message.eventId })];
        }
        if (this.peerUnfulfilledLimitReached(sourcePeer))
            return [];
        this.rememberInventory(message.eventId, nowMs);
        const expiresAtMs = saturatingAdd(nowMs, this.options.routeTtlMs);
        if (!this.upstreamRoutes.has(message.eventId)) {
            this.upstreamRoutes.set(message.eventId, {
                peerId: sourcePeer,
                providers: new Map([[sourcePeer, { eventKind: message.eventKind, payloadBytes: message.payloadBytes, hopLimit: message.hopLimit }]]),
                deliveredPeerIds: new Set(),
                transportDisruptedPeerIds: new Set(),
                expiresAtMs,
                fulfilled: false,
            });
        }
        this.wantForwarded.set(message.eventId, expiresAtMs);
        return [send(sourcePeer, { type: 'want', eventId: message.eventId })];
    }
    receiveWant(sourcePeer, eventId, nowMs) {
        requireEventId(eventId);
        if (this.cachedEvents.has(eventId)) {
            const cached = this.cachedEvents.serveWant(eventId, sourcePeer);
            return cached !== undefined ? [send(sourcePeer, { type: 'frame', eventId, event: cached })] : [];
        }
        const route = this.upstreamRoutes.get(eventId);
        if (route === undefined || route.fulfilled)
            return [];
        let pending = this.pendingDownstream.get(eventId);
        if (pending === undefined) {
            pending = { peers: new Set(), expiresAtMs: saturatingAdd(nowMs, this.options.routeTtlMs) };
            this.pendingDownstream.set(eventId, pending);
        }
        if (pending.peers.size < this.options.maxPendingPeersPerEvent && !pending.peers.has(sourcePeer)) {
            pending.peers.add(sourcePeer);
            this.pendingPeerCount += 1;
        }
        if ((this.wantForwarded.get(eventId) ?? 0) > nowMs)
            return [];
        route.transportDisruptedPeerIds.delete(route.peerId);
        this.wantForwarded.set(eventId, route.expiresAtMs);
        return [send(route.peerId, { type: 'want', eventId })];
    }
    receiveFrame(sourcePeer, eventId, event, peers, nowMs, alreadyVerified) {
        requireEventId(eventId);
        const route = this.upstreamRoutes.get(eventId);
        if (route === undefined)
            throw validation('unsolicited inv/want frame');
        const claim = this.wantForwarded.has(eventId) ? route.providers.get(sourcePeer) : undefined;
        if (claim === undefined)
            throw validation('inv/want frame was not requested from source');
        if (route.fulfilled && route.deliveredPeerIds.has(sourcePeer))
            return [];
        const { verified, payloadBytes } = this.acceptEvent(event, alreadyVerified);
        if (verified.id !== eventId)
            throw validation('inv/want frame id does not match signed event id');
        if (claim.eventKind !== verified.kind || claim.payloadBytes !== payloadBytes) {
            throw validation('inv/want frame does not match announced kind or payload size');
        }
        if (route.fulfilled) {
            route.deliveredPeerIds.add(sourcePeer);
            return [];
        }
        route.fulfilled = true;
        route.deliveredPeerIds.add(sourcePeer);
        route.transportDisruptedPeerIds.clear();
        for (const [peer, peerClaim] of route.providers) {
            if (peer !== sourcePeer && (peerClaim.eventKind !== verified.kind || peerClaim.payloadBytes !== payloadBytes)) {
                this.recordInvalidMessage(peer);
            }
        }
        const actions = [];
        const firstDelivery = this.rememberDelivered(eventId, nowMs);
        if (firstDelivery) {
            this.peerBehaviors.record(sourcePeer, VALID_FRAME_REWARD, 'validFrames');
            actions.push({ type: 'deliver', sourcePeer, event: verified });
        }
        const pending = this.removePendingEvent(eventId);
        if (pending !== undefined) {
            for (const peerId of [...pending.peers].sort(compareUtf8)) {
                actions.push(send(peerId, { type: 'frame', eventId, event: verified }));
            }
        }
        const remainingHops = Math.max(0, claim.hopLimit - 1);
        if (firstDelivery && remainingHops > 0) {
            actions.push(...this.sendToSelectedPeers(peers, sourcePeer, {
                type: 'inventory', eventId, eventKind: verified.kind, payloadBytes, hopLimit: remainingHops,
            }));
        }
        this.cachedEvents.store(verified, payloadBytes, remainingHops, nowMs);
        return actions;
    }
    /** Admit by signature (unless already verified), kind and size; the encoded size is measured once. */
    acceptEvent(event, alreadyVerified) {
        const verified = alreadyVerified ? copyVerifiedNostrEvent(event) : verifyNostrEvent(event);
        this.validateKind(verified.kind);
        const payloadBytes = meshEventJsonBytes(verified);
        this.validateEventLength(payloadBytes);
        return { verified, payloadBytes };
    }
    validateKind(kind) {
        requireKind(kind);
        if (this.options.allowedKinds !== undefined && !this.options.allowedKinds.has(kind)) {
            throw validation(`unsupported Nostr event kind ${kind}`);
        }
    }
    validateEventLength(length) {
        if (!Number.isSafeInteger(length) ||
            length < 0 ||
            length > 0xffff_ffff ||
            length > this.options.maxEventBytes) {
            throw validation(`inv/want event is ${length} bytes, maximum is ${this.options.maxEventBytes}`);
        }
    }
    peerUnfulfilledLimitReached(peerId) {
        if (this.options.maxSeenEvents < 16)
            return false;
        const limit = Math.floor(this.options.maxSeenEvents / 4);
        let count = 0;
        for (const route of this.upstreamRoutes.values()) {
            if (!route.fulfilled && route.providers.has(peerId) && ++count >= limit)
                return true;
        }
        return false;
    }
    rememberInventory(eventId, nowMs) {
        if ((this.seenInventories.get(eventId) ?? 0) > nowMs)
            return false;
        if (!this.seenInventories.has(eventId)) {
            while (this.seenInventories.size >= this.options.maxSeenEvents) {
                const oldest = this.seenOrder.shift();
                if (oldest === undefined)
                    break;
                this.seenInventories.delete(oldest);
                const evicted = this.upstreamRoutes.get(oldest);
                this.upstreamRoutes.delete(oldest);
                if (evicted !== undefined && !evicted.fulfilled) {
                    for (const peerId of evicted.providers.keys()) {
                        if (!evicted.transportDisruptedPeerIds.has(peerId)) {
                            this.peerBehaviors.record(peerId, UNSERVED_INVENTORY_PENALTY, 'unservedInventories');
                        }
                    }
                }
                this.removePendingEvent(oldest);
                this.wantForwarded.delete(oldest);
            }
            this.seenOrder.push(eventId);
        }
        this.seenInventories.set(eventId, saturatingAdd(nowMs, this.options.routeTtlMs));
        return true;
    }
    removePendingEvent(eventId) {
        const pending = this.pendingDownstream.get(eventId);
        if (pending === undefined)
            return undefined;
        this.pendingDownstream.delete(eventId);
        this.pendingPeerCount -= pending.peers.size;
        return pending;
    }
    rememberDelivered(eventId, nowMs) {
        if (this.deliveredEvents.has(eventId))
            return false;
        this.deliveredOrder.push(eventId);
        while (this.deliveredEvents.size >= this.options.maxSeenEvents) {
            const oldest = this.deliveredOrder.shift();
            if (oldest === undefined)
                break;
            this.deliveredEvents.delete(oldest);
        }
        this.deliveredEvents.set(eventId, saturatingAdd(nowMs, this.options.eventTtlMs));
        return true;
    }
    sendToSelectedPeers(peers, excludedPeer, message) {
        return selectMeshPeers(this.peersWithBehavior(peers), excludedPeer, this.options.fanout, this.options.unknownPeerReserve).map((peer) => send(peer.id, message));
    }
    peersWithBehavior(peers) {
        return peers.map((peer) => {
            const local = this.peerBehaviorScore(peer.id);
            if (peer.qualityScore !== undefined && local !== undefined) {
                return meshPeer(peer.id, clamp(peer.qualityScore + local, -100, 100));
            }
            return meshPeer(peer.id, peer.qualityScore ?? local);
        });
    }
    prune(nowMs) {
        // Every expiry written since a prune at this time is later than it, so a repeat finds nothing.
        if (nowMs === this.prunedAtMs && nowMs < Number.MAX_SAFE_INTEGER)
            return;
        this.prunedAtMs = nowMs;
        for (const route of this.upstreamRoutes.values()) {
            if (route.fulfilled || route.expiresAtMs > nowMs)
                continue;
            for (const peerId of route.providers.keys()) {
                if (!route.transportDisruptedPeerIds.has(peerId))
                    this.peerBehaviors.record(peerId, UNSERVED_INVENTORY_PENALTY, 'unservedInventories');
            }
        }
        this.cachedEvents.prune(nowMs);
        if (retainMap(this.seenInventories, (expiry) => expiry > nowMs))
            retainOrder(this.seenOrder, this.seenInventories);
        if (retainMap(this.deliveredEvents, (expiry) => expiry > nowMs))
            retainOrder(this.deliveredOrder, this.deliveredEvents);
        retainMap(this.upstreamRoutes, (route) => route.expiresAtMs > nowMs);
        retainMap(this.pendingDownstream, (pending, eventId) => pending.expiresAtMs > nowMs && this.upstreamRoutes.has(eventId));
        this.pendingPeerCount = [...this.pendingDownstream.values()]
            .reduce((total, pending) => total + pending.peers.size, 0);
        retainMap(this.wantForwarded, (expiry, eventId) => expiry > nowMs && this.upstreamRoutes.has(eventId));
    }
}
//# sourceMappingURL=mesh.js.map