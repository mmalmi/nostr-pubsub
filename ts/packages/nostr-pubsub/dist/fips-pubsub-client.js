import { publicFeedId } from './fips-feed-sync.js';
import { FipsFeedSubscriptions } from './fips-feed-subscriptions.js';
import { FipsPrivacyRolePolicy } from './fips-privacy-role.js';
import { FipsPublicationReceipts } from './fips-publication-receipts.js';
import { FipsRetainedReplay } from './fips-pubsub-retained.js';
import { cloneFilter } from './filter.js';
import { verifyNostrEvent } from './types.js';
import { FIPS_NOSTR_PUBSUB_SERVICE_PORT, FipsPubsubWireCodec } from './wire.js';
import { FipsPubsubTcpTransport } from './fips-pubsub-tcp-transport.js';
import { FipsPubsubInvWantState } from './fips-pubsub-invwant.js';
import { FipsPubsubEventCache, acceptEvent, acceptInventory, answerWant, inventoryMessage, replayLocalSubscription, retryPendingWants, } from './fips-pubsub-client-protocol.js';
import { clientError, createClientPeerSubscriptionStore, normalizeAllowedKinds, admittedFipsPeers, authenticatedPeerId, normalizePeerId, parseConnectionEvent, validateClientLimits, } from './fips-pubsub-client-support.js';
export const FIPS_NOSTR_PUBSUB_CAPABILITY = 'nostr.pubsub/1';
export class FipsNostrPubsubClient {
    limits;
    codec;
    privacy;
    receipts = new FipsPublicationReceipts();
    acceptAnonymous;
    node;
    localPeerId;
    peers;
    allowedKinds;
    onError;
    peerSubscriptions;
    subscriptions = new Map();
    events;
    retained;
    invWant;
    feeds;
    pending = new Set();
    transport;
    removePeerListener;
    removeSessionListener;
    nextSubscriptionId = 1;
    constructor(options) {
        this.privacy = new FipsPrivacyRolePolicy(options.role, options.receiverPublicAuthors);
        this.acceptAnonymous = options.acceptAnonymousPublications === true;
        this.node = options.node;
        this.localPeerId = normalizePeerId(options.localPeerId) ?? '';
        if (this.localPeerId === '')
            throw clientError('localPeerId must be a compressed FIPS key');
        this.peers = options.peers;
        options.observeConnections?.(() => this.transport?.connectedPeerIds() ?? []);
        this.onError = options.onError ?? (() => { });
        this.limits = validateClientLimits(options.limits);
        this.invWant = new FipsPubsubInvWantState(this.limits.maxActiveSubscriptions * this.limits.maxReplayEvents, this.limits.maxPeers);
        this.events = new FipsPubsubEventCache(this.limits.maxCachedEvents);
        this.codec = new FipsPubsubWireCodec(this.limits.maxFrameBytes);
        this.feeds = new FipsFeedSubscriptions(this.subscriptions, this.limits, event => this.privacy.canExport(event), (peer, msg) => this.background(this.send(peer, msg), { operation: 'send', peerId: peer }), async () => { await this.transport?.idle(); });
        this.allowedKinds = normalizeAllowedKinds(options.allowedKinds);
        this.peerSubscriptions = createClientPeerSubscriptionStore(this.limits);
        this.retained = new FipsRetainedReplay(this.events, options.retainedEventReader, this.limits.maxReplayEvents, this.limits.maxHops, (event) => this.admitEvent(event), (peer, id, event) => this.privacy.canExport(event) && this.currentPeers().includes(peer) && this.peerSubscriptions.matchingSubscriptions(peer, event).some((sub) => sub.subscriptionId === id), (peer, message) => this.send(peer, message));
    }
    start() {
        if (this.transport !== undefined)
            return this;
        const maxQueuedRecordsPerPeer = this.limits.maxActiveSubscriptions
            + this.limits.maxReplayEvents + 1;
        this.transport = new FipsPubsubTcpTransport(this.node, this.localPeerId, {
            servicePort: FIPS_NOSTR_PUBSUB_SERVICE_PORT,
            maxPeers: this.limits.maxPeers,
            maxFrameBytes: this.limits.maxFrameBytes,
            maxQueuedRecordsPerPeer,
            maxQueuedBytesPerPeer: (this.limits.maxFrameBytes + 4) * maxQueuedRecordsPerPeer,
            maxIoBytesPerDrive: 512 * 1024,
            maxFramesPerDrive: this.limits.receiveBatchSize,
        }, {
            resolvePeer: (route, peerId) => this.resolvePeer(route, peerId),
            frame: (peerId, frame) => this.handleFrame(peerId, frame),
            connected: (peerId) => this.handleTransportConnected(peerId),
            disconnected: (peerId) => this.handleTransportDisconnected(peerId),
            tick: (nowMs) => this.retryPendingWants(nowMs),
            nextTickAt: (nowMs) => {
                const a = this.invWant.nextDeadlineMs(nowMs, 500), b = this.feeds.wants.nextDeadlineMs(nowMs, 500);
                return a === undefined ? b : b === undefined ? a : Math.min(a, b);
            },
            error: (error) => this.report(error, { operation: 'receive' }),
        });
        this.removePeerListener = this.node.on?.('peer', (event) => this.handlePeerEvent(event));
        this.removeSessionListener = this.node.on?.('session', (event) => this.handlePeerEvent(event));
        this.refreshPeers();
        return this;
    }
    async stop() {
        this.feeds.disconnect();
        this.receipts.close();
        this.retained.close();
        for (const subscriptionId of [...this.subscriptions.keys()]) {
            this.closeSubscription(subscriptionId);
        }
        // A departed peer can reject the final flush; always dispose the TCP transport.
        await this.idle().catch((error) => this.report(error, { operation: 'send' }));
        this.removePeerListener?.();
        this.removePeerListener = undefined;
        this.removeSessionListener?.();
        this.removeSessionListener = undefined;
        const transport = this.transport;
        this.transport = undefined;
        await transport?.dispose();
        this.peerSubscriptions = createClientPeerSubscriptionStore(this.limits);
        this.events.clear();
        this.invWant.clear();
    }
    subscribe(filters, handler, feed) {
        this.requireStarted();
        if (this.subscriptions.size >= this.limits.maxActiveSubscriptions) {
            throw clientError(`active subscription limit is ${this.limits.maxActiveSubscriptions}`);
        }
        if (filters.length === 0 || filters.length > this.limits.maxFiltersPerSubscription) {
            throw clientError(`subscription requires 1..${this.limits.maxFiltersPerSubscription} filters`);
        }
        this.privacy.filters(filters);
        const id = `ts-${this.nextSubscriptionId.toString(36)}`;
        this.nextSubscriptionId += 1;
        const normalized = this.normalizedFilters(id, filters);
        const subscription = {
            id,
            filters: normalized,
            handler,
            feed, wireIds: new Map(), opened: new Set(),
            peers: new Set(),
            pendingPeers: new Set(),
            recentIds: new Set(),
            recentOrder: [],
        };
        this.subscriptions.set(id, subscription);
        this.refreshSubscriptionPeers(subscription);
        if (!feed)
            replayLocalSubscription(this.events, subscription, this.limits.maxReplayEvents, this.limits.maxCachedEvents, (error) => this.report(error, { operation: 'event-handler', subscriptionId: id }));
        let closed = false;
        return {
            id,
            close: () => {
                if (closed)
                    return;
                closed = true;
                this.closeSubscription(id);
            },
        };
    }
    async publish(event) {
        this.requireStarted();
        const verified = this.admitEvent(event);
        this.privacy.publication(verified);
        const publication = this.feeds.publication(verified);
        const peers = this.currentPeers();
        if (peers.length === 0)
            throw clientError('no admitted FIPS pubsub peers are available');
        if (!this.events.remember(verified, undefined, this.limits.maxHops) && (!publication || this.feeds.sent.has(publication)))
            return;
        if (publication)
            this.feeds.sent.add(publication);
        const deliveries = peers.flatMap((peerId) => {
            const subscriptionIds = this.peerSubscriptions
                .matchingSubscriptions(peerId, verified)
                .map((subscription) => subscription.subscriptionId);
            return subscriptionIds.length === 0
                ? []
                : [{ peerId, message: inventoryMessage(verified, subscriptionIds, this.limits.maxHops) }];
        });
        if (deliveries.length === 0)
            return;
        const results = await Promise.all(deliveries.map(async ({ peerId, message }) => {
            try {
                await this.track(this.send(peerId, message));
                return true;
            }
            catch (error) {
                this.report(error, { operation: 'send', peerId });
                return false;
            }
        }));
        if (!results.some(Boolean)) {
            if (publication)
                this.feeds.sent.delete(publication);
            throw clientError('all FIPS pubsub inventory deliveries failed');
        }
    }
    async publishWithReceipt(event, options = {}) {
        this.requireStarted();
        const verified = this.admitEvent(event);
        this.privacy.assertPublisher(verified);
        const peers = this.currentPeers();
        for (const peer of peers)
            this.connectPeer(peer);
        return this.receipts.publish(verified, peers, (peer, message) => this.send(peer, message), options);
    }
    refreshPeers() {
        for (const subscription of this.subscriptions.values()) {
            this.refreshSubscriptionPeers(subscription);
        }
    }
    peerSubscriptionCount(peerId) { return this.peerSubscriptions.peerSubscriptionCount(peerId.toLowerCase()); }
    activeSubscriptionCount() { return this.subscriptions.size; }
    validateSubscriptionFilters(filters) { this.privacy.filters(filters); }
    async idle() {
        for (let turn = 0; turn < 4; turn += 1) {
            while (this.pending.size > 0)
                await Promise.allSettled([...this.pending]);
            await this.transport?.idle();
        }
    }
    handleFrame(sourcePeer, frame) {
        const peerId = normalizePeerId(sourcePeer);
        if (peerId === undefined || !this.currentPeers().includes(peerId)) {
            this.report(clientError('dropped a frame outside admitted nostr.pubsub/1 peers'), {
                operation: 'receive',
                peerId,
            });
            return;
        }
        let message;
        try {
            message = this.codec.decodeFrame(frame);
            if (message.type === 'event')
                this.admitEvent(message.event);
        }
        catch (error) {
            this.report(error, { operation: 'receive', peerId });
            return;
        }
        if (message.type === 'ok') {
            this.receipts.receive(peerId, message.eventId, message.accepted, message.message);
            return;
        }
        if (message.type === 'sync') {
            if (this.privacy.ignoresRequests)
                return;
            this.background(this.feeds.control(peerId, message), { operation: 'receive', peerId });
            return;
        }
        if (this.privacy.ignoresRequests && ['req', 'want'].includes(message.type))
            return;
        if (message.type === 'req') {
            if (!this.feeds.accepts(peerId, message.subscriptionId, message.filters))
                return;
            try {
                const evicted = this.peerSubscriptions.upsertFilters(peerId, message.subscriptionId, message.filters);
                if (evicted)
                    this.feeds.retireRemote(peerId, evicted.subscriptionId);
            }
            catch (error) {
                this.report(error, { operation: 'receive', peerId });
                return;
            }
            if (publicFeedId.test(message.subscriptionId)) {
                this.background(this.feeds.offer(peerId, message.subscriptionId, message.filters), { operation: 'send', peerId });
                return;
            }
            this.background(this.retained.replay(peerId, message.subscriptionId, message.filters), { operation: 'send', peerId, subscriptionId: message.subscriptionId });
            return;
        }
        if (message.type === 'close') {
            this.feeds.retireRemote(peerId, message.subscriptionId);
            this.peerSubscriptions.remove(peerId, message.subscriptionId);
            return;
        }
        if (message.type === 'inv') {
            if (this.privacy.role === 'publisher')
                return;
            const feeds = message.subscriptionIds.filter(id => publicFeedId.test(id) && this.feeds.lookup(peerId, id));
            acceptInventory(this.protocolContext(feeds.length ? this.feeds.wants : this.invWant), peerId, feeds.length ? { ...message, subscriptionIds: feeds } : message);
            return;
        }
        if (message.type === 'want') {
            answerWant(this.protocolContext(), peerId, message.eventId);
            return;
        }
        if (message.subscriptionId === undefined) {
            if (!this.acceptAnonymous) {
                this.report(clientError('unsolicited event requires a subscription id'), { operation: 'receive', peerId });
                return;
            }
            if (this.events.remember(message.event, peerId, this.limits.maxHops))
                this.forwardEvent(message.event, peerId, this.limits.maxHops);
            this.background(this.send(peerId, { type: 'ok', eventId: message.event.id, accepted: true, message: '' }), { operation: 'send', peerId });
            return;
        }
        acceptEvent(this.protocolContext(publicFeedId.test(message.subscriptionId) ? this.feeds.wants : this.invWant), peerId, message);
    }
    forwardEvent(event, sourcePeer, hopLimit) {
        if (hopLimit === 0)
            return;
        for (const peerId of this.currentPeers()) {
            if (peerId === sourcePeer)
                continue;
            const subscriptionIds = this.peerSubscriptions
                .matchingSubscriptions(peerId, event)
                .map((subscription) => subscription.subscriptionId);
            if (subscriptionIds.length === 0)
                continue;
            this.background(this.send(peerId, inventoryMessage(event, subscriptionIds, hopLimit)), { operation: 'send', peerId });
        }
    }
    retryPendingWants(nowMs) {
        retryPendingWants(this.protocolContext(), nowMs);
        retryPendingWants(this.protocolContext(this.feeds.wants), nowMs);
    }
    protocolContext(invWant = this.invWant) {
        return {
            maxActiveSubscriptions: this.limits.maxActiveSubscriptions,
            maxHops: this.limits.maxHops,
            invWant,
            events: this.events,
            validSubscriptionIds: (peer, ids, eventId) => this.feeds.validIds(peer, ids, eventId),
            eventForWant: (peerId, eventId) => {
                const offered = this.feeds.answer(peerId, eventId);
                if (offered)
                    return offered;
                const cached = this.events.get(eventId);
                if (!cached || !this.privacy.canExport(cached.event))
                    return undefined;
                const subscription = this.peerSubscriptions.matchingSubscriptions(peerId, cached.event)
                    .find(sub => !publicFeedId.test(sub.subscriptionId));
                return subscription && { subscriptionId: subscription.subscriptionId, event: cached.event };
            },
            deliverEvent: (peerId, event, ids) => this.feeds.deliver(peerId, event, ids, (error, subscriptionId) => this.report(error, { operation: 'event-handler', peerId, subscriptionId })),
            forwardEvent: (peerId, event, hopLimit) => this.forwardEvent(event, peerId, hopLimit),
            send: (peerId, message) => this.background(this.send(peerId, message), {
                operation: 'send',
                peerId,
            }),
        };
    }
    normalizedFilters(subscriptionId, filters) {
        const decoded = this.codec.decodeFrame(this.codec.encodeFrame({
            type: 'req',
            subscriptionId,
            filters: filters.map(cloneFilter),
        }));
        if (decoded.type !== 'req')
            throw clientError('failed to normalize subscription filters');
        return decoded.filters;
    }
    refreshSubscriptionPeers(subscription) {
        const current = new Set(this.currentPeers());
        for (const peerId of [...subscription.peers]) {
            if (!current.has(peerId))
                subscription.peers.delete(peerId);
        }
        for (const peerId of [...subscription.pendingPeers]) {
            if (!current.has(peerId))
                subscription.pendingPeers.delete(peerId);
        }
        for (const peerId of current) {
            if (subscription.peers.has(peerId) || subscription.pendingPeers.has(peerId))
                continue;
            subscription.pendingPeers.add(peerId);
            if (this.transport?.isConnected(peerId))
                this.queueSubscriptionRequest(subscription, peerId);
            else
                this.connectPeer(peerId);
        }
    }
    connectPeer(peerId) {
        const transport = this.transport;
        if (transport === undefined)
            return;
        this.background(transport.connectPeer(peerId).catch((error) => {
            for (const subscription of this.subscriptions.values()) {
                subscription.pendingPeers.delete(peerId);
            }
            throw error;
        }), { operation: 'send', peerId });
    }
    queueSubscriptionRequest(subscription, peerId) {
        this.background(this.sendSubscriptionRequest(subscription, peerId), { operation: 'send', peerId, subscriptionId: subscription.id });
    }
    async sendSubscriptionRequest(subscription, peerId) {
        const wireId = subscription.feed ? (subscription.feed.snapshot().length ? 'wf1-' : 'cf1-') + subscription.id : subscription.id;
        subscription.wireIds.set(peerId, wireId);
        try {
            await this.send(peerId, {
                type: 'req',
                subscriptionId: wireId,
                filters: subscription.filters,
            });
            const remainsActive = this.subscriptions.get(subscription.id) === subscription;
            const remainsAdmitted = this.currentPeers().includes(peerId);
            const remainsPending = subscription.pendingPeers.has(peerId);
            if (remainsActive && remainsAdmitted && remainsPending) {
                subscription.peers.add(peerId);
                return;
            }
            await this.send(peerId, { type: 'close', subscriptionId: wireId });
        }
        finally {
            subscription.pendingPeers.delete(peerId);
        }
    }
    closeSubscription(subscriptionId) {
        const subscription = this.subscriptions.get(subscriptionId);
        if (subscription === undefined)
            return;
        this.subscriptions.delete(subscriptionId);
        if (subscription.feed)
            this.feeds.retireLocal(subscription.feed);
        for (const id of new Set(subscription.wireIds.values()))
            (subscription.feed ? this.feeds.wants : this.invWant).removeSubscription(id);
        for (const peerId of subscription.peers) {
            this.background(this.send(peerId, { type: 'close', subscriptionId: subscription.wireIds.get(peerId) }), {
                operation: 'send',
                peerId,
                subscriptionId,
            });
        }
    }
    admitEvent(event) {
        const verified = verifyNostrEvent(event);
        if (this.allowedKinds !== undefined && !this.allowedKinds.has(verified.kind)) {
            throw clientError(`event kind ${verified.kind} is not admitted`);
        }
        return verified;
    }
    currentPeers() {
        return [...admittedFipsPeers(this.peers(), this.limits.maxPeers).values()].sort();
    }
    resolvePeer(route, peerId) {
        const id = authenticatedPeerId(route, peerId);
        return id === undefined ? undefined : admittedFipsPeers(this.peers(), this.limits.maxPeers).get(id);
    }
    send(peerId, message) {
        const transport = this.transport;
        if (transport === undefined)
            return Promise.reject(clientError('client is not started'));
        try {
            let inventory;
            if (message.type === 'inv') {
                const allowed = this.feeds.inventory(peerId, message, this.events.get(message.eventId)?.event);
                if (!allowed)
                    return Promise.resolve();
                message = allowed.message;
                inventory = allowed.event;
            }
            this.privacy.outbound(message, inventory);
            transport.queueFrame(peerId, this.codec.encodeFrame(message));
            return Promise.resolve();
        }
        catch (error) {
            return Promise.reject(error);
        }
    }
    background(task, context) {
        void this.track(task).catch((error) => this.report(error, context));
    }
    track(task) {
        this.pending.add(task);
        void task.finally(() => this.pending.delete(task)).catch(() => { });
        return task;
    }
    handlePeerEvent(event) {
        const parsed = parseConnectionEvent(event);
        if (parsed === undefined)
            return;
        if (parsed.connected)
            this.refreshPeers();
        else
            this.dropPeer(this.resolvePeer(parsed.peerId) ?? parsed.peerId);
    }
    dropPeer(peerId) {
        void this.transport?.abortPeer(peerId).catch((error) => {
            this.report(error, { operation: 'receive', peerId });
        });
        this.handleTransportDisconnected(peerId, false);
    }
    handleTransportConnected(peerId) {
        if (!this.currentPeers().includes(peerId)) {
            void this.transport?.abortPeer(peerId);
            return;
        }
        for (const subscription of this.subscriptions.values()) {
            if (!subscription.peers.has(peerId)) {
                subscription.pendingPeers.add(peerId);
                this.queueSubscriptionRequest(subscription, peerId);
            }
        }
    }
    handleTransportDisconnected(peerId, reconnect = true) {
        this.feeds.disconnect(peerId);
        this.peerSubscriptions.removePeer(peerId);
        for (const subscription of this.subscriptions.values()) {
            subscription.peers.delete(peerId);
            subscription.wireIds.delete(peerId);
            subscription.opened.delete(peerId);
            if (reconnect && this.currentPeers().includes(peerId))
                subscription.pendingPeers.add(peerId);
            else
                subscription.pendingPeers.delete(peerId);
        }
        this.invWant.dropPeer(peerId);
        if (reconnect && this.currentPeers().includes(peerId))
            this.connectPeer(peerId);
    }
    requireStarted() {
        if (this.transport === undefined)
            throw clientError('client is not started');
    }
    report(error, context) {
        this.onError(error instanceof Error ? error : new Error(String(error)), context);
    }
}
