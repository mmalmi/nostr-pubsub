import { FipsTcpEndpoint, State, } from '@fips/tcp';
import { encodeInvWantRecord, InvWantRecordDecoder } from './fips-invwant-record.js';
import { InvWantRecordQueues } from './fips-invwant-tcp-queue.js';
import { fipsInvWantTcpPeerOrderKey } from './fips-invwant-tcp-types.js';
import { abortTcpConnectionIfPresent, closeTcpConnectionIfPresent } from './fips-tcp-cleanup.js';
import { PubsubError } from './types.js';
const STREAM_IO_CHUNK_BYTES = 16 * 1024;
const TCP_POLL_INTERVAL_MS = 15;
const MAX_READY_INPUT_TURNS = 16;
const ACTIVE_STATES = new Set([State.Established, State.CloseWait]);
const CONNECTING_STATES = new Set([
    State.SynSent,
    State.SynReceived,
    State.Established,
    State.CloseWait,
]);
/** Reliable record transport shared with Rust's `WireTcpDriver`. */
export class FipsPubsubTcpTransport {
    options;
    callbacks;
    tcp;
    connections = new Map();
    active = new Map();
    queues;
    inputs = new Map();
    localPeerOrderKey;
    operation = Promise.resolve();
    connecting = new Map();
    timer;
    driveScheduled = false;
    driveNeedsPoll = false;
    readCursor = 0;
    writeCursor = 0;
    flushYielded = false;
    disposed = false;
    constructor(endpoint, localPeerId, options, callbacks, isnSeed = 1n) {
        this.options = options;
        this.callbacks = callbacks;
        validateOptions(options);
        if (localPeerId.trim() === '')
            throw validation('local peer identity must not be empty');
        const notifying = new NotifyingEndpoint(endpoint, () => this.scheduleDrive(false), callbacks.resolvePeer ?? (peerId => peerId));
        this.tcp = new FipsTcpEndpoint(notifying, options.servicePort, {
            receiveBuffer: 0xffff,
            sendBuffer: options.maxQueuedBytesPerPeer,
            maxConnections: options.maxPeers * 2,
            maxConnectionsPerPeer: 2,
        }, isnSeed);
        this.queues = new InvWantRecordQueues({
            serviceNamespace: 'nostr.pubsub',
            serviceVersion: 1,
            servicePort: options.servicePort,
            maxPeers: options.maxPeers,
            maxQueuedRecordsPerPeer: options.maxQueuedRecordsPerPeer,
            maxQueuedBytesPerPeer: options.maxQueuedBytesPerPeer,
            maxIoBytesPerDrive: options.maxIoBytesPerDrive,
        });
        this.localPeerOrderKey = fipsInvWantTcpPeerOrderKey(localPeerId);
    }
    connectPeer(peer, nowMs = Date.now()) {
        this.ensureOpen();
        const existing = this.connecting.get(peer);
        if (existing)
            return existing;
        // Subscription setup and peer notifications can request the same connection
        // before TCP's async connect returns. Share the attempt and serialize it with
        // stream maintenance so no untracked SYN consumes the per-peer capacity.
        const next = this.operation.then(() => this.connectPeerOnce(peer, nowMs));
        this.operation = next.catch(() => undefined);
        const pending = next.finally(() => this.connecting.delete(peer));
        this.connecting.set(peer, pending);
        return pending;
    }
    async connectPeerOnce(peer, nowMs) {
        this.ensureOpen();
        for (const [id, connection] of this.connections) {
            const state = await this.tcp.state(id);
            if (connection.peer === peer && state !== undefined && CONNECTING_STATES.has(state))
                return;
        }
        this.ensurePeerCapacity(peer);
        const id = await transport('connect TCP/FIPS Nostr pubsub peer', this.tcp.connect(peer, nowMs));
        const authenticated = await this.tcp.peer(id);
        if (authenticated !== peer) {
            await abortTcpConnectionIfPresent(this.tcp, id);
            throw storage('outbound TCP/FIPS stream peer identity changed');
        }
        this.connections.set(id, { peer, direction: 'outbound' });
        this.scheduleDrive(false);
    }
    queueFrame(peerId, frame) {
        this.ensureOpen();
        const record = encodeInvWantRecord(frame, this.options.maxFrameBytes);
        this.queues.enqueue([{ peerId, record }]);
        this.scheduleDrive(false);
    }
    abortPeer(peer) {
        this.ensureOpen();
        const next = this.operation.then(() => this.abortPeerOnce(peer));
        this.operation = next.catch(() => undefined);
        return next;
    }
    async abortPeerOnce(peer) {
        if (this.disposed)
            return;
        const ids = [...this.connections]
            .filter(([, connection]) => connection.peer === peer)
            .map(([id]) => id);
        for (const id of ids) {
            await transport('abort TCP/FIPS Nostr pubsub peer', abortTcpConnectionIfPresent(this.tcp, id));
            this.connections.delete(id);
        }
        if (this.active.delete(peer))
            this.callbacks.disconnected(peer);
        this.inputs.delete(peer);
        this.queues.delete(peer);
    }
    connectedPeerIds() { return [...this.active.keys()]; }
    connectedPeerCount() {
        return this.active.size;
    }
    isConnected(peerId) {
        return this.active.has(peerId);
    }
    async idle() {
        this.ensureOpen();
        for (let turn = 0; turn < 4; turn += 1) {
            await this.enqueueDrive(true);
            await Promise.resolve();
        }
    }
    async dispose() {
        if (this.disposed)
            return;
        this.disposed = true;
        if (this.timer !== undefined)
            clearTimeout(this.timer);
        await this.operation;
        const ids = [...this.connections.keys()];
        for (const id of ids) {
            if (await this.tcp.state(id) !== undefined)
                await this.tcp.abort(id).catch(() => undefined);
        }
        this.connections.clear();
        this.active.clear();
        this.inputs.clear();
        this.queues.clear();
        await this.tcp.dispose();
    }
    scheduleDrive(poll) {
        if (this.disposed)
            return;
        this.driveNeedsPoll ||= poll;
        if (this.driveScheduled)
            return;
        this.driveScheduled = true;
        void this.enqueueDrive(false).catch((error) => this.callbacks.error(asError(error)));
    }
    enqueueDrive(poll) {
        const next = this.operation.then(async () => {
            if (this.disposed)
                return;
            const shouldPoll = poll || this.driveNeedsPoll;
            this.driveScheduled = false;
            this.driveNeedsPoll = false;
            if (shouldPoll)
                await transport('poll TCP/FIPS Nostr pubsub transport', this.tcp.poll());
            await this.driveReady(Date.now());
        });
        this.operation = next.catch(() => undefined);
        return next;
    }
    async driveReady(nowMs) {
        try {
            await this.acceptConnections();
            await this.refreshActive();
            await this.readActive(nowMs);
            await this.flushQueues(nowMs);
            await this.finishRemoteCloses(nowMs);
            await this.refreshActive();
            this.callbacks.tick(nowMs);
        }
        finally {
            this.armTimer(Date.now());
        }
    }
    async acceptConnections() {
        for (;;) {
            const id = await this.tcp.accept();
            if (id === undefined)
                return;
            const peer = await this.tcp.peer(id);
            if (peer === undefined) {
                await abortTcpConnectionIfPresent(this.tcp, id);
                continue;
            }
            try {
                this.ensurePeerCapacity(peer);
            }
            catch {
                await abortTcpConnectionIfPresent(this.tcp, id);
                continue;
            }
            if (!this.connections.has(id))
                this.connections.set(id, { peer, direction: 'inbound' });
        }
    }
    async refreshActive() {
        const candidates = new Map();
        for (const [id, connection] of [...this.connections]) {
            const state = await this.tcp.state(id);
            if (state === undefined) {
                this.connections.delete(id);
                continue;
            }
            const authenticated = await this.tcp.peer(id);
            if (authenticated === undefined) {
                this.connections.delete(id);
                continue;
            }
            if (authenticated !== connection.peer) {
                await abortTcpConnectionIfPresent(this.tcp, id);
                this.connections.delete(id);
                throw storage('TCP/FIPS stream peer identity changed');
            }
            if (ACTIVE_STATES.has(state)) {
                const streams = candidates.get(connection.peer) ?? [];
                streams.push([id, connection.direction]);
                candidates.set(connection.peer, streams);
            }
        }
        const next = new Map();
        const extras = [];
        for (const peer of [...candidates.keys()].sort()) {
            const streams = candidates.get(peer);
            if (streams.length > 1) {
                const preferOutbound = this.localPeerOrderKey < fipsInvWantTcpPeerOrderKey(peer);
                streams.sort(([leftId, left], [rightId, right]) => {
                    const leftPreferred = (left === 'outbound') === preferOutbound;
                    const rightPreferred = (right === 'outbound') === preferOutbound;
                    return Number(rightPreferred) - Number(leftPreferred) || leftId - rightId;
                });
            }
            next.set(peer, streams[0][0]);
            extras.push(...streams.slice(1).map(([id]) => id));
        }
        for (const id of extras) {
            await abortTcpConnectionIfPresent(this.tcp, id);
            this.connections.delete(id);
        }
        const previous = this.active;
        this.active = next;
        const changed = new Set([...previous.keys(), ...next.keys()]);
        for (const peer of [...changed].sort()) {
            if (previous.get(peer) === next.get(peer))
                continue;
            this.inputs.delete(peer);
            if (next.has(peer))
                this.queues.restart(peer);
            else
                this.queues.delete(peer);
            if (previous.has(peer))
                this.callbacks.disconnected(peer);
            if (next.has(peer))
                this.callbacks.connected(peer);
        }
    }
    async readActive(nowMs) {
        const entries = [...this.active];
        if (entries.length === 0)
            return;
        const start = this.readCursor % entries.length;
        this.readCursor = (start + 1) % entries.length;
        let byteBudget = this.options.maxIoBytesPerDrive;
        let frameBudget = this.options.maxFramesPerDrive;
        const perPeerBytes = Math.max(STREAM_IO_CHUNK_BYTES, Math.ceil(this.options.maxIoBytesPerDrive / entries.length));
        const perPeerFrames = Math.max(1, Math.ceil(this.options.maxFramesPerDrive / entries.length));
        for (let offset = 0; offset < entries.length; offset += 1) {
            if (byteBudget === 0 || frameBudget === 0)
                break;
            const [peer, id] = entries[(start + offset) % entries.length];
            let peerBytes = Math.min(byteBudget, perPeerBytes);
            let peerFrames = Math.min(frameBudget, perPeerFrames);
            try {
                const decoder = this.inputs.get(peer) ?? new InvWantRecordDecoder(this.options.maxFrameBytes);
                this.inputs.set(peer, decoder);
                for (let turn = 0; turn < MAX_READY_INPUT_TURNS && peerFrames > 0; turn += 1) {
                    const ready = decoder.push(new Uint8Array(), peerFrames);
                    for (const frame of ready) {
                        peerFrames -= 1;
                        frameBudget -= 1;
                        this.deliverFrame(peer, frame);
                    }
                    if (peerFrames === 0 || decoder.hasCompleteRecord || peerBytes === 0)
                        continue;
                    const maximum = Math.min(decoder.remainingCapacity, STREAM_IO_CHUNK_BYTES, peerBytes);
                    if (maximum === 0)
                        break;
                    const bytes = await transport('read TCP/FIPS Nostr pubsub stream', this.tcp.read(id, maximum, nowMs));
                    if (bytes.byteLength === 0)
                        break;
                    peerBytes -= bytes.byteLength;
                    byteBudget -= bytes.byteLength;
                    const frames = decoder.push(bytes, peerFrames);
                    for (const frame of frames) {
                        peerFrames -= 1;
                        frameBudget -= 1;
                        this.deliverFrame(peer, frame);
                    }
                }
            }
            catch (error) {
                this.callbacks.error(asError(error));
                await this.abortPeerOnce(peer);
            }
        }
    }
    deliverFrame(peer, frame) {
        try {
            this.callbacks.frame(peer, frame);
        }
        catch (error) {
            this.callbacks.error(asError(error));
        }
    }
    async flushQueues(nowMs) {
        this.flushYielded = false;
        const entries = [...this.active];
        if (entries.length === 0)
            return;
        const start = this.writeCursor % entries.length;
        this.writeCursor = (start + 1) % entries.length;
        let budget = this.options.maxIoBytesPerDrive;
        const perPeerBytes = Math.max(STREAM_IO_CHUNK_BYTES, Math.ceil(this.options.maxIoBytesPerDrive / entries.length));
        for (let offset = 0; offset < entries.length && budget > 0; offset += 1) {
            const [peer, id] = entries[(start + offset) % entries.length];
            let peerBudget = Math.min(budget, perPeerBytes);
            while (peerBudget > 0) {
                const chunk = this.queues.nextChunk(peer, Math.min(STREAM_IO_CHUNK_BYTES, peerBudget));
                if (chunk === undefined)
                    break;
                const accepted = await transport('write TCP/FIPS Nostr pubsub stream', this.tcp.write(id, chunk, nowMs));
                if (accepted === 0)
                    break;
                peerBudget -= accepted;
                budget -= accepted;
                this.queues.accept(peer, accepted);
            }
        }
        if (budget === 0) {
            this.flushYielded = entries.some(([peer]) => this.queues.has(peer));
        }
    }
    async finishRemoteCloses(nowMs) {
        for (const [peer, id] of this.active) {
            if (await this.tcp.isReadClosed(id) && !this.queues.has(peer)) {
                await closeTcpConnectionIfPresent(this.tcp, id, nowMs);
            }
        }
    }
    armTimer(nowMs = Date.now()) {
        if (this.timer !== undefined)
            clearTimeout(this.timer);
        if (this.disposed || (this.connections.size === 0 && this.queues.snapshot().records === 0)) {
            this.timer = undefined;
            return;
        }
        let nextAt;
        if (this.flushYielded) {
            nextAt = nowMs + 1;
        }
        else {
            const tcpEndpoint = this.tcp;
            nextAt = typeof tcpEndpoint.nextPollAt === 'function'
                ? tcpEndpoint.nextPollAt(nowMs)
                : nowMs + TCP_POLL_INTERVAL_MS;
            const tickAt = this.callbacks.nextTickAt?.(nowMs);
            if (tickAt !== undefined && (nextAt === undefined || tickAt < nextAt))
                nextAt = tickAt;
        }
        if (nextAt === undefined) {
            this.timer = undefined;
            return;
        }
        const delayMs = Math.max(1, nextAt - nowMs);
        this.timer = setTimeout(() => {
            this.timer = undefined;
            this.scheduleDrive(true);
        }, delayMs);
        const timer = this.timer;
        timer.unref?.();
    }
    ensurePeerCapacity(peer) {
        const peers = new Set([...this.connections.values()].map((connection) => connection.peer));
        if (!peers.has(peer) && peers.size >= this.options.maxPeers) {
            throw storage(`TCP/FIPS Nostr pubsub peer limit is ${this.options.maxPeers}`);
        }
    }
    ensureOpen() {
        if (this.disposed)
            throw storage('TCP/FIPS Nostr pubsub transport is disposed');
    }
}
class NotifyingEndpoint {
    endpoint;
    received;
    resolvePeer;
    constructor(endpoint, received, resolvePeer) {
        this.endpoint = endpoint;
        this.received = received;
        this.resolvePeer = resolvePeer;
    }
    registerService(port, handler) {
        return this.endpoint.registerService(port, async (context) => {
            const peerId = this.resolvePeer(context.src, context.peerId);
            if (peerId === undefined)
                return;
            // The link and session can report opposite parities of the same authenticated Nostr key.
            await handler(peerId === context.src ? context : { ...context, src: peerId });
            this.received();
        });
    }
    sendDatagram(args) {
        // TCP may flush a record queued before its peer was revoked.
        if (this.resolvePeer(args.dst) !== args.dst)
            return Promise.reject(storage('FIPS pubsub peer is no longer admitted'));
        return this.endpoint.sendDatagram(args);
    }
}
function validateOptions(options) {
    for (const [name, value] of Object.entries(options)) {
        if (!Number.isSafeInteger(value) || value <= 0) {
            throw validation(`${name} must be a positive safe integer`);
        }
    }
    if (options.maxPeers * 2 > Number.MAX_SAFE_INTEGER) {
        throw validation('TCP connection limit overflows');
    }
}
async function transport(context, operation) {
    try {
        return await operation;
    }
    catch (error) {
        throw storage(`${context}: ${asError(error).message}`);
    }
}
function asError(error) {
    return error instanceof Error ? error : new Error(String(error));
}
function validation(message) {
    return PubsubError.validation(message);
}
function storage(message) {
    return PubsubError.storage(message);
}
