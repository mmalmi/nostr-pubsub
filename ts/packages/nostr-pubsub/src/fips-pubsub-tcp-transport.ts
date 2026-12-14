import {
  FipsTcpEndpoint,
  State,
  type ConnectionId,
  type FipsDatagramEndpoint,
  type FipsServiceContext,
} from '@fips/tcp';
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

type Direction = 'inbound' | 'outbound';

interface TrackedConnection {
  peer: string;
  direction: Direction;
}

export interface FipsPubsubTcpTransportOptions {
  servicePort: number;
  maxPeers: number;
  maxFrameBytes: number;
  maxQueuedRecordsPerPeer: number;
  maxQueuedBytesPerPeer: number;
  maxIoBytesPerDrive: number;
  maxFramesPerDrive: number;
}

export interface FipsPubsubTcpTransportCallbacks {
  /** Return the admitted peer ID used for the TCP tuple, or reject before allocating state. */
  resolvePeer?(route: string, peerId?: string): string | undefined;
  frame(peerId: string, frame: Uint8Array): void;
  connected(peerId: string): void;
  disconnected(peerId: string): void;
  tick(nowMs: number): void;
  /** Earliest timestamp at which `tick` has pending work, or `undefined` when idle. */
  nextTickAt?(nowMs: number): number | undefined;
  error(error: Error): void;
}

/** Reliable record transport shared with Rust's `WireTcpDriver`. */
export class FipsPubsubTcpTransport {
  private readonly tcp: FipsTcpEndpoint;
  private readonly connections = new Map<ConnectionId, TrackedConnection>();
  private active = new Map<string, ConnectionId>();
  private readonly queues: InvWantRecordQueues;
  private readonly inputs = new Map<string, InvWantRecordDecoder>();
  private readonly localPeerOrderKey: string;
  private operation: Promise<void> = Promise.resolve();
  private readonly connecting = new Map<string, Promise<void>>();
  private timer?: ReturnType<typeof setTimeout>;
  private driveScheduled = false;
  private driveNeedsPoll = false;
  private readCursor = 0;
  private writeCursor = 0;
  private flushYielded = false;
  private disposed = false;

  constructor(
    endpoint: FipsDatagramEndpoint,
    localPeerId: string,
    readonly options: FipsPubsubTcpTransportOptions,
    private readonly callbacks: FipsPubsubTcpTransportCallbacks,
    isnSeed: bigint | number = 1n,
  ) {
    validateOptions(options);
    if (localPeerId.trim() === '') throw validation('local peer identity must not be empty');
    const notifying = new NotifyingEndpoint(endpoint, () => this.scheduleDrive(false),
      callbacks.resolvePeer ?? (peerId => peerId));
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

  connectPeer(peer: string, nowMs = Date.now()): Promise<void> {
    this.ensureOpen();
    const existing = this.connecting.get(peer);
    if (existing) return existing;
    // Subscription setup and peer notifications can request the same connection
    // before TCP's async connect returns. Share the attempt and serialize it with
    // stream maintenance so no untracked SYN consumes the per-peer capacity.
    const next = this.operation.then(() => this.connectPeerOnce(peer, nowMs));
    this.operation = next.catch(() => undefined);
    const pending = next.finally(() => this.connecting.delete(peer));
    this.connecting.set(peer, pending);
    return pending;
  }

  private async connectPeerOnce(peer: string, nowMs: number): Promise<void> {
    this.ensureOpen();
    for (const [id, connection] of this.connections) {
      const state = await this.tcp.state(id);
      if (connection.peer === peer && state !== undefined && CONNECTING_STATES.has(state)) return;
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

  queueFrame(peerId: string, frame: Uint8Array): void {
    this.ensureOpen();
    const record = encodeInvWantRecord(frame, this.options.maxFrameBytes);
    this.queues.enqueue([{ peerId, record }]);
    this.scheduleDrive(false);
  }

  abortPeer(peer: string): Promise<void> {
    this.ensureOpen();
    const next = this.operation.then(() => this.abortPeerOnce(peer));
    this.operation = next.catch(() => undefined);
    return next;
  }

  private async abortPeerOnce(peer: string): Promise<void> {
    if (this.disposed) return;
    const ids = [...this.connections]
      .filter(([, connection]) => connection.peer === peer)
      .map(([id]) => id);
    for (const id of ids) {
      await transport(
        'abort TCP/FIPS Nostr pubsub peer',
        abortTcpConnectionIfPresent(this.tcp, id),
      );
      this.connections.delete(id);
    }
    if (this.active.delete(peer)) this.callbacks.disconnected(peer);
    this.inputs.delete(peer);
    this.queues.delete(peer);
  }

  connectedPeerIds(): string[] { return [...this.active.keys()]; }

  connectedPeerCount(): number {
    return this.active.size;
  }

  isConnected(peerId: string): boolean {
    return this.active.has(peerId);
  }

  async idle(): Promise<void> {
    this.ensureOpen();
    for (let turn = 0; turn < 4; turn += 1) {
      await this.enqueueDrive(true);
      await Promise.resolve();
    }
  }

  async dispose(): Promise<void> {
    if (this.disposed) return;
    this.disposed = true;
    if (this.timer !== undefined) clearTimeout(this.timer);
    await this.operation;
    const ids = [...this.connections.keys()];
    for (const id of ids) {
      if (await this.tcp.state(id) !== undefined) await this.tcp.abort(id).catch(() => undefined);
    }
    this.connections.clear();
    this.active.clear();
    this.inputs.clear();
    this.queues.clear();
    await this.tcp.dispose();
  }

  private scheduleDrive(poll: boolean): void {
    if (this.disposed) return;
    this.driveNeedsPoll ||= poll;
    if (this.driveScheduled) return;
    this.driveScheduled = true;
    void this.enqueueDrive(false).catch((error: unknown) => this.callbacks.error(asError(error)));
  }

  private enqueueDrive(poll: boolean): Promise<void> {
    const next = this.operation.then(async () => {
      if (this.disposed) return;
      const shouldPoll = poll || this.driveNeedsPoll;
      this.driveScheduled = false;
      this.driveNeedsPoll = false;
      if (shouldPoll) await transport('poll TCP/FIPS Nostr pubsub transport', this.tcp.poll());
      await this.driveReady(Date.now());
    });
    this.operation = next.catch(() => undefined);
    return next;
  }

  private async driveReady(nowMs: number): Promise<void> {
    try {
      await this.acceptConnections();
      await this.refreshActive();
      await this.readActive(nowMs);
      await this.flushQueues(nowMs);
      await this.finishRemoteCloses(nowMs);
      await this.refreshActive();
      this.callbacks.tick(nowMs);
    } finally {
      this.armTimer(Date.now());
    }
  }

  private async acceptConnections(): Promise<void> {
    for (;;) {
      const id = await this.tcp.accept();
      if (id === undefined) return;
      const peer = await this.tcp.peer(id);
      if (peer === undefined) {
        await abortTcpConnectionIfPresent(this.tcp, id);
        continue;
      }
      try {
        this.ensurePeerCapacity(peer);
      } catch {
        await abortTcpConnectionIfPresent(this.tcp, id);
        continue;
      }
      if (!this.connections.has(id)) this.connections.set(id, { peer, direction: 'inbound' });
    }
  }

  private async refreshActive(): Promise<void> {
    const candidates = new Map<string, Array<[ConnectionId, Direction]>>();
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

    const next = new Map<string, ConnectionId>();
    const extras: ConnectionId[] = [];
    for (const peer of [...candidates.keys()].sort()) {
      const streams = candidates.get(peer)!;
      if (streams.length > 1) {
        const preferOutbound = this.localPeerOrderKey < fipsInvWantTcpPeerOrderKey(peer);
        streams.sort(([leftId, left], [rightId, right]) => {
          const leftPreferred = (left === 'outbound') === preferOutbound;
          const rightPreferred = (right === 'outbound') === preferOutbound;
          return Number(rightPreferred) - Number(leftPreferred) || leftId - rightId;
        });
      }
      next.set(peer, streams[0]![0]);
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
      if (previous.get(peer) === next.get(peer)) continue;
      this.inputs.delete(peer);
      if (next.has(peer)) this.queues.restart(peer);
      else this.queues.delete(peer);
      if (previous.has(peer)) this.callbacks.disconnected(peer);
      if (next.has(peer)) this.callbacks.connected(peer);
    }
  }

  private async readActive(nowMs: number): Promise<void> {
    const entries = [...this.active];
    if (entries.length === 0) return;
    const start = this.readCursor % entries.length;
    this.readCursor = (start + 1) % entries.length;
    let byteBudget = this.options.maxIoBytesPerDrive;
    let frameBudget = this.options.maxFramesPerDrive;
    const perPeerBytes = Math.max(STREAM_IO_CHUNK_BYTES, Math.ceil(this.options.maxIoBytesPerDrive / entries.length));
    const perPeerFrames = Math.max(1, Math.ceil(this.options.maxFramesPerDrive / entries.length));
    for (let offset = 0; offset < entries.length; offset += 1) {
      if (byteBudget === 0 || frameBudget === 0) break;
      const [peer, id] = entries[(start + offset) % entries.length]!;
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
          if (peerFrames === 0 || decoder.hasCompleteRecord || peerBytes === 0) continue;
          const maximum = Math.min(decoder.remainingCapacity, STREAM_IO_CHUNK_BYTES, peerBytes);
          if (maximum === 0) break;
          const bytes = await transport('read TCP/FIPS Nostr pubsub stream', this.tcp.read(id, maximum, nowMs));
          if (bytes.byteLength === 0) break;
          peerBytes -= bytes.byteLength;
          byteBudget -= bytes.byteLength;
          const frames = decoder.push(bytes, peerFrames);
          for (const frame of frames) {
            peerFrames -= 1;
            frameBudget -= 1;
            this.deliverFrame(peer, frame);
          }
        }
      } catch (error) {
        this.callbacks.error(asError(error));
        await this.abortPeerOnce(peer);
      }
    }
  }

  private deliverFrame(peer: string, frame: Uint8Array): void {
    try { this.callbacks.frame(peer, frame); }
    catch (error) { this.callbacks.error(asError(error)); }
  }

  private async flushQueues(nowMs: number): Promise<void> {
    this.flushYielded = false;
    const entries = [...this.active];
    if (entries.length === 0) return;
    const start = this.writeCursor % entries.length;
    this.writeCursor = (start + 1) % entries.length;
    let budget = this.options.maxIoBytesPerDrive;
    const perPeerBytes = Math.max(STREAM_IO_CHUNK_BYTES, Math.ceil(this.options.maxIoBytesPerDrive / entries.length));
    for (let offset = 0; offset < entries.length && budget > 0; offset += 1) {
      const [peer, id] = entries[(start + offset) % entries.length]!;
      let peerBudget = Math.min(budget, perPeerBytes);
      while (peerBudget > 0) {
        const chunk = this.queues.nextChunk(peer, Math.min(STREAM_IO_CHUNK_BYTES, peerBudget));
        if (chunk === undefined) break;
        const accepted = await transport('write TCP/FIPS Nostr pubsub stream', this.tcp.write(id, chunk, nowMs));
        if (accepted === 0) break;
        peerBudget -= accepted;
        budget -= accepted;
        this.queues.accept(peer, accepted);
      }
    }
    if (budget === 0) {
      this.flushYielded = entries.some(([peer]) => this.queues.has(peer));
    }
  }

  private async finishRemoteCloses(nowMs: number): Promise<void> {
    for (const [peer, id] of this.active) {
      if (await this.tcp.isReadClosed(id) && !this.queues.has(peer)) {
        await closeTcpConnectionIfPresent(this.tcp, id, nowMs);
      }
    }
  }

  private armTimer(nowMs = Date.now()): void {
    if (this.timer !== undefined) clearTimeout(this.timer);
    if (this.disposed || (this.connections.size === 0 && this.queues.snapshot().records === 0)) {
      this.timer = undefined;
      return;
    }
    let nextAt: number | undefined;
    if (this.flushYielded) {
      nextAt = nowMs + 1;
    } else {
      const tcpEndpoint = this.tcp as FipsTcpEndpoint & { nextPollAt?(nowMs?: number): number | undefined };
      nextAt = typeof tcpEndpoint.nextPollAt === 'function'
        ? tcpEndpoint.nextPollAt(nowMs)
        : nowMs + TCP_POLL_INTERVAL_MS;
      const tickAt = this.callbacks.nextTickAt?.(nowMs);
      if (tickAt !== undefined && (nextAt === undefined || tickAt < nextAt)) nextAt = tickAt;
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
    const timer = this.timer as ReturnType<typeof setTimeout> & { unref?: () => void };
    timer.unref?.();
  }

  private ensurePeerCapacity(peer: string): void {
    const peers = new Set([...this.connections.values()].map((connection) => connection.peer));
    if (!peers.has(peer) && peers.size >= this.options.maxPeers) {
      throw storage(`TCP/FIPS Nostr pubsub peer limit is ${this.options.maxPeers}`);
    }
  }

  private ensureOpen(): void {
    if (this.disposed) throw storage('TCP/FIPS Nostr pubsub transport is disposed');
  }
}

class NotifyingEndpoint implements FipsDatagramEndpoint {
  constructor(
    private readonly endpoint: FipsDatagramEndpoint,
    private readonly received: () => void,
    private readonly resolvePeer: (route: string, peerId?: string) => string | undefined,
  ) {}

  registerService(
    port: number,
    handler: (context: FipsServiceContext) => Promise<void> | void,
  ): () => void {
    return this.endpoint.registerService(port, async (context) => {
      const peerId = this.resolvePeer(context.src, context.peerId);
      if (peerId === undefined) return;
      // The link and session can report opposite parities of the same authenticated Nostr key.
      await handler(peerId === context.src ? context : { ...context, src: peerId });
      this.received();
    });
  }

  sendDatagram(args: {
    dst: string;
    srcPort?: number;
    dstPort: number;
    payload: Uint8Array;
  }): Promise<void> {
    // TCP may flush a record queued before its peer was revoked.
    if (this.resolvePeer(args.dst) !== args.dst) return Promise.reject(storage('FIPS pubsub peer is no longer admitted'));
    return this.endpoint.sendDatagram(args);
  }
}

function validateOptions(options: FipsPubsubTcpTransportOptions): void {
  for (const [name, value] of Object.entries(options)) {
    if (!Number.isSafeInteger(value) || value <= 0) {
      throw validation(`${name} must be a positive safe integer`);
    }
  }
  if (options.maxPeers * 2 > Number.MAX_SAFE_INTEGER) {
    throw validation('TCP connection limit overflows');
  }
}

async function transport<T>(context: string, operation: Promise<T>): Promise<T> {
  try {
    return await operation;
  } catch (error) {
    throw storage(`${context}: ${asError(error).message}`);
  }
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

function validation(message: string): PubsubError {
  return PubsubError.validation(message);
}

function storage(message: string): PubsubError {
  return PubsubError.storage(message);
}
