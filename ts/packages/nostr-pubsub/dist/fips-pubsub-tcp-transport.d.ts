import { type FipsDatagramEndpoint } from '@fips/tcp';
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
export declare class FipsPubsubTcpTransport {
    readonly options: FipsPubsubTcpTransportOptions;
    private readonly callbacks;
    private readonly tcp;
    private readonly connections;
    private active;
    private readonly queues;
    private readonly inputs;
    private readonly localPeerOrderKey;
    private operation;
    private readonly connecting;
    private timer?;
    private driveScheduled;
    private driveNeedsPoll;
    private readCursor;
    private writeCursor;
    private flushYielded;
    private disposed;
    constructor(endpoint: FipsDatagramEndpoint, localPeerId: string, options: FipsPubsubTcpTransportOptions, callbacks: FipsPubsubTcpTransportCallbacks, isnSeed?: bigint | number);
    connectPeer(peer: string, nowMs?: number): Promise<void>;
    private connectPeerOnce;
    queueFrame(peerId: string, frame: Uint8Array): void;
    abortPeer(peer: string): Promise<void>;
    private abortPeerOnce;
    connectedPeerIds(): string[];
    connectedPeerCount(): number;
    isConnected(peerId: string): boolean;
    idle(): Promise<void>;
    dispose(): Promise<void>;
    private scheduleDrive;
    private enqueueDrive;
    private driveReady;
    private acceptConnections;
    private refreshActive;
    private readActive;
    private deliverFrame;
    private flushQueues;
    private finishRemoteCloses;
    private armTimer;
    private ensurePeerCapacity;
    private ensureOpen;
}
