export declare const MAX_NOSTR_VERIFY_EVENT_BYTES: number;
export declare const MAX_NOSTR_VERIFY_BATCH_CHUNK_EVENTS = 128;
export declare const utf8Encoder: TextEncoder;
export interface ParsedVerifyEvent {
    id: string;
    pubkey: string;
    sig: string;
    createdAt: number;
    kind: number;
    tags: string[][];
    content: string;
    serialized: string;
}
export interface PendingVerifyItem {
    index: number;
    parsed: ParsedVerifyEvent;
}
export declare function isLowerHex(value: unknown, length: number): value is string;
export declare function parseAndSerializeEvent(event: unknown, maxEventBytes: number): ParsedVerifyEvent | null;
export declare class WasmVerifyRuntime {
    private readonly ex;
    private readonly memory;
    private u8;
    private u32;
    readonly maxBatchEvents: number;
    readonly msgSlabBytes: number;
    readonly maxEventBytes: number;
    private readonly pId;
    private readonly pPk;
    private readonly pSig;
    private readonly pSeed;
    private readonly pMsg;
    private readonly pBIds;
    private readonly pBPks;
    private readonly pBSigs;
    private readonly pBOffs;
    private readonly pBLens;
    private readonly pBRes;
    private readonly origIndexes;
    constructor(instance: WebAssembly.Instance, maxEventBytesCap: number);
    private ensureViews;
    verifySingle(parsed: ParsedVerifyEvent): boolean;
    verifyChunk(items: readonly PendingVerifyItem[], out: boolean[]): number;
}
