/**
 * Sound, zero-allocation top-level JSON scanner for incoming NIP-01 `["EVENT", subId, {...}]`
 * WebSocket frames. Extracts `{ subId, id, pubkey, kind, created_at }` before `JSON.parse`
 * without decoding or unescaping `content` or `tags`, and falls back (`null`) on any escaped,
 * malformed, or non-EVENT frame so standard `JSON.parse` always handles edge cases safely.
 */
export interface RawEventFrameHeader {
    readonly subId: string;
    readonly id: string;
    readonly pubkey: string;
    readonly kind: number;
    readonly created_at: number;
}
/**
 * Extract the top-level event header from a raw relay `EVENT` JSON frame without calling
 * `JSON.parse`. Returns `null` for non-`EVENT` frames or any non-trivial JSON syntax.
 */
export declare function extractRawEventHeader(json: string): RawEventFrameHeader | null;
export declare function resolvePredicate<T extends (...args: never[]) => boolean>(override: T | null | undefined, fallback: T | undefined, name: string): T | undefined;
export declare function runPredicate<TArg, TExtra = undefined>(predicate: (arg: TArg, extra?: TExtra) => boolean, arg: TArg, onError?: (error: Error) => void, extra?: TExtra): boolean;
export declare function predicateChecker<TArg, TExtra = undefined>(arg: TArg, onError?: (error: Error) => void, extra?: TExtra): (predicate: (input: TArg, extra?: TExtra) => boolean) => boolean;
export declare function isRawEventShape(event: unknown): event is import('./types.js').NostrVerifiedEvent;
