import type { Event, VerifiedEvent } from 'nostr-tools/core';
import { MAX_NOSTR_VERIFY_BATCH_CHUNK_EVENTS, MAX_NOSTR_VERIFY_EVENT_BYTES } from './verify-wasm-runtime.js';
export { MAX_NOSTR_VERIFY_BATCH_CHUNK_EVENTS, MAX_NOSTR_VERIFY_EVENT_BYTES };
export interface VerifyEventsBatchOptions {
    signal?: AbortSignal;
    /** Wait for async WASM warmup before verifying the batch (default `true`). */
    awaitWarmup?: boolean;
    /** Yield to the task queue after this many ms of batch work (0 disables yielding). */
    yieldMs?: number;
}
export interface CreateNostrVerifierOptions {
    /** Override async WASM instantiation for testing or custom loading. */
    instantiateWasm?: () => Promise<WebAssembly.Instance | null>;
    /** Override JS fallback verifier for differential or failure testing. */
    jsFallback?: (event: Event) => boolean;
    /** Override explicit maximum serialized UTF-8 byte length per event. */
    maxEventBytes?: number;
}
export interface NostrVerifier {
    verifyEvent(event: Event): event is VerifiedEvent;
    verifyEventsBatch(events: readonly Event[], options?: Readonly<VerifyEventsBatchOptions>): Promise<boolean[]>;
    verifyEventsBatchSync(events: readonly Event[]): boolean[];
    warmup(): Promise<boolean>;
    isWasmReady(): boolean;
}
export declare function createNostrVerifier(options?: CreateNostrVerifierOptions): NostrVerifier;
export declare const verifyEvent: (event: Event) => event is VerifiedEvent;
export declare const verifyEventsBatch: (events: readonly Event[], options?: Readonly<VerifyEventsBatchOptions>) => Promise<boolean[]>;
export declare const verifyEventsBatchSync: (events: readonly Event[]) => boolean[];
export declare const warmupVerifier: () => Promise<boolean>;
export declare const isWasmVerifierReady: () => boolean;
