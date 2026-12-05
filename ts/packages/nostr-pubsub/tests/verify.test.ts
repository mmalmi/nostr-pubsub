import { describe, expect, it, vi } from 'vitest';
import {
  finalizeEvent,
  generateSecretKey,
  getPublicKey,
  verifiedSymbol,
  verifyEvent as verifyPure,
} from 'nostr-tools/pure';
import {
  MemoryEventStore,
  NostrRuntime,
  PubsubError,
  createNostrVerifier,
  isWasmVerifierReady,
  verifyEvent,
  verifyEventsBatch,
  verifyEventsBatchSync,
  verifyNostrEvent,
  verifyNostrEventsWith,
  warmupVerifier,
  type NostrEvent,
} from '../src/index.js';
import { decodeNostrVerifyWasmBytes } from '../src/verify-wasm-bytes.js';
import {
  verifyEvent as verifyEventSubpath,
  verifyEventsBatch as verifyEventsBatchSubpath,
} from '../src/verify.js';

function makeSigned(
  overrides: Partial<Pick<NostrEvent, 'kind' | 'created_at' | 'tags' | 'content'>> = {},
  sk: Uint8Array = generateSecretKey(),
): NostrEvent {
  const signed = finalizeEvent({
    kind: overrides.kind ?? 1,
    created_at: overrides.created_at ?? 1_700_000_000,
    tags: overrides.tags ?? [['p', getPublicKey(sk)], ['t', 'nostr']],
    content: overrides.content ?? 'hello nostr wasm',
  }, sk);
  return JSON.parse(JSON.stringify(signed)) as NostrEvent;
}

function uncachedClone(event: NostrEvent): NostrEvent {
  return JSON.parse(JSON.stringify(event)) as NostrEvent;
}

function adjustScalarHex(sigHex: string, delta: number): string {
  const n = 0xfffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141n;
  const rHex = sigHex.slice(0, 64);
  const s = BigInt(`0x${sigHex.slice(64)}`);
  const next = (((s + BigInt(delta)) % n) + n) % n;
  return rHex + next.toString(16).padStart(64, '0');
}

describe('C->WASM Nostr event verification', () => {
  it('exposes the same verifier through subpath and root exports with zero WASM imports', async () => {
    expect(verifyEventSubpath).toBe(verifyEvent);
    expect(verifyEventsBatchSubpath).toBe(verifyEventsBatch);
    const mod = new WebAssembly.Module(decodeNostrVerifyWasmBytes() as BufferSource);
    expect(WebAssembly.Module.imports(mod)).toEqual([]);
    expect(await warmupVerifier()).toBe(true);
    expect(isWasmVerifierReady()).toBe(true);
  });

  it('matches nostr-tools/pure on valid events and unicode/JSON escaping edge cases', async () => {
    await warmupVerifier();
    const sk = generateSecretKey();
    const cases: NostrEvent[] = [
      makeSigned({ kind: 0, created_at: 0, tags: [], content: '' }, sk),
      makeSigned({ kind: 3, created_at: 1_750_000_123, tags: Array.from({ length: 25 }, (_, i) => ['p', getPublicKey(generateSecretKey()), `wss://r${i}.example`]), content: '' }, sk),
      makeSigned({ kind: 10002, tags: [['r', 'wss://relay.example/', 'write']], content: 'relay list' }, sk),
      makeSigned({ kind: 30078, tags: [['d', 'app/state\\v1"x"']], content: 'line1\nline2\r\n\t\b\f\u0000\u001f/\\"\'</script>' }, sk),
      makeSigned({ content: '🚀🇺🇸👩‍👩‍👧‍👦 مرحبا بالعالم 日本語 café naïve e\u0301' }, sk),
      makeSigned({ content: 'lone surrogate \ud800 and \udfff end', tags: [['q', '\ud83d']] }, sk),
      makeSigned({ created_at: Number.MAX_SAFE_INTEGER, kind: 65_535, tags: [['t', 'max']], content: 'bounds' }, sk),
    ];

    for (const ev of cases) {
      const pureValid = verifyPure(uncachedClone(ev));
      expect(pureValid).toBe(true);
      expect(verifyEvent(uncachedClone(ev))).toBe(true);
    }

    const batchRes = await verifyEventsBatch(cases.map(uncachedClone));
    expect(batchRes).toEqual(cases.map(() => true));
  });

  it('rejects tampered fields, empty-hex bypass attempts, malformed shapes, and frozen/proxy edge cases', async () => {
    await warmupVerifier();
    const valid = makeSigned();
    expect(verifyEvent(uncachedClone(valid))).toBe(true);

    // Valid frozen events must succeed without throwing on verifiedSymbol write.
    const frozenValid = Object.freeze({ ...uncachedClone(valid), tags: Object.freeze(valid.tags.map((t) => Object.freeze([...t]))) });
    expect(verifyEvent(frozenValid as NostrEvent)).toBe(true);

    const badSigByte = `${valid.sig.slice(0, 126)}${valid.sig.endsWith('00') ? '01' : '00'}`;
    const badIdByte = `${valid.id.slice(0, 62)}${valid.id.endsWith('00') ? '01' : '00'}`;
    const otherPk = getPublicKey(generateSecretKey());

    const invalidCases: unknown[] = [
      null,
      undefined,
      'event',
      42,
      { ...uncachedClone(valid), id: '' }, // nostr-wasm empty-hex bypass check
      { ...uncachedClone(valid), pubkey: '' },
      { ...uncachedClone(valid), sig: '' },
      { ...uncachedClone(valid), id: badIdByte },
      { ...uncachedClone(valid), pubkey: otherPk },
      { ...uncachedClone(valid), sig: badSigByte },
      { ...uncachedClone(valid), content: `${valid.content}!` },
      { ...uncachedClone(valid), kind: 2 },
      { ...uncachedClone(valid), created_at: valid.created_at + 1 },
      { ...uncachedClone(valid), tags: [['p', valid.pubkey]] },
      { ...uncachedClone(valid), id: valid.id.toUpperCase() },
      { ...uncachedClone(valid), pubkey: valid.pubkey.toUpperCase() },
      { ...uncachedClone(valid), sig: valid.sig.toUpperCase() },
      { ...uncachedClone(valid), id: valid.id.slice(0, 62) },
      { ...uncachedClone(valid), id: `${valid.id}00` },
      { ...uncachedClone(valid), sig: valid.sig.slice(0, 126) },
      { ...uncachedClone(valid), id: `g${valid.id.slice(1)}` },
      { ...uncachedClone(valid), sig: `${valid.sig.slice(0, 127)}\u0100` },
      { ...uncachedClone(valid), created_at: -1 },
      { ...uncachedClone(valid), created_at: 1.5 },
      { ...uncachedClone(valid), created_at: Number.NaN },
      { ...uncachedClone(valid), kind: -1 },
      { ...uncachedClone(valid), kind: 65_536 },
      { ...uncachedClone(valid), kind: 1.2 },
      { ...uncachedClone(valid), tags: 'not-array' },
      { ...uncachedClone(valid), tags: ['flat'] },
      { ...uncachedClone(valid), tags: [['ok', 123]] },
      { ...uncachedClone(valid), content: 99 },
    ];

    for (const candidate of invalidCases) {
      expect(verifyEvent(candidate as NostrEvent)).toBe(false);
    }

    // Getter TOCTOU: read each field only once so post-validation flips cannot affect verification.
    let flips = 0;
    const toctouBadFirst = {
      ...uncachedClone(valid),
      get content() {
        flips += 1;
        return flips === 1 ? (123 as unknown as string) : valid.content;
      },
    } as unknown as NostrEvent;
    expect(verifyEvent(toctouBadFirst)).toBe(false);
    expect(flips).toBe(1);

    let flipsAfter = 0;
    const toctouFlipAfter = {
      ...uncachedClone(valid),
      get content() {
        flipsAfter += 1;
        return flipsAfter === 1 ? valid.content : 'tampered';
      },
    } as unknown as NostrEvent;
    expect(verifyEvent(toctouFlipAfter)).toBe(true);
    expect(flipsAfter).toBe(1);
  });

  it('streams >1 MiB valid events through WASM SHA-256 and enforces maxEventBytes cap', async () => {
    await warmupVerifier();
    const hugeContent = 'A'.repeat(1_200_000);
    const hugeValid = makeSigned({ content: hugeContent });
    expect(verifyEvent(uncachedClone(hugeValid))).toBe(true);
    const hugeTampered = { ...uncachedClone(hugeValid), content: `B${hugeContent.slice(1)}` };
    expect(verifyEvent(hugeTampered)).toBe(false);

    // Bounded verifier rejects events exceeding maxEventBytes without touching WASM.
    const bounded = createNostrVerifier({ maxEventBytes: 2048 });
    expect(await bounded.warmup()).toBe(true);
    const smallValid = makeSigned({ content: 'ok' });
    const overCapValid = makeSigned({ content: 'x'.repeat(2100) });
    expect(bounded.verifyEvent(uncachedClone(smallValid))).toBe(true);
    expect(bounded.verifyEvent(uncachedClone(overCapValid))).toBe(false);

    // Also verify batch seamlessly routes >1 MiB valid events alongside regular events.
    const batchOut = await verifyEventsBatch([
      makeSigned({ content: 'before huge' }),
      uncachedClone(hugeValid),
      hugeTampered,
      makeSigned({ content: 'after huge' }),
    ]);
    expect(batchOut).toEqual([true, true, false, true]);
  });

  it('performs randomized BIP-340 batch verification and isolates every invalid event across mixed batches', async () => {
    await warmupVerifier();
    const sks = Array.from({ length: 8 }, () => generateSecretKey());
    const validPool = Array.from({ length: 140 }, (_, i) => makeSigned({
      kind: i % 3 === 0 ? 1 : 7,
      created_at: 1_700_001_000 + i,
      tags: [['t', `b-${i}`]],
      content: `batch note #${i}`,
    }, sks[i % sks.length]));

    expect(await verifyEventsBatch([])).toEqual([]);
    expect(await verifyEventsBatch([uncachedClone(validPool[0]!)])).toEqual([true]);

    // Mix valid events with forged signatures, forged IDs, empty-hex, uppercase, and oversized events.
    const mixed = validPool.map(uncachedClone);
    const badIndices = new Set([0, 1, 17, 45, 63, 64, 99, 127, 128, 139]);
    mixed[0] = { ...mixed[0]!, sig: adjustScalarHex(mixed[0]!.sig, 1) };
    mixed[1] = { ...mixed[1]!, sig: adjustScalarHex(mixed[1]!.sig, -1) }; // adaptive sum-cancellation pair
    mixed[17] = { ...mixed[17]!, content: 'tampered content' };
    mixed[45] = { ...mixed[45]!, id: '' };
    mixed[63] = { ...mixed[63]!, sig: mixed[63]!.sig.toUpperCase() };
    mixed[64] = { ...mixed[64]!, sig: adjustScalarHex(mixed[64]!.sig, 7) };
    mixed[99] = { ...mixed[99]!, pubkey: getPublicKey(sks[0]!) };
    mixed[127] = { ...mixed[127]!, sig: '00'.repeat(64) };
    mixed[128] = { ...mixed[128]!, sig: adjustScalarHex(mixed[128]!.sig, -3) };
    mixed[139] = { ...mixed[139]!, created_at: -5 };

    const expected = mixed.map((_, i) => !badIndices.has(i));
    expect(await verifyEventsBatch(mixed.map(uncachedClone))).toEqual(expected);
    expect(verifyEventsBatchSync(mixed.map(uncachedClone))).toEqual(expected);

    // Pure-signature-only invalidation on adaptive cancellation pair must reject both even in size-4+ slice.
    const cancelBatch = [
      { ...uncachedClone(validPool[10]!), sig: adjustScalarHex(validPool[10]!.sig, 1) },
      { ...uncachedClone(validPool[11]!), sig: adjustScalarHex(validPool[11]!.sig, -1) },
      uncachedClone(validPool[12]!),
      uncachedClone(validPool[13]!),
    ];
    expect(await verifyEventsBatch(cancelBatch)).toEqual([false, false, true, true]);
  });

  it('rebinds typed-array views safely if WASM linear memory grows', async () => {
    let wasmMemory: WebAssembly.Memory | undefined;
    const verifier = createNostrVerifier({
      instantiateWasm: async () => {
        const bytes = decodeNostrVerifyWasmBytes();
        const { instance } = await WebAssembly.instantiate(bytes as BufferSource, {});
        wasmMemory = instance.exports.memory as WebAssembly.Memory;
        return instance;
      },
    });
    expect(await verifier.warmup()).toBe(true);
    const ev1 = makeSigned({ content: 'before grow' });
    const ev2 = makeSigned({ content: 'after grow' });
    expect(verifier.verifyEvent(uncachedClone(ev1))).toBe(true);

    wasmMemory!.grow(1);

    expect(verifier.verifyEvent(uncachedClone(ev2))).toBe(true);
    expect(await verifier.verifyEventsBatch([uncachedClone(ev1), uncachedClone(ev2)])).toEqual([true, true]);
  });

  it('falls back transparently to nostr-tools/pure before warmup and when WebAssembly is unavailable', async () => {
    let resolveWasm!: (instance: WebAssembly.Instance | null) => void;
    const deferredVerifier = createNostrVerifier({
      instantiateWasm: () => new Promise<WebAssembly.Instance | null>((resolve) => {
        resolveWasm = resolve;
      }),
    });

    const first = makeSigned({ content: 'before warmup' });
    const bad = { ...uncachedClone(first), content: 'forged before warmup' };
    expect(deferredVerifier.isWasmReady()).toBe(false);
    expect(deferredVerifier.verifyEvent(uncachedClone(first))).toBe(true);
    expect(deferredVerifier.verifyEvent(bad)).toBe(false);

    const { instance } = await WebAssembly.instantiate(decodeNostrVerifyWasmBytes() as BufferSource, {});
    resolveWasm(instance);
    expect(await deferredVerifier.warmup()).toBe(true);
    expect(deferredVerifier.isWasmReady()).toBe(true);
    expect(deferredVerifier.verifyEvent(makeSigned({ content: 'after warmup' }))).toBe(true);

    const unavailable = createNostrVerifier({
      instantiateWasm: async () => null,
    });
    expect(await unavailable.warmup()).toBe(false);
    expect(unavailable.isWasmReady()).toBe(false);
    const valid = makeSigned({ content: 'js fallback valid' });
    const forged = { ...uncachedClone(valid), sig: '11'.repeat(64) };
    expect(unavailable.verifyEvent(uncachedClone(valid))).toBe(true);
    expect(unavailable.verifyEvent(forged)).toBe(false);
    expect(await unavailable.verifyEventsBatch([uncachedClone(valid), forged])).toEqual([true, false]);
    expect(unavailable.verifyEventsBatchSync([uncachedClone(valid), forged])).toEqual([true, false]);

    // Rejection during instantiation also degrades cleanly to JS fallback.
    const blocked = createNostrVerifier({
      instantiateWasm: async () => {
        throw new Error('WASM blocked by CSP');
      },
    });
    expect(await blocked.warmup()).toBe(false);
    expect(blocked.verifyEvent(uncachedClone(valid))).toBe(true);
  });

  it('honors AbortSignal cancellation and integrates with verifyNostrEvent, verifyNostrEventsWith, and NostrRuntime', async () => {
    await warmupVerifier();
    const controller = new AbortController();
    controller.abort('cancelled');
    await expect(verifyEventsBatch([makeSigned()], { signal: controller.signal })).rejects.toMatchObject({
      name: 'AbortError',
      message: 'cancelled',
    });

    const validA = makeSigned({ content: 'a' });
    const validB = makeSigned({ content: 'b' });
    const admitted = await verifyNostrEventsWith([uncachedClone(validA), uncachedClone(validB)], verifyEventsBatch);
    expect(admitted.length).toBe(2);
    expect(admitted[0]![verifiedSymbol]).toBe(true);
    // verifyNostrEvent trusts the WeakMap proof emitted by verifyNostrEventsWith.
    expect(verifyNostrEvent(admitted[0]!).id).toBe(validA.id);

    const forged = { ...uncachedClone(validA), content: 'forged' };
    expect(() => verifyNostrEvent(forged)).toThrow(PubsubError);
    await expect(verifyNostrEventsWith([uncachedClone(validA), forged], verifyEventsBatch)).rejects.toMatchObject({
      name: 'PubsubError',
      kind: 'validation',
    });

    const runtime = new NostrRuntime({ store: new MemoryEventStore() });
    try {
      expect(await runtime.ingest(uncachedClone(validA), 'test')).toBe(true);
      await expect(runtime.ingest(forged, 'test')).rejects.toThrow(PubsubError);
    } finally {
      await runtime.close();
    }
  });

  it('matches nostr-tools/pure across randomized differential fuzz cases and WebAssembly/CSPRNG absence', async () => {
    await warmupVerifier();
    const sks = Array.from({ length: 10 }, () => generateSecretKey());
    for (let i = 0; i < 60; i += 1) {
      const ev = makeSigned({
        kind: i % 5 === 0 ? 30023 : 1,
        created_at: 1_700_000_000 + i * 17,
        tags: i % 2 === 0 ? [['t', `topic-${i}`], ['e', 'ab'.repeat(32)]] : [],
        content: `differential-${i}-${'λ'.repeat((i % 7) + 1)}`,
      }, sks[i % sks.length]);
      expect(verifyEvent(uncachedClone(ev))).toBe(verifyPure(uncachedClone(ev)));

      const mutated = uncachedClone(ev);
      if (i % 4 === 0) mutated.sig = adjustScalarHex(mutated.sig, i + 1);
      else if (i % 4 === 1) mutated.content = `${mutated.content}!`;
      else if (i % 4 === 2) mutated.tags = [...mutated.tags, ['x', '1']];
      else mutated.id = `${mutated.id.slice(0, 62)}${mutated.id.endsWith('aa') ? 'bb' : 'aa'}`;
      expect(verifyEvent(uncachedClone(mutated))).toBe(verifyPure(uncachedClone(mutated)));
    }

    // Exercise actual defaultInstantiateWasm when global WebAssembly is unavailable.
    vi.stubGlobal('WebAssembly', undefined);
    try {
      const noWasm = createNostrVerifier();
      expect(await noWasm.warmup()).toBe(false);
      expect(noWasm.isWasmReady()).toBe(false);
      const valid = makeSigned({ content: 'no-wasm' });
      expect(noWasm.verifyEvent(uncachedClone(valid))).toBe(true);
      expect(await noWasm.verifyEventsBatch([uncachedClone(valid), { ...uncachedClone(valid), id: '' }])).toEqual([true, false]);
    } finally {
      vi.unstubAllGlobals();
    }

    // Exercise batch verification when crypto.getRandomValues is unavailable (uses single WASM verify).
    const noRngBatch = Array.from({ length: 6 }, (_, idx) => makeSigned({ content: `no-rng-${idx}` }));
    noRngBatch[2] = { ...noRngBatch[2]!, sig: adjustScalarHex(noRngBatch[2]!.sig, 1) };
    vi.stubGlobal('crypto', {});
    try {
      expect(await verifyEventsBatch(noRngBatch.map(uncachedClone))).toEqual([true, true, false, true, true, true]);
    } finally {
      vi.unstubAllGlobals();
    }
  });
});
