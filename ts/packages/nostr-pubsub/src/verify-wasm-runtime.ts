export const MAX_NOSTR_VERIFY_EVENT_BYTES = 4 * 1024 * 1024;
export const MAX_NOSTR_VERIFY_BATCH_CHUNK_EVENTS = 128;

const MAX_VERIFY_TOTAL_TAGS = 65_536;
const MAX_VERIFY_TOTAL_TAG_ITEMS = 131_072;

export const utf8Encoder = new TextEncoder();

const HEX_LUT = new Int8Array(128).fill(-1);
for (let i = 0; i < 10; i += 1) HEX_LUT[48 + i] = i;
for (let i = 0; i < 6; i += 1) HEX_LUT[97 + i] = 10 + i;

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

interface WasmExports {
  memory: WebAssembly.Memory;
  nv_get_max_batch_events(): number;
  nv_get_msg_slab_bytes(): number;
  nv_get_max_event_bytes(): number;
  nv_ptr_id_buf(): number;
  nv_ptr_pk_buf(): number;
  nv_ptr_sig_buf(): number;
  nv_ptr_seed_buf(): number;
  nv_ptr_msg_buf(): number;
  nv_ptr_batch_ids(): number;
  nv_ptr_batch_pks(): number;
  nv_ptr_batch_sigs(): number;
  nv_ptr_batch_msg_offs(): number;
  nv_ptr_batch_msg_lens(): number;
  nv_ptr_batch_results(): number;
  nv_verify_single(msgLen: number): number;
  nv_sha256_init(): void;
  nv_sha256_update(chunkLen: number): number;
  nv_sha256_verify_single(): number;
  nv_verify_batch(count: number): number;
}

export function isLowerHex(value: unknown, length: number): value is string {
  if (typeof value !== 'string' || value.length !== length) return false;
  for (let i = 0; i < length; i += 1) {
    const code = value.charCodeAt(i);
    if (code > 127 || HEX_LUT[code]! < 0) return false;
  }
  return true;
}

function decodeLowerHexInto(str: string, length: number, dst: Uint8Array, offset: number): boolean {
  if (str.length !== length) return false;
  for (let i = 0; i < length; i += 2) {
    const a = str.charCodeAt(i);
    const b = str.charCodeAt(i + 1);
    if ((a | b) > 127) return false;
    const hi = HEX_LUT[a]!;
    const lo = HEX_LUT[b]!;
    if ((hi | lo) < 0) return false;
    dst[offset++] = (hi << 4) | lo;
  }
  return true;
}

export function parseAndSerializeEvent(event: unknown, maxEventBytes: number): ParsedVerifyEvent | null {
  if (event === null || typeof event !== 'object') return null;
  const candidate = event as Record<string, unknown>;
  const id = candidate.id;
  const pubkey = candidate.pubkey;
  const createdAt = candidate.created_at;
  const kind = candidate.kind;
  const tags = candidate.tags;
  const content = candidate.content;
  const sig = candidate.sig;

  if (
    !isLowerHex(id, 64)
    || !isLowerHex(pubkey, 64)
    || !isLowerHex(sig, 128)
    || typeof createdAt !== 'number'
    || !Number.isSafeInteger(createdAt)
    || createdAt < 0
    || typeof kind !== 'number'
    || !Number.isSafeInteger(kind)
    || kind < 0
    || kind > 65_535
    || typeof content !== 'string'
    || content.length > maxEventBytes
    || !Array.isArray(tags)
    || tags.length > MAX_VERIFY_TOTAL_TAGS
  ) {
    return null;
  }

  let totalItems = 0;
  let minBytes = 84 + content.length;
  const cleanTags: string[][] = new Array(tags.length);
  for (let i = 0; i < tags.length; i += 1) {
    const tag = tags[i];
    if (!Array.isArray(tag)) return null;
    totalItems += tag.length;
    if (totalItems > MAX_VERIFY_TOTAL_TAG_ITEMS) return null;
    minBytes += 2;
    const cleanTag: string[] = new Array(tag.length);
    for (let j = 0; j < tag.length; j += 1) {
      const item = tag[j];
      if (typeof item !== 'string') return null;
      minBytes += item.length + 3;
      if (minBytes > maxEventBytes) return null;
      cleanTag[j] = item;
    }
    cleanTags[i] = cleanTag;
  }

  let serialized: string;
  try {
    const tagsJson = cleanTags.length === 0 ? '[]' : JSON.stringify(cleanTags);
    serialized = `[0,"${pubkey}",${createdAt},${kind},${tagsJson},${JSON.stringify(content)}]`;
  } catch {
    return null;
  }
  if (serialized.length > maxEventBytes) return null;

  return { id, pubkey, sig, createdAt, kind, tags: cleanTags, content, serialized };
}

export class WasmVerifyRuntime {
  private readonly ex: WasmExports;
  private readonly memory: WebAssembly.Memory;
  private u8: Uint8Array;
  private u32: Uint32Array;
  readonly maxBatchEvents: number;
  readonly msgSlabBytes: number;
  readonly maxEventBytes: number;
  private readonly pId: number;
  private readonly pPk: number;
  private readonly pSig: number;
  private readonly pSeed: number;
  private readonly pMsg: number;
  private readonly pBIds: number;
  private readonly pBPks: number;
  private readonly pBSigs: number;
  private readonly pBOffs: number;
  private readonly pBLens: number;
  private readonly pBRes: number;
  private readonly origIndexes: Int32Array;

  constructor(instance: WebAssembly.Instance, maxEventBytesCap: number) {
    const ex = instance.exports as unknown as WasmExports;
    this.ex = ex;
    this.memory = ex.memory;
    this.u8 = new Uint8Array(this.memory.buffer);
    this.u32 = new Uint32Array(this.memory.buffer);
    this.maxBatchEvents = Math.min(ex.nv_get_max_batch_events(), MAX_NOSTR_VERIFY_BATCH_CHUNK_EVENTS);
    this.msgSlabBytes = ex.nv_get_msg_slab_bytes();
    this.maxEventBytes = Math.min(ex.nv_get_max_event_bytes(), maxEventBytesCap);
    this.pId = ex.nv_ptr_id_buf();
    this.pPk = ex.nv_ptr_pk_buf();
    this.pSig = ex.nv_ptr_sig_buf();
    this.pSeed = ex.nv_ptr_seed_buf();
    this.pMsg = ex.nv_ptr_msg_buf();
    this.pBIds = ex.nv_ptr_batch_ids();
    this.pBPks = ex.nv_ptr_batch_pks();
    this.pBSigs = ex.nv_ptr_batch_sigs();
    this.pBOffs = ex.nv_ptr_batch_msg_offs() >>> 2;
    this.pBLens = ex.nv_ptr_batch_msg_lens() >>> 2;
    this.pBRes = ex.nv_ptr_batch_results();
    this.origIndexes = new Int32Array(this.maxBatchEvents);
  }

  private ensureViews(): void {
    if (this.u8.buffer !== this.memory.buffer) {
      this.u8 = new Uint8Array(this.memory.buffer);
      this.u32 = new Uint32Array(this.memory.buffer);
    }
  }

  verifySingle(parsed: ParsedVerifyEvent): boolean {
    this.ensureViews();
    const u8 = this.u8;
    if (
      !decodeLowerHexInto(parsed.id, 64, u8, this.pId)
      || !decodeLowerHexInto(parsed.pubkey, 64, u8, this.pPk)
      || !decodeLowerHexInto(parsed.sig, 128, u8, this.pSig)
    ) {
      return false;
    }

    const s = parsed.serialized;
    const enc = utf8Encoder.encodeInto(s, u8.subarray(this.pMsg, this.pMsg + this.msgSlabBytes));
    if (enc.read === s.length) {
      return this.ex.nv_verify_single(enc.written) === 1;
    }

    // Stream oversized events (msgSlabBytes..maxEventBytes) through SHA-256 without memory growth.
    this.ex.nv_sha256_init();
    let offset = enc.read;
    let totalBytes = enc.written;
    if (totalBytes > this.maxEventBytes || !this.ex.nv_sha256_update(enc.written)) {
      return false;
    }
    while (offset < s.length) {
      this.ensureViews();
      const step = utf8Encoder.encodeInto(
        s.slice(offset),
        this.u8.subarray(this.pMsg, this.pMsg + this.msgSlabBytes),
      );
      if (step.read === 0) return false;
      offset += step.read;
      totalBytes += step.written;
      if (totalBytes > this.maxEventBytes || !this.ex.nv_sha256_update(step.written)) {
        return false;
      }
    }
    return this.ex.nv_sha256_verify_single() === 1;
  }

  verifyChunk(items: readonly PendingVerifyItem[], out: boolean[]): number {
    if (items.length === 0) return 0;
    if (items.length === 1) {
      out[items[0]!.index] = this.verifySingle(items[0]!.parsed);
      return 1;
    }

    const random = globalThis.crypto;
    if (typeof random?.getRandomValues !== 'function') {
      // Never execute randomized batch MSM without a CSPRNG seed.
      for (const item of items) {
        out[item.index] = this.verifySingle(item.parsed);
      }
      return items.length;
    }

    this.ensureViews();
    const u8 = this.u8;
    const u32 = this.u32;
    let cursor = 0;
    let packed = 0;
    const origIndexes = this.origIndexes;
    while (packed < items.length && packed < this.maxBatchEvents) {
      const item = items[packed]!;
      const p = item.parsed;
      const enc = utf8Encoder.encodeInto(
        p.serialized,
        u8.subarray(this.pMsg + cursor, this.pMsg + this.msgSlabBytes),
      );
      if (enc.read !== p.serialized.length) {
        if (packed === 0) {
          out[item.index] = this.verifySingle(p);
          return 1;
        }
        break;
      }
      if (
        !decodeLowerHexInto(p.id, 64, u8, this.pBIds + packed * 32)
        || !decodeLowerHexInto(p.pubkey, 64, u8, this.pBPks + packed * 32)
        || !decodeLowerHexInto(p.sig, 128, u8, this.pBSigs + packed * 64)
      ) {
        out[item.index] = false;
        if (packed === 0) return 1;
        break;
      }
      u32[this.pBOffs + packed] = cursor;
      u32[this.pBLens + packed] = enc.written;
      origIndexes[packed] = item.index;
      cursor += enc.written;
      packed += 1;
    }

    if (packed === 0) return 0;
    random.getRandomValues(u8.subarray(this.pSeed, this.pSeed + 32));
    if (this.ex.nv_verify_batch(packed) !== 1) {
      for (let i = 0; i < packed; i += 1) {
        out[origIndexes[i]!] = this.verifySingle(items[i]!.parsed);
      }
      return packed;
    }

    this.ensureViews();
    for (let i = 0; i < packed; i += 1) {
      out[origIndexes[i]!] = this.u8[this.pBRes + i] === 1;
    }
    return packed;
  }
}
