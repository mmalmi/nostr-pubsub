import type { NostrEvent } from './types.js';
import { PubsubError } from './types.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });

export const DEFAULT_INV_WANT_FANOUT = 8;
export const DEFAULT_INV_WANT_MAX_EVENT_BYTES = 1024 * 1024;
export const DEFAULT_INV_WANT_MAX_WIRE_BYTES = DEFAULT_INV_WANT_MAX_EVENT_BYTES + 4096;

export type InvWantWireMessage =
  | {
      type: 'inventory';
      eventId: string;
      eventKind: number;
      payloadBytes: number;
      hopLimit: number;
    }
  | { type: 'want'; eventId: string }
  | { type: 'frame'; eventId: string; event: NostrEvent };

/** JSON envelope codec matching Rust's `InvWantCodec` byte-for-byte. */
export class InvWantCodec {
  readonly protocol: string;
  readonly version: number;
  readonly maxWireBytes: number;

  constructor(protocol: string, version: number, maxWireBytes: number) {
    if (!Number.isInteger(version) || version < 0 || version > 255) {
      throw validation('inv/want version must be an unsigned byte');
    }
    this.protocol = protocol;
    this.version = version;
    this.maxWireBytes = Math.max(1, requireSafeInteger(maxWireBytes, 'max wire bytes'));
  }

  encode(message: InvWantWireMessage): Uint8Array {
    const encoded = encoder.encode(
      JSON.stringify({
        protocol: this.protocol,
        version: this.version,
        message: messageToWire(message),
      }),
    );
    this.checkWireLength(encoded.byteLength);
    return encoded;
  }

  decode(payload: Uint8Array): InvWantWireMessage {
    this.checkWireLength(payload.byteLength);
    let value: unknown;
    try {
      value = JSON.parse(decoder.decode(payload));
    } catch (error) {
      throw validation(`invalid inv/want JSON: ${errorMessage(error)}`);
    }
    if (!isRecord(value)) throw validation('invalid inv/want JSON: envelope must be an object');
    if (value.protocol !== this.protocol) {
      throw validation(`unsupported inv/want protocol ${describeUntrusted(value.protocol)}`);
    }
    if (value.version !== this.version) {
      throw validation(`unsupported inv/want version ${describeUntrusted(value.version)}`);
    }
    return messageFromWire(value.message);
  }

  private checkWireLength(length: number): void {
    if (length > this.maxWireBytes) {
      throw validation(
        `inv/want wire payload is ${length} bytes, maximum is ${this.maxWireBytes}`,
      );
    }
  }
}

export function meshEventJsonBytes(event: NostrEvent): number {
  return encoder.encode(JSON.stringify(eventToWire(event))).byteLength;
}

function messageToWire(message: InvWantWireMessage): Record<string, unknown> {
  switch (message.type) {
    case 'inventory':
      return {
        type: 'inventory',
        event_id: requireEventId(message.eventId),
        event_kind: requireU16(message.eventKind, 'event kind'),
        payload_bytes: requireU32(message.payloadBytes, 'payload bytes'),
        hop_limit: requireU8(message.hopLimit, 'hop limit'),
      };
    case 'want':
      return { type: 'want', event_id: requireEventId(message.eventId) };
    case 'frame':
      return {
        type: 'frame',
        event_id: requireEventId(message.eventId),
        event: eventToWire(message.event),
      };
  }
}

function messageFromWire(value: unknown): InvWantWireMessage {
  if (!isRecord(value)) throw validation('invalid inv/want JSON: message must be an object');
  switch (value.type) {
    case 'inventory':
      return {
        type: 'inventory',
        eventId: requireEventId(value.event_id),
        eventKind: requireU16(value.event_kind, 'event kind'),
        payloadBytes: requireU32(value.payload_bytes, 'payload bytes'),
        hopLimit: requireU8(value.hop_limit, 'hop limit'),
      };
    case 'want':
      return { type: 'want', eventId: requireEventId(value.event_id) };
    case 'frame':
      return {
        type: 'frame',
        eventId: requireEventId(value.event_id),
        event: eventFromWire(value.event),
      };
    default:
      throw validation(`invalid inv/want message type ${describeUntrusted(value.type)}`);
  }
}

function eventToWire(event: NostrEvent): Record<string, unknown> {
  const parsed = eventFromWire(event);
  return {
    id: parsed.id,
    pubkey: parsed.pubkey,
    created_at: parsed.created_at,
    kind: parsed.kind,
    tags: parsed.tags,
    content: parsed.content,
    sig: parsed.sig,
  };
}

function eventFromWire(value: unknown): NostrEvent {
  if (!isRecord(value)) throw validation('invalid inv/want event structure');
  const tags = value.tags;
  if (
    !Array.isArray(tags) ||
    tags.some((tag) => !Array.isArray(tag) || tag.some((part) => typeof part !== 'string'))
  ) {
    throw validation('invalid inv/want event tags');
  }
  if (
    typeof value.id !== 'string' ||
    !/^[0-9a-f]{64}$/.test(value.id) ||
    typeof value.pubkey !== 'string' ||
    !/^[0-9a-f]{64}$/.test(value.pubkey) ||
    typeof value.sig !== 'string' ||
    !/^[0-9a-f]{128}$/.test(value.sig) ||
    typeof value.content !== 'string'
  ) {
    throw validation('invalid inv/want event structure');
  }
  return {
    id: value.id,
    pubkey: value.pubkey,
    created_at: requireNonNegativeSafeInteger(value.created_at, 'event timestamp'),
    kind: requireU16(value.kind, 'event kind'),
    tags: tags.map((tag) => [...(tag as string[])]),
    content: value.content,
    sig: value.sig,
  };
}

function requireEventId(value: unknown): string {
  if (typeof value !== 'string' || !/^[0-9a-f]{64}$/.test(value)) {
    throw validation(`invalid inv/want event id ${describeUntrusted(value)}`);
  }
  return value;
}

function requireU8(value: unknown, field: string): number {
  const number = requireNonNegativeSafeInteger(value, field);
  if (number > 255) throw validation(`invalid inv/want ${field} ${number}`);
  return number;
}

function requireU16(value: unknown, field: string): number {
  const number = requireNonNegativeSafeInteger(value, field);
  if (number > 65_535) throw validation(`invalid inv/want ${field} ${number}`);
  return number;
}

function requireU32(value: unknown, field: string): number {
  const number = requireNonNegativeSafeInteger(value, field);
  if (number > 0xffff_ffff) throw validation(`invalid inv/want ${field} ${number}`);
  return number;
}

function requireNonNegativeSafeInteger(value: unknown, field: string): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    throw validation(`invalid inv/want ${field} ${describeUntrusted(value)}`);
  }
  return value;
}

function requireSafeInteger(value: unknown, field: string): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value)) {
    throw validation(`invalid inv/want ${field} ${describeUntrusted(value)}`);
  }
  return value;
}

function describeUntrusted(value: unknown): string {
  if (typeof value === 'string') return JSON.stringify(value.length > 64 ? `${value.slice(0, 64)}...` : value);
  if (typeof value === 'number' || typeof value === 'boolean' || value === null || value === undefined) {
    return String(value);
  }
  return `[${Array.isArray(value) ? 'array' : typeof value}]`;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function validation(message: string): PubsubError {
  return PubsubError.validation(message);
}
