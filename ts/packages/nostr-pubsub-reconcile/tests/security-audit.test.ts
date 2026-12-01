import { describe, expect, it } from 'vitest';
import { Reconciliation } from '../src/index.js';

function record(timestamp: bigint, byte: number) {
  const id = new Uint8Array(32);
  id[31] = byte;
  return { timestamp, id };
}

describe('reconcile security regressions', () => {
  it('emits each local record in have at most once across repeated empty IdList rounds', async () => {
    const local = [record(1n, 1), record(2n, 2), record(3n, 3), record(50n, 4)];
    const session = new Reconciliation(local, { since: 0n, until: 200n });
    await session.initiate();

    // Range 1: [0..10) IdList([]) covering records 1, 2, 3.
    // Range 2: [10..inf) mismatched Fingerprint keeping the session open for round 2.
    const frame = new Uint8Array(8 + 16);
    frame.set([0x61, 0x0b, 0x00, 0x02, 0x00, 0x00, 0x00, 0x01], 0);
    frame.fill(0xff, 8);

    const first = await session.reconcile(frame);
    expect(first.have).toHaveLength(3);
    expect(first.next).toBeDefined();

    const second = await session.reconcile(frame);
    expect(second.have).toEqual([]);
  });
});
