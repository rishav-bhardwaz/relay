import { randomFillSync } from "node:crypto";

/** A UUIDv7 generator with its own monotonic state. */
export function createUuidv7(): (now?: number) => string {
  let lastMs = -1;
  let seq = 0;
  return (now: number = Date.now()) => {
    if (now > lastMs) {
      lastMs = now;
      seq = randomSeq();
    } else if (++seq > 0xfff) {
      // Same millisecond (or the clock went back) and the counter is full:
      // borrow the next millisecond rather than ever going backwards.
      lastMs += 1;
      seq = randomSeq();
    }
    return format(lastMs, seq);
  };
}

/**
 * A UUIDv7: 48-bit Unix milliseconds, a 12-bit counter, then randomness. Ids
 * sort by creation time, which keeps the outbox index append-only and gives a
 * stable tie-break for per-key ordering. Ids from one process are strictly
 * increasing, even within a millisecond and even if the wall clock steps back.
 */
export const uuidv7: (now?: number) => string = createUuidv7();

function format(ms: number, seq: number): string {
  const bytes = new Uint8Array(16);
  randomFillSync(bytes, 8);
  const big = BigInt(ms);
  for (let i = 0; i < 6; i++) bytes[i] = Number((big >> BigInt(8 * (5 - i))) & 0xffn);
  bytes[6] = 0x70 | ((seq >> 8) & 0x0f);
  bytes[7] = seq & 0xff;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function randomSeq(): number {
  const b = new Uint8Array(2);
  randomFillSync(b);
  return ((b[0]! << 8) | b[1]!) & 0x7ff; // start in the lower half: room to count up
}

/** The creation time encoded in a UUIDv7. */
export function uuidv7Time(id: string): Date {
  return new Date(Number.parseInt(id.replaceAll("-", "").slice(0, 12), 16));
}
