import { randomFillSync } from 'node:crypto';

/**
 * Time-ordered UUIDv7 for event and job IDs. New keys append to B-tree indexes,
 * so writes log fewer full-page images to WAL than `crypto.randomUUID()`.
 */
export function uuidv7(): string {
  const b = randomFillSync(new Uint8Array(16));
  let ms = Date.now();
  for (let i = 5; i >= 0; i--) {
    b[i] = ms % 256;
    ms = Math.floor(ms / 256);
  }
  b[6] = (b[6] & 0x0f) | 0x70;
  b[8] = (b[8] & 0x3f) | 0x80;
  let hex = '';
  for (const x of b) hex += x.toString(16).padStart(2, '0');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}
