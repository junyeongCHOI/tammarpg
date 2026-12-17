// Bun writes the digest into caller-owned memory. Copy before the next synchronous call.
const scratch = Buffer.allocUnsafe(32);
export const hashBatch: ((source: Buffer, output: Buffer) => void) | undefined = undefined;

export function hashInto(body: Buffer, data: Buffer, offset: number): void {
  Bun.SHA256.hash(body, scratch);
  data.set(scratch, offset);
}
