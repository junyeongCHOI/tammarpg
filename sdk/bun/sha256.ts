// Shared scratch: Bun writes the digest here, so copy it out before the next hash.
const scratch = Buffer.allocUnsafe(32);
export const hashBatch: ((source: Buffer, output: Buffer) => void) | undefined = undefined;

export function hashInto(body: Buffer, data: Buffer, offset: number): void {
  Bun.SHA256.hash(body, scratch);
  data.set(scratch, offset);
}
