import { hash } from 'node:crypto';
import { createRequire } from 'node:module';

type BatchHash = (source: Buffer, output: Buffer) => void;

function load(): BatchHash | undefined {
  if (process.env.TAMMARPG_NATIVE === '0') return;
  try {
    return createRequire(import.meta.url)('../native/build/Release/tammarpg.node');
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code;
    if (code !== 'MODULE_NOT_FOUND' && code !== 'ERR_DLOPEN_FAILED') throw error;
  }
}

export const hashBatch = load();

export function hashInto(body: Buffer, data: Buffer, offset: number): void {
  data.write(hash('sha256', body), offset, 32, 'hex');
}
