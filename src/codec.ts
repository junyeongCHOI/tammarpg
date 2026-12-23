import { HEADER as ARRAY_HEADER, byteaBuffer } from './arrays.js';
import { isUtf8 } from 'node:buffer';
import * as zlib from 'node:zlib';

export interface CompressionOptions {
  /** Native Zstandard compression level, 1..9. Default 1. */
  readonly level?: number;
  /** Skip compression below this many bytes. Default 512. */
  readonly thresholdBytes?: number;
  /** Minimum reduction including framing overhead. Default 32 bytes. */
  readonly minSavingsBytes?: number;
  /** Max uncompressed message size, enforced on reads and writes. Default 16 MiB. */
  readonly maxBytes?: number;
}

// Big-endian envelope: magic[8] version[1] kind[1] size[4] body CRC32[4]; CRC covers header and body.
const MAGIC_HIGH = 0x89545047;
const MAGIC_LOW = 0x0d0a1a0a;
const MAGIC = Buffer.from('895450470d0a1a0a', 'hex');
const VERSION = 1;
const ESCAPED = 0;
const ZSTD = 1;
const HEADER = 14;
const OVERHEAD = HEADER + 4;
const MAX_BYTES = 0x3fffffff - OVERHEAD;

function marked(body: Buffer): boolean {
  return body.length >= 8 && body.readUInt32BE(0) === MAGIC_HIGH && body.readUInt32BE(4) === MAGIC_LOW;
}

function frame(kind: number, size: number, body: Buffer, wire: Buffer = Buffer.allocUnsafe(OVERHEAD + body.length)): Buffer {
  wire.writeUInt32BE(MAGIC_HIGH, 0);
  wire.writeUInt32BE(MAGIC_LOW, 4);
  wire[8] = VERSION;
  wire[9] = kind;
  wire.writeUInt32BE(size, 10);
  wire.set(body, HEADER);
  wire.writeUInt32BE(zlib.crc32(wire.subarray(0, -4)), wire.length - 4);
  return wire;
}

function bounded(key: string, value: number, min: number, max: number): number {
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new RangeError(`Expected ${key} in ${min}..${max}`);
  }
  return value;
}

// Require one complete zstd frame with known size, checksum and no dictionary.
function validFrame(body: Buffer, expected: number): boolean {
  if (body.length < 13 || body.readUInt32LE(0) !== 0xfd2fb528) return false;
  const descriptor = body[4];
  if ((descriptor & 0x1f) !== 4) return false;
  const single = (descriptor & 0x20) !== 0;
  const flag = descriptor >>> 6;
  if (flag === 3 || (!flag && !single)) return false;
  let pos = single ? 5 : 6;
  const n = 1 << flag;
  if (body.readUIntLE(pos, n) + (n === 2 ? 256 : 0) !== expected) return false;
  pos += n;
  const end = body.length - 4; // content checksum
  while (pos + 3 <= end) {
    const header = body.readUIntLE(pos, 3);
    const type = (header >>> 1) & 3;
    if (type === 3) return false;
    pos += 3 + (type === 1 ? 1 : header >>> 3);
    if (header & 1) return pos === end;
  }
  return false;
}

/** Unframed payloads pass through by reference, not copied. */
export class PayloadCodec {
  private readonly threshold: number;
  private readonly savings: number;
  private readonly max: number;
  protected readonly compress: Record<number, number>;
  private readonly decompress: Record<number, number>;

  /** Without `compress`, only bodies that start with the reserved prefix change. */
  constructor(options: CompressionOptions = {}, compress = true) {
    if (typeof zlib.zstdCompressSync !== 'function' || typeof zlib.zstdDecompressSync !== 'function') {
      throw new Error('Compression requires native Zstandard support in node:zlib');
    }
    if (!options || typeof options !== 'object' || Array.isArray(options)) {
      throw new TypeError('Expected compression options');
    }
    const { level = 1, thresholdBytes = 512, minSavingsBytes = 32, maxBytes = 16 * 1024 * 1024 } = options;
    this.threshold = compress ? bounded('thresholdBytes', thresholdBytes, 0, MAX_BYTES) : Infinity;
    this.savings = bounded('minSavingsBytes', minSavingsBytes, 0, MAX_BYTES);
    this.max = bounded('maxBytes', maxBytes, 1, MAX_BYTES);
    this.compress = {
      [zlib.constants.ZSTD_c_compressionLevel]: bounded('level', level, 1, 9),
      [zlib.constants.ZSTD_c_checksumFlag]: 1,
    };
    this.decompress = {
      [zlib.constants.ZSTD_d_windowLogMax]: Math.max(10, Math.ceil(Math.log2(this.max))),
    };
  }

  /** Keep raw text if base64 would erase the savings. */
  encodeText(input: string): string {
    if (typeof input !== 'string' || input.includes('\0')) throw new TypeError('Expected text without NUL');
    const length = Buffer.byteLength(input);
    if (length > this.max) throw new RangeError('Message exceeds maxBytes');
    if (length >= this.threshold) {
      const bytes = Buffer.from(input);
      const wire = this.encode(bytes);
      if (wire !== bytes && 7 + 4 * Math.ceil(wire.length / 3) + this.savings <= length) {
        return '~pqz1:z' + wire.toString('base64');
      }
    }
    return input.startsWith('~pqz1:') ? '~pqz1:r' + input : input;
  }

  decodeText(input: string): string {
    if (input.startsWith('~pqz1:z')) {
      const bytes = input.slice(7);
      if (bytes.length > 4 * Math.ceil((this.max + OVERHEAD) / 3)) throw new RangeError('Message exceeds maxBytes');
      const wire = Buffer.from(bytes, 'base64');
      if (wire.toString('base64') !== bytes) throw new Error('Invalid compressed text');
      const plain = this.decodeFrame(wire);
      if (!isUtf8(plain) || plain.includes(0)) throw new Error('Invalid UTF-8 text payload');
      return plain.toString('utf8');
    }
    if (input.startsWith('~pqz1:')) {
      if (!input.startsWith('~pqz1:r~pqz1:')) throw new Error('Invalid escaped text');
      input = input.slice(7);
    }
    if (Buffer.byteLength(input) > this.max) throw new RangeError('Message exceeds maxBytes');
    return input;
  }

  checkSize(input: Buffer): void {
    if (!Buffer.isBuffer(input)) throw new TypeError('Expected a Buffer payload');
    if (input.length > this.max) throw new RangeError('Message exceeds maxBytes');
  }

  /** Marked bodies need escaping even below the threshold. */
  canStoreRaw(input: Buffer): boolean {
    return input.length < this.threshold && !marked(input);
  }

  /** Whether encode would change no body in this bytea[]. One native search costs less than visiting each body. */
  keepsAll(bodies: Buffer): boolean {
    return this.threshold === Infinity && !bodies.includes(MAGIC);
  }

  encode(input: Buffer): Buffer {
    const compressed = this.compressBody(input, this.compress);
    if (compressed) return frame(ZSTD, input.length, compressed);
    return marked(input) ? frame(ESCAPED, input.length, input) : input;
  }

  protected compressBody(input: Buffer, params: Record<number, number>): Buffer | undefined {
    this.checkSize(input);
    const size = input.length;
    if (size >= this.threshold && size > OVERHEAD + this.savings) {
      const compressed = zlib.zstdCompressSync(input, {
        params,
        pledgedSrcSize: size,
        chunkSize: Math.max(64, Math.min(65536, size)),
      });
      if (compressed.length + OVERHEAD + this.savings <= size) return compressed;
    }
  }

  decodeFrame(wire: Buffer): Buffer {
    if (!Buffer.isBuffer(wire) || !marked(wire) || wire[9] !== ZSTD) throw new Error('Invalid shared frame');
    return this.decode(wire);
  }

  decode(wire: Buffer): Buffer {
    if (!Buffer.isBuffer(wire)) throw new TypeError('Expected a Buffer payload');
    if (!marked(wire)) {
      if (wire.length > this.max) throw new RangeError('Message exceeds maxBytes');
      return wire;
    }
    if (wire.length < OVERHEAD || wire[8] !== VERSION || (wire[9] !== ESCAPED && wire[9] !== ZSTD)) {
      throw new Error('Invalid payload envelope');
    }
    const size = wire.readUInt32BE(10);
    if (size > this.max || wire.length > this.max + OVERHEAD) throw new RangeError('Message exceeds maxBytes');
    if (wire.readUInt32BE(wire.length - 4) !== zlib.crc32(wire.subarray(0, -4))) {
      throw new Error('Invalid payload checksum');
    }
    const body = wire.subarray(HEADER, -4);
    if (wire[9] === ESCAPED) {
      if (body.length !== size || !marked(body)) throw new Error('Invalid escaped payload');
      return body;
    }
    if (size < wire.length || !validFrame(body, size)) {
      throw new Error('Invalid compressed payload');
    }
    const decoded = zlib.zstdDecompressSync(body, {
      params: this.decompress,
      maxOutputLength: size,
      // One chunk for typical frames avoids a second output copy; cap it at 1 MiB.
      chunkSize: Math.max(64, Math.min(1048576, size + 1)),
    });
    if (decoded.length !== size) throw new Error('Compressed payload length mismatch');
    return decoded;
  }
}

export interface CompressedFrame {
  size: number;
  body: Buffer;
}

/** Shared-frame codec; its settings don't affect per-message encoding. */
export class FrameCodec extends PayloadCodec {
  // hashLog 10: a 1,024-entry match table for small level-1 frames.
  private readonly small = this.compress[zlib.constants.ZSTD_c_compressionLevel] === 1
    ? { ...this.compress, [zlib.constants.ZSTD_c_hashLog]: 10 }
    : this.compress;

  compressFrame(input: Buffer, count: number): CompressedFrame | undefined {
    const size = input.length;
    const body = this.compressBody(input, size <= 32768 ? this.small : this.compress);
    if (body && body.length + OVERHEAD + 36 * count < size) return { size, body };
  }
}

export function frameParameter(frames: CompressedFrame[], spare?: Buffer): Buffer {
  let bytes = 0;
  for (const f of frames) bytes += OVERHEAD + f.body.length;
  const data = byteaBuffer(frames.length, bytes, spare);
  let offset = ARRAY_HEADER;
  for (const f of frames) {
    const length = OVERHEAD + f.body.length;
    data.writeInt32BE(length, offset);
    offset += 4;
    frame(ZSTD, f.size, f.body, data.subarray(offset, offset + length));
    offset += length;
  }
  if (offset !== data.length) throw new Error('Incomplete frame array');
  return data;
}
