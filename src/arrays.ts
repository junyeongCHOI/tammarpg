import { hashBatch, hashInto } from '#sha256';

// PostgreSQL array_send format, one dimension with lower bound 1.
export const HEADER = 20;
const BYTEA = 17;
const TEXT = 25;
const UUID = 2950;
const TIMESTAMPTZ = 1184;
const PG_EPOCH_MS = 946684800000n;

// PostgreSQL timestamps on the wire are signed microseconds since 2000-01-01 UTC.
function micros(at: Date): bigint {
  if (!(at instanceof Date) || !Number.isFinite(at.getTime())) throw new TypeError('Expected valid Date');
  return (BigInt(at.getTime()) - PG_EPOCH_MS) * 1000n;
}

export function timestamp(at: Date): Buffer {
  const data = Buffer.allocUnsafe(8);
  data.writeBigInt64BE(micros(at));
  return data;
}

export function timestampArray(values: readonly Date[]): Buffer {
  const data = arrayBuffer(values.length, values.length * 8, TIMESTAMPTZ);
  let pos = HEADER;
  for (const at of values) {
    data.writeInt32BE(8, pos);
    data.writeBigInt64BE(micros(at), pos + 4);
    pos += 12;
  }
  return complete(data, pos);
}

// Immediate events use SQL NULL (length -1).
export function eventTimestamps(values: readonly (Date | null)[]): Buffer {
  let count = 0;
  for (const at of values) if (at !== null) count++;
  if (count === values.length) return timestampArray(values as readonly Date[]);
  const data = arrayBuffer(values.length, count * 8, TIMESTAMPTZ);
  data.writeInt32BE(1, 4);
  let pos = HEADER;
  for (const at of values) {
    if (at === null) {
      data.writeInt32BE(-1, pos);
      pos += 4;
    } else {
      data.writeInt32BE(8, pos);
      data.writeBigInt64BE(micros(at), pos + 4);
      pos += 12;
    }
  }
  return complete(data, pos);
}

// A mutable or custom iterable can yield fewer bytes than its declared size.
// Never hand unused bytes from allocUnsafe to the driver.
function complete(data: Buffer, written: number): Buffer {
  if (written !== data.length) throw new Error('Array changed during encoding');
  return data;
}

function arrayBuffer(count: number, byteLength: number, type: number, spare?: Buffer): Buffer {
  const size = HEADER + count * 4 + byteLength;
  if (size > 0x3fffffff) throw new RangeError('PostgreSQL array is too large');
  const data = spare && spare.length >= size
    ? spare.length === size ? spare : spare.subarray(0, size)
    : Buffer.allocUnsafe(size);
  data.writeInt32BE(1, 0);
  data.writeInt32BE(0, 4);
  data.writeInt32BE(type, 8);
  data.writeInt32BE(count, 12);
  data.writeInt32BE(1, 16);
  return data;
}

/** Reserve a bytea[] header and element lengths for direct frame encoding. */
export function byteaBuffer(count: number, bytes: number, spare?: Buffer): Buffer {
  return arrayBuffer(count, bytes, BYTEA, spare);
}

export function byteaArray(values: readonly Buffer[], spare?: Buffer): Buffer {
  if (values.length < 1 || values.length > 1000) throw new RangeError('Expected 1..1000 bodies');
  let size = 0;
  for (const value of values) {
    if (!Buffer.isBuffer(value)) throw new TypeError('Expected a Buffer for each body');
    size += value.length;
  }
  const data = byteaBuffer(values.length, size, spare);
  let pos = HEADER;
  for (const value of values) {
    data.writeInt32BE(value.length, pos);
    data.set(value, pos + 4);
    pos += value.length + 4;
  }
  return complete(data, pos);
}

/** Hash original snapshots directly, independent of compression boundaries. */
export function bodyDigests(sources: readonly Buffer[], count: number, spare?: Buffer): Buffer {
  if (!Number.isInteger(count) || count < 1 || count > 1000) throw new RangeError('Expected 1..1000 bodies');
  const data = byteaBuffer(count, count * 32, spare);
  let pos = HEADER;
  for (const source of sources) {
    const n = source.readInt32BE(12);
    checkHeader(n, source);
    if (hashBatch) {
      const next = pos + 36 * n;
      hashBatch(source.subarray(HEADER), data.subarray(pos, next));
      pos = next;
      continue;
    }
    let start = HEADER;
    for (let i = 0; i < n; i++) {
      const end = bodyEnd(source, start, 0);
      data.writeInt32BE(32, pos);
      hashInto(source.subarray(start + 4, end), data, pos + 4);
      pos += 36;
      start = end;
    }
    if (start !== source.length) throw new Error('Trailing bytes in bytea[]');
  }
  return complete(data, pos);
}

export function textArray(values: readonly string[]): Buffer {
  let size = 0;
  for (const value of values) {
    if (typeof value !== 'string') throw new TypeError('Expected a string payload');
    size += Buffer.byteLength(value);
  }
  const data = arrayBuffer(values.length, size, TEXT);
  let pos = HEADER;
  for (const value of values) {
    const length = data.write(value, pos + 4, 'utf8');
    data.writeInt32BE(length, pos);
    pos += length + 4;
  }
  return complete(data, pos);
}

// Decode UUID pairs directly into the wire buffer.
const hexDigit = new Int8Array(128).fill(-1);
for (let i = 0; i < 10; i++) hexDigit[48 + i] = i;
for (let i = 0; i < 6; i++) hexDigit[65 + i] = hexDigit[97 + i] = 10 + i;
const uuidOffsets = new Uint8Array([0, 2, 4, 6, 9, 11, 14, 16, 19, 21, 24, 26, 28, 30, 32, 34]);

function uuidShape(value: string): void {
  if (typeof value !== 'string' || value.length !== 36 ||
      value[8] !== '-' || value[13] !== '-' || value[18] !== '-' || value[23] !== '-') {
    throw new TypeError('Expected a canonical UUID');
  }
}

export function uuidParam(value: string): string {
  uuidShape(value);
  for (let i = 0; i < 16; i++) {
    const pos = uuidOffsets[i];
    if (!(hexDigit[value.charCodeAt(pos)] >= 0 && hexDigit[value.charCodeAt(pos + 1)] >= 0)) {
      throw new TypeError('Expected a canonical UUID');
    }
  }
  return value;
}

export function uuidArray(values: readonly string[]): Buffer {
  const data = arrayBuffer(values.length, values.length * 16, UUID);
  let pos = HEADER;
  for (const value of values) {
    uuidShape(value);
    data.writeInt32BE(16, pos);
    pos += 4;
    for (let i = 0; i < 16; i++) {
      const start = uuidOffsets[i];
      const high = hexDigit[value.charCodeAt(start)], low = hexDigit[value.charCodeAt(start + 1)];
      // Non-ASCII code units index outside the table and return undefined.
      if (!(high >= 0 && low >= 0)) throw new TypeError('Expected a canonical UUID');
      data[pos++] = (high << 4) | low;
    }
  }
  return complete(data, pos);
}

/** A single issued range. Its body views share one backing buffer. */
export interface Block {
  readonly blockId: string;
  /** Zero-based offset of this range inside the original block. */
  readonly first: number;
  readonly receipt: string;
  readonly count: number;
  readonly expiresAt: Date | null;
  readonly ackDueAt: Date;
  /** Index relative to this range, starting at zero. */
  body(index: number): Buffer;
}

export function checkIndex(index: number, count: number): void {
  if (!Number.isInteger(index) || index < 0 || index >= count) {
    throw new RangeError('Item index outside the received range');
  }
}

function checkHeader(count: number, data: Buffer): void {
  if (!Number.isInteger(count) || count < 1 || count > 1000 ||
      data.length < HEADER || data.readInt32BE(0) !== 1 ||
      data.readInt32BE(4) !== 0 || data.readInt32BE(8) !== BYTEA ||
      data.readInt32BE(12) !== count) {
    throw new Error('Invalid bytea[] header');
  }
}

function bodyEnd(data: Buffer, pos: number, prefix: number): number {
  const length = data.readInt32BE(pos);
  const end = pos + 4 + length;
  if (length < prefix || end > data.length) throw new Error('Invalid bytea[] element');
  return end;
}

function offsets(count: number, data: Buffer, prefix = 0): Uint32Array {
  checkHeader(count, data);
  const starts = new Uint32Array(count + 1);
  let pos = HEADER;
  for (let i = 0; i < count; i++) {
    starts[i] = pos + 4;
    pos = bodyEnd(data, pos, prefix);
  }
  if (pos !== data.length) throw new Error('Trailing bytes in bytea[]');
  starts[count] = pos + 4;
  return starts;
}

// An exported item must not keep a whole decoded frame or a range alive.
function copyBody(data: Buffer, start: number, end: number): Buffer {
  const result = Buffer.allocUnsafe(end - start);
  data.copy(result, 0, start, end);
  return result;
}

export function decodeBlock(
  blockId: string, first: number, receipt: string, count: number,
  data: Buffer, expiresAt: Date | null, ackDueAt: Date
): Block {
  const starts = offsets(count, data);
  return {
    blockId, first, receipt, count, expiresAt, ackDueAt,
    body(index) {
      checkIndex(index, count);
      return copyBody(data, starts[index], starts[index + 1] - 4);
    },
  };
}

export interface ScheduledBlock extends Block {
  readonly scheduledAt: Date;
  readonly shard: number;
  /** Null for immutable fixed blocks, where (blockId, first + index) is the key. */
  eventId(index: number): string | null;
}

// Fill a fixed-width UUID synchronously. The returned string owns its bytes.
const uuidText = Buffer.from('00000000-0000-0000-0000-000000000000');
const hexChars = Buffer.from('0123456789abcdef');

export function readId(body: Buffer, offset = 0): string {
  if (!Number.isInteger(offset) || offset < 0 || body.length - offset < 16) throw new Error('Missing buffered event ID');
  for (let i = 0; i < 16; i++) {
    const byte = body[offset + i];
    const start = uuidOffsets[i];
    uuidText[start] = hexChars[byte >> 4];
    uuidText[start + 1] = hexChars[byte & 15];
  }
  return uuidText.toString('latin1');
}

export function decodeScheduledBlock(
  buffered: boolean, blockId: string, first: number, receipt: string, count: number,
  data: Buffer, expiresAt: Date | null, ackDueAt: Date, scheduledAt: Date, shard: number
): ScheduledBlock {
  const prefix = buffered ? 16 : 0;
  const starts = offsets(count, data, prefix);
  return {
    blockId, first, receipt, count, expiresAt, ackDueAt, scheduledAt, shard,
    body(index) {
      checkIndex(index, count);
      return copyBody(data, starts[index] + prefix, starts[index + 1] - 4);
    },
    eventId(index) {
      checkIndex(index, count);
      return buffered ? readId(data, starts[index]) : null;
    },
  };
}

/** Single scheduled row has a fixed 16-byte UUID prefix and no array framing. */
export function decodeSolo(
  blockId: string, first: number, receipt: string, count: number, data: Buffer,
  expiresAt: Date | null, ackDueAt: Date, scheduledAt: Date, shard: number
): ScheduledBlock {
  if (count !== 1 || data.length < 16) throw new Error('Invalid scheduled item');
  const id = readId(data);
  const body = data.subarray(16);
  return {
    blockId, first, receipt, count, expiresAt, ackDueAt, scheduledAt, shard,
    body(index) { checkIndex(index, 1); return body; },
    eventId(index) { checkIndex(index, 1); return id; },
  };
}

/** Copy consecutive elements including their original length words. */
export function bodyRange(source: Buffer, offset: number, count: number, limit: number, scratch?: Buffer): Buffer | null {
  let end = offset;
  for (let i = 0; i < count; i++) end = bodyEnd(source, end, 0);
  const length = end - offset;
  if (HEADER + length > limit) return null;
  const data = arrayBuffer(count, length - count * 4, BYTEA, scratch);
  data.set(new Uint8Array(source.buffer, source.byteOffset + offset, length), HEADER);
  return data;
}

/** Keep internal views only until the payloads leave the decoder. */
export function unpackBodies(data: Buffer, framed = false, delivered = 0): Buffer[] {
  if (data.length < HEADER || data.readInt32BE(16) !== 1) throw new Error('Invalid array bounds');
  const count = data.readInt32BE(12);
  if (framed && (count < 2 || count > 64)) throw new Error('Invalid frame count');
  checkHeader(count, data);
  const bodies = new Array<Buffer>(count);
  let pos = HEADER;
  for (let i = 0; i < count; i++) {
    const end = bodyEnd(data, pos, 0);
    bodies[i] = delivered >= count ? copyBody(data, pos + 4, end) : data.subarray(pos + 4, end);
    pos = end;
  }
  if (pos !== data.length) throw new Error('Trailing bytes in bytea[]');
  return bodies;
}
