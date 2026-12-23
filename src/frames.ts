import { HEADER, bodyDigests, bodyRange, byteaArray, eventTimestamps, textArray, timestamp, unpackBodies, uuidArray } from './arrays.js';
import { deliveredEvent, frameReceiptSuffixes, undecodable, type DeliveredEvent, type DeliveryRow } from './events.js';
import type { Batch, BatchResult } from './auto-batch.js';
import { FrameCodec, frameParameter, type CompressedFrame, PayloadCodec, type CompressionOptions } from './codec.js';

// The compact query returns either whole frames or ordinary deliveries, never both.
export type FrameRow = [null, string, null, string, number, Date | null, Date | null, Date,
  string, null, Buffer, string];
export type EventRow = DeliveryRow | FrameRow;

export interface Claim {
  readonly events: DeliveredEvent[];
  /** Events claimed, including the rejected ones. */
  readonly count: number;
  /** Receipt of the first event claimed. */
  readonly first?: string;
  /** Receipts of the events whose payload cannot be decoded, by reason. */
  readonly rejected?: Map<string, string[]>;
}

const FRAME_LIMIT = 16 * 1024 * 1024;
const BULK_SCRATCH_LIMIT = 64 * 1024;
const SEND_SCRATCH_LIMIT = 128 * 1024;
type Submit = (name: string, text: string, args: unknown[]) => Promise<boolean[]>;

// Custom pg type parsers may return non-Date values.
function copyDate(value: Date): Date {
  return value instanceof Date ? new Date(value.getTime()) : value;
}

// Database-wide maintenance, so ignore the caller's codec settings.
export function compactFrame(wire: Buffer, removed: bigint): Buffer | null {
  const codec = new PayloadCodec({ thresholdBytes: 0, minSavingsBytes: 0 });
  const bodies = unpackBodies(codec.decodeFrame(wire), true);
  const empty = Buffer.alloc(0);
  for (let i = 0; i < bodies.length; i++) {
    if (removed & (1n << BigInt(i))) bodies[i] = empty;
  }
  const raw = byteaArray(bodies);
  const next = codec.encode(raw);
  return next !== raw && next.length < wire.length ? next : null;
}

function reject(rejected: Map<string, string[]>, error: unknown, receipts: string[]): void {
  const reason = undecodable(error);
  const same = rejected.get(reason);
  if (same) same.push(...receipts);
  else rejected.set(reason, receipts);
}

export class EventFrames {
  private readonly frame: FrameCodec;
  private bulkScratch?: Buffer;
  private sendScratch?: Buffer;
  private digestScratch?: Buffer;

  constructor(private readonly codec: PayloadCodec, options: CompressionOptions) {
    this.frame = new FrameCodec({ ...options, maxBytes: FRAME_LIMIT });
  }

  releaseScratch(): void {
    this.bulkScratch = undefined;
    this.digestScratch = undefined;
    this.sendScratch = undefined;
  }

  private digests(bodies: Buffer[], count: number): Buffer {
    const spare = this.digestScratch;
    this.digestScratch = undefined;
    return bodyDigests(bodies, count, spare);
  }

  async publishAutomaticFrames(batches: Batch[], submit: Submit): Promise<boolean | undefined> {
    const ids: string[] = [];
    for (const b of batches) ids.push(...b.ids);
    if (new Set(ids).size !== ids.length) return;
    const compressed: CompressedFrame[] = [];
    for (const b of batches) {
      const part = this.encodeFrame(b.bodies, b.ids.length);
      if (!part) return;
      compressed.push(part);
    }
    // Hash each original body so retries can use different frame boundaries.
    const digests = this.digests(batches.map(b => b.bodies), ids.length);
    return this.submitFrames(batches[0], uuidArray(ids), digests, compressed, submit);
  }

  private async submitFrames(b: Batch, ids: Buffer, digests: Buffer,
                             packed: Buffer | CompressedFrame[], submit: Submit) {
    const single = Buffer.isBuffer(packed);
    const at = b.dates?.[0];
    // The driver may serialize lazily, so a send owns its scratch until the reply.
    const spare = single ? undefined : this.sendScratch;
    if (spare) this.sendScratch = undefined;
    const frames = single ? packed : frameParameter(packed, spare);
    if (!single) packed.length = 0;
    try {
      // All-new or full replay; mixed results raise TP001, so one flag covers the send.
      const args = [b.lane, ids, b.types![0], digests, frames, at ? timestamp(at) : null, b.ttl];
      const result = await (b.required
        ? submit(single ? 'tammarpg_publish_frame_required' : 'tammarpg_publish_frames_required',
          single ? 'SELECT (tammarpg.publish_frame($1,$2::uuid[],$3,$4::bytea[],$5::bytea,$6::timestamptz,$7,$8::text[]))[1:1]'
            : 'SELECT (tammarpg.publish_frames($1,$2::uuid[],$3,$4::bytea[],$5::bytea[],$6::timestamptz,$7,$8::text[]))[1:1]',
          [...args, b.required.param])
        : submit(single ? 'tammarpg_publish_frame' : 'tammarpg_publish_frames',
          single ? 'SELECT (tammarpg.publish_frame($1,$2::uuid[],$3,$4::bytea[],$5::bytea,$6::timestamptz,$7))[1:1]'
            : 'SELECT (tammarpg.publish_frames($1,$2::uuid[],$3,$4::bytea[],$5::bytea[],$6::timestamptz,$7))[1:1]',
          args));
      if (!single && frames.buffer.byteLength <= SEND_SCRATCH_LIMIT) {
        this.sendScratch = spare && spare.length >= frames.length ? spare : frames;
      }
      if (!Array.isArray(result) || result.length !== 1 || typeof result[0] !== 'boolean') {
        throw new Error('Invalid frame insert result');
      }
      if (digests.buffer.byteLength <= BULK_SCRATCH_LIMIT) this.digestScratch = digests;
      return result[0];
    } catch (error) {
      // Only TP001 confirms rollback; the caller retries at the original boundaries.
      if ((error as {code?: string})?.code !== 'TP001') throw error;
      return;
    }
  }

  private encodeFrame(group: Buffer, count: number): CompressedFrame | undefined {
    if (group.length > FRAME_LIMIT) return;
    return this.frame.compressFrame(group, count);
  }

  private pack(bodies: Buffer, count: number): Buffer | CompressedFrame[] | undefined {
    if (count <= 64) {
      // A single frame is already the bytea parameter.
      if (bodies.length > FRAME_LIMIT) return;
      const wire = this.frame.encode(bodies);
      return wire !== bodies && wire.length + 36 * count < bodies.length ? wire : undefined;
    }
    // Compressed parts own their bytes, so scratch is reusable while a prior send awaits.
    const compressed: CompressedFrame[] = [];
    let scratch = this.bulkScratch;
    let offset = HEADER;
    for (let i = 0; i < count;) {
      const end = count - i === 65 ? i + 63 : Math.min(i + 64, count);
      const group = bodyRange(bodies, offset, end - i, FRAME_LIMIT, scratch);
      if (!group) return;
      const part = this.encodeFrame(group, end - i);
      if (!part) return;
      if (i === 0 && group.buffer.byteLength <= BULK_SCRATCH_LIMIT) this.bulkScratch = group;
      compressed.push(part);
      offset += group.length - HEADER;
      scratch = group;
      i = end;
    }
    return compressed;
  }

  async publish(b: Batch, ids: Buffer, pack: boolean, submit: Submit): Promise<BatchResult> {
    const count = b.ids.length;
    const types = b.types!;
    const at = b.dates?.[0] ?? null;
    let digests: Buffer | undefined;
    if (pack && count >= 2 && types.every(type => type === types[0]) &&
        (!b.dates || b.dates.every(date => date?.getTime() === at?.getTime()))) {
      const packed = this.pack(b.bodies, count);
      if (packed) {
        digests = this.digests([b.bodies], count);
        const inserted = await this.submitFrames(b, ids, digests, packed, submit);
        if (inserted !== undefined) return inserted;
      }
    }
    let changed = false;
    const encoded = unpackBodies(b.bodies).map(body => {
      const out = this.codec.encode(body);
      if (out !== body) changed = true;
      return out;
    });
    const args = [b.lane, ids, textArray(types), changed ? byteaArray(encoded) : b.bodies,
      b.dates ? eventTimestamps(b.dates) : null, b.ttl];
    const required = b.required?.param;
    if (!changed) return required
      ? submit('tammarpg_publish_events_mask_required',
        'SELECT tammarpg.publish_events_mask($1,$2::uuid[],$3::text[],$4::bytea[],$5::timestamptz[],$6,$7::text[])',
        [...args, required])
      : submit('tammarpg_publish_events_mask',
        'SELECT tammarpg.publish_events_mask($1,$2::uuid[],$3::text[],$4::bytea[],$5::timestamptz[],$6)', args);
    args.push(digests ?? bodyDigests([b.bodies], count));
    return required
      ? submit('tammarpg_publish_encoded_events_required',
        'SELECT tammarpg.publish_encoded_events($1,$2::uuid[],$3::text[],$4::bytea[],$5::timestamptz[],$6,$7::bytea[],$8::text[])',
        [...args, required])
      : submit('tammarpg_publish_encoded_events',
        'SELECT tammarpg.publish_encoded_events($1,$2::uuid[],$3::text[],$4::bytea[],$5::timestamptz[],$6,$7::bytea[])', args);
  }

  private read(data: unknown, delivered = 64): Buffer[] {
    const bodies = unpackBodies(this.frame.decodeFrame(data as Buffer), true, delivered);
    for (const body of bodies) this.codec.checkSize(body);
    return bodies;
  }

  claim(rows: EventRow[]): Claim {
    return rows[0]?.[11] != null ? this.wholeFrames(rows as FrameRow[]) : this.singleRows(rows as DeliveryRow[]);
  }

  /** One bad body costs only its own event, or its own frame. */
  singleRows(rows: DeliveryRow[]): Claim {
    const errors = this.decode(rows, 8);
    const count = rows.length, first = rows[0]?.[3];
    if (!errors) return { events: rows.map(deliveredEvent), count, first };
    const rejected = new Map<string, string[]>();
    for (const [row, error] of errors) reject(rejected, error, [row[3] as string]);
    return { events: rows.filter(row => !errors.has(row)).map(deliveredEvent), count, first, rejected };
  }

  private wholeFrames(rows: FrameRow[]): Claim {
    // More than one row is returned only for complete 64-member frames.
    const events = new Array<DeliveredEvent>(rows.length * 64);
    let count = 0, claimed = 0;
    let rejected: Map<string, string[]> | undefined;
    for (const row of rows) {
      const [, type, , first, attempt, scheduled, expires, due, , , data, members] = row;
      const ids = members.split(',');
      const prefix = first.slice(0, 33);
      claimed += ids.length;
      let bodies: Buffer[];
      try {
        bodies = this.read(data);
        if (ids.length !== bodies.length) throw new Error('Frame membership mismatch');
      } catch (error) {
        reject(rejected ??= new Map(), error, ids.map((_, i) => prefix + frameReceiptSuffixes[i]));
        continue;
      }
      for (let i = 0; i < ids.length; i++) {
        // Dates are mutable; copy them per event.
        events[count++] = {
          eventId: ids[i], type, payload: bodies[i], receipt: prefix + frameReceiptSuffixes[i], attempt,
          scheduledAt: scheduled && copyDate(scheduled),
          expiresAt: expires && copyDate(expires), ackDueAt: copyDate(due),
        };
      }
    }
    events.length = count;
    return { events, count: claimed, first: rows[0][3], rejected };
  }

  /**
   * Replaces each row's payload and returns the rows where that failed, if any.
   * Partial claims copy selected bodies to avoid retaining undelivered siblings.
   */
  decode(rows: unknown[][], offset: number): Map<unknown[], unknown> | undefined {
    if (!rows.length) return;
    let errors: Map<unknown[], unknown> | undefined;
    const first = rows[0][offset];
    if (first != null && rows[0][offset + 2] != null &&
        rows.every((r, i) => r[offset] === first && r[offset + 1] === i && (!i || r[offset + 2] == null))) {
      try {
        const bodies = this.read(rows[0][offset + 2], rows.length);
        if (rows.length > bodies.length) throw new Error('Missing frame member');
        for (let i = 0; i < rows.length; i++) {
          rows[i][2] = rows.length === bodies.length ? bodies[i] : Buffer.from(bodies[i]);
        }
      } catch (error) {
        return new Map(rows.map(row => [row, error]));
      }
      return;
    }
    let frames: Map<unknown, { wire?: unknown; members: unknown[][] }> | undefined;
    for (const row of rows) {
      const id = row[offset];
      if (id == null) {
        try {
          row[2] = this.codec.decode(row[2] as Buffer);
        } catch (error) {
          (errors ??= new Map()).set(row, error);
        }
        continue;
      }
      frames ??= new Map();
      let frame = frames.get(id);
      if (!frame) {
        frame = { members: [] };
        frames.set(id, frame);
      }
      frame.members.push(row);
      // Null marks a repeated frame, which read() refuses.
      if (row[offset + 2] != null) frame.wire = frame.wire === undefined ? row[offset + 2] : null;
    }
    if (!frames) return errors;
    for (const {wire, members} of frames.values()) {
      try {
        const bodies = this.read(wire, members.length);
        const seen = new Uint8Array(bodies.length);
        for (const row of members) {
          const index = row[offset + 1];
          if (typeof index !== 'number' || !Number.isInteger(index) || !bodies[index]) {
            throw new Error('Missing frame member');
          }
          if (seen[index]) throw new Error('Duplicate frame member');
          seen[index] = 1;
          row[2] = members.length === bodies.length ? bodies[index] : Buffer.from(bodies[index]);
        }
      } catch (error) {
        errors ??= new Map();
        for (const row of members) errors.set(row, error);
      }
    }
    return errors;
  }
}
