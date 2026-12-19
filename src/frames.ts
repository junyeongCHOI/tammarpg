import { HEADER, bodyDigests, bodyRange, byteaArray, eventTimestamps, textArray, timestamp, unpackBodies, uuidArray } from './arrays.js';
import { frameReceiptSuffixes, type DeliveredEvent, type DeliveryRow } from './events.js';
import type { Batch, BatchResult } from './auto-batch.js';
import { FrameCodec, frameParameter, type CompressedFrame, PayloadCodec, type CompressionOptions } from './codec.js';

// The compact query returns either whole frames or ordinary deliveries, never both.
export type FrameRow = [null, string, null, string, number, Date | null, Date | null, Date,
  string, null, Buffer, string];
export type EventRow = DeliveryRow | FrameRow;

const FRAME_LIMIT = 16 * 1024 * 1024;
const BULK_SCRATCH_LIMIT = 64 * 1024;
const SEND_SCRATCH_LIMIT = 128 * 1024;
type Submit = (name: string, text: string, args: unknown[]) => Promise<boolean[]>;

// Custom pg parsers may return a non-Date. Clone only mutable Date objects.
function copyDate(value: Date): Date {
  return value instanceof Date ? new Date(value.getTime()) : value;
}

// Maintenance is database-wide and independent of the caller's codec settings.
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
    // The driver can defer serialization. A send owns its buffer until the
    // database has replied, including when multiple calls overlap.
    const spare = single ? undefined : this.sendScratch;
    if (spare) this.sendScratch = undefined;
    const frames = single ? packed : frameParameter(packed, spare);
    if (!single) packed.length = 0;
    try {
      // A packed write is all-new or a complete replay. Mixed results raise
      // TP001 and go through per-event checks, so one flag covers this send.
      const args = [b.lane, ids, b.types![0], digests, frames, at ? timestamp(at) : null, b.ttl];
      // Without required consumers the statement is unchanged.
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
      // Only TP001 confirms rollback. The caller can retry at the original boundaries.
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
      // One frame is already the exact bytea parameter. No array assembly
      // or extra compression workspace tuning is needed.
      if (bodies.length > FRAME_LIMIT) return;
      const wire = this.frame.encode(bodies);
      return wire !== bodies && wire.length + 36 * count < bodies.length ? wire : undefined;
    }
    // Each compressed part owns its bytes. The input scratch can be reused
    // synchronously, even if the previous send is still awaiting its reply.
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

  deliveries(rows: FrameRow[]): DeliveredEvent[] {
    // More than one row is returned only for complete 64-member frames.
    const events = new Array<DeliveredEvent>(rows.length * 64);
    let count = 0;
    for (const row of rows) {
      const [, type, , first, attempt, scheduled, expires, due, , , data, members] = row;
      const bodies = this.read(data);
      const ids = members.split(',');
      if (ids.length !== bodies.length) throw new Error('Frame membership mismatch');
      const prefix = first.slice(0, 33);
      for (let i = 0; i < ids.length; i++) {
        // Dates are mutable. Give each caller independent values.
        events[count++] = {
          eventId: ids[i], type, payload: bodies[i], receipt: prefix + frameReceiptSuffixes[i], attempt,
          scheduledAt: scheduled && copyDate(scheduled),
          expiresAt: expires && copyDate(expires), ackDueAt: copyDate(due),
        };
      }
    }
    events.length = count;
    return events;
  }

  // Partial claims copy selected bodies to avoid retaining undelivered siblings.
  decode(rows: unknown[][], offset: number): void {
    if (!rows.length) return;
    const first = rows[0][offset];
    if (rows.length === 1 && first == null) {
      rows[0][2] = this.codec.decode(rows[0][2] as Buffer);
      return;
    }
    if (first != null && rows[0][offset + 2] != null &&
        rows.every((r, i) => r[offset] === first && r[offset + 1] === i && (!i || r[offset + 2] == null))) {
      const bodies = this.read(rows[0][offset + 2], rows.length);
      if (rows.length > bodies.length) throw new Error('Missing frame member');
      for (let i = 0; i < rows.length; i++) {
        rows[i][2] = rows.length === bodies.length ? bodies[i] : Buffer.from(bodies[i]);
      }
      return;
    }
    let frames: Map<unknown, { wire?: unknown; members: unknown[][] }> | undefined;
    for (const row of rows) {
      const id = row[offset];
      if (id == null) {
        row[2] = this.codec.decode(row[2] as Buffer);
        continue;
      }
      frames ??= new Map();
      let frame = frames.get(id);
      if (!frame) {
        frame = { members: [] };
        frames.set(id, frame);
      }
      frame.members.push(row);
      if (row[offset + 2] != null) {
        if (frame.wire != null) throw new Error('Duplicate shared frame');
        frame.wire = row[offset + 2];
      }
    }
    if (!frames) return;
    for (const {wire, members} of frames.values()) {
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
    }
  }
}
