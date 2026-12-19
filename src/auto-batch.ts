/// <reference lib="es2024.promise" />

import { laneParam, type LaneId } from './lane.js';
import { uuidParam } from './arrays.js';
import type { RequiredConsumers } from './events.js';

export interface AutoBatchOptions {
  /** Flush after this many events sharing the same publishing API, lane, TTL and required consumers. */
  readonly maxItems?: number;
  /** Timer from the first event, not reset by later events. */
  readonly maxWaitMs?: number;
  /** Body array bytes per request (before compression for events). A larger single event is sent alone. */
  readonly maxBytes?: number;
  /** Includes in-flight batches. New submissions reject at either bound. */
  readonly maxPending?: number;
  readonly maxPendingBytes?: number;
}

type Kind = 's1' | 'event' | 'text' | 'scheduled';
export interface Batch {
  kind: Kind;
  lane: LaneId;
  ttl: string | null;
  ids: string[];
  types?: string[];
  dates?: (Date | null)[];
  bodies: Buffer;
  /** Consumers named by every event in this batch. */
  required?: RequiredConsumers;
}

// A shared frame commits as a unit. Other writes report one flag per item.
export type BatchResult = boolean | boolean[];

export interface PublicationBudget {
  admit(count: number, bytes: number): void;
  release(count: number, bytes: number): void;
}

interface Bucket extends Batch {
  key: string;
  size: number;
  bytes: number;
  unique?: Set<string>;
  timer?: NodeJS.Timeout;
  result: PromiseWithResolvers<BatchResult>;
}

// One completion per batch. Each call still has its own promise and only
// sees its position in the result. Positions are bounded by maxItems.
const selectors: ((result: BatchResult) => boolean)[] = [];
function select(index: number) {
  return selectors[index] ??= result => typeof result === 'boolean' ? result : result[index];
}

const HEADER = 20;
const MAX_ARRAY = 0x3fffffff;
const INITIAL_BYTES = 256;
const FRAME_ITEMS = 64;
const FRAMES_PER_REQUEST = 8;
function bound(n: number, max: number, name: string): number {
  if (!Number.isSafeInteger(n) || n < 1 || n > max) throw new RangeError('Invalid autoBatch.' + name);
  return n;
}

export function validateMask(mask: boolean[], count: number): void {
  if (!Array.isArray(mask) || mask.length !== count) throw new Error('Invalid queue insert result length');
  for (const value of mask) {
    if (typeof value !== 'boolean') throw new Error('Invalid per-item insert result');
  }
}

/** Snapshot directly into PostgreSQL array_send format. */
export class AutoBatcher {
  private readonly items: number;
  private readonly wait: number;
  private readonly bytes: number;
  private readonly maxPending: number;
  private readonly maxPendingBytes: number;
  private pending = 0;
  private pendingBytes = 0;
  private closed = false;
  private buckets = new Map<string, Bucket>();
  private recent?: Bucket;
  // Keep at most one burst of completed buffers. Sparse lanes still start small.
  private spares: Buffer[] = [];
  private frames = new Map<string, Bucket[]>();
  private sends = new Set<Promise<void>>();

  constructor(options: AutoBatchOptions, private readonly send: (batch: Batch) => Promise<BatchResult>,
              private readonly pack = false,
              private readonly sendFrames?: (batches: Batch[]) => Promise<boolean | undefined>,
              private readonly budget?: PublicationBudget) {
    this.items = bound(options.maxItems ?? 64, 1000, 'maxItems');
    this.wait = bound(options.maxWaitMs ?? 2, 2147483647, 'maxWaitMs');
    this.bytes = bound(options.maxBytes ?? 1048576, MAX_ARRAY - HEADER, 'maxBytes');
    this.maxPending = bound(options.maxPending ?? 8192, 1000000, 'maxPending');
    this.maxPendingBytes = bound(options.maxPendingBytes ?? 67108864, Number.MAX_SAFE_INTEGER, 'maxPendingBytes');
    if (this.maxPending < this.items) throw new RangeError('autoBatch.maxPending must cover maxItems');
  }

  push(kind: Kind, lane: LaneId, uuid: string, body: Buffer | string, at: Date | null,
       ttl: string | null, type?: string, required?: RequiredConsumers): Promise<boolean> {
    if (this.closed) throw new Error('Queue closed');
    const id = uuidParam(uuid).toLowerCase();
    const time = at === null ? undefined : at instanceof Date ? Date.prototype.getTime.call(at) : NaN;
    if (time !== undefined && !Number.isFinite(time)) throw new TypeError('Expected valid Date');
    laneParam(lane);
    if (kind === 'scheduled' && !at) throw new TypeError('Expected valid Date');
    if (typeof body === 'string' && body.includes('\0')) throw new TypeError('Expected text without NUL');
    const length = typeof body === 'string' ? Buffer.byteLength(body) : body.length;
    const charge = length + 24 + (type ? type.length + 4 : 0) + (at ? 12 : 0);
    if (this.pending >= this.maxPending || this.pendingBytes + charge > this.maxPendingBytes ||
        length + HEADER + 4 > MAX_ARRAY) throw new RangeError('Auto batch capacity exceeded');
    this.budget?.admit(1, charge);

    // A run of matching events reuses the open bucket without formatting its key.
    const last = this.recent;
    const key = last && last.lane === lane && last.ttl === ttl && last.kind === kind &&
        last.types?.[0] === type && last.dates?.[0]?.getTime() === time && last.required === required
      ? last.key
      : kind + '/' + lane + '/' + (ttl ?? '') +
        (this.pack && kind === 'event' ? '/' + type + '/' + (time ?? '') : '') +
        (required ? '\0' + required.key : '');
    let bucket = last?.key === key ? last : this.buckets.get(key);
    // Repeated IDs need separate statements and independent results.
    if (bucket && ((bucket.unique?.has(id) ?? bucket.ids[0] === id) || bucket.size - HEADER + 4 + length > this.bytes)) {
      this.dispatch(bucket);
      bucket = undefined;
    }
    if (!bucket) {
      // Many lanes accept only one small publication per timer window.
      const spare = this.spares.at(-1);
      const bodies = spare && spare.length >= HEADER + length + 4 ? this.spares.pop()!
        : Buffer.allocUnsafe(Math.max(HEADER + length + 4, Math.min(this.bytes + HEADER, INITIAL_BYTES)));
      bodies.writeInt32BE(1, 0);
      bodies.writeInt32BE(0, 4);
      bodies.writeInt32BE(kind === 'text' ? 25 : 17, 8);
      bodies.writeInt32BE(1, 16);
      bucket = { kind, lane, ttl, key, bodies, ids: [], size: HEADER, bytes: 0, required,
        result: Promise.withResolvers<BatchResult>() };
      this.buckets.set(key, bucket);
    }
    const b = this.recent = bucket;
    const next = b.size + length + 4;
    if (b.bodies.length < next) {
      // Grow faster during short bursts without sizing sparse lanes for a full frame.
      const growth = b.bodies.length < 8192 ? 4 : 2;
      const spare = this.spares.at(-1);
      const larger = spare && spare.length >= next ? this.spares.pop()!
        : Buffer.allocUnsafe(Math.min(this.bytes + HEADER, Math.max(next, b.bodies.length * growth)));
      b.bodies.copy(larger, 0, 0, b.size);
      b.bodies = larger;
    }
    b.bodies.writeInt32BE(length, b.size);
    if (typeof body === 'string') b.bodies.write(body, b.size + 4, length, 'utf8');
    else b.bodies.set(body, b.size + 4);
    b.size = next;
    b.bytes += charge;
    if (b.unique) b.unique.add(id);
    else if (b.ids.length === 1) b.unique = new Set([b.ids[0], id]);
    if (type !== undefined) (b.types ??= []).push(type);
    if (at && !b.dates) b.dates = new Array<Date | null>(b.ids.length).fill(null);
    b.dates?.push(time === undefined ? null : new Date(time));
    b.ids.push(id);
    this.pending++;
    this.pendingBytes += charge;
    const reply = b.result.promise.then(select(b.ids.length - 1));
    if (this.sendFrames && kind === 'event' && b.ids.length === FRAME_ITEMS && next - HEADER < this.bytes) this.stageFrame(b);
    else if (b.ids.length === this.items || (this.pack && kind === 'event' && b.ids.length === FRAME_ITEMS) || next - HEADER >= this.bytes) this.dispatch(b);
    else b.timer ??= setTimeout(() => this.dispatch(b), this.wait);
    return reply;
  }

  private seal(b: Bucket): void {
    if (this.recent === b) this.recent = undefined;
    this.buckets.delete(b.key);
    clearTimeout(b.timer);
    b.timer = undefined;
    b.bodies.writeInt32BE(b.ids.length, 12);
    b.bodies = b.bodies.subarray(0, b.size);
    b.unique = undefined;
  }

  private stageFrame(b: Bucket): void {
    this.seal(b);
    let frames = this.frames.get(b.key);
    if (frames && frames.reduce((size, frame) => size + frame.size, b.size) > this.bytes) {
      this.dispatchFrames(b.key, frames);
      frames = undefined;
    }
    if (!frames) {
      frames = [];
      this.frames.set(b.key, frames);
      const staged = frames;
      queueMicrotask(() => {
        if (this.frames.get(b.key) === staged) this.dispatchFrames(b.key, staged);
      });
    }
    frames.push(b);
    if (frames.length === FRAMES_PER_REQUEST) this.dispatchFrames(b.key, frames);
  }

  private dispatch(b: Bucket): void {
    const frames = this.frames.get(b.key);
    if (frames) this.dispatchFrames(b.key, frames);
    this.seal(b);
    this.track(this.commit(b));
  }

  private dispatchFrames(key: string, frames: Bucket[]): void {
    this.frames.delete(key);
    if (frames.length === 1) this.track(this.commit(frames[0]));
    else this.track(this.commitFrames(frames));
  }

  private track(send: Promise<void>): void {
    this.sends.add(send);
    const remove = () => { this.sends.delete(send); };
    void send.then(remove, remove);
  }

  private async commitFrames(frames: Bucket[]): Promise<void> {
    let inserted: boolean | undefined;
    try {
      inserted = await this.sendFrames!(frames);
    } catch (error) {
      for (const b of frames) this.reject(b, error);
      throw error;
    }
    if (inserted === undefined) {
      const results = await Promise.allSettled(frames.map(b => this.commit(b)));
      const errors = results.filter(r => r.status === 'rejected');
      if (errors.length) throw new AggregateError(errors.map(r => r.reason), 'Automatic frames failed');
      return;
    }
    for (const b of frames) {
      b.result.resolve(inserted);
      this.release(b);
    }
  }

  private release(b: Bucket, sent = true): void {
    if (sent && !this.closed && b.bodies.length >= 4096 && b.bodies.buffer.byteLength <= 65536 &&
        this.spares.length < FRAMES_PER_REQUEST) this.spares.push(b.bodies);
    this.pending -= b.ids.length;
    this.pendingBytes -= b.bytes;
    this.budget?.release(b.ids.length, b.bytes);
  }

  private reject(b: Bucket, error: unknown): void {
    b.result.reject(error);
    this.release(b, false);
  }

  private async commit(b: Bucket): Promise<void> {
    try {
      const result = await this.send(b);
      if (typeof result !== 'boolean') validateMask(result, b.ids.length);
      b.result.resolve(result);
    } catch (error) {
      this.reject(b, error);
      throw error;
    }
    this.release(b);
  }

  async flush(): Promise<void> {
    for (const [key, frames] of this.frames) this.dispatchFrames(key, frames);
    for (const b of this.buckets.values()) this.dispatch(b);
    const results = await Promise.allSettled(this.sends);
    const errors = results.filter(r => r.status === 'rejected');
    if (errors.length) throw new AggregateError(errors.map(r => r.reason), 'Automatic batch failed');
  }

  close(): Promise<void> {
    this.closed = true;
    this.spares.length = 0;
    return this.flush();
  }
}
