import type { Batch } from './auto-batch.js';
import type { PayloadCodec } from './codec.js';
import { byteaArray, textArray, uuidArray } from './arrays.js';
import { rateParams } from './groups.js';
import { laneParam, type LaneId } from './lane.js';

/** Policy for one (lane, group name) pair. */
export interface ConsumerGroupOptions {
  /** Exact event types, a dotted prefix ending in .* or *. Empty disables new deliveries. */
  readonly filters?: readonly string[];
  /** 1..604800000 milliseconds from claim. Defaults to 15 minutes. */
  readonly ackTimeoutMs?: number;
  /** Automatic retries after the initial delivery, 0..100, or null for no limit. Defaults to zero. */
  readonly maxRetries?: number | null;
  /** Initial interval after a failure or timeout. Defaults to one second. */
  readonly retryDelayMs?: number;
  /** Ceiling for exponential retry intervals. Defaults to five minutes. */
  readonly retryMaxMs?: number;
  /** Retain unresolved originals even after expiry until explicitly resolved. */
  readonly required?: boolean;
  /** Additional cap per group in each fixed time window. Default null is unlimited. */
  readonly capacity?: number | bigint | null;
  readonly windowSeconds?: number;
}

export interface EventToPublish {
  /** Stable UUID for this event across all retries and consumer groups. */
  readonly eventId: string;
  readonly type: string;
  readonly payload: Buffer;
  /** Null or omitted for immediate delivery. TTL starts at the scheduled instant. */
  readonly scheduledAt?: Date | null;
  /**
   * Up to 64 consumers that must receive this event regardless of filters. A copy for
   * an unregistered name waits, payload included, until createConsumerGroup adopts it.
   */
  readonly required?: readonly string[];
}

/** What cancelEvent did: nothing unless 'cancelled'. 'processing' means that a worker holds the event. */
export type CancelResult = 'cancelled' | 'processing' | 'not_waiting';

export interface ConsumeEventOptions {
  /** False reads immediate events, true reads due scheduled events. */
  readonly scheduled?: boolean;
  /** Diagnostic label only; it does not define the subscription. */
  readonly worker?: string;
}

interface EventBody {
  readonly eventId: string;
  readonly type: string;
  readonly payload: Buffer;
  readonly attempt: number;
  readonly scheduledAt: Date | null;
  readonly expiresAt: Date | null;
}

export interface DeliveredEvent extends EventBody {
  /** This group's token for this attempt only. */
  readonly receipt: string;
  readonly ackDueAt: Date;
}

export interface DeadLetter extends EventBody {
  /** Set, with an empty payload, when the stored payload cannot be decoded. */
  readonly payloadError?: string;
  readonly reason: string;
  readonly failedAt: Date;
  readonly worker: string | null;
}

export type DeliveryRow = [string, string, Buffer, string, number, Date | null, Date | null, Date];
export type DeadLetterRow = [string, string, Buffer, number, string, Date, string | null, Date | null, Date | null];

export function deliveredEvent([
  eventId, type, payload, receipt, attempt, scheduledAt, expiresAt, ackDueAt,
]: DeliveryRow): DeliveredEvent {
  return { eventId, type, payload, receipt, attempt, scheduledAt, expiresAt, ackDueAt };
}

export function deadLetter([
  eventId, type, payload, attempt, reason, failedAt, worker, scheduledAt, expiresAt,
]: DeadLetterRow, error?: unknown): DeadLetter {
  const letter = { eventId, type, payload, attempt, reason, failedAt, worker, scheduledAt, expiresAt };
  return error === undefined ? letter : { ...letter, payload: Buffer.alloc(0), payloadError: undecodable(error) };
}

export function undecodable(error: unknown): string {
  return 'Payload cannot be decoded: ' + String((error as Error)?.message ?? error).slice(0, 512);
}

export function consumerName(value: string): string {
  if (typeof value !== 'string' || value.length === 0 || value.trim() !== value ||
      /\p{Cc}/u.test(value) || Buffer.byteLength(value) > 128) {
    throw new TypeError('Expected a trimmed consumer or worker name of 1..128 UTF-8 bytes without controls');
  }
  return value;
}

/** Canonical, cached form of EventToPublish.required. */
export interface RequiredConsumers {
  /** Sorted and distinct; identical sets share one key and so one batch. */
  readonly key: string;
  /** Binary text[] parameter, immutable and reused by every send. */
  readonly param: Buffer;
}

const requiredSets = new WeakMap<readonly string[], { source: readonly string[]; set: RequiredConsumers }>();
const requiredKeys = new Map<string, RequiredConsumers>();

// Cached by array identity, rechecked for mutation. Equal sets return the same
// object, so the batcher compares them by identity.
export function requiredConsumers(names: readonly string[] | null | undefined): RequiredConsumers | undefined {
  if (names == null) return;
  if (!Array.isArray(names) || names.length > 64) throw new RangeError('Expected 0..64 required consumer names');
  if (names.length === 0) return;
  const hit = requiredSets.get(names);
  if (hit && hit.source.length === names.length && hit.source.every((name, i) => name === names[i])) return hit.set;
  const sorted = [...new Set(names.map(consumerName))].sort();
  const key = sorted.join('\n');
  let set = requiredKeys.get(key);
  if (!set) {
    // Bounded; a miss only costs an encode.
    if (requiredKeys.size >= 4096) requiredKeys.clear();
    set = { key, param: textArray(sorted) };
    requiredKeys.set(key, set);
  }
  requiredSets.set(names, { source: names.slice(), set });
  return set;
}

const typePattern = /^[a-zA-Z0-9_-]+(?:\.[a-zA-Z0-9_-]+)*$/;

export function eventType(value: string): string {
  if (typeof value !== 'string' || value.length > 128 || !typePattern.test(value)) {
    throw new TypeError('Expected a dotted event type of 1..128 ASCII characters');
  }
  return value;
}

export function eventFilters(filters: readonly string[]): Buffer {
  if (!Array.isArray(filters) || filters.length > 256) throw new RangeError('Expected 0..256 event filters');
  for (const filter of filters) {
    if (filter === '*') continue;
    if (typeof filter !== 'string' || filter.length > 128) throw new TypeError('Invalid event filter');
    eventType(filter.endsWith('.*') ? filter.slice(0, -2) : filter);
  }
  return textArray(filters);
}

export function consumerArgs(lane: LaneId, group: string, options: ConsumerGroupOptions) {
  const { filters = ['*'], ackTimeoutMs = 900000, maxRetries = 0, retryDelayMs = 1000,
    retryMaxMs = 300000, required = false, capacity = null, windowSeconds = 1 } = options;
  const week = 7 * 24 * 60 * 60 * 1000;
  if (!Number.isInteger(ackTimeoutMs) || ackTimeoutMs < 1 || ackTimeoutMs > week) {
    throw new RangeError('Expected ackTimeoutMs of 1..604800000');
  }
  if (maxRetries !== null && (!Number.isInteger(maxRetries) || maxRetries < 0 || maxRetries > 100)) {
    throw new RangeError('Expected maxRetries of 0..100 or null');
  }
  if (!Number.isInteger(retryDelayMs) || !Number.isInteger(retryMaxMs) ||
      retryDelayMs < 0 || retryMaxMs < retryDelayMs || retryMaxMs > week) {
    throw new RangeError('Expected 0 <= retryDelayMs <= retryMaxMs <= 604800000');
  }
  if (typeof required !== 'boolean') throw new TypeError('Expected a boolean required flag');
  return [laneParam(lane), consumerName(group), eventFilters(filters), ackTimeoutMs + ' ms',
    maxRetries, retryDelayMs + ' ms', retryMaxMs + ' ms', required, ...rateParams(capacity, windowSeconds)];
}

export function eventLimit(count: number): number {
  if (!Number.isInteger(count) || count < 1 || count > 1000) throw new RangeError('Expected 1..1000 events');
  return count;
}

export function eventUuids(ids: readonly string[]): Buffer {
  if (!Array.isArray(ids)) throw new TypeError('Expected an array of UUIDs');
  eventLimit(ids.length);
  return uuidArray(ids);
}

export const frameReceiptSuffixes = Array.from({length: 64}, (_, i) => (i + 1).toString(16).padStart(3, '0'));

export function frameReceiptStarts(receipts: readonly string[]): string[] | undefined {
  if (!Array.isArray(receipts) || receipts.length === 0 || receipts.length > 1000 || receipts.length % 64 ||
      receipts[Symbol.iterator] !== Array.prototype[Symbol.iterator]) return;
  const starts: string[] = [];
  const prefixes = receipts.length > 64 ? new Set<string>() : undefined;
  for (let i = 0; i < receipts.length; i += 64) {
    const first = receipts[i];
    if (typeof first !== 'string' || first[14] !== '8' || first.length !== 36) return;
    const prefix = first.slice(0, 33);
    if (prefixes?.has(prefix)) return;
    for (let j = 0; j < 64; j++) {
      const receipt = j === 0 ? first : receipts[i + j];
      if (typeof receipt !== 'string' || receipt.length !== 36 ||
          !receipt.startsWith(prefix) || !receipt.endsWith(frameReceiptSuffixes[j])) return;
    }
    prefixes?.add(prefix);
    starts.push(first);
  }
  return starts;
}

// Rebuild a snapshot for fallback even if the caller changed its original array.
export function expandFrameReceiptStarts(starts: readonly string[]): string[] {
  return starts.flatMap(first => {
    const prefix = first.slice(0, 33);
    return frameReceiptSuffixes.map(suffix => prefix + suffix);
  });
}

export function failureReason(error: string): string {
  if (typeof error !== 'string' || !error || error.includes('\0') || Buffer.byteLength(error) > 2048) {
    throw new TypeError('Expected an error of 1..2048 UTF-8 bytes without NUL');
  }
  return error;
}

/** Snapshots events into binary arrays before any pool or pipeline wait. */
export function eventBatch(lane: LaneId, events: readonly EventToPublish[], ttl: string | null,
                           codec?: PayloadCodec, admit?: (count: number, bytes: number) => Buffer | undefined): Batch {
  laneParam(lane);
  if (!Array.isArray(events)) throw new TypeError('Expected an array of events');
  const length = eventLimit(events.length);
  const ids = new Array<string>(length);
  const types = new Array<string>(length);
  const payloads = new Array<Buffer>(length);
  let bytes = 0;
  let dates: (Date | null)[] | undefined;
  // One statement routes one set of required consumers.
  const names = events[0]?.required;
  const required = requiredConsumers(names);
  for (let i = 0; i < length; i++) {
    const event = events[i];
    if (i > 0 && event.required !== names && requiredConsumers(event.required)?.key !== required?.key) {
      throw new TypeError('Events in one publishEvents call must name the same required consumers');
    }
    ids[i] = event.eventId;
    const type = event.type;
    types[i] = i > 0 && type === types[i - 1] ? type : eventType(type);
    payloads[i] = event.payload;
    if (codec) codec.checkSize(payloads[i]);
    else if (!Buffer.isBuffer(payloads[i])) throw new TypeError('Expected a Buffer payload');
    bytes += payloads[i].length + 28 + type.length;
    if (event.scheduledAt != null) {
      dates ??= new Array<Date | null>(length).fill(null);
      if (!(event.scheduledAt instanceof Date) || !Number.isFinite(event.scheduledAt.getTime())) {
        throw new TypeError('Expected valid Date');
      }
      dates[i] = new Date(event.scheduledAt.getTime());
    }
  }
  const spare = admit?.(length, bytes + (dates ? 12 * length : 0));
  return { kind: 'event', lane, ids, types, dates, bodies: byteaArray(payloads, spare), ttl, required };
}
