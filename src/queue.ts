import { compactFrame, EventFrames, type Claim, type EventRow } from './frames.js';
import { AutoBatcher, validateMask, type Batch, type BatchResult, type PublicationBudget } from './auto-batch.js';
import { PayloadCodec } from './codec.js';
import { laneParam, readLane } from './lane.js';
import type { LaneId, LanePage } from './lane.js';
import { turnTypes } from './s1-types.js';
import { Pipeline, SingleQueries } from './pipeline.js';
import type { EventLanePage } from './event-workers.js';
import { EventListener, type EventSleeper } from './event-sleep.js';
import { setTimeout as sleep } from 'node:timers/promises';
import pg from 'pg';
import { byteaArray, checkIndex, decodeBlock, decodeScheduledBlock, decodeSolo, eventTimestamps, textArray, timestamp, timestampArray, uuidArray, uuidParam } from './arrays.js';
import type { Block, ScheduledBlock } from './arrays.js';
import { BufferedLane } from './buffered.js';
import type { BufferedOptions } from './buffered.js';
import type { GroupHibernation, GroupInfo, GroupKey, GroupMaintenance, GroupState } from './groups.js';

import { consumerName, deadLetter, deliveredEvent, eventLimit, eventType, requiredConsumers,
  eventUuids, failureReason, eventBatch, frameReceiptStarts, expandFrameReceiptStarts } from './events.js';
import type { CancelResult, ConsumeEventOptions, ConsumerGroupOptions, DeadLetter, DeadLetterRow, DeliveredEvent,
  DeliveryRow, EventToPublish } from './events.js';

import { GroupAdmin } from './group-admin.js';
import { TopicAdmin, type DropEventsOptions, type TopicLane, type TopicPage } from './topics.js';
import { processEventBatch, rejectUndecodable } from './event-processing.js';
import { checkPoll, DEFAULT_ACK_INTERVAL, DEFAULT_ACK_TIMEOUT_MS, duration, pairs, shardKey, ttl } from './queue-params.js';
import type { Message, OneTurn, ProcessEventsOptions, QueueOptions, ScheduledTurn, ScheduledWaitOptions,
  ShardBlock, ShardOptions, Ticket, Turn } from './queue-types.js';

const publishing = new Set([
  'tammarpg_publish_events', 'tammarpg_publish_frame', 'tammarpg_publish_frames', 'tammarpg_publish_encoded_events', 'tammarpg_publish_events_mask', 'tammarpg_s1_put_batch', 'tammarpg_enqueue_once_mask',
  'tammarpg_publish_events_required', 'tammarpg_publish_frame_required', 'tammarpg_publish_frames_required',
  'tammarpg_publish_encoded_events_required', 'tammarpg_publish_events_mask_required',
  'tammarpg_scheduled_mask', 'tammarpg_scheduled_times_mask',
  'tammarpg_solo_put','tammarpg_enqueue_once','tammarpg_enqueue_once_batch','tammarpg_enqueue_block','tammarpg_enqueue_buffered',
  'tammarpg_solo_send_at','tammarpg_send_at','tammarpg_send_at_batch','tammarpg_send_at_times','tammarpg_send_at_block','tammarpg_buffered_at',
]);

type MessageRow = [string, string, string, Date | null, Date];
type OneRow =
  | [boolean, null, null, null, null, null, null, null]
  | [boolean, string, string, Buffer, Date | null, Date | null, Date, string | null];
type BlockRow = [string, number, string, number, Buffer, Date | null, Date];
type ScheduledRow = [...BlockRow, Date, number];

function message([eventId, receipt, payload, expiresAt, ackDueAt]: MessageRow, codec?: PayloadCodec): Message {
  if (codec) payload = codec.decodeText(payload);
  return { eventId, receipt, payload, expiresAt, ackDueAt };
}

/** Each SQL request is its own autocommit; autoBatch merges compatible producer calls. */
export class Queue {
  readonly #fastSingle: boolean;
  readonly #auto?: AutoBatcher;
  readonly #codec?: PayloadCodec;
  readonly #frames?: EventFrames;
  #bulkBodies?: Buffer;
  #legacyReader = false;
  #legacyAcker = false;
  #legacyTurns = false;
  readonly #pack: boolean;
  readonly #pool: pg.Pool;
  readonly #listener: EventListener;
  readonly #pipeline?: Pipeline;
  readonly #singles?: SingleQueries;
  readonly #hints = new WeakMap<Ticket, string>();
  readonly #bufferedLanes = new Set<BufferedLane>();
  readonly #writes = new Set<Promise<unknown>>();
  readonly #maxPending: number;
  readonly #maxPendingBytes: number;
  #pending = 0;
  #pendingBytes = 0;
  readonly #budget: PublicationBudget = {
    admit: (count, bytes) => this.admit(count, bytes),
    release: (count, bytes) => this.release(count, bytes),
  };
  readonly #processing = new Set<Promise<number>>();
  readonly #groups = new GroupAdmin((name, text, values) => this.rows(name, text, values));
  readonly #topics = new TopicAdmin((name, text, values) => this.rows(name, text, values));
  #closing?: Promise<void>;

  constructor({ onIdleError, autoBatch = true, compression = 'pack', fastSingle = false,
                singleConcurrency = 2, pipelineDepth = 1, pipelineConnections = 1,
                maxPending, maxPendingBytes, ...options }: QueueOptions = {}) {
    if (!Number.isInteger(pipelineDepth) || pipelineDepth < 1 || pipelineDepth > 64 ||
        !Number.isInteger(pipelineConnections) || pipelineConnections < 1 || pipelineConnections > 32 ||
        (pipelineDepth > 1 && pipelineConnections >= (options.max ?? 10))) {
      throw new RangeError('Pipeline requires depth 1..64, 1..32 connections and a free pool slot');
    }
    if (typeof fastSingle !== 'boolean') throw new TypeError('Expected boolean fastSingle');
    if (typeof autoBatch !== 'boolean' && (!autoBatch || typeof autoBatch !== 'object' || Array.isArray(autoBatch))) {
      throw new TypeError('Expected autoBatch boolean or options');
    }
    const batchOptions = typeof autoBatch === 'object' ? autoBatch : {};
    const pending = maxPending ?? batchOptions.maxPending ?? 8192;
    const pendingBytes = maxPendingBytes ?? batchOptions.maxPendingBytes ?? 64 * 1024 * 1024;
    if (!Number.isSafeInteger(pending) || pending < 1 ||
        !Number.isSafeInteger(pendingBytes) || pendingBytes < 1) {
      throw new RangeError('Expected positive maxPending and maxPendingBytes');
    }
    this.#maxPending = pending;
    this.#maxPendingBytes = pendingBytes;
    const mode = typeof compression === 'object' ? compression?.mode : undefined;
    if (mode !== undefined && mode !== 'individual' && mode !== 'pack') throw new TypeError('Invalid compression mode');
    this.#pack = compression === 'pack' || mode === 'pack';
    if (compression !== false) {
      const settings = compression === true || compression === 'decode' || compression === 'pack' ? {} : compression;
      this.#codec = new PayloadCodec(settings, compression !== 'decode');
      this.#frames = new EventFrames(this.#codec, settings);
    }
    if (autoBatch) {
      this.#auto = new AutoBatcher(batchOptions, b => this.commitBatch(b), this.#pack,
        this.#pack && batchOptions.maxItems === undefined
          ? batches => this.#frames!.publishAutomaticFrames(batches, (name, text, args) => this.scalar<boolean[]>(name, text, args))
          : undefined, this.#budget);
    }
    this.#fastSingle = fastSingle;
    if (!Number.isSafeInteger(singleConcurrency) || singleConcurrency < 1) throw new RangeError('Expected positive singleConcurrency');
    this.#pool = new pg.Pool({ keepAlive: true, ...options, client_encoding: 'UTF8' });
    this.#listener = new EventListener(this.#pool.options);
    if (singleConcurrency < this.#pool.options.max) {
      this.#singles = new SingleQueries(singleConcurrency, options.connectionTimeoutMillis);
    }
    if (pipelineDepth > 1) this.#pipeline = new Pipeline(this.#pool, pipelineDepth, pipelineConnections);
    this.#pool.on('error', onIdleError ?? ((error) => process.emitWarning(error)));
  }

  close(): Promise<void> {
    this.#closing ??= this.drain();
    this.#listener.close();
    return this.#closing;
  }

  private async drain(): Promise<void> {
    const drains = Array.from(this.#bufferedLanes, lane => lane.close());
    if (this.#auto) drains.push(this.#auto.close());
    const results = await Promise.allSettled([...drains, ...this.#processing, ...this.#writes]);
    try {
      if (this.#singles) await this.#singles.close();
      if (this.#pipeline) await this.#pipeline.close();
    } finally {
      this.#frames?.releaseScratch();
      this.#bulkBodies = undefined;
      await this.#pool.end();
    }
    for (const result of results) {
      if (result.status === 'rejected') throw result.reason;
    }
  }

  /** Waits for every publication accepted so far. */
  async flush(): Promise<void> {
    const pending = Array.from(this.#bufferedLanes, lane => lane.flush());
    if (this.#auto) pending.push(this.#auto.flush());
    const results = await Promise.allSettled([...pending, ...this.#writes]);
    const errors = results.filter(r => r.status === 'rejected');
    if (errors.length) throw new AggregateError(errors.map(r => r.reason), 'Queue flush failed');
  }

  private admit(count: number, bytes: number): void {
    if (this.#closing) throw new Error('Queue closed');
    if (count > this.#maxPending - this.#pending || bytes > this.#maxPendingBytes - this.#pendingBytes) {
      throw new RangeError('Queue producer capacity exceeded');
    }
    this.#pending += count;
    this.#pendingBytes += bytes;
  }

  private release(count: number, bytes: number): void {
    this.#pending -= count;
    this.#pendingBytes -= bytes;
  }

  private trackWrite<T>(send: Promise<T>, count: number, bytes: number): Promise<T> {
    this.#writes.add(send);
    const settle = () => {
      this.#writes.delete(send);
      this.release(count, bytes);
    };
    void send.then(settle, settle);
    return send;
  }

  private write<T>(count: number, bytes: number, send: () => Promise<T>): Promise<T> {
    this.admit(count, bytes);
    try {
      return this.trackWrite(send(), count, bytes);
    } catch (error) {
      this.release(count, bytes);
      throw error;
    }
  }

  private bodyBytes(bodies: readonly Buffer[], overhead: number): number {
    if (bodies.length < 1 || bodies.length > 1000) throw new RangeError('Expected 1..1000 bodies');
    let bytes = 0;
    for (const body of bodies) {
      if (!Buffer.isBuffer(body)) throw new TypeError('Expected a Buffer payload');
      bytes += body.length + overhead;
    }
    return bytes;
  }

  private async commitBatch(b: Batch): Promise<BatchResult> {
    const ids = uuidArray(b.ids);
    switch (b.kind) {
      case 'event':
        if (this.#codec && !this.#codec.keepsAll(b.bodies)) return this.#frames!.publish(b, ids, this.#pack,
          (name, text, args) => this.scalar<boolean[]>(name, text, args));
        return b.required
          ? this.scalar('tammarpg_publish_events_mask_required',
            'SELECT tammarpg.publish_events_mask($1,$2::uuid[],$3::text[],$4::bytea[],$5::timestamptz[],$6,$7::text[])',
            [b.lane, ids, textArray(b.types!), b.bodies, b.dates ? eventTimestamps(b.dates) : null, b.ttl, b.required.param])
          : this.scalar('tammarpg_publish_events_mask',
            'SELECT tammarpg.publish_events_mask($1,$2::uuid[],$3::text[],$4::bytea[],$5::timestamptz[],$6)',
            [b.lane, ids, textArray(b.types!), b.bodies, b.dates ? eventTimestamps(b.dates) : null, b.ttl]);
      case 's1':
        return this.scalar('tammarpg_s1_put_batch',
          'SELECT tammarpg.s1_put_batch($1,$2::uuid[],$3::bytea[],$4::timestamptz[],$5)',
          [b.lane, ids, b.bodies, b.dates ? eventTimestamps(b.dates) : null, b.ttl]);
      case 'text':
        return this.scalar('tammarpg_enqueue_once_mask',
          'SELECT tammarpg.enqueue_once_mask($1,$2::uuid[],$3::text[],$4)',
          [b.lane, ids, b.bodies, b.ttl]);
      case 'scheduled': {
        const dates = b.dates as Date[];
        const shared = dates.every(v => v.getTime() === dates[0].getTime());
        const positions = await this.scalar<number[]>(shared ? 'tammarpg_scheduled_mask' : 'tammarpg_scheduled_times_mask',
          shared ? 'SELECT tammarpg.send_at_batch($1,$2::uuid[],$3::bytea[],$4::timestamptz,$5)'
            : 'SELECT tammarpg.send_at_batch($1,$2::uuid[],$3::bytea[],$4::timestamptz[],$5)',
          [b.lane, ids, b.bodies, shared ? timestamp(dates[0]) : timestampArray(dates), b.ttl]);
        const result = new Array<boolean>(dates.length).fill(false);
        for (const pos of positions) {
          if (!Number.isInteger(pos) || pos < 1 || pos > dates.length || result[pos - 1]) {
            throw new Error('Invalid schedule insertion result');
          }
          result[pos - 1] = true;
        }
        return result;
      }
    }
  }

  private bodies(values: readonly Buffer[]): Buffer {
    if (values.length < 1 || values.length > 1000) throw new RangeError('Expected 1..1000 bodies');
    const codec = this.#codec;
    return byteaArray(codec ? values.map(value => codec.encode(value)) : values);
  }

  /** Lazy: decodes only the bodies a receiver touches. */
  private decoded<T extends Block>(block: T): T {
    const codec = this.#codec;
    if (!codec) return block;
    const raw = block.body;
    const cache = new Array<Buffer>(block.count);
    block.body = (i: number) => {
      checkIndex(i, block.count);
      return cache[i] ??= codec.decode(raw(i));
    };
    return block;
  }

  /** Each event keeps its own stable UUID. */
  buffered(lane: LaneId, options: BufferedOptions = {}): BufferedLane {
    return this.makeBuffered(lane, options);
  }

  /** All items share `at`; process() receives any due UUID group on this lane. */
  bufferedAt(lane: LaneId, at: Date, options: BufferedOptions = {}): BufferedLane {
    return this.makeBuffered(lane, options, timestamp(at));
  }

  private makeBuffered(lane: LaneId, options: BufferedOptions, at?: Buffer): BufferedLane {
    if (this.#closing) throw new Error('Queue closed');
    laneParam(lane);
    const lifetime = ttl(options.ttlMs);
    const timeout = duration(options.timeoutMs ?? DEFAULT_ACK_TIMEOUT_MS);
    const buffered: BufferedLane = new BufferedLane({
      send: (ids, bodies) => at
        ? this.scalar<number[]>('tammarpg_buffered_at',
          'SELECT tammarpg.send_at_batch($1,$2::uuid[],$3::bytea[],$4::timestamptz,$5)',
          [lane, uuidArray(ids), this.bodies(bodies), at, lifetime])
        : this.scalar<number[]>('tammarpg_enqueue_buffered',
          'SELECT tammarpg.enqueue_buffered($1,$2::uuid[],$3::bytea[],$4)',
          [lane, uuidArray(ids), this.bodies(bodies), lifetime]),
      receive: async (limit) => {
        if (at) {
          const [row] = await this.scheduledRows(lane, limit, timeout, true);
          // BufferedLane handles the UUID prefix and per-event acknowledgments.
          return row ? decodeBlock(row[0], row[1], row[2], row[3], row[4], row[5], row[6]) : null;
        }
        const rows = await this.rows<BlockRow>('tammarpg_consume_buffered',
          'SELECT block_id, first_offset, receipt, item_count, data, expires_at, ack_due_at FROM tammarpg.consume_buffered($1,$2,$3)',
          [lane, limit, timeout]);
        return rows.length ? decodeBlock(...rows[0]) : null;
      },
      ackBlock: (block) => this.ackBlock(block),
      ackItem: (block, index) => this.ackItem(block, index),
      failItem: (block, index, error) => this.failItem(block, index, error),
      decode: this.#codec ? value => this.#codec!.decode(value) : undefined,
      attach: () => {
        if (this.#closing) throw new Error('Queue closed');
        this.#bufferedLanes.add(buffered);
      },
      detach: () => { this.#bufferedLanes.delete(buffered); },
      budget: this.#budget,
    }, options);
    return buffered;
  }

  private rows<T extends unknown[]>(name: string, text: string, values: unknown[], key?: string): Promise<T[]> {
    if (this.#pipeline && publishing.has(name)) return this.#pipeline.rows<T>(name, text, values);
    if (key && this.#singles) return this.#singles.run(key, () => this.query<T>(name, text, values));
    return this.query<T>(name, text, values);
  }

  private async query<T extends unknown[]>(name: string, text: string, values: unknown[]): Promise<T[]> {
    const result = await this.#pool.query<T>({ name, text, values, rowMode: 'array',
      types: name === 'tammarpg_s1_turn' || name === 'tammarpg_consume_events' || name === 'tammarpg_consumer_dead_letters' ||
        name === 'tammarpg_consume_event_frames' || name === 'tammarpg_consume_events_wire' || name === 'tammarpg_consumer_dead_letters_wire'
        ? turnTypes : undefined });
    return result.rows;
  }

  private async scalar<T>(name: string, text: string, values: unknown[], key?: string): Promise<T> {
    const rows = await this.rows<[T]>(name, text, values, key);
    return rows[0][0];
  }

  /** Group admin runs on the regular pool, not the producer pipeline. */
  async createGroup(key: GroupKey, capacity: number | bigint | null = null, windowSeconds = 1): Promise<void> {
    return this.#groups.createGroup(key, capacity, windowSeconds);
  }

  /** Capacity counts messages across all attached lanes. Null removes the cap. */
  async setGroupRate(key: GroupKey, capacity: number | bigint | null, windowSeconds = 1): Promise<void> {
    return this.#groups.setGroupRate(key, capacity, windowSeconds);
  }

  /** Permits per refill on the 16 shared slots for single-group lanes. Zero disables preallocation. */
  async configureGroupScale(key: GroupKey, quantum: number): Promise<void> {
    return this.#groups.configureGroupScale(key, quantum);
  }

  /** CANCELLED is final. Use STOPPED for a reversible halt to publishing and claims. */
  async setGroupState(key: GroupKey, state: GroupState): Promise<void> {
    return this.#groups.setGroupState(key, state);
  }

  /** Suspends new claims; publications and ACKs continue. */
  async pauseGroup(key: GroupKey): Promise<void> {
    return this.#groups.pauseGroup(key);
  }

  async resumeGroup(key: GroupKey): Promise<void> {
    return this.#groups.resumeGroup(key);
  }

  /** Null disables hibernation. Zero makes a paused group eligible on the next maintenance pass. */
  async setGroupHibernation(key: GroupKey, afterSeconds: number | null = 3600): Promise<void> {
    return this.#groups.setGroupHibernation(key, afterSeconds);
  }

  /** Deadlines use the DB clock; null for an unknown group. */
  async groupHibernation(key: GroupKey): Promise<GroupHibernation | null> {
    return this.#groups.groupHibernation(key);
  }

  /** One bounded database-wide SQL step; starts no background task. */
  async maintainGroups(limit = 1000): Promise<GroupMaintenance | null> {
    return this.#groups.maintainGroups(limit);
  }

  async attachGroup(lane: LaneId, key: GroupKey): Promise<void> {
    return this.#groups.attachGroup(lane, key);
  }

  async detachGroup(lane: LaneId, key: GroupKey): Promise<void> {
    return this.#groups.detachGroup(lane, key);
  }

  /** Atomically replaces all group memberships; [] clears them. */
  async setLaneGroups(lane: LaneId, keys: readonly GroupKey[]): Promise<void> {
    return this.#groups.setLaneGroups(lane, keys);
  }

  async groupInfo(key: GroupKey): Promise<GroupInfo | null> {
    return this.#groups.groupInfo(key);
  }

  async laneGroups(lane: LaneId): Promise<GroupKey[]> {
    return this.#groups.laneGroups(lane);
  }

  /** Numeric order; pass the last ID as page.after for the next page. */
  async groupLanes(key: GroupKey, page?: LanePage): Promise<LaneId[]> {
    return this.#groups.groupLanes(key, page);
  }

  /** Independent of the groups that control lane access and rate limits. */
  async createConsumerGroup(lane: LaneId, group: string, options: ConsumerGroupOptions = {}): Promise<bigint> {
    return this.#groups.createConsumerGroup(lane, group, options);
  }

  /** Applies to later publications only. */
  async setConsumerFilters(lane: LaneId, group: string, filters: readonly string[]): Promise<void> {
    return this.#groups.setConsumerFilters(lane, group, filters);
  }

  async setConsumerRate(lane: LaneId, group: string, capacity: number | bigint | null,
                        windowSeconds = 1): Promise<void> {
    return this.#groups.setConsumerRate(lane, group, capacity, windowSeconds);
  }

  async pauseConsumerGroup(lane: LaneId, group: string): Promise<void> {
    return this.#groups.pauseConsumerGroup(lane, group);
  }

  async resumeConsumerGroup(lane: LaneId, group: string): Promise<void> {
    return this.#groups.resumeConsumerGroup(lane, group);
  }

  /** One commit delivers to every matching subscription. */
  publishEvent(lane: LaneId, event: EventToPublish, ttlMs?: number): Promise<boolean> {
    // Not async: return the batcher's promise to avoid an extra promise per call.
    try {
      const { eventId, type, payload, scheduledAt = null } = event;
      if (this.#codec) this.#codec.checkSize(payload);
      else if (!Buffer.isBuffer(payload)) throw new TypeError('Expected a Buffer payload');
      const required = requiredConsumers(event.required);
      if (this.#auto) return this.#auto.push('event', lane, eventId, payload, scheduledAt, ttl(ttlMs), eventType(type), required);
      if (this.#closing) throw new Error('Queue closed');
      if (this.#codec && !this.#codec.canStoreRaw(payload)) {
        return this.publishEvents(lane, [event], ttlMs).then(count => count === 1);
      }
      const name = required ? 'tammarpg_publish_event_required' : 'tammarpg_publish_event';
      const text = required ? 'SELECT tammarpg.publish_event($1,$2,$3,$4,$5,$6,$7::text[])'
        : 'SELECT tammarpg.publish_event($1,$2,$3,$4,$5,$6)';
      const kind = eventType(type);
      const values = [laneParam(lane), uuidParam(eventId), kind, payload,
        scheduledAt === null ? null : timestamp(scheduledAt), ttl(ttlMs)];
      if (required) values.push(required.param);
      return this.write(1, payload.length + 28 + kind.length + (scheduledAt ? 12 : 0), () => {
        // The pipeline snapshots only if the bind frame cannot be serialized now.
        if (this.#pipeline) return this.#pipeline.rows<[boolean]>(name, text, values, 3).then(rows => rows[0][0]);
        values[3] = Buffer.from(payload);
        return this.scalar<boolean>(name, text, values, String(lane));
      });
    } catch (error) {
      return Promise.reject(error);
    }
  }

  /** One commit for 1..1000 events, optionally mixing immediate and scheduled delivery. */
  async publishEvents(lane: LaneId, events: readonly EventToPublish[], ttlMs?: number): Promise<number> {
    if (this.#closing) throw new Error('Queue closed');
    let count = 0;
    let bytes = 0;
    let spare: Buffer | undefined;
    try {
      const batch = eventBatch(lane, events, ttl(ttlMs), this.#codec, (items, size) => {
        this.admit(items, size);
        count = items;
        bytes = size;
        if (this.#codec && items > 1) {
          spare = this.#bulkBodies;
          this.#bulkBodies = undefined;
        }
        return spare;
      });
      const args = [batch.lane, uuidArray(batch.ids), textArray(batch.types!), batch.bodies,
        batch.dates ? eventTimestamps(batch.dates) : null, batch.ttl];
      const sent = !this.#codec || this.#codec.keepsAll(batch.bodies)
        ? (batch.required
          ? this.scalar<number>('tammarpg_publish_events_required',
            'SELECT tammarpg.publish_events($1,$2::uuid[],$3::text[],$4::bytea[],$5::timestamptz[],$6,$7::text[])',
            [...args, batch.required.param])
          : this.scalar<number>('tammarpg_publish_events',
            'SELECT tammarpg.publish_events($1,$2::uuid[],$3::text[],$4::bytea[],$5::timestamptz[],$6)', args))
        : (count === 1 && this.#singles && !this.#pipeline
          ? this.#singles.run(String(lane), () => this.commitBatch(batch))
          : this.commitBatch(batch)).then(mask => {
          if (count > 1 && batch.bodies.buffer.byteLength <= 256 * 1024 && !this.#closing) {
            this.#bulkBodies = spare && spare.length >= batch.bodies.length ? spare : batch.bodies;
          }
          if (typeof mask === 'boolean') return mask ? count : 0;
          validateMask(mask, count);
          return mask.reduce((inserted, added) => inserted + Number(added), 0);
        });
      return this.trackWrite(sent, count, bytes);
    } catch (error) {
      if (count) this.release(count, bytes);
      throw error;
    }
  }

  /** Seek through subscriptions with queued work. The cursor is a group ID, not a lane ID. */
  async readyEventLanes(group: string, {scheduled = false, after = 0n, limit = 128}:
      {scheduled?: boolean; after?: bigint; limit?: number} = {}): Promise<EventLanePage> {
    if (typeof scheduled !== 'boolean' || typeof after !== 'bigint' || after < 0n) {
      throw new TypeError('Expected a scheduled flag and a nonnegative bigint cursor');
    }
    const args = [consumerName(group), scheduled, laneParam(after), eventLimit(limit)];
    if (!this.#legacyTurns) {
      try {
        const [[ids, next, weights]] = await this.rows<[string[], string | null, number[] | null]>('tammarpg_ready_event_turns',
          'SELECT lanes::text[],next_group::text,weights FROM tammarpg.ready_event_turns($1,$2,$3,$4)', args);
        return {lanes: ids.map(readLane), next: next === null ? null : BigInt(next), weights};
      } catch (error) {
        // Older schemas lack weights; lanes then take equal turns.
        const code = (error as {code?: string})?.code;
        if (code !== '42883' && code !== '42501') throw error;
        this.#legacyTurns = true;
      }
    }
    const [[ids, next]] = await this.rows<[string[], string | null]>('tammarpg_ready_event_lanes',
      'SELECT lanes::text[],next_group::text FROM tammarpg.ready_event_lanes($1,$2,$3,$4)', args);
    return {lanes: ids.map(readLane), next: next === null ? null : BigInt(next)};
  }

  /** For runEventWorkers with `sleep`. All sleepers of a queue share one connection outside its pool. */
  eventSleeper(group: string, scheduled: boolean, wake: () => void): EventSleeper {
    return this.#listener.sleeper(consumerName(group), scheduled, wake);
  }

  /** Milliseconds until a claim of this mode can return an event, or null; see EventQueue.eventWaitMs. */
  async eventWaitMs(lane: LaneId, group: string, scheduled = false): Promise<number | null> {
    const [[ms]] = await this.rows<[number | null]>('tammarpg_event_wait_ms',
      'SELECT tammarpg.event_wait_ms($1,$2,$3)', [laneParam(lane), consumerName(group), scheduled]);
    return ms;
  }

  /** Lane of a ':'-separated path, created on first use with matching subscriptions and rules. */
  topic(path: string): Promise<LaneId> {
    return this.#topics.topic(path);
  }

  /** Path order, at or below a prefix ('' for all). Pass the last path as page.after. */
  async topicLanes(prefix = '', page?: TopicPage): Promise<TopicLane[]> {
    return this.#topics.topicLanes(prefix, page);
  }

  /**
   * Subscribes to every topic the patterns match, now and later. Globs: '*' is one segment,
   * '**' any number, '*' within a segment matches inside it; a leading '~' means regex.
   * Returns the number of existing topics subscribed.
   */
  async createSubscription(group: string, patterns: readonly string[], options: ConsumerGroupOptions = {}): Promise<number> {
    return this.#topics.createSubscription(group, patterns, options);
  }

  /** Stops matching new topics. Existing consumer groups stay. */
  async dropSubscription(group: string): Promise<boolean> {
    return this.#topics.dropSubscription(group);
  }

  /** Claims per window across every topic and consumer at or below the prefix. Nested limits all apply. */
  async setTopicLimit(prefix: string, capacity: number | bigint, windowSeconds = 1,
                      quantum: number | null = null): Promise<void> {
    return this.#topics.setTopicLimit(prefix, capacity, windowSeconds, quantum);
  }

  async clearTopicLimit(prefix: string): Promise<void> {
    return this.#topics.clearTopicLimit(prefix);
  }

  /** Holds one or all consumers at or below the prefix, including later topics. Publishing continues. */
  async pauseTopic(prefix: string, group?: string): Promise<void> {
    return this.#topics.pauseTopic(prefix, group);
  }

  /** Remove a hold set on this exact prefix. Holds set elsewhere still apply. */
  async resumeTopic(prefix: string, group?: string): Promise<void> {
    return this.#topics.resumeTopic(prefix, group);
  }

  /** Batches per worker turn relative to other ready lanes. The nearest weighted prefix wins. Null clears. */
  async setTopicWeight(prefix: string, weight: number | null): Promise<void> {
    return this.#topics.setTopicWeight(prefix, weight);
  }

  async setLaneWeight(lane: LaneId, weight: number): Promise<void> {
    return this.#topics.setLaneWeight(lane, weight);
  }

  /** Discard queued and dead-lettered events, never ones a worker holds. Returns the count. */
  async dropEvents(lane: LaneId, options: DropEventsOptions = {}): Promise<number> {
    return this.#topics.dropEvents(lane, options);
  }

  /** dropEvents for every topic at or below the prefix ('' for all). */
  async dropTopicEvents(prefix: string, options: DropEventsOptions = {}): Promise<number> {
    return this.#topics.dropTopicEvents(prefix, options);
  }

  /** Remove a consumer group and everything still queued for it, in bounded statements. */
  async dropConsumerGroup(lane: LaneId, group: string, batchSize?: number): Promise<void> {
    return this.#topics.dropConsumerGroup(lane, group, batchSize);
  }

  private async deliveryRows(lane: LaneId, group: string, limit: number,
                             { scheduled = false, worker }: ConsumeEventOptions): Promise<EventRow[]> {
    if (typeof scheduled !== 'boolean') throw new TypeError('Expected boolean scheduled');
    const args = [laneParam(lane), consumerName(group), eventLimit(limit), scheduled,
      worker === undefined ? null : consumerName(worker)];
    const key = limit === 1 ? lane + '/' + group : undefined;
    if (!this.#frames) return this.rows<DeliveryRow>('tammarpg_consume_events',
      'SELECT * FROM tammarpg.consume_events($1,$2,$3,$4,$5)', args, key);
    if (!this.#legacyReader) {
      try {
        return await this.rows<EventRow>('tammarpg_consume_event_frames',
          "SELECT event_id,event_type,payload,receipt,attempt,scheduled_at,expires_at,ack_due_at," +
          "frame_id,frame_index,frame_data,array_to_string(member_ids,',') " +
          "FROM tammarpg.consume_event_frames($1,$2,$3,$4,$5)", args, key);
      } catch (error) {
        // Older schemas lack the compact function, e.g. mid rolling upgrade.
        const code = (error as {code?: string})?.code;
        if (code !== '42883' && code !== '42501') throw error;
        this.#legacyReader = true;
      }
    }
    return this.rows<DeliveryRow>('tammarpg_consume_events_wire',
      'SELECT * FROM tammarpg.consume_events_wire($1,$2,$3,$4,$5)', args, key);
  }

  async consumeEvent(lane: LaneId, group: string, options: ConsumeEventOptions = {}): Promise<DeliveredEvent | null> {
    return (await this.claim(lane, group, 1, options)).events[0] ?? null;
  }

  /** Fails each event whose payload cannot be decoded and returns the others, so none may be left. */
  async consumeEvents(lane: LaneId, group: string, limit: number,
                      options: ConsumeEventOptions = {}): Promise<DeliveredEvent[]> {
    return (await this.claim(lane, group, limit, options)).events;
  }

  private async claim(lane: LaneId, group: string, limit: number, options: ConsumeEventOptions): Promise<Claim> {
    const rows = await this.deliveryRows(lane, group, limit, options);
    if (!this.#frames) return { events: (rows as DeliveryRow[]).map(deliveredEvent), count: rows.length, first: rows[0]?.[3] };
    const claim = this.#frames.claim(rows);
    await rejectUndecodable(this, lane, group, claim);
    return claim;
  }

  /** Run one batch. A failed ACK never reruns a handler. */
  async processEvents(lane: LaneId, group: string, handler: (event: DeliveredEvent) => void | PromiseLike<void>,
                      options: ProcessEventsOptions = {}): Promise<number> {
    if (this.#closing) throw new Error('Queue closed');
    const claim = (limit: number) => this.claim(lane, group, limit, options);
    return this.track(processEventBatch(this, claim, lane, group, handler, options));
  }

  private async track(processing: Promise<number>): Promise<number> {
    this.#processing.add(processing);
    try { return await processing; }
    finally { this.#processing.delete(processing); }
  }

  /** A stale receipt or one issued to another group cannot ACK an event. */
  async ackEvent(lane: LaneId, group: string, receipt: string): Promise<boolean> {
    return (await this.scalar<number>('tammarpg_ack_event',
      'SELECT tammarpg.ack_events($1,$2,ARRAY[$3::uuid])', [laneParam(lane), consumerName(group), uuidParam(receipt)],
      lane + '/' + group)) === 1;
  }

  /** Number of valid receipts, including repeated ACKs while state is retained. */
  async ackEvents(lane: LaneId, group: string, receipts: readonly string[]): Promise<number> {
    const args = [laneParam(lane), consumerName(group)];
    const starts = this.#legacyAcker ? undefined : frameReceiptStarts(receipts);
    if (starts) return this.track(this.ackFrames(args, starts));
    return this.scalar('tammarpg_ack_events', 'SELECT tammarpg.ack_events($1,$2,$3::uuid[])',
      [...args, eventUuids(receipts)]);
  }

  private async ackFrames(args: (LaneId | string)[], starts: string[]): Promise<number> {
    try {
      const n = await this.scalar<number | null>('tammarpg_ack_event_frames',
        'SELECT tammarpg.ack_event_frames($1,$2,$3::uuid[])', [...args, eventUuids(starts)]);
      if (n !== null) return n;
    } catch (error) {
      const code = (error as {code?: string})?.code;
      if (code !== '42883' && code !== '42501') throw error;
      this.#legacyAcker = true;
    }
    // The schema may be older, or a peer may have split the frame during processing.
    return this.scalar('tammarpg_ack_events', 'SELECT tammarpg.ack_events($1,$2,$3::uuid[])',
      [...args, eventUuids(expandFrameReceiptStarts(starts))]);
  }

  async failEvent(lane: LaneId, group: string, receipt: string, error: string): Promise<boolean> {
    return (await this.scalar<number>('tammarpg_fail_event', 'SELECT tammarpg.fail_events($1,$2,ARRAY[$3::uuid],$4)',
      [laneParam(lane), consumerName(group), uuidParam(receipt), failureReason(error)])) === 1;
  }

  /** Report the same error for each receipt. SQL applies the configured retry policy. */
  async failEvents(lane: LaneId, group: string, receipts: readonly string[], error: string): Promise<number> {
    return this.scalar('tammarpg_fail_events', 'SELECT tammarpg.fail_events($1,$2,$3::uuid[],$4)',
      [laneParam(lane), consumerName(group), eventUuids(receipts), failureReason(error)]);
  }

  async deadLetters(lane: LaneId, group: string, limit = 100): Promise<DeadLetter[]> {
    const rows = await this.rows<DeadLetterRow>(this.#frames ? 'tammarpg_consumer_dead_letters_wire' : 'tammarpg_consumer_dead_letters',
      this.#frames ? 'SELECT * FROM tammarpg.consumer_dead_letters_wire($1,$2,$3)' : 'SELECT * FROM tammarpg.consumer_dead_letters($1,$2,$3)', [laneParam(lane), consumerName(group), eventLimit(limit)]);
    const errors = this.#frames?.decode(rows, 9);
    return rows.map(row => deadLetter(row, errors?.get(row)));
  }

  /** Redrives only this group's unexpired dead letter. */
  async redriveEvent(lane: LaneId, group: string, eventId: string): Promise<boolean> {
    return (await this.redriveEvents(lane, group, [eventId])) === 1;
  }

  async redriveEvents(lane: LaneId, group: string, eventIds: readonly string[]): Promise<number> {
    return this.scalar('tammarpg_redrive_events', 'SELECT tammarpg.redrive_events($1,$2,$3::uuid[])',
      [laneParam(lane), consumerName(group), eventUuids(eventIds)]);
  }

  /** Permanently resolves this group's dead letter without redelivery. */
  async discardEvent(lane: LaneId, group: string, eventId: string): Promise<boolean> {
    return (await this.discardEvents(lane, group, [eventId])) === 1;
  }

  async discardEvents(lane: LaneId, group: string, eventIds: readonly string[]): Promise<number> {
    return this.scalar('tammarpg_discard_events', 'SELECT tammarpg.discard_events($1,$2,$3::uuid[])',
      [laneParam(lane), consumerName(group), eventUuids(eventIds)]);
  }

  /**
   * Cancels an event that waits for its first attempt, its scheduled time or a retry: in one group, or without
   * `group` in every group that still waits for it. Nothing changes while a worker holds it in any of them
   * ('processing'), or once it is finished, expired or a dead letter ('not_waiting'). Its ID stays published.
   */
  async cancelEvent(lane: LaneId, eventId: string, group?: string): Promise<CancelResult> {
    return this.scalar('tammarpg_cancel_event', 'SELECT tammarpg.cancel_event($1,$2,$3)',
      [laneParam(lane), uuidParam(eventId), group === undefined ? null : consumerName(group)]);
  }

  /**
   * One bounded database-wide step, for installs without pg_cron. Returns rows changed,
   * or 0 if nothing is due or another session is already running maintenance.
   */
  async maintainConsumerEvents(limit = 5000): Promise<number> {
    if (!Number.isInteger(limit) || limit < 1 || limit > 50000) {
      throw new RangeError('Expected a maintenance limit of 1..50000');
    }
    let result: [number, string | null, string, Buffer][];
    try {
      result = await this.rows('tammarpg_maintain_event_frames',
        'SELECT changed,frame_id::text,removed::text,data FROM tammarpg.maintain_event_frames($1)', [limit]);
    } catch (error) {
      const code = (error as {code?: string})?.code;
      if (code !== '42883' && code !== '42501') throw error;
      return this.scalar('tammarpg_maintain_consumer_events', 'SELECT tammarpg.maintain_consumer_events($1)', [limit]);
    }
    const [[changed, id, mask, data]] = result;
    if (id === null) return changed;
    const saved = await this.scalar<number>('tammarpg_compact_event_frame',
      'SELECT tammarpg.compact_event_frame($1,$2,$3)', [id, mask, compactFrame(data, BigInt(mask))]);
    return changed || saved;
  }

  /** Null `at` means immediate; both modes share the S1 UUID ledger. */
  async putOne(lane: LaneId, id: string, body: Buffer, at: Date | null = null, ttlMs?: number): Promise<boolean> {
    if (!Buffer.isBuffer(body)) throw new TypeError('Expected a Buffer payload');
    if (this.#auto) return this.#auto.push('s1', lane, id, this.#codec?.encode(body) ?? body, at, ttl(ttlMs));
    const name = 'tammarpg_s1_put', text = 'SELECT tammarpg.s1_put($1,$2,$3,$4,$5)';
    return this.write(1, body.length + 42 + (at ? 12 : 0), () => {
      const encoded = this.#codec?.encode(body) ?? body;
      const values = [laneParam(lane), id, encoded, at === null ? null : timestamp(at), ttl(ttlMs)];
      // Pool checkout may wait. The pipeline snapshots only deferred writes.
      if (this.#pipeline) {
        return this.#pipeline.rows<[boolean]>(name, text, values, encoded === body ? 2 : undefined).then(rows => rows[0][0]);
      }
      if (encoded === body) values[2] = Buffer.from(body);
      return this.scalar<boolean>(name, text, values);
    });
  }

  /** Pass null to start. A successful S1 message may be ACKed while rotating shards in the same lane and mode. */
  async turnOne(lane: LaneId, shard: number, scheduled: boolean, previous: Ticket | null,
                timeoutMs = DEFAULT_ACK_TIMEOUT_MS): Promise<OneTurn> {
    if (shardKey(shard) === null || typeof scheduled !== 'boolean' ||
        (previous !== null && (!previous?.eventId || !previous.receipt))) {
      throw new TypeError('Expected shard, scheduled flag, and a complete ticket or null');
    }
    const rows = await this.rows<OneRow>('tammarpg_s1_turn', 'SELECT * FROM tammarpg.s1_turn($1,$2,$3,$4,$5,$6,$7)',
      [laneParam(lane), shard, scheduled, previous?.eventId ?? null, previous?.receipt ?? null,
        timeoutMs === DEFAULT_ACK_TIMEOUT_MS ? DEFAULT_ACK_INTERVAL : duration(timeoutMs),
        previous ? this.#hints.get(previous) ?? null : null]);
    const row = rows[0];
    const acknowledged = row[0];
    if (row[1] === null) return { acknowledged, message: null };
    const next = { eventId: row[1], receipt: row[2], payload: this.#codec ? this.#codec.decode(row[3]) : row[3], scheduledAt: row[4], expiresAt: row[5], ackDueAt: row[6] };
    const hint = row[7];
    if (hint !== null) this.#hints.set(next, hint);
    return { acknowledged, message: next };
  }

  async ackOne(id: string, receipt: string): Promise<boolean> {
    return this.scalar('tammarpg_s1_ack', 'SELECT tammarpg.s1_ack($1,$2)', [id, receipt]);
  }

  async failOne(id: string, receipt: string, error: string): Promise<boolean> {
    return this.scalar('tammarpg_s1_fail', 'SELECT tammarpg.s1_fail($1,$2,$3)', [id, receipt, error]);
  }

  async enqueue(lane: LaneId, eventId: string, payload: string, ttlMs?: number): Promise<boolean> {
    if (typeof payload !== 'string') throw new TypeError('Expected a string payload');
    if (this.#auto) return this.#auto.push('text', lane, eventId, this.#codec?.encodeText(payload) ?? payload, null, ttl(ttlMs));
    return this.write(1, Buffer.byteLength(payload) + 31, () => this.scalar<boolean>(
      this.#fastSingle ? 'tammarpg_solo_put' : 'tammarpg_enqueue_once',
      this.#fastSingle ? 'SELECT tammarpg.solo_put($1,$2,$3,$4)' : 'SELECT tammarpg.enqueue_once($1,$2,$3,$4)',
      [laneParam(lane), eventId, this.#codec?.encodeText(payload) ?? payload, ttl(ttlMs)]));
  }

  async consume(lane: LaneId, timeoutMs = DEFAULT_ACK_TIMEOUT_MS): Promise<Message | null> {
    if (this.#fastSingle) return (await this.turn(lane, null, timeoutMs)).message;
    const rows = await this.rows<MessageRow>('tammarpg_consume_once', 'SELECT * FROM tammarpg.consume_once($1,$2,1)',
      [laneParam(lane), duration(timeoutMs)]);
    return rows.length ? message(rows[0], this.#codec) : null;
  }

  async ack(eventId: string, receipt: string): Promise<boolean> {
    return this.scalar('tammarpg_ack_once', 'SELECT tammarpg.ack_once($1,$2)', [eventId, receipt]);
  }

  async fail(eventId: string, receipt: string, error: string): Promise<boolean> {
    return this.scalar('tammarpg_fail_once', 'SELECT tammarpg.fail_once($1,$2,$3)', [eventId, receipt, error]);
  }

  /** Pass null to start. Only a newly applied ACK may take the next item. */
  async turn(lane: LaneId, previous: Ticket | null, timeoutMs = DEFAULT_ACK_TIMEOUT_MS): Promise<Turn> {
    if (previous !== null && (!previous?.eventId || !previous.receipt)) {
      throw new TypeError('Expected either a complete ticket or null to start');
    }
    const [row] = await this.rows<[boolean, ...MessageRow]>(
      this.#fastSingle ? 'tammarpg_solo_turn' : 'tammarpg_turn_once',
      this.#fastSingle ? 'SELECT * FROM tammarpg.solo_turn($1,$2,$3,$4)' :
        'SELECT * FROM tammarpg.ack_and_consume_once($1,$2,$3,$4)',
      [laneParam(lane), previous?.eventId ?? null, previous?.receipt ?? null, duration(timeoutMs)]);
    const [acknowledged, eventId, receipt, payload, expiresAt, ackDueAt] = row;
    return {
      acknowledged,
      message: eventId === null ? null : message([eventId, receipt, payload, expiresAt, ackDueAt], this.#codec),
    };
  }

  /** ACK the previous immediate item and receive one from the named shard. */
  async turnShard(lane: LaneId, shard: number, previous: Ticket | null, timeoutMs = DEFAULT_ACK_TIMEOUT_MS): Promise<Turn> {
    if (shardKey(shard) === null || (previous !== null && (!previous?.eventId || !previous.receipt))) {
      throw new TypeError('Expected shard and a complete ticket or null');
    }
    const [[acknowledged,eventId,receipt,payload,expiresAt,ackDueAt,hint]] =
      await this.rows<[boolean,...MessageRow,string]>('tammarpg_scale_turn',
        'SELECT * FROM tammarpg.scale_turn($1,$2,$3,$4,$5,$6)',
        [laneParam(lane),shard,previous?.eventId ?? null,previous?.receipt ?? null,duration(timeoutMs),
          previous ? this.#hints.get(previous) ?? null : null]);
    if (eventId === null) return { acknowledged, message:null };
    const next = message([eventId, receipt, payload, expiresAt, ackDueAt], this.#codec);
    this.#hints.set(next,hint);
    return { acknowledged, message:next };
  }

  /** ACKs the whole previous range and claims the next. Keep lane and mode stable; the shard may change. */
  async turnBlockShard(lane: LaneId, shard: number, previous: Block | null, options: ShardOptions = {})
    : Promise<{acknowledged:boolean,group:ShardBlock|null}> {
    const {scheduled=false,buffered=true,limit=1,timeoutMs=DEFAULT_ACK_TIMEOUT_MS} = options;
    if (shardKey(shard) === null || typeof scheduled !== 'boolean' || typeof buffered !== 'boolean' ||
        !Number.isInteger(limit) || limit<1 || limit>1000 || (previous !== null &&
          (!previous?.blockId || !previous.receipt || !Number.isInteger(previous.first) || previous.first<0))) {
      throw new TypeError('Expected shard, valid mode, limit and a previous range or null');
    }
    const [r] = await this.rows<[boolean,...ScheduledRow]>('tammarpg_scale_block_turn',
      'SELECT * FROM tammarpg.scale_block_turn($1,$2,$3,$4,$5,$6,$7,$8,$9)',
      [laneParam(lane),shard,previous?.blockId ?? null,previous?.first ?? null,previous?.receipt ?? null,
        limit,duration(timeoutMs),buffered,scheduled]);
    return {acknowledged:r[0],group:r[1] === null ? null :
      this.decoded(decodeScheduledBlock(buffered,r[1],r[2],r[3],r[4],r[5],r[6],r[7],r[8],r[9]))};
  }

  /** Publish a UUID batch with the same ledger as immediate buffered jobs. */
  async enqueueBuffered(lane: LaneId, ids:readonly string[], bodies:readonly Buffer[], ttlMs?:number):Promise<number> {
    if (ids.length!==bodies.length || !ids.length || ids.length>1000) throw new RangeError('Expected 1..1000 pairs');
    const positions=await this.write(ids.length, this.bodyBytes(bodies, 42), () => this.scalar<number[]>('tammarpg_enqueue_buffered',
      'SELECT tammarpg.enqueue_buffered($1,$2::uuid[],$3::bytea[],$4)',
      [laneParam(lane),uuidArray(ids),this.bodies(bodies),ttl(ttlMs)]));
    return positions.length;
  }

  async enqueueBatch(lane: LaneId, eventIds: readonly string[], payloads: readonly string[],
                     ttlMs?: number): Promise<number> {
    pairs(eventIds.length, payloads.length);
    let bytes = 0;
    for (const payload of payloads) {
      if (typeof payload !== 'string') throw new TypeError('Expected a string payload');
      bytes += Buffer.byteLength(payload) + 31;
    }
    return this.write(eventIds.length, bytes, () =>
      this.scalar<number>('tammarpg_enqueue_once_batch', 'SELECT tammarpg.enqueue_once_batch($1,$2::uuid[],$3::text[],$4)',
        [laneParam(lane), uuidArray(eventIds), textArray(this.#codec ? payloads.map(p => this.#codec!.encodeText(p)) : payloads), ttl(ttlMs)]));
  }

  async consumeBatch(lane: LaneId, limit: number, timeoutMs = DEFAULT_ACK_TIMEOUT_MS): Promise<Message[]> {
    const rows = await this.rows<MessageRow>('tammarpg_consume_once_batch',
      'SELECT * FROM tammarpg.consume_once($1,$2,$3)', [laneParam(lane), duration(timeoutMs), limit]);
    return rows.map(row => message(row, this.#codec));
  }

  async ackBatch(eventIds: readonly string[], receipts: readonly string[]): Promise<number> {
    pairs(eventIds.length, receipts.length);
    return this.scalar('tammarpg_ack_once_batch', 'SELECT tammarpg.ack_once_batch($1::uuid[],$2::uuid[])',
      [uuidArray(eventIds), uuidArray(receipts)]);
  }

  /** A retry must use the same immutable block ID, bodies, order and lane. */
  async enqueueBlock(lane: LaneId, blockId: string, bodies: readonly Buffer[], ttlMs?: number): Promise<boolean> {
    return this.write(bodies.length, this.bodyBytes(bodies, 24), () =>
      this.scalar<boolean>('tammarpg_enqueue_block', 'SELECT tammarpg.enqueue_block($1,$2,$3::bytea[],$4)',
        [laneParam(lane), blockId, this.bodies(bodies), ttl(ttlMs)]));
  }

  async consumeBlock(lane: LaneId, limit = 1000, timeoutMs = DEFAULT_ACK_TIMEOUT_MS): Promise<Block | null> {
    const rows = await this.rows<BlockRow>('tammarpg_consume_block',
      'SELECT block_id, first_offset, receipt, item_count, data, expires_at, ack_due_at FROM tammarpg.consume_block($1,$2,$3)',
      [laneParam(lane), limit, duration(timeoutMs)]);
    return rows.length ? this.decoded(decodeBlock(...rows[0])) : null;
  }

  /** TTL starts at the absolute scheduled instant. Snapshot inputs before any pool wait. */
  async sendAt(lane: LaneId, id: string, body: Buffer, at: Date, ttlMs?: number): Promise<boolean> {
    if (!Buffer.isBuffer(body)) throw new TypeError('Expected a Buffer payload');
    if (this.#auto) return this.#auto.push('scheduled', lane, id, this.#codec?.encode(body) ?? body, at, ttl(ttlMs));
    return this.write(1, body.length + 54, () => {
      const encoded = this.#codec?.encode(body) ?? body;
      const snapshot = encoded === body ? Buffer.from(body) : encoded;
      return this.scalar<boolean>(this.#fastSingle ? 'tammarpg_solo_send_at' : 'tammarpg_send_at',
        this.#fastSingle ? 'SELECT tammarpg.solo_send_at($1,$2,$3,$4,$5)'
          : 'SELECT tammarpg.send_at($1,$2,$3::bytea,$4::timestamptz,$5)',
        [laneParam(lane), id, snapshot, timestamp(at), ttl(ttlMs)]);
    });
  }

  /** One commit; counts only new UUIDs. A shared Date avoids per-item timestamps. */
  async sendAtBatch(lane: LaneId, ids: readonly string[], bodies: readonly Buffer[],
                    at: Date | readonly Date[], ttlMs?: number): Promise<number> {
    if (ids.length !== bodies.length || ids.length < 1 || ids.length > 1000) {
      throw new RangeError('Expected 1..1000 scheduled pairs');
    }
    const shared = at instanceof Date;
    if (!shared && (!Array.isArray(at) || at.length !== ids.length)) {
      throw new RangeError('Expected a shared Date or one Date per body');
    }
    return this.write(ids.length, this.bodyBytes(bodies, shared ? 42 : 54), () =>
      this.scalar<number>(shared ? 'tammarpg_send_at_batch' : 'tammarpg_send_at_times', shared
        ? 'SELECT cardinality(tammarpg.send_at_batch($1,$2::uuid[],$3::bytea[],$4::timestamptz,$5))'
        : 'SELECT cardinality(tammarpg.send_at_batch($1,$2::uuid[],$3::bytea[],$4::timestamptz[],$5))',
        [laneParam(lane), uuidArray(ids), this.bodies(bodies), shared ? timestamp(at) : timestampArray(at), ttl(ttlMs)]));
  }

  /** Immutable block membership, order and time must be stable across retries. */
  async sendAtBlock(lane: LaneId, blockId: string, bodies: readonly Buffer[],
                    at: Date, ttlMs?: number): Promise<boolean> {
    return this.write(bodies.length, this.bodyBytes(bodies, 24), () =>
      this.scalar<boolean>('tammarpg_send_at_block', 'SELECT tammarpg.send_at_block($1,$2,$3::bytea[],$4::timestamptz,$5)',
        [laneParam(lane), blockId, this.bodies(bodies), timestamp(at), ttl(ttlMs)]));
  }

  private scheduledRows(lane: LaneId, limit: number, timeout: string, buffered: boolean,
                        shard?: number): Promise<ScheduledRow[]> {
    if (typeof buffered !== 'boolean') throw new TypeError('Expected a boolean buffered flag');
    return this.rows<ScheduledRow>('tammarpg_consume_scheduled', 'SELECT * FROM tammarpg.consume_scheduled($1,$2,$3,$4,$5)',
      [laneParam(lane), limit, timeout, buffered, shardKey(shard)]);
  }

  async consumeScheduled(lane: LaneId, limit = this.#fastSingle ? 1 : 1000, timeoutMs = DEFAULT_ACK_TIMEOUT_MS, buffered = true,
                         shard?: number): Promise<ScheduledBlock | null> {
    if (this.#fastSingle && limit === 1 && buffered === true && shard === undefined) {
      return (await this.turnScheduled(lane, null, 1, timeoutMs)).group;
    }
    const [row] = await this.scheduledRows(lane, limit, duration(timeoutMs), buffered, shard);
    return row ? this.decoded(decodeScheduledBlock(buffered, ...row)) : null;
  }

  /** Commits the previous range and claims the next in one round trip; pass null to start.
   * An invalid or already completed receipt cannot claim another range. */
  async turnScheduled(lane: LaneId, previous: ScheduledBlock | null, limit = this.#fastSingle ? 1 : 1000,
                      timeoutMs = DEFAULT_ACK_TIMEOUT_MS, buffered = true, shard?: number): Promise<ScheduledTurn> {
    if (previous !== null && (!previous?.blockId || !previous.receipt ||
        !Number.isInteger(previous.first) || previous.first < 0)) {
      throw new TypeError('Expected a scheduled range or null to start');
    }
    if (typeof buffered !== 'boolean') throw new TypeError('Expected a boolean buffered flag');
    const single = this.#fastSingle && limit === 1 && buffered && shard === undefined
      && (previous === null || previous.count === 1);
    const ticket = [laneParam(lane), previous?.blockId ?? null, previous?.first ?? null, previous?.receipt ?? null];
    const [row] = single
      ? await this.rows<[boolean, ...ScheduledRow]>('tammarpg_solo_scheduled',
          'SELECT * FROM tammarpg.solo_scheduled($1,$2,$3,$4,$5)', [...ticket, duration(timeoutMs)])
      : await this.rows<[boolean, ...ScheduledRow]>('tammarpg_turn_scheduled',
          'SELECT * FROM tammarpg.ack_and_consume_scheduled($1,$2,$3,$4,$5,$6,$7,$8)',
          [...ticket, limit, duration(timeoutMs), buffered, shardKey(shard)]);
    return {
      acknowledged: row[0],
      group: row[1] === null ? null : this.decoded(single
        ? decodeSolo(row[1], row[2], row[3], row[4], row[5], row[6], row[7], row[8], row[9])
        : decodeScheduledBlock(buffered, row[1], row[2], row[3], row[4], row[5], row[6], row[7], row[8], row[9])),
    };
  }

  /** A database-clock hint after an empty receive. This query never claims an item. */
  async scheduleWaitMs(lane: LaneId, buffered = true, shard?: number, maxPollMs = 200): Promise<number> {
    return this.waitHint(lane, buffered, shard, maxPollMs, this.#fastSingle);
  }

  private async waitHint(lane: LaneId, buffered: boolean, shard: number | undefined,
                          maxPollMs: number, solo: boolean): Promise<number> {
    checkPoll(maxPollMs);
    if (typeof buffered !== 'boolean') throw new TypeError('Expected a boolean buffered flag');
    const delay = solo && buffered && shard === undefined
      ? await this.scalar<number>('tammarpg_solo_wait', 'SELECT tammarpg.solo_wait_ms($1,$2)', [laneParam(lane), maxPollMs])
      : await this.scalar<number>('tammarpg_schedule_wait', 'SELECT tammarpg.schedule_wait_ms($1,$2,$3,$4)',
          [laneParam(lane), buffered, shardKey(shard), maxPollMs]);
    if (!Number.isInteger(delay) || delay < 0 || delay > maxPollMs) {
      throw new Error('Invalid schedule wait from database');
    }
    return delay;
  }

  /** Retry empty receives only. Abort stops sleeping but never discards a committed range. */
  async waitScheduled(lane: LaneId, options: ScheduledWaitOptions = {}): Promise<ScheduledBlock | null> {
    const {limit = this.#fastSingle ? 1 : 1000, timeoutMs = DEFAULT_ACK_TIMEOUT_MS, buffered = true, shard, maxPollMs = 200, signal} = options;
    checkPoll(maxPollMs);
    while (!signal?.aborted && !this.#closing) {
      const range = await this.consumeScheduled(lane, limit, timeoutMs, buffered, shard);
      if (range || signal?.aborted || this.#closing) return range;
      const delay = this.#fastSingle && limit !== 1
        ? await this.waitHint(lane, buffered, shard, maxPollMs, false)
        : await this.scheduleWaitMs(lane, buffered, shard, maxPollMs);
      // Avoid spinning while another worker briefly holds the eligible row.
      try {
        await sleep(Math.max(1, delay), undefined, {signal});
      } catch (error) {
        if (signal?.aborted && error instanceof Error && error.name === 'AbortError') return null;
        throw error;
      }
    }
    return null;
  }

  /** Acknowledge the received range once every item in it has succeeded. */
  async ackBlock(block: Block): Promise<boolean> {
    return this.scalar('tammarpg_ack_block', 'SELECT tammarpg.ack_block($1,$2,$3)',
      [block.blockId, block.first, block.receipt]);
  }

  async ackItem(block: Block, index: number): Promise<boolean> {
    checkIndex(index, block.count);
    return this.scalar('tammarpg_ack_item', 'SELECT tammarpg.ack_item($1,$2,$3,$4)',
      [block.blockId, block.first, block.receipt, block.first + index]);
  }

  async failItem(block: Block, index: number, error: string): Promise<boolean> {
    checkIndex(index, block.count);
    return this.scalar('tammarpg_fail_item', 'SELECT tammarpg.fail_item($1,$2,$3,$4,$5)',
      [block.blockId, block.first, block.receipt, block.first + index, error]);
  }
}
