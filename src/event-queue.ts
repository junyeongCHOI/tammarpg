import { hashInto } from '#sha256';
import { uuidParam } from './arrays.js';
import { PayloadCodec } from './codec.js';
import { consumerArgs, consumerName, deadLetter, eventLimit, eventType, eventUuids, failureReason,
  requiredConsumers, type CancelResult, type ConsumeEventOptions, type ConsumerGroupOptions, type DeadLetter, type DeadLetterRow,
  type DeliveredEvent, type DeliveryRow, type EventToPublish } from './events.js';
import { rejectUndecodable } from './event-processing.js';
import { EventFrames } from './frames.js';
import { laneParam, type LaneId } from './lane.js';
import { ttl } from './queue-params.js';

export { uuidv7 } from './ids.js';
export type { CancelResult, ConsumeEventOptions, ConsumerGroupOptions, DeadLetter, DeliveredEvent, EventToPublish } from './events.js';
export type { LaneId } from './lane.js';

export interface NextEventsOptions {
  /** Diagnostic label only; it does not define the subscription. */
  readonly worker?: string;
  /** Receipts to ACK first. */
  readonly receipts?: readonly string[];
}

export interface NextEvents {
  readonly events: DeliveredEvent[];
  /** Fewer than the receipts passed means some lease ended; nothing is claimed then. */
  readonly acked: number;
  /**
   * With no events, the shorter eventWaitMs of the two modes, or 0 if every claimed payload was undecodable.
   * Null otherwise, or when nothing will come due by itself.
   */
  readonly waitMs: number | null;
}

/** A pool or an open transaction, such as Bun.sql or the handle passed to its begin() callback. */
export interface SqlConnection {
  /** Runs one parameterized statement and resolves to its rows as objects. */
  unsafe(text: string, values: unknown[]): PromiseLike<unknown>;
}

const codec = new PayloadCodec();
const frames = new EventFrames(codec, {});

function encodeEvent({ eventId, type, payload, scheduledAt = null }: EventToPublish) {
  const body = codec.encode(payload);
  const digest = Buffer.allocUnsafe(32);
  hashInto(payload, digest, 0);
  return { id: uuidParam(eventId), type: eventType(type), body, digest,
    at: scheduledAt === null ? null : scheduledAt.toISOString() };
}

/**
 * Consumer-group events on the caller's own connection. Inside a transaction, every call commits
 * or rolls back with it. Holds no pool, timer or batch, so create one per transaction handle.
 * Transactions must use READ COMMITTED.
 */
export class EventQueue {
  constructor(private readonly sql: SqlConnection) {}

  private async rows<T extends unknown[]>(text: string, values: unknown[]): Promise<T[]> {
    return (await this.sql.unsafe(text, values) as object[]).map(row => Object.values(row) as T);
  }

  private async scalar<T>(text: string, values: unknown[]): Promise<T> {
    return (await this.rows<[T]>(text, values))[0][0];
  }

  private resolve(name: string, lane: LaneId, group: string, ids: readonly string[]): Promise<number> {
    eventUuids(ids);
    return this.scalar(`SELECT tammarpg.${name}($1::bigint,$2::text,$3::uuid[])`,
      [laneParam(lane), consumerName(group), ids]);
  }

  /** Takes an exclusive lane lock and rejects an existing group with another policy, so prefer setup scripts. */
  async createConsumerGroup(lane: LaneId, group: string, options: ConsumerGroupOptions = {}): Promise<bigint> {
    const args: unknown[] = consumerArgs(lane, group, options);
    args[2] = options.filters ?? ['*']; // Validated above; only pg accepts the binary form.
    return BigInt(await this.scalar<string>('SELECT tammarpg.create_consumer_group($1::bigint,$2::text,$3::text[],' +
      '$4::interval,$5::integer,$6::interval,$7::interval,$8::boolean,$9::bigint,$10::interval)::text', args));
  }

  /**
   * False if this ID was already published. Throws, which aborts the caller's transaction, if the ID has
   * other contents or no group on the lane accepts this type.
   */
  async publishEvent(lane: LaneId, event: EventToPublish, ttlMs?: number): Promise<boolean> {
    const { id, type, body, at, digest } = encodeEvent(event);
    return this.scalar('SELECT (tammarpg.publish_encoded_events($1::bigint,ARRAY[$2::uuid],ARRAY[$3::text],' +
      'ARRAY[$4::bytea],ARRAY[$5::timestamptz],$6::interval,ARRAY[$7::bytea],$8::text[]))[1]',
      [laneParam(lane), id, type, body, at, ttl(ttlMs), digest,
        requiredConsumers(event.required)?.key.split('\n') ?? null]);
  }

  /**
   * Publishes 1..1000 events in one statement, all or none, and returns publishEvent's result for each in
   * order. Every event must name the same required consumers. Eight or more, all of one type and time, are
   * stored in packs of up to 64. A read with a limit below a pack's size splits it into rows, which costs
   * more than reading events published singly, so read with a limit of 64 or more.
   */
  async publishEvents(lane: LaneId, events: readonly EventToPublish[], ttlMs?: number): Promise<boolean[]> {
    if (!Array.isArray(events)) throw new TypeError('Expected an array of events');
    eventLimit(events.length);
    const required = requiredConsumers(events[0].required)?.key;
    // The statement rejects a repeated ID, so exact copies travel once; only the first can be new.
    const batch = new Map<string, ReturnType<typeof encodeEvent>>();
    const keys = events.map(event => {
      if (requiredConsumers(event.required)?.key !== required) {
        throw new TypeError('Events in one publishEvents call must name the same required consumers');
      }
      const item = encodeEvent(event);
      const key = [item.id.toLowerCase(), item.type, item.at, item.digest.toString('hex')].join();
      batch.set(key, item);
      return key;
    });
    const sent = [...batch.values()];
    const flags = await this.scalar<boolean[]>('SELECT tammarpg.publish_encoded_events($1::bigint,$2::uuid[],' +
      '$3::text[],$4::bytea[],$5::timestamptz[],$6::interval,$7::bytea[],$8::text[])',
      [laneParam(lane), sent.map(x => x.id), sent.map(x => x.type), sent.map(x => x.body), sent.map(x => x.at),
        ttl(ttlMs), sent.map(x => x.digest), required?.split('\n') ?? null]);
    const fresh = new Set([...batch.keys()].filter((_, i) => flags[i]));
    return keys.map(key => fresh.delete(key));
  }

  /**
   * Run this outside the handler's transaction so that a rollback still counts the attempt. Fails each event
   * whose payload cannot be decoded and returns the others, so none may be left.
   */
  async consumeEvents(lane: LaneId, group: string, limit: number,
                      { scheduled = false, worker }: ConsumeEventOptions = {}): Promise<DeliveredEvent[]> {
    const rows = await this.rows<DeliveryRow>(
      'SELECT * FROM tammarpg.consume_events_wire($1::bigint,$2::text,$3::integer,$4::boolean,$5::text)',
      [laneParam(lane), consumerName(group), eventLimit(limit), scheduled, worker === undefined ? null : consumerName(worker)]);
    return this.decoded(lane, group, rows);
  }

  private async decoded(lane: LaneId, group: string, rows: DeliveryRow[]): Promise<DeliveredEvent[]> {
    const claim = frames.singleRows(rows);
    await rejectUndecodable(this, lane, group, claim);
    return claim.events;
  }

  /**
   * Milliseconds until consumeEvents can return an event of this mode: immediate ones by default, scheduled
   * ones only with `scheduled` true. Counts schedules, retries, expired leases and rate limits, but not a
   * lease with no retries left: deadLetters lists that once it ends. Null means none until someone
   * publishes, redrives, registers a required group, resumes or raises a limit. failEvent brings a retry
   * forward, so whoever records the failure must ask again. Events locked by another open transaction
   * count as ready, so back off between empty reads.
   */
  async eventWaitMs(lane: LaneId, group: string, scheduled = false): Promise<number | null> {
    return this.scalar('SELECT tammarpg.event_wait_ms($1::bigint,$2::text,$3::boolean)',
      [laneParam(lane), consumerName(group), scheduled]);
  }

  /**
   * One statement for consumeEvents of both modes, oldest due mode first, and eventWaitMs when neither has an
   * event. With `receipts` it ACKs them first; on a lane or group with a rate limit it then leaves the claim to
   * the next call, so an ACK never waits for the limit. Inside a transaction the new leases commit, or roll back
   * uncounted, with that ACK, so drop the returned events if it does not commit.
   */
  async nextEvents(lane: LaneId, group: string, limit: number,
                   { worker, receipts }: NextEventsOptions = {}): Promise<NextEvents> {
    if (receipts?.length) eventUuids(receipts);
    const rows = await this.rows<[...DeliveryRow, unknown, unknown, unknown, number, number | null]>(
      'SELECT * FROM tammarpg.next_events($1::bigint,$2::text,$3::integer,$4::text,$5::uuid[])',
      [laneParam(lane), consumerName(group), eventLimit(limit), worker === undefined ? null : consumerName(worker),
        receipts ?? null]);
    const [, , , , , , , , , , , acked, waitMs] = rows[0];
    if (rows[0][0] === null) return { events: [], acked, waitMs };
    const events = await this.decoded(lane, group, rows as unknown as DeliveryRow[]);
    return { events, acked, waitMs: events.length ? null : 0 };
  }

  /** False means the lease ended and another attempt may run: roll back the handler's changes. */
  async ackEvent(lane: LaneId, group: string, receipt: string): Promise<boolean> {
    return (await this.ackEvents(lane, group, [receipt])) === 1;
  }

  async ackEvents(lane: LaneId, group: string, receipts: readonly string[]): Promise<number> {
    return this.resolve('ack_events', lane, group, receipts);
  }

  async failEvent(lane: LaneId, group: string, receipt: string, error: string): Promise<boolean> {
    return (await this.failEvents(lane, group, [receipt], error)) === 1;
  }

  /** Schedules a retry, or a dead letter once the group's maxRetries is used up. */
  async failEvents(lane: LaneId, group: string, receipts: readonly string[], error: string): Promise<number> {
    eventUuids(receipts);
    return this.scalar('SELECT tammarpg.fail_events($1::bigint,$2::text,$3::uuid[],$4::text)',
      [laneParam(lane), consumerName(group), receipts, failureReason(error)]);
  }

  async deadLetters(lane: LaneId, group: string, limit = 100): Promise<DeadLetter[]> {
    const rows = await this.rows<DeadLetterRow>(
      'SELECT * FROM tammarpg.consumer_dead_letters_wire($1::bigint,$2::text,$3::integer)',
      [laneParam(lane), consumerName(group), eventLimit(limit)]);
    const errors = frames.decode(rows, 9);
    return rows.map(row => deadLetter(row, errors?.get(row)));
  }

  async redriveEvents(lane: LaneId, group: string, eventIds: readonly string[]): Promise<number> {
    return this.resolve('redrive_events', lane, group, eventIds);
  }

  async discardEvents(lane: LaneId, group: string, eventIds: readonly string[]): Promise<number> {
    return this.resolve('discard_events', lane, group, eventIds);
  }

  /**
   * Cancels an event that waits for its first attempt, its scheduled time or a retry: in one group, or without
   * `group` in every group that still waits for it. Nothing changes while a worker holds it in any of them
   * ('processing'), or once it is finished, expired or a dead letter ('not_waiting'). Its ID stays published.
   */
  async cancelEvent(lane: LaneId, eventId: string, group?: string): Promise<CancelResult> {
    return this.scalar('SELECT tammarpg.cancel_event($1::bigint,$2::uuid,$3::text)',
      [laneParam(lane), uuidParam(eventId), group === undefined ? null : consumerName(group)]);
  }

  /**
   * Everything an events-only install needs instead of pg_cron: times out leases, expires events, and
   * deletes finished deliveries, payloads and event IDs completed over historyHours ago (at least 24).
   * Dead letters stay until redriven or discarded. Returns rows changed; run it on the pool.
   */
  async maintain(historyHours = 24): Promise<number> {
    let total = 0;
    for (;;) {
      const changed = await this.scalar<number>('SELECT tammarpg.maintain_events($1::integer)', [historyHours]);
      total += changed;
      if (changed < 1000) return total;
    }
  }
}
