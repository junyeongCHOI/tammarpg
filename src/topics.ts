import { consumerArgs, consumerName, eventFilters, type ConsumerGroupOptions } from './events.js';
import { rateParams } from './groups.js';
import { laneParam, readLane, type LaneId } from './lane.js';

type QueryRows = <T extends unknown[]>(name: string, text: string, values: unknown[]) => Promise<T[]>;

export interface TopicLane {
  readonly lane: LaneId;
  readonly path: string;
}

export interface TopicPage {
  /** Exclusive lower bound, a path returned by a previous page. */
  readonly after?: string;
  /** 1..10000 topics. Defaults to 1000. */
  readonly limit?: number;
}

export interface DropEventsOptions {
  /** One consumer group. Omit to drop for every group. */
  readonly group?: string;
  /** Event types in filter syntax: exact, prefix.* or *. Omit for all types. */
  readonly types?: readonly string[];
  /** Rows changed per statement, 1..50000. Defaults to 5000. */
  readonly batchSize?: number;
}

// The same character set as the SQL check under the C collation, where
// [:cntrl:] also covers C1 controls (U+0080..U+009F).
const pathPattern = /^[^\x00-\x20\x7f-\x9f:*]+(?::[^\x00-\x20\x7f-\x9f:*]+)*$/;
const CACHE_LIMIT = 65536;

/** A topic path is ':'-separated segments of any depth, 1..1024 UTF-8 bytes. */
export function topicPath(path: string, root = false): string {
  if (typeof path !== 'string' || !(root && path === '') &&
      (!pathPattern.test(path) || Buffer.byteLength(path) > 1024)) {
    throw new TypeError('Expected a topic path of nonempty ":"-separated segments without "*", spaces or controls');
  }
  return path;
}

function topicPatterns(patterns: readonly string[]): string[] {
  if (!Array.isArray(patterns) || patterns.length < 1 || patterns.length > 64) {
    throw new RangeError('Expected 1..64 topic patterns');
  }
  for (const pattern of patterns) {
    if (typeof pattern !== 'string' || !pattern || /\p{Cc}/u.test(pattern) || Buffer.byteLength(pattern) > 1024) {
      throw new TypeError('Expected a topic pattern of 1..1024 UTF-8 bytes without controls');
    }
  }
  return [...patterns];
}

function weight(value: number): number {
  if (!Number.isInteger(value) || value < 1 || value > 1000) throw new RangeError('Expected a weight of 1..1000');
  return value;
}

function batchSize(value = 5000): number {
  if (!Number.isInteger(value) || value < 1 || value > 50000) throw new RangeError('Expected a batchSize of 1..50000');
  return value;
}

function dropTypes(types: readonly string[] | undefined): Buffer | null {
  return types === undefined ? null : eventFilters(types);
}

/** Topic paths resolve once per process. A topic's lane never changes. */
export class TopicAdmin {
  readonly #lanes = new Map<string, LaneId>();
  readonly #loading = new Map<string, Promise<LaneId>>();

  constructor(private readonly rows: QueryRows) {}

  topic(path: string): Promise<LaneId> {
    const lane = this.#lanes.get(path);
    if (lane !== undefined) return Promise.resolve(lane);
    let loading = this.#loading.get(path);
    if (!loading) {
      try { topicPath(path); } catch (error) { return Promise.reject(error); }
      loading = this.rows<[string]>('tammarpg_ensure_topic', 'SELECT tammarpg.ensure_topic($1)::text', [path])
        .then(([[id]]) => {
          const lane = readLane(id);
          if (this.#lanes.size >= CACHE_LIMIT) this.#lanes.clear();
          this.#lanes.set(path, lane);
          return lane;
        })
        .finally(() => { this.#loading.delete(path); });
      this.#loading.set(path, loading);
    }
    return loading;
  }

  async topicLanes(prefix: string, page: TopicPage = {}): Promise<TopicLane[]> {
    const { after, limit = 1000 } = page;
    if (!Number.isInteger(limit) || limit < 1 || limit > 10000) throw new RangeError('Expected a page limit of 1..10000');
    const rows = await this.rows<[string, string]>('tammarpg_topic_lanes',
      'SELECT lane_id::text,path FROM tammarpg.topic_lanes($1,$2,$3)',
      [topicPath(prefix, true), after === undefined ? null : topicPath(after), limit]);
    return rows.map(([lane, path]) => ({ lane: readLane(lane), path }));
  }

  async createSubscription(group: string, patterns: readonly string[], options: ConsumerGroupOptions): Promise<number> {
    const [, name, filters, ...policy] = consumerArgs(0, group, options);
    const [[count]] = await this.rows<[number]>('tammarpg_create_subscription',
      'SELECT tammarpg.create_subscription($1,$2::text[],$3::text[],$4,$5,$6,$7,$8,$9,$10)',
      [name, topicPatterns(patterns), filters, ...policy]);
    return count;
  }

  async dropSubscription(group: string): Promise<boolean> {
    const [[found]] = await this.rows<[boolean]>('tammarpg_drop_subscription',
      'SELECT tammarpg.drop_subscription($1)', [consumerName(group)]);
    return found;
  }

  async setTopicLimit(prefix: string, capacity: number | bigint, windowSeconds: number,
                      quantum: number | null): Promise<void> {
    if (capacity === null || capacity === undefined) throw new TypeError('Use clearTopicLimit to remove a limit');
    if (quantum !== null && (!Number.isInteger(quantum) || quantum < 1 || quantum > 65536)) {
      throw new RangeError('Expected a quantum of 1..65536 or null');
    }
    await this.rows('tammarpg_set_topic_limit', 'SELECT tammarpg.set_topic_limit($1,$2,$3,$4)',
      [topicPath(prefix, true), ...rateParams(capacity, windowSeconds), quantum]);
  }

  async clearTopicLimit(prefix: string): Promise<void> {
    await this.rows('tammarpg_clear_topic_limit', 'SELECT tammarpg.clear_topic_limit($1)', [topicPath(prefix, true)]);
  }

  async pauseTopic(prefix: string, group?: string): Promise<void> {
    await this.rows('tammarpg_pause_topic', 'SELECT tammarpg.pause_topic($1,$2)',
      [topicPath(prefix, true), group === undefined ? null : consumerName(group)]);
  }

  async resumeTopic(prefix: string, group?: string): Promise<void> {
    await this.rows('tammarpg_resume_topic', 'SELECT tammarpg.resume_topic($1,$2)',
      [topicPath(prefix, true), group === undefined ? null : consumerName(group)]);
  }

  async setTopicWeight(prefix: string, value: number | null): Promise<void> {
    await this.rows('tammarpg_set_topic_weight', 'SELECT tammarpg.set_topic_weight($1,$2)',
      [topicPath(prefix, true), value === null ? null : weight(value)]);
  }

  async setLaneWeight(lane: LaneId, value: number): Promise<void> {
    await this.rows('tammarpg_set_lane_weight', 'SELECT tammarpg.set_lane_weight($1,$2)', [laneParam(lane), weight(value)]);
  }

  async dropEvents(lane: LaneId, options: DropEventsOptions): Promise<number> {
    const { group, types } = options;
    const args = [laneParam(lane), group === undefined ? null : consumerName(group), dropTypes(types),
      batchSize(options.batchSize)];
    let total = 0;
    // A short statement means every group was scanned to the end.
    for (;;) {
      const [[n]] = await this.rows<[number]>('tammarpg_drop_events', 'SELECT tammarpg.drop_events($1,$2,$3,$4)', args);
      total += n;
      if (n < (args[3] as number)) return total;
    }
  }

  async dropTopicEvents(prefix: string, options: DropEventsOptions): Promise<number> {
    const { group, types } = options;
    const args: unknown[] = [topicPath(prefix, true), group === undefined ? null : consumerName(group), dropTypes(types),
      batchSize(options.batchSize), 0];
    let total = 0;
    for (;;) {
      const [[n, next]] = await this.rows<[number, string | null]>('tammarpg_drop_topic_events',
        'SELECT dropped,next_group::text FROM tammarpg.drop_topic_events($1,$2,$3,$4,$5)', args);
      total += n;
      if (next === null) return total;
      args[4] = next;
    }
  }

  async dropConsumerGroup(lane: LaneId, group: string, size?: number): Promise<void> {
    const args = [laneParam(lane), consumerName(group), batchSize(size)];
    while (!(await this.rows<[boolean]>('tammarpg_drop_consumer_group',
      'SELECT tammarpg.drop_consumer_group($1,$2,$3)', args))[0][0]);
  }
}
