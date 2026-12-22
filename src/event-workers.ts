import type { ProcessEventsOptions } from './queue-types.js';
import type { Queue } from './queue.js';
import type { DeliveredEvent } from './events.js';
import type { LaneId } from './lane.js';
import { onClaim, type ClaimOptions } from './event-processing.js';
import { runPool, type WorkerPoolOptions } from './workers.js';

export interface EventLanePage {
  readonly lanes: LaneId[];
  /** Null at the end of a scan; an intermediate page may be empty. */
  readonly next: bigint | null;
  /** Per lane, or null while every lane has the default weight 1. */
  readonly weights?: readonly number[] | null;
}

export interface EventWorkerOptions extends WorkerPoolOptions, ProcessEventsOptions {
  /** Maximum subscriptions inspected per discovery query. */
  pageSize?: number;
  /** Reuse a busy lane for this many batches, times its weight, before rotating. */
  burst?: number;
}

interface Turn {
  readonly lane: LaneId;
  readonly load: LaneLoad;
  /** Batches before the slot looks for another lane. */
  left: number;
}

/** Claims on one lane. Slots join only as fast as claims keep finding events. */
interface LaneLoad {
  /** Claims in flight, and when the last one started. */
  claims: number;
  since: number;
  /** Concurrent claims allowed. Grows with each claim that finds events. */
  width: number;
}
// A claim stuck longer than this no longer keeps other slots off its lane.
const STUCK_MS = 1000;

/** Timed-out deliveries become retries or dead letters only when maintenance runs. */
export async function runEventWorkers(
  queue: Pick<Queue, 'readyEventLanes' | 'processEvents'>,
  group: string,
  handle: (event: DeliveredEvent, lane: LaneId) => void | PromiseLike<void>,
  options: EventWorkerOptions = {},
): Promise<void> {
  const { pageSize = 128, burst = 8, scheduled = false, max = 16, idleMs = 25, maxIdleMs = idleMs } = options;
  if (typeof handle !== 'function') throw new TypeError('Expected an event handler');
  if (!Number.isInteger(burst) || burst < 1 || burst > 1024) throw new RangeError('Expected burst of 1..1024');
  let page: EventLanePage = { lanes: [], next: null };
  // Indexes into page.lanes: each open lane once, then the slots that may share one.
  let turns: number[] = [];
  let cursor = 0, open = 0, scanned = 0;
  let singlePage = false;
  // Whether a claim found events since the current pass over the pages began.
  let progress = false;
  let idle = idleMs, idleUntil = 0;
  let loading: Promise<void> | undefined;
  const loads = new Map<LaneId, LaneLoad>();
  const active: (Turn | undefined)[] = [];

  async function scan(stopped: () => boolean) {
    let whole = false, again: boolean;
    do {
      const first = page.next === null;
      if (first) {
        whole = true;
        progress = false;
      }
      const free = new Map<LaneId, number>();
      const now = performance.now();
      for (const [lane, load] of loads) if (now - load.since < STUCK_MS) free.set(lane, load.width - load.claims);
      page = await queue.readyEventLanes(group, { scheduled, after: page.next ?? 0n, limit: pageSize });
      singlePage = whole && page.next === null;
      const lanes = page.lanes;
      if (singlePage && loads.size) {
        const listed = new Set(lanes);
        for (const [lane, load] of loads) if (!load.claims && !listed.has(lane)) loads.delete(lane);
      }
      // A claim in flight may be taking the very events that make its lane look ready.
      const room = lanes.map(lane => free.get(lane) ?? loads.get(lane)?.width ?? 1);
      turns = [];
      for (let depth = 0; depth === 0 || (singlePage && turns.length < max); depth++) {
        const before = turns.length;
        for (let i = 0; i < lanes.length; i++) if (room[i] > depth) turns.push(i);
        if (depth === 0) open = turns.length;
        if (turns.length === before) break;
      }
      // An empty page says nothing about the others, and an empty last one nothing about lanes passed earlier.
      again = page.next !== null || (!first && !lanes.length && progress);
    } while (!turns.length && again && !stopped());
    cursor = 0;
    scanned = performance.now();
    if (!page.lanes.length) pause();
  }

  function pause() {
    idleUntil = scanned + idle;
    idle = Math.min(maxIdleMs, idle * 2);
  }

  /** Whether the last pass listed lanes, but no claim found an event there: all expired or locked by others. */
  function fruitless() {
    if (progress || page.next !== null || !page.lanes.length) return false;
    const now = performance.now();
    for (const load of loads.values()) if (load.claims && now - load.since < STUCK_MS) return false;
    return true;
  }

  function begin(lane: LaneId): LaneLoad {
    let load = loads.get(lane);
    if (!load) loads.set(lane, load = { claims: 0, since: 0, width: 1 });
    load.claims++;
    load.since = performance.now();
    return load;
  }

  /** Counts the claim at once, so no other slot takes the pass for fruitless before it starts. */
  async function take(stopped: () => boolean): Promise<Turn | undefined> {
    for (;;) {
      if (cursor < open || (cursor < turns.length && performance.now() - scanned < idleMs)) {
        const index = turns[cursor++];
        // SQL bounds weights to 1..1000; treat anything else as 1 so turns always end.
        const weight = page.weights?.[index];
        const lane = page.lanes[index];
        return { lane, load: begin(lane), left: burst * (Number.isInteger(weight) && weight! > 1 ? weight! : 1) };
      }
      if (!loading && fruitless()) {
        page = { lanes: [], next: null };
        turns = [];
        cursor = open = 0;
        pause();
      }
      if (performance.now() < idleUntil) return;
      // Coalesce concurrent scans; peers may take every turn meanwhile.
      loading ??= scan(stopped).finally(() => { loading = undefined; });
      await loading;
      if (stopped() || (cursor >= turns.length && page.next === null)) return;
    }
  }

  return runPool(async (slot, pool) => {
    let turn = active[slot];
    if (turn) turn = { ...turn, load: begin(turn.lane) };
    else if (!(turn = await take(pool.stopped))) return 0;
    active[slot] = undefined;
    const { lane, load } = turn;
    let claimed = false, more = true;
    const settle = (count: number, rest: boolean) => {
      if (claimed) return;
      claimed = true;
      more = rest;
      load.claims--;
      if (!count) {
        load.width = 1;
        turns.length = Math.min(turns.length, open);
      } else {
        progress = true;
        idle = idleMs;
        if (singlePage && load.width < max) load.width++;
        if (rest) {
          idleUntil = 0;
          pool.wake();
        }
      }
      if (load.width === 1 && !load.claims && loads.get(lane) === load) loads.delete(lane);
    };
    try {
      const n = await queue.processEvents(lane, group, event => {
        // A wrapped queue may drop onClaim.
        settle(1, true);
        return handle(event, lane);
      }, { ...options, [onClaim]: settle } as ClaimOptions);
      settle(n, n > 0);
      if (n && more && --turn.left > 0) active[slot] = turn;
      return n;
    } finally {
      settle(0, false);
    }
  }, options, max, () => {
    const left = idleUntil - performance.now();
    return left > 0 ? left : idleMs;
  });
}
