import type { ProcessEventsOptions } from './queue-types.js';
import type { Queue } from './queue.js';
import type { DeliveredEvent } from './events.js';
import type { LaneId } from './lane.js';
import { runPool, type WorkerPoolOptions } from './workers.js';

export interface EventLanePage {
  readonly lanes: LaneId[];
  /** Null marks the end of a scan. An intermediate page may have no matches. */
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

/**
 * One shared page and a bounded number of active lanes per process.
 * Each processEvents call independently rechecks policy and claims rows.
 * Run maintenance to turn timed-out deliveries into retries or dead letters.
 */
export async function runEventWorkers(
  queue: Pick<Queue, 'readyEventLanes' | 'processEvents'>,
  group: string,
  handle: (event: DeliveredEvent, lane: LaneId) => void | PromiseLike<void>,
  options: EventWorkerOptions = {},
): Promise<void> {
  const { pageSize = 128, burst = 8, scheduled = false, max = 16 } = options;
  if (typeof handle !== 'function') throw new TypeError('Expected an event handler');
  if (!Number.isInteger(burst) || burst < 1 || burst > 1024) throw new RangeError('Expected burst of 1..1024');
  let page: EventLanePage = { lanes: [], next: null };
  let cursor = 0;
  let singlePage = false;
  let idleUntil = 0;
  let loading: Promise<void> | undefined;
  const active: (LaneId | undefined)[] = [];
  const remaining: number[] = [];

  async function refill(stopped: () => boolean) {
    // An empty intermediate page says nothing about later subscriptions.
    const first = page.next === null;
    do {
      page = await queue.readyEventLanes(group, { scheduled, after: page.next ?? 0n, limit: pageSize });
    } while (!page.lanes.length && page.next !== null && !stopped());
    if (!page.lanes.length) idleUntil = performance.now() + (options.idleMs ?? 25);
    singlePage = first && page.next === null;
    cursor = 0;
  }

  return runPool(async (slot, stopped) => {
    let lane = active[slot];
    if (lane === undefined) {
      while (cursor >= page.lanes.length) {
        if (performance.now() < idleUntil) return 0;
        // Coalesce simultaneous reads. A peer may take the last available
        // lane while this slot waits, in which case advance the shared cursor.
        loading ??= refill(stopped).finally(() => { loading = undefined; });
        await loading;
        if (stopped() || !page.lanes.length) return 0;
        if (singlePage) break;
      }
      // Only share a short page if the entire scan fits. Claims use SKIP LOCKED.
      const index = cursor++ % page.lanes.length;
      lane = page.lanes[index];
      active[slot] = lane;
      // SQL keeps weights in 1..1000. Anything else from a server counts as 1,
      // so a turn always ends.
      const weight = page.weights?.[index];
      remaining[slot] = burst * (Number.isInteger(weight) && weight! > 1 ? weight! : 1);
    }
    const n = await queue.processEvents(lane, group, event => handle(event, lane), options);
    // After a short batch, give other ready lanes a turn.
    if (!n || --remaining[slot] <= 0 || (n < (options.limit ?? 64) && cursor < page.lanes.length)) {
      active[slot] = undefined;
    }
    return n;
  }, options, max);
}
