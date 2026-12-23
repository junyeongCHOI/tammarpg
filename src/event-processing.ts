import { eventLimit, type DeliveredEvent } from './events.js';
import type { Claim } from './frames.js';
import type { LaneId } from './lane.js';
import type { ProcessEventsOptions } from './queue-types.js';
import type { Queue } from './queue.js';

/** Hidden processEvents option: receives each claim's size before its handlers run. */
export const onClaim = Symbol('onClaim');

export interface ClaimOptions extends ProcessEventsOptions {
  /** `more` is false when the claim shows that nothing else was ready. */
  readonly [onClaim]?: (count: number, more: boolean) => void;
}

/** Reports the claimed events whose payload cannot be decoded, so that they retry or become dead letters. */
export async function rejectUndecodable(
  queue: Pick<Queue, 'failEvents'>, lane: LaneId, group: string, { events, rejected }: Claim,
): Promise<void> {
  if (!rejected) return;
  try {
    for (const [reason, receipts] of rejected) await queue.failEvents(lane, group, receipts, reason);
  } catch (error) {
    // Their leases end on their own; do not lose the events that can be handled.
    if (!events.length) throw error;
  }
}

export async function processEventBatch(
  queue: Pick<Queue, 'ackEvents' | 'failEvents'>, claim: (limit: number) => Promise<Claim>,
  lane: LaneId, group: string, handler: (event: DeliveredEvent) => void | PromiseLike<void>,
  options: ClaimOptions,
): Promise<number> {
  if (typeof handler !== 'function') throw new TypeError('Expected an event handler');
  const limit = eventLimit(options.limit ?? 64);
  const concurrency = eventLimit(options.concurrency ?? 1);
  let { events, count, first } = await claim(limit);
  // A claim takes one pack (version 8 receipts) even if others wait. A short claim of single events usually
  // drains the lane; if a pack was behind them, the next scan finds it.
  options[onClaim]?.(count, count === limit || first?.[14] === '8');
  if (!events.length) return count;
  const tickets = events.map(e => e.receipt);
  const rejected = new Map<string, string[]>();
  const errors: unknown[] = [];
  let next = 0;
  const work = async () => {
    while (next < events.length) {
      const i = next++;
      try {
        const result = handler(events[i]);
        if (result) await result;
      } catch (cause) {
        const message = typeof cause === 'string' ? cause : cause instanceof Error ? cause.message : '';
        const reason = String(message).slice(0, 512).replaceAll('\0','').trim() || 'Event handler failed';
        let failed = rejected.get(reason);
        if (!failed) rejected.set(reason, failed = []);
        failed.push(tickets[i]);
        tickets[i] = '';
        errors.push(new Error('Handler failed for ' + events[i].eventId, { cause }));
      }
    }
  };
  if (concurrency === 1) await work();
  else await Promise.all(Array.from({ length: Math.min(events.length, concurrency) }, work));
  // Release events while awaiting the DB; only receipts are needed.
  events = [];
  // Preserve delivery order for the compact whole-batch ACK.
  const successes = rejected.size ? tickets.filter(Boolean) : tickets;
  if (successes.length) {
    try {
      if (await queue.ackEvents(lane, group, successes) !== successes.length) {
        throw new Error('One or more event ACKs were rejected');
      }
    } catch (error) { errors.push(error); }
  }
  for (const [reason, receipts] of rejected) {
    try {
      if (await queue.failEvents(lane, group, receipts, reason) !== receipts.length) {
        throw new Error('One or more event failure receipts were rejected');
      }
    } catch (error) { errors.push(error); }
  }
  if (errors.length) throw new AggregateError(errors, 'Consumer group processing failed');
  return count;
}
