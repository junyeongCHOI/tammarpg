import { eventLimit, type DeliveredEvent } from './events.js';
import type { LaneId } from './lane.js';
import type { ProcessEventsOptions } from './queue-types.js';
import type { Queue } from './queue.js';

export async function processEventBatch(
  queue: Pick<Queue, 'consumeEvents' | 'ackEvents' | 'failEvents'>,
  lane: LaneId, group: string, handler: (event: DeliveredEvent) => void | PromiseLike<void>,
  options: ProcessEventsOptions,
): Promise<number> {
  if (typeof handler !== 'function') throw new TypeError('Expected an event handler');
  const limit = eventLimit(options.limit ?? 64);
  const concurrency = eventLimit(options.concurrency ?? 1);
  let events = await queue.consumeEvents(lane, group, limit, options);
  if (!events.length) return 0;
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
  // Only receipts and failure details are needed while the database responds.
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
  return tickets.length;
}
