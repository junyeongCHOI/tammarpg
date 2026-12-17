// Claim-to-ACK deadline. Connection and query timeouts are independent.
export const DEFAULT_ACK_TIMEOUT_MS = 15 * 60_000;
export const DEFAULT_ACK_INTERVAL = DEFAULT_ACK_TIMEOUT_MS + ' ms';

export function shardKey(shard?: number): number | null {
  if (shard === undefined) return null;
  if (!Number.isInteger(shard) || shard < 0 || shard > 15) throw new RangeError('Expected shard 0..15');
  return shard;
}

export function checkPoll(ms: number): void {
  if (!Number.isInteger(ms) || ms < 1 || ms > 1000) throw new RangeError('Expected maxPollMs 1..1000');
}

export function duration(ms: number): string {
  if (!Number.isSafeInteger(ms) || ms < 1) throw new RangeError('Expected positive integer milliseconds');
  return ms + ' ms';
}

export function ttl(ms?: number): string | null {
  return ms === undefined ? null : duration(ms);
}

export function pairs(count: number, other: number): void {
  if (count !== other || count < 1 || count > 10000) throw new RangeError('Expected 1..10000 pairs');
}
