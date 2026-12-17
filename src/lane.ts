/** PostgreSQL BIGINT. Use bigint outside JavaScript's safe integer range. */
export type LaneId = number | bigint;

export interface LanePage {
  /** Exclusive lower bound. Omit for the first page, including INT64_MIN. */
  readonly after?: LaneId;
  /** Maximum IDs returned per page, 1..10000. */
  readonly limit: number;
}

// pg binds both primitive types as their exact decimal text. Leave binary
// payloads and UUID arrays alone, and avoid allocating a Buffer per ID.
export function laneParam(id: LaneId): LaneId {
  if (typeof id === 'bigint'
    ? id < -9223372036854775808n || id > 9223372036854775807n
    : !Number.isSafeInteger(id)) {
    throw new RangeError('Expected a safe integer or signed 64-bit bigint lane ID');
  }
  return id;
}

// Queries cast BIGINT to text so a global pg int8 parser cannot round it.
// Preserve the previous number result for every exactly safe lane ID.
export function readLane(text: string): LaneId {
  const n = Number(text);
  return Number.isSafeInteger(n) ? n : BigInt(text);
}
