import type { LaneId } from './lane.js';

/** Case-sensitive key shared by lanes. No prefix is required. */
export type GroupKey = string;
export type GroupState = 'ACTIVE' | 'PAUSED' | 'DRAINING' | 'STOPPED' | 'CANCELLED';
/** Maintenance operates on physical lanes independently of group access rules. */
export type LanePhase = 'ACTIVE' | 'HIBERNATING' | 'HIBERNATED' | 'RESUMING';
export type GroupPhase = GroupState | LanePhase;

export interface GroupHibernation {
  readonly groupKey: GroupKey;
  readonly state: GroupState;
  /** Seconds after pausing. Null disables hibernation for this group. */
  readonly afterSeconds: number | null;
  readonly pausedAt: Date | null;
  readonly dueAt: Date | null;
  readonly phase: GroupPhase;
  readonly lanes: bigint;
  /** Attached lanes that have finished hibernating. */
  readonly sleeping: bigint;
  /** Attached lanes due for maintenance or in transition. */
  readonly pending: bigint;
}

export interface GroupMaintenance {
  readonly laneId: LaneId;
  readonly phase: LanePhase;
  /** Count of storage rows changed by this step. One block can hold many events. */
  readonly changed: number;
}

export interface GroupInfo {
  readonly groupKey: GroupKey;
  readonly state: GroupState;
  /** Null means unlimited. */
  readonly capacity: bigint | null;
  readonly windowSeconds: number;
  /** SQL quota accounting includes permits reserved by workers. */
  readonly used: bigint;
  /** Earliest possible admission after a change of fixed-window width. */
  readonly holdUntil: Date | null;
}

export function groupKey(key: GroupKey): GroupKey {
  if (typeof key !== 'string' || !key.length || Buffer.byteLength(key) > 256 ||
      key !== key.trim() || /[\p{Cc}\p{Cs}]/u.test(key)) {
    throw new TypeError('Expected a group key of 1..256 UTF-8 bytes without surrounding whitespace or control characters');
  }
  return key;
}

export function groupState(state: GroupState): GroupState {
  if (!['ACTIVE', 'PAUSED', 'DRAINING', 'STOPPED', 'CANCELLED'].includes(state)) {
    throw new TypeError('Invalid group state');
  }
  return state;
}

export function rateParams(capacity: number | bigint | null, seconds: number) {
  if (capacity !== null && (
    (typeof capacity !== 'bigint' && !Number.isSafeInteger(capacity)) ||
    capacity < 1 || capacity > 9223372036854775806n
  )) {
    throw new RangeError('Expected a positive safe integer, bigint up to 9223372036854775806, or null');
  }
  if (!Number.isInteger(seconds) || seconds < 1 || seconds > 2147483647) {
    throw new RangeError('Expected a window of 1..2147483647 whole seconds');
  }
  return [capacity, seconds + ' seconds'];
}

export function groupRate(key: GroupKey, capacity: number | bigint | null, seconds: number) {
  return [groupKey(key), ...rateParams(capacity, seconds)];
}
