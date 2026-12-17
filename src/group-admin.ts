import { consumerArgs, consumerName, eventFilters, type ConsumerGroupOptions } from './events.js';
import { groupKey, groupRate, groupState, rateParams } from './groups.js';
import type { GroupHibernation, GroupInfo, GroupKey, GroupMaintenance, GroupPhase, GroupState, LanePhase } from './groups.js';
import { laneParam, readLane, type LaneId, type LanePage } from './lane.js';

type QueryRows = <T extends unknown[]>(name: string, text: string, values: unknown[]) => Promise<T[]>;

/** Group operations use the queue's regular connection pool. */
export class GroupAdmin {
  constructor(private readonly rows: QueryRows) {}

  async createGroup(key: GroupKey, capacity: number | bigint | null, windowSeconds: number): Promise<void> {
    await this.rows('tammarpg_create_group', 'SELECT tammarpg.create_group($1,$2,$3)',
      groupRate(key, capacity, windowSeconds));
  }

  async setGroupRate(key: GroupKey, capacity: number | bigint | null, windowSeconds: number): Promise<void> {
    await this.rows('tammarpg_set_group_rate', 'SELECT tammarpg.set_group_rate($1,$2,$3)',
      groupRate(key, capacity, windowSeconds));
  }

  async configureGroupScale(key: GroupKey, quantum: number): Promise<void> {
    if (!Number.isInteger(quantum) || quantum < 0 || quantum > 65536) {
      throw new RangeError('Expected a group quantum of 0..65536 whole messages');
    }
    await this.rows('tammarpg_configure_group_scale', 'SELECT tammarpg.configure_group_scale($1,$2)',
      [groupKey(key), quantum]);
  }

  async setGroupState(key: GroupKey, state: GroupState): Promise<void> {
    await this.rows('tammarpg_set_group_state', 'SELECT tammarpg.set_group_state($1,$2)', [groupKey(key), groupState(state)]);
  }

  async pauseGroup(key: GroupKey): Promise<void> {
    await this.rows('tammarpg_pause_group', 'SELECT tammarpg.pause_group($1)', [groupKey(key)]);
  }

  async resumeGroup(key: GroupKey): Promise<void> {
    await this.rows('tammarpg_resume_group', 'SELECT tammarpg.resume_group($1)', [groupKey(key)]);
  }

  async setGroupHibernation(key: GroupKey, afterSeconds: number | null): Promise<void> {
    if (afterSeconds !== null && (!Number.isInteger(afterSeconds) || afterSeconds < 0 || afterSeconds > 2147483647)) {
      throw new RangeError('Expected a hibernation delay of 0..2147483647 whole seconds or null');
    }
    await this.rows('tammarpg_set_group_hibernation', 'SELECT tammarpg.set_group_hibernation($1,$2::interval)',
      [groupKey(key), afterSeconds === null ? null : afterSeconds + ' seconds']);
  }

  async groupHibernation(key: GroupKey): Promise<GroupHibernation | null> {
    const [row] = await this.rows<[GroupKey, GroupState, number | null, Date | null, Date | null,
      GroupPhase, string, string, string]>('tammarpg_group_hibernation',
      'SELECT group_key,state,after_seconds,paused_at,due_at,phase,lanes::text,sleeping::text,pending::text ' +
      'FROM tammarpg.group_hibernation WHERE group_key=$1', [groupKey(key)]);
    return row ? {
      groupKey: row[0], state: row[1], afterSeconds: row[2], pausedAt: row[3], dueAt: row[4], phase: row[5],
      lanes: BigInt(row[6]), sleeping: BigInt(row[7]), pending: BigInt(row[8]),
    } : null;
  }

  async maintainGroups(limit: number): Promise<GroupMaintenance | null> {
    if (!Number.isInteger(limit) || limit < 1 || limit > 10000) {
      throw new RangeError('Expected a maintenance limit of 1..10000 rows');
    }
    const [row] = await this.rows<[string, LanePhase, number]>('tammarpg_maintain_groups',
      'SELECT lane_id::text,phase,changed FROM tammarpg.maintain_groups($1)', [limit]);
    return row ? { laneId: readLane(row[0]), phase: row[1], changed: row[2] } : null;
  }

  async attachGroup(lane: LaneId, key: GroupKey): Promise<void> {
    await this.rows('tammarpg_attach_group', 'SELECT tammarpg.attach_group($1,$2)', [laneParam(lane), groupKey(key)]);
  }

  async detachGroup(lane: LaneId, key: GroupKey): Promise<void> {
    await this.rows('tammarpg_detach_group', 'SELECT tammarpg.detach_group($1,$2)', [laneParam(lane), groupKey(key)]);
  }

  async setLaneGroups(lane: LaneId, keys: readonly GroupKey[]): Promise<void> {
    if (!Array.isArray(keys)) throw new TypeError('Expected an array of group keys');
    await this.rows('tammarpg_set_lane_groups', 'SELECT tammarpg.set_lane_groups($1,$2::text[])',
      [laneParam(lane), Array.from(keys, groupKey)]);
  }

  async groupInfo(key: GroupKey): Promise<GroupInfo | null> {
    const [row] = await this.rows<[GroupKey, GroupState, string | null, number, string, Date | null]>('tammarpg_group_info',
      'SELECT group_key,state,capacity::text,window_seconds,used::text,hold_until FROM tammarpg.group_info WHERE group_key=$1',
      [groupKey(key)]);
    return row ? { groupKey: row[0], state: row[1], capacity: row[2] === null ? null : BigInt(row[2]),
      windowSeconds: row[3], used: BigInt(row[4]), holdUntil: row[5] } : null;
  }

  async laneGroups(lane: LaneId): Promise<GroupKey[]> {
    const rows = await this.rows<[GroupKey]>('tammarpg_lane_groups',
      'SELECT group_key FROM tammarpg.group_members WHERE lane_id=$1 ORDER BY group_key', [laneParam(lane)]);
    return rows.map(([key]) => key);
  }

  async groupLanes(key: GroupKey, page?: LanePage): Promise<LaneId[]> {
    const select = 'SELECT g.lane_id::text FROM tammarpg.group_members g WHERE g.group_key=$1';
    const order = ' ORDER BY g.lane_id';
    if (page !== undefined && (!Number.isInteger(page?.limit) || page.limit < 1 || page.limit > 10000)) {
      throw new RangeError('Expected a page limit of 1..10000 lanes');
    }
    const start = page?.after;
    const rows = page === undefined
      ? await this.rows<[string]>('tammarpg_group_lanes', select + order, [groupKey(key)])
      : start === undefined
        ? await this.rows<[string]>('tammarpg_group_first', select + order + ' LIMIT $2', [groupKey(key), page.limit])
        : await this.rows<[string]>('tammarpg_group_after', select + ' AND g.lane_id>$2' + order + ' LIMIT $3',
            [groupKey(key), laneParam(start), page.limit]);
    return rows.map(([lane]) => readLane(lane));
  }

  async createConsumerGroup(lane: LaneId, group: string, options: ConsumerGroupOptions): Promise<bigint> {
    const [[id]] = await this.rows<[string]>('tammarpg_create_consumer_group',
      'SELECT tammarpg.create_consumer_group($1,$2,$3::text[],$4,$5,$6,$7,$8,$9,$10)::text',
      consumerArgs(lane, group, options));
    return BigInt(id);
  }

  async setConsumerFilters(lane: LaneId, group: string, filters: readonly string[]): Promise<void> {
    await this.rows('tammarpg_set_consumer_filters', 'SELECT tammarpg.set_consumer_filters($1,$2,$3::text[])',
      [laneParam(lane), consumerName(group), eventFilters(filters)]);
  }

  async setConsumerRate(lane: LaneId, group: string, capacity: number | bigint | null,
                        windowSeconds: number): Promise<void> {
    await this.rows('tammarpg_set_consumer_rate', 'SELECT tammarpg.set_consumer_rate($1,$2,$3,$4)',
      [laneParam(lane), consumerName(group), ...rateParams(capacity, windowSeconds)]);
  }

  async pauseConsumerGroup(lane: LaneId, group: string): Promise<void> {
    await this.rows('tammarpg_pause_consumer_group', 'SELECT tammarpg.pause_consumer_group($1,$2)',
      [laneParam(lane), consumerName(group)]);
  }

  async resumeConsumerGroup(lane: LaneId, group: string): Promise<void> {
    await this.rows('tammarpg_resume_consumer_group', 'SELECT tammarpg.resume_consumer_group($1,$2)',
      [laneParam(lane), consumerName(group)]);
  }
}
