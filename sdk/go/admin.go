package tammarpg

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// ConsumerGroupOptions controls one lane's subscription. Nil filters subscribe
// to "*". An empty slice disables matching new events. Nil retry timings use
// one second and five minutes respectively.
type ConsumerGroupOptions struct {
	Filters    []string
	AckTimeout time.Duration
	// MaxRetries is 0..100 or UnlimitedRetries.
	MaxRetries    int
	RetryDelay    *time.Duration
	RetryMax      *time.Duration
	Required      bool
	Capacity      *int64
	WindowSeconds int32
}

// UnlimitedRetries retries an event until it succeeds, expires or is canceled.
const UnlimitedRetries = -1

func (options ConsumerGroupOptions) maxRetries() *int {
	if options.MaxRetries == UnlimitedRetries {
		return nil
	}
	return &options.MaxRetries
}

// CreateConsumerGroup registers a group, or adopts the provisional group and
// the deliveries that publishers reserved for this name as required.
func (q *Queue) CreateConsumerGroup(ctx context.Context, lane int64, group string, options ConsumerGroupOptions) (int64, error) {
	if err := checkConsumerName(group); err != nil {
		return 0, err
	}
	filters, ack, delay, ceiling := options.policy()
	var id int64
	err := q.pool.QueryRow(ctx, "SELECT tammarpg.create_consumer_group($1,$2,$3,$4,$5,$6,$7,$8,$9,make_interval(secs=>$10::integer))",
		lane, group, filters, ack, options.maxRetries(), delay, ceiling,
		options.Required, options.Capacity, rateWindow(options.WindowSeconds)).Scan(&id)
	return id, err
}

func (options ConsumerGroupOptions) policy() (filters []string, ack, delay, ceiling pgtype.Interval) {
	filters = options.Filters
	if filters == nil {
		filters = []string{"*"}
	}
	timeout := options.AckTimeout
	if timeout == 0 {
		timeout = 15 * time.Minute
	}
	retry, most := time.Second, 5*time.Minute
	if options.RetryDelay != nil {
		retry = *options.RetryDelay
	}
	if options.RetryMax != nil {
		most = *options.RetryMax
	}
	return filters, interval(timeout), interval(retry), interval(most)
}

func (q *Queue) SetConsumerFilters(ctx context.Context, lane int64, group string, filters []string) error {
	if filters == nil {
		filters = []string{}
	}
	return q.exec(ctx, "SELECT tammarpg.set_consumer_filters($1,$2,$3)", lane, group, filters)
}

func (q *Queue) SetConsumerRate(ctx context.Context, lane int64, group string, capacity *int64, windowSeconds int32) error {
	return q.exec(ctx, "SELECT tammarpg.set_consumer_rate($1,$2,$3,make_interval(secs=>$4::integer))",
		lane, group, capacity, rateWindow(windowSeconds))
}

func (q *Queue) PauseConsumerGroup(ctx context.Context, lane int64, group string) error {
	return q.exec(ctx, "SELECT tammarpg.pause_consumer_group($1,$2)", lane, group)
}

func (q *Queue) ResumeConsumerGroup(ctx context.Context, lane int64, group string) error {
	return q.exec(ctx, "SELECT tammarpg.resume_consumer_group($1,$2)", lane, group)
}

func (q *Queue) CreateGroup(ctx context.Context, key string, capacity *int64, windowSeconds int32) error {
	return q.exec(ctx, "SELECT tammarpg.create_group($1,$2,make_interval(secs=>$3::integer))", key, capacity, rateWindow(windowSeconds))
}

func (q *Queue) SetGroupRate(ctx context.Context, key string, capacity *int64, windowSeconds int32) error {
	return q.exec(ctx, "SELECT tammarpg.set_group_rate($1,$2,make_interval(secs=>$3::integer))", key, capacity, rateWindow(windowSeconds))
}

func (q *Queue) AttachGroup(ctx context.Context, lane int64, key string) error {
	return q.exec(ctx, "SELECT tammarpg.attach_group($1,$2)", lane, key)
}

func (q *Queue) DetachGroup(ctx context.Context, lane int64, key string) error {
	return q.exec(ctx, "SELECT tammarpg.detach_group($1,$2)", lane, key)
}

func (q *Queue) SetLaneGroups(ctx context.Context, lane int64, keys []string) error {
	if keys == nil {
		keys = []string{}
	}
	return q.exec(ctx, "SELECT tammarpg.set_lane_groups($1,$2)", lane, keys)
}

func (q *Queue) SetGroupState(ctx context.Context, key, state string) error {
	return q.exec(ctx, "SELECT tammarpg.set_group_state($1,$2)", key, state)
}

func (q *Queue) PauseGroup(ctx context.Context, key string) error {
	return q.exec(ctx, "SELECT tammarpg.pause_group($1)", key)
}

func (q *Queue) ResumeGroup(ctx context.Context, key string) error {
	return q.exec(ctx, "SELECT tammarpg.resume_group($1)", key)
}

// MaintainConsumerEvents runs one bounded database-wide maintenance step. It
// returns the rows changed, or 0 when nothing is due or another session is
// already running maintenance.
func (q *Queue) MaintainConsumerEvents(ctx context.Context, max int) (int, error) {
	var changed int
	var id, mask *int64
	var wire []byte
	err := q.pool.QueryRow(ctx, "SELECT * FROM tammarpg.maintain_event_frames($1)", max).Scan(&changed, &id, &mask, &wire)
	if code := sqlState(err); code == "42883" || code == "42501" {
		return q.count(ctx, "SELECT tammarpg.maintain_consumer_events($1)", max)
	}
	if err != nil || id == nil {
		return changed, err
	}
	next, err := compactFrame(wire, *mask)
	if err != nil {
		return changed, err
	}
	saved, err := q.count(ctx, "SELECT tammarpg.compact_event_frame($1,$2,$3)", *id, *mask, next)
	if changed == 0 {
		changed = saved
	}
	return changed, err
}

func rateWindow(seconds int32) int32 {
	if seconds == 0 {
		return 1
	}
	return seconds
}

// GroupInfo describes a rate policy shared by all attached lanes.
type GroupInfo struct {
	Key           string
	State         string
	Capacity      *int64
	WindowSeconds int32
	Used          int64
	HoldUntil     *time.Time
}

func (q *Queue) GroupInfo(ctx context.Context, key string) (*GroupInfo, error) {
	var group GroupInfo
	err := q.pool.QueryRow(ctx, `SELECT group_key,state,capacity,window_seconds,used,hold_until
		FROM tammarpg.group_info WHERE group_key=$1`, key).
		Scan(&group.Key, &group.State, &group.Capacity, &group.WindowSeconds, &group.Used, &group.HoldUntil)
	return optionalRow(&group, err)
}

func (q *Queue) LaneGroups(ctx context.Context, lane int64) ([]string, error) {
	rows, err := q.pool.Query(ctx, "SELECT group_key FROM tammarpg.group_members WHERE lane_id=$1 ORDER BY group_key", lane)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// GroupLanes lists attached lanes in ascending ID order. Nil after starts at
// the first lane. A zero max reads all remaining lanes.
func (q *Queue) GroupLanes(ctx context.Context, key string, after *int64, max int) ([]int64, error) {
	var pageSize *int
	if max != 0 {
		pageSize = &max
	}
	rows, err := q.pool.Query(ctx, `SELECT lane_id FROM tammarpg.group_members
		WHERE group_key=$1 AND ($2::bigint IS NULL OR lane_id>$2) ORDER BY lane_id LIMIT $3::bigint`, key, after, pageSize)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

func (q *Queue) ConfigureGroupScale(ctx context.Context, key string, quantum int) error {
	return q.exec(ctx, "SELECT tammarpg.configure_group_scale($1,$2)", key, quantum)
}

// SetGroupHibernation sets a pause delay in seconds. Nil disables hibernation.
func (q *Queue) SetGroupHibernation(ctx context.Context, key string, afterSeconds *int32) error {
	return q.exec(ctx, "SELECT tammarpg.set_group_hibernation($1,make_interval(secs=>$2::integer))", key, afterSeconds)
}

type GroupHibernation struct {
	Key          string
	State        string
	AfterSeconds *int32
	PausedAt     *time.Time
	DueAt        *time.Time
	Phase        string
	Lanes        int64
	Sleeping     int64
	Pending      int64
}

func (q *Queue) GroupHibernation(ctx context.Context, key string) (*GroupHibernation, error) {
	var h GroupHibernation
	err := q.pool.QueryRow(ctx, `SELECT group_key,state,after_seconds,paused_at,due_at,phase,lanes,sleeping,pending
		FROM tammarpg.group_hibernation WHERE group_key=$1`, key).
		Scan(&h.Key, &h.State, &h.AfterSeconds, &h.PausedAt, &h.DueAt, &h.Phase, &h.Lanes, &h.Sleeping, &h.Pending)
	return optionalRow(&h, err)
}

type GroupMaintenance struct {
	LaneID  int64
	Phase   string
	Changed int
}

func (q *Queue) MaintainGroups(ctx context.Context, max int) (*GroupMaintenance, error) {
	var step GroupMaintenance
	err := q.pool.QueryRow(ctx, "SELECT * FROM tammarpg.maintain_groups($1)", max).
		Scan(&step.LaneID, &step.Phase, &step.Changed)
	return optionalRow(&step, err)
}

func optionalRow[T any](value *T, err error) (*T, error) {
	if err == nil {
		return value, nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return nil, err
}
