package tammarpg

import (
	"context"
	"errors"
	"maps"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// TopicLane is one topic and the lane that carries its events.
type TopicLane struct {
	Lane int64
	Path string
}

// TopicPage reads topics in path order. After is an exclusive lower bound, a
// path from a previous page. Empty starts at the first topic. Limit is
// 1..10000 and defaults to 1000.
type TopicPage struct {
	After string
	Limit int
}

// DropEventsOptions selects queued and dead-lettered events to discard.
// Events a worker holds are never dropped.
type DropEventsOptions struct {
	// Group drops for one consumer group. Empty drops for every group.
	Group string
	// Types uses consumer filter syntax: exact, prefix.* or *. Nil drops every
	// type. An empty slice matches no type.
	Types []string
	// BatchSize bounds the rows each statement changes, 1..50000. Zero uses 5000.
	BatchSize int
}

const (
	topicCacheLimit = 65536
	// Paths may be 1 KiB each. The budget keeps a full cache near 6 MiB.
	topicCacheBytes     = 4 << 20
	maxTopicBytes       = 1024
	maxLimitPrefixBytes = 250
	defaultDropBatch    = 5000
)

var (
	errTopicPath   = errors.New(`expected a topic path of nonempty ":"-separated segments without "*", spaces or controls, 1..1024 UTF-8 bytes`)
	errEventFilter = errors.New("expected event filters of *, an event type or a type prefix ending in .*")
)

// The SQL check excludes [:space:] and [:cntrl:] under the C collation:
// bytes 0x00-0x20 and 0x7f, and U+0080..U+009F, which PostgreSQL's regex
// counts as controls in every collation. Other UTF-8 is allowed.
func checkTopicPath(path string, root bool) error {
	if root && path == "" {
		return nil
	}
	if len(path) == 0 || len(path) > maxTopicBytes {
		return errTopicPath
	}
	segment := false
	for i := 0; i < len(path); i++ {
		switch c := path[i]; {
		case c == ':':
			if !segment {
				return errTopicPath
			}
			segment = false
		case c <= ' ' || c == 0x7f || c == '*':
			return errTopicPath
		case c == 0xc2 && i+1 < len(path) && path[i+1] < 0xa0:
			// U+0080..U+009F, or invalid UTF-8 below.
			return errTopicPath
		default:
			segment = true
		}
	}
	if !segment || !utf8.ValidString(path) {
		return errTopicPath
	}
	return nil
}

// A limit's quota key is "topic:" and the prefix, at most 256 bytes.
func checkLimitPrefix(prefix string) error {
	if len(prefix) > maxLimitPrefixBytes {
		return errors.New("expected a limited topic prefix of at most 250 bytes")
	}
	return checkTopicPath(prefix, true)
}

func checkTopicPatterns(patterns []string) error {
	if len(patterns) < 1 || len(patterns) > 64 {
		return errors.New("expected 1..64 topic patterns")
	}
	for _, pattern := range patterns {
		if len(pattern) < 1 || len(pattern) > maxTopicBytes || !utf8.ValidString(pattern) ||
			strings.ContainsFunc(pattern, unicode.IsControl) {
			return errors.New("expected a topic pattern of 1..1024 UTF-8 bytes without control characters")
		}
	}
	return nil
}

func checkEventFilters(filters []string) error {
	if len(filters) > 256 {
		return errors.New("expected 0..256 event filters")
	}
	for _, filter := range filters {
		if filter != "*" && (len(filter) > 128 || checkEventType(strings.TrimSuffix(filter, ".*")) != nil) {
			return errEventFilter
		}
	}
	return nil
}

func checkWeight(weight int) error {
	if weight < 1 || weight > 1000 {
		return errors.New("expected a weight of 1..1000")
	}
	return nil
}

func dropBatch(size int) (int, error) {
	if size == 0 {
		return defaultDropBatch, nil
	}
	if size < 1 || size > 50000 {
		return 0, errors.New("expected a batch size of 1..50000")
	}
	return size, nil
}

// An empty name stands for every consumer group.
func optionalConsumer(name string) (pgtype.Text, error) {
	if name == "" {
		return pgtype.Text{}, nil
	}
	return pgtype.Text{String: name, Valid: true}, checkConsumerName(name)
}

// topicCache maps paths to lanes for the life of a Queue. A topic's lane never
// changes, so entries need no invalidation. Hits read an immutable map without
// a lock or a write to shared memory. Paths loaded since that map was built
// wait in dirty until as many lookups have taken the lock as the cache holds,
// so each rebuild is paid for by the slow lookups it ends. Misses for one path
// share a single query.
type topicCache struct {
	read    atomic.Pointer[map[string]int64]
	mu      sync.Mutex
	dirty   map[string]int64
	misses  int
	bytes   int // Path bytes held by read and dirty.
	loading map[string]*topicLoad
}

type topicLoad struct {
	done chan struct{}
	lane int64
	err  error
	// The leader's context ended, or its query panicked, so a waiter with
	// time left asks again.
	abandoned bool
}

// Topic returns the lane of a ':'-separated topic path, creating the topic on
// first use with every matching subscription and inherited rule. The result
// is cached per Queue. Publish to the lane with the usual event methods.
func (q *Queue) Topic(ctx context.Context, path string) (int64, error) {
	if lane, ok := q.topics.snapshot()[path]; ok {
		return lane, nil
	}
	return q.topics.load(ctx, path, q.ensureTopic)
}

func (q *Queue) ensureTopic(ctx context.Context, path string) (int64, error) {
	var lane int64
	err := q.pool.QueryRow(ctx, "SELECT tammarpg.ensure_topic($1)", path).Scan(&lane)
	return lane, err
}

func (c *topicCache) snapshot() map[string]int64 {
	if read := c.read.Load(); read != nil {
		return *read
	}
	return nil
}

func (c *topicCache) load(ctx context.Context, path string, ensure func(context.Context, string) (int64, error)) (int64, error) {
	if err := checkTopicPath(path, false); err != nil {
		return 0, err
	}
	for {
		c.mu.Lock()
		if lane, ok := c.lookupLocked(path); ok {
			c.mu.Unlock()
			return lane, nil
		}
		load := c.loading[path]
		if load == nil {
			load = &topicLoad{done: make(chan struct{})}
			if c.loading == nil {
				c.loading = make(map[string]*topicLoad)
			}
			c.loading[path] = load
			c.mu.Unlock()
			return c.lead(ctx, path, load, ensure)
		}
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-load.done:
		}
		if !load.abandoned {
			return load.lane, load.err
		}
	}
}

// Caller holds mu.
func (c *topicCache) lookupLocked(path string) (int64, bool) {
	read := c.snapshot()
	lane, ok := read[path]
	if !ok {
		lane, ok = c.dirty[path]
	}
	c.misses++
	if len(c.dirty) != 0 && c.misses >= len(read)+len(c.dirty) {
		merged := make(map[string]int64, len(read)+len(c.dirty))
		maps.Copy(merged, read)
		maps.Copy(merged, c.dirty)
		c.read.Store(&merged)
		c.dirty, c.misses = nil, 0
	}
	return lane, ok
}

func (c *topicCache) lead(ctx context.Context, path string, load *topicLoad, ensure func(context.Context, string) (int64, error)) (int64, error) {
	var lane int64
	var err error
	settled := false
	// Runs even if ensure panics, so the path never stays marked as loading.
	defer func() {
		c.mu.Lock()
		delete(c.loading, path)
		switch {
		case !settled:
			load.abandoned = true
		case err != nil:
			load.err, load.abandoned = err, ctx.Err() != nil
		default:
			if len(c.snapshot())+len(c.dirty) >= topicCacheLimit || c.bytes+len(path) > topicCacheBytes {
				c.read.Store(nil)
				c.dirty, c.misses, c.bytes = nil, 0, 0
			}
			if c.dirty == nil {
				c.dirty = make(map[string]int64)
			}
			// Do not retain a caller's larger backing string.
			c.dirty[strings.Clone(path)] = lane
			c.bytes += len(path)
			load.lane = lane
		}
		c.mu.Unlock()
		close(load.done)
	}()
	lane, err = ensure(ctx, path)
	settled = true
	if err != nil {
		return 0, err
	}
	return lane, nil
}

// TopicLanes lists topics at or below prefix in path order. An empty prefix
// lists every topic.
func (q *Queue) TopicLanes(ctx context.Context, prefix string, page TopicPage) ([]TopicLane, error) {
	if err := checkTopicPath(prefix, true); err != nil {
		return nil, err
	}
	var after pgtype.Text
	if page.After != "" {
		if err := checkTopicPath(page.After, false); err != nil {
			return nil, err
		}
		after = pgtype.Text{String: page.After, Valid: true}
	}
	limit := page.Limit
	if limit == 0 {
		limit = 1000
	}
	if limit < 1 || limit > 10000 {
		return nil, errors.New("expected a page limit of 1..10000")
	}
	rows, err := q.pool.Query(ctx, "SELECT lane_id,path FROM tammarpg.topic_lanes($1,$2,$3)", prefix, after, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (TopicLane, error) {
		var topic TopicLane
		err := row.Scan(&topic.Lane, &topic.Path)
		return topic, err
	})
}

// CreateSubscription subscribes one consumer name to every topic its patterns
// match, now and later, with the same options as CreateConsumerGroup. In a
// glob, '*' is one segment, '**' any number, and '*' inside a segment matches
// within it. A pattern starting with '~' is a regular expression. It returns
// the number of existing topics newly subscribed. Replaying the same
// definition subscribes nothing new.
func (q *Queue) CreateSubscription(ctx context.Context, group string, patterns []string, options ConsumerGroupOptions) (int, error) {
	if err := checkConsumerName(group); err != nil {
		return 0, err
	}
	if err := checkTopicPatterns(patterns); err != nil {
		return 0, err
	}
	filters, ack, delay, ceiling := options.policy()
	var count int
	err := q.pool.QueryRow(ctx, "SELECT tammarpg.create_subscription($1,$2,$3,$4,$5,$6,$7,$8,$9,make_interval(secs=>$10::integer))",
		group, patterns, filters, ack, options.MaxRetries, delay, ceiling,
		options.Required, options.Capacity, rateWindow(options.WindowSeconds)).Scan(&count)
	return count, err
}

// DropSubscription stops matching new topics and reports whether the
// subscription existed. Existing consumer groups stay; DropConsumerGroup
// removes them per lane.
func (q *Queue) DropSubscription(ctx context.Context, group string) (bool, error) {
	if err := checkConsumerName(group); err != nil {
		return false, err
	}
	return q.boolean(ctx, "SELECT tammarpg.drop_subscription($1)", group)
}

// SetTopicLimit caps claims per window across every topic and consumer at or
// below prefix. Nested limits all apply. A zero window uses one second. A
// nonzero quantum, 1..65536, spreads the counter over prepaid shards so a busy
// prefix does not serialize its claims.
func (q *Queue) SetTopicLimit(ctx context.Context, prefix string, capacity int64, windowSeconds int32, quantum int) error {
	if err := checkLimitPrefix(prefix); err != nil {
		return err
	}
	if capacity < 1 || capacity == math.MaxInt64 {
		return errors.New("expected a capacity of 1..9223372036854775806; ClearTopicLimit removes a limit")
	}
	if quantum < 0 || quantum > 65536 {
		return errors.New("expected a quantum of 1..65536, or zero for none")
	}
	return q.exec(ctx, "SELECT tammarpg.set_topic_limit($1,$2,make_interval(secs=>$3::integer),$4)",
		prefix, capacity, rateWindow(windowSeconds), pgtype.Int4{Int32: int32(quantum), Valid: quantum != 0})
}

func (q *Queue) ClearTopicLimit(ctx context.Context, prefix string) error {
	if err := checkLimitPrefix(prefix); err != nil {
		return err
	}
	return q.exec(ctx, "SELECT tammarpg.clear_topic_limit($1)", prefix)
}

// PauseTopic holds one consumer group, or every group when group is empty, on
// each topic at or below prefix, including topics and groups created later.
// Publishing continues.
func (q *Queue) PauseTopic(ctx context.Context, prefix, group string) error {
	return q.topicHold(ctx, "SELECT tammarpg.pause_topic($1,$2)", prefix, group)
}

// ResumeTopic removes a hold set on this exact prefix. An empty group removes
// every hold set there. Holds set on other prefixes still apply.
func (q *Queue) ResumeTopic(ctx context.Context, prefix, group string) error {
	return q.topicHold(ctx, "SELECT tammarpg.resume_topic($1,$2)", prefix, group)
}

func (q *Queue) topicHold(ctx context.Context, sql, prefix, group string) error {
	if err := checkTopicPath(prefix, true); err != nil {
		return err
	}
	name, err := optionalConsumer(group)
	if err != nil {
		return err
	}
	return q.exec(ctx, sql, prefix, name)
}

// SetTopicWeight sets the batches per worker turn, 1..1000, relative to other
// ready lanes, for every topic at or below prefix. The nearest weighted prefix
// wins. Zero removes this prefix's weight.
func (q *Queue) SetTopicWeight(ctx context.Context, prefix string, weight int) error {
	if err := checkTopicPath(prefix, true); err != nil {
		return err
	}
	if weight != 0 {
		if err := checkWeight(weight); err != nil {
			return err
		}
	}
	return q.exec(ctx, "SELECT tammarpg.set_topic_weight($1,$2)",
		prefix, pgtype.Int4{Int32: int32(weight), Valid: weight != 0})
}

// SetLaneWeight sets one lane's batches per worker turn, 1..1000. The default is 1.
func (q *Queue) SetLaneWeight(ctx context.Context, lane int64, weight int) error {
	if err := checkWeight(weight); err != nil {
		return err
	}
	return q.exec(ctx, "SELECT tammarpg.set_lane_weight($1,$2)", lane, weight)
}

func dropArgs(options DropEventsOptions) (pgtype.Text, []string, int, error) {
	group, err := optionalConsumer(options.Group)
	if err != nil {
		return group, nil, 0, err
	}
	if err := checkEventFilters(options.Types); err != nil {
		return group, nil, 0, err
	}
	size, err := dropBatch(options.BatchSize)
	return group, options.Types, size, err
}

// DropEvents discards queued and dead-lettered events on one lane in bounded
// statements and returns the number dropped.
func (q *Queue) DropEvents(ctx context.Context, lane int64, options DropEventsOptions) (int, error) {
	group, types, size, err := dropArgs(options)
	if err != nil {
		return 0, err
	}
	total := 0
	// A short statement means every group was scanned to the end.
	for {
		n, err := q.count(ctx, "SELECT tammarpg.drop_events($1,$2,$3,$4)", lane, group, types, size)
		total += n
		if err != nil || n < size {
			return total, err
		}
	}
}

// DropTopicEvents is DropEvents for every topic at or below prefix. An empty
// prefix covers every topic.
func (q *Queue) DropTopicEvents(ctx context.Context, prefix string, options DropEventsOptions) (int, error) {
	if err := checkTopicPath(prefix, true); err != nil {
		return 0, err
	}
	group, types, size, err := dropArgs(options)
	if err != nil {
		return 0, err
	}
	total := 0
	next := pgtype.Int8{Valid: true}
	for next.Valid {
		var n int
		if err := q.pool.QueryRow(ctx, "SELECT dropped,next_group FROM tammarpg.drop_topic_events($1,$2,$3,$4,$5)",
			prefix, group, types, size, next.Int64).Scan(&n, &next); err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

// DropConsumerGroup removes a consumer group and everything still queued for
// it in bounded statements. A zero batch size uses 5000. The last statement
// waits for claims in progress, then discards what remains, held events
// included.
func (q *Queue) DropConsumerGroup(ctx context.Context, lane int64, group string, batchSize int) error {
	if err := checkConsumerName(group); err != nil {
		return err
	}
	size, err := dropBatch(batchSize)
	if err != nil {
		return err
	}
	for {
		done, err := q.boolean(ctx, "SELECT tammarpg.drop_consumer_group($1,$2,$3)", lane, group, size)
		if err != nil || done {
			return err
		}
	}
}
