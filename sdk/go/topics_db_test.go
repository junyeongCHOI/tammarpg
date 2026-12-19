package tammarpg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Database tests run against TAMMARPG_TOPICS_DATABASE, a database name, with
// the other connection settings taken from the PG* environment variables.
func testPoolConfig(t *testing.T) *pgxpool.Config {
	t.Helper()
	name := os.Getenv("TAMMARPG_TOPICS_DATABASE")
	if name == "" {
		t.Skip("set TAMMARPG_TOPICS_DATABASE to a database with the tammarpg schema installed")
	}
	config, err := pgxpool.ParseConfig("")
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.Database = name
	return config
}

func openQueue(t *testing.T, config *pgxpool.Config, options Options) *Queue {
	t.Helper()
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	q, err := NewWithOptions(pool, options)
	if err != nil {
		pool.Close()
		t.Fatal(err)
	}
	t.Cleanup(q.Close)
	return q
}

func openTestQueue(t *testing.T, options Options) *Queue {
	t.Helper()
	return openQueue(t, testPoolConfig(t), options)
}

func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

func tag() string { return fmt.Sprintf("%08x", rand.Uint32()) }

func testLane(t *testing.T, ctx context.Context, q *Queue) int64 {
	t.Helper()
	lane := rand.Int64N(1<<40) + 1
	if err := q.CreateLane(ctx, lane); err != nil {
		t.Fatal(err)
	}
	return lane
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func maintain(t *testing.T, ctx context.Context, q *Queue) {
	t.Helper()
	for range 50 {
		n, err := q.MaintainConsumerEvents(ctx, 5000)
		check(t, err)
		if n == 0 {
			return
		}
	}
}

func drain(t *testing.T, ctx context.Context, q *Queue, lane int64, group string) map[UUID][]byte {
	t.Helper()
	seen := make(map[UUID][]byte)
	for {
		events, err := q.ConsumeEvents(ctx, lane, group, 1000, ClaimOptions{})
		check(t, err)
		if len(events) == 0 {
			return seen
		}
		receipts := make([]UUID, len(events))
		for i, e := range events {
			seen[e.ID] = e.Payload
			receipts[i] = e.Receipt
		}
		for start := 0; start < len(receipts); start += 1000 {
			chunk := receipts[start:min(start+1000, len(receipts))]
			n, err := q.AckEvents(ctx, lane, group, chunk)
			check(t, err)
			if n != len(chunk) {
				t.Fatalf("acknowledged %d of %d", n, len(chunk))
			}
		}
	}
}

func TestRequiredConsumersKeepEventsUntilRegistration(t *testing.T) {
	for _, mode := range []struct {
		name string
		mode CompressionMode
	}{{"decode-only", DecodeOnly}, {"individual", Individual}, {"pack", Pack}} {
		t.Run(mode.name, func(t *testing.T) {
			config := testPoolConfig(t)
			compression := CompressionOptions{Mode: mode.mode}
			q := openQueue(t, config, Options{Compression: compression})
			auto := openQueue(t, config, Options{Compression: compression, AutoBatch: &AutoBatchOptions{}})
			ctx := testContext(t)
			lane := testLane(t, ctx, q)
			b, c := "b"+tag(), "c"+tag()
			_, err := q.CreateConsumerGroup(ctx, lane, b, ConsumerGroupOptions{Filters: []string{"job.*"}})
			check(t, err)
			required := MustRequiredConsumers(b, c)

			want := make(map[UUID][]byte)
			publishOne := func(q *Queue, e Event) {
				added, err := q.PublishEvent(ctx, lane, e, 0)
				if err != nil || !added {
					t.Errorf("publish %s: %v, %v", e.ID, added, err)
				}
			}
			single := Event{ID: NewUUIDv7(), Type: "job.a", Payload: []byte("single"), Required: required}
			// Compressible payloads take the encoded statements when the codec compresses.
			large := Event{ID: NewUUIDv7(), Type: "job.a", Payload: bytes.Repeat([]byte("z"), 4096), Required: required}
			publishOne(q, single)
			publishOne(q, large)
			batch := eventsOf(100, func(i int) string {
				if i%3 != 0 {
					return "job.a"
				}
				return "other.x"
			}, func(i int) []byte {
				if i%10 == 0 {
					return bytes.Repeat([]byte{byte(i)}, 2048)
				}
				return tiny(i)
			}, required)
			n, err := q.PublishEvents(ctx, lane, batch, 0)
			if err != nil || n != 100 {
				t.Fatalf("batch published %d: %v", n, err)
			}
			// Homogeneous batches share frames in pack mode.
			framed := eventsOf(128, sameType, func(i int) []byte { return bytes.Repeat([]byte{byte(i)}, 512) }, required)
			n, err = q.PublishEvents(ctx, lane, framed, 0)
			if err != nil || n != 128 {
				t.Fatalf("framed batch published %d: %v", n, err)
			}
			// Concurrent singles go through the batcher and its frames. The
			// same names in another order are the same set.
			burst := eventsOf(128, sameType, func(i int) []byte { return bytes.Repeat([]byte{byte(i)}, 512) },
				MustRequiredConsumers(c, b))
			var wg sync.WaitGroup
			for _, e := range burst {
				wg.Go(func() { publishOne(auto, e) })
			}
			wg.Wait()
			for _, e := range slices.Concat([]Event{single, large}, batch, framed, burst) {
				want[e.ID] = e.Payload
			}
			if t.Failed() {
				t.FailNow()
			}
			_, err = q.PublishEvents(ctx, lane, []Event{
				{ID: NewUUIDv7(), Type: "job.a", Payload: []byte("x"), Required: MustRequiredConsumers(b)},
				{ID: NewUUIDv7(), Type: "job.a", Payload: []byte("y")},
			}, 0)
			if !errors.Is(err, errMixedRequired) {
				t.Fatalf("mixed sets returned %v", err)
			}

			// A provisional group keeps its deliveries but cannot claim them.
			pending, err := q.ConsumeEvents(ctx, lane, c, 10, ClaimOptions{})
			if err != nil || len(pending) != 0 {
				t.Fatalf("provisional group claimed %d: %v", len(pending), err)
			}
			if err := q.ResumeConsumerGroup(ctx, lane, c); sqlState(err) != "55000" {
				t.Fatalf("resuming a provisional group returned %v", err)
			}

			if got := drain(t, ctx, q, lane, b); len(got) != len(want) {
				t.Fatalf("registered group received %d of %d", len(got), len(want))
			}
			maintain(t, ctx, q)

			_, err = q.CreateConsumerGroup(ctx, lane, c, ConsumerGroupOptions{Filters: []string{}})
			check(t, err)
			late := drain(t, ctx, q, lane, c)
			if len(late) != len(want) {
				t.Fatalf("adopted group received %d of %d", len(late), len(want))
			}
			for id, payload := range want {
				if !bytes.Equal(late[id], payload) {
					t.Fatalf("event %s payload %q, want %q", id, late[id], payload)
				}
			}
			maintain(t, ctx, q)
			var open, frames, inFrames int
			check(t, q.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE payload IS NOT NULL),
				(SELECT count(*) FROM tammarpg.shared_frame f WHERE f.frame_id IN
					(SELECT pack_id FROM tammarpg.shared_event WHERE lane_id=$1 AND frame_index IS NOT NULL)),
				count(*) FILTER (WHERE frame_index IS NOT NULL)
				FROM tammarpg.shared_event WHERE lane_id=$1`, lane).Scan(&open, &frames, &inFrames))
			if open != 0 || frames != 0 {
				t.Fatalf("%d payloads and %d frames still held after both groups acknowledged", open, frames)
			}
			// Frame statements carried the required set too.
			if mode.mode == Pack && inFrames < len(framed) || mode.mode != Pack && inFrames != 0 {
				t.Fatalf("%d framed events", inFrames)
			}
			t.Logf("%d framed events", inFrames)
		})
	}
}

// The required parameter is a text[] literal sent as text. Every pgx query
// mode and the pipeline must deliver the names exactly. The modes that infer
// types from Go values cannot encode []UUID, so they publish singles only.
func TestRequiredConsumerNamesSurviveEveryQueryMode(t *testing.T) {
	config := testPoolConfig(t)
	odd := []string{"NULL", "a,b", "{x}", `q"x`, `b\s`, `t\`, "한 글", `"`}
	for _, mode := range []struct {
		name        string
		exec        pgx.QueryExecMode
		pipe, batch bool
	}{
		{"cache statement", pgx.QueryExecModeCacheStatement, false, true},
		{"pipeline", pgx.QueryExecModeCacheStatement, true, true},
		{"cache describe", pgx.QueryExecModeCacheDescribe, false, true},
		{"describe exec", pgx.QueryExecModeDescribeExec, false, true},
		{"exec", pgx.QueryExecModeExec, false, false},
		{"simple protocol", pgx.QueryExecModeSimpleProtocol, false, false},
	} {
		t.Run(mode.name, func(t *testing.T) {
			c := config.Copy()
			c.ConnConfig.DefaultQueryExecMode = mode.exec
			options := Options{Compression: CompressionOptions{Mode: DecodeOnly}}
			if mode.pipe {
				options.PipelineDepth, options.PipelineConnections = 2, 1
			}
			q := openQueue(t, c, options)
			ctx := testContext(t)
			lane := testLane(t, ctx, q)
			names := make([]string, len(odd))
			for i, name := range odd {
				names[i] = name + tag()
			}
			required := MustRequiredConsumers(names...)
			_, err := q.PublishEvent(ctx, lane, Event{ID: NewUUIDv7(), Type: "e", Required: required}, 0)
			check(t, err)
			events := 1
			if mode.batch {
				n, err := q.PublishEvents(ctx, lane, eventsOf(2, sameType, tiny, required), 0)
				if err != nil || n != 2 {
					t.Fatalf("published %d: %v", n, err)
				}
				events += n
			}
			var got []string
			check(t, q.pool.QueryRow(ctx, `SELECT array_agg(group_name ORDER BY group_name COLLATE "C")
				FROM tammarpg.consumer_group WHERE lane_id=$1 AND provisional`, lane).Scan(&got))
			if !slices.Equal(got, required.Names()) {
				t.Fatalf("provisional groups %q, want %q", got, required.Names())
			}
			var deliveries int
			check(t, q.pool.QueryRow(ctx, `SELECT count(*) FROM tammarpg.consumer_delivery d
				JOIN tammarpg.consumer_group g USING (group_id) WHERE g.lane_id=$1`, lane).Scan(&deliveries))
			if deliveries != events*len(names) {
				t.Fatalf("%d deliveries, want %d", deliveries, events*len(names))
			}
		})
	}
}

func TestTopicSubscriptionsLimitsHoldsWeightsAndDrops(t *testing.T) {
	q := openTestQueue(t, Options{})
	ctx := testContext(t)
	root := "t" + tag()
	sink, paid := "sink"+tag(), "paid"+tag()
	topic := func(path string) int64 {
		t.Helper()
		lane, err := q.Topic(ctx, path)
		check(t, err)
		return lane
	}
	kr := topic(root + ":kr:paid")
	if kr < 4503599627370496 || topic(root+":kr:paid") != kr {
		t.Fatalf("topic lane %d", kr)
	}
	var us, refund int64
	var wg sync.WaitGroup
	wg.Go(func() { us = topic(root + ":us:paid") })
	wg.Go(func() { refund = topic(root + ":kr:refund") })
	wg.Wait()
	subscribe := func(group string, patterns []string, options ConsumerGroupOptions, want int) {
		t.Helper()
		n, err := q.CreateSubscription(ctx, group, patterns, options)
		if err != nil || n != want {
			t.Fatalf("subscription %s matched %d, want %d: %v", group, n, want, err)
		}
	}
	subscribe(sink, []string{root + ":**"}, ConsumerGroupOptions{}, 3)
	subscribe(paid, []string{root + ":*:paid"}, ConsumerGroupOptions{MaxRetries: 2}, 2)
	subscribe(paid, []string{root + ":*:paid"}, ConsumerGroupOptions{MaxRetries: 2}, 0)
	if _, err := q.CreateSubscription(ctx, paid, []string{root + ":**"}, ConsumerGroupOptions{}); err == nil ||
		!strings.Contains(err.Error(), "another definition") {
		t.Fatalf("redefinition returned %v", err)
	}
	jp := topic(root + ":jp:paid")
	page, err := q.TopicLanes(ctx, root, TopicPage{})
	check(t, err)
	var paths []string
	for _, topic := range page {
		paths = append(paths, strings.TrimPrefix(topic.Path, root+":"))
	}
	if !slices.Equal(paths, []string{"jp:paid", "kr:paid", "kr:refund", "us:paid"}) || page[0].Lane != jp {
		t.Fatalf("topics %q", paths)
	}
	page, err = q.TopicLanes(ctx, root, TopicPage{After: root + ":kr:paid", Limit: 1})
	check(t, err)
	if len(page) != 1 || page[0].Lane != refund {
		t.Fatalf("second page %v", page)
	}

	check(t, q.SetTopicLimit(ctx, root, 5, 60, 0))
	check(t, q.SetTopicLimit(ctx, root+":kr", 2, 60, 0))
	publish := func(lane int64) {
		t.Helper()
		n, err := q.PublishEvents(ctx, lane, eventsOf(10, func(int) string { return "e" },
			func(int) []byte { return []byte("x") }, RequiredConsumers{}), 0)
		if err != nil || n != 10 {
			t.Fatalf("published %d: %v", n, err)
		}
	}
	claim := func(lane int64, group string, max, want int) {
		t.Helper()
		events, err := q.ConsumeEvents(ctx, lane, group, max, ClaimOptions{})
		if err != nil || len(events) != want {
			t.Fatalf("%s claimed %d, want %d: %v", group, len(events), want, err)
		}
	}
	for _, lane := range []int64{kr, us, jp} {
		publish(lane)
	}
	claim(kr, sink, 10, 2)
	claim(us, sink, 10, 3)
	claim(jp, sink, 10, 0)
	check(t, q.ClearTopicLimit(ctx, root))
	check(t, q.ClearTopicLimit(ctx, root+":kr"))

	check(t, q.PauseConsumerGroup(ctx, us, paid))
	check(t, q.PauseTopic(ctx, root, paid))
	later := topic(root + ":cn:paid")
	publish(later)
	claim(later, paid, 10, 0)
	claim(later, sink, 10, 10)
	check(t, q.ResumeTopic(ctx, root, paid))
	claim(later, paid, 10, 10)
	// Resuming the topic leaves the group's own pause in place.
	claim(us, paid, 10, 0)
	check(t, q.ResumeConsumerGroup(ctx, us, paid))
	claim(us, paid, 1, 1)

	lanes, err := q.ReadyEventLanes(ctx, sink, false, 0, 1000)
	check(t, err)
	if lanes.Weights != nil || !slices.Contains(lanes.Lanes, kr) {
		t.Fatalf("unweighted page %+v", lanes)
	}
	check(t, q.SetTopicWeight(ctx, root+":kr", 4))
	lanes, err = q.ReadyEventLanes(ctx, sink, false, 0, 1000)
	check(t, err)
	if at := slices.Index(lanes.Lanes, kr); at < 0 || len(lanes.Weights) != len(lanes.Lanes) || lanes.Weights[at] != 4 {
		t.Fatalf("weighted page %+v", lanes)
	}
	check(t, q.SetTopicWeight(ctx, root+":kr", 0))
	if err := q.SetTopicWeight(ctx, root, 1001); err == nil {
		t.Fatal("accepted weight 1001")
	}

	dropped, err := q.DropTopicEvents(ctx, root, DropEventsOptions{Group: sink, BatchSize: 3})
	if err != nil || dropped != 8+7+10 {
		t.Fatalf("dropped %d for one group: %v", dropped, err)
	}
	dropped, err = q.DropTopicEvents(ctx, root, DropEventsOptions{Types: []string{"e"}})
	if err != nil || dropped != 10+9+10 {
		t.Fatalf("dropped %d by type: %v", dropped, err)
	}
	if dropped, err = q.DropEvents(ctx, kr, DropEventsOptions{}); err != nil || dropped != 0 {
		t.Fatalf("dropped %d again: %v", dropped, err)
	}
	check(t, q.DropConsumerGroup(ctx, kr, sink, 0))
	// The group is gone. Claims report an unknown group, as for any lane.
	if _, err := q.ConsumeEvents(ctx, kr, sink, 10, ClaimOptions{}); sqlState(err) != "P0002" {
		t.Fatalf("claim from a dropped group returned %v", err)
	}
	for _, want := range []bool{true, false} {
		if found, err := q.DropSubscription(ctx, sink); err != nil || found != want {
			t.Fatalf("drop subscription returned %v, %v", found, err)
		}
	}
}

func TestDropEventsByLaneTypeAndBatch(t *testing.T) {
	q := openTestQueue(t, Options{})
	ctx := testContext(t)
	lane := testLane(t, ctx, q)
	group, other := "g"+tag(), "o"+tag()
	for _, name := range []string{group, other} {
		_, err := q.CreateConsumerGroup(ctx, lane, name, ConsumerGroupOptions{})
		check(t, err)
	}
	for _, kind := range []string{"job.a", "job.b", "mail"} {
		events := eventsOf(5, func(int) string { return kind }, tiny, RequiredConsumers{})
		// Single events keep one delivery row each, so a batch size splits them.
		for _, e := range events {
			_, err := q.PublishEvent(ctx, lane, e, 0)
			check(t, err)
		}
	}
	for _, step := range []struct {
		options DropEventsOptions
		want    int
	}{
		{DropEventsOptions{Group: group, Types: []string{}}, 0},
		{DropEventsOptions{Group: group, Types: []string{"job.*"}, BatchSize: 3}, 10},
		{DropEventsOptions{Types: []string{"mail"}, BatchSize: 1}, 10},
		{DropEventsOptions{}, 10},
	} {
		if n, err := q.DropEvents(ctx, lane, step.options); err != nil || n != step.want {
			t.Fatalf("%+v dropped %d, want %d: %v", step.options, n, step.want, err)
		}
	}
	if _, err := q.DropEvents(ctx, lane, DropEventsOptions{Types: []string{"bad type"}}); err == nil {
		t.Fatal("accepted an invalid type filter")
	}
	// Each loop ends with the caller's context.
	done, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := q.DropEvents(done, lane, DropEventsOptions{BatchSize: 1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled drop returned %v", err)
	}
	if _, err := q.DropTopicEvents(done, "", DropEventsOptions{BatchSize: 1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled topic drop returned %v", err)
	}
	if err := q.DropConsumerGroup(done, lane, group, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled group drop returned %v", err)
	}
}

func TestWeightedLanesTakeProportionallyLongerTurns(t *testing.T) {
	q := openTestQueue(t, Options{})
	ctx := testContext(t)
	group := "w" + tag()
	heavy, light := testLane(t, ctx, q), testLane(t, ctx, q)
	for _, lane := range []int64{heavy, light} {
		_, err := q.CreateConsumerGroup(ctx, lane, group, ConsumerGroupOptions{})
		check(t, err)
		n, err := q.PublishEvents(ctx, lane, eventsOf(400, func(int) string { return "e" },
			func(int) []byte { return make([]byte, 8) }, RequiredConsumers{}), 0)
		if err != nil || n != 400 {
			t.Fatalf("published %d: %v", n, err)
		}
	}
	check(t, q.SetLaneWeight(ctx, heavy, 3))
	if err := q.SetLaneWeight(ctx, heavy, 0); err == nil {
		t.Fatal("accepted weight 0")
	}
	var mu sync.Mutex
	var order []int64
	run, stop := context.WithCancel(ctx)
	defer stop()
	err := q.RunEventWorkers(run, group, func(_ context.Context, lane int64, _ DeliveredEvent) error {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, lane)
		if len(order) == 320 {
			stop()
		}
		return nil
	}, WorkerOptions{MaxWorkers: 1, Burst: 1, ProcessOptions: ProcessOptions{Limit: 20}})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	count := func(lane int64) int {
		n := 0
		for _, l := range order {
			if l == lane {
				n++
			}
		}
		return n
	}
	t.Logf("weight 3 lane handled %d events, weight 1 lane %d", count(heavy), count(light))
	if count(heavy) < 5*count(light)/2 || count(light) == 0 {
		t.Fatalf("heavy lane handled %d events, light lane %d", count(heavy), count(light))
	}
}

// A role that may not call ready_event_turns stands in for a database from
// before tammarpg 1.5. Grants change only the test database.
func TestReadyEventLanesFallsBackWithoutWeights(t *testing.T) {
	config := testPoolConfig(t)
	q := openQueue(t, config, Options{})
	ctx := testContext(t)
	const fn = "tammarpg.ready_event_lanes(text,boolean,bigint,integer)"
	if _, err := q.pool.Exec(ctx, "GRANT USAGE ON SCHEMA tammarpg TO pg_monitor; GRANT EXECUTE ON FUNCTION "+fn+" TO pg_monitor"); err != nil {
		t.Skipf("cannot grant to a non-superuser role: %v", err)
	}
	t.Cleanup(func() {
		_, err := q.pool.Exec(context.Background(), "REVOKE EXECUTE ON FUNCTION "+fn+" FROM pg_monitor; REVOKE USAGE ON SCHEMA tammarpg FROM pg_monitor")
		if err != nil {
			t.Error(err)
		}
	})
	lane := testLane(t, ctx, q)
	group := "l" + tag()
	_, err := q.CreateConsumerGroup(ctx, lane, group, ConsumerGroupOptions{})
	check(t, err)
	_, err = q.PublishEvent(ctx, lane, Event{ID: NewUUIDv7(), Type: "e"}, 0)
	check(t, err)
	check(t, q.SetLaneWeight(ctx, lane, 5))

	legacy := config.Copy()
	legacy.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE pg_monitor")
		return err
	}
	old := openQueue(t, legacy, Options{})
	for range 2 {
		page, err := old.ReadyEventLanes(ctx, group, false, 0, 10)
		check(t, err)
		if !slices.Equal(page.Lanes, []int64{lane}) || page.Weights != nil || page.Next != nil || !old.legacyTurns.Load() {
			t.Fatalf("legacy page %+v", page)
		}
	}
	page, err := q.ReadyEventLanes(ctx, group, false, 0, 10)
	check(t, err)
	if !slices.Equal(page.Lanes, []int64{lane}) || !slices.Equal(page.Weights, []int16{5}) || q.legacyTurns.Load() {
		t.Fatalf("weighted page %+v", page)
	}
}

// Client checks fail fast on what the server rejects. Paths, limit prefixes
// and drop filters match the SQL exactly. Names and patterns follow the other
// SDKs, which also reject Unicode spaces and C1 controls, so there the client
// may only be stricter.
func TestClientChecksAgreeWithSQL(t *testing.T) {
	q := openTestQueue(t, Options{})
	ctx := testContext(t)
	server := func(query string, arg any) bool {
		t.Helper()
		_, err := q.pool.Exec(ctx, query, arg)
		if code := sqlState(err); err != nil && code != "22023" {
			t.Fatalf("%s(%q): %v", query, arg, err)
		}
		return err == nil
	}
	long := func(n int) string { return strings.Repeat("x", n) }
	texts := []string{"a", "a:b:c", "", ":", ":a", "a:", "a::b", "a b", "a\tb", "a*", "*", "**", "a:**", "a\x7f",
		"a\u00a0b", "a\u0085b", "a\u2028b", "\ufeffa", "한:글", "a.b-c_d", `a\b`, "a%b", "a;b", "~^a$", "NULL",
		"job.*", ".*", "job.", "job.**", "*.x", "a..b", " a", "a ", long(128) + ".*", long(126) + ".*", long(128),
		long(129), long(250), long(251), long(1024), long(1025), long(1023) + "é"}
	for _, s := range texts {
		exact := []struct {
			name   string
			client bool
			query  string
		}{
			{"path", checkTopicPath(s, false) == nil, "SELECT tammarpg._topic_path($1)"},
			{"prefix", checkTopicPath(s, true) == nil, "SELECT tammarpg._topic_path($1,true)"},
			{"limit prefix", checkLimitPrefix(s) == nil, "SELECT tammarpg._topic_key($1)"},
		}
		for _, c := range exact {
			if server := server(c.query, s); server != c.client {
				t.Errorf("%s %q: client accepts %v, server %v", c.name, s, c.client, server)
			}
		}
		filters := []string{s}
		if client, server := checkEventFilters(filters) == nil, server("SELECT tammarpg._consumer_filters($1)", filters); client != server {
			t.Errorf("filter %q: client accepts %v, server %v", s, client, server)
		}
		if checkConsumerName(s) == nil && !server("SELECT tammarpg._check_consumer($1,'1 second',0,'0','0',false)", s) {
			t.Errorf("name %q: the server rejects what the client accepts", s)
		}
		if checkTopicPatterns([]string{s}) != nil && !strings.ContainsFunc(s, unicode.IsControl) &&
			server("SELECT tammarpg._topic_pattern($1)", s) {
			t.Errorf("pattern %q: the client rejects what the server accepts", s)
		}
	}
}
