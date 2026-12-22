package tammarpg

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestWorkersJoinALaneAsItsClaimsFindEvents(t *testing.T) {
	s := &laneScan{options: WorkerOptions{MaxWorkers: 4, IdleWait: time.Hour, MaxIdleWait: 4 * time.Hour}, idle: time.Hour, loads: map[int64]*laneLoad{}}
	turns := func(lanes ...int64) int {
		free := s.free(true)
		s.fill(LanePage{Lanes: lanes}, free, true)
		return len(s.turns)
	}
	if n := turns(1); n != 1 {
		t.Fatalf("a new lane gave %d turns", n)
	}
	first := s.begin(1)
	if n := turns(1); n != 0 {
		t.Fatalf("%d turns beside the first claim", n)
	}
	if n := turns(1, 2); n != 1 || s.lanes[s.turns[0]] != 2 {
		t.Fatalf("%d turns, want lane 2 alone", n)
	}
	s.settle(1, first, 3, true)
	if n := turns(1); n != 2 {
		t.Fatalf("%d turns after one hit", n)
	}
	for range 5 {
		s.settle(1, s.begin(1), 1, true)
	}
	if n := turns(1); n != 4 {
		t.Fatalf("%d turns, want every worker", n)
	}
	s.settle(1, s.begin(1), 0, false)
	if n := turns(1); n != 1 {
		t.Fatalf("%d turns after an empty claim", n)
	}
	stuck := s.begin(1)
	stuck.since = time.Now().Add(-2 * stuckClaim)
	if n := turns(1); n != 1 {
		t.Fatalf("%d turns beside a stuck claim", n)
	}
	s.settle(1, stuck, 0, false)
	// An empty last page starts the next pass at once only after a hit in this one.
	next := int64(9)
	for _, count := range []int{1, 0} {
		s.fill(LanePage{Lanes: []int64{1}, Next: &next}, s.free(true), true)
		s.settle(1, s.begin(1), count, false)
		if again := s.fill(LanePage{}, s.free(false), false); again != (count > 0) {
			t.Fatalf("scan again: %v after a claim of %d", again, count)
		}
	}
	// A lane that lists events nobody can claim backs off like an empty scan.
	for _, lanes := range [][]int64{nil, {1}} {
		s.settle(1, s.begin(1), 1, false)
		for want := time.Hour; want <= 4*time.Hour; want *= 2 {
			s.idleUntil = time.Time{}
			turns(lanes...)
			for _, _, load, _ := s.next(true); load != nil; _, _, load, _ = s.next(true) {
				if s.cursor == len(s.turns) {
					if _, _, _, idle := s.next(true); idle {
						t.Fatal("paused beside a claim about to start")
					}
				}
				s.settle(1, load, 0, false)
			}
			if got := s.idleWait().Round(time.Minute); got != want {
				t.Fatalf("lanes %v: idle for %v, want %v", lanes, got, want)
			}
		}
	}
	if len(s.loads) != 0 {
		t.Fatalf("kept %d idle lanes", len(s.loads))
	}
}

func TestIdleShardsBackOffUntilAHit(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	var polls atomic.Int64
	var hit atomic.Bool
	done := make(chan error, 1)
	go func() {
		done <- RunWorkers(ctx, func(context.Context, int) (int, error) {
			polls.Add(1)
			if hit.CompareAndSwap(true, false) {
				return 1, nil
			}
			return 0, nil
		}, WorkerPoolOptions{ScalingOptions: ScalingOptions{Min: 16}, IdleWait: 10 * time.Millisecond, MaxIdleWait: 160 * time.Millisecond})
	}()
	time.Sleep(800 * time.Millisecond)
	if n := polls.Load(); n > 9*16 {
		t.Errorf("%d polls while idle", n)
	}
	hit.Store(true)
	for hit.Load() {
		time.Sleep(time.Millisecond)
	}
	before := polls.Load()
	time.Sleep(60 * time.Millisecond)
	if n := polls.Load() - before; n < 32 {
		t.Errorf("%d polls after a hit", n)
	}
	stop()
	<-done
	if err := RunWorkers(t.Context(), func(context.Context, int) (int, error) { return 0, nil },
		WorkerPoolOptions{IdleWait: time.Second, MaxIdleWait: time.Millisecond}); err == nil {
		t.Error("accepted a maximum below the idle wait")
	}
}

type claimCounter struct{ claims atomic.Int64 }

func (c *claimCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.Contains(q.SQL, "consume_event") {
		c.claims.Add(1)
	}
	return ctx
}
func (*claimCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestOneEventCostsOneClaimAndABacklogUsesEveryWorker(t *testing.T) {
	config := testPoolConfig(t)
	counter := &claimCounter{}
	config.ConnConfig.Tracer = counter
	config.MaxConns = 20
	q := openQueue(t, config, Options{})
	ctx := testContext(t)
	group, lane := "o"+tag(), testLane(t, ctx, q)
	_, err := q.CreateConsumerGroup(ctx, lane, group, ConsumerGroupOptions{})
	check(t, err)
	if _, ok, err := q.EventWait(ctx, lane, group, false); ok || err != nil {
		t.Fatalf("an empty lane has a wait: %v", err)
	}
	var mu sync.Mutex
	var running, peak, handled int
	var slow atomic.Bool
	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- q.RunEventWorkers(run, group, func(context.Context, int64, DeliveredEvent) error {
			mu.Lock()
			running++
			peak = max(peak, running)
			mu.Unlock()
			if slow.Load() {
				time.Sleep(50 * time.Millisecond)
			}
			mu.Lock()
			running--
			handled++
			mu.Unlock()
			return nil
		}, WorkerOptions{MaxWorkers: 8, ProcessOptions: ProcessOptions{Limit: 2}})
	}()
	wait := func(n int) {
		t.Helper()
		for {
			mu.Lock()
			got := handled
			mu.Unlock()
			if got == n {
				return
			}
			if ctx.Err() != nil {
				t.Fatalf("handled %d of %d", got, n)
			}
			time.Sleep(time.Millisecond)
		}
	}
	publish := func() {
		t.Helper()
		_, err := q.PublishEvent(ctx, lane, Event{ID: NewUUIDv7(), Type: "e", Payload: []byte("x")}, 0)
		check(t, err)
	}
	for i := 1; i <= 10; i++ {
		publish()
		wait(i)
		time.Sleep(30 * time.Millisecond)
	}
	// Eight workers used to claim every event eight times over.
	if n := counter.claims.Load(); n > 15 {
		t.Errorf("%d claims for 10 events", n)
	}
	slow.Store(true)
	for range 64 {
		publish()
	}
	wait(74)
	if peak != 8 {
		t.Errorf("a backlog used %d of 8 workers", peak)
	}
	stop()
	<-done
}
