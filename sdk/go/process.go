package tammarpg

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

type ProcessOptions struct {
	ClaimOptions
	// Limit defaults to 64 and Concurrency to 1.
	Limit       int
	Concurrency int
}

type Handler func(context.Context, DeliveredEvent) error

// ProcessEvents claims one batch, acknowledges successes, and reports failures
// to PostgreSQL. It returns the number claimed and any handler or database errors.
func (q *Queue) ProcessEvents(ctx context.Context, lane int64, group string, handle Handler, options ProcessOptions) (int, error) {
	if handle == nil {
		return 0, errors.New("event handler is required")
	}
	if err := options.defaults(); err != nil {
		return 0, err
	}
	if err := q.beginProcess(); err != nil {
		return 0, err
	}
	defer q.processing.Done()
	return q.process(ctx, ctx, lane, group, handle, options, nil)
}

func (options *ProcessOptions) defaults() error {
	if options.Limit == 0 {
		options.Limit = frameMembers
	}
	if options.Concurrency == 0 {
		options.Concurrency = 1
	}
	if err := limit(options.Concurrency); err != nil {
		return fmt.Errorf("handler concurrency: %w", err)
	}
	return limit(options.Limit)
}

// claimed learns the size of the claim before any handler runs, and whether the
// lane may hold more. A pack is claimed whole, so a short one says nothing. Short
// single events usually drain it; if a pack was behind them, the next scan finds it.
func (q *Queue) process(claimCtx, ctx context.Context, lane int64, group string, handle Handler, options ProcessOptions, claimed func(count int, more bool)) (int, error) {
	claim, err := q.claim(claimCtx, lane, group, options.Limit, options.ClaimOptions)
	if claimed != nil {
		claimed(claim.count, claim.pack || claim.count == options.Limit)
	}
	if err == nil {
		err = q.reject(ctx, lane, group, claim)
	}
	events := claim.events
	n := len(events)
	if n == 0 || err != nil {
		return claim.count, err
	}
	results := make([]error, n)
	workers := min(n, options.Concurrency)
	if workers == 1 {
		for i, event := range events {
			results[i] = handle(ctx, event)
		}
	} else {
		var next atomic.Int32
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() {
				for {
					i := int(next.Add(1)) - 1
					if i >= n {
						return
					}
					results[i] = handle(ctx, events[i])
				}
			})
		}
		wg.Wait()
	}
	success := make([]UUID, 0, n)
	var failures map[string][]UUID
	var errs []error
	for i, event := range events {
		if err := results[i]; err != nil {
			if failures == nil {
				failures = make(map[string][]UUID)
			}
			reason := handlerReason(err)
			failures[reason] = append(failures[reason], event.Receipt)
			errs = append(errs, fmt.Errorf("event %s: %w", event.ID, err))
		} else {
			success = append(success, event.Receipt)
		}
	}
	if len(success) != 0 {
		count, err := q.ackEvents(ctx, lane, group, success)
		if err := settlementError("ACK", count, len(success), err); err != nil {
			errs = append(errs, err)
		}
	}
	for reason, receipts := range failures {
		count, err := q.FailEvents(ctx, lane, group, receipts, reason)
		if err := settlementError("failure report", count, len(receipts), err); err != nil {
			errs = append(errs, err)
		}
	}
	return claim.count, errors.Join(errs...)
}

func handlerReason(err error) string {
	reason := strings.TrimSpace(strings.ReplaceAll(strings.ToValidUTF8(err.Error(), ""), "\x00", ""))
	if len(reason) > 2048 {
		end := 2048
		for !utf8.RuneStart(reason[end]) {
			end--
		}
		reason = reason[:end]
	}
	if reason == "" {
		return "Event handler failed"
	}
	return reason
}

type WorkerOptions struct {
	// Pool configures adaptive concurrency. A zero value preserves a fixed width.
	Pool WorkerPoolOptions
	ProcessOptions
	// MaxWorkers defaults to 16 concurrent batches.
	MaxWorkers int
	// PageSize defaults to 128 subscriptions per discovery query.
	PageSize int
	// Burst defaults to eight consecutive batches per lane. A lane takes Burst
	// times its weight (SetLaneWeight, SetTopicWeight) before rotating.
	Burst int
	// IdleWait defaults to 25 milliseconds between scans with no claims.
	IdleWait time.Duration
	// MaxIdleWait lets consecutive empty scans double IdleWait up to this.
	// Defaults to IdleWait, a fixed delay.
	MaxIdleWait time.Duration
	// Sleep stops all queries after a quarter second without events, until the
	// next scheduled time or a notification from PostgreSQL. It holds one
	// connection outside the pool, which must be able to LISTEN, so not one
	// behind a transaction-mode pooler.
	Sleep bool
}

type LaneHandler func(context.Context, int64, DeliveredEvent) error

// laneLoad counts the claims on one lane. Workers join only as fast as claims
// keep finding events.
type laneLoad struct {
	claims, width int
	since         time.Time
}

// A claim stuck longer than this no longer keeps other workers off its lane.
const stuckClaim = time.Second

// laneScan shares one discovery page among the workers, so a slow lane never
// delays a finished worker.
type laneScan struct {
	q       *Queue
	group   string
	options WorkerOptions

	query sync.Mutex // held across the discovery query
	after int64
	scans atomic.Uint64

	mu      sync.Mutex
	lanes   []int64
	weights []int16
	// turns indexes lanes: each open lane once, then the workers that may share one.
	turns              []int
	cursor, open       int
	single             bool
	progress           bool // a claim found events since the current pass over the pages began
	scanned, idleUntil time.Time
	idle               time.Duration
	loads              map[int64]*laneLoad
	dozer              *dozer // nil unless workers may sleep
}

// take returns a lane with a claim already begun on it, or a nil load.
func (s *laneScan) take(ctx context.Context) (lane int64, weight int, load *laneLoad, err error) {
	seen := s.scans.Load()
	s.query.Lock()
	defer s.query.Unlock()
	// A scan that ended while this worker waited also answers for it.
	fresh := s.scans.Load() != seen && s.after == 0
	for ctx.Err() == nil {
		first := s.after == 0
		lane, weight, load, idle := s.next(first)
		if load != nil || idle || fresh {
			return lane, weight, load, nil
		}
		free := s.free(first)
		page, err := s.q.ReadyEventLanes(ctx, s.group, s.options.Scheduled, s.after, s.options.PageSize)
		if err != nil {
			return 0, 0, nil, err
		}
		s.scans.Add(1)
		s.after = 0
		if page.Next != nil {
			s.after = *page.Next
		}
		if !s.fill(page, free, first) {
			break
		}
	}
	return 0, 0, nil, nil
}

func (s *laneScan) next(first bool) (lane int64, weight int, load *laneLoad, idle bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if s.cursor < s.open || s.cursor < len(s.turns) && now.Sub(s.scanned) < s.options.IdleWait {
		index := s.turns[s.cursor]
		s.cursor++
		return s.lanes[index], turnWeight(s.weights, index), s.claim(s.lanes[index], now), false
	}
	if first && s.fruitless(now) {
		s.lanes, s.turns, s.cursor, s.open = nil, s.turns[:0], 0, 0
		s.pause()
	}
	return 0, 0, nil, now.Before(s.idleUntil)
}

// fruitless reports whether the last pass listed lanes, but no claim found an
// event there: all expired or locked by others.
func (s *laneScan) fruitless(now time.Time) bool {
	if s.progress || len(s.lanes) == 0 {
		return false
	}
	for _, load := range s.loads {
		if load.claims > 0 && now.Sub(load.since) < stuckClaim {
			return false
		}
	}
	return true
}

func (s *laneScan) pause() {
	s.idleUntil = s.scanned.Add(s.idle)
	s.idle = min(s.options.MaxIdleWait, 2*s.idle)
	s.tire()
}

// free returns how many more claims each lane can take. It runs before the query
// because a claim in flight may be taking the very events that make its lane ready.
func (s *laneScan) free(first bool) map[int64]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stir()
	s.progress = s.progress && !first
	free, now := make(map[int64]int, len(s.loads)), time.Now()
	for lane, load := range s.loads {
		if now.Sub(load.since) < stuckClaim {
			free[lane] = load.width - load.claims
		}
	}
	return free
}

// fill returns false when no turn is left and the next scan can wait.
func (s *laneScan) fill(page LanePage, free map[int64]int, first bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	last := page.Next == nil
	single := first && last
	room := make([]int, len(page.Lanes))
	listed := make(map[int64]struct{}, len(page.Lanes))
	for i, lane := range page.Lanes {
		listed[lane] = struct{}{}
		if n, ok := free[lane]; ok {
			room[i] = n
		} else if load := s.loads[lane]; load != nil {
			room[i] = load.width
		} else {
			room[i] = 1
		}
	}
	if single {
		for lane, load := range s.loads {
			if _, ok := listed[lane]; !ok && load.claims == 0 {
				delete(s.loads, lane)
			}
		}
	}
	s.lanes, s.weights, s.single, s.cursor, s.turns = page.Lanes, page.Weights, single, 0, s.turns[:0]
	for depth := 0; depth == 0 || single && len(s.turns) < s.options.MaxWorkers; depth++ {
		before := len(s.turns)
		for i, n := range room {
			if n > depth {
				s.turns = append(s.turns, i)
			}
		}
		if depth == 0 {
			s.open = len(s.turns)
		}
		if len(s.turns) == before {
			break
		}
	}
	s.scanned = time.Now()
	if len(page.Lanes) == 0 && last {
		// An empty last page says nothing about the lanes passed earlier.
		if s.progress && !first {
			return true
		}
		s.pause()
	}
	return len(s.turns) != 0 || !last
}

func (s *laneScan) begin(lane int64) *laneLoad {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.claim(lane, time.Now())
}

func (s *laneScan) claim(lane int64, now time.Time) *laneLoad {
	load := s.loads[lane]
	if load == nil {
		load = &laneLoad{width: 1}
		s.loads[lane] = load
	}
	load.claims++
	load.since = now
	return load
}

func (s *laneScan) settle(lane int64, load *laneLoad, count int, more bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	load.claims--
	if count == 0 {
		load.width = 1
		s.turns = s.turns[:min(len(s.turns), s.open)]
	} else {
		s.progress, s.idle = true, s.options.IdleWait
		if s.dozer != nil {
			s.dozer.quiet, s.dozer.retry = time.Time{}, 0
		}
		if s.single && load.width < s.options.MaxWorkers {
			load.width++
		}
	}
	if more {
		s.idleUntil = time.Time{}
	}
	if load.width == 1 && load.claims == 0 && s.loads[lane] == load {
		delete(s.loads, lane)
	}
}

// idleWait is the time until the next scan may run.
func (s *laneScan) idleWait() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if left := time.Until(s.idleUntil); left > 0 {
		return left
	}
	return s.options.IdleWait
}

// Weights is nil when every lane has weight 1. Burst*weight fits in an int.
func turnWeight(weights []int16, index int) int {
	if index < len(weights) {
		return max(int(weights[index]), 1)
	}
	return 1
}

// RunEventWorkers processes ready lanes until ctx is done or a batch fails.
// Cancellation and batch errors stop new claims and let active batches settle.
func (q *Queue) RunEventWorkers(ctx context.Context, group string, handle LaneHandler, options WorkerOptions) error {
	if handle == nil {
		return errors.New("event handler is required")
	}
	if err := options.ProcessOptions.defaults(); err != nil {
		return err
	}
	if options.Pool.Max != 0 {
		options.MaxWorkers = options.Pool.Max
	}
	if options.MaxWorkers == 0 {
		options.MaxWorkers = 16
	}
	if options.PageSize == 0 {
		options.PageSize = 128
	}
	if options.Burst == 0 {
		options.Burst = 8
	}
	if options.Pool.IdleWait != 0 {
		options.IdleWait = options.Pool.IdleWait
	}
	if options.IdleWait == 0 {
		options.IdleWait = 25 * time.Millisecond
	}
	if options.Pool.MaxIdleWait != 0 {
		options.MaxIdleWait = options.Pool.MaxIdleWait
	}
	if options.MaxIdleWait == 0 {
		options.MaxIdleWait = options.IdleWait
	}
	if options.MaxWorkers < 1 || options.MaxWorkers > 256 || options.Burst < 1 || options.Burst > 1024 || options.IdleWait < 0 {
		return errors.New("worker count must be 1..256, burst 1..1024 and idle wait nonnegative")
	}
	if err := limit(options.PageSize); err != nil {
		return fmt.Errorf("discovery page size: %w", err)
	}

	pool := options.Pool
	if pool.ScalingOptions == (ScalingOptions{}) && pool.ReadLoad == nil && pool.OnSample == nil {
		pool.Min = options.MaxWorkers
	}
	pool.Max, pool.IdleWait, pool.MaxIdleWait = options.MaxWorkers, options.IdleWait, options.MaxIdleWait
	if err := q.beginProcess(); err != nil {
		return err
	}
	defer q.processing.Done()
	control, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	go func() {
		select {
		case <-control.Done():
		case <-q.stopping:
			cancel(ErrClosed)
		}
	}()
	active := context.WithoutCancel(ctx)

	scan := &laneScan{q: q, group: group, options: options, loads: make(map[int64]*laneLoad), idle: options.IdleWait}
	type slot struct {
		lane      int64
		remaining int
	}
	slots := make([]slot, options.MaxWorkers)
	wake := &poolWake{signal: make(chan struct{}, 1), idleWait: scan.idleWait}
	if options.Sleep {
		scan.dozer = &dozer{ctx: control, requests: make(chan context.Context, 1)}
		var dozing sync.WaitGroup
		dozing.Go(func() {
			if err := scan.runDozer(wake); err != nil {
				cancel(err)
			}
		})
		defer func() { cancel(nil); dozing.Wait() }()
	}
	return runPool(control, options.MaxWorkers, func(claim context.Context, id int) (int, error) {
		state, more := &slots[id], false
		var load *laneLoad
		if state.remaining == 0 {
			lane, weight, begun, err := scan.take(claim)
			if begun == nil || err != nil {
				return 0, err
			}
			state.lane, state.remaining, load = lane, options.Burst*weight, begun
		} else {
			load = scan.begin(state.lane)
		}
		n, err := q.process(claim, active, state.lane, group, func(ctx context.Context, event DeliveredEvent) error {
			return handle(ctx, state.lane, event)
		}, options.ProcessOptions, func(count int, rest bool) {
			more = rest
			scan.settle(state.lane, load, count, rest)
			if rest {
				wake.all()
			}
		})
		state.remaining--
		if !more {
			state.remaining = 0
		}
		return n, err
	}, pool, wake)
}
