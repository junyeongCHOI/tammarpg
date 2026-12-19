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
	// Limit defaults to 64; Concurrency defaults to one handler at a time.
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
	return q.process(ctx, ctx, lane, group, handle, options)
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

func (q *Queue) process(claimCtx, ctx context.Context, lane int64, group string, handle Handler, options ProcessOptions) (int, error) {
	events, err := q.ConsumeEvents(claimCtx, lane, group, options.Limit, options.ClaimOptions)
	n := len(events)
	if n == 0 || err != nil {
		return 0, err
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
	return n, errors.Join(errs...)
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
}

type LaneHandler func(context.Context, int64, DeliveredEvent) error

// turnWeight reads a lane's weight from a discovery page. Weights stay nil
// while every ready lane has the default weight 1. Burst (at most 1024) times
// an int16 weight cannot overflow an int.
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
	pool.Max, pool.IdleWait = options.MaxWorkers, options.IdleWait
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

	// Slots share one discovery page. Once a page is assigned, even a slow
	// active lane cannot delay discovery by a slot that has finished its work.
	var discovery sync.Mutex
	var lanes []int64
	var weights []int16
	var after int64
	var cursor, turns int
	var idleUntil time.Time
	takeLane := func(control context.Context) (int64, int, bool, error) {
		discovery.Lock()
		defer discovery.Unlock()
		for cursor == turns && control.Err() == nil {
			if time.Now().Before(idleUntil) {
				return 0, 0, false, nil
			}
			page, err := q.ReadyEventLanes(control, group, options.Scheduled, after, options.PageSize)
			if err != nil {
				return 0, 0, false, err
			}
			lanes, weights, cursor, turns = page.Lanes, page.Weights, 0, len(page.Lanes)
			if page.Next != nil {
				after = *page.Next
				continue
			}
			if turns == 0 {
				idleUntil = time.Now().Add(options.IdleWait)
			} else if after == 0 {
				// Claims use SKIP LOCKED. A short complete scan can keep
				// the worker pool busy even when only one lane has work.
				turns = max(turns, options.MaxWorkers)
			}
			after = 0
		}
		if control.Err() != nil {
			return 0, 0, false, nil
		}
		index := cursor % len(lanes)
		cursor++
		return lanes[index], turnWeight(weights, index), true, nil
	}

	type slot struct {
		lane      int64
		remaining int
	}
	slots := make([]slot, options.MaxWorkers)
	return runPool(control, options.MaxWorkers, func(claim context.Context, id int) (int, error) {
		state := &slots[id]
		if state.remaining == 0 {
			lane, weight, ready, err := takeLane(claim)
			if !ready || err != nil {
				return 0, err
			}
			state.lane, state.remaining = lane, options.Burst*weight
		}
		n, err := q.process(claim, active, state.lane, group, func(ctx context.Context, event DeliveredEvent) error {
			return handle(ctx, state.lane, event)
		}, options.ProcessOptions)
		state.remaining--
		if n < options.Limit {
			state.remaining = 0
		}
		return n, err
	}, pool)
}
