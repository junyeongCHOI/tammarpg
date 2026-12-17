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
		count, err := q.AckEvents(ctx, lane, group, success)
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
	ProcessOptions
	// MaxWorkers defaults to 16 concurrent batches.
	MaxWorkers int
	// PageSize defaults to 128 subscriptions per discovery query.
	PageSize int
	// Burst defaults to eight consecutive batches per lane.
	Burst int
	// IdleWait defaults to 25 milliseconds between scans with no claims.
	IdleWait time.Duration
}

type LaneHandler func(context.Context, int64, DeliveredEvent) error

// RunEventWorkers processes ready lanes until ctx is done or a batch fails.
// Cancellation and batch errors stop new claims and let active batches settle.
func (q *Queue) RunEventWorkers(ctx context.Context, group string, handle LaneHandler, options WorkerOptions) error {
	if handle == nil {
		return errors.New("event handler is required")
	}
	if err := options.ProcessOptions.defaults(); err != nil {
		return err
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
	if options.IdleWait == 0 {
		options.IdleWait = 25 * time.Millisecond
	}
	if options.MaxWorkers < 1 || options.MaxWorkers > 256 || options.Burst < 1 || options.Burst > 1024 || options.IdleWait < 0 {
		return errors.New("worker count must be 1..256, burst 1..1024 and idle wait nonnegative")
	}
	if err := limit(options.PageSize); err != nil {
		return fmt.Errorf("discovery page size: %w", err)
	}

	control, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	active := context.WithoutCancel(ctx)

	// Slots share one discovery page. Once a page is assigned, even a slow
	// active lane cannot delay discovery by a slot that has finished its work.
	var discovery sync.Mutex
	var lanes []int64
	var after int64
	var cursor, turns int
	var idleUntil time.Time
	takeLane := func() (int64, bool, error) {
		discovery.Lock()
		defer discovery.Unlock()
		for cursor == turns && control.Err() == nil {
			if time.Now().Before(idleUntil) {
				return 0, false, nil
			}
			page, err := q.ReadyEventLanes(control, group, options.Scheduled, after, options.PageSize)
			if err != nil {
				return 0, false, err
			}
			lanes, cursor, turns = page.Lanes, 0, len(page.Lanes)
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
			return 0, false, nil
		}
		lane := lanes[cursor%len(lanes)]
		cursor++
		return lane, true, nil
	}

	var workers sync.WaitGroup
	for range options.MaxWorkers {
		workers.Go(func() {
			for control.Err() == nil {
				lane, ready, err := takeLane()
				if err != nil {
					stop(err)
					return
				}
				worked := false
				if ready {
					for i := 0; i < options.Burst && control.Err() == nil; i++ {
						n, err := q.process(control, active, lane, group, func(ctx context.Context, event DeliveredEvent) error {
							return handle(ctx, lane, event)
						}, options.ProcessOptions)
						if err != nil {
							stop(err)
							return
						}
						worked = worked || n > 0
						if n < options.Limit {
							break
						}
					}
				}
				if !worked && control.Err() == nil {
					timer := time.NewTimer(options.IdleWait)
					select {
					case <-timer.C:
					case <-control.Done():
						timer.Stop()
					}
				}
			}
		})
	}
	workers.Wait()
	return context.Cause(control)
}
