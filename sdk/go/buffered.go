package tammarpg

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

type BufferedOptions struct {
	MaxItems, MaxPending, MaxPendingBytes int
	MaxWait, TTL, Timeout                 time.Duration
}

// BufferedLane groups producers on one lane and allows one Process call at a time.
type BufferedLane struct {
	b                    *batcher
	lane                 int64
	at                   *time.Time
	ttl, timeout         time.Duration
	mu                   sync.Mutex
	active, closed       chan struct{}
	processErr, closeErr error
}

func (q *Queue) Buffered(lane int64, o BufferedOptions) (*BufferedLane, error) {
	return q.buffered(lane, nil, o)
}

// BufferedAt uses at for sends. Process claims any due buffered job on this lane.
func (q *Queue) BufferedAt(lane int64, at time.Time, o BufferedOptions) (*BufferedLane, error) {
	return q.buffered(lane, &at, o)
}

func (q *Queue) buffered(lane int64, at *time.Time, o BufferedOptions) (*BufferedLane, error) {
	if err := checkTTL(o.TTL); err != nil {
		return nil, err
	}
	if o.Timeout < 0 {
		return nil, errors.New("negative receipt timeout")
	}
	if o.MaxItems == 0 {
		o.MaxItems = 256
	}
	if o.MaxPending == 0 {
		o.MaxPending = 4 * o.MaxItems
	}
	b, err := newBatcher(q, AutoBatchOptions{MaxItems: o.MaxItems, MaxBytes: maxBind, MaxWait: o.MaxWait, MaxPending: o.MaxPending, MaxPendingBytes: o.MaxPendingBytes})
	if err != nil {
		return nil, err
	}
	l := &BufferedLane{b: b, lane: lane, at: at, ttl: o.TTL, timeout: o.Timeout}
	q.mu.Lock()
	defer q.mu.Unlock()
	select {
	case <-q.stopping:
		return nil, ErrClosed
	default:
	}
	if q.lanes == nil {
		q.lanes = make(map[*BufferedLane]struct{})
	}
	q.lanes[l] = struct{}{}
	return l, nil
}

func (l *BufferedLane) Enqueue(ctx context.Context, id UUID, payload []byte) (bool, error) {
	if err := l.b.q.codec.CheckSize(payload); err != nil {
		return false, err
	}
	return l.b.push(ctx, bufferedSend, l.lane, l.ttl, Event{ID: id, Payload: payload, ScheduledAt: l.at}, "")
}

func (l *BufferedLane) Flush(ctx context.Context) error { return l.b.submit(nil, false).wait(ctx) }

func (l *BufferedLane) Close(ctx context.Context) error {
	l.startClose()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-l.closed:
		return l.closeErr
	}
}

func (l *BufferedLane) startClose() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed != nil {
		return
	}
	l.closed = make(chan struct{})
	pending := l.b.submit(nil, true)
	if l.active == nil && len(pending) == 0 {
		l.detach()
		return
	}
	go func(active chan struct{}) {
		l.closeErr = pending.wait(context.Background())
		if active != nil {
			<-active
			l.closeErr = errors.Join(l.closeErr, l.processErr)
		}
		l.detach()
	}(l.active)
}

func (l *BufferedLane) detach() {
	q := l.b.q
	q.mu.Lock()
	delete(q.lanes, l)
	q.mu.Unlock()
	close(l.closed)
}

// Process settles the whole range on success, or each item independently on error.
func (l *BufferedLane) Process(ctx context.Context, handle func(context.Context, UUID, []byte) error) (count int, err error) {
	if handle == nil {
		return 0, errors.New("message handler is required")
	}
	select {
	case <-l.b.q.stopping:
		return 0, ErrClosed
	default:
	}
	l.mu.Lock()
	if l.closed != nil {
		l.mu.Unlock()
		return 0, ErrClosed
	}
	if l.active != nil {
		l.mu.Unlock()
		return 0, errors.New("a receive is already in progress")
	}
	l.active = make(chan struct{})
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.processErr = err
		close(l.active)
		l.active = nil
		l.mu.Unlock()
	}()

	q := l.b.q
	var b *Block
	if l.at == nil {
		b, err = q.ConsumeBuffered(ctx, l.lane, l.b.MaxItems, l.timeout)
	} else {
		b, err = q.ConsumeScheduled(ctx, l.lane, BlockOptions{Limit: l.b.MaxItems, Timeout: l.timeout})
	}
	if err != nil || b == nil {
		return 0, err
	}
	var failures map[int]error
	var errs []error
	for i := range b.Count {
		id, _ := b.EventID(i)
		body, e := b.Body(i)
		if e == nil {
			e = handle(ctx, id, body)
		}
		if e != nil {
			if failures == nil {
				failures = make(map[int]error)
			}
			failures[i] = e
			errs = append(errs, fmt.Errorf("message %s: %w", id, e))
		}
	}
	if len(failures) == 0 {
		ok, err := q.AckBlock(ctx, b)
		if err == nil && !ok {
			err = errors.New("block ACK rejected")
		}
		return b.Count, err
	}
	for i := range b.Count {
		var ok bool
		if e := failures[i]; e != nil {
			ok, err = q.FailItem(ctx, b, i, handlerReason(e))
		} else {
			ok, err = q.AckItem(ctx, b, i)
		}
		if err == nil && !ok {
			err = errors.New("item confirmation rejected")
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("offset %d: %w", b.First+i, err))
		}
	}
	return b.Count, errors.Join(errs...)
}
