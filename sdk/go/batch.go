package tammarpg

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"sync"
	"time"
)

// AutoBatchOptions groups concurrent calls by API, lane, TTL and required
// consumers. Limits include in-flight writes.
type AutoBatchOptions struct {
	MaxItems, MaxBytes          int
	MaxWait                     time.Duration
	MaxPending, MaxPendingBytes int
}

type sendKind uint8

const (
	eventSend sendKind = iota
	textSend
	singleSend
	scheduledSend
	bufferedSend
)

// The map hashes and compares typ, then lane through scheduled as one
// padding-free run of memory. Keep the string first and the bytes last.
type bucketKey struct {
	typ  string
	lane int64
	ttl  time.Duration
	// Equal sets share one pointer, so they share a batch. Distinct sets never do.
	required  *requiredSet
	date      time.Time
	kind      sendKind
	scheduled bool
}

type bucket struct {
	bucketKey
	events       []Event
	slab         *[]Event // Returns events' storage to eventSlabs.
	texts        []string
	size, charge int
	ids          map[UUID]struct{}
	timer        *time.Timer
	checking     bool
	done         chan struct{}
	mask         []bool
	err          error
}

// A bucket's event slice and duplicate set are dead once its write starts.
// Recycling them lets steady traffic batch without growing either.
var (
	eventSlabs = sync.Pool{New: func() any { return new([]Event) }}
	idSets     = sync.Pool{New: func() any { return make(map[UUID]struct{}) }}
)

type batcher struct {
	q     *Queue
	owner *BufferedLane
	AutoBatchOptions
	mu            sync.Mutex
	pending       map[bucketKey]*bucket
	active        map[*bucket]struct{}
	count, charge int
	closed        bool
	combineFrames bool
}

func newBatcher(q *Queue, o AutoBatchOptions) (*batcher, error) {
	combine := o.MaxItems == 0 && q.codec.mode == Pack
	if o.MaxItems == 0 {
		o.MaxItems = 64
	}
	if o.MaxWait == 0 {
		o.MaxWait = 2 * time.Millisecond
	}
	if o.MaxBytes == 0 {
		o.MaxBytes = 1 << 20
	}
	if o.MaxPending == 0 {
		o.MaxPending = 8192
	}
	if o.MaxPendingBytes == 0 {
		o.MaxPendingBytes = 64 << 20
	}
	if limit(o.MaxItems) != nil || o.MaxWait < 0 || o.MaxWait > 2147483647*time.Millisecond || o.MaxPending < o.MaxItems || o.MaxPending > 1000000 || o.MaxBytes < 1 || o.MaxBytes > maxBind || o.MaxPendingBytes < 1 {
		return nil, errors.New("invalid batch limits")
	}
	return &batcher{q: q, combineFrames: combine, AutoBatchOptions: o, pending: make(map[bucketKey]*bucket), active: make(map[*bucket]struct{})}, nil
}

func (b *batcher) push(ctx context.Context, kind sendKind, lane int64, ttl time.Duration, event Event, text string) (bool, error) {
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-b.q.stopping:
		return false, ErrClosed
	default:
	}
	key := bucketKey{lane: lane, kind: kind, ttl: ttl, required: event.Required.set}
	size := len(event.Payload) + len(text) + 4
	charge := size + 20
	if event.ScheduledAt != nil {
		t := event.ScheduledAt.UTC()
		event.ScheduledAt = &t
		charge += 12
	}
	if kind == bufferedSend {
		// An explicit lane accounts only for the caller's payload bytes.
		charge = len(event.Payload)
	} else if kind == eventSend {
		charge += len(event.Type) + 4
	}
	if kind == eventSend && b.q.codec.mode == Pack {
		key.typ = event.Type
		if event.ScheduledAt != nil {
			key.date, key.scheduled = *event.ScheduledAt, true
		}
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return false, ErrClosed
	}
	if b.count >= b.MaxPending || charge > b.MaxPendingBytes-b.charge || size > maxBind {
		b.mu.Unlock()
		return false, ErrCapacity
	}
	if b.owner != nil && b.count == 0 && !b.q.beginBuffer(b.owner) {
		b.mu.Unlock()
		return false, ErrClosed
	}
	group := b.pending[key]
	if group != nil {
		_, dup := group.ids[event.ID]
		if dup || group.events[0].ID == event.ID || group.size+size > b.MaxBytes {
			b.dispatch(group)
			group = nil
		}
	}
	if group == nil {
		slab := eventSlabs.Get().(*[]Event)
		group = &bucket{bucketKey: key, done: make(chan struct{}), slab: slab, events: *slab}
		b.pending[key] = group
	}
	index := len(group.events)
	if index > 0 {
		if group.ids == nil {
			group.ids = idSets.Get().(map[UUID]struct{})
		}
		group.ids[event.ID] = struct{}{}
	}
	// A canceled caller may reuse its payload before the write finishes.
	if ctx.Done() != nil {
		event.Payload = bytes.Clone(event.Payload)
	}
	group.events = append(group.events, event)
	if kind == textSend {
		group.texts = append(group.texts, text)
	}
	group.charge += charge
	group.size += size
	b.count++
	b.charge += charge
	combine := b.combineFrames && kind == eventSend
	limit := b.MaxItems
	if combine {
		limit = frameMembers * 8
	}
	switch {
	case group.size >= b.MaxBytes || len(group.events) == limit:
		b.dispatch(group)
	case index == 0:
		group.timer = time.AfterFunc(b.MaxWait, func() { b.commitPending(group, false) })
	case combine && len(group.events)%frameMembers == 0 && !group.checking:
		// Let waiting submissions share the write without splitting a frame.
		// The original timer still bounds the wait for a partial frame.
		group.checking = true
		if b.count > frameMembers {
			go func() {
				runtime.Gosched()
				b.commitPending(group, true)
			}()
		} else {
			go b.commitPending(group, true)
		}
	}
	b.mu.Unlock()
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-group.done:
		if group.err != nil {
			return false, group.err
		}
		return group.mask[index], nil
	}
}

func (b *batcher) commitPending(group *bucket, fullFramesOnly bool) {
	b.mu.Lock()
	group.checking = false
	if b.pending[group.bucketKey] != group || fullFramesOnly && len(group.events)%frameMembers != 0 {
		b.mu.Unlock()
		return
	}
	b.take(group)
	b.mu.Unlock()
	b.write(group)
}

// Caller holds mu.
func (b *batcher) dispatch(group *bucket) {
	b.take(group)
	go b.write(group)
}

// Caller holds mu.
func (b *batcher) take(group *bucket) {
	delete(b.pending, group.bucketKey)
	if group.timer != nil {
		group.timer.Stop()
	}
	b.active[group] = struct{}{}
}

// Only pending buckets are checked for duplicates or read by other goroutines.
func (b *batcher) write(group *bucket) {
	if group.ids != nil {
		clear(group.ids)
		idSets.Put(group.ids)
		group.ids = nil
	}
	err := group.commit(b.q)
	if err == nil && len(group.mask) != len(group.events) {
		err = errors.New("invalid publication mask")
	}
	b.mu.Lock()
	b.count -= len(group.events)
	b.charge -= group.charge
	if b.owner != nil && b.count == 0 {
		b.q.endBuffer(b.owner)
	}
	delete(b.active, group)
	group.err = err
	events := group.events
	group.events, group.texts = nil, nil
	close(group.done)
	b.mu.Unlock()
	if group.slab != nil {
		// Pooled slabs hold zeros only, so they keep no payload alive.
		clear(events)
		*group.slab = events[:0]
		eventSlabs.Put(group.slab)
		group.slab = nil
	}
}

type submissions []*bucket

func (b *batcher) submit(waiting submissions, closing bool) submissions {
	b.mu.Lock()
	if closing {
		b.closed = true
	}
	for _, g := range b.pending {
		b.dispatch(g)
	}
	if waiting == nil && len(b.active) > 1 {
		waiting = make(submissions, 0, len(b.active))
	}
	for g := range b.active {
		waiting = append(waiting, g)
	}
	b.mu.Unlock()
	return waiting
}

func (waiting submissions) wait(ctx context.Context) error {
	var err error
	for _, g := range waiting {
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-g.done:
			if g.err != nil {
				err = errors.Join(err, g.err)
			}
		}
	}
	return err
}

func (g *bucket) commit(q *Queue) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if g.kind == eventSend {
		_, err := q.publish(ctx, g.lane, g.events, g.ttl, &g.mask)
		return err
	}
	n := len(g.events)
	ids := make([]UUID, n)
	for i := range ids {
		ids[i] = g.events[i].ID
	}
	if g.kind == textSend {
		return q.send(ctx, &g.mask, "SELECT tammarpg.enqueue_once_mask($1,$2,$3,$4)", g.lane, ids, g.texts, ttlInterval(g.ttl))
	}
	bodies := make([][]byte, n)
	for i := range bodies {
		bodies[i] = g.events[i].Payload
	}
	if g.kind == singleSend {
		wire, err := q.encodeBodies(bodies, g.ttl)
		if err != nil {
			return err
		}
		var dates []*time.Time
		for i, e := range g.events {
			if e.ScheduledAt != nil {
				if dates == nil {
					dates = make([]*time.Time, n)
				}
				dates[i] = e.ScheduledAt
			}
		}
		return q.send(ctx, &g.mask, "SELECT tammarpg.s1_put_batch($1,$2,$3,$4,$5)", g.lane, ids, wire, dates, ttlInterval(g.ttl))
	}

	at := g.events[0].ScheduledAt
	var times []time.Time
	if g.kind == scheduledSend {
		for _, e := range g.events {
			if !sameSchedule(e.ScheduledAt, at) {
				times = make([]time.Time, n)
				for i := range times {
					times[i] = *g.events[i].ScheduledAt
				}
				at = nil
				break
			}
		}
	}
	positions, err := q.sendBuffered(ctx, g.lane, ids, bodies, at, times, g.ttl)
	if err != nil {
		return err
	}
	g.mask = make([]bool, n)
	for _, p := range positions {
		if p < 1 || int(p) > n || g.mask[p-1] {
			return errors.New("invalid insert positions")
		}
		g.mask[p-1] = true
	}
	return nil
}
