package tammarpg

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestEarlyDispatchLeavesPartialFramePending(t *testing.T) {
	key := bucketKey{kind: eventSend, lane: 1}
	group := &bucket{bucketKey: key, events: make([]Event, frameMembers+1), checking: true}
	b := &batcher{pending: map[bucketKey]*bucket{key: group}, active: make(map[*bucket]struct{})}

	b.commitPending(group, true)

	if b.pending[key] != group || len(b.active) != 0 {
		t.Fatal("early dispatch committed an unfinished frame")
	}
	if group.checking {
		t.Fatal("next full frame cannot schedule an early dispatch")
	}
}

func TestBufferedRegistryKeepsAcceptedSendsUntilSettled(t *testing.T) {
	q := New(nil, Options{})
	q.pipeline = &publisher{queue: make(chan *publication, 1)}
	for range 1000 {
		if _, err := q.Buffered(1, BufferedOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if len(q.buffers()) != 0 {
		t.Fatal("idle lanes registered")
	}

	lane, err := q.Buffered(1, BufferedOptions{MaxWait: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	call, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := lane.Enqueue(call, NewUUID(), []byte("accepted"))
		done <- err
	}()
	for len(q.buffers()) == 0 {
		if ctx.Err() != nil {
			t.Fatal("queue never registered the accepted send")
		}
		time.Sleep(time.Millisecond)
	}
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled enqueue returned %v", err)
	}
	go func() {
		select {
		case send := <-q.pipeline.queue:
			*send.result.(*[]int32) = []int32{1}
			send.done <- nil
		case <-ctx.Done():
		}
	}()
	if err := q.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if len(q.buffers()) != 0 {
		t.Fatal("settled lane still registered")
	}
}
