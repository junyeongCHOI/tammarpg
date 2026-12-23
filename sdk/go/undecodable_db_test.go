package tammarpg

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func badLane(t *testing.T, ctx context.Context, q *Queue) (int64, string) {
	t.Helper()
	lane, group := time.Now().UnixNano(), fmt.Sprintf("bad-%x", NewUUIDv7())
	if err := q.CreateLane(ctx, lane); err != nil {
		t.Fatal(err)
	}
	if _, err := q.CreateConsumerGroup(ctx, lane, group, ConsumerGroupOptions{}); err != nil {
		t.Fatal(err)
	}
	return lane, group
}

// SQL producers and clients without the codec can store bodies that no reader accepts.
func storeBad(t *testing.T, ctx context.Context, q *Queue, lane int64) UUID {
	t.Helper()
	id := NewUUIDv7()
	if _, err := q.pool.Exec(ctx, "SELECT tammarpg.publish_event($1,$2,'test.event',$3)", lane, id, []byte(wireMagic+"not an envelope")); err != nil {
		t.Fatal(err)
	}
	return id
}

func publishBodies(t *testing.T, ctx context.Context, q *Queue, lane int64, bodies ...string) []UUID {
	t.Helper()
	events, ids := make([]Event, len(bodies)), make([]UUID, len(bodies))
	for i, body := range bodies {
		ids[i] = NewUUIDv7()
		events[i] = Event{ID: ids[i], Type: "test.event", Payload: []byte(body)}
	}
	if n, err := q.PublishEvents(ctx, lane, events, 0); err != nil || n != len(events) {
		t.Fatalf("published %d of %d: %v", n, len(events), err)
	}
	return ids
}

func TestUndecodableEventFailsAlone(t *testing.T) {
	q, ctx := openTestQueue(t, Options{}), testContext(t)
	lane, group := badLane(t, ctx, q)
	publishBodies(t, ctx, q, lane, "one")
	bad := storeBad(t, ctx, q, lane)
	publishBodies(t, ctx, q, lane, "two")
	var seen []string
	n, err := q.ProcessEvents(ctx, lane, group, func(_ context.Context, event DeliveredEvent) error {
		seen = append(seen, string(event.Payload))
		return nil
	}, ProcessOptions{})
	if err != nil || n != 3 || !slices.Equal(seen, []string{"one", "two"}) {
		t.Fatalf("processed %d, %q, %v", n, seen, err)
	}
	letters, err := q.DeadLetters(ctx, lane, group, 10)
	if err != nil || len(letters) != 1 {
		t.Fatalf("%d dead letters, %v", len(letters), err)
	}
	letter := letters[0]
	if letter.ID != bad || letter.Payload != nil || letter.PayloadError == nil || !strings.Contains(letter.Reason, "cannot be decoded") {
		t.Fatalf("unexpected dead letter %+v", letter)
	}
	if ok, err := q.DiscardEvent(ctx, lane, group, bad); !ok || err != nil {
		t.Fatal(ok, err)
	}
}

func TestBrokenFrameCostsOnlyItsOwnEvents(t *testing.T) {
	q, ctx := openTestQueue(t, Options{}), testContext(t)
	for _, limit := range []int{1000, 5} {
		lane, group := badLane(t, ctx, q)
		var ids [2][]UUID
		for n := range ids {
			bodies := make([]string, 64)
			for i := range bodies {
				bodies[i] = strings.Repeat(fmt.Sprintf("%d %d ", n, i), 40)
			}
			ids[n] = publishBodies(t, ctx, q, lane, bodies...)
		}
		tag, err := q.pool.Exec(ctx, `UPDATE tammarpg.shared_frame SET data=set_byte(data,20,get_byte(data,20)#255)
			WHERE frame_id=(SELECT min(pack_id) FROM tammarpg.shared_event WHERE lane_id=$1)`, lane)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatal(tag, err)
		}
		var seen []UUID
		for {
			n, err := q.ProcessEvents(ctx, lane, group, func(_ context.Context, event DeliveredEvent) error {
				seen = append(seen, event.ID)
				return nil
			}, ProcessOptions{Limit: limit})
			if err != nil {
				t.Fatal(err)
			}
			if n == 0 {
				break
			}
		}
		letters, err := q.DeadLetters(ctx, lane, group, 1000)
		if err != nil {
			t.Fatal(err)
		}
		var dead []UUID
		for _, letter := range letters {
			if letter.PayloadError != nil && letter.Payload == nil {
				dead = append(dead, letter.ID)
			}
		}
		for _, got := range []struct{ got, want []UUID }{{seen, ids[1]}, {dead, ids[0]}} {
			order := func(a, b UUID) int { return bytes.Compare(a[:], b[:]) }
			slices.SortFunc(got.got, order)
			slices.SortFunc(got.want, order)
			if !slices.Equal(got.got, got.want) {
				t.Fatalf("limit %d: got %d events, want %d", limit, len(got.got), len(got.want))
			}
		}
	}
}

func TestWorkersKeepRunningPastUndecodableEvents(t *testing.T) {
	q, ctx := openTestQueue(t, Options{}), testContext(t)
	lane, group := badLane(t, ctx, q)
	for range 20 {
		storeBad(t, ctx, q, lane)
	}
	publishBodies(t, ctx, q, lane, "last")
	work, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	var mu sync.Mutex
	var seen []string
	err := q.RunEventWorkers(work, group, func(_ context.Context, _ int64, event DeliveredEvent) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, string(event.Payload))
		stop()
		return nil
	}, WorkerOptions{ProcessOptions: ProcessOptions{Limit: 4}})
	if err != nil && work.Err() == nil || !slices.Equal(seen, []string{"last"}) {
		t.Fatalf("handled %q, %v", seen, err)
	}
	if letters, err := q.DeadLetters(ctx, lane, group, 100); err != nil || len(letters) != 20 {
		t.Fatalf("%d dead letters, %v", len(letters), err)
	}
}
