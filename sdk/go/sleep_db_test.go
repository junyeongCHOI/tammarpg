package tammarpg

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

func TestCancelEventAndUnlimitedRetries(t *testing.T) {
	ctx, q := testContext(t), openTestQueue(t, Options{})
	lane := testLane(t, ctx, q)
	none := time.Duration(0)
	policy := ConsumerGroupOptions{MaxRetries: UnlimitedRetries, RetryDelay: &none, RetryMax: &none}
	for range 2 {
		if _, err := q.CreateConsumerGroup(ctx, lane, "work", policy); err != nil {
			t.Fatal(err)
		}
	}
	publish := func() UUID {
		t.Helper()
		event := Event{ID: NewUUIDv7(), Type: "t.x", Payload: []byte("x")}
		if n, err := q.PublishEvents(ctx, lane, []Event{event}, 0); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		return event.ID
	}
	expect := func(id UUID, group string, want CancelResult) {
		t.Helper()
		if got, err := q.CancelEvent(ctx, lane, group, id); err != nil || got != want {
			t.Fatalf("cancel: %q %v, want %q", got, err, want)
		}
	}
	id := publish()
	expect(id, "work", Cancelled)
	expect(id, "", NotWaiting)
	id = publish()
	for attempt := 1; attempt <= 105; attempt++ {
		event, err := q.ConsumeEvent(ctx, lane, "work", ClaimOptions{})
		if err != nil || event == nil || event.Attempt != attempt {
			t.Fatal(attempt, event, err)
		}
		expect(id, "", Processing)
		if ok, err := q.FailEvent(ctx, lane, "work", event.Receipt, "again"); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	expect(id, "work", Cancelled)
}

func TestSleepingWorkerIsSilent(t *testing.T) {
	ctx, admin := testContext(t), openTestQueue(t, Options{})
	group := "sleep-" + tag()
	lane := testLane(t, ctx, admin)
	if _, err := admin.CreateConsumerGroup(ctx, lane, group, ConsumerGroupOptions{}); err != nil {
		t.Fatal(err)
	}
	config := testPoolConfig(t)
	config.ConnConfig.RuntimeParams["application_name"] = group
	q := openQueue(t, config, Options{})
	run, stop := context.WithCancel(ctx)
	defer stop()
	handled, done := make(chan UUID, 100), make(chan error, 1)
	go func() {
		done <- q.RunEventWorkers(run, group, func(_ context.Context, _ int64, event DeliveredEvent) error {
			handled <- event.ID
			return nil
		}, WorkerOptions{Sleep: true, MaxWorkers: 4, IdleWait: 10 * time.Millisecond})
	}()
	sessions := func() []string {
		t.Helper()
		var states []string
		if err := admin.pool.QueryRow(ctx, `SELECT array_agg(pid||' '||state_change ORDER BY pid) FROM pg_stat_activity
			WHERE application_name=$1`, group).Scan(&states); err != nil {
			t.Fatal(err)
		}
		if len(states) == 0 {
			t.Fatal("no worker sessions")
		}
		return states
	}
	asleep := func() {
		t.Helper()
		for last := []string(nil); ctx.Err() == nil; {
			var n int
			if err := admin.pool.QueryRow(ctx, "SELECT count(*) FROM tammarpg.event_sleeper WHERE group_name=$1", group).Scan(&n); err != nil {
				t.Fatal(err)
			}
			if n == 0 {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			now := sessions()
			if slices.Equal(now, last) {
				return
			}
			last = now
			time.Sleep(50 * time.Millisecond)
		}
	}
	expect := func() {
		t.Helper()
		event := Event{ID: NewUUIDv7(), Type: "t.x", Payload: []byte("x")}
		if _, err := admin.PublishEvents(ctx, lane, []Event{event}, 0); err != nil {
			t.Fatal(err)
		}
		published := time.Now()
		select {
		case id := <-handled:
			if late := time.Since(published); id != event.ID || late > time.Second {
				t.Fatal("wrong or late event", late)
			}
		case err := <-done:
			t.Fatal("worker stopped", err)
		case <-ctx.Done():
			t.Fatal("missed event")
		}
	}
	for range 3 {
		asleep()
		before := sessions()
		time.Sleep(700 * time.Millisecond)
		if after := sessions(); !slices.Equal(before, after) {
			t.Fatalf("idle worker sent queries: %v %v", before, after)
		}
		expect()
	}
	// Around the moment the worker lies down.
	for i := range 20 {
		time.Sleep(time.Duration(235+3*i) * time.Millisecond)
		expect()
	}
	asleep()
	var lost int
	if err := admin.pool.QueryRow(ctx, `SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
		WHERE application_name=$1 AND query LIKE '%event_sleep%'`, group).Scan(&lost); err != nil || lost != 1 {
		t.Fatal(lost, err)
	}
	asleep()
	expect()
	stop()
	if err := <-done; err != context.Canceled {
		t.Fatal(err)
	}
	var left int
	if err := admin.pool.QueryRow(ctx, "SELECT count(*) FROM tammarpg.event_sleeper WHERE group_name=$1", group).Scan(&left); err != nil || left != 0 {
		t.Fatal(left, err)
	}
}

func TestSleepingWorkerWakesOnTime(t *testing.T) {
	ctx, q := testContext(t), openTestQueue(t, Options{})
	group := "timed-" + tag()
	lane := testLane(t, ctx, q)
	if _, err := q.CreateConsumerGroup(ctx, lane, group, ConsumerGroupOptions{}); err != nil {
		t.Fatal(err)
	}
	run, stop := context.WithCancel(ctx)
	var late atomic.Int64
	late.Store(-1)
	var at time.Time
	check(t, q.pool.QueryRow(ctx, "SELECT now()+interval '1500 ms'").Scan(&at)) // Its clock may differ from ours.
	event := Event{ID: NewUUIDv7(), Type: "t.x", Payload: []byte("x"), ScheduledAt: &at}
	if _, err := q.PublishEvents(ctx, lane, []Event{event}, 0); err != nil {
		t.Fatal(err)
	}
	err := q.RunEventWorkers(run, group, func(context.Context, int64, DeliveredEvent) error {
		var ms float64
		err := q.pool.QueryRow(ctx, "SELECT extract(epoch FROM clock_timestamp()-$1)*1000", at).Scan(&ms)
		late.Store(int64(ms * float64(time.Millisecond)))
		stop()
		return err
	}, WorkerOptions{Sleep: true, ProcessOptions: ProcessOptions{ClaimOptions: ClaimOptions{Scheduled: true}}})
	if err != context.Canceled || late.Load() < 0 || time.Duration(late.Load()) > 500*time.Millisecond {
		t.Fatal(err, time.Duration(late.Load()))
	}
}
