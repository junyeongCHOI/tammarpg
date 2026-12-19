package tammarpg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

func TestRequiredConsumersAreCanonicalAndSharedByValue(t *testing.T) {
	a := MustRequiredConsumers("c", "b", "c")
	if a.set.literal != `{"b","c"}` || !slices.Equal(a.Names(), []string{"b", "c"}) || a.Len() != 2 {
		t.Fatalf("got literal %q names %q", a.set.literal, a.Names())
	}
	if b := MustRequiredConsumers("b", "c"); b.set != a.set || !b.Equal(a) {
		t.Fatal("equal sets do not share one value")
	}
	if a.Equal(MustRequiredConsumers("b")) {
		t.Fatal("different sets compare equal")
	}
	for _, empty := range [][]string{nil, {}} {
		if r, err := NewRequiredConsumers(empty...); err != nil || r != (RequiredConsumers{}) || r.Len() != 0 || r.Names() != nil {
			t.Fatalf("no names gave %v, %v", r, err)
		}
	}
	names := []string{"x"}
	first := MustRequiredConsumers(names...)
	names[0] = "y"
	if !slices.Equal(first.Names(), []string{"x"}) {
		t.Fatal("set aliases the caller's slice")
	}
	first.Names()[0] = "z"
	if !slices.Equal(first.Names(), []string{"x"}) {
		t.Fatal("Names exposes shared storage")
	}
	for _, bad := range []string{" x", "x ", "", "a\x00", string(bytes.Repeat([]byte{'n'}, 129)), "\xff"} {
		if _, err := NewRequiredConsumers(bad); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
	many := make([]string, 65)
	for i := range many {
		many[i] = fmt.Sprint("n", i)
	}
	if _, err := NewRequiredConsumers(many...); err == nil {
		t.Fatal("accepted 65 names")
	}
	if r, err := NewRequiredConsumers(many[:64]...); err != nil || r.Len() != 64 {
		t.Fatalf("64 names gave %d, %v", r.Len(), err)
	}
}

// Names that array syntax would misread are quoted, and Names decodes them.
func TestRequiredConsumersQuoteEveryName(t *testing.T) {
	names := []string{"NULL", "a,b", "{x}", `q"x`, `b\s`, `t\`, "한 글", `"`}
	r := MustRequiredConsumers(names...)
	want := slices.Sorted(slices.Values(names))
	if !slices.Equal(r.Names(), want) || r.Len() != len(names) {
		t.Fatalf("names %q, want %q", r.Names(), want)
	}
	if r.set.literal != `{"\"","NULL","a,b","b\\s","q\"x","t\\","{x}","한 글"}` {
		t.Fatalf("literal %s", r.set.literal)
	}
	if !slices.Equal(names, []string{"NULL", "a,b", "{x}", `q"x`, `b\s`, `t\`, "한 글", `"`}) {
		t.Fatal("the caller's slice was reordered")
	}
	// A cached set never stands in for names that fail validation.
	MustRequiredConsumers("a", "b")
	for _, bad := range [][]string{{"a\nb"}, {`a","b`, ""}, {"a", "b", " c"}} {
		if _, err := NewRequiredConsumers(bad...); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
}

// A repeated set costs no allocation, and its parameter costs none in pgx.
func TestRequiredConsumersReuseWithoutAllocating(t *testing.T) {
	r := MustRequiredConsumers("billing", "audit")
	if n := testing.AllocsPerRun(100, func() { MustRequiredConsumers("billing", "audit") }); n != 0 {
		t.Fatalf("a cached set allocated %v times", n)
	}
	var eqb pgx.ExtendedQueryBuilder
	m := pgtype.NewMap()
	desc := &pgconn.StatementDescription{ParamOIDs: []uint32{pgtype.TextArrayOID}}
	args := []any{r.set.param}
	check(t, eqb.Build(m, desc, args))
	if string(eqb.ParamValues[0]) != `{"audit","billing"}` || eqb.ParamFormats[0] != pgx.TextFormatCode {
		t.Fatalf("encoded %q in format %d", eqb.ParamValues[0], eqb.ParamFormats[0])
	}
	if n := testing.AllocsPerRun(100, func() { _ = eqb.Build(m, desc, args) }); n != 0 {
		t.Fatalf("encoding the parameter allocated %v times", n)
	}
}

func TestRequiredCacheIsBounded(t *testing.T) {
	long := strings.Repeat("n", 120)
	names := make([]string, 64)
	for i := range 2 * requiredCacheBytes / (64 * len(long)) {
		for j := range names {
			names[j] = fmt.Sprintf("%s%02d%03d", long, j, i)
		}
		MustRequiredConsumers(names...)
		requiredSets.RLock()
		size, entries := requiredSets.bytes, len(requiredSets.sets)
		requiredSets.RUnlock()
		if size > requiredCacheBytes || entries > requiredCacheLimit {
			t.Fatalf("cache holds %d bytes in %d sets", size, entries)
		}
	}
}

// Concurrent builders, including table resets, get their own names back.
func TestRequiredConsumersUnderConcurrentChurn(t *testing.T) {
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 3000 {
				// Shared sets, plus unique ones that force resets.
				names := []string{fmt.Sprint("s", i%50), fmt.Sprint("u", g, "-", i), "a"}
				if i%2 == 0 {
					names = names[:1]
				}
				r, err := NewRequiredConsumers(names...)
				if err != nil || !slices.Equal(r.Names(), slices.Sorted(slices.Values(names))) {
					t.Errorf("%q gave %q, %v", names, r.Names(), err)
					return
				}
			}
		})
	}
	wg.Wait()
}

// Run with -v to see what a cached set of two short names costs.
func TestRequiredSetMemoryPerEntry(t *testing.T) {
	requiredSets.Lock()
	requiredSets.sets, requiredSets.bytes = nil, 0
	requiredSets.Unlock()
	names := make([]string, 4000)
	for i := range names {
		names[i] = fmt.Sprintf("audit-%04d", i)
	}
	sets := make([]RequiredConsumers, len(names))
	before := heapInUse()
	for i, name := range names {
		sets[i] = MustRequiredConsumers(name, "billing")
	}
	t.Logf("%.1f bytes per cached set", float64(heapInUse()-before)/float64(len(sets)))
	runtime.KeepAlive(sets)
}

type statement struct {
	sql  string
	args []any
}

// recordingQueue answers each write through a fake pipeline as all-new.
func recordingQueue(t testing.TB, options Options) (*Queue, func() []statement) {
	t.Helper()
	q, err := NewWithOptions(nil, options)
	if err != nil {
		t.Fatal(err)
	}
	p := &publisher{queue: make(chan *publication, 64)}
	q.pipeline = p
	var mu sync.Mutex
	var sent []statement
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for r := range p.queue {
			n := 1
			if ids, ok := r.args[1].([]UUID); ok {
				n = len(ids)
			}
			switch result := r.result.(type) {
			case *bool:
				*result = true
			case *int:
				*result = n
			case *[]bool:
				*result = slices.Repeat([]bool{true}, n)
			}
			mu.Lock()
			sent = append(sent, statement{r.sql, r.args})
			mu.Unlock()
			r.done <- nil
		}
	}()
	t.Cleanup(func() {
		q.Close()
		<-stopped
	})
	return q, func() []statement {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(sent)
	}
}

func eventsOf(n int, kind func(int) string, payload func(int) []byte, required RequiredConsumers) []Event {
	events := make([]Event, n)
	for i := range events {
		events[i] = Event{ID: NewUUIDv7(), Type: kind(i), Payload: payload(i), Required: required}
	}
	return events
}

func sameType(int) string { return "job.a" }
func tiny(i int) []byte   { return []byte(fmt.Sprint("p", i)) }
func large(i int) []byte  { return bytes.Repeat([]byte{byte(i)}, 4096) }

// The statements without required consumers are byte for byte those of
// tammarpg 1.4, with the same argument count.
func TestRequiredConsumersUseSeparateStatements(t *testing.T) {
	audit := MustRequiredConsumers("billing", "audit")
	cases := []struct {
		name            string
		mode            CompressionMode
		events          func(RequiredConsumers) []Event
		plain, required string
		args            int
	}{
		{"single", DecodeOnly, func(r RequiredConsumers) []Event { return eventsOf(1, sameType, tiny, r) },
			"SELECT tammarpg.publish_event($1,$2,$3,$4,$5,$6)",
			"SELECT tammarpg.publish_event($1,$2,$3,$4,$5,$6,$7::text[])", 6},
		{"encoded single", Pack, func(r RequiredConsumers) []Event { return eventsOf(1, sameType, large, r) },
			"SELECT (tammarpg.publish_encoded_events($1,\n\t\tARRAY[$2::uuid],ARRAY[$3::text],ARRAY[$4::bytea],$5,$6,ARRAY[$7::bytea]))[1]",
			"SELECT (tammarpg.publish_encoded_events($1,\n\t\tARRAY[$2::uuid],ARRAY[$3::text],ARRAY[$4::bytea],$5,$6,ARRAY[$7::bytea],$8::text[]))[1]", 7},
		{"batch", DecodeOnly, func(r RequiredConsumers) []Event { return eventsOf(3, sameType, tiny, r) },
			"SELECT tammarpg.publish_events($1,$2,$3,$4,$5,$6)",
			"SELECT tammarpg.publish_events($1,$2,$3,$4,$5,$6,$7::text[])", 6},
		{"encoded batch", Individual, func(r RequiredConsumers) []Event { return eventsOf(3, sameType, large, r) },
			"SELECT tammarpg.publish_encoded_events($1,$2,$3,$4,$5,$6,$7)",
			"SELECT tammarpg.publish_encoded_events($1,$2,$3,$4,$5,$6,$7,$8::text[])", 7},
		{"frame", Pack, func(r RequiredConsumers) []Event { return eventsOf(frameMembers, sameType, large, r) },
			"SELECT (tammarpg.publish_frame($1,$2,$3,$4,$5,$6,$7))[1]",
			"SELECT (tammarpg.publish_frame($1,$2,$3,$4,$5,$6,$7,$8::text[]))[1]", 7},
		{"frames", Pack, func(r RequiredConsumers) []Event { return eventsOf(2*frameMembers, sameType, large, r) },
			"SELECT (tammarpg.publish_frames($1,$2,$3,$4,$5,$6,$7))[1]",
			"SELECT (tammarpg.publish_frames($1,$2,$3,$4,$5,$6,$7,$8::text[]))[1]", 7},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			q, sent := recordingQueue(t, Options{Compression: CompressionOptions{Mode: c.mode}})
			for _, r := range []RequiredConsumers{{}, audit} {
				events := c.events(r)
				n, err := q.PublishEvents(context.Background(), 1, events, time.Minute)
				if err != nil || n != len(events) {
					t.Fatalf("published %d of %d: %v", n, len(events), err)
				}
			}
			got := sent()
			if len(got) != 2 {
				t.Fatalf("sent %d statements", len(got))
			}
			if got[0].sql != c.plain || len(got[0].args) != c.args {
				t.Fatalf("plain statement changed: %q with %d arguments", got[0].sql, len(got[0].args))
			}
			if got[1].sql != c.required || len(got[1].args) != c.args+1 {
				t.Fatalf("required statement %q with %d arguments", got[1].sql, len(got[1].args))
			}
			if got[1].args[c.args] != `{"audit","billing"}` {
				t.Fatalf("required parameter %#v", got[1].args[c.args])
			}
		})
	}
}

// Naming required consumers adds one prebuilt argument and no allocation.
func TestRequiredPublishAllocatesLikePlain(t *testing.T) {
	q, _ := recordingQueue(t, Options{Compression: CompressionOptions{Mode: DecodeOnly}})
	ctx := context.Background()
	for _, n := range []int{1, 64} {
		plain := benchEvents(n)
		required := withRequired(benchEvents(n))
		cost := func(events []Event) float64 {
			return testing.AllocsPerRun(200, func() {
				if _, err := q.PublishEvents(ctx, 1, events, 0); err != nil {
					t.Fatal(err)
				}
			})
		}
		if a, b := cost(plain), cost(required); a != b {
			t.Fatalf("%d events: plain %v allocations, required %v", n, a, b)
		}
	}
}

func TestPublishEventsRejectsMixedRequiredConsumers(t *testing.T) {
	q, sent := recordingQueue(t, Options{Compression: CompressionOptions{Mode: DecodeOnly}})
	ctx := context.Background()
	audit := MustRequiredConsumers("audit")
	for _, events := range [][]Event{
		{{ID: NewUUID(), Type: "a", Required: audit}, {ID: NewUUID(), Type: "a"}},
		{{ID: NewUUID(), Type: "a"}, {ID: NewUUID(), Type: "a", Required: audit}},
		{{ID: NewUUID(), Type: "a", Required: audit}, {ID: NewUUID(), Type: "a", Required: MustRequiredConsumers("audit", "x")}},
	} {
		if _, err := q.PublishEvents(ctx, 1, events, 0); !errors.Is(err, errMixedRequired) {
			t.Fatalf("mixed sets returned %v", err)
		}
	}
	// A set rebuilt after the shared table was reset is still the same set.
	requiredSets.Lock()
	requiredSets.sets, requiredSets.bytes = nil, 0
	requiredSets.Unlock()
	rebuilt := MustRequiredConsumers("audit")
	if rebuilt.set == audit.set || !rebuilt.Equal(audit) {
		t.Fatal("the reset kept the old value or lost equality")
	}
	if n, err := q.PublishEvents(ctx, 1, []Event{{ID: NewUUID(), Type: "a", Required: audit},
		{ID: NewUUID(), Type: "a", Required: rebuilt}}, 0); err != nil || n != 2 {
		t.Fatalf("equal sets returned %d, %v", n, err)
	}
	if got := sent(); len(got) != 1 {
		t.Fatalf("sent %d statements, want only the valid batch", len(got))
	}
}

func TestBatcherKeepsRequiredSetsApart(t *testing.T) {
	for _, mode := range []CompressionMode{DecodeOnly, Pack} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			q, sent := recordingQueue(t, Options{Compression: CompressionOptions{Mode: mode},
				AutoBatch: &AutoBatchOptions{MaxWait: 200 * time.Millisecond}})
			// Built separately, as callers in different packages would.
			sets := []RequiredConsumers{{}, MustRequiredConsumers("audit"), {}, MustRequiredConsumers("audit")}
			var wg sync.WaitGroup
			errs := make([]error, len(sets))
			for i, r := range sets {
				wg.Go(func() {
					added, err := q.PublishEvent(context.Background(), 1, Event{ID: NewUUID(), Type: "t", Payload: []byte{byte(i)}, Required: r}, 0)
					if err == nil && !added {
						err = errors.New("not added")
					}
					errs[i] = err
				})
			}
			wg.Wait()
			if err := errors.Join(errs...); err != nil {
				t.Fatal(err)
			}
			got := sent()
			if len(got) != 2 {
				t.Fatalf("sent %d statements", len(got))
			}
			slices.SortFunc(got, func(a, b statement) int { return len(a.args) - len(b.args) })
			if got[0].sql != "SELECT tammarpg.publish_events_mask($1,$2,$3,$4,$5,$6)" || len(got[0].args[1].([]UUID)) != 2 {
				t.Fatalf("plain batch %q", got[0].sql)
			}
			if got[1].sql != "SELECT tammarpg.publish_events_mask($1,$2,$3,$4,$5,$6,$7::text[])" ||
				len(got[1].args[1].([]UUID)) != 2 || got[1].args[6] != `{"audit"}` {
				t.Fatalf("required batch %q %v", got[1].sql, got[1].args[6])
			}
		})
	}
}

func BenchmarkNewRequiredConsumers(b *testing.B) {
	MustRequiredConsumers("billing", "audit")
	b.ReportAllocs()
	for b.Loop() {
		MustRequiredConsumers("billing", "audit")
	}
}

func BenchmarkNewRequiredConsumersParallel(b *testing.B) {
	MustRequiredConsumers("billing", "audit")
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			MustRequiredConsumers("billing", "audit")
		}
	})
}

// Every required publish encodes this parameter. The []string form was the
// 1.5 draft; the literal is what publishes send now.
func BenchmarkRequiredParamEncode(b *testing.B) {
	m := pgtype.NewMap()
	desc := &pgconn.StatementDescription{ParamOIDs: []uint32{pgtype.TextArrayOID}}
	for _, c := range []struct {
		name string
		arg  any
	}{{"slice", []string{"audit", "billing"}}, {"literal", benchRequired.set.param}} {
		b.Run(c.name, func(b *testing.B) {
			var eqb pgx.ExtendedQueryBuilder
			args := []any{c.arg}
			b.ReportAllocs()
			for b.Loop() {
				if err := eqb.Build(m, desc, args); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Each benchmark below has a plain twin in publish_bench_test.go.
var benchRequired = MustRequiredConsumers("billing", "audit")

func withRequired(events []Event) []Event {
	for i := range events {
		events[i].Required = benchRequired
	}
	return events
}

func BenchmarkPublishEventDirectRequired(b *testing.B) {
	benchPublishEvent(b, DecodeOnly, withRequired(benchEvents(1))[0])
}
func BenchmarkPublishEventEncodedRequired(b *testing.B) {
	benchPublishEvent(b, Individual, withRequired(compressibleEvents(1))[0])
}
func BenchmarkPublishEventsBatchRequired(b *testing.B) {
	benchPublishEvents(b, DecodeOnly, withRequired(benchEvents(64)))
}
func BenchmarkPublishEventsEncodedRequired(b *testing.B) {
	benchPublishEvents(b, Individual, withRequired(compressibleEvents(64)))
}
func BenchmarkPublishEventsFrameRequired(b *testing.B) {
	benchPublishEvents(b, Pack, withRequired(compressibleEvents(64)))
}
func BenchmarkPublishEventAutoBatchRequired(b *testing.B) {
	benchAutoBatch(b, DecodeOnly, withRequired(benchEvents(1))[0])
}
func BenchmarkPublishEventAutoBatchFrameRequired(b *testing.B) {
	benchAutoBatch(b, Pack, withRequired(compressibleEvents(1))[0])
}
