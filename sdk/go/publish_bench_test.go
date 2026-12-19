package tammarpg

import (
	"bytes"
	"context"
	"testing"
)

// benchQueue answers every write through a fake pipeline, so a benchmark
// measures only the client's work: validation, batching, encoding and
// statement selection.
func benchQueue(b *testing.B, options Options) *Queue {
	q, err := NewWithOptions(nil, options)
	if err != nil {
		b.Fatal(err)
	}
	p := &publisher{queue: make(chan *publication, 1024)}
	q.pipeline = p
	go func() {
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
				*result = make([]bool, n)
				for i := range *result {
					(*result)[i] = true
				}
			}
			r.done <- nil
		}
	}()
	b.Cleanup(q.Close)
	return q
}

func benchEvents(n int) []Event {
	events := make([]Event, n)
	for i := range events {
		events[i] = Event{ID: NewUUIDv7(), Type: "job.created", Payload: []byte("payload")}
	}
	return events
}

// Payloads above the 512-byte threshold that zstd shrinks take the encoded
// statements, and same-type batches in Pack mode take the frame statements.
func compressibleEvents(n int) []Event {
	events := make([]Event, n)
	for i := range events {
		events[i] = Event{ID: NewUUIDv7(), Type: "job.created", Payload: bytes.Repeat([]byte("order shipped "), 64)}
	}
	return events
}

func benchPublishEvent(b *testing.B, mode CompressionMode, event Event) {
	q := benchQueue(b, Options{Compression: CompressionOptions{Mode: mode}})
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := q.PublishEvent(ctx, 1, event, 0); err != nil {
			b.Fatal(err)
		}
	}
}

func benchPublishEvents(b *testing.B, mode CompressionMode, events []Event) {
	q := benchQueue(b, Options{Compression: CompressionOptions{Mode: mode}})
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		if n, err := q.PublishEvents(ctx, 1, events, 0); err != nil || n != len(events) {
			b.Fatal(n, err)
		}
	}
}

func benchAutoBatch(b *testing.B, mode CompressionMode, template Event) {
	q := benchQueue(b, Options{Compression: CompressionOptions{Mode: mode}, AutoBatch: &AutoBatchOptions{}})
	ctx := context.Background()
	b.ReportAllocs()
	b.SetParallelism(16)
	b.RunParallel(func(pb *testing.PB) {
		event := template
		for pb.Next() {
			event.ID = NewUUIDv7()
			if _, err := q.PublishEvent(ctx, 1, event, 0); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkPublishEventDirect(b *testing.B) { benchPublishEvent(b, DecodeOnly, benchEvents(1)[0]) }
func BenchmarkPublishEventEncoded(b *testing.B) {
	benchPublishEvent(b, Individual, compressibleEvents(1)[0])
}
func BenchmarkPublishEventsBatch(b *testing.B) { benchPublishEvents(b, DecodeOnly, benchEvents(64)) }
func BenchmarkPublishEventsEncoded(b *testing.B) {
	benchPublishEvents(b, Individual, compressibleEvents(64))
}
func BenchmarkPublishEventsFrame(b *testing.B) { benchPublishEvents(b, Pack, compressibleEvents(64)) }
func BenchmarkPublishEventAutoBatch(b *testing.B) {
	benchAutoBatch(b, DecodeOnly, benchEvents(1)[0])
}
func BenchmarkPublishEventAutoBatchFrame(b *testing.B) {
	benchAutoBatch(b, Pack, compressibleEvents(1)[0])
}

// The batcher hashes this key once per automatically batched event.
func BenchmarkBucketKeyLookup(b *testing.B) {
	pending := map[bucketKey]*bucket{}
	for lane := range int64(64) {
		pending[bucketKey{kind: eventSend, lane: lane}] = &bucket{}
	}
	b.ReportAllocs()
	lane := int64(0)
	for b.Loop() {
		if pending[bucketKey{kind: eventSend, lane: lane & 63}] == nil {
			b.Fatal("miss")
		}
		lane++
	}
}
