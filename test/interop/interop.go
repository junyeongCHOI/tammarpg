package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	queue "github.com/junyeongCHOI/tammarpg/sdk/go"
)

const count, batch, eventType = 128, 64, "interop.binary"
const retainedIndex = 47

func eventID(lane int64, index int) queue.UUID {
	id := queue.UUID{0x12, 0x34, 0x56, 0x78, 0x90, 0xab, 0x4c, 0xde, 0x81, 0x23}
	binary.BigEndian.PutUint32(id[12:], (uint32(lane)&0xffff)*256+uint32(index))
	return id
}

func payload(index int) []byte {
	body := bytes.Repeat([]byte{0xa5}, 256)
	binary.BigEndian.PutUint32(body, uint32(index))
	return body
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	if len(args) < 2 {
		return fmt.Errorf("expected bulk|auto|read|compact-and-recover and lane")
	}
	lane, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		return err
	}
	mode := args[0]
	var options queue.Options
	if mode == "auto" {
		options.AutoBatch = &queue.AutoBatchOptions{MaxItems: batch, MaxWait: time.Second}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	q, err := queue.Open(ctx, "", options)
	if err != nil {
		return err
	}
	defer q.Close()
	if mode == "read" && len(args) == 3 {
		return consume(ctx, q, lane, args[2])
	}
	if mode == "compact-and-recover" && len(args) == 3 {
		return compactAndRecover(ctx, q, lane, args[2])
	}
	// Consumers that register only after this publish still receive every event.
	var required queue.RequiredConsumers
	if names := os.Getenv("TAMMARPG_INTEROP_REQUIRED"); names != "" {
		if required, err = queue.NewRequiredConsumers(strings.Split(names, ",")...); err != nil {
			return err
		}
	}
	events := make([]queue.Event, count)
	for i := range events {
		events[i] = queue.Event{ID: eventID(lane, i), Type: eventType, Payload: payload(i), Required: required}
	}
	switch mode {
	case "bulk":
		for _, want := range []int{count, 0} {
			got, err := q.PublishEvents(ctx, lane, events, 0)
			if err != nil || got != want {
				return fmt.Errorf("inserted %d events, want %d: %v", got, want, err)
			}
		}
	case "auto":
		for _, want := range []bool{true, false} {
			for start := 0; start < count; start += batch {
				if err := publishAuto(ctx, q, lane, events[start:start+batch], want); err != nil {
					return err
				}
			}
		}
	default:
		return fmt.Errorf("unexpected mode %q", mode)
	}
	return nil
}

func compactAndRecover(ctx context.Context, q *queue.Queue, lane int64, group string) error {
	if got, err := q.MaintainConsumerEvents(ctx, 5000); err != nil || got != 1 {
		return fmt.Errorf("maintained %d frames, want 1: %v", got, err)
	}
	id := eventID(lane, retainedIndex)
	if got, err := q.RedriveEvents(ctx, lane, group, []queue.UUID{id}); err != nil || got != 1 {
		return fmt.Errorf("redrove %d events, want 1: %v", got, err)
	}
	item, err := q.ConsumeEvent(ctx, lane, group, queue.ClaimOptions{})
	if err != nil || item == nil || item.ID != id || item.Type != eventType ||
		item.Attempt != 1 || !bytes.Equal(item.Payload, payload(retainedIndex)) {
		return fmt.Errorf("unexpected delivery of compacted event %s: %v", id, err)
	}
	if got, err := q.AckEvents(ctx, lane, group, []queue.UUID{item.Receipt}); err != nil || got != 1 {
		return fmt.Errorf("acked %d compacted events, want 1: %v", got, err)
	}
	return nil
}

func publishAuto(ctx context.Context, q *queue.Queue, lane int64, events []queue.Event, want bool) error {
	results := make(chan error, len(events))
	for _, event := range events {
		go func() {
			added, err := q.PublishEvent(ctx, lane, event, 0)
			if err == nil && added != want {
				err = fmt.Errorf("event %s inserted=%v, want %v", event.ID, added, want)
			}
			results <- err
		}()
	}
	for range events {
		if err := <-results; err != nil {
			return err
		}
	}
	return nil
}

func consume(ctx context.Context, q *queue.Queue, lane int64, group string) error {
	seen := [count]bool{}
	for total := 0; total < count; {
		limit := batch
		if total == 0 {
			limit = 1
		}
		items, err := q.ConsumeEvents(ctx, lane, group, limit, queue.ClaimOptions{})
		if err != nil || len(items) == 0 || len(items)+total > count {
			return fmt.Errorf("unexpected claim size %d after %d deliveries: %v", len(items), total, err)
		}
		receipts := make([]queue.UUID, len(items))
		for i, item := range items {
			if len(item.Payload) != 256 {
				return fmt.Errorf("unexpected payload size for %s", item.ID)
			}
			index := int(binary.BigEndian.Uint32(item.Payload))
			if index >= count || seen[index] || item.ID != eventID(lane, index) || item.Type != eventType ||
				item.Attempt != 1 || !bytes.Equal(item.Payload, payload(index)) {
				return fmt.Errorf("unexpected delivery for index %d and ID %s", index, item.ID)
			}
			seen[index] = true
			receipts[i] = item.Receipt
		}
		got, err := q.AckEvents(ctx, lane, group, receipts)
		if err != nil || got != len(items) {
			return fmt.Errorf("acked %d events, want %d: %v", got, len(items), err)
		}
		total += got
	}
	item, err := q.ConsumeEvent(ctx, lane, group, queue.ClaimOptions{})
	if err != nil || item != nil {
		return fmt.Errorf("expected an empty queue after ACKs: %v", err)
	}
	if got, err := q.AckEvents(ctx, lane, group, []queue.UUID{{}}); err != nil || got != 0 {
		return fmt.Errorf("unknown receipt acknowledged %d events: %v", got, err)
	}
	return nil
}
