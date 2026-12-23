# tammarpg · PostgreSQL job queue for Go

Run background jobs with `pgx` on Go 1.25+ and PostgreSQL 15+. The Go client shares consumer groups with the [other tammarpg SDKs](../../README.md). Install the [database schema](../../sql/install.sql) as the database owner, then add the Go module.

```sh
go get github.com/junyeongCHOI/tammarpg/sdk/go@v1.8.0
```

`Open` accepts a PostgreSQL connection string. An empty string uses the standard `PG*` environment variables. Run the setup calls in the example with the schema owner's credentials.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/junyeongCHOI/tammarpg/sdk/go"
)

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	q, err := tammarpg.Open(ctx, "", tammarpg.Options{})
	if err != nil {
		return err
	}
	defer q.Close()

	const lane int64 = 42
	if err := q.CreateLane(ctx, lane); err != nil {
		return err
	}
	if _, err := q.CreateConsumerGroup(ctx, lane, "print", tammarpg.ConsumerGroupOptions{
		Filters: []string{"text.*"}, MaxRetries: 3,
	}); err != nil {
		return err
	}
	_, err = q.PublishEvent(ctx, lane, tammarpg.Event{
		ID: tammarpg.NewUUIDv7(), Type: "text.input", Payload: []byte("hello"),
	}, time.Minute)
	if err != nil {
		return err
	}
	_, err = q.ProcessEvents(ctx, lane, "print", func(_ context.Context, e tammarpg.DeliveredEvent) error {
		fmt.Println(string(e.Payload))
		return nil
	}, tammarpg.ProcessOptions{})
	return err
}
```

## Publishing and consuming

Reuse the same UUID and payload on retries. A zero TTL means no expiry. For a scheduled job, the TTL starts at its scheduled time. A zero receipt timeout uses 15 minutes.

| Delivery | Publish | Receive and settle |
| --- | --- | --- |
| Consumer groups | `PublishEvent`, `PublishEvents` | `ProcessEvents` or `ConsumeEvents`, `AckEvents`, `FailEvents` |
| Independent bytes | `PutOne` | `TurnOne`, `AckOne`, `FailOne` |
| Text | `Enqueue`, `EnqueueBatch` | `Consume`, `ConsumeBatch`, `Ack`, `AckBatch`, `Fail` |
| Fixed blocks | `EnqueueBlock`, `SendAtBlock` | `ConsumeBlock`, `ConsumeScheduled` with `Fixed: true` |
| One UUID per item | `EnqueueBuffered`, `SendAt`, `SendAtBatch`, `SendAtTimes` | `ConsumeBuffered`, `ConsumeScheduled`, `WaitScheduled` |

- `PublishEvents` commits up to 1,000 events atomically. Set `ScheduledAt` and use `ClaimOptions{Scheduled: true}` for scheduled events. Use `DeadLetters`, `RedriveEvents`, and `DiscardEvents` to manage exhausted retries. `MaxRetries: UnlimitedRetries` never gives up. `CancelEvent(ctx, lane, group, id)` withdraws a waiting event, from every group when `group` is empty, and returns `Processing` without changing anything while a worker holds it.
- `Turn`, `TurnOne`, `TurnShard`, `TurnBlockShard`, and `TurnScheduled` acknowledge the previous receipt and claim the next job in one query. Pass `nil` to start. Keep the lane and delivery mode constant. Use `ShardFor` or `WorkerShards` to select shards.
- `Block.Body(i)` decodes only the requested item. `EventID(i)`, `AckItem`, and `FailItem` use the same zero-based index within the received range. Use `AckBlock` when the entire range succeeds. `WaitScheduled` respects context cancellation and uses the database clock.
- `q.Buffered(lane, options)` and `q.BufferedAt(lane, at, options)` group concurrent `Enqueue` calls. `Process` handles one range, settling each item separately if a handler fails. Call `Close(ctx)` when done.

## Topics and required consumers

A topic is a lane named by a path of any depth, such as `orders:kr:paid`. `Topic(ctx, path)` returns its lane and creates it on first use. Rules set on a prefix apply to every topic below it, including topics created later, and are resolved when the topic or rule is created. Publishing and claiming cost the same as on a numbered lane.

```go
// Build a set once and reuse it. Validation and sorting happen only here.
var auditors = tammarpg.MustRequiredConsumers("ledger", "fraud")

func route(ctx context.Context, q *tammarpg.Queue) error {
	all := tammarpg.ConsumerGroupOptions{}
	if _, err := q.CreateSubscription(ctx, "ledger", []string{"orders:**"}, all); err != nil {
		return err
	}
	if _, err := q.CreateSubscription(ctx, "kr-billing", []string{"orders:kr:*", "~^orders:(jp|tw):paid$"}, all); err != nil {
		return err
	}
	if err := q.SetTopicLimit(ctx, "orders:kr", 500, 1, 0); err != nil { // 500 claims per second
		return err
	}
	if err := q.SetTopicWeight(ctx, "orders:vip", 4); err != nil { // four times the worker turns
		return err
	}
	lane, err := q.Topic(ctx, "orders:kr:paid")
	if err != nil {
		return err
	}
	_, err = q.PublishEvent(ctx, lane, tammarpg.Event{
		ID: tammarpg.NewUUIDv7(), Type: "order.paid", Payload: []byte(`{"id":7}`), Required: auditors,
	}, 0)
	return err
}
```

- In a pattern, `*` matches one segment, `**` any number of segments, and `*` inside a segment matches part of it. A pattern that starts with `~` is a PostgreSQL regular expression. Anchor it with literal text, as in `~^orders:(kr|jp):`, so that new topics outside that prefix skip it. `CreateSubscription` returns how many existing topics it subscribed. `DropSubscription` stops matching new topics and keeps existing groups.
- `Event.Required` names up to 64 consumers that must receive the event even if their group does not exist yet. The event and its payload wait until `CreateConsumerGroup` registers that name, even after other groups acknowledge it. Every event in one `PublishEvents` call must name the same set. The zero value names none.
- `SetTopicLimit(ctx, prefix, capacity, windowSeconds, quantum)` caps claims across every topic and consumer below the prefix. Nested limits all apply. `ClearTopicLimit` removes one.
- `PauseTopic(ctx, prefix, group)` stops claims for one consumer, or all of them with `""`, while publishing continues. `ResumeTopic` lifts only holds set on that exact prefix, and never a `PauseConsumerGroup` hold or a pending registration.
- `DropEvents(ctx, lane, DropEventsOptions{...})` and `DropTopicEvents` discard queued and dead-lettered events but not those a worker holds, and return the count. `DropConsumerGroup(ctx, lane, group, 0)` removes a group and its backlog. Stop naming the group in `Required` first, or the next publish reserves the name again.
- `RunEventWorkers` gives each ready lane `Burst × weight` batches per turn. Set weights with `SetTopicWeight` (0 clears it) or `SetLaneWeight`. `TopicLanes` lists topics in path order.

## Throughput and shutdown

- Singles send immediately by default. Set `Options{AutoBatch: &tammarpg.AutoBatchOptions{}}` to group concurrent calls by lane, API, TTL, and required consumers. The defaults are 64 items or 2 ms. Compatible full frames can share a request. Each caller gets its own insertion result. Pending limits include in-flight writes and return `ErrCapacity` when full.
- `PipelineDepth` above one pipelines independent producer commits. Reserve at least one pool connection for consumers. `FastSingle` selects the optimized text and scheduled single-item functions. `SingleConcurrency` bounds competing single-event operations.
- The default codec packs matching events into shared Zstandard frames. The default limit is 16 MiB per message. Set `Compression.Mode` to `Individual`, `DecodeOnly`, or `Raw` to change encoding. Use `Raw` only with peers that also bypass the codec. Keep the encoding stable when replaying a text, byte or block UUID.
- A claim fails each event whose payload cannot be decoded and returns the others, so `ConsumeEvents` may return none. The failed event follows the retry policy, and `DeadLetters` lists it with `PayloadError` set.
- `RunEventWorkers` polls ready lanes. With `WorkerOptions.Sleep`, it stops all queries after 250 ms without events, until the next due time or a notification. Each call then holds one connection outside the pool, which must support `LISTEN`. Set `WorkerOptions.Pool.ScalingOptions` to vary concurrency. Supply `Pool.ReadLoad` and `Pool.OnSample` for capacity and metrics. `AuroraWriterLoad` adapts your CloudWatch callback. `RunWorkers` runs a custom shard handler.
- Use group methods for rates, pauses, and hibernation. Schedule [database maintenance](../../README.md#operations) for timeouts and retention.
- `Flush(ctx)` waits for accepted batches. Canceling a waiting producer can leave its write in flight. Retry with the original UUID. `Shutdown(ctx)` drains buffered writes and active handlers, then closes the pool. `Close()` waits without a deadline.
