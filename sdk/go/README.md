# tammarpg · PostgreSQL job queue for Go

Run background jobs with `pgx` on Go 1.25+ and PostgreSQL 15+. The Go client shares consumer groups with the [other tammarpg SDKs](../../README.md). Install the [database schema](../../sql/install.sql) as the database owner, then add the Go module.

```sh
go get github.com/junyeongCHOI/tammarpg/sdk/go@main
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
		ID: tammarpg.NewUUID(), Type: "text.input", Payload: []byte("hello"),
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

- `PublishEvents` writes up to 1,000 events atomically. Reuse the same UUID and original bytes on retries. Set `ScheduledAt` to schedule an event and use `ClaimOptions{Scheduled: true}` on scheduled consumers. A zero TTL means no expiry.
- Use `ConsumeEvents`, `AckEvents`, and `FailEvents` for explicit claims and settlement. `RunEventWorkers` polls ready lanes until its context is canceled or processing fails, then lets active batches finish and settle.
- Manage per-subscription rate limits, shared lane quotas, pauses, hibernation, and dead-letter recovery with the queue's administration methods. Use database [maintenance](../../README.md#operations) to process timeouts and retention.
- Payloads are bytes, including empty and non-UTF-8 data, up to 16 MiB each. Reads accept raw payloads, escaped payloads, and individual or shared Zstandard frames from the TypeScript SDK. Eligible writes are compressed by default. Set `Options{DisableCompression: true}` to write uncompressed payloads.
- For independent, single-message queues, use `PutOne`, `TurnOne`, `AckOne`, and `FailOne`. Use `ShardFor` to find a message's shard. Preserve the payload encoding when replaying an ID in this queue.
