# tammarpg · PostgreSQL job queue for Rust

Run background jobs with Tokio and `tokio-postgres`. The Rust client shares
consumer groups with the [other tammarpg SDKs](https://github.com/junyeongCHOI/tammarpg/blob/main/README.md) on PostgreSQL 15+.
Install [the schema](https://github.com/junyeongCHOI/tammarpg/blob/main/sql/install.sql) as its owner
with `psql -X -v ON_ERROR_STOP=1 -f sql/install.sql`.

```toml
[dependencies]
tammarpg = { git = "https://github.com/junyeongCHOI/tammarpg.git", tag = "v1.2.0" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Run this example as the schema owner. Set `DATABASE_URL` to the PostgreSQL
connection string. For deployments that require TLS, pass a TLS connector to
`postgres::connect`.

```rust,no_run
use tammarpg::{ConsumerGroupOptions, Event, ProcessOptions, Queue, Uuid};
use tammarpg::postgres::{self, NoTls};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("DATABASE_URL")?;
    let (client, connection) = postgres::connect(&url, NoTls).await?;
    let driver = tokio::spawn(async move {
        if let Err(error) = connection.await {
            eprintln!("PostgreSQL connection failed: {error}");
            return Err(error);
        }
        Ok(())
    });
    let queue = Queue::new(client);

    queue.create_lane(42).await?;
    queue.create_consumer_group(42, "workers", ConsumerGroupOptions::default()).await?;
    queue.publish_event(42, Event::new(Uuid::new_v4(), "text.input", b"hello"), None).await?;
    queue.process_events(42, "workers", |event| async move {
        println!("{}", String::from_utf8_lossy(&event.payload).to_uppercase());
        Ok::<_, std::convert::Infallible>(())
    }, ProcessOptions::default()).await?;

    queue.close().await?;
    drop(queue);
    driver.await??;
    Ok(())
}
```

- `publish_events` commits up to 1,000 events at once. Reuse an event's UUID,
  type, payload and schedule when retrying publication. Lanes and subscription
  IDs use signed 64-bit integers.
- Set `Event::scheduled_at` and read it with `ConsumeOptions { scheduled: true,
  ..Default::default() }`. A time to live starts at the scheduled time.
- `run_event_workers` polls ready lanes. Pass a `CancellationToken` to stop
  polling and settle active batches. Use `dead_letters`, `redrive_events` and
  `discard_events` for recovery.
- Use `create_group` and `attach_group` to share a rate limit across lanes. Run
  the [maintenance jobs](https://github.com/junyeongCHOI/tammarpg/blob/main/README.md#operations)
  for timeouts and cleanup.

## Text, byte ranges and scheduling

- `enqueue`, `consume`, `ack` and `fail` work with text messages.
  `enqueue_batch`, `consume_batch` and `ack_batch` operate on a batch.
  `turn` and `turn_shard` acknowledge the previous ticket and claim the next
  message in one statement. `with_fast_single(true)` selects the single-item
  SQL path for supported text and scheduled calls.
- `enqueue_block` and `send_at_block` publish fixed byte blocks.
  `enqueue_buffered` and `send_at_batch` publish individual UUIDs that share
  storage. `send_at` schedules one UUID. Use `consume_block`,
  `consume_buffered`, `consume_scheduled` or `wait_scheduled` to claim ranges.
  `turn_scheduled` and `turn_block_shard` also settle the previous range.
  Read payloads with `block.body(index)` and settle them with `ack_block`,
  `ack_item` or `fail_item`.
- `buffered` and `buffered_at` provide per-lane enqueue buffers. Call
  `BufferedLane::process` with a handler that accepts an event UUID and bytes.
  The handler settles one range per call.
- `put_one`, `put_one_batch`, `turn_one`, `ack_one` and `fail_one` use the
  separate single-message byte queue. Use `shard_for` to locate a known UUID.
  For text, buffered and single-message queues, keep codec settings stable
  across retries because those queues identify payloads by their stored bytes.

## Batching, connections and worker capacity

Enable `with_auto_batch(AutoBatchOptions::default())?` to group concurrent
`publish_event`, `enqueue`, `put_one` and `send_at` calls. Each call resolves
after its own insert result is known. The default `max_items` is 64.
Up to eight matching full frames can share one PostgreSQL transaction within
the byte limit. Set a larger `max_items` to collect more events before sending.
Use `flush` for accepted sends and
`close` to stop background pollers and wait for pending handlers and
publications.

The default codec uses shared Zstandard frames for eligible event batches
and compresses other payloads separately when worthwhile. Configure
`CompressionOptions` to set the compression level, threshold, savings and
maximum payload size. `Compression::Disabled` reads compressed data and
escapes reserved prefixes while storing new payloads without compression.
`Compression::Off` uses the raw wire mode of the other SDKs.

`with_single_concurrency` sets the cap for direct single publishes per lane
and single claims and ACKs per consumer subscription. The default cap is two.
Pass PostgreSQL clients to `with_producer_connections(clients, depth)` for a
dedicated producer pool with a per-connection pipeline limit. Use
`with_pipeline_depth(depth)` to cap the producer pipeline on the primary
connection or adjust the cap on previously configured producer clients.
Drive every connection future and report its result from the driver task
to observe errors while a connection is idle, as in the example above.

Use `run_workers` for adaptive polling over the 16 shards or
`run_adaptive_event_workers` for consumer groups. `WorkerPoolOptions` accepts
capacity and backlog observations via `read_load`. For Aurora Serverless, use
`aurora_writer_load` with your CloudWatch metric callback to share a cached
writer-capacity reading. The callback can use your existing AWS transport and
request deadline.
