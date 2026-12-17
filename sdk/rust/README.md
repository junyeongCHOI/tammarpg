# tammarpg · PostgreSQL job queue for Rust

Run background jobs with Tokio and `tokio-postgres`. The Rust client shares
consumer groups with the [other tammarpg SDKs](https://github.com/junyeongCHOI/tammarpg/blob/main/README.md) on PostgreSQL 15+.
Install [the schema](https://github.com/junyeongCHOI/tammarpg/blob/main/sql/install.sql) as its owner
with `psql -X -v ON_ERROR_STOP=1 -f sql/install.sql`.

```toml
[dependencies]
tammarpg = { git = "https://github.com/junyeongCHOI/tammarpg.git" }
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
    let driver = tokio::spawn(connection);
    let queue = Queue::new(client);

    queue.create_lane(42).await?;
    queue.create_consumer_group(42, "workers", ConsumerGroupOptions::default()).await?;
    queue.publish_event(42, Event::new(Uuid::new_v4(), "text.input", b"hello"), None).await?;
    queue.process_events(42, "workers", |event| async move {
        println!("{}", String::from_utf8_lossy(&event.payload).to_uppercase());
        Ok::<_, std::convert::Infallible>(())
    }, ProcessOptions::default()).await?;

    drop(queue);
    driver.await??;
    Ok(())
}
```

- Use `publish_events` for up to 1,000 events in one commit. Reuse each event's
  UUID, type, contents and schedule to replay a publication. Lanes and
  subscription IDs use signed 64-bit integers. Payloads are bytes up to 16 MiB.
- Set `Event::scheduled_at` and consume with `ConsumeOptions { scheduled: true,
  ..Default::default() }`. A time to live starts at the scheduled time.
- `run_event_workers` polls ready lanes with bounded concurrency. Pass a
  `CancellationToken` to stop polling and wait for active batches to settle.
  Use `dead_letters`, `redrive_events` and `discard_events` for recovery.
- Shared Zstandard compression is the default. `Queue::with_compression` can
  select individual compression or disable writes of compressed payloads. All
  modes read existing individual and shared frames and preserve reserved bytes.
- Consumer policies apply per subscription. Use `create_group` and
  `attach_group` to share a rate limit across lanes. Run the repository's
  [maintenance jobs](https://github.com/junyeongCHOI/tammarpg/blob/main/README.md#operations) for timeouts and cleanup.
- `put_one`, `turn_one`, `ack_one` and `fail_one` expose the separate
  single-message queue. Keep the same codec settings when replaying a
  publication through that queue. Its database deduplication hashes stored bytes.
