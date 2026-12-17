![tammarpg](assets/tammarpg.png)

**English** · [한국어](README.ko.md) · [简体中文](README.zh-CN.md) · [日本語](README.ja.md)

# tammarpg · PostgreSQL job queue

**Millions of jobs/sec.**

PostgreSQL. 1 vCPU. No Redis.

[3,374,195 jobs/sec](#benchmarks) in the SQL benchmark with 4-byte IDs, 1,000 jobs per block and eight blocks per transaction. PostgreSQL and one C client shared a single vCPU.

tammarpg runs background jobs on PostgreSQL 15+. Schedule jobs, retry failures and limit how many jobs workers take across queues. Workers in one consumer group split the work. Separate groups can process the same event independently, with one stored copy of the payload.

[Node.js (TypeScript)](#getting-started-with-nodejs) · [Bun](sdk/bun/README.md) · [Go](sdk/go/README.md) · [Python](sdk/python/README.md) · [Rust](sdk/rust/README.md) · [FAQ](#faq) · [Benchmarks](#benchmarks)

Go, Python and Rust connect directly to PostgreSQL with their own drivers. All five SDKs support single jobs, batches, scheduled delivery, consumer groups and workers that adjust concurrency to the load.

Node.js, Bun and Python batch concurrent publishes by default. In Go, set `Options.AutoBatch`. In Rust, use `with_auto_batch`. The default batch closes at 64 jobs or after 2 ms, whichever comes first.

## Getting started with Node.js

Use PostgreSQL 15 or later and Node.js 22.15+ on the 22.x line, or 23.8+. Run this once in a Node.js project as the database owner. Set `PGHOST`, `PGPORT` and `PGUSER` for the writer. A lane is a numbered queue. The following commands create lane 42.

```sh
npm install git+https://github.com/junyeongCHOI/tammarpg.git#main
export PGDATABASE=tammar_demo
createdb "$PGDATABASE"
psql -X -v ON_ERROR_STOP=1 -f node_modules/tammarpg/sql/install.sql
psql -X -c 'INSERT INTO tammarpg.lane (lane_id) VALUES (42)'
```

Save this as `demo.mjs` and run `node demo.mjs`. Both groups subscribe to `text.*` before you publish `hello` once. The `uppercase` group prints `HELLO` and the `length` group prints `5`.

```js
import { randomUUID } from 'node:crypto'
import { Queue } from 'tammarpg'

const queue = new Queue()
try {
  await queue.createConsumerGroup(42, 'uppercase', { filters: ['text.*'], maxRetries: 3 })
  await queue.createConsumerGroup(42, 'length', { filters: ['text.*'] })

  await queue.publishEvent(42, {
    eventId: randomUUID(),
    type: 'text.input',
    payload: Buffer.from('hello')
  }, 60_000)

  await queue.processEvents(42, 'uppercase', event => {
    console.log(event.payload.toString().toUpperCase())
  })
  await queue.processEvents(42, 'length', event => {
    console.log(event.payload.toString().length)
  })
} finally {
  await queue.close()
}
```

For large compressed batches on macOS or Linux, `npm --prefix node_modules/tammarpg run build:native` builds an optional Node-API module that hashes many payloads in one call. Building it requires Python and a C toolchain. Node.js uses its built-in hashing if the module is unavailable or `TAMMARPG_NATIVE=0` is set.

## Run workers across queues

`processEvents` handles one batch from a specific queue and returns. `runEventWorkers` keeps polling queues that have a consumer group with the given name. This example processes up to eight batches at a time, with up to 64 jobs per batch.

```js
import { Queue, runEventWorkers } from 'tammarpg'

const queue = new Queue({ max: 12 })
const stop = new AbortController()
process.once('SIGTERM', () => stop.abort())

try {
  await runEventWorkers(queue, 'uppercase', (event, lane) => {
    console.log(lane, event.payload.toString().toUpperCase())
  }, { signal: stop.signal, max: 8, limit: 64 })
} finally {
  await queue.close()
}
```

- **Scheduling** — Set `scheduledAt` to a JavaScript `Date` and run a separate pool with `scheduled: true`. The last argument to `publishEvent` is the lifetime in milliseconds. For scheduled events it starts at the scheduled time.
- **Retries** — A successful handler acknowledges the event. A failure or a missing acknowledgment after 15 minutes uses the group's retry policy. The default is zero retries. Inspect exhausted deliveries with `deadLetters`. Handler errors stop the pool after in-flight work finishes and reject its promise.
- **Rate limits** — Choose any group key, such as `shared`. Keys are case-sensitive and must be 1–256 UTF-8 bytes, with no control characters or leading or trailing whitespace. Use `createGroup('shared', 500)` and `attachGroup(42, 'shared')` to share 500 claims per second across attached queues. `pauseGroup` stops new claims while publishing continues. `resumeGroup` restarts them.

## Operations

Run the following commands independently as needed. The first grants event access across lanes to two existing, trusted service roles. The second registers maintenance as the schema owner and requires pg_cron 1.5+ preloaded on `postgres` with background workers enabled.

```sh
psql -X -v publisher=app_publisher -v worker=app_worker -f node_modules/tammarpg/sql/grant.sql
psql -X -f node_modules/tammarpg/sql/cron/register.sql
```

Without pg_cron, schedule `CALL tammarpg.cron_groups()` every second and `CALL tammarpg.cron_maintenance(1,6,24,0)` every minute. Use separate autocommit sessions. These jobs handle timeouts, release payloads and prune history. Unresolved dead letters retain their payloads.

On Aurora Serverless, pass `auroraWriterLoad(...)` as the pool's `readLoad` callback. It reads the writer's capacity from CloudWatch. Tune `workersPerUnit` and `max` against processing latency and available connections.

## FAQ

### Does tammarpg require Redis or a PostgreSQL extension?

No. PostgreSQL stores the jobs and application workers run them. You can use `pg_cron` for [maintenance](#operations) or schedule the same SQL calls yourself.

### Can I publish in Go and consume in Python?

Yes. Create the consumer group before publishing. All five SDKs use the same tables and payload format, including compressed batches. Node.js and Bun share the TypeScript API.

### Can a job run twice?

Yes. If a worker finishes a job but stops before acknowledging it, a consumer group with retries enabled can run it again. Use `eventId` to detect completed work. When retrying a publish, keep the same ID and contents. By default, tammarpg retains IDs for at least 24 hours after completion.

## Benchmarks

### Fixed blocks in SQL

PostgreSQL 17.12 and one C client using `libpq` shared **1 vCPU and 1 GiB total** in a Linux arm64 container on an Apple M5. The client used the [fixed-block SQL API](sql/batches/blocks.sql) at [7f4493f](https://github.com/junyeongCHOI/tammarpg/commit/7f4493ff7b248ffb56efc8df3614ebeaee276fa5). Each block contained 1,000 distinct binary job IDs. Each cycle committed three times, once for `enqueue_block`, once for `consume_block` and once for `ack_block`. The client verified every byte before acknowledging the blocks. Both `fsync` and `synchronous_commit` were on.

| ID size | Blocks per transaction | Jobs per run × runs | Median jobs/s | Range (jobs/s) |
| ---: | ---: | ---: | ---: | ---: |
| 4 B | 1 | 1,024,000 × 5 | **1,943,353** | 1,910,299–1,989,951 |
| 4 B | 8 | 4,096,000 × 7 | **3,374,195** | 3,174,283–3,854,575 |
| 16 B | 8 | 4,096,000 × 7 | **3,433,442** | 1,249,231–3,606,334 |

In a longer run at eight blocks per transaction, the client verified and acknowledged 32,768,000 four-byte IDs in **12.66 seconds** (2,588,657 jobs/s). The 16-byte runs varied widely. Dividing all jobs by total elapsed time across those seven runs gives 1,977,944 jobs/s.

These rates include enqueue, claim, byte comparison and acknowledgment after warm-up. They exclude application work. Fixed blocks support at most one delivery per job. Use consumer groups for automatic retries or multiple subscriptions.

### Consumer groups in Node.js

The following Node.js measurements use the consumer group API at [4732a68](https://github.com/junyeongCHOI/tammarpg/commit/4732a687f209dfe3ff504d0c24c8875beb6e244b). The 512-job batch test reached **232,237 completed jobs/s** with 256-byte payloads.

**One publisher, one consumer and one PostgreSQL server, each limited to 1 vCPU and 1 GiB of memory.** We ran Node.js 22.23.2 and PostgreSQL 17.12 in local Linux arm64 containers on an Apple M5. Each job in the single queue carried 256 bytes of random Base64 text. Both libraries used the same PostgreSQL write-ahead log setting (`max_wal_size = 6GB`).

We started publishing and consuming together and counted **completed jobs per second** until all publishes and acknowledgments finished. Both libraries used durable writes and a pool of up to 10 database connections per publisher and consumer. The runs excluded external service calls, retries, rate limits and periodic cleanup.

#### Single calls and batches of 64

The consumer called tammarpg’s `consumeEvents` and `ackEvents` (or `consumeEvent` and `ackEvent` for single jobs) and pg-boss’s `fetch` and `complete` directly.

Each run processed 8,192 immediate jobs after warm-up with automatic batching off. We report medians of eight runs, except for tammarpg with 64 single calls in flight, where we used 24 runs because results varied more. Each process had up to 1 or 64 single calls in flight. In bulk mode the publisher sent 64 jobs per call and the consumer claimed and acknowledged up to 64 at a time.

With 64 single calls in flight, each `Queue` instance runs up to two publish queries per queue by default. Claims and ACKs share a separate limit of two per subscription. Set `singleConcurrency` to change both limits. Each call commits separately.

| Library | Single · 1 in flight | Single · 64 in flight | Bulk × 64 |
| --- | ---: | ---: | ---: |
| tammarpg 1.0.0 | **3,093** | **3,808** | **90,427** |
| pg-boss 12.42.1 | 1,752 | 790 | 28,856 |

#### Automatic batching and memory

Auto 64 and Auto 512 use 64 and 512 concurrent `publishEvent` calls. Bulk 512 uses one `publishEvents` call. The consumer requested up to the same number of jobs per read. We started fresh processes five times per mode. Each time, we warmed up and ran five trials of 65,536 jobs. Rates are medians of the 25 trials per mode.

The SDK groups up to 64 payloads and uses Zstd when it saves enough space. In this test, it wrote 512 events as eight compressed groups in one SQL statement. The consumer read one row per group and unpacked it into individual messages. When all 64 receipts are present in order, the SDK sends only the first receipt per group to acknowledge them.

| Publishing mode | Jobs/s | DB queued | DB after cleanup | Publisher RSS | Consumer RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| tammarpg · Auto 64, no compression | 90,522 | 28.5 | 11.1 | 149.2 | 79.7 |
| tammarpg · Auto 64 | 84,731 | 25.6 | 11.3 | 157.8 | 83.1 |
| tammarpg · Auto 512 | 198,050 | 25.7 | 11.3 | 166.1 | 86.6 |
| tammarpg · Bulk 512 | **232,237** | 25.9 | 11.3 | 172.0 | 86.8 |
| pg-boss · Bulk 512 | 38,017 | 30.8 | 32.1 | 162.7 | 95.2 |

Sizes and memory are in MiB.

- **DB queued / after cleanup** measures disk space for queue data tables and indexes in a separate run with all 65,536 jobs waiting, then after processing and reclaiming unused space with `VACUUM FULL`. tammarpg released payloads and kept deduplication records, which default to 24 hours of retention. We configured pg-boss to keep complete job records for 24 hours.
- **RSS** is peak resident memory per process, reported as the median across fresh processes (21 runs for Auto 512 and seven for each other mode). Publisher memory includes the prebuilt input.

### 40,000 queues

We ran Node.js 22.21.1 and PostgreSQL 17.12 directly on the same Mac, outside the containers. We started a fresh database and new processes for each of three runs. Processing and cleanup times are separate medians.

We divided 40,000 queues into 200 groups of 200. We published 2,097,152 events to each of two queues and paused and resumed individual queues or entire groups 12 times in total. Another 12,800 jobs expired across 200 other queues.

We sent compressible 224-byte payloads in batches of 256 and consumed up to 64 at a time. All 4,194,304 events completed in **14.66 seconds** with no missing or duplicate deliveries. Cleaning up the remaining payloads took another 1.54 seconds.

Publishing and consumption ran in one process. We sampled its RSS every 100 ms. The median of the three observed peaks was **165.8 MiB**.
