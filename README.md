![tammarpg](assets/tammarpg.png)

**English** · [한국어](README.ko.md) · [简体中文](README.zh-CN.md) · [日本語](README.ja.md)

# tammarpg · PostgreSQL job queue

**Millions of jobs/sec.**

PostgreSQL. 1 vCPU. Just SQL

The [SQL benchmark](#benchmarks) completed **3,374,195 jobs/s** with PostgreSQL and one client sharing a single vCPU. It used 4-byte IDs in blocks of 1,000, eight blocks per transaction. [SDK benchmarks](#sdk-throughput-and-memory) use 256-byte payloads.

tammarpg is a PostgreSQL job queue for Node.js, Bun, Go, Python and Rust. Schedule background jobs, retry failures and share rate limits across queues. Workers in a consumer group split the work. Multiple groups can read the same event independently while PostgreSQL stores the payload once. Topics such as `orders:kr:paid` take subscriptions, rate limits, pauses and weights by prefix.

[Node.js (TypeScript)](#getting-started-with-nodejs) · [Bun](sdk/bun/README.md) · [Go](sdk/go/README.md) · [Python](sdk/python/README.md) · [Rust](sdk/rust/README.md) · [FAQ](#faq) · [Benchmarks](#benchmarks)

All five SDKs connect directly to PostgreSQL 15+. Node.js, Bun and Python batch concurrent publishes by default. Enable this with `Options.AutoBatch` in Go or `with_auto_batch` in Rust. The default batch closes at 64 jobs or 2 ms.

## Getting started with Node.js

Use PostgreSQL 15 or later and Node.js 22.15+ on the 22.x line, or 23.8+. Run this once in a Node.js project as the database owner. Set `PGHOST`, `PGPORT` and `PGUSER` for the writer. A lane is a numbered queue. The following commands create lane 42.

```sh
npm install git+https://github.com/junyeongCHOI/tammarpg.git#v1.8.0
export PGDATABASE=tammar_demo
createdb "$PGDATABASE"
psql -X -v ON_ERROR_STOP=1 -f node_modules/tammarpg/sql/install.sql
psql -X -c 'INSERT INTO tammarpg.lane (lane_id) VALUES (42)'
```

Save this as `demo.mjs` and run `node demo.mjs`. Both groups subscribe to `text.*` before you publish `hello` once. The `uppercase` group prints `HELLO` and the `length` group prints `5`.

```js
import { Queue, uuidv7 } from 'tammarpg'

const queue = new Queue()
try {
  await queue.createConsumerGroup(42, 'uppercase', { filters: ['text.*'], maxRetries: 3 })
  await queue.createConsumerGroup(42, 'length', { filters: ['text.*'] })

  await queue.publishEvent(42, {
    eventId: uuidv7(),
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
- **Retries** — A successful handler acknowledges the event. A failure or a missing acknowledgment after 15 minutes uses the group's retry policy. The default is zero retries. `maxRetries` takes 0–100, or `null` to retry until the event succeeds or its lifetime ends. Inspect exhausted deliveries with `deadLetters`. Handler errors stop the pool after in-flight work finishes and reject its promise.
- **Cancel one event** — `cancelEvent(lane, eventId)` withdraws an event that waits for its first attempt, its scheduled time or a retry, and returns `'cancelled'`. If any group's worker holds it, nothing changes and the result is `'processing'`. `'not_waiting'` means finished, expired, a dead letter or unknown. A group name as the third argument cancels it for that group only. The ID stays used, so publishing it again does nothing.
- **Rate limits** — Choose any group key, such as `shared`. Keys are case-sensitive and must be 1–256 UTF-8 bytes, with no control characters or leading or trailing whitespace. Use `createGroup('shared', 500)` and `attachGroup(42, 'shared')` to share 500 claims per second across attached queues. `pauseGroup` stops new claims while publishing continues. `resumeGroup` restarts them.

## Topics and required consumers

A topic is a lane named by a path of any depth, such as `orders:kr:paid`. `topic(path)` returns its lane and creates it on first use. Subscriptions, limits, holds and weights set on a prefix apply to every topic below it, including topics created later. tammarpg resolves them when a topic or rule is created, so publishing and claiming cost the same as on a numbered lane.

```js
await queue.createSubscription('ledger', ['orders:**'])
await queue.createSubscription('kr-billing', ['orders:kr:*', '~^orders:(jp|tw):paid$'])
await queue.setTopicLimit('orders:kr', 500)   // 500 claims per second below orders:kr
await queue.setTopicWeight('orders:vip', 4)    // four times the worker turns

const lane = await queue.topic('orders:kr:paid')
await queue.publishEvent(lane, {
  eventId: uuidv7(),
  type: 'order.paid',
  payload: Buffer.from('{"id":7}'),
  required: ['ledger', 'fraud']   // kept for fraud until it registers
})
```

- **Patterns** — `*` matches one segment, `**` any number of segments, and `*` inside a segment matches part of it, as in `ord*`. A pattern that starts with `~` is a PostgreSQL regular expression. Anchor it with literal text, as in `~^orders:(kr|jp):`, so that new topics outside that prefix skip it. `dropSubscription(group)` stops matching new topics and keeps existing groups.
- **Late consumers** — A group receives events published after it exists, and a worker that starts later continues from the oldest unacknowledged event. Name a consumer in `required` when it must receive an event even if its group does not exist yet. The event and its payload wait until `createConsumerGroup` registers that name, even after other groups acknowledge it.
- **Limits** — `setTopicLimit(prefix, capacity, windowSeconds)` caps claims across every topic and consumer below the prefix. Nested limits all apply, so `orders` at 1,000 and `orders:kr` at 100 hold Korea to 100 of the shared 1,000. `clearTopicLimit(prefix)` removes one.
- **Pause, resume and drop** — `pauseTopic(prefix, group?)` stops claims for one consumer or all of them while publishing continues. Holds from `pauseTopic`, `pauseConsumerGroup` and a pending registration are separate, so resuming one never lifts another. `dropEvents(lane, { group, types })` and `dropTopicEvents(prefix, ...)` discard queued and dead-lettered events but not those a worker holds. `dropConsumerGroup(lane, group)` removes a group and its backlog. Stop naming the group in `required` first, or the next publish reserves the name again.
- **Fair turns** — `runEventWorkers` rotates across ready lanes and gives each lane `burst × weight` batches per turn. `setTopicWeight(prefix, null)` removes a weight, and `setLaneWeight` sets one on a numbered lane. Publish independent streams to separate topics so a burst on one does not delay the others.
- **Idle workers** — A worker pool with nothing to do looks for events every 25 ms, about 2,200 queries a minute. With `maxIdleMs: 1000`, each empty look doubles the delay up to one second, about 60 queries a minute, and the first event after a quiet spell can wait that long. Go calls it `MaxIdleWait`, Python `max_idle_delay` and Rust `Queue::with_max_idle`.
- **Sleeping workers** — With `sleep: true`, a pool that finds nothing for 250 ms stops sending queries. It wakes at the next scheduled time, retry or lease end, or when PostgreSQL notifies it of a publish, redrive, resume or limit change. The queue opens one connection outside its pool to listen on. That connection must reach PostgreSQL directly or through a session-mode pooler, because `LISTEN` does not work in transaction mode. Go calls it `WorkerOptions.Sleep`, Python `sleep=True` and Rust `Queue::with_sleep`.

## Use your application's connections

`EventQueue` runs consumer-group calls on a connection you already have, such as `Bun.sql`. It opens no pool, starts no timer and never loads `pg`. Inside a transaction, publishing and acknowledging commit or roll back with your own writes. Transactions must use `READ COMMITTED`, the PostgreSQL default.

```js
import { sql } from 'bun'
import { EventQueue, uuidv7 } from 'tammarpg/event-queue'

await sql.begin(async tx => {
  await tx`INSERT INTO orders (id) VALUES (7)`
  await new EventQueue(tx).publishEvent(42, { eventId: uuidv7(), type: 'order.paid', payload: Buffer.from('7') })
})

const queue = new EventQueue(sql)
let timer
async function run() {   // also call it after a publish commits
  clearTimeout(timer)
  let wait = 5_000   // delay after a database error
  try {
    for (const scheduled of [false, true]) {
      for (const event of await queue.consumeEvents(42, 'billing', 10, { scheduled })) {
        try {
          await sql.begin(async tx => {
            await tx`UPDATE orders SET billed = true WHERE id = ${event.payload.toString()}`
            if (!await new EventQueue(tx).ackEvent(42, 'billing', event.receipt)) throw new Error('lease ended')
          })
        } catch (error) {
          await queue.failEvent(42, 'billing', event.receipt, String(error).slice(0, 500))
        }
      }
    }
    const waits = [await queue.eventWaitMs(42, 'billing'), await queue.eventWaitMs(42, 'billing', true)]
    wait = Math.min(...waits.map(ms => ms ?? Infinity))
  } catch (error) {
    console.error(error)
  }
  if (wait < Infinity) timer = setTimeout(run, Math.max(100, wait))
}
```

- **Connections** — Pass any handle whose `unsafe(text, values)` resolves to row objects. For `pg`, use `{ unsafe: (text, values) => client.query(text, values).then(r => r.rows) }`.
- **Batches** — `publishEvents(lane, events)` publishes up to 1,000 events in one round trip, all or none, and returns whether each was new. They must name the same `required` consumers. Eight or more events, all of one type and time, are stored in packs of up to 64. A read whose `limit` is below a pack's size splits it into rows, which costs more than reading events published one by one, so read with a `limit` of 64 or more.
- **No polling** — `eventWaitMs` returns the milliseconds until a read can return an event, counting schedules, retries, expired leases and rate limits. It covers immediate events unless its third argument is `true`, so read and time scheduled events separately. `null` means nothing will come due by itself. A lease with no retries left does not count; check `deadLetters` for it. Wake sleeping workers after you publish, redrive, register a required group, resume or raise a limit. `failEvent` brings a retry forward, so the worker that calls it must reset its own timer. An event locked by another open transaction counts as ready, so wait at least 100 ms after an empty read and longer after each one that follows.
- **One statement per step** — `nextEvents(lane, group, limit, { receipts })` acknowledges `receipts`, claims immediate and scheduled events, oldest due first, and returns `waitMs` when there are none. Under a rate limit it leaves the claim to the next call, so an acknowledgement never waits for it. If you call it with `receipts` inside your transaction, that commit also starts the next leases. If the transaction rolls back, drop the events it returned.
- **Aborted transactions** — Publishing throws, which aborts your transaction, when no group on the lane accepts the event type or when the ID already has other contents. Stop a group's workers before `dropConsumerGroup`, because it can deadlock with a transaction that acknowledges and then publishes.
- **Install from a migration** — `sql/install-events.sql` holds only the event tables and functions and needs no psql. Run it as the owner in one transaction, create lanes and groups, then run `SELECT tammarpg.grant_events('app_role')`. The role can then publish, consume, create groups, redrive, discard and cancel on every lane. For an existing install of 1.5.1 or later, [upgrade](#upgrade-from-151-or-later) instead and then run the same grant.
- **Maintenance** — An events-only install needs no pg_cron or per-second job, because expired leases return to the queue on the next read that finds nothing ready, or in `maintain()`. Call `maintain()` periodically, for example once a day, to delete finished events and IDs completed more than 24 hours ago. It never deletes dead letters.

## Operations

Run the following commands independently as needed. The first grants event access across lanes to two existing, trusted service roles. The second registers maintenance as the schema owner and requires pg_cron 1.5+ preloaded on `postgres` with background workers enabled.

```sh
psql -X -v publisher=app_publisher -v worker=app_worker -f node_modules/tammarpg/sql/grant.sql
psql -X -f node_modules/tammarpg/sql/cron/register.sql
```

Without pg_cron, schedule `CALL tammarpg.cron_groups()` every second and `CALL tammarpg.cron_maintenance(1,6,24,0)` every minute. Use separate autocommit sessions. These jobs handle timeouts, release payloads and prune history. Unresolved dead letters retain their payloads. An event whose payload cannot be decoded follows its group's retry policy, and `deadLetters` lists it with `payloadError` set.

### TLS

If the connection crosses a network you do not control, encrypt it and verify the server's certificate. Without these settings a driver may connect in plain text or accept any certificate. To make the server refuse plain connections, use `hostssl` entries in `pg_hba.conf`.

| Driver | Setting |
| --- | --- |
| `pg` | `sslmode=verify-full` in the connection string, or `ssl: true` in the options |
| `Bun.sql` | `sslmode=verify-full` in the URL. `tls: true` encrypts but accepts any certificate |
| pgx | `sslmode=verify-full` in the connection string or `PGSSLMODE=verify-full` |
| asyncpg | `Queue.connect(dsn, ssl=ssl.create_default_context())` |
| `tokio-postgres` | `sslmode=require` in the connection string and [a TLS connector](sdk/rust/README.md#tls) |

If a private CA signed the certificate, also pass its root certificate.

### Upgrade from 1.5.1 or later

Run this once on the writer as the schema owner. It requires psql.

```sh
psql -X -v ON_ERROR_STOP=1 -f node_modules/tammarpg/sql/upgrade.sql
```

It runs in one transaction and keeps queued work and grants. Clients can keep publishing and consuming. To let existing roles call functions added since, such as `cancelEvent` and `sleep`, run the grant again.

### WAL and storage

Use time-ordered IDs such as `uuidv7()` for event and job IDs. A random UUIDv4 lands on a random index page, and the first change to a page after each checkpoint writes the whole 8 KiB page to WAL. With one million IDs in history, random IDs wrote about 6.3 KB of WAL per event and UUIDv7 IDs about 2.6 KB. Setting `wal_compression = zstd` and spacing checkpoints further apart (`checkpoint_timeout`, `max_wal_size`) shrinks the remaining page images.

When an event finishes, maintenance clears its body, which rewrites the row. After the owner runs `SELECT tammarpg.keep_event_bodies(1024)`, bodies of up to 1,024 bytes stay until the ID is deleted. With 100-byte bodies and 640 events per cleanup, this cut the WAL for closing an event from about 480 to 130 bytes. With one event per cleanup it saved nothing. The bodies take up space for those 24 hours, so use it only when they are small. `0` restores the default.

Maintenance does not remove the following rows:

- Dead letters keep their payloads. Consumer groups can redrive or discard them. Failed queue jobs have no discard call.
- A paused consumer group still receives new events. Events without a TTL stay until the group consumes them, as do events kept for a required consumer that has not registered. `dropEvents` and `dropConsumerGroup` remove them.
- With `history_hours=0`, every completed ID is kept, along with any body `keep_event_bodies` left in place.

`cron/register.sql` keeps successful pg_cron runs for one hour and other outcomes for seven days. To stop recording runs, set `cron.log_run = off`.

On Aurora Serverless, pass `auroraWriterLoad(...)` as the pool's `readLoad` callback. It reads the writer's capacity from CloudWatch. Tune `workersPerUnit` and `max` against processing latency and available connections.

### Low-cost operation

A serverless database, such as Aurora with a minimum of 0 ACUs, pauses only when no connection is open. Time workers with [`eventWaitMs`](#use-your-applications-connections) instead of `runEventWorkers`, which holds a connection even with `sleep: true`, or pg_cron, and make sure the driver closes idle connections.

| Driver | Closes idle connections |
| --- | --- |
| `pg` | After 10 seconds |
| `Bun.sql` | Only if you set `idleTimeout`, in seconds |
| pgx | After 30 minutes. `pool_max_conn_idle_time` changes it |
| asyncpg | After 5 minutes, but `Queue.connect` keeps one unless you pass `min_size=0` |
| `tokio-postgres` | Only when you drop the `Queue` that owns the client |

- **Lease time** — Set `ackTimeoutMs` just above your longest handler run. In a group with retries, a worker that finds nothing to read while another holds a lease wakes again when that lease ends, 15 minutes later by default.
- **Read size** — On a lane that receives batches, read with a `limit` of at least 64.
- **Vacuum at high volume** — At 2,000 single events per second, lowering `autovacuum_naptime` from its default of 60 seconds to 10 cut the blocks each claim reads to about a third. Low volumes need no change.

## FAQ

### Does tammarpg require Redis or a PostgreSQL extension?

No. PostgreSQL stores the jobs and application workers run them. You can use `pg_cron` for [maintenance](#operations) or schedule the same SQL calls yourself.

### Can I publish in Go and consume in Python?

Yes. Create the consumer group before publishing, or name it in `required`. All five SDKs use the same tables and payload format, including compressed batches. Node.js and Bun share the TypeScript API.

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

### SDK throughput and memory

We ran tammarpg 1.2.0 in Linux arm64 containers on an Apple M5. PostgreSQL 17.12, one publisher and one consumer each had **1 vCPU and 1 GiB**. We used Node.js 22.23.2 with the optional Node-API module, Bun 1.4.5, Go 1.26.4, Python 3.12.16 and Rust 1.100.1.

Each SDK used the same queue, UUIDs and 256-byte random Base64 payloads. Each side could use up to 10 connections. PostgreSQL had `fsync` and `synchronous_commit` on. Timing starts with the first publish or read and ends when publishing and acknowledgments finish. The consumer checks IDs, duplicates and payload checksums. Input preparation and application work are excluded.

- **Single** runs 1 or 64 concurrent operations per process with automatic batching off. Each job commits separately. Each side runs at most two single-job queries at a time, even with 64 calls in flight.
- **Auto** issues 64 or 512 concurrent single publishes. **Bulk** sends that many jobs in one call. The consumer reads and acknowledges up to the same number. Compression is enabled unless marked off.
- Each mode starts fresh processes three times. After warm-up, each pair runs one trial of 8,192 jobs for Single, three of 8,192 for Bulk 64, or three of 65,536 otherwise. Rates are medians of all measured trials.

#### Completed jobs per second

| Mode | Node.js | Bun | Go | Python | Rust |
| --- | ---: | ---: | ---: | ---: | ---: |
| Single × 1 | 2,198 | 2,871 | 2,578 | 2,067 | 2,817 |
| Single × 64 | 3,528 | 3,311 | 3,897 | 2,792 | 3,070 |
| Auto 64, uncompressed | 76,687 | 66,283 | 77,904 | 52,782 | 90,452 |
| Auto 64 | 95,127 | 70,079 | 99,307 | 64,036 | 94,451 |
| Auto 512 | 239,604 | 253,699 | 217,815 | 100,775 | 213,732 |
| Bulk 64 | 78,585 | 66,112 | 101,732 | 68,666 | 133,655 |
| Bulk 512 | 254,089 | 264,956 | 270,059 | 193,181 | 298,762 |

#### Peak memory in MiB

Each cell shows **publisher / consumer**. Figures are medians of three process peaks (RSS, memory resident in RAM). Publisher memory includes prepared input.

| Mode | Node.js | Bun | Go | Python | Rust |
| --- | ---: | ---: | ---: | ---: | ---: |
| Single × 1 | 73.3 / 68.4 | 72.9 / 71.1 | 17.0 / 13.7 | 35.6 / 31.2 | 10.7 / 10.9 |
| Single × 64 | 72.2 / 70.2 | 76.6 / 77.3 | 17.7 / 13.9 | 35.8 / 31.3 | 10.8 / 10.6 |
| Auto 64, uncompressed | 135.0 / 81.0 | 153.0 / 85.1 | 73.2 / 18.4 | 77.1 / 42.4 | 28.3 / 10.8 |
| Auto 64 | 150.4 / 81.6 | 156.7 / 82.6 | 72.8 / 17.8 | 77.6 / 42.8 | 28.6 / 11.1 |
| Auto 512 | 143.5 / 83.9 | 172.4 / 92.3 | 75.1 / 20.0 | 78.7 / 43.6 | 30.4 / 11.0 |
| Bulk 64 | 101.7 / 73.8 | 74.1 / 70.8 | 20.1 / 13.7 | 36.4 / 31.8 | 10.9 / 10.8 |
| Bulk 512 | 190.1 / 85.7 | 177.6 / 91.6 | 70.4 / 20.1 | 77.4 / 43.6 | 28.7 / 10.9 |

[Earlier Node.js and pg-boss comparison, including database size](https://github.com/junyeongCHOI/tammarpg/blob/0fe4d4334a6fc28fae1e4e75c9ea70e34fd81dc4/README.md#benchmarks)

### 40,000 queues

On the same Mac, each SDK ran in one process alongside a fresh PostgreSQL 17.12 server, without container limits. Of 40,000 queues in 200 groups, two received 2,097,152 jobs each. Six publishers sent 224-byte payloads in batches of 256. Workers took up to 64 at a time. After 1.8 seconds the capacity reported to the worker pool rose from 4 to 12. The test paused and resumed queues or groups 12 times while 12,800 jobs expired across 200 other queues.

| SDK | Jobs/s | Processing (s) | Final cleanup (s) | Peak RSS (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Node.js | 302,869 | 13.85 | 1.62 | 158.4 |
| Bun | 289,334 | 14.50 | 1.66 | 125.1 |
| Go | 304,957 | 13.75 | 1.68 | 40.3 |
| Python | 145,763 | 28.77 | 0.86 | 41.5 |
| Rust | 238,669 | 17.57 | 1.41 | 14.0 |

All 4,194,304 jobs completed once per run. Final cleanup released the remaining payloads. Each column is the median of three runs. This test used Node.js 22.21.1 and Python 3.12.12.
