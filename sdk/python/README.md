# tammarpg · PostgreSQL job queue for Python

Run background jobs with `asyncio` and `asyncpg` on Python 3.11+ and PostgreSQL 15+.
The Python client shares consumer groups with the [other tammarpg SDKs](https://github.com/junyeongCHOI/tammarpg/blob/main/README.md).

```sh
python -m pip install "git+https://github.com/junyeongCHOI/tammarpg.git@v1.8.0#subdirectory=sdk/python"
```

From a local checkout, install the client and initialize a fresh database as its owner.

```sh
python -m pip install ./sdk/python
psql -X -v ON_ERROR_STOP=1 -f sql/install.sql
```

`Queue.connect()` uses PostgreSQL connection environment variables such as `PGHOST`,
`PGPORT`, `PGUSER`, and `PGDATABASE`. It also accepts a DSN or asyncpg connection
options. Stop workers before leaving the queue context. Closing the queue drains
pending batches and active handlers, then closes its pool. Pass `on_idle_error`
to receive a `ConnectionError` when an idle asyncpg connection drops.

```python
import asyncio
from datetime import timedelta

from tammarpg import Event, Queue, uuid7


async def main():
    async with await Queue.connect() as queue:
        await queue.create_lane(42)
        await queue.create_consumer_group(42, "workers", filters=["text.*"], max_retries=3)
        await queue.publish_event(42, Event(uuid7(), "text.input", b"hello"), timedelta(minutes=1))
        await queue.process_events(42, "workers", lambda event: print(event.payload.decode()))


asyncio.run(main())
```

Provision lanes and groups with the database owner. Read the [database operations
guide](https://github.com/junyeongCHOI/tammarpg/blob/main/README.md#operations) for service roles and periodic maintenance.

## Consumer groups

- `publish_events` writes 1–1,000 events atomically and returns the number inserted.
  Split large batches to keep the uncompressed payloads and bind overhead within
  PostgreSQL's 1 GiB message limit.
  Reuse the same UUID, lane, type, payload, and scheduled time for a publish retry.
  Payloads are `bytes` and lane IDs use Python integers across the full PostgreSQL
  `bigint` range. Individual payloads and shared Zstandard frames interoperate
  with other tammarpg SDKs. Use `compress=False` to disable compression on writes.
- Supply a timezone-aware `scheduled_at` and use `scheduled=True` on the consumer.
  TTL is a `timedelta` and starts at the scheduled time for scheduled events.
- `consume_event` and `consume_events` return receipts for `ack_event`, `ack_events`,
  `fail_event`, and `fail_events`. `process_events` accepts a synchronous or
  asynchronous handler, settles the batch, and raises an `ExceptionGroup` for
  handler or settlement failures. Make handler side effects idempotent using the
  event UUID so retries can safely repeat the work.
- Inspect, redrive, or discard failed events with `dead_letters`, `redrive_events`,
  and `discard_events`. `max_retries=None` never gives up.
- `cancel_event(lane, event_id, group=None)` withdraws a waiting event and returns
  `"cancelled"`. While a worker holds it, nothing changes and the result is
  `"processing"`. `"not_waiting"` covers finished and unknown events.
- Apply a rate limit to a subscription with
  `set_consumer_rate`, or share one across lanes with `create_group` and
  `attach_group`. Both kinds of groups support pause and resume.
- `await run_event_workers(queue, "workers", handler, workers=8, stop=stop)` polls
  ready lanes with bounded concurrency. Its handler takes `(event, lane)`.
  Set the `asyncio.Event` named `stop` to finish in-flight batches and exit. Run a
  separate worker pool for scheduled events. With `sleep=True`, workers stop all
  queries after 250 ms without events, until the next due time or a notification.
  They borrow one pool connection while asleep, so the pool needs at least two, and
  it must support `LISTEN`.
- Inspect shared rate limits with `group_info`, `lane_groups`, and `group_lanes`.
  Configure lane hibernation with `set_group_hibernation` and inspect its progress
  with `group_hibernation`. Maintenance can run from the database scheduler or
  via `maintain_groups` and `maintain_consumer_events`.

## Topics and required consumers

A topic is a lane named by a path of any depth, such as `orders:kr:paid`.
`await queue.topic(path)` returns its lane and creates it on first use. Rules set
on a prefix apply to every topic below it, including topics created later, and
are resolved when the topic or rule is created. Publishing and claiming cost the
same as on a numbered lane.

```python
await queue.create_subscription("ledger", ["orders:**"])
await queue.create_subscription("kr-billing", ["orders:kr:*", "~^orders:(jp|tw):paid$"])
await queue.set_topic_limit("orders:kr", 500)  # 500 claims per second below orders:kr
await queue.set_topic_weight("orders:vip", 4)   # four times the worker turns

lane = await queue.topic("orders:kr:paid")
await queue.publish_event(lane, Event(uuid7(), "order.paid", b'{"id":7}', required=["ledger", "fraud"]))
```

- In a pattern, `*` matches one segment, `**` any number of segments, and `*`
  inside a segment matches part of it. A pattern that starts with `~` is a
  PostgreSQL regular expression. Anchor it with literal text, as in
  `~^orders:(kr|jp):`, so that new topics outside that prefix skip it.
  `create_subscription` takes the same options as
  `create_consumer_group` and returns how many existing topics it subscribed.
  `drop_subscription` stops matching new topics and keeps existing groups.
- `Event.required` names up to 64 consumers that must receive the event even if
  their group does not exist yet. The event and its payload wait until
  `create_consumer_group` registers that name, even after other groups
  acknowledge it. Every event in one `publish_events` call must name the same set.
- `set_topic_limit(prefix, capacity, window)` caps claims across every topic and
  consumer below the prefix. Nested limits all apply. `clear_topic_limit` removes one.
- `pause_topic(prefix, group=None)` stops claims for one consumer or all of them
  while publishing continues. `resume_topic` lifts only holds set on that exact
  prefix, and never a `pause_consumer_group` hold or a pending registration.
- `drop_events(lane, group=..., types=...)` and `drop_topic_events(prefix, ...)`
  discard queued and dead-lettered events but not those a worker holds, and return
  the count. `drop_consumer_group(lane, group)` removes a group and its backlog.
  Stop naming the group in `required` first, or the next publish reserves the
  name again.
- `run_event_workers` gives each ready lane `burst * weight` batches per turn. Set
  weights with `set_topic_weight` (`None` clears it) or `set_lane_weight`. `topic_lanes(prefix)` lists
  topics in path order.

## Other queue APIs

| Payload | Publish | Claim | Complete |
| --- | --- | --- | --- |
| Text | `enqueue`, `enqueue_batch` | `consume`, `consume_batch` | `ack`, `ack_batch`, `fail` |
| Binary, one UUID per message | `put_one` | `turn_one` on `shard_for(event_id)` | `ack_one`, `fail_one` |
| Binary, one UUID per block | `enqueue_block` | `consume_block` | `ack_block`, `ack_item`, `fail_item` |
| Buffered binary | `enqueue_buffered`, `buffered(lane).enqueue` | `turn_block_shard`, `BufferedLane.process` | Range, item or automatic |
| Scheduled binary | `send_at`, `send_at_batch`, `send_at_block` | `consume_scheduled`, `wait_scheduled` | Range or item |

`turn`, `turn_shard`, `turn_one`, `turn_block_shard` and `turn_scheduled` can acknowledge
the previous claim while fetching the next. Omit `previous` on the first call.
Use zero-based indices with `block.body(i)`, `block.event_id(i)`, `ack_item` and
`fail_item`. A fixed block has one ID and returns `None` for each item ID.

`send_at_batch` accepts a shared timezone-aware datetime or one per UUID.
Pass `buffered=False` to claim fixed blocks from `send_at_block`.
`wait_scheduled` polls using `schedule_wait_ms` until a claim or a stop signal.

Inside the queue context above, use a sequence of `bytes` named `bodies` and a
handler named `handle` to publish and drain a buffered lane.

```python
async with queue.buffered(42, max_items=128) as lane:
    inserted = await asyncio.gather(*(lane.enqueue(uuid7(), body) for body in bodies))
    while await lane.process(handle):
        pass
```

`handle(event_id, body)` can be synchronous or async. Failed items are settled
individually before `process` raises an `ExceptionGroup`. Use
`queue.buffered_at(42, at)` for scheduled writes.

## Throughput controls

- Concurrent calls to `publish_event`, `enqueue`, `put_one` and `send_at` batch
  automatically. Each returns its own insertion flag after commit. Use
  `auto_batch=AutoBatchOptions(max_items=64, max_wait=0.002)` to set a two
  millisecond window. `flush()` sends pending calls early. Full buffers raise
  `BufferError`. Use `auto_batch=False, fast_single=True` for single-message SQL.
- `compression="pack"` shares Zstandard frames across compatible events.
  Choose `True` for individual compression, `"decode"` to read compressed data
  but never write it, or `False` for raw bytes. Use `False` only if every other
  producer and consumer also bypasses the codec. Pass a `PayloadCodec` for custom
  thresholds and limits. Keep settings consistent across retries.
- A claim fails each event whose payload cannot be decoded and returns the
  others, so `consume_events` may return none. The failed event follows the retry
  policy, and `dead_letters` lists it with `payload_error` set.
- For pipelined writes, install `python -m pip install './sdk/python[pipeline]'`
  and use `Queue.connect(dsn, pipeline_depth=8, pipeline_connections=1)`.
  Each write commits independently. One pool slot must remain for reads.
  Supply `pipeline_dsn` explicitly with an existing pool or asyncpg-specific
  options. The client never replays a write after a lost connection.
- `run_event_workers` adjusts concurrency between `min_workers` and `max_workers`
  unless `workers` is fixed. `run_workers` polls the 16 shards directly.
  Both accept `read_load` returning `WorkerLoad` and `on_sample(sample, workers)`.
  For Aurora, `aurora_writer_load(instance_id, fallback_capacity, get_metric_statistics)`
  wraps an async CloudWatch callback. Timing options use seconds.
