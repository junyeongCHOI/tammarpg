# tammarpg · PostgreSQL job queue for Python

Run background jobs with `asyncio` and `asyncpg` on Python 3.11+ and PostgreSQL 15+.
The Python client shares consumer groups with the [other tammarpg SDKs](https://github.com/junyeongCHOI/tammarpg/blob/main/README.md).

```sh
python -m pip install "git+https://github.com/junyeongCHOI/tammarpg.git@main#subdirectory=sdk/python"
```

From a local checkout, install the client and initialize a fresh database as its owner.

```sh
python -m pip install ./sdk/python
psql -X -v ON_ERROR_STOP=1 -f sql/install.sql
```

`Queue.connect()` uses PostgreSQL connection environment variables such as `PGHOST`,
`PGPORT`, `PGUSER`, and `PGDATABASE`. It also accepts a DSN or asyncpg connection
options. Await active `process_events` and worker tasks before leaving the queue
context or calling `close()`. Closing the queue closes its pool.

```python
import asyncio
from datetime import timedelta
from uuid import uuid4

from tammarpg import Event, Queue


async def main():
    async with await Queue.connect() as queue:
        await queue.create_lane(42)
        await queue.create_consumer_group(42, "workers", filters=["text.*"], max_retries=3)
        await queue.publish_event(42, Event(uuid4(), "text.input", b"hello"), timedelta(minutes=1))
        await queue.process_events(42, "workers", lambda event: print(event.payload.decode()))


asyncio.run(main())
```

Provision lanes and groups with the database owner. Read the [database operations
guide](https://github.com/junyeongCHOI/tammarpg/blob/main/README.md#operations) for service roles and periodic maintenance.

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
  and `discard_events`. Apply a rate limit to a subscription with
  `set_consumer_rate`, or share one across lanes with `create_group` and
  `attach_group`. Both kinds of groups support pause and resume.
- `await run_event_workers(queue, "workers", handler, workers=8, stop=stop)` polls
  ready lanes with bounded concurrency. Its handler takes `(event, lane)`.
  Set the `asyncio.Event` named `stop` to finish in-flight batches and exit. Run a
  separate worker pool for scheduled events.
- Inspect shared rate limits with `group_info`, `lane_groups`, and `group_lanes`.
  Configure lane hibernation with `set_group_hibernation` and inspect its progress
  with `group_hibernation`. Maintenance can run from the database scheduler or
  via `maintain_groups` and `maintain_consumer_events`.
- For the independent binary single-message queue, publish with `put_one` and
  claim from shard `shard_for(event_id)` with `turn_one`. Pass the previous message
  to `turn_one` to acknowledge it in the same call, or use `ack_one` and `fail_one`
  directly. Keep write compression settings consistent when retrying a publication.
