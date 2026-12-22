import os
import unittest
from datetime import UTC, datetime

import asyncpg

from tammarpg import Event, Queue, uuid7

DATABASE = os.environ.get("TAMMARPG_TOPICS_DATABASE")


@unittest.skipUnless(DATABASE, "set TAMMARPG_TOPICS_DATABASE to a database with tammarpg installed")
class ReleaseTests(unittest.IsolatedAsyncioTestCase):
    async def cycle(self, queue):
        lane = int.from_bytes(os.urandom(5), "big")
        await queue.create_lane(lane)
        await queue.create_consumer_group(lane, "work", max_retries=1)
        self.sent.clear()
        await queue.publish_event(lane, Event(uuid7(), "a.b", b"body"))
        [event] = await queue.consume_events(lane, "work", 1)
        self.assertTrue(await queue.ack_event(lane, "work", event.receipt))
        return list(self.sent), lane

    async def asyncSetUp(self):
        self.sent = []

    async def watch(self, connection):
        connection.add_query_logger(lambda record: self.sent.append(record.query))

    async def test_own_pool_sends_one_statement_per_call_and_keeps_the_session_clean(self):
        async with await Queue.connect(database=DATABASE, max_size=1, init=self.watch) as queue:
            await self.cycle(queue)  # The driver looks up array types once per connection.
            sent, lane = await self.cycle(queue)
            self.assertEqual(len(sent), 3, sent)
            await queue.publish_events(lane, [Event(uuid7(), "a.b", b"%d" % i * 300) for i in range(100)])
            await queue.publish_event(lane, Event(uuid7(), "a.b", b"late", scheduled_at=datetime.now(UTC)))
            await queue.create_group(f"key {lane}", 500)
            await queue.attach_group(lane, f"key {lane}")
            for scheduled in (False, True):
                events = await queue.consume_events(lane, "work", 5, scheduled=scheduled)
                await queue.fail_events(lane, "work", [event.receipt for event in events], "retry")
            await queue.topic(f"release:{lane}")
            await queue.maintain_groups()
            await queue.maintain_consumer_events()
            with self.assertRaises(asyncpg.PostgresError):
                await queue.pause_consumer_group(lane, "missing")
            self.assertEqual(tuple(await queue._pool.fetchrow(
                """SELECT ARRAY(SELECT name FROM pg_settings WHERE setting<>reset_val AND source='session'),
                          ARRAY(SELECT pg_listening_channels()),
                          (SELECT count(*) FROM pg_locks WHERE pid=pg_backend_pid() AND locktype='advisory'),
                          (SELECT count(*) FROM pg_cursors WHERE is_holdable),
                          pg_my_temp_schema()::int""")), ([], [], 0, 0, 0))

    async def test_external_pool_keeps_its_reset(self):
        pool = await asyncpg.create_pool(database=DATABASE, min_size=1, max_size=1, init=self.watch)
        async with Queue(pool) as queue:
            sent, _ = await self.cycle(queue)
        self.assertEqual(sum("RESET ALL" in query for query in sent), 3)
