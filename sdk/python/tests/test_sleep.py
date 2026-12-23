import asyncio
import os
import unittest
from datetime import timedelta

import asyncpg

from tammarpg import Event, Queue, run_event_workers, uuid7

DATABASE = os.environ.get("TAMMARPG_TOPICS_DATABASE")


def event(**more) -> Event:
    return Event(uuid7(), "t.x", b"x", **more)


@unittest.skipUnless(DATABASE, "set TAMMARPG_TOPICS_DATABASE to a database with tammarpg installed")
class SleepTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.queue = await Queue.connect(database=DATABASE)
        self.addAsyncCleanup(self.queue.close)
        self.db = self.queue._pool
        self.lane = int.from_bytes(os.urandom(5), "big")
        self.group = "sleep-" + os.urandom(4).hex()
        await self.queue.create_lane(self.lane)

    async def publish(self, **more):
        e = event(**more)
        self.assertEqual(await self.queue.publish_events(self.lane, [e]), 1)
        return e.event_id

    async def test_cancel_and_unlimited_retries(self):
        q, lane = self.queue, self.lane
        for _ in range(2):
            await q.create_consumer_group(lane, "work", max_retries=None, retry_delay=timedelta(0), retry_max=timedelta(0))
        self.assertEqual(await q.create_subscription(self.group, [self.group + ":**"], max_retries=None), 0)
        first = await self.publish()
        self.assertEqual(await q.cancel_event(lane, first, "work"), "cancelled")
        self.assertEqual(await q.cancel_event(lane, first), "not_waiting")
        second = await self.publish()
        for attempt in range(1, 106):
            [got] = await q.consume_events(lane, "work", 1)
            self.assertEqual(got.attempt, attempt)
            self.assertEqual(await q.cancel_event(lane, second), "processing")
            self.assertTrue(await q.fail_event(lane, "work", got.receipt, "again"))
        self.assertEqual(await q.cancel_event(lane, second), "cancelled")

    async def sessions(self):
        rows = await self.db.fetch("SELECT pid,state_change FROM pg_stat_activity WHERE application_name=$1 ORDER BY pid", self.group)
        self.assertTrue(rows)
        return [tuple(row) for row in rows]

    async def sleepers(self):
        return await self.db.fetchval("SELECT count(*) FROM tammarpg.event_sleeper WHERE group_name=$1", self.group)

    async def asleep(self):
        async with asyncio.timeout(5):
            last = None
            while True:
                if await self.sleepers():
                    now = await self.sessions()
                    if now == last:
                        return
                    last = now
                await asyncio.sleep(0.05)

    async def silent(self, seconds):
        before = await self.sessions()
        await asyncio.sleep(seconds)
        self.assertEqual(await self.sessions(), before)

    async def handled(self, wanted):
        async with asyncio.timeout(1):
            while await self.seen.get() != wanted:
                pass

    async def start(self, **options):
        source = await Queue.connect(
            database=DATABASE, server_settings={"application_name": self.group}, max_size=4,
            max_inactive_connection_lifetime=0)
        self.seen = asyncio.Queue()
        stop = asyncio.Event()
        task = asyncio.create_task(run_event_workers(
            source, self.group, lambda e, _: self.seen.put(e.event_id), workers=4, idle_delay=0.01, sleep=True, stop=stop, **options))
        return source, stop, task

    async def test_silent_until_published(self):
        await self.queue.create_consumer_group(self.lane, self.group)
        source, stop, task = await self.start()
        for _ in range(3):
            await self.asleep()
            await self.silent(0.7)
            await self.handled(await self.publish())
        for i in range(12):  # Around the moment the worker lies down.
            await asyncio.sleep(0.235 + 0.005 * i)
            await self.handled(await self.publish())
        await self.asleep()
        self.assertEqual(await self.db.fetchval(
            "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name=$1 AND query LIKE '%event_sleep%'",
            self.group), 1)
        await asyncio.sleep(0.4)
        await self.asleep()
        await self.handled(await self.publish())
        await self.asleep()
        stop.set()
        async with asyncio.timeout(1):
            await task
        self.assertEqual(await self.sleepers(), 0)
        self.assertFalse(source._sleepers)
        self.assertEqual(source._pool.get_idle_size(), source._pool.get_size())
        await source.close()

    async def test_wakes_on_time(self):
        await self.queue.create_consumer_group(self.lane, self.group)
        at = await self.db.fetchval("SELECT now()+interval '1500 ms'")
        later = await self.publish(scheduled_at=at)
        source, stop, task = await self.start(scheduled=True)
        await self.asleep()
        await self.silent(0.5)
        async with asyncio.timeout(3):
            self.assertEqual(await self.seen.get(), later)
        late = await self.db.fetchval("SELECT clock_timestamp()-$1", at)
        self.assertTrue(timedelta(0) <= late < timedelta(milliseconds=500), late)
        stop.set()
        await task
        await source.close()

    async def test_close_and_cancellation_end_a_sleep(self):
        await self.queue.create_consumer_group(self.lane, self.group)
        source, _, task = await self.start()
        await self.asleep()
        async with asyncio.timeout(2):
            await source.close()
            with self.assertRaises(asyncpg.InterfaceError):
                await task
        source, _, task = await self.start()
        await self.asleep()
        task.cancel()
        async with asyncio.timeout(2):
            with self.assertRaises(asyncio.CancelledError):
                await task
            await source.close()
        self.assertEqual(await self.sleepers(), 0)
        small = await Queue.connect(database=DATABASE, min_size=1, max_size=1)
        with self.assertRaises(ValueError):
            await run_event_workers(small, self.group, lambda *_: None, sleep=True)
        await small.close()
