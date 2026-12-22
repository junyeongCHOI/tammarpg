import asyncio
import unittest

from tammarpg import LanePage, Queue, run_event_workers, run_workers


class Memory:
    """Lanes in memory. Like any wrapper, it reports no claims to the workers."""

    def __init__(self, lanes: dict[int, int], stale: int | None = None):
        self.lanes, self.stale = lanes, stale  # Claims find nothing on the stale lane, though it is listed.
        self.scans = self.claims = self.running = self.peak = self.handled = 0

    async def ready_event_lanes(self, group, *, after=0, limit=128, **options):
        self.scans += 1
        lanes = [lane for lane, count in self.lanes.items() if count and lane > after][:limit]
        await asyncio.sleep(0.001)
        return LanePage(lanes, lanes[-1] if len(lanes) == limit else None)

    async def process_events(self, lane, group, handle, *, limit, **options):
        self.claims += 1
        await asyncio.sleep(0.001)
        count = 0 if lane == self.stale else min(limit, self.lanes[lane])
        self.lanes[lane] -= count
        self.running += count > 0
        self.peak = max(self.peak, self.running)
        for _ in range(count):
            await handle(None)
        self.running -= count > 0
        self.handled += count
        return count


async def reached(check, seconds=5.0):
    async with asyncio.timeout(seconds):
        while not check():
            await asyncio.sleep(0.001)


class WorkerTests(unittest.IsolatedAsyncioTestCase):
    async def run_workers_until(self, source, until, handle, **options):
        stop = asyncio.Event()
        run = asyncio.create_task(run_event_workers(source, "g", handle, stop=stop, **options))
        try:
            await until()
        finally:
            stop.set()
            await run

    async def test_idle_workers_do_not_pile_onto_one_event(self):
        source = Memory({1: 0, 2: 0})

        async def until():
            for i in range(1, 21):
                source.lanes[1 + i % 2] = 1
                await reached(lambda: source.handled == i)
                await asyncio.sleep(0.012)

        await self.run_workers_until(source, until, lambda event, lane: asyncio.sleep(0), workers=16, idle_delay=0.005)
        # One claim finds the event and at most one more finds its lane empty.
        self.assertLessEqual(source.claims, 40)

    async def test_a_backlog_of_slow_events_uses_every_worker(self):
        for lanes in ({1: 64}, {1: 32, 2: 32}):
            source = Memory(lanes)
            await self.run_workers_until(source, lambda: reached(lambda: source.handled == 64),
                                         lambda event, lane: asyncio.sleep(0.04), workers=8, limit=1)
            self.assertEqual(source.peak, 8)

    async def test_an_empty_last_page_does_not_pause_lanes_with_events_left(self):
        source = Memory({1: 5, 2: 5, 3: 5, 4: 5})
        await self.run_workers_until(source, lambda: reached(lambda: source.handled == 20, 0.9),
                                     lambda event, lane: asyncio.sleep(0), workers=2, limit=1, burst=1,
                                     page_size=2, idle_delay=1.0)

    async def test_a_delegating_or_patched_queue_handles_its_own_batches(self):
        class Proxy:
            def __init__(self, inner):
                self.inner = inner

            def __getattr__(self, name):
                return getattr(self.inner, name)

        patched, source = object.__new__(Queue), Memory({1: 3})
        patched.process_events, patched.ready_event_lanes = source.process_events, source.ready_event_lanes
        for queue in (Proxy(source), patched):
            source.lanes[1], source.handled = 3, 0
            await self.run_workers_until(queue, lambda: reached(lambda: source.handled == 3),
                                         lambda event, lane: asyncio.sleep(0), workers=2)

    async def test_empty_scans_back_off_until_an_event_arrives(self):
        source = Memory({1: 0})

        async def until():
            await asyncio.sleep(0.8)
            self.assertLessEqual(source.scans, 9)
            source.lanes[1] = 1
            await reached(lambda: source.handled == 1, 0.4)
            before = source.scans
            await asyncio.sleep(0.06)
            self.assertGreaterEqual(source.scans - before, 2)

        await self.run_workers_until(source, until, lambda event, lane: asyncio.sleep(0), workers=8,
                                     idle_delay=0.01, max_idle_delay=0.16)
        with self.assertRaises(ValueError):
            await run_event_workers(source, "g", lambda event, lane: None, idle_delay=0.01, max_idle_delay=0.001)

    async def test_lanes_that_list_events_nobody_can_claim_back_off(self):
        for page_size in (1, 128):
            source = Memory({1: 1, 2: 0}, stale=1)

            async def until():
                await asyncio.sleep(0.8)
                self.assertLessEqual(source.claims, 9)
                source.lanes[2] = 20
                await reached(lambda: source.handled == 20, 0.4)

            await self.run_workers_until(source, until, lambda event, lane: asyncio.sleep(0), workers=8,
                                         idle_delay=0.01, max_idle_delay=0.16, page_size=page_size)

    async def test_idle_shards_back_off_until_a_hit(self):
        polls, hit, stop = 0, False, asyncio.Event()

        async def poll(shard):
            nonlocal polls, hit
            polls += 1
            found, hit = hit, False
            return int(found)

        run = asyncio.create_task(run_workers(poll, stop=stop, min_workers=16, idle_delay=0.01, max_idle_delay=0.16))
        await asyncio.sleep(0.8)
        self.assertLessEqual(polls, 9 * 16)
        hit = True
        await reached(lambda: not hit)
        before = polls
        await asyncio.sleep(0.06)
        self.assertGreaterEqual(polls - before, 32)
        stop.set()
        await run


if __name__ == "__main__":
    unittest.main()
