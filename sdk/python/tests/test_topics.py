import asyncio
import copy
import dataclasses
import gc
import os
import pickle
import unittest
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import UUID

import asyncpg

from tammarpg import Event, LanePage, Queue, TopicLane, run_event_workers, uuid7
from tammarpg import _names
from tammarpg._batches import AutoBatchOptions, Batcher
from tammarpg._names import consumer_name, event_filters, required_consumers, topic_path, topic_patterns
from tammarpg._queue import _BIND_HEADERS, _BIND_PER_EVENT, _BIND_PER_NAME

DATABASE = os.environ.get("TAMMARPG_TOPICS_DATABASE")
needs_database = unittest.skipUnless(DATABASE, "set TAMMARPG_TOPICS_DATABASE to a database with tammarpg installed")


def tag() -> str:
    return os.urandom(4).hex()


def random_lane() -> int:
    return int.from_bytes(os.urandom(5), "big")


class NameTests(unittest.TestCase):
    def test_required_consumer_sets_are_canonical_and_shared_by_value(self):
        first = required_consumers(["c", "b", "c"])
        self.assertEqual(first, ("b", "c"))
        self.assertIs(required_consumers(["b", "c"]), first)
        self.assertIs(required_consumers(("c", "b")), first)
        self.assertIs(required_consumers(first), first)
        self.assertIsNone(required_consumers([]))
        self.assertIsNone(required_consumers(None))
        names = ["x"]
        cached = required_consumers(names)
        names[0] = "y"
        self.assertEqual(required_consumers(names), ("y",))
        self.assertEqual(cached, ("x",))
        for bad in ([" x"], ["x "], [""], ["a\tb"], ["a\x85b"], ["é" * 65]):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                required_consumers(bad)
        with self.assertRaises(ValueError):
            required_consumers([f"n{i}" for i in range(65)])
        self.assertEqual(len(required_consumers([f"n{i}" for i in range(64)])), 64)
        for bad in ("audit", b"audit", [1], 5, [None], [["a"]], (["a"],)):
            with self.subTest(bad=bad), self.assertRaises(TypeError):
                required_consumers(bad)
        # Other iterables share the entry of their contents.
        self.assertIs(required_consumers({"c", "b"}), first)
        self.assertIs(required_consumers(name for name in ("b", "c", "b")), first)
        self.assertIsNone(required_consumers(iter(())))

    def test_required_cache_is_bounded_by_names(self):
        saved = dict(_names._required), _names._required_names
        try:
            with patch("tammarpg._names._REQUIRED_NAMES", 64):
                for i in range(200):
                    names = [f"n{i}", f"m{i}", f"n{i}"]
                    self.assertEqual(required_consumers(names), (f"m{i}", f"n{i}"))
                    self.assertLessEqual(sum(len(key) for key in _names._required), 64)
                    self.assertEqual(_names._required_names, sum(len(key) for key in _names._required))
                self.assertIsNone(required_consumers([]))
                self.assertIsNone(_names._required[()])
        finally:
            _names._required.clear()
            _names._required.update(saved[0])
            _names._required_names = saved[1]

    def test_consumer_names_match_the_sql_check(self):
        for ok in ("a", "worker-1", "한국", "é" * 64, "a b"):
            self.assertEqual(consumer_name(ok), ok)
        for bad in ("", " a", "a\n", "a\x00b", "é" * 65, "a\x7f"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                consumer_name(bad)

    def test_topic_paths_match_the_sql_character_set(self):
        for ok in ("a", "a:b:c", "orders:한국:paid", "x.y-z_1", "é" * 512, "a\xa0b", "a\u2028b", "a\u3000b"):
            self.assertEqual(topic_path(ok), ok)
        for bad in ("", ":a", "a:", "a::b", "a b", "a*", "a\tb", "a\x7f", "a\x80b", "a\x85b", "a\x9f",
                    "x" * 1025, "é" * 513):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                topic_path(bad)
        self.assertEqual(topic_path("", True), "")
        with self.assertRaises(TypeError):
            topic_path(None)
        # An oversized input is rejected by length, before the regex.
        with patch("tammarpg._names._PATH") as pattern, self.assertRaises(ValueError):
            topic_path("a" * 1025)
        pattern.fullmatch.assert_not_called()

    def test_patterns_and_filters(self):
        self.assertEqual(topic_patterns(("a:**", "~^a:[0-9]+$")), ["a:**", "~^a:[0-9]+$"])
        for bad in ([], ["a\nb"], [""], ["x" * 1025], [f"p{i}" for i in range(65)]):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                topic_patterns(bad)
        for bad in ("a:**", [None], [b"a:**"]):
            with self.subTest(bad=bad), self.assertRaises(TypeError):
                topic_patterns(bad)
        self.assertEqual(event_filters(("*", "job.*", "job.done")), ["*", "job.*", "job.done"])
        for bad in (["job.**"], ["job."], ["*.x"], ["a b"], ["x" * 129]):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                event_filters(bad)
        for bad in ("job.*", [None], [1], [b"job"]):
            with self.subTest(bad=bad), self.assertRaises(TypeError):
                event_filters(bad)

    def test_event_stays_backward_compatible(self):
        event = Event(UUID(int=1), "t", b"x")
        self.assertIsNone(event.required)
        self.assertEqual(Event(UUID(int=1), "t", b"x", None), event)
        # A list of names keeps the event hashable.
        self.assertEqual(hash(Event(UUID(int=1), "t", b"x", required=["a"])), hash(event))
        self.assertEqual(LanePage([1], None), LanePage([1], None, None))

    def test_event_constructor_keeps_dataclass_behaviour(self):
        at = datetime(2030, 1, 1, tzinfo=UTC)
        event = Event(UUID(int=1), "t", b"x", at, ("a",))
        self.assertEqual(Event(event_id=UUID(int=1), type="t", payload=b"x", scheduled_at=at, required=("a",)), event)
        self.assertEqual([f.name for f in dataclasses.fields(Event)],
                         ["event_id", "type", "payload", "scheduled_at", "required"])
        self.assertEqual((event.event_id, event.type, event.payload, event.scheduled_at, event.required),
                         (UUID(int=1), "t", b"x", at, ("a",)))
        self.assertIsNone(Event(UUID(int=1), "t", b"x").scheduled_at)
        self.assertEqual(dataclasses.replace(event, required=None).required, None)
        self.assertEqual(pickle.loads(pickle.dumps(event)), event)
        # The state a 1.4 pickle stores has no required field.
        old = Event.__new__(Event)
        old.__setstate__([UUID(int=1), "t", b"x", None])
        self.assertEqual(old, Event(UUID(int=1), "t", b"x"))
        self.assertEqual(copy.copy(event), event)
        self.assertEqual(repr(Event(UUID(int=1), "t", b"x")),
                         "Event(event_id=UUID('00000000-0000-0000-0000-000000000001'), type='t', payload=b'x', "
                         "scheduled_at=None, required=None)")
        self.assertNotEqual(Event(UUID(int=1), "t", b"x", required=["a"]), Event(UUID(int=1), "t", b"x"))
        self.assertFalse(hasattr(event, "__dict__"))
        with self.assertRaises(dataclasses.FrozenInstanceError):
            event.required = None  # type: ignore[misc]
        for args, kwargs in (((UUID(int=1), "t"), {}), ((UUID(int=1), "t", b"x", None, None, 1), {}),
                             ((UUID(int=1), "t", b"x"), {"other": 1})):
            with self.subTest(args=args, kwargs=kwargs), self.assertRaises(TypeError):
                Event(*args, **kwargs)


class RequiredPublishTests(unittest.IsolatedAsyncioTestCase):
    async def test_batcher_keeps_required_sets_apart(self):
        sent = []

        async def submit(key, bucket):
            sent.append((key, len(bucket.items)))
            return [True] * len(bucket.items)

        batcher = Batcher(AutoBatchOptions(max_wait=0.001), submit)
        audit = required_consumers(["audit"])
        ids = [uuid7() for _ in range(4)]
        results = await asyncio.gather(
            batcher.push("event", 1, ids[0], Event(ids[0], "t", b"a"), None, None),
            batcher.push("event", 1, ids[1], Event(ids[1], "t", b"b"), None, None, audit),
            batcher.push("event", 1, ids[2], Event(ids[2], "t", b"c"), None, None),
            batcher.push("event", 1, ids[3], Event(ids[3], "t", b"d"), None, None, required_consumers(["audit"])),
        )
        await batcher.flush()
        self.assertEqual(results, [True] * 4)
        self.assertEqual(sorted((len(key), count) for key, count in sent), [(5, 2), (6, 2)])
        self.assertIn((("event", 1, None, None, None, ("audit",)), 2), sent)

    async def test_plain_statements_are_unchanged(self):
        pool = SimpleNamespace(fetchval=AsyncMock(return_value=True))
        queue = Queue(pool, auto_batch=False, compression=False)
        event = Event(uuid7(), "job.done", b"x")
        self.assertTrue(await queue.publish_event(7, event))
        sql, *args = pool.fetchval.await_args.args
        self.assertEqual((sql, len(args)), ("SELECT tammarpg.publish_event($1,$2,$3,$4,$5,$6)", 6))

        self.assertTrue(await queue.publish_event(7, Event(uuid7(), "job.done", b"x", required=["b", "a", "b"])))
        sql, *args = pool.fetchval.await_args.args
        self.assertEqual(sql, "SELECT tammarpg.publish_event($1,$2,$3,$4,$5,$6,$7::text[])")
        self.assertEqual(args[6], ("a", "b"))

        pool.fetchval.return_value = 2
        self.assertEqual(await queue.publish_events(7, [Event(uuid7(), "t", b"1"), Event(uuid7(), "t", b"2")]), 2)
        sql, *args = pool.fetchval.await_args.args
        self.assertEqual((sql, len(args)), ("SELECT tammarpg.publish_events($1,$2,$3,$4,$5,$6)", 6))

        # Equal sets in another order or container are one set.
        batch = [Event(uuid7(), "t", b"1", required=["a", "b"]), Event(uuid7(), "t", b"2", required=("b", "a"))]
        self.assertEqual(await queue.publish_events(7, batch), 2)
        sql, *args = pool.fetchval.await_args.args
        self.assertEqual(sql, "SELECT tammarpg.publish_events($1,$2,$3,$4,$5,$6,$7::text[])")
        self.assertEqual(args[6], ("a", "b"))

        calls = pool.fetchval.await_count
        for mixed in ([Event(uuid7(), "t", b"1", required=["a"]), Event(uuid7(), "t", b"2")],
                      [Event(uuid7(), "t", b"1"), Event(uuid7(), "t", b"2", required=["a"])],
                      [Event(uuid7(), "t", b"1", required=["a"]), Event(uuid7(), "t", b"2", required=["b"])]):
            with self.assertRaisesRegex(ValueError, "same required consumers"):
                await queue.publish_events(7, mixed)
        self.assertEqual(pool.fetchval.await_count, calls)
        # An empty list is the same as no list.
        self.assertEqual(await queue.publish_events(7, [Event(uuid7(), "t", b"1", required=[]), Event(uuid7(), "t", b"2")]), 2)
        self.assertEqual(pool.fetchval.await_args.args[0], "SELECT tammarpg.publish_events($1,$2,$3,$4,$5,$6)")

    async def test_auto_batches_split_by_required_set(self):
        pool = SimpleNamespace(fetchval=AsyncMock(side_effect=lambda sql, *args: [True] * len(args[1])))
        queue = Queue(pool, compression=False)
        events = [Event(uuid7(), "t", b"%d" % i, required=["audit"] if i % 2 else None) for i in range(6)]
        self.assertEqual(await asyncio.gather(*(queue.publish_event(1, e) for e in events)), [True] * 6)
        statements = sorted((call.args[0], len(call.args[2])) for call in pool.fetchval.await_args_list)
        self.assertEqual(statements, [
            ("SELECT tammarpg.publish_events_mask($1,$2,$3,$4,$5,$6)", 3),
            ("SELECT tammarpg.publish_events_mask($1,$2,$3,$4,$5,$6,$7::text[])", 3),
        ])

    async def test_batch_dates_are_checked_and_converted(self):
        pool = SimpleNamespace(fetchval=AsyncMock(return_value=3))
        queue = Queue(pool, auto_batch=False, compression=False)
        seoul = datetime(2030, 1, 1, 9, tzinfo=timezone(timedelta(hours=9)))
        utc = datetime(2030, 1, 1, tzinfo=UTC)
        for dates, sent in (((None, None, None), None), ((None, seoul, None), [None, utc, None]),
                            ((seoul, None, seoul), [utc, None, utc])):
            batch = [Event(uuid7(), "t", b"x", at) for at in dates]
            self.assertEqual(await queue.publish_events(1, batch), 3)
            self.assertEqual(pool.fetchval.await_args.args[5], sent)
        calls = pool.fetchval.await_count
        for naive in ((None, datetime(2030, 1, 1)), (datetime(2030, 1, 1), None)):
            with self.subTest(naive=naive), self.assertRaisesRegex(ValueError, "time zone"):
                await queue.publish_events(1, [Event(uuid7(), "t", b"x", at) for at in naive])
        self.assertEqual(pool.fetchval.await_count, calls)

    async def test_bind_limit_counts_required_names(self):
        pool = SimpleNamespace(fetchval=AsyncMock(return_value=2))
        queue = Queue(pool, auto_batch=False, compression=False)
        names = ("a", "b", "c")
        batch = [Event(UUID(int=n), "t", b"payload", required=names) for n in range(1, 3)]
        size = _BIND_HEADERS + 2 * (_BIND_PER_EVENT + 1 + len(b"payload"))
        with patch("tammarpg._queue._BIND_LIMIT", size):
            self.assertEqual(await queue.publish_events(1, [Event(e.event_id, "t", e.payload) for e in batch]), 2)
            with self.assertRaisesRegex(ValueError, "bind limit"):
                await queue.publish_events(1, batch)
        with patch("tammarpg._queue._BIND_LIMIT", size + 3 * _BIND_PER_NAME):
            self.assertEqual(await queue.publish_events(1, batch), 2)
        self.assertEqual(pool.fetchval.await_count, 2)

    async def test_pipeline_writes_send_the_required_set(self):
        pool = SimpleNamespace(fetchval=AsyncMock())
        queue = Queue(pool, auto_batch=False, compression=False)
        # The psycopg transport converts tuple arguments to lists, so the set
        # is dumped as a binary text[] for the explicit ::text[] cast.
        sent = []

        async def pipeline_write(sql, *args):
            sent.append((sql, [list(arg) if isinstance(arg, tuple) else arg for arg in args]))
            return True if "publish_event(" in sql else len(args[1])

        queue._pipeline = SimpleNamespace(fetchval=pipeline_write)
        queue._write = pipeline_write
        self.assertTrue(await queue.publish_event(1, Event(uuid7(), "t", b"x", required=["b", "a"])))
        self.assertEqual(await queue.publish_events(1, [Event(uuid7(), "t", b"x", required=["a", "b"])] * 2), 2)
        self.assertEqual([(sql.split("(")[0], args[-1]) for sql, args in sent], [
            ("SELECT tammarpg.publish_event", ["a", "b"]),
            ("SELECT tammarpg.publish_events", ["a", "b"]),
        ])
        self.assertTrue(all(sql.endswith("::text[])") for sql, _ in sent))
        pool.fetchval.assert_not_awaited()

    async def test_frame_and_encoded_paths_pass_the_required_set(self):
        pool = SimpleNamespace(fetchval=AsyncMock(return_value=[True]))
        queue = Queue(pool, auto_batch=False)
        frame = [Event(uuid7(), "t", bytes([i]) * 512, required=["r"]) for i in range(64)]
        self.assertEqual(await queue.publish_events(1, frame), 64)
        sql, *args = pool.fetchval.await_args.args
        self.assertEqual(sql, "SELECT (tammarpg.publish_frame($1,$2,$3,$4,$5,$6,$7,$8::text[]))[1]")
        self.assertEqual(args[7], ("r",))
        self.assertEqual(await queue.publish_events(1, frame + [Event(uuid7(), "t", b"y" * 512, required=["r"])]), 65)
        self.assertEqual(pool.fetchval.await_args.args[0],
                         "SELECT (tammarpg.publish_frames($1,$2,$3,$4,$5,$6,$7,$8::text[]))[1]")
        self.assertEqual(await queue.publish_events(1, [Event(e.event_id, "t", e.payload) for e in frame]), 64)
        sql, *args = pool.fetchval.await_args.args
        self.assertEqual((sql, len(args)), ("SELECT (tammarpg.publish_frame($1,$2,$3,$4,$5,$6,$7))[1]", 7))

        single = Queue(pool, auto_batch=False, compression=True)
        self.assertTrue(await single.publish_event(1, Event(uuid7(), "t", b"z" * 4096, required=["r"])))
        sql, *args = pool.fetchval.await_args.args
        self.assertEqual(sql, "SELECT tammarpg.publish_encoded_events($1,$2,$3,$4,$5,$6,$7,$8::text[])")
        self.assertEqual(args[7], ("r",))
        self.assertTrue(await single.publish_event(1, Event(uuid7(), "t", b"z" * 4096)))
        sql, *args = pool.fetchval.await_args.args
        self.assertEqual((sql, len(args)), ("SELECT tammarpg.publish_encoded_events($1,$2,$3,$4,$5,$6,$7)", 7))


class TurnTests(unittest.IsolatedAsyncioTestCase):
    async def test_ready_lanes_report_weights_and_fall_back_once(self):
        pool = SimpleNamespace(fetchval=AsyncMock(), fetchrow=AsyncMock(return_value=([4, 5], None, [3, 1])))
        queue = Queue(pool, auto_batch=False)
        self.assertEqual(await queue.ready_event_lanes("g"), LanePage([4, 5], None, [3, 1]))
        self.assertIn("ready_event_turns", pool.fetchrow.await_args.args[0])

        for error in (asyncpg.UndefinedFunctionError, asyncpg.InsufficientPrivilegeError):
            pool = SimpleNamespace(fetchval=AsyncMock(), fetchrow=AsyncMock(side_effect=[error(), ([4], 9), ([5], None)]))
            queue = Queue(pool, auto_batch=False)
            self.assertEqual(await queue.ready_event_lanes("g", limit=1), LanePage([4], 9))
            self.assertEqual(await queue.ready_event_lanes("g", after=9, limit=1), LanePage([5], None))
            self.assertEqual([call.args[0].split("(")[0] for call in pool.fetchrow.await_args_list], [
                "SELECT lanes,next_group,weights FROM tammarpg.ready_event_turns",
                "SELECT * FROM tammarpg.ready_event_lanes",
                "SELECT * FROM tammarpg.ready_event_lanes",
            ])

        pool = SimpleNamespace(fetchval=AsyncMock(), fetchrow=AsyncMock(side_effect=asyncpg.UndefinedTableError()))
        with self.assertRaises(asyncpg.UndefinedTableError):
            await Queue(pool, auto_batch=False).ready_event_lanes("g")

    async def test_workers_take_burst_times_weight_batches(self):
        order: list[int] = []
        stop = asyncio.Event()

        class Lanes:
            async def ready_event_lanes(self, group, **options):
                return LanePage([1, 2, 3], None, [3, 1, 2])

            async def process_events(self, lane, group, handle, **options):
                order.append(lane)
                if len(order) == 24:
                    stop.set()
                return options["limit"]

        await run_event_workers(Lanes(), "g", lambda event, lane: None, stop=stop, workers=1, burst=2, limit=10)
        self.assertEqual(order[:24], ([1] * 6 + [2] * 2 + [3] * 4) * 2)

    async def test_missing_short_or_invalid_weights_take_default_turns(self):
        for weights in (None, [], [3], [0, -2, 2.5], [None, True, 2]):
            order: list[int] = []
            stop = asyncio.Event()

            class Lanes:
                async def ready_event_lanes(self, group, **options):
                    return LanePage([1, 2, 3], None, weights)

                async def process_events(self, lane, group, handle, **options):
                    order.append(lane)
                    if len(order) == 30:
                        stop.set()
                    return options["limit"]

            with self.subTest(weights=weights):
                await asyncio.wait_for(run_event_workers(
                    Lanes(), "g", lambda event, lane: None, stop=stop, workers=1, burst=2, limit=10), 5)
                turns = [w if isinstance(w, int) and w > 1 else 1 for w in (weights or [])[:3]]
                turns += [1] * (3 - len(turns))
                cycle = [1] * (2 * turns[0]) + [2] * (2 * turns[1]) + [3] * (2 * turns[2])
                self.assertEqual(order[:len(cycle)], cycle)


class TopicAdminTests(unittest.IsolatedAsyncioTestCase):
    async def test_topic_lanes_are_cached_and_concurrent_misses_share_one_query(self):
        release = asyncio.Event()

        async def ensure(sql, path):
            await release.wait()
            return 4503599627370496 + len(path)

        pool = SimpleNamespace(fetchval=AsyncMock(side_effect=ensure))
        queue = Queue(pool, auto_batch=False)
        waiters = [asyncio.create_task(queue.topic("a:b")) for _ in range(10)]
        await asyncio.sleep(0)
        waiters[0].cancel()
        release.set()
        self.assertEqual(await asyncio.gather(*waiters[1:]), [4503599627370499] * 9)
        self.assertEqual(await queue.topic("a:b"), 4503599627370499)
        pool.fetchval.assert_awaited_once_with("SELECT tammarpg.ensure_topic($1)", "a:b")
        self.assertEqual(queue._topic_loads, {})
        with self.assertRaises(ValueError):
            await queue.topic("a::b")
        self.assertEqual(pool.fetchval.await_count, 1)

        with patch("tammarpg._topics._CACHE_LIMIT", 2):
            for path in ("x", "y", "z"):
                await queue.topic(path)
        self.assertLessEqual(len(queue._topic_lanes), 2)

    async def test_abandoned_lookup_still_completes_without_unretrieved_errors(self):
        errors = []
        asyncio.get_running_loop().set_exception_handler(lambda loop, context: errors.append(context))
        release = asyncio.Event()
        results = [asyncpg.InsufficientPrivilegeError(), 4503599627370500]

        async def ensure(sql, path):
            await release.wait()
            result = results.pop(0)
            if isinstance(result, Exception):
                raise result
            return result

        queue = Queue(SimpleNamespace(fetchval=AsyncMock(side_effect=ensure)), auto_batch=False)
        for _ in range(2):
            waiter = asyncio.create_task(queue.topic("p:q"))
            await asyncio.sleep(0)
            waiter.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiter
            release.set()
            for _ in range(5):
                await asyncio.sleep(0)
            release.clear()
        self.assertEqual(queue._topic_loads, {})
        self.assertEqual(await queue.topic("p:q"), 4503599627370500)
        gc.collect()
        await asyncio.sleep(0)
        self.assertEqual(errors, [])

    async def test_failed_lookup_is_not_cached(self):
        pool = SimpleNamespace(fetchval=AsyncMock(side_effect=[asyncpg.InsufficientPrivilegeError(), 4503599627370496]))
        queue = Queue(pool, auto_batch=False)
        results = await asyncio.gather(queue.topic("p"), queue.topic("p"), return_exceptions=True)
        self.assertTrue(all(isinstance(r, asyncpg.InsufficientPrivilegeError) for r in results))
        self.assertEqual(await queue.topic("p"), 4503599627370496)
        self.assertEqual(pool.fetchval.await_count, 2)

    async def test_drop_loops_until_done(self):
        pool = SimpleNamespace(fetchval=AsyncMock(side_effect=[5, 5, 2]), execute=AsyncMock(),
                               fetchrow=AsyncMock(side_effect=[(3, 10), (2, None)]))
        queue = Queue(pool, auto_batch=False)
        self.assertEqual(await queue.drop_events(1, group="g", types=["job.*"], batch_size=5), 12)
        self.assertEqual(pool.fetchval.await_args.args, ("SELECT tammarpg.drop_events($1,$2,$3,$4)", 1, "g", ["job.*"], 5))
        self.assertEqual(await queue.drop_topic_events("", batch_size=3), 5)
        self.assertEqual([call.args[1:] for call in pool.fetchrow.await_args_list],
                         [("", None, None, 3, 0), ("", None, None, 3, 10)])
        pool.fetchval = AsyncMock(side_effect=[False, False, True])
        await queue.drop_consumer_group(1, "g")
        self.assertEqual(pool.fetchval.await_count, 3)
        for call in (queue.drop_events(1, batch_size=0), queue.drop_events(1, types="job.*"),
                     queue.set_lane_weight(1, 1001), queue.set_topic_limit("a", 1, quantum=0)):
            with self.assertRaises((ValueError, TypeError)):
                await call
        with self.assertRaises(TypeError):
            await queue.set_topic_limit("a", None)
        # The SQL quota key holds a prefix of at most 250 bytes.
        for call in (queue.set_topic_limit("é" * 126, 1), queue.clear_topic_limit("x" * 251)):
            with self.assertRaisesRegex(ValueError, "250"):
                await call
        pool.execute.assert_not_awaited()
        await queue.set_topic_limit("é" * 125, 1)
        await queue.clear_topic_limit("x" * 250)
        self.assertEqual(pool.execute.await_count, 2)


@needs_database
class RequiredConsumerDatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def check(self, **options):
        queue = await Queue.connect(database=DATABASE, **options)
        db = await asyncpg.connect(database=DATABASE)
        lane = random_lane()
        b, c = "b" + tag(), "c" + tag()
        try:
            await queue.create_lane(lane)
            await queue.create_consumer_group(lane, b, filters=["job.*"])
            required = [b, c]
            single = Event(uuid7(), "job.a", b"single", required=required)
            batch = [Event(uuid7(), "job.a" if i % 3 else "other.x", b"p%d" % i, required=required)
                     for i in range(100)]
            self.assertTrue(await queue.publish_event(lane, single))
            self.assertEqual(await queue.publish_events(lane, batch), 100)
            # Concurrent single publications go through the batcher and its frames.
            burst = [Event(uuid7(), "job.a", bytes([i]) * 512, required=(c, b)) for i in range(128)]
            self.assertTrue(all(await asyncio.gather(*(queue.publish_event(lane, e) for e in burst))))
            with self.assertRaisesRegex(ValueError, "same required consumers"):
                await queue.publish_events(lane, [Event(uuid7(), "job.a", b"x", required=[b]),
                                                  Event(uuid7(), "job.a", b"y")])
            self.assertEqual(await queue.consume_events(lane, c, 10), [])
            with self.assertRaises(asyncpg.PostgresError) as caught:
                await queue.resume_consumer_group(lane, c)
            self.assertEqual(caught.exception.sqlstate, "55000")

            async def drain(group):
                seen = {}
                while events := await queue.consume_events(lane, group, 1000):
                    seen.update((e.event_id, e.payload) for e in events)
                    await queue.ack_events(lane, group, [e.receipt for e in events])
                return seen

            async def maintain():
                for _ in range(50):
                    if not await queue.maintain_consumer_events():
                        break

            self.assertEqual(len(await drain(b)), 229)
            await maintain()
            await queue.create_consumer_group(lane, c, filters=[])
            late = await drain(c)
            self.assertEqual(len(late), 229)
            self.assertEqual(late[single.event_id], b"single")
            self.assertEqual(late[burst[7].event_id], bytes([7]) * 512)
            await maintain()
            self.assertEqual(await db.fetchval(
                "SELECT count(*)::int FROM tammarpg.shared_event WHERE lane_id=$1 AND payload IS NOT NULL", lane), 0)
        finally:
            await queue.close()
            await db.close()

    async def test_raw_auto_batched(self):
        await self.check(compression=False)

    async def test_packed_frames(self):
        await self.check()

    async def test_encoded_without_auto_batch(self):
        await self.check(compression=True, auto_batch=False)


@needs_database
class ClientCheckDatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def test_client_checks_agree_with_sql(self):
        db = await asyncpg.connect(database=DATABASE)

        async def accepts(sql, value):
            try:
                await db.execute(sql, value)
            except asyncpg.PostgresError as error:
                self.assertEqual(error.sqlstate, "22023", (sql, value))
                return False
            return True

        def checks(check, value):
            try:
                check(value)
            except (TypeError, ValueError):
                return False
            return True

        chars = [chr(c) for c in range(1, 0x250)] + [chr(c) for c in (
            0x1680, 0x180e, 0x2000, 0x200a, 0x200b, 0x2028, 0x2029, 0x202f, 0x205f, 0x3000, 0xfeff, 0xfffd,
            0x1f600)]
        try:
            for c in chars:
                for text in (f"a{c}b", f"{c}ab", f"ab{c}"):
                    with self.subTest(char=hex(ord(c)), text=text):
                        # Paths match exactly. Names, filters and patterns are never
                        # rejected by the client when the database accepts them, or
                        # accepted when it rejects them, beyond the documented subsets.
                        self.assertEqual(checks(topic_path, text),
                                         await accepts("SELECT tammarpg._topic_path($1)", text))
                        if checks(consumer_name, text):
                            self.assertTrue(await accepts(
                                "SELECT tammarpg._check_consumer($1,'1 second',0,'0','0',false)", text))
                        self.assertEqual(checks(event_filters, [text]),
                                         await accepts("SELECT tammarpg._consumer_filters(ARRAY[$1])", text))
                        if not checks(topic_patterns, [text]):
                            self.assertFalse(await accepts("SELECT tammarpg._topic_pattern($1)", text))
            for size in (1024, 1025):
                for text in ("x" * size, "é" * (size // 2) + "x" * (size % 2)):
                    self.assertEqual(checks(topic_path, text), await accepts("SELECT tammarpg._topic_path($1)", text))
        finally:
            await db.close()


@needs_database
class TopicDatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def test_subscriptions_limits_holds_weights_and_drops_follow_prefixes(self):
        queue = await Queue.connect(database=DATABASE)
        root = "t" + tag()
        sink, paid = "sink" + tag(), "paid" + tag()
        try:
            kr = await queue.topic(f"{root}:kr:paid")
            self.assertGreaterEqual(kr, 4503599627370496)
            self.assertEqual(await queue.topic(f"{root}:kr:paid"), kr)
            us, refund = await asyncio.gather(queue.topic(f"{root}:us:paid"), queue.topic(f"{root}:kr:refund"))
            self.assertEqual(await queue.create_subscription(sink, [f"{root}:**"]), 3)
            self.assertEqual(await queue.create_subscription(paid, [f"{root}:*:paid"], max_retries=2), 2)
            self.assertEqual(await queue.create_subscription(paid, [f"{root}:*:paid"], max_retries=2), 0)
            with self.assertRaisesRegex(asyncpg.PostgresError, "another definition"):
                await queue.create_subscription(paid, [f"{root}:**"])
            jp = await queue.topic(f"{root}:jp:paid")
            self.assertEqual([t.path for t in await queue.topic_lanes(root)],
                             [f"{root}:{p}" for p in ("jp:paid", "kr:paid", "kr:refund", "us:paid")])
            self.assertEqual(await queue.topic_lanes(root, after=f"{root}:kr:paid", limit=1),
                             [TopicLane(refund, f"{root}:kr:refund")])

            await queue.set_topic_limit(root, 5, timedelta(seconds=60))
            await queue.set_topic_limit(f"{root}:kr", 2, timedelta(seconds=60))

            async def publish(lane):
                return await queue.publish_events(lane, [Event(uuid7(), "e", b"x") for _ in range(10)])

            for lane in (kr, us, jp):
                self.assertEqual(await publish(lane), 10)
            self.assertEqual(len(await queue.consume_events(kr, sink, 10)), 2)
            self.assertEqual(len(await queue.consume_events(us, sink, 10)), 3)
            self.assertEqual(len(await queue.consume_events(jp, sink, 10)), 0)
            await queue.clear_topic_limit(root)
            await queue.clear_topic_limit(f"{root}:kr")

            await queue.pause_consumer_group(us, paid)
            await queue.pause_topic(root, paid)
            later = await queue.topic(f"{root}:cn:paid")
            self.assertEqual(await publish(later), 10)
            self.assertEqual(await queue.consume_events(later, paid, 10), [])
            self.assertEqual(len(await queue.consume_events(later, sink, 10)), 10)
            await queue.resume_topic(root, paid)
            self.assertEqual(len(await queue.consume_events(later, paid, 10)), 10)
            self.assertEqual(await queue.consume_events(us, paid, 10), [])
            await queue.resume_consumer_group(us, paid)
            self.assertEqual(len(await queue.consume_events(us, paid, 1)), 1)

            await queue.set_topic_weight(f"{root}:kr", 4)
            page = await queue.ready_event_lanes(sink, limit=1000)
            self.assertIsNotNone(page.weights)
            self.assertEqual(page.weights[page.lanes.index(kr)], 4)
            await queue.set_topic_weight(f"{root}:kr", None)
            self.assertIsNone((await queue.ready_event_lanes(sink, limit=1000)).weights)

            self.assertEqual(await queue.drop_topic_events(root, group=sink, batch_size=3), 8 + 7 + 10)
            self.assertEqual(await queue.drop_topic_events(root, types=["e"]), 10 + 9 + 10)
            self.assertEqual(await queue.drop_events(kr), 0)
            await queue.drop_consumer_group(kr, sink)
            # The group is gone. Claims report an unknown group, as for any lane.
            with self.assertRaises(asyncpg.PostgresError) as caught:
                await queue.consume_events(kr, sink, 10)
            self.assertEqual(caught.exception.sqlstate, "P0002")
            self.assertTrue(await queue.drop_subscription(sink))
            self.assertFalse(await queue.drop_subscription(sink))
        finally:
            await queue.close()

    async def test_weighted_lanes_take_proportionally_longer_worker_turns(self):
        queue = await Queue.connect(database=DATABASE)
        group = "w" + tag()
        heavy, light = random_lane(), random_lane()
        try:
            for lane in (heavy, light):
                await queue.create_lane(lane)
                await queue.create_consumer_group(lane, group)
                await queue.publish_events(lane, [Event(uuid7(), "e", bytes(8)) for _ in range(400)])
            await queue.set_lane_weight(heavy, 3)
            order: list[int] = []
            stop = asyncio.Event()

            def handler(event, lane):
                order.append(lane)
                if len(order) == 320:
                    stop.set()

            await run_event_workers(queue, group, handler, stop=stop, workers=1, burst=1, limit=20)
            self.assertGreaterEqual(order.count(heavy), 2.5 * order.count(light), (order.count(heavy), order.count(light)))
        finally:
            await queue.close()


if __name__ == "__main__":
    unittest.main()
