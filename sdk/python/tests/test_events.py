import asyncio
import gc
import time
import tracemalloc
import unittest
from datetime import UTC, datetime
from struct import pack
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import UUID
from weakref import ref

import asyncpg

from tammarpg import DeliveredEvent, Event, PayloadCodec, Queue, uuid7
from tammarpg._queue import _BIND_HEADERS, _BIND_PER_EVENT, _frame_starts


PREFIX = UUID("3ea99a49-da57-8d26-9252-134fe88bb000").int


def receipts(count, prefix=PREFIX):
    return tuple(UUID(int=prefix + member) for member in range(1, count + 1))


class IdTests(unittest.TestCase):
    def test_uuid7_is_time_ordered(self):
        first = uuid7()
        time.sleep(0.002)
        second = uuid7()
        self.assertEqual((first.version, first.variant), (7, "specified in RFC 4122"))
        self.assertLess(first.bytes[:6], second.bytes[:6])
        self.assertLess(abs(int.from_bytes(first.bytes[:6], "big") - time.time_ns() // 1_000_000), 1000)


class FrameTests(unittest.TestCase):
    def test_frame_layout_and_members(self):
        codec = PayloadCodec()
        # A trailing single member belongs in a two-member frame.
        for count, sizes in ((2, [2]), (64, [64]), (65, [63, 2]), (129, [64, 63, 2])):
            with self.subTest(count=count):
                bodies = [pack("!I", n) + b"event content" * 24 for n in range(count)]
                frames = codec.pack(bodies)
                self.assertIsNotNone(frames)
                offset = 0
                for frame, size in zip(frames, sizes, strict=True):
                    members = bodies[offset:offset + size]
                    encoded = pack("!5i", 1, 0, 17, size, 1)
                    for body in members:
                        encoded += pack("!I", len(body)) + body
                    self.assertEqual(codec.decode(frame, frame=True), encoded)
                    self.assertEqual(list(map(bytes, codec.unpack(frame))), members)
                    offset += size

    def test_receipt_compaction_requires_complete_distinct_frames(self):
        first, second = receipts(64), receipts(64, PREFIX + 4096)
        self.assertEqual(_frame_starts(first + second), [first[0], second[0]])
        wrong_version = UUID(int=PREFIX, version=4).int
        for invalid in (first[:-1], first + first, first[:30] + (first[31],) + first[31:],
                        receipts(64, wrong_version)):
            self.assertIsNone(_frame_starts(invalid))


class QueueTests(unittest.IsolatedAsyncioTestCase):
    async def test_idle_buffer_is_released_and_canceled_caller_still_flushes(self):
        pool = SimpleNamespace(fetchval=AsyncMock(return_value=[1]), close=AsyncMock())
        queue = Queue(pool, auto_batch=False)
        for i in range(1000):
            queue.buffered(i)
        gc.collect()
        self.assertEqual(len(queue._buffered), 0)

        lane = queue.buffered(1, max_wait=100)
        remaining = ref(lane)
        send = asyncio.create_task(lane.enqueue(UUID(int=1), b"accepted"))
        await asyncio.sleep(0)
        send.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await send
        del lane, send
        await asyncio.sleep(0)
        gc.collect()
        self.assertIsNotNone(remaining())
        await queue.flush()
        pool.fetchval.assert_awaited_once()
        await queue.close()
        await asyncio.sleep(0)
        gc.collect()
        self.assertIsNone(remaining())

    async def test_close_error_survives_without_retaining_inflight_payload(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def fail(*args):
            started.set()
            await release.wait()
            raise RuntimeError("synthetic write failure")

        pool = SimpleNamespace(fetchval=fail, close=AsyncMock())
        queue = Queue(pool, compression=False)

        async def publish():
            with self.assertRaisesRegex(RuntimeError, "synthetic"):
                await queue.publish_event(1, Event(UUID(int=1), "probe", b"x" * (4 << 20)))

        tracemalloc.start()
        try:
            before = tracemalloc.get_traced_memory()[0]
            send = asyncio.create_task(publish())
            await started.wait()
            closing = asyncio.create_task(queue.close())
            for _ in range(5):
                await asyncio.sleep(0)
            release.set()
            with self.assertRaises(BaseExceptionGroup):
                await closing
            await send
            del send, closing
            gc.collect()
            self.assertLess(tracemalloc.get_traced_memory()[0] - before, 1 << 20)
            with self.assertRaises(BaseExceptionGroup):
                await queue.close()
        finally:
            tracemalloc.stop()

    async def test_compact_claim_preserves_metadata_and_receipts(self):
        due = datetime(2027, 1, 1, tzinfo=UTC)
        ids = [UUID(int=n) for n in range(1, 65)]
        bodies = [pack("!I", n) + b"x" * 252 for n in range(64)]
        expected_receipts = receipts(64)
        frame, = PayloadCodec().pack(bodies)
        row = (None, "work.done", None, expected_receipts[0], 1, None, None, due, 1, None, frame, ids)
        pool = SimpleNamespace(fetch=AsyncMock(return_value=[row]), fetchval=AsyncMock(return_value=64))
        queue = Queue(pool, auto_batch=False)
        events = await queue.consume_events(1, "worker", 64)
        self.assertEqual(events, [DeliveredEvent(event_id, "work.done", body, receipt, 1, None, None, due)
                                  for event_id, body, receipt in zip(ids, bodies, expected_receipts)])
        self.assertEqual(await queue.ack_events(1, "worker", expected_receipts), 64)
        self.assertEqual(pool.fetchval.await_args.args[1:], (1, "worker", [expected_receipts[0]]))

    async def test_ack_falls_back_for_older_schema(self):
        expected_receipts = receipts(64)
        pool = SimpleNamespace(fetchval=AsyncMock(side_effect=[asyncpg.UndefinedFunctionError(), 64, 64]))
        queue = Queue(pool, auto_batch=False)
        self.assertEqual(await queue.ack_events(1, "worker", expected_receipts), 64)
        self.assertEqual(await queue.ack_events(1, "worker", expected_receipts), 64)
        self.assertEqual([call.args[0].split("(")[0] for call in pool.fetchval.await_args_list],
                         ["SELECT tammarpg.ack_event_frames", "SELECT tammarpg.ack_events", "SELECT tammarpg.ack_events"])
        self.assertEqual(pool.fetchval.await_args.args[3], expected_receipts)

    async def test_bind_limit_counts_utf8_bytes_for_repeated_types(self):
        pool = SimpleNamespace(fetchval=AsyncMock(return_value=2))
        queue = Queue(pool, auto_batch=False, compression=False)
        kind = "한글"
        batch = [Event(UUID(int=n), kind, b"payload") for n in range(1, 3)]

        required = _BIND_HEADERS + 2 * (_BIND_PER_EVENT + len(kind.encode("utf-8")) + len(b"payload"))
        with patch("tammarpg._queue._BIND_LIMIT", required - 1):
            with self.assertRaisesRegex(ValueError, "bind limit"):
                await queue.publish_events(1, batch)
        pool.fetchval.assert_not_awaited()
        with patch("tammarpg._queue._BIND_LIMIT", required):
            self.assertEqual(await queue.publish_events(1, batch), 2)
        pool.fetchval.assert_awaited_once()
