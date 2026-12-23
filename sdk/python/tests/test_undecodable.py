import asyncio
import os
import unittest

from tammarpg import Event, PayloadCodec, Queue, run_event_workers, uuid7
from tammarpg._codec import MAGIC

DATABASE = os.environ.get("TAMMARPG_TOPICS_DATABASE")
MARKED = MAGIC + b"not an envelope"
ENVELOPE = PayloadCodec().encode(MARKED)


class CodecTests(unittest.TestCase):
    def test_decode_mode_escapes_the_reserved_prefixes(self):
        codec = PayloadCodec(mode="decode")
        for body in (MARKED, ENVELOPE):
            self.assertFalse(codec.can_store_raw(body))
            self.assertNotEqual(codec.encode(body), body)
            self.assertEqual(codec.decode(codec.encode(body)), body)
        large = bytes(100_000)
        self.assertTrue(codec.can_store_raw(large))
        self.assertIs(codec.encode(large), large)
        for text in ("~pqz1:", "~pqz1:z", "~pqz1:rx", "plain", "x" * 10_000):
            self.assertEqual(codec.encode_text(text), "~pqz1:r" + text if text.startswith("~") else text)
            self.assertEqual(codec.decode_text(codec.encode_text(text)), text)
        self.assertEqual(PayloadCodec(mode="raw").encode(MARKED), MARKED)


@unittest.skipUnless(DATABASE, "set TAMMARPG_TOPICS_DATABASE to a database with sql/install.sql applied")
class UndecodableTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.queue = await Queue.connect(database=DATABASE)
        self.addAsyncCleanup(self.queue.close)
        self.group = f"bad-{uuid7().hex}"

    async def lane(self, **options):
        lane = uuid7().int >> 66
        await self.queue.create_lane(lane)
        await self.queue.create_consumer_group(lane, self.group, **options)
        return lane

    async def store(self, lane, body):
        event_id = uuid7()
        await self.queue._pool.execute(
            "SELECT tammarpg.publish_event($1,$2,'test.event',$3)", lane, event_id, body)
        return event_id

    async def test_decode_mode_round_trips_on_every_publish_path(self):
        for auto_batch in (True, False):
            lane = await self.lane()
            writer = await Queue.connect(database=DATABASE, compression="decode", auto_batch=auto_batch)
            self.addAsyncCleanup(writer.close)
            sent = {uuid7(): body for body in (MARKED, ENVELOPE, b"plain", bytes(5000), MARKED, ENVELOPE)}
            events = [Event(key, "test.event", body) for key, body in sent.items()]
            self.assertEqual(await asyncio.gather(*(writer.publish_event(lane, e) for e in events[:4])), [True] * 4)
            self.assertEqual(await writer.publish_events(lane, events[4:]), 2)
            self.assertEqual(await writer.publish_events(lane, events), 0)
            for queue in (self.queue, writer):
                got = await queue.consume_events(lane, self.group, 3)
                self.assertEqual([e.payload for e in got], [sent[e.event_id] for e in got])
                self.assertEqual(len(got), 3)

    async def test_one_undecodable_event_fails_alone(self):
        lane = await self.lane()
        await self.queue.publish_event(lane, Event(uuid7(), "test.event", b"one"))
        bad = await self.store(lane, MARKED)
        await self.queue.publish_event(lane, Event(uuid7(), "test.event", b"two"))
        seen = []
        self.assertEqual(await self.queue.process_events(lane, self.group, lambda e: seen.append(e.payload)), 3)
        self.assertEqual(seen, [b"one", b"two"])
        [letter] = await self.queue.dead_letters(lane, self.group)
        self.assertEqual((letter.event_id, letter.payload), (bad, b""))
        self.assertIn("cannot be decoded", letter.payload_error)
        self.assertEqual(letter.reason, letter.payload_error)
        self.assertTrue(await self.queue.discard_event(lane, self.group, bad))

    async def test_a_broken_frame_costs_only_its_own_events(self):
        for limit in (1000, 5):
            lane = await self.lane()
            batches = [[Event(uuid7(), "test.event", b"%d %d " % (n, i) * 40) for i in range(64)] for n in range(2)]
            for batch in batches:
                self.assertEqual(await self.queue.publish_events(lane, batch), 64)
            self.assertEqual(await self.queue._pool.execute(
                "UPDATE tammarpg.shared_frame SET data=set_byte(data,20,get_byte(data,20)#255) WHERE frame_id="
                "(SELECT min(pack_id) FROM tammarpg.shared_event WHERE lane_id=$1)", lane), "UPDATE 1")
            seen = set()
            while await self.queue.process_events(lane, self.group, lambda e: seen.add(e.event_id), limit=limit):
                pass
            self.assertEqual(seen, {e.event_id for e in batches[1]})
            letters = await self.queue.dead_letters(lane, self.group, 1000)
            self.assertEqual({x.event_id for x in letters if x.payload_error}, {e.event_id for e in batches[0]})

    async def test_workers_keep_running(self):
        lane = await self.lane()
        for _ in range(20):
            await self.store(lane, MARKED)
        await self.queue.publish_event(lane, Event(uuid7(), "test.event", b"last"))
        stop, seen = asyncio.Event(), []

        def handle(event, _):
            seen.append(event.payload)
            stop.set()

        async with asyncio.timeout(10):
            await run_event_workers(self.queue, self.group, handle, stop=stop, limit=4)
        self.assertEqual(seen, [b"last"])
        self.assertEqual(len(await self.queue.dead_letters(lane, self.group)), 20)


if __name__ == "__main__":
    unittest.main()
