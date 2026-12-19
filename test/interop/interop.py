import asyncio
import os
import sys
from uuid import UUID

from tammarpg import AutoBatchOptions, Event, Queue

REQUIRED = os.environ.get("TAMMARPG_INTEROP_REQUIRED")
REQUIRED = REQUIRED.split(",") if REQUIRED else None

COUNT = 128
BATCH = 64
EVENT_TYPE = "interop.binary"
RETAINED_INDEX = 47


def event_id(lane, index):
    suffix = (lane & 0xFFFF) * 256 + index
    return UUID(f"12345678-90ab-4cde-8123-{suffix:012x}")


def payload(index):
    return index.to_bytes(4, "big") + b"\xa5" * 252


async def run(mode, lane, group=None):
    lane = int(lane)
    options = AutoBatchOptions(max_items=BATCH, max_wait=1) if mode == "auto" else False
    async with await Queue.connect(auto_batch=options) as queue:
        if mode == "compact-and-recover":
            assert await queue.maintain_consumer_events() == 1
            retained_id = event_id(lane, RETAINED_INDEX)
            assert await queue.redrive_events(lane, group, [retained_id]) == 1
            (item,) = await queue.consume_events(lane, group, 1)
            assert item.event_id == retained_id
            assert item.type == EVENT_TYPE and item.attempt == 1
            assert item.payload == payload(RETAINED_INDEX)
            assert await queue.ack_events(lane, group, [item.receipt]) == 1
            return

        if mode == "read":
            seen = set()
            while len(seen) < COUNT:
                items = await queue.consume_events(lane, group, BATCH if seen else 1)
                assert items and len(seen) + len(items) <= COUNT
                for item in items:
                    i = int.from_bytes(item.payload[:4], "big")
                    assert i < COUNT and i not in seen, f"unexpected event index {i}"
                    assert item.event_id == event_id(lane, i)
                    assert item.type == EVENT_TYPE and item.attempt == 1
                    assert item.payload == payload(i)
                    seen.add(i)
                assert await queue.ack_events(lane, group, [item.receipt for item in items]) == len(items)
            assert not await queue.consume_events(lane, group, 1)
            assert await queue.ack_events(lane, group, [UUID(int=0)]) == 0
            return

        items = [Event(event_id(lane, i), EVENT_TYPE, payload(i), required=REQUIRED) for i in range(COUNT)]
        if mode == "bulk":
            assert await queue.publish_events(lane, items) == COUNT
            assert await queue.publish_events(lane, items) == 0
        else:
            assert mode == "auto"
            for expected in (True, False):
                for start in range(0, COUNT, BATCH):
                    results = await asyncio.gather(
                        *(queue.publish_event(lane, item) for item in items[start : start + BATCH])
                    )
                    assert all(added is expected for added in results)


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(run(*sys.argv[1:]), timeout=30))
