import asyncio
from collections.abc import Awaitable, Callable, Coroutine
from inspect import isawaitable
from typing import TYPE_CHECKING, Any
from uuid import UUID

from ._scaling import LoadReader, SampleHandler, run_pool
from ._types import DeliveredEvent, EventHandler, LanePage, WorkerHandler

if TYPE_CHECKING:
    from ._queue import Queue


async def _run(work: Callable[[], Coroutine[Any, Any, None]], count: int) -> None:
    tasks = [asyncio.create_task(work()) for _ in range(count)]
    try:
        await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


async def process_events(
    queue: "Queue", lane: int, group: str, handler: EventHandler, limit: int,
    concurrency: int, scheduled: bool, worker: str | None,
) -> int:
    if not callable(handler):
        raise TypeError("handler must be callable")
    events = await queue.consume_events(lane, group, limit, scheduled=scheduled, worker=worker)
    count = len(events)
    if not count:
        return 0

    tickets: list[UUID | None] = [event.receipt for event in events]
    rejected: dict[str, list[UUID]] = {}
    errors: list[Exception] = []
    indices = iter(range(count))

    async def work() -> None:
        for i in indices:
            event = events[i]
            try:
                result = handler(event)
                if isawaitable(result):
                    await result
            except Exception as cause:
                reason = str(cause).replace("\0", "").strip().encode("utf-8", "replace")
                text = reason[:2048].decode("utf-8", "ignore") or "Event handler failed"
                rejected.setdefault(text, []).append(event.receipt)
                tickets[i] = None
                error = RuntimeError(f"handler failed for event {event.event_id}")
                error.__cause__ = cause
                errors.append(error)

    if concurrency == 1 or count == 1:
        await work()
    else:
        await _run(work, min(count, concurrency))
    events.clear()

    successes = [ticket for ticket in tickets if ticket is not None]
    if successes:
        try:
            if await queue._ack_events(lane, group, successes) != len(successes):
                raise RuntimeError("one or more event ACKs were rejected")
        except Exception as error:
            errors.append(error)
    for reason, receipts in rejected.items():
        try:
            if await queue.fail_events(lane, group, receipts, reason) != len(receipts):
                raise RuntimeError("one or more event failures were rejected")
        except Exception as error:
            errors.append(error)
    if errors:
        raise ExceptionGroup("consumer group processing failed", errors)
    return count


async def run_event_workers(
    queue: "Queue", group: str, handler: WorkerHandler, *, stop: asyncio.Event | None = None,
    workers: int | None = None, limit: int = 64, concurrency: int = 1, scheduled: bool = False,
    worker: str | None = None, page_size: int = 128, burst: int = 8, idle_delay: float = 0.025,
    min_workers: int = 1, max_workers: int = 16, initial: int | None = None,
    workers_per_unit: float = 1, target_latency: float = 0.025, interval: float = 1,
    read_load: LoadReader | None = None, on_sample: SampleHandler | None = None,
) -> None:
    """Poll ready lanes and finish in-flight batches when stop is set.

    A worker keeps a busy lane for burst batches times the lane's weight.
    """
    if not callable(handler):
        raise TypeError("handler must be callable")
    for value, high in ((limit, 1000), (concurrency, 1000), (page_size, 1000), (burst, 1024)):
        if type(value) is not int or not 1 <= value <= high:
            raise ValueError(f"worker count, batch, concurrency, page and burst must be from 1 to {high}")
    if workers is not None:
        min_workers = max_workers = workers
    ceiling = 1024 if workers is not None else 256
    if type(max_workers) is not int or not 1 <= max_workers <= ceiling:
        raise ValueError(f"expected 1..{ceiling} worker slots")
    lanes: list[int | None] = [None] * max_workers
    remaining = [0] * max_workers
    discovery = asyncio.Lock()
    page = LanePage([], None)
    cursor = available = 0
    idle_until = 0.0
    loop = asyncio.get_running_loop()

    async def next_lane(halt: asyncio.Event) -> tuple[int, int] | None:
        nonlocal page, cursor, available, idle_until
        async with discovery:
            while not halt.is_set() and loop.time() >= idle_until:
                if cursor < available:
                    index = cursor % len(page.lanes)
                    cursor += 1
                    turns = burst
                    weights = page.weights
                    if weights and index < len(weights):
                        weight = weights[index]
                        # A missing, short or invalid list keeps the default of 1,
                        # so the turn counter always reaches 0 and moves on.
                        if isinstance(weight, int) and weight > 1:
                            turns = burst * weight
                    return page.lanes[index], turns
                first = page.next is None
                page = await queue.ready_event_lanes(
                    group, after=page.next or 0, limit=page_size, scheduled=scheduled,
                )
                cursor = 0
                available = len(page.lanes)
                if page.next is None:
                    if not available:
                        idle_until = loop.time() + idle_delay
                    elif first:
                        # Let workers share lanes when the whole scan fits on one page.
                        available = max(available, max_workers)
            return None

    async def poll(slot: int, halt: asyncio.Event) -> int:
        lane = lanes[slot]
        if lane is None:
            turn = await next_lane(halt)
            if turn is None or halt.is_set():
                return 0
            lane, remaining[slot] = turn
            lanes[slot] = lane

        def handle(event: DeliveredEvent, selected: int = lane) -> Awaitable[None] | None:
            return handler(event, selected)

        count = await queue.process_events(
            lane, group, handle, scheduled=scheduled, worker=worker, limit=limit, concurrency=concurrency,
        )
        remaining[slot] -= 1
        if not count or not remaining[slot] or (count < limit and cursor < len(page.lanes)):
            lanes[slot] = None
        return count

    await run_pool(
        poll, max_workers, min_workers=min_workers, max_workers=max_workers, initial=initial,
        workers_per_unit=workers_per_unit, target_latency=target_latency, interval=interval,
        idle_delay=idle_delay, stop=stop, read_load=read_load, on_sample=on_sample,
    )
