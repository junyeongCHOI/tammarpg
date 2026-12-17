import asyncio
from collections.abc import Awaitable, Callable, Coroutine
from inspect import isawaitable
from math import isfinite
from typing import TYPE_CHECKING, Any
from uuid import UUID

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
            if await queue.ack_events(lane, group, successes) != len(successes):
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
    workers: int = 16, limit: int = 64, concurrency: int = 1, scheduled: bool = False,
    worker: str | None = None, page_size: int = 128, burst: int = 8, idle_delay: float = 0.025,
) -> None:
    """Poll ready lanes and finish in-flight batches when stop is set."""
    if not callable(handler):
        raise TypeError("handler must be callable")
    for value, high in ((workers, 1024), (limit, 1000), (concurrency, 1000), (page_size, 1000), (burst, 1024)):
        if type(value) is not int or not 1 <= value <= high:
            raise ValueError(f"worker count, batch, concurrency, page and burst must be from 1 to {high}")
    if not isfinite(idle_delay) or idle_delay <= 0:
        raise ValueError("idle_delay must be a positive number of seconds")
    if stop is not None and stop.is_set():
        return

    halt = asyncio.Event()
    discovery = asyncio.Lock()
    page = LanePage([], None)
    cursor = available = 0
    idle_until = 0.0
    errors: list[Exception] = []
    loop = asyncio.get_running_loop()

    async def next_lane() -> int | None:
        nonlocal page, cursor, available, idle_until
        async with discovery:
            while not halt.is_set() and loop.time() >= idle_until:
                if cursor < available:
                    lane = page.lanes[cursor % len(page.lanes)]
                    cursor += 1
                    return lane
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
                        available = max(available, workers)
            return None

    async def work() -> None:
        try:
            while not halt.is_set():
                lane = await next_lane()
                if lane is not None:
                    def handle(event: DeliveredEvent, selected: int = lane) -> Awaitable[None] | None:
                        return handler(event, selected)

                    for _ in range(burst):
                        if halt.is_set():
                            return
                        count = await queue.process_events(
                            lane, group, handle, scheduled=scheduled, worker=worker,
                            limit=limit, concurrency=concurrency,
                        )
                        if count < limit:
                            break
                    if count:
                        continue
                try:
                    await asyncio.wait_for(halt.wait(), idle_delay)
                except TimeoutError:
                    pass
        except Exception as error:
            errors.append(error)
            halt.set()

    async def watch_stop(signal: asyncio.Event) -> None:
        await signal.wait()
        halt.set()

    watcher = asyncio.create_task(watch_stop(stop)) if stop is not None else None
    try:
        await _run(work, workers)
    finally:
        if watcher is not None:
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
    if errors:
        raise ExceptionGroup("event workers failed", errors)
