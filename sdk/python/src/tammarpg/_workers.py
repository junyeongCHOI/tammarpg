import asyncio
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from inspect import isawaitable
from typing import TYPE_CHECKING, Any
from uuid import UUID

from ._scaling import LoadReader, Pool, SampleHandler, run_pool
from ._sleep import FOREVER, QUIET, Sleeper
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
    claimed: Callable[[int, bool], None] | None = None,
) -> int:
    """claimed learns the size of the claim before any handler runs, and whether the lane may hold more."""
    if not callable(handler):
        raise TypeError("handler must be callable")
    events = await queue.consume_events(lane, group, limit, scheduled=scheduled, worker=worker)
    count = len(events)
    if claimed:
        # A pack is claimed whole, so a short one says nothing about the lane. Short single events usually
        # drain it; if a pack was behind them, the next scan finds it.
        claimed(count, count == limit or count > 0 and events[0].receipt.version == 8)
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


# A claim stuck longer than this no longer keeps other workers off its lane.
_STUCK = 1.0


@dataclass(slots=True)
class _LaneLoad:
    """Claims on one lane. Workers join only as fast as claims keep finding events."""
    claims: int = 0
    width: int = 1
    since: float = 0.0


async def run_event_workers(
    queue: "Queue", group: str, handler: WorkerHandler, *, stop: asyncio.Event | None = None,
    workers: int | None = None, limit: int = 64, concurrency: int = 1, scheduled: bool = False,
    worker: str | None = None, page_size: int = 128, burst: int = 8, idle_delay: float = 0.025,
    min_workers: int = 1, max_workers: int = 16, initial: int | None = None,
    workers_per_unit: float = 1, target_latency: float = 0.025, interval: float = 1,
    read_load: LoadReader | None = None, on_sample: SampleHandler | None = None,
    max_idle_delay: float | None = None, sleep: bool = False,
) -> None:
    """Poll ready lanes and finish in-flight batches when stop is set.

    A worker keeps a busy lane for burst batches times the lane's weight. Consecutive empty scans
    double idle_delay up to max_idle_delay, by default idle_delay itself.

    With sleep, a worker without events for a quarter second stops all queries until the next scheduled time
    or a notification from PostgreSQL. It borrows a pool connection meanwhile, which must be able to LISTEN,
    so not one behind a transaction-mode pooler.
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
    from ._queue import Queue

    # A wrapped or patched queue reports no claims, so its first handler call stands in for one.
    reports = isinstance(queue, Queue) and getattr(queue.process_events, "__func__", None) is Queue.process_events
    longest = idle_delay if max_idle_delay is None else max_idle_delay
    active: list[tuple[int, int] | None] = [None] * max_workers
    discovery = asyncio.Lock()
    page = LanePage([], None)
    # Indexes into page.lanes: each open lane once, then the workers that may share one.
    turns: list[int] = []
    cursor = available = scans = 0
    single = False
    progress = False  # Whether a claim found events since the current pass over the pages began.
    idle, idle_until, scanned = idle_delay, 0.0, 0.0
    loads: dict[int, _LaneLoad] = {}
    loop = asyncio.get_running_loop()
    sleeper = queue._sleeper(group, scheduled) if sleep else None
    shared: Pool | None = None
    dozing: asyncio.Task[None] | None = None
    asleep = False
    quiet = retry = 0.0  # When claims stopped finding events, and the delay after a refused sleep.
    failure: Exception | None = None

    async def scan() -> bool:
        """Fetch the next page. False means that no turn is left and the next scan can wait."""
        nonlocal page, turns, cursor, available, scans, single, progress, scanned, asleep
        if sleeper and asleep:
            asleep = False
            sleeper.leave()
        now = loop.time()
        # A claim in flight may be taking the very events that make its lane look ready.
        free = {lane: load.width - load.claims for lane, load in loads.items() if now - load.since < _STUCK}
        first = page.next is None
        if first:
            progress = False
        page = await queue.ready_event_lanes(group, after=page.next or 0, limit=page_size, scheduled=scheduled)
        scans += 1
        single = first and page.next is None
        if single and loads:
            listed = set(page.lanes)
            for lane in [lane for lane, load in loads.items() if not load.claims and lane not in listed]:
                del loads[lane]
        room = [free[lane] if lane in free else loads[lane].width if lane in loads else 1 for lane in page.lanes]
        turns = [i for i, n in enumerate(room) if n > 0]
        available, cursor, depth = len(turns), 0, 1
        while single and len(turns) < max_workers:
            shared = [i for i, n in enumerate(room) if n > depth]
            if not shared:
                break
            turns += shared
            depth += 1
        scanned = loop.time()
        if not page.lanes and page.next is None:
            # An empty last page says nothing about the lanes passed earlier.
            if progress and not first:
                return True
            pause()
        return bool(turns) or page.next is not None

    def pause() -> None:
        nonlocal idle, idle_until, quiet, dozing, asleep
        idle_until = scanned + idle
        idle = min(longest, idle * 2)
        quiet = quiet or scanned
        if sleeper and dozing is None and scanned - quiet >= QUIET:
            asleep, idle_until = True, scanned + FOREVER
            dozing = asyncio.create_task(doze(sleeper))

    async def doze(sleeper: Sleeper) -> None:
        nonlocal dozing, failure
        try:
            await sleeper.sleep()
        except Exception as error:
            failure = error
        dozing = None
        rise()

    def rise() -> None:
        nonlocal asleep, idle_until, quiet, retry
        if not asleep or not sleeper:
            return
        asleep = False
        # Work it cannot claim, such as rows locked by others, must not make it spin.
        idle_until = loop.time() + retry
        retry = 0.0 if sleeper.slept else min(QUIET, max(idle_delay, retry * 2))
        if sleeper.signalled:
            quiet = 0.0
        if shared:
            shared.wake()

    if sleeper:
        sleeper.awake = rise  # type: ignore[method-assign]

    def fruitless(now: float) -> bool:
        """The last pass listed lanes, but no claim found an event there: all expired or locked by others."""
        return not progress and page.next is None and bool(page.lanes) and not any(
            load.claims and now - load.since < _STUCK for load in loads.values())

    async def next_lane(halt: asyncio.Event) -> tuple[int, int] | None:
        nonlocal page, turns, cursor, available
        seen = scans
        async with discovery:
            # A scan that ended while this worker waited also answers for it.
            fresh = scans != seen and page.next is None
            while not halt.is_set():
                if failure:
                    raise failure
                now = loop.time()
                if cursor < available or cursor < len(turns) and now - scanned < idle_delay:
                    return take()
                if fruitless(now):
                    page, turns, cursor, available = LanePage([], None), [], 0, 0
                    pause()
                if fresh or now < idle_until:
                    return None
                if not await scan():
                    return None
            return None

    def take() -> tuple[int, int]:
        nonlocal cursor
        index = turns[cursor]
        cursor += 1
        weights = page.weights
        # Missing or invalid weights stay 1, so the turn counter still reaches 0.
        weight = weights[index] if weights and index < len(weights) else 1
        return page.lanes[index], burst * weight if isinstance(weight, int) and weight > 1 else burst

    async def poll(slot: int, pool: Pool) -> int:
        nonlocal shared
        shared = pool
        turn = active[slot] or await next_lane(pool.halt)
        active[slot] = None
        if turn is None or pool.halt.is_set():
            return 0
        lane, remaining = turn
        load = loads.setdefault(lane, _LaneLoad())
        load.claims += 1
        load.since = loop.time()
        settled = more = False

        def settle(count: int, rest: bool) -> None:
            nonlocal settled, more, idle, idle_until, progress, quiet, retry
            if settled:
                return
            settled, more = True, rest
            load.claims -= 1
            if not count:
                load.width = 1
                del turns[available:]
            else:
                progress, idle = True, idle_delay
                quiet = retry = 0.0
                if single and load.width < max_workers:
                    load.width += 1
            if rest:
                idle_until = 0.0
                pool.wake()
            if load.width == 1 and not load.claims and loads.get(lane) is load:
                del loads[lane]

        def handle(event: DeliveredEvent) -> Awaitable[None] | None:
            settle(1, True)
            return handler(event, lane)

        try:
            if reports:
                count = await queue._process_claim(lane, group, handle, limit, concurrency, scheduled, worker, settle)
            else:
                count = await queue.process_events(
                    lane, group, handle, scheduled=scheduled, worker=worker, limit=limit, concurrency=concurrency,
                )
                settle(count, count > 0)
        finally:
            settle(0, False)
        if more and remaining > 1:
            active[slot] = lane, remaining - 1
        return count

    def idle_wait() -> float:
        left = idle_until - loop.time()
        return left if left > 0 else idle_delay

    try:
        await run_pool(
            poll, max_workers, min_workers=min_workers, max_workers=max_workers, initial=initial,
            workers_per_unit=workers_per_unit, target_latency=target_latency, interval=interval,
            idle_delay=idle_delay, stop=stop, read_load=read_load, on_sample=on_sample,
            max_idle_delay=max_idle_delay, idle_wait=idle_wait,
        )
    finally:
        if sleeper:
            queue._sleepers.discard(sleeper)
            sleeper.close()
            if dozing:
                await asyncio.shield(dozing)
