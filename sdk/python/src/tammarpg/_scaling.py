import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from inspect import isawaitable
from math import inf, isfinite
from typing import Any

_SHARDS = 16


def worker_shards(worker_id: int, workers: int) -> list[int]:
    if type(worker_id) is not int or type(workers) is not int or not 0 <= worker_id < workers <= _SHARDS:
        raise ValueError("expected 1..16 workers and a zero-based worker ID")
    return list(range(worker_id, _SHARDS, workers))


def workers_for_capacity(
    capacity: float, workers_per_unit: float = 1, min_workers: int = 1, max_workers: int = _SHARDS,
) -> int:
    if (type(min_workers) is not int or type(max_workers) is not int
            or not 1 <= min_workers <= max_workers <= (1024 if min_workers == max_workers else 256)
            or not isfinite(capacity) or capacity < 0
            or not isfinite(workers_per_unit) or workers_per_unit <= 0):
        raise ValueError("invalid capacity, workers per unit or worker bounds")
    return max(min_workers, int(min(max_workers, capacity * workers_per_unit)))


@dataclass(frozen=True, slots=True)
class WorkerLoad:
    capacity: float | None = None
    backlog: int | None = None


@dataclass(frozen=True, slots=True)
class WorkerSample:
    """Timing fields are in seconds."""
    elapsed: float
    completed: int
    hit_ratio: float
    mean_latency: float
    capacity: float | None = None
    backlog: int | None = None


LoadReader = Callable[[], WorkerLoad | Awaitable[WorkerLoad]]
SampleHandler = Callable[[WorkerSample, int], None | Awaitable[None]]


class AdaptiveWorkers:
    """Adjust concurrency between complete measurement windows."""

    def __init__(
        self, *, min_workers: int = 1, max_workers: int = _SHARDS, initial: int | None = None,
        workers_per_unit: float = 1, target_latency: float = 0.025,
    ):
        workers_for_capacity(1, workers_per_unit, min_workers, max_workers)
        if initial is None:
            initial = min_workers
        if type(initial) is not int or not min_workers <= initial <= max_workers:
            raise ValueError("initial worker count outside bounds")
        if not isfinite(target_latency) or target_latency <= 0:
            raise ValueError("expected positive target latency")
        self._min, self._max = min_workers, max_workers
        self._factor, self._target = workers_per_unit, target_latency
        self._width = initial
        self._ceiling = self._limit = max_workers
        self._busy = self._idle = self._slow = self._retry = self._prior = 0
        self._baseline = self._rate = 0.0
        self._samples = 0
        self._settle = False

    @property
    def concurrency(self) -> int:
        return self._width

    def _resize(self, width: int) -> int:
        self._busy = self._idle = self._slow = self._prior = 0
        self._settle = True
        self._width = width
        return width

    def update(self, sample: WorkerSample) -> int:
        s = sample
        if (not isfinite(s.elapsed) or s.elapsed <= 0 or not 0 <= s.hit_ratio <= 1
                or type(s.completed) is not int or s.completed < 0
                or not isfinite(s.mean_latency) or s.mean_latency < 0
                or s.backlog is not None and (type(s.backlog) is not int or s.backlog < 0)):
            raise ValueError("invalid worker sample")
        if s.capacity is not None:
            limit = workers_for_capacity(s.capacity, self._factor, self._min, self._max)
            if limit != self._limit:
                self._limit = self._ceiling = limit
                self._retry = self._prior = self._busy = 0
                if self._width > limit:
                    return self._resize(limit)
        if self._settle:
            self._settle = False
            return self._width

        rate = s.completed / s.elapsed
        busy = s.completed > 0 and (s.hit_ratio >= 0.7 if s.backlog is None else s.backlog > self._width)
        idle = s.hit_ratio < 0.1 if s.backlog is None else s.backlog == 0 and s.hit_ratio < 0.4
        self._idle = self._idle + 1 if idle else 0
        self._slow = self._slow + 1 if s.mean_latency > self._target * 1.25 else 0
        if self._idle >= 3:
            self._ceiling = self._limit
            return self._resize(max(self._min, self._width // 2))
        if self._slow >= 2 and self._width > self._min:
            self._ceiling, self._retry = self._width - 1, 0
            return self._resize(max(self._min, self._width * 3 // 4))
        if busy and self._ceiling < self._limit:
            self._retry += 1
            if self._retry >= 30:
                self._ceiling, self._retry = self._limit, 0
        if self._prior and busy:
            self._rate += rate
            self._samples += 1
            if self._samples == 2:
                if self._rate / 2 < self._baseline * 1.05:
                    self._ceiling, self._retry = self._prior, 0
                    return self._resize(self._prior)
                self._prior = 0
            return self._width
        if not busy:
            self._prior = 0
        self._busy = self._busy + 1 if busy and s.mean_latency <= self._target else 0
        if self._busy >= 2 and self._width < self._ceiling:
            before = self._width
            self._resize(min(self._ceiling, before + (before + 1) // 2))
            self._prior, self._baseline, self._rate, self._samples = before, rate, 0.0, 0
        return self._width


class Pool:
    """What a pool shares with the handlers it polls."""

    def __init__(self) -> None:
        self.halt, self.woken = asyncio.Event(), asyncio.Event()
        self.wakes = 0

    def wake(self) -> None:
        """Poll the idle slots now."""
        self.wakes += 1
        self.woken.set()


async def run_pool(
    handle: Callable[[int, Pool], Awaitable[int]], slots: int, *,
    min_workers: int = 1, max_workers: int = _SHARDS, initial: int | None = None,
    workers_per_unit: float = 1, target_latency: float = 0.025,
    interval: float = 1, idle_delay: float = 0.025, stop: asyncio.Event | None = None,
    read_load: LoadReader | None = None, on_sample: SampleHandler | None = None,
    max_idle_delay: float | None = None, idle_wait: Callable[[], float] | None = None,
) -> None:
    """idle_wait replaces the delay of each slot when slots share one source of work."""
    controller = AdaptiveWorkers(min_workers=min_workers, max_workers=max_workers, initial=initial,
                                 workers_per_unit=workers_per_unit, target_latency=target_latency)
    if type(slots) is not int or not max_workers <= slots <= 1024:
        raise ValueError("expected max_workers <= slots <= 1024")
    if not all(isfinite(t) and 0 < t <= 2147483.647 for t in (interval, idle_delay)):
        raise ValueError("expected positive polling and sampling intervals")
    if max_idle_delay is None:
        max_idle_delay = idle_delay
    if not idle_delay <= max_idle_delay <= 2147483.647:
        raise ValueError("expected max_idle_delay of at least idle_delay")
    if stop is not None and stop.is_set():
        return
    loop = asyncio.get_running_loop()
    pool = Pool()
    halt, wake = pool.halt, pool.woken
    ready = [0.0] * slots
    waits = [idle_delay] * slots
    wakes = 0
    work: asyncio.Queue[int | None] = asyncio.Queue()
    running = polls = hits = completed = 0
    latency = 0.0
    errors: list[Exception] = []

    def finish() -> None:
        halt.set()
        wake.set()

    async def worker() -> None:
        nonlocal running, polls, hits, completed, latency
        while (slot := await work.get()) is not None:
            if halt.is_set():
                return
            try:
                start, seen = loop.time(), pool.wakes
                count = await handle(slot, pool)
                if type(count) is not int or count < 0:
                    raise ValueError("worker returned an invalid completion count")
                now = loop.time()
                polls += 1
                if count:
                    hits += 1
                    completed += count
                    latency += now - start
                    ready[slot] = 0.0
                    if max_idle_delay > idle_delay:
                        for i, at in enumerate(ready):
                            waits[i] = idle_delay
                            if at != inf:
                                ready[i] = min(at, now + idle_delay)
                elif pool.wakes != seen:
                    # A wake during this poll may announce work it missed.
                    ready[slot] = 0.0
                else:
                    ready[slot] = now + (idle_wait() if idle_wait else waits[slot])
                    waits[slot] = min(max_idle_delay, waits[slot] * 2)
            except asyncio.CancelledError:
                finish()
                raise
            except Exception as exc:
                errors.append(exc)
                finish()
            finally:
                running -= 1
                wake.set()

    async def measure() -> None:
        nonlocal polls, hits, completed, latency
        start = loop.time()
        try:
            while not halt.is_set():
                try:
                    await asyncio.wait_for(halt.wait(), interval)
                    break
                except TimeoutError:
                    pass
                load = read_load() if read_load else WorkerLoad()
                if isawaitable(load):
                    load = await load
                if halt.is_set():
                    break
                now = loop.time()
                sample = WorkerSample(now - start, completed, hits / polls if polls else 0.0,
                                      latency / hits if hits else 0.0, load.capacity, load.backlog)
                polls = hits = completed = 0
                latency = 0.0
                start = now
                width = controller.update(sample)
                if on_sample:
                    result = on_sample(sample, width)
                    if isawaitable(result):
                        await result
                wake.set()
        except asyncio.CancelledError:
            finish()
            raise
        except Exception as exc:
            errors.append(exc)
            finish()

    async def watch(signal: asyncio.Event) -> None:
        await signal.wait()
        finish()

    watcher = asyncio.create_task(watch(stop)) if stop is not None else None
    tasks = [asyncio.create_task(measure())]
    cursor = 0
    try:
        while not halt.is_set():
            wake.clear()
            if wakes != pool.wakes:
                wakes = pool.wakes
                ready[:] = [at if at == inf else 0.0 for at in ready]
            now = loop.time()
            due = inf
            for _ in range(slots):
                if running >= controller.concurrency:
                    break
                slot = cursor
                cursor = (cursor + 1) % slots
                if ready[slot] > now:
                    due = min(due, ready[slot])
                    continue
                ready[slot] = inf
                running += 1
                if running >= len(tasks):
                    tasks.append(asyncio.create_task(worker()))
                work.put_nowait(slot)
            if running < controller.concurrency and isfinite(due):
                try:
                    async with asyncio.timeout_at(due):
                        await wake.wait()
                except TimeoutError:
                    pass
            else:
                await wake.wait()
    finally:
        finish()
        for _ in tasks[1:]:
            work.put_nowait(None)
        if watcher:
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for result in results:
            if isinstance(result, BaseException):
                raise result
    if len(errors) == 1:
        raise errors[0]
    if errors:
        raise ExceptionGroup("worker pool stopped", errors)


async def run_workers(
    handle: Callable[[int], Awaitable[int]], *, min_workers: int = 1, max_workers: int = _SHARDS,
    initial: int | None = None, workers_per_unit: float = 1, target_latency: float = 0.025,
    interval: float = 1, idle_delay: float = 0.025, stop: asyncio.Event | None = None,
    read_load: LoadReader | None = None, on_sample: SampleHandler | None = None,
    max_idle_delay: float | None = None,
) -> None:
    """Poll each shard exclusively. Setting stop drains admitted callbacks.

    Consecutive empty polls of a shard double idle_delay up to max_idle_delay, by default idle_delay itself.
    """
    await run_pool(lambda slot, _: handle(slot), _SHARDS, min_workers=min_workers, max_workers=max_workers,
                   initial=initial, workers_per_unit=workers_per_unit, target_latency=target_latency,
                   interval=interval, idle_delay=idle_delay, stop=stop, read_load=read_load, on_sample=on_sample,
                   max_idle_delay=max_idle_delay)


def aurora_writer_load(
    instance_id: str, fallback_capacity: float,
    get_metric_statistics: Callable[..., Awaitable[Mapping[str, Any]]], *,
    refresh: float = 60, stale: float = 180,
) -> Callable[[], Awaitable[WorkerLoad]]:
    """Cache writer capacity by observation time. The async callback accepts CloudWatch keywords."""
    instance_id = instance_id.strip()
    if (not instance_id or not callable(get_metric_statistics)
            or not isfinite(fallback_capacity) or fallback_capacity < 0 or not 60 <= refresh <= stale <= 3600):
        raise ValueError("invalid writer metric options")
    lock = asyncio.Lock()
    next_read = 0.0
    latest = 0.0
    capacity = fallback_capacity

    async def read() -> WorkerLoad:
        nonlocal next_read, latest, capacity
        async with lock:
            now = datetime.now(UTC)
            if now.timestamp() >= next_read:
                next_read = now.timestamp() + refresh
                try:
                    response = await get_metric_statistics(
                        Namespace="AWS/RDS", MetricName="ServerlessDatabaseCapacity",
                        Dimensions=[{"Name": "DBInstanceIdentifier", "Value": instance_id}],
                        StartTime=now - timedelta(seconds=stale), EndTime=now, Period=60, Statistics=["Average"],
                    )
                    for point in response.get("Datapoints") or ():
                        timestamp, avg = point.get("Timestamp"), point.get("Average")
                        if not isinstance(timestamp, datetime) or timestamp.tzinfo is None:
                            continue
                        if type(avg) not in (int, float) or not isfinite(avg) or avg < 0:
                            continue
                        at = timestamp.timestamp()
                        if now.timestamp() - stale < at <= now.timestamp() and latest <= at:
                            latest, capacity = at, avg
                except Exception:
                    # Keep the last good value until it goes stale.
                    pass
            age = datetime.now(UTC).timestamp() - latest
            return WorkerLoad(capacity if 0 <= age < stale else fallback_capacity)

    return read
