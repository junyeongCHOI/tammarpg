import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from math import isfinite
from uuid import UUID

from ._types import Event

# Compatible calls share a transaction, never the outcome of another UUID.
# Events naming required consumers append the canonical set, so different sets
# never share a statement and plain keys stay unchanged.
Key = (tuple[str, int, timedelta | None, str | None, datetime | None]
       | tuple[str, int, timedelta | None, str | None, datetime | None, tuple[str, ...]])
Submit = Callable[[Key, "Bucket"], Awaitable[bool | Sequence[bool]]]


@dataclass(frozen=True, slots=True)
class AutoBatchOptions:
    max_items: int = 64
    max_wait: float = 0.002
    max_bytes: int = 1 << 20
    max_pending: int = 8192
    max_pending_bytes: int = 64 << 20

    def __post_init__(self) -> None:
        for n in (self.max_items, self.max_bytes, self.max_pending, self.max_pending_bytes):
            if type(n) is not int or n < 1:
                raise ValueError("batch limits must be positive integers")
        if not isfinite(self.max_wait) or not 0 < self.max_wait <= 2147483.647:
            raise ValueError("invalid batch wait in seconds")
        if self.max_items > 1000 or not self.max_items <= self.max_pending <= 1000000:
            raise ValueError("expected 1..1000 items and max_pending covering one batch")
        if self.max_bytes > (1 << 30) - 21:
            raise ValueError("batch exceeds PostgreSQL's maximum size")


@dataclass(slots=True)
class Bucket:
    ids: set[UUID] | None = None
    items: list[tuple[UUID, Event | str | bytes, datetime | None]] = field(default_factory=list)
    replies: list[asyncio.Future[bool]] = field(default_factory=list)
    size: int = 0
    charge: int = 0
    timer: asyncio.Handle | None = None


def positions_mask(count: int, positions: list[int]) -> list[bool]:
    result = [False] * count
    for pos in positions:
        if not 1 <= pos <= count or result[pos - 1]:
            raise ValueError("invalid insertion positions")
        result[pos - 1] = True
    return result


class Batcher:
    def __init__(
        self, options: AutoBatchOptions, submit: Submit, *, pack: bool = False, merge_frames: bool = False,
    ):
        self.options = options
        self._submit = submit
        self._pack = pack
        self._merge = pack and merge_frames
        self._buckets: dict[Key, Bucket] = {}
        self._sends: set[asyncio.Task[None]] = set()
        self._pending = self._bytes = 0

    async def push(
        self, kind: str, lane: int, event_id: UUID, value: Event | str | bytes,
        at: datetime | None, ttl: timedelta | None, required: tuple[str, ...] | None = None,
    ) -> bool:
        opt = self.options
        size = len(value.payload if isinstance(value, Event) else value.encode() if isinstance(value, str) else value)
        event_type = value.type if isinstance(value, Event) else None
        charge = size if kind == "buffered" else size + 24 + (12 if at else 0)
        if event_type:
            charge += len(event_type) + 4
        if self._pending >= opt.max_pending or self._bytes + charge > opt.max_pending_bytes:
            raise BufferError("pending publication limit reached")
        key: Key = (
            (kind, lane, ttl, event_type if self._pack else None, at if self._pack and event_type else None)
            if required is None else
            (kind, lane, ttl, event_type if self._pack else None, at if self._pack and event_type else None, required)
        )
        bucket = self._buckets.get(key)
        if bucket:
            duplicate = event_id in bucket.ids if bucket.ids else event_id == bucket.items[0][0]
            if duplicate or bucket.size + size + 4 > opt.max_bytes:
                self._dispatch(key)
                bucket = None
        loop = asyncio.get_running_loop()
        if bucket is None:
            self._buckets[key] = bucket = Bucket()
            bucket.timer = loop.call_later(opt.max_wait, self._dispatch, key)
        future: asyncio.Future[bool] = loop.create_future()
        if bucket.ids is not None:
            bucket.ids.add(event_id)
        elif bucket.items:
            bucket.ids = {bucket.items[0][0], event_id}
        bucket.items.append((event_id, value, at))
        bucket.replies.append(future)
        bucket.size += size + 4
        bucket.charge += charge
        self._pending += 1
        self._bytes += charge
        # An event-loop burst can fill up to eight compatible 64-event frames.
        count = len(bucket.items)
        if bucket.size >= opt.max_bytes or count >= (512 if self._merge and event_type else opt.max_items):
            self._dispatch(key)
        elif self._merge and event_type and count == 64:
            assert bucket.timer
            bucket.timer.cancel()
            bucket.timer = loop.call_soon(self._dispatch, key)
        return await future

    def _dispatch(self, key: Key) -> None:
        bucket = self._buckets.pop(key)
        assert bucket.timer
        bucket.timer.cancel()
        bucket.ids = None
        task = asyncio.create_task(self._commit(key, bucket))
        self._sends.add(task)
        task.add_done_callback(self._done)

    def _done(self, task: asyncio.Task[None]) -> None:
        self._sends.discard(task)
        if not task.cancelled():
            task.exception()  # The individual callers also receive this exception.

    async def _commit(self, key: Key, bucket: Bucket) -> None:
        try:
            mask = await self._submit(key, bucket)
            if isinstance(mask, bool):
                for reply in bucket.replies:
                    if not reply.done():
                        reply.set_result(mask)
                return
            if len(mask) != len(bucket.replies) or any(type(value) is not bool for value in mask):
                raise ValueError("invalid insertion mask")
            for future, added in zip(bucket.replies, mask):
                if not future.done():
                    future.set_result(added)
        except BaseException as exc:
            for future in bucket.replies:
                if not future.done():
                    future.set_exception(exc)
            raise
        finally:
            self._pending -= len(bucket.replies)
            self._bytes -= bucket.charge

    async def flush(self) -> None:
        for key in tuple(self._buckets):
            self._dispatch(key)
        if self._sends:
            results = await asyncio.gather(*(asyncio.shield(t) for t in self._sends), return_exceptions=True)
            errors = [exc for exc in results if isinstance(exc, BaseException)]
            if errors:
                raise BaseExceptionGroup("batch send failed", errors)
