import asyncio
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime, timedelta
from inspect import isawaitable
from typing import Self, cast
from uuid import UUID

from ._base import ACK_TIMEOUT, detached_error
from ._batches import AutoBatchOptions, Batcher, Bucket, Key, positions_mask
from ._blocks import BlockQueue, _time

Handler = Callable[[UUID, bytes], Awaitable[None] | None]


class BufferedLane:
    """A bounded UUID producer and a single range consumer for one lane."""

    def __init__(
        self, queue: BlockQueue, lane: int, *, at: datetime | None = None, max_items: int = 256,
        max_wait: float = 0.002, max_pending: int | None = None, max_pending_bytes: int = 64 << 20,
        ttl: timedelta | None = None, timeout: timedelta = ACK_TIMEOUT,
    ):
        if queue._closing:
            raise RuntimeError("queue closed")
        self._queue = queue
        self._lane = lane
        self._at = _time(at) if at is not None else None
        self._ttl = ttl
        self._timeout = timeout
        self._active: asyncio.Task[int] | None = None
        self._closing: asyncio.Task[BaseException | None] | None = None
        options = AutoBatchOptions(max_items, max_wait, (1 << 30) - (1 << 20),
                                   max_items * 4 if max_pending is None else max_pending, max_pending_bytes)
        self._batch = Batcher(options, self._submit)
        queue._buffered.add(self)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def _submit(self, key: Key, bucket: Bucket) -> Sequence[bool]:
        q = self._queue
        ids = [item[0] for item in bucket.items]
        bodies = q._bodies([cast(bytes, item[1]) for item in bucket.items])
        if self._at is None:
            positions = await q._write(
                "SELECT tammarpg.enqueue_buffered($1,$2,$3,$4)", self._lane, ids, bodies, self._ttl,
            )
        else:
            positions = await q._schedule(self._lane, ids, bodies, self._at, self._ttl)
        return positions_mask(len(ids), positions)

    async def enqueue(self, event_id: UUID, payload: bytes) -> bool:
        if self._closing or self._queue._closing:
            raise RuntimeError("buffered lane closed")
        self._queue._codec.check(payload)
        return await self._batch.push("buffered", self._lane, event_id, payload, self._at, self._ttl)

    async def process(self, handler: Handler) -> int:
        if self._closing or self._queue._closing or self._active:
            raise RuntimeError("buffered lane closed or busy")
        if not callable(handler):
            raise TypeError("expected a message handler")
        self._active = asyncio.create_task(self._process(handler))
        try:
            return await self._active
        finally:
            self._active = None

    async def _process(self, handler: Handler) -> int:
        q, limit = self._queue, self._batch.options.max_items
        if self._at is None:
            row = await q._pool.fetchrow(
                "SELECT * FROM tammarpg.consume_buffered($1,$2,$3)", self._lane, limit, self._timeout,
            )
            block = q._block(row, True)
        else:
            block = await q.consume_scheduled(self._lane, limit, self._timeout)
        if block is None:
            return 0
        failures: dict[int, Exception] = {}
        for i in range(block.count):
            event_id = block.event_id(i)
            assert event_id is not None
            try:
                result = handler(event_id, block.body(i))
                if isawaitable(result):
                    await result
            except Exception as error:
                failures[i] = error
        if not failures:
            if not await q.ack_block(block):
                raise RuntimeError("range ACK rejected")
            return block.count
        errors = list(failures.values())
        for i in range(block.count):
            try:
                if i in failures:
                    reason = str(failures[i]).replace("\0", "").strip()[:1024] or "Worker handler failed"
                    ok = await q.fail_item(block, i, reason)
                else:
                    ok = await q.ack_item(block, i)
                if not ok:
                    raise RuntimeError(f"confirmation rejected for offset {block.first + i}")
            except Exception as error:
                errors.append(error)
        raise ExceptionGroup("buffered processing failed", errors)

    async def flush(self) -> None:
        await self._batch.flush()

    async def close(self) -> None:
        if self._closing is None:
            self._closing = asyncio.create_task(self._drain())
        error = await asyncio.shield(self._closing)
        if error is not None:
            raise detached_error(error)

    async def _drain(self) -> BaseException | None:
        try:
            operations: list[Awaitable[object]] = [self.flush()]
            if self._active is not None:
                operations.append(self._active)
            results = await asyncio.gather(*operations, return_exceptions=True)
            errors = [error for error in results if isinstance(error, BaseException)]
            if errors:
                return detached_error(BaseExceptionGroup("buffered lane close failed", errors))
            return None
        except BaseException as error:
            return detached_error(error)
        finally:
            self._queue._buffered.discard(self)
