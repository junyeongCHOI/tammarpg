from __future__ import annotations

import asyncio
from array import array
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from ._base import ACK_TIMEOUT, QueueBase
from ._codec import Codec, _ARRAY, _U32
from ._types import scheduled_utc


def _time(value: datetime) -> datetime:
    at = scheduled_utc(value)
    if at is None:
        raise ValueError("expected a scheduled time")
    return at


def _pairs(ids: Sequence[UUID], bodies: Sequence[Any], maximum: int = 1000) -> None:
    if not 1 <= len(ids) <= maximum or len(bodies) != len(ids):
        raise ValueError(f"expected 1..{maximum} matching items")


@dataclass(frozen=True, slots=True)
class Block:
    """A claimed range with zero-based offsets and indices; bodies decode on first access."""

    block_id: UUID
    first: int
    receipt: UUID
    count: int
    expires_at: datetime | None
    ack_due_at: datetime
    scheduled_at: datetime | None
    shard: int | None
    _data: bytes = field(repr=False)
    _codec: Codec = field(repr=False)
    _prefix: int = field(repr=False)
    _starts: array[int] = field(repr=False)
    _cache: list[bytes | None] = field(repr=False, compare=False)

    def _start(self, index: int) -> int:
        if type(index) is not int or not 0 <= index < self.count:
            raise IndexError("index outside claimed range")
        return self._starts[index]

    def body(self, index: int) -> bytes:
        start = self._start(index)
        body = self._cache[index]
        if body is None:
            body = self._codec.decode(self._data[start + self._prefix:self._starts[index + 1] - 4])
            self._cache[index] = body
        return body

    def event_id(self, index: int) -> UUID | None:
        start = self._start(index)
        return UUID(bytes=self._data[start:start + 16]) if self._prefix else None

    def _ticket(self) -> tuple[UUID, int, UUID]:
        return self.block_id, self.first, self.receipt


@dataclass(frozen=True, slots=True)
class ScheduledTurn:
    acknowledged: bool
    group: Block | None


class BlockQueue(QueueBase):
    def _block(self, row: Sequence[Any] | None, buffered: bool, solo: bool = False) -> Block | None:
        if not row or row[0] is None:
            return None
        block_id, first, receipt, count, data, expires, due = row[:7]
        at, shard = row[7:] if len(row) == 9 else (None, None)
        prefix = 16 if buffered else 0
        if solo:
            if count != 1 or len(data) < 16:
                raise ValueError("invalid scheduled body")
            starts = array("I", [0, len(data) + 4])
        else:
            if (not 1 <= count <= 1000 or len(data) < _ARRAY.size or
                    _ARRAY.unpack_from(data) != (1, 0, 17, count, 1)):
                raise ValueError("invalid block array")
            starts = array("I", [0]) * (count + 1)
            pos = _ARRAY.size
            for i in range(count):
                if pos + 4 > len(data):
                    raise ValueError("truncated block")
                length = _U32.unpack_from(data, pos)[0]
                if length < prefix:
                    raise ValueError("missing event ID")
                starts[i] = pos + 4
                pos += 4 + length
                if pos > len(data):
                    raise ValueError("invalid body length")
            if pos != len(data):
                raise ValueError("trailing block bytes")
            starts[count] = pos + 4
        return Block(block_id, first, receipt, count, expires, due, at, shard,
                     data, self._codec, prefix, starts, [None] * count)

    def _bodies(self, bodies: Sequence[bytes]) -> list[bytes]:
        if not 1 <= len(bodies) <= 1000 or sum(map(len, bodies)) > (1 << 30) - (1 << 20):
            raise ValueError("expected 1..1000 bodies within PostgreSQL's bind limit")
        return [self._codec.encode(body) for body in bodies]

    async def enqueue_block(
        self, lane: int, block_id: UUID, bodies: Sequence[bytes], ttl: timedelta | None = None,
    ) -> bool:
        self._check_open()
        return await self._write(
            "SELECT tammarpg.enqueue_block($1,$2,$3,$4)", lane, block_id, self._bodies(bodies), ttl,
        )

    async def consume_block(
        self, lane: int, limit: int = 1000, timeout: timedelta = ACK_TIMEOUT,
    ) -> Block | None:
        row = await self._pool.fetchrow("SELECT * FROM tammarpg.consume_block($1,$2,$3)", lane, limit, timeout)
        return self._block(row, False)

    async def enqueue_buffered(
        self, lane: int, ids: Sequence[UUID], bodies: Sequence[bytes], ttl: timedelta | None = None,
    ) -> int:
        self._check_open()
        _pairs(ids, bodies)
        return len(await self._write(
            "SELECT tammarpg.enqueue_buffered($1,$2,$3,$4)", lane, tuple(ids), self._bodies(bodies), ttl,
        ))

    async def send_at(
        self, lane: int, event_id: UUID, body: bytes, at: datetime, ttl: timedelta | None = None,
    ) -> bool:
        self._check_open()
        wire = self._codec.encode(body)
        if self._auto:
            return await self._auto.push("scheduled", lane, event_id, wire, _time(at), ttl)
        sql = ("SELECT tammarpg.solo_send_at($1,$2,$3,$4,$5)" if self._fast
               else "SELECT tammarpg.send_at($1,$2,$3,$4,$5)")
        return await self._write(sql, lane, event_id, wire, _time(at), ttl)

    async def _schedule(
        self, lane: int, ids: Sequence[UUID], wires: Sequence[bytes],
        at: datetime | Sequence[datetime], ttl: timedelta | None,
    ) -> list[int]:
        if isinstance(at, datetime):
            return await self._write(
                "SELECT tammarpg.send_at_batch($1,$2,$3,$4::timestamptz,$5)", lane, ids, wires, _time(at), ttl,
            )
        if len(at) != len(ids):
            raise ValueError("expected one scheduled time per ID")
        return await self._write(
            "SELECT tammarpg.send_at_batch($1,$2,$3,$4::timestamptz[],$5)",
            lane, ids, wires, [_time(t) for t in at], ttl,
        )

    async def send_at_batch(
        self, lane: int, ids: Sequence[UUID], bodies: Sequence[bytes],
        at: datetime | Sequence[datetime], ttl: timedelta | None = None,
    ) -> int:
        self._check_open()
        _pairs(ids, bodies)
        return len(await self._schedule(lane, tuple(ids), self._bodies(bodies), at, ttl))

    async def send_at_block(
        self, lane: int, block_id: UUID, bodies: Sequence[bytes], at: datetime, ttl: timedelta | None = None,
    ) -> bool:
        self._check_open()
        return await self._write(
            "SELECT tammarpg.send_at_block($1,$2,$3,$4,$5)", lane, block_id, self._bodies(bodies), _time(at), ttl,
        )

    async def consume_scheduled(
        self, lane: int, limit: int | None = None, timeout: timedelta = ACK_TIMEOUT,
        *, buffered: bool = True, shard: int | None = None,
    ) -> Block | None:
        if limit is None:
            limit = 1 if self._fast else 1000
        if self._fast and limit == 1 and buffered and shard is None:
            return (await self.turn_scheduled(lane, None, 1, timeout)).group
        row = await self._pool.fetchrow(
            "SELECT * FROM tammarpg.consume_scheduled($1,$2,$3,$4,$5)", lane, limit, timeout, buffered, shard,
        )
        return self._block(row, buffered)

    async def turn_scheduled(
        self, lane: int, previous: Block | None = None, limit: int | None = None, timeout: timedelta = ACK_TIMEOUT,
        *, buffered: bool = True, shard: int | None = None,
    ) -> ScheduledTurn:
        if limit is None:
            limit = 1 if self._fast else 1000
        ticket = previous._ticket() if previous else (None, None, None)
        solo = self._fast and limit == 1 and buffered and shard is None and (previous is None or previous.count == 1)
        if solo:
            row = await self._pool.fetchrow(
                "SELECT * FROM tammarpg.solo_scheduled($1,$2,$3,$4,$5)", lane, *ticket, timeout,
            )
        else:
            row = await self._pool.fetchrow(
                "SELECT * FROM tammarpg.ack_and_consume_scheduled($1,$2,$3,$4,$5,$6,$7,$8)",
                lane, *ticket, limit, timeout, buffered, shard,
            )
        return ScheduledTurn(row[0], self._block(row[1:], buffered, solo))

    async def turn_block_shard(
        self, lane: int, shard: int, previous: Block | None = None, *, scheduled: bool = False,
        buffered: bool = True, limit: int = 1, timeout: timedelta = ACK_TIMEOUT,
    ) -> ScheduledTurn:
        ticket = previous._ticket() if previous else (None, None, None)
        row = await self._pool.fetchrow(
            "SELECT * FROM tammarpg.scale_block_turn($1,$2,$3,$4,$5,$6,$7,$8,$9)",
            lane, shard, *ticket, limit, timeout, buffered, scheduled,
        )
        return ScheduledTurn(row[0], self._block(row[1:], buffered))

    async def schedule_wait_ms(
        self, lane: int, buffered: bool = True, shard: int | None = None, max_poll_ms: int = 200,
        *, limit: int | None = None,
    ) -> int:
        if type(max_poll_ms) is not int or not 1 <= max_poll_ms <= 1000:
            raise ValueError("expected max_poll_ms in 1..1000")
        if self._fast and buffered and shard is None and limit in (1, None):
            return await self._pool.fetchval("SELECT tammarpg.solo_wait_ms($1,$2)", lane, max_poll_ms)
        return await self._pool.fetchval(
            "SELECT tammarpg.schedule_wait_ms($1,$2,$3,$4)", lane, buffered, shard, max_poll_ms,
        )

    async def wait_scheduled(
        self, lane: int, *, limit: int | None = None, timeout: timedelta = ACK_TIMEOUT,
        buffered: bool = True, shard: int | None = None, max_poll_ms: int = 200, stop: asyncio.Event | None = None,
    ) -> Block | None:
        if type(max_poll_ms) is not int or not 1 <= max_poll_ms <= 1000:
            raise ValueError("expected max_poll_ms in 1..1000")
        while not self._closing and not (stop and stop.is_set()):
            block = await self.consume_scheduled(lane, limit, timeout, buffered=buffered, shard=shard)
            if block or self._closing or (stop and stop.is_set()):
                return block
            delay = await self.schedule_wait_ms(lane, buffered, shard, max_poll_ms, limit=limit)
            try:
                async with asyncio.timeout(max(1, delay) / 1000):
                    await (stop or self._drained).wait()
            except TimeoutError:
                pass
        return None

    async def ack_block(self, block: Block) -> bool:
        return await self._pool.fetchval("SELECT tammarpg.ack_block($1,$2,$3)", *block._ticket())

    async def ack_item(self, block: Block, index: int) -> bool:
        block._start(index)
        return await self._pool.fetchval(
            "SELECT tammarpg.ack_item($1,$2,$3,$4)", *block._ticket(), block.first + index,
        )

    async def fail_item(self, block: Block, index: int, reason: str) -> bool:
        block._start(index)
        return await self._pool.fetchval(
            "SELECT tammarpg.fail_item($1,$2,$3,$4,$5)", *block._ticket(), block.first + index, reason,
        )
