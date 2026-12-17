from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from ._base import ACK_TIMEOUT, QueueBase
from ._blocks import _pairs
from ._single import Ticket


@dataclass(frozen=True, slots=True)
class Message(Ticket):
    payload: str
    expires_at: datetime | None
    ack_due_at: datetime
    _hint: tuple[int, int] | None = field(default=None, repr=False, compare=False)


@dataclass(frozen=True, slots=True)
class Turn:
    acknowledged: bool
    message: Message | None


class TextQueue(QueueBase):
    def _message(self, row: Sequence[Any]) -> Message:
        return Message(row[0], row[1], self._codec.decode_text(row[2]), *row[3:])

    async def enqueue(self, lane: int, event_id: UUID, payload: str, ttl: timedelta | None = None) -> bool:
        self._check_open()
        wire = self._codec.encode_text(payload)
        if self._auto:
            return await self._auto.push("text", lane, event_id, wire, None, ttl)
        sql = ("SELECT tammarpg.solo_put($1,$2,$3,$4)" if self._fast
               else "SELECT tammarpg.enqueue_once($1,$2,$3,$4)")
        return await self._write(sql, lane, event_id, wire, ttl)

    async def enqueue_batch(
        self, lane: int, ids: Sequence[UUID], payloads: Sequence[str], ttl: timedelta | None = None,
    ) -> int:
        self._check_open()
        _pairs(ids, payloads, 10000)
        bodies = [self._codec.encode_text(body) for body in payloads]
        if sum(len(body.encode()) for body in bodies) > (1 << 30) - (1 << 20):
            raise ValueError("batch exceeds PostgreSQL's bind limit")
        return await self._write("SELECT tammarpg.enqueue_once_batch($1,$2,$3,$4)", lane, tuple(ids), bodies, ttl)

    async def consume(self, lane: int, timeout: timedelta = ACK_TIMEOUT) -> Message | None:
        if self._fast:
            return (await self.turn(lane, timeout=timeout)).message
        row = await self._pool.fetchrow("SELECT * FROM tammarpg.consume_once($1,$2,1)", lane, timeout)
        return self._message(row) if row else None

    async def consume_batch(self, lane: int, limit: int, timeout: timedelta = ACK_TIMEOUT) -> list[Message]:
        rows = await self._pool.fetch("SELECT * FROM tammarpg.consume_once($1,$2,$3)", lane, timeout, limit)
        return [self._message(row) for row in rows]

    async def ack(self, event_id: UUID, receipt: UUID) -> bool:
        return await self._pool.fetchval("SELECT tammarpg.ack_once($1,$2)", event_id, receipt)

    async def ack_batch(self, ids: Sequence[UUID], receipts: Sequence[UUID]) -> int:
        _pairs(ids, receipts, 10000)
        return await self._pool.fetchval("SELECT tammarpg.ack_once_batch($1,$2)", tuple(ids), tuple(receipts))

    async def fail(self, event_id: UUID, receipt: UUID, reason: str) -> bool:
        return await self._pool.fetchval("SELECT tammarpg.fail_once($1,$2,$3)", event_id, receipt, reason)

    async def turn(self, lane: int, previous: Ticket | None = None, timeout: timedelta = ACK_TIMEOUT) -> Turn:
        sql = ("SELECT * FROM tammarpg.solo_turn($1,$2,$3,$4)" if self._fast
               else "SELECT * FROM tammarpg.ack_and_consume_once($1,$2,$3,$4)")
        row = await self._pool.fetchrow(
            sql, lane, previous.event_id if previous else None, previous.receipt if previous else None, timeout,
        )
        return Turn(row[0], self._message(row[1:]) if row[1] is not None else None)

    async def turn_shard(
        self, lane: int, shard: int, previous: Ticket | None = None, timeout: timedelta = ACK_TIMEOUT,
    ) -> Turn:
        row = await self._pool.fetchrow(
            "SELECT * FROM tammarpg.scale_turn($1,$2,$3,$4,$5,$6)",
            lane, shard, previous.event_id if previous else None, previous.receipt if previous else None,
            timeout, previous._hint if isinstance(previous, Message) else None,
        )
        return Turn(row[0], self._message(row[1:]) if row[1] is not None else None)
