from dataclasses import dataclass, field
from datetime import datetime, timedelta
from hashlib import sha256
from uuid import UUID

from ._base import QueueBase
from ._types import scheduled_utc


@dataclass(frozen=True, slots=True)
class Ticket:
    event_id: UUID
    receipt: UUID


@dataclass(frozen=True, slots=True)
class OneMessage(Ticket):
    payload: bytes
    scheduled_at: datetime | None
    expires_at: datetime | None
    ack_due_at: datetime
    _hint: tuple[int, int] | None = field(default=None, repr=False, compare=False)


@dataclass(frozen=True, slots=True)
class OneTurn:
    acknowledged: bool
    message: OneMessage | None


def shard_for(event_id: UUID) -> int:
    return sha256(event_id.bytes).digest()[0] & 15


class SingleQueue(QueueBase):

    async def put_one(
        self, lane: int, event_id: UUID, body: bytes, scheduled_at: datetime | None = None,
        ttl: timedelta | None = None,
    ) -> bool:
        at = scheduled_utc(scheduled_at)
        wire = self._codec.encode(body)
        self._check_open()
        if self._auto:
            return await self._auto.push("s1", lane, event_id, wire, at, ttl)
        return await self._write("SELECT tammarpg.s1_put($1,$2,$3,$4,$5)", lane, event_id, wire, at, ttl)

    async def turn_one(
        self, lane: int, shard: int, scheduled: bool = False, previous: Ticket | None = None,
        timeout: timedelta = timedelta(minutes=15),
    ) -> OneTurn:
        row = await self._pool.fetchrow(
            "SELECT * FROM tammarpg.s1_turn($1,$2,$3,$4,$5,$6,$7)",
            lane, shard, scheduled, previous.event_id if previous else None,
            previous.receipt if previous else None, timeout,
            previous._hint if isinstance(previous, OneMessage) else None,
        )
        acked, event_id, receipt, body, at, expires, due, hint = row
        message = None
        if event_id is not None:
            message = OneMessage(event_id, receipt, self._codec.decode(body), at, expires, due, hint)
        return OneTurn(acked, message)

    async def ack_one(self, event_id: UUID, receipt: UUID) -> bool:
        return await self._pool.fetchval("SELECT tammarpg.s1_ack($1,$2)", event_id, receipt)

    async def fail_one(self, event_id: UUID, receipt: UUID, reason: str) -> bool:
        return await self._pool.fetchval("SELECT tammarpg.s1_fail($1,$2,$3)", event_id, receipt, reason)
