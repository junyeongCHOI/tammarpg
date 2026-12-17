from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal
from uuid import UUID


@dataclass(frozen=True, slots=True)
class Event:
    event_id: UUID
    type: str
    payload: bytes
    scheduled_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class DeliveredEvent:
    event_id: UUID
    type: str
    payload: bytes
    receipt: UUID
    attempt: int
    scheduled_at: datetime | None
    expires_at: datetime | None
    ack_due_at: datetime


@dataclass(frozen=True, slots=True)
class DeadLetter:
    event_id: UUID
    type: str
    payload: bytes
    attempt: int
    reason: str
    failed_at: datetime
    worker: str | None
    scheduled_at: datetime | None
    expires_at: datetime | None


@dataclass(frozen=True, slots=True)
class LanePage:
    lanes: list[int]
    next: int | None


EventHandler = Callable[[DeliveredEvent], Awaitable[None] | None]
WorkerHandler = Callable[[DeliveredEvent, int], Awaitable[None] | None]

GroupState = Literal["ACTIVE", "PAUSED", "DRAINING", "STOPPED", "CANCELLED"]
LanePhase = Literal["ACTIVE", "HIBERNATING", "HIBERNATED", "RESUMING"]


@dataclass(frozen=True, slots=True)
class GroupInfo:
    group_key: str
    state: GroupState
    capacity: int | None
    window_seconds: int
    used: int
    hold_until: datetime | None


@dataclass(frozen=True, slots=True)
class GroupHibernation:
    group_key: str
    state: GroupState
    after_seconds: int | None
    paused_at: datetime | None
    due_at: datetime | None
    phase: GroupState | LanePhase
    lanes: int
    sleeping: int
    pending: int


@dataclass(frozen=True, slots=True)
class GroupMaintenance:
    lane_id: int
    phase: LanePhase
    changed: int


def scheduled_utc(at: datetime | None) -> datetime | None:
    if at is None:
        return None
    if at.utcoffset() is None:
        raise ValueError("scheduled_at must include a time zone")
    return at.astimezone(UTC)
