from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Literal
from uuid import UUID


@dataclass(frozen=True, slots=True)
class Event:
    event_id: UUID
    type: str
    payload: bytes
    scheduled_at: datetime | None = None
    # Up to 64 consumers that receive this event whatever their filters; an unregistered
    # name's copy waits until create_consumer_group adopts it. Order and repeats are ignored.
    required: Sequence[str] | None = field(default=None, hash=False)

    # Faster than the generated frozen __init__, which calls object.__setattr__ per field.
    def __init__(
        self, event_id: UUID, type: str, payload: bytes,
        scheduled_at: datetime | None = None, required: Sequence[str] | None = None,
    ) -> None:
        _set_event_id(self, event_id)
        _set_type(self, type)
        _set_payload(self, payload)
        _set_scheduled_at(self, scheduled_at)
        _set_required(self, required)


_set_event_id, _set_type, _set_payload, _set_scheduled_at, _set_required = (
    Event.__dict__[name].__set__ for name in ("event_id", "type", "payload", "scheduled_at", "required"))


def _set_state(self: Event, state: Sequence[object]) -> None:
    # Older pickles lack required; let it take its default.
    Event.__init__(self, *state)  # type: ignore[arg-type]


# Set after the decorator, because early Python 3.11 releases replace one defined in the class.
Event.__setstate__ = _set_state  # type: ignore[attr-defined]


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
    # Set, with an empty payload, when the stored payload cannot be decoded.
    payload_error: str | None = None


@dataclass(frozen=True, slots=True)
class LanePage:
    lanes: list[int]
    next: int | None
    # Per lane, or None while every lane has the default weight 1.
    weights: list[int] | None = None


@dataclass(frozen=True, slots=True)
class TopicLane:
    lane: int
    path: str


EventHandler = Callable[[DeliveredEvent], Awaitable[None] | None]
WorkerHandler = Callable[[DeliveredEvent, int], Awaitable[None] | None]

GroupState = Literal["ACTIVE", "PAUSED", "DRAINING", "STOPPED", "CANCELLED"]
CancelResult = Literal["cancelled", "processing", "not_waiting"]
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
