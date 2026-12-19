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
    # Up to 64 consumer names that each receive this event whatever their
    # filters, including a name not registered on the lane yet: its copy and
    # payload wait until create_consumer_group adopts the name. Order and
    # repeats do not matter.
    required: Sequence[str] | None = field(default=None, hash=False)

    # The generated frozen __init__ calls object.__setattr__ once per field.
    # Writing the slots directly builds an Event about 1.5x faster, so the
    # fifth field does not slow down publishers that never use it.
    def __init__(
        self, event_id: UUID, type: str, payload: bytes,
        scheduled_at: datetime | None = None, required: Sequence[str] | None = None,
    ) -> None:
        _set_event_id(self, event_id)
        _set_type(self, type)
        _set_payload(self, payload)
        _set_scheduled_at(self, scheduled_at)
        _set_required(self, required)

    def __setstate__(self, state: Sequence[object]) -> None:
        # A pickle from 1.4 has four fields. The missing one takes its default
        # instead of leaving the slot unset.
        Event.__init__(self, *state)  # type: ignore[arg-type]


_set_event_id, _set_type, _set_payload, _set_scheduled_at, _set_required = (
    Event.__dict__[name].__set__ for name in ("event_id", "type", "payload", "scheduled_at", "required"))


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
    # Per lane, or None while every lane has the default weight 1.
    weights: list[int] | None = None


@dataclass(frozen=True, slots=True)
class TopicLane:
    lane: int
    path: str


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
