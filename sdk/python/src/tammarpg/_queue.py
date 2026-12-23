import asyncio
import re
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime, timedelta
from hashlib import sha256
from typing import Any, NamedTuple, Self, cast
from weakref import WeakSet, WeakValueDictionary
from uuid import UUID

import asyncpg

from ._base import detached_error, watch_idle
from ._batches import AutoBatchOptions, Batcher, Bucket, Key, positions_mask
from ._blocks import BlockQueue, _time
from ._buffered import BufferedLane
from ._text import TextQueue
from ._codec import ENVELOPE_OVERHEAD, FRAME_LIMIT, MAGIC, Codec
from ._names import Required, required_consumers
from ._single import SingleQueue
from ._sleep import Sleeper
from ._topics import TopicQueue
from ._types import (
    CancelResult, DeadLetter, DeliveredEvent, Event, EventHandler, GroupHibernation, GroupInfo,
    GroupMaintenance, GroupState, LanePage, scheduled_utc,
)
from ._workers import process_events

_EVENT_TYPE = re.compile(r"[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)*")
_ONE_SECOND = timedelta(seconds=1)
_MISSING_ROUTINE = ("42883", "42501")
_BIND_LIMIT = (1 << 30) - 1
_BIND_HEADERS = 1024  # Bind header, scalar arguments and array headers.
_BIND_PER_EVENT = 20 + 4 + 4 + 12 + 36  # UUID, type, payload, timestamp and digest, with lengths.
_BIND_PER_NAME = 4 + 128  # One name of up to 128 UTF-8 bytes, with its length.


async def _keep_session(_: object) -> None:
    """Replaces the query asyncpg resets a connection with on release; no call here leaves session state."""


def _limit(count: int) -> int:
    if type(count) is not int or not 1 <= count <= 1000:
        raise ValueError("expected a count from 1 to 1000")
    return count


def _batch_required(batch: tuple[Event, ...]) -> Required | None:
    if not batch:
        return None
    names = [event.required for event in batch]
    first = names[0]
    # Plain batches and ones sharing one list pass via identity checks in C.
    if names.count(first) == len(names):
        return None if first is None else required_consumers(first)
    required = required_consumers(first)
    for other in names:
        if other is not first and required_consumers(other) != required:
            raise ValueError("Events in one publish_events call must name the same required consumers")
    return required


def _frame_starts(receipts: tuple[UUID, ...]) -> list[UUID] | None:
    if len(receipts) % 64:
        return None
    starts = []
    seen = set()
    for pos in range(0, len(receipts), 64):
        first = receipts[pos]
        base = first.int & ~0xFFF
        if first.version != 8 or base in seen:
            return None
        for expected, receipt in enumerate(receipts[pos:pos + 64], start=base + 1):
            if receipt.int != expected:
                return None
        seen.add(base)
        starts.append(first)
    return starts


class _Claim(NamedTuple):
    events: list[DeliveredEvent]
    # Events claimed, including the rejected ones, and the receipt of the first.
    count: int
    first: UUID | None
    # Receipts of the events whose payload cannot be decoded, by reason.
    rejected: dict[str, list[UUID]]


def _undecodable(error: Exception) -> str:
    return f"Payload cannot be decoded: {str(error)[:512]}"


class Queue(SingleQueue, BlockQueue, TextQueue, TopicQueue):
    """Async event client backed by an asyncpg pool."""

    def __init__(
        self, pool: asyncpg.Pool, *, compress: bool = True, max_payload_bytes: int = FRAME_LIMIT,
        compression: Codec | str | bool | None = None, fast_single: bool = False,
        auto_batch: bool | AutoBatchOptions = True, single_concurrency: int = 2,
        pipeline_depth: int = 1, pipeline_connections: int = 1, pipeline_dsn: str | None = None,
    ):
        if type(single_concurrency) is not int or single_concurrency < 1:
            raise ValueError("single_concurrency must be a positive integer")
        if not isinstance(auto_batch, (bool, AutoBatchOptions)) or type(fast_single) is not bool:
            raise TypeError("invalid auto_batch or fast_single")
        self._pool = pool
        if isinstance(compression, Codec):
            self._codec = compression
        else:
            mode = ("pack" if compression is None else "raw" if compression is False
                    else "individual" if compression is True else compression)
            self._codec = Codec(compress, max_payload_bytes, mode=mode)
        self._fast = fast_single
        self._concurrency = single_concurrency
        self._gates = WeakValueDictionary()
        self._closing = None
        self._active = 0
        self._drained = asyncio.Event()
        self._buffered = WeakSet()
        self._pipeline = None
        if type(pipeline_depth) is not int or not 1 <= pipeline_depth <= 64 or (
            type(pipeline_connections) is not int or not 1 <= pipeline_connections <= 32
        ):
            raise ValueError("expected pipeline_depth 1..64 and pipeline_connections 1..32")
        if pipeline_depth > 1:
            if pipeline_dsn is None:
                raise ValueError("provide pipeline_dsn for an external pool")
            try:
                from ._pipeline import Pipeline
            except ImportError as exc:
                raise ImportError("install tammarpg[pipeline] for pipelined writes") from exc
            self._pipeline = Pipeline(pipeline_dsn, pipeline_depth, pipeline_connections)
        self._write = self._pipeline.fetchval if self._pipeline else pool.fetchval
        self._auto = None
        if auto_batch:
            opts = auto_batch if isinstance(auto_batch, AutoBatchOptions) else AutoBatchOptions()
            self._auto = Batcher(opts, self._commit, pack=self._codec.shared, merge_frames=auto_batch is True)
        self._compact = True
        self._compact_ack = True
        self._legacy_turns = False
        self._topic_lanes = {}
        self._topic_loads = {}
        self._sleepers = set()

    @classmethod
    async def connect(
        cls, dsn: str | None = None, *, min_size: int = 1, max_size: int = 10,
        compress: bool = True, max_payload_bytes: int = FRAME_LIMIT, compression: Codec | str | bool | None = None,
        fast_single: bool = False, auto_batch: bool | AutoBatchOptions = True, single_concurrency: int = 2,
        pipeline_depth: int = 1, pipeline_connections: int = 1, pipeline_dsn: str | None = None,
        on_idle_error: Callable[[Exception], None] | None = None, **kwargs: Any,
    ) -> Self:
        if pipeline_depth > 1:
            if pipeline_connections >= max_size:
                raise ValueError("reserve at least one regular pool connection")
            if pipeline_dsn is None:
                if kwargs:
                    raise ValueError("provide pipeline_dsn when using asyncpg connection options")
                pipeline_dsn = dsn or ""
            max_size -= pipeline_connections
        if on_idle_error is not None:
            base = kwargs.get("connection_class", asyncpg.Connection)
            kwargs["connection_class"] = watch_idle(base, on_idle_error)
        kwargs.setdefault("reset", _keep_session)
        pool = await asyncpg.create_pool(dsn, min_size=min_size, max_size=max_size, **kwargs)
        try:
            return cls(pool, compress=compress, max_payload_bytes=max_payload_bytes, compression=compression,
                       fast_single=fast_single, auto_batch=auto_batch, single_concurrency=single_concurrency,
                       pipeline_depth=pipeline_depth, pipeline_connections=pipeline_connections,
                       pipeline_dsn=pipeline_dsn)
        except BaseException:
            await pool.close()
            raise

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    def buffered(self, lane: int, **options: Any) -> BufferedLane:
        return BufferedLane(self, lane, **options)

    def buffered_at(self, lane: int, at: datetime, **options: Any) -> BufferedLane:
        return BufferedLane(self, lane, at=_time(at), **options)

    async def _settle(self, closing: bool) -> None:
        ops: list[Awaitable[object]] = [b.close() if closing else b.flush() for b in self._buffered]
        if self._auto:
            ops.append(self._auto.flush())
        if closing and self._active:
            ops.append(self._drained.wait())
        results = await asyncio.gather(*ops, return_exceptions=True)
        errors = [e for e in results if isinstance(e, BaseException)]
        if errors:
            raise BaseExceptionGroup("queue flush failed", errors)

    async def flush(self) -> None:
        await self._settle(False)

    async def close(self) -> None:
        """Drain accepted batches and handlers before closing the pool."""
        if self._closing is None:
            self._closing = asyncio.create_task(self._close())
        error = await asyncio.shield(self._closing)
        if error is not None:
            raise detached_error(error)

    async def _close(self) -> BaseException | None:
        for sleeper in self._sleepers:
            sleeper.close()
        try:
            try:
                await self._settle(True)
            finally:
                try:
                    if self._pipeline:
                        await self._pipeline.close()
                finally:
                    await self._pool.close()
        except BaseException as error:
            return detached_error(error)
        return None

    def _sleeper(self, group: str, scheduled: bool) -> Sleeper:
        if self._pool.get_max_size() < 2:
            raise ValueError("sleep needs a pool of at least two connections")
        sleeper = Sleeper(self, group, scheduled)
        if self._closing is not None:
            sleeper.close()
        self._sleepers.add(sleeper)
        return sleeper

    def _gate(self, key: object) -> asyncio.Semaphore:
        gate = self._gates.get(key)
        if gate is None:
            self._gates[key] = gate = asyncio.Semaphore(self._concurrency)
        return gate

    async def _commit(self, key: Key, bucket: Bucket) -> bool | Sequence[bool]:
        kind, lane, ttl = key[0], key[1], key[2]
        if kind == "event":
            events = cast(tuple[Event, ...], tuple(item[1] for item in bucket.items))
            required = cast(Required, key[5]) if len(key) > 5 else None
            result = await self._publish(lane, events, ttl, mask=True, required=required)
            return cast(bool | Sequence[bool], result)
        ids, wires, dates = zip(*bucket.items)
        if kind == "text":
            return await self._write("SELECT tammarpg.enqueue_once_mask($1,$2,$3,$4)", lane, ids, wires, ttl)
        if kind == "s1":
            return await self._write(
                "SELECT tammarpg.s1_put_batch($1,$2,$3,$4,$5)", lane, ids, wires, dates if any(dates) else None, ttl,
            )
        shared = all(at == dates[0] for at in dates)
        positions = await self._schedule(lane, ids, wires, dates[0] if shared else dates, ttl)
        return positions_mask(len(ids), positions)

    async def create_lane(self, lane: int) -> bool:
        created = await self._pool.fetchval(
            "INSERT INTO tammarpg.lane (lane_id) VALUES ($1) ON CONFLICT DO NOTHING RETURNING true", lane,
        )
        return created is True

    async def create_consumer_group(
        self, lane: int, group: str, *, filters: Sequence[str] = ("*",),
        ack_timeout: timedelta = timedelta(minutes=15), max_retries: int | None = 0,
        retry_delay: timedelta = _ONE_SECOND, retry_max: timedelta = timedelta(minutes=5),
        required: bool = False, capacity: int | None = None, window: timedelta = _ONE_SECOND,
    ) -> int:
        """Register a group. max_retries is 0..100, or None for no limit."""
        return await self._pool.fetchval(
            "SELECT tammarpg.create_consumer_group($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
            lane, group, filters, ack_timeout, max_retries, retry_delay, retry_max, required, capacity, window,
        )

    async def set_consumer_filters(self, lane: int, group: str, filters: Sequence[str]) -> None:
        await self._pool.execute("SELECT tammarpg.set_consumer_filters($1,$2,$3)", lane, group, filters)

    async def set_consumer_rate(
        self, lane: int, group: str, capacity: int | None, window: timedelta = _ONE_SECOND,
    ) -> None:
        await self._pool.execute("SELECT tammarpg.set_consumer_rate($1,$2,$3,$4)", lane, group, capacity, window)

    async def pause_consumer_group(self, lane: int, group: str) -> None:
        await self._pool.execute("SELECT tammarpg.pause_consumer_group($1,$2)", lane, group)

    async def resume_consumer_group(self, lane: int, group: str) -> None:
        await self._pool.execute("SELECT tammarpg.resume_consumer_group($1,$2)", lane, group)

    async def create_group(
        self, key: str, capacity: int | None = None, window: timedelta = _ONE_SECOND,
    ) -> None:
        await self._pool.execute("SELECT tammarpg.create_group($1,$2,$3)", key, capacity, window)

    async def attach_group(self, lane: int, key: str) -> None:
        await self._pool.execute("SELECT tammarpg.attach_group($1,$2)", lane, key)

    async def detach_group(self, lane: int, key: str) -> None:
        await self._pool.execute("SELECT tammarpg.detach_group($1,$2)", lane, key)

    async def set_lane_groups(self, lane: int, keys: Sequence[str]) -> None:
        await self._pool.execute("SELECT tammarpg.set_lane_groups($1,$2)", lane, keys)

    async def set_group_rate(self, key: str, capacity: int | None, window: timedelta = _ONE_SECOND) -> None:
        await self._pool.execute("SELECT tammarpg.set_group_rate($1,$2,$3)", key, capacity, window)

    async def pause_group(self, key: str) -> None:
        await self._pool.execute("SELECT tammarpg.pause_group($1)", key)

    async def resume_group(self, key: str) -> None:
        await self._pool.execute("SELECT tammarpg.resume_group($1)", key)

    async def set_group_state(self, key: str, state: GroupState) -> None:
        await self._pool.execute("SELECT tammarpg.set_group_state($1,$2)", key, state)

    async def group_info(self, key: str) -> GroupInfo | None:
        row = await self._pool.fetchrow(
            "SELECT group_key,state,capacity,window_seconds,used,hold_until "
            "FROM tammarpg.group_info WHERE group_key=$1", key,
        )
        return GroupInfo(*row) if row is not None else None

    async def lane_groups(self, lane: int) -> list[str]:
        rows = await self._pool.fetch(
            "SELECT group_key FROM tammarpg.group_members WHERE lane_id=$1 ORDER BY group_key", lane,
        )
        return [row[0] for row in rows]

    async def group_lanes(
        self, key: str, *, after: int | None = None, limit: int | None = None,
    ) -> list[int]:
        if limit is not None and (type(limit) is not int or not 1 <= limit <= 10000):
            raise ValueError("expected a lane page limit from 1 to 10000")
        if after is None:
            rows = await self._pool.fetch(
                "SELECT lane_id FROM tammarpg.group_members WHERE group_key=$1 ORDER BY lane_id LIMIT $2",
                key, limit,
            )
        else:
            rows = await self._pool.fetch(
                "SELECT lane_id FROM tammarpg.group_members WHERE group_key=$1 AND lane_id>$2 "
                "ORDER BY lane_id LIMIT $3", key, after, limit,
            )
        return [row[0] for row in rows]

    async def configure_group_scale(self, key: str, quantum: int) -> None:
        await self._pool.execute("SELECT tammarpg.configure_group_scale($1,$2)", key, quantum)

    async def set_group_hibernation(self, key: str, after: timedelta | None = timedelta(hours=1)) -> None:
        await self._pool.execute("SELECT tammarpg.set_group_hibernation($1,$2)", key, after)

    async def group_hibernation(self, key: str) -> GroupHibernation | None:
        row = await self._pool.fetchrow(
            "SELECT group_key,state,after_seconds,paused_at,due_at,phase,lanes,sleeping,pending "
            "FROM tammarpg.group_hibernation WHERE group_key=$1", key,
        )
        return GroupHibernation(*row) if row is not None else None

    async def maintain_groups(self, limit: int = 1000) -> GroupMaintenance | None:
        row = await self._pool.fetchrow("SELECT * FROM tammarpg.maintain_groups($1)", limit)
        return GroupMaintenance(*row) if row is not None else None

    async def maintain_consumer_events(self, limit: int = 5000) -> int:
        """Run one bounded database-wide maintenance step and return the rows changed.

        Returns 0 when nothing is due or another session is running maintenance.
        """
        try:
            changed, frame_id, removed, data = await self._pool.fetchrow(
                "SELECT * FROM tammarpg.maintain_event_frames($1)", limit)
        except asyncpg.PostgresError as exc:
            if exc.sqlstate not in _MISSING_ROUTINE:
                raise
            return await self._pool.fetchval("SELECT tammarpg.maintain_consumer_events($1)", limit)
        if frame_id is None:
            return changed
        saved = await self._pool.fetchval(
            "SELECT tammarpg.compact_event_frame($1,$2,$3)", frame_id, removed, Codec.compact(data, removed))
        return changed or saved

    async def publish_event(self, lane: int, event: Event, ttl: timedelta | None = None) -> bool:
        at = scheduled_utc(event.scheduled_at)
        body = event.payload
        self._codec.check(body)
        self._check_open()
        if len(event.type) > 128 or not _EVENT_TYPE.fullmatch(event.type):
            raise ValueError("expected a dotted event type of 1..128 ASCII characters")
        required = event.required
        if required is not None:
            required = required_consumers(required)
        if self._auto:
            return await self._auto.push("event", lane, event.event_id, event, at, ttl, required)
        with self._track():
            if self._pipeline:
                return await self._publish_one(lane, event, at, ttl, required)
            async with self._gate(lane):
                return await self._publish_one(lane, event, at, ttl, required)

    async def _publish_one(
        self, lane: int, event: Event, at: datetime | None, ttl: timedelta | None, required: Required | None,
    ) -> bool:
        body = event.payload
        wire = self._codec.encode(body)
        if wire is body:
            if required is None:
                return await self._write(
                    "SELECT tammarpg.publish_event($1,$2,$3,$4,$5,$6)",
                    lane, event.event_id, event.type, body, at, ttl,
                )
            return await self._write(
                "SELECT tammarpg.publish_event($1,$2,$3,$4,$5,$6,$7::text[])",
                lane, event.event_id, event.type, body, at, ttl, required,
            )
        if required is None:
            flags = await self._write(
                "SELECT tammarpg.publish_encoded_events($1,$2,$3,$4,$5,$6,$7)",
                lane, [event.event_id], [event.type], [wire], [at] if at is not None else None, ttl,
                [sha256(body).digest()],
            )
        else:
            flags = await self._write(
                "SELECT tammarpg.publish_encoded_events($1,$2,$3,$4,$5,$6,$7,$8::text[])",
                lane, [event.event_id], [event.type], [wire], [at] if at is not None else None, ttl,
                [sha256(body).digest()], required,
            )
        return flags[0]

    async def publish_events(
        self, lane: int, events: Sequence[Event], ttl: timedelta | None = None,
    ) -> int:
        """Publish up to 1,000 events atomically and return the inserted count.

        Every event must name the same required consumers, or none.
        """
        with self._track():
            batch = tuple(events)
            required = _batch_required(batch)
            if len(batch) == 1 and not self._pipeline:
                async with self._gate(lane):
                    return cast(int, await self._publish(lane, batch, ttl, mask=False, required=required))
            return cast(int, await self._publish(lane, batch, ttl, mask=False, required=required))

    async def _publish(
        self, lane: int, batch: tuple[Event, ...], ttl: timedelta | None, *, mask: bool,
        required: Required | None = None,
    ) -> int | Sequence[bool]:
        count = _limit(len(batch))
        ids = [event.event_id for event in batch]
        types = [event.type for event in batch]
        bodies = [event.payload for event in batch]
        if batch[0].scheduled_at is None:
            # An unscheduled batch is confirmed in C, without a call per event.
            dates = [event.scheduled_at for event in batch]
            if dates.count(None) != count:
                dates = [scheduled_utc(at) for at in dates]
        else:
            dates = [scheduled_utc(event.scheduled_at) for event in batch]
        bind_size = _BIND_HEADERS if required is None else _BIND_HEADERS + _BIND_PER_NAME * len(required)
        previous_type: object = object()
        type_size = 0
        for kind, body in zip(types, bodies):
            self._codec.check(body)
            if kind is not previous_type:
                if len(kind) > 128:
                    raise ValueError("event type exceeds 128 characters")
                type_size = len(kind.encode("utf-8"))
                previous_type = kind
            bind_size += _BIND_PER_EVENT + type_size + len(body)
            if body.startswith(MAGIC):
                bind_size += ENVELOPE_OVERHEAD
            if bind_size > _BIND_LIMIT:
                raise ValueError("event batch exceeds the PostgreSQL bind limit. Split it into smaller batches.")

        signatures = None
        if count > 1 and types.count(types[0]) == count and dates.count(dates[0]) == count:
            frames = self._codec.pack(bodies)
            if frames is not None:
                signatures = [sha256(body).digest() for body in bodies]
                try:
                    if required is not None:
                        first = await self._write(
                            "SELECT (tammarpg.publish_frame($1,$2,$3,$4,$5,$6,$7,$8::text[]))[1]"
                            if len(frames) == 1 else
                            "SELECT (tammarpg.publish_frames($1,$2,$3,$4,$5,$6,$7,$8::text[]))[1]",
                            lane, ids, types[0], signatures, frames[0] if len(frames) == 1 else frames, dates[0], ttl,
                            required,
                        )
                    elif len(frames) == 1:
                        first = await self._write(
                            "SELECT (tammarpg.publish_frame($1,$2,$3,$4,$5,$6,$7))[1]",
                            lane, ids, types[0], signatures, frames[0], dates[0], ttl,
                        )
                    else:
                        first = await self._write(
                            "SELECT (tammarpg.publish_frames($1,$2,$3,$4,$5,$6,$7))[1]",
                            lane, ids, types[0], signatures, frames, dates[0], ttl,
                        )
                    return first if mask else count if first else 0
                except Exception as error:
                    # SQL uses TP001 only after rolling back a mixed frame insert.
                    if getattr(error, "sqlstate", None) != "TP001":
                        raise
        wire = [self._codec.encode(body) for body in bodies]
        args = (lane, ids, types, wire, dates if any(dates) else None, ttl)
        if all(encoded is body for encoded, body in zip(wire, bodies)):
            if required is not None:
                if mask:
                    return await self._write(
                        "SELECT tammarpg.publish_events_mask($1,$2,$3,$4,$5,$6,$7::text[])", *args, required)
                return await self._write("SELECT tammarpg.publish_events($1,$2,$3,$4,$5,$6,$7::text[])", *args, required)
            if mask:
                return await self._write("SELECT tammarpg.publish_events_mask($1,$2,$3,$4,$5,$6)", *args)
            return await self._write("SELECT tammarpg.publish_events($1,$2,$3,$4,$5,$6)", *args)
        digests = signatures if signatures is not None else [sha256(body).digest() for body in bodies]
        if required is None:
            flags = await self._write("SELECT tammarpg.publish_encoded_events($1,$2,$3,$4,$5,$6,$7)", *args, digests)
        else:
            flags = await self._write(
                "SELECT tammarpg.publish_encoded_events($1,$2,$3,$4,$5,$6,$7,$8::text[])", *args, digests, required)
        return flags if mask else sum(flags)

    def _payloads(self, rows: list[asyncpg.Record], offset: int) -> tuple[list[bytes], dict[int, str]]:
        """Payload per row, and why by row index where one cannot be decoded."""
        payloads = [b""] * len(rows)
        errors: dict[int, str] = {}
        frames: dict[int, bytes | None] = {}
        selections: dict[int, list[tuple[int, int]]] = {}
        for i, row in enumerate(rows):
            frame_id, member, wire = row[offset], row[offset + 1], row[offset + 2]
            if frame_id is None:
                try:
                    payloads[i] = self._codec.decode(row[2])
                except Exception as error:
                    errors[i] = _undecodable(error)
            else:
                selections.setdefault(frame_id, []).append((i, member))
                if wire is not None:
                    frames[frame_id] = None if frame_id in frames else wire
        for frame_id, selected in selections.items():
            try:
                wire = frames.pop(frame_id, None)
                if wire is None:
                    raise ValueError("missing or duplicate shared frame")
                bodies = self._codec.unpack(wire)
                seen = set()
                for i, member in selected:
                    if not isinstance(member, int) or not 0 <= member < len(bodies) or member in seen:
                        raise ValueError("invalid shared frame member index")
                    seen.add(member)
                    payloads[i] = bytes(bodies[member])
            except Exception as error:
                reason = _undecodable(error)
                for i, _ in selected:
                    payloads[i] = b""
                    errors[i] = reason
        return payloads, errors

    def _deliveries(self, rows: list[asyncpg.Record]) -> _Claim:
        """One bad body costs only its own event, or its own frame."""
        if not rows:
            return _Claim([], 0, None, {})
        rejected: dict[str, list[UUID]] = {}
        if len(rows[0]) == 12 and rows[0][11] is not None:
            events: list[DeliveredEvent] = []
            count = 0
            for row in rows:
                _, kind, _, first, attempt, scheduled, expires, due, _, _, wire, ids = row
                base = first.int & ~0xFFF
                count += len(ids)
                try:
                    bodies = self._codec.unpack(wire)
                    if len(ids) != len(bodies):
                        raise ValueError("shared frame membership mismatch")
                except Exception as error:
                    rejected.setdefault(_undecodable(error), []).extend(
                        UUID(int=base + i) for i in range(1, len(ids) + 1))
                    continue
                events.extend(
                    DeliveredEvent(event_id, kind, bytes(body), UUID(int=base + i), attempt,
                                   scheduled, expires, due)
                    for i, (event_id, body) in enumerate(zip(ids, bodies), 1)
                )
            return _Claim(events, count, rows[0][3], rejected)
        payloads, errors = self._payloads(rows, 8)
        for i, reason in errors.items():
            rejected.setdefault(reason, []).append(rows[i][3])
        return _Claim([
            DeliveredEvent(row[0], row[1], body, row[3], row[4], row[5], row[6], row[7])
            for i, (row, body) in enumerate(zip(rows, payloads)) if i not in errors
        ], len(rows), rows[0][3], rejected)

    async def consume_events(
        self, lane: int, group: str, limit: int = 1, *,
        scheduled: bool = False, worker: str | None = None,
    ) -> list[DeliveredEvent]:
        """Fails each event whose payload cannot be decoded and returns the others, so none may be left."""
        return (await self._claim(lane, group, limit, scheduled, worker)).events

    async def _claim(self, lane: int, group: str, limit: int, scheduled: bool, worker: str | None) -> _Claim:
        args = (lane, group, _limit(limit), scheduled, worker)
        if limit == 1:
            async with self._gate((lane, group)):
                claim = await self._consume(args)
        else:
            claim = await self._consume(args)
        try:
            for reason, receipts in claim.rejected.items():
                await self.fail_events(lane, group, receipts, reason)
        except Exception:
            # Their leases end on their own; do not lose the events that can be handled.
            if not claim.events:
                raise
        return claim

    async def _consume(self, args: tuple[Any, ...]) -> _Claim:
        if self._codec.raw:
            rows = await self._pool.fetch("SELECT * FROM tammarpg.consume_events($1,$2,$3,$4,$5)", *args)
            return _Claim([DeliveredEvent(*row) for row in rows], len(rows), rows[0][3] if rows else None, {})
        if self._compact:
            try:
                rows = await self._pool.fetch("SELECT * FROM tammarpg.consume_event_frames($1,$2,$3,$4,$5)", *args)
            except asyncpg.PostgresError as error:
                if error.sqlstate not in _MISSING_ROUTINE:
                    raise
                self._compact = False
            else:
                return self._deliveries(rows)
        rows = await self._pool.fetch("SELECT * FROM tammarpg.consume_events_wire($1,$2,$3,$4,$5)", *args)
        return self._deliveries(rows)

    async def consume_event(
        self, lane: int, group: str, *, scheduled: bool = False, worker: str | None = None,
    ) -> DeliveredEvent | None:
        events = await self.consume_events(lane, group, scheduled=scheduled, worker=worker)
        return events[0] if events else None

    async def ack_events(self, lane: int, group: str, receipts: Sequence[UUID]) -> int:
        # A split frame can require a second query before the pool can close.
        with self._track():
            return await self._ack_events(lane, group, receipts)

    async def _ack_events(self, lane: int, group: str, receipts: Sequence[UUID]) -> int:
        batch = tuple(receipts)
        _limit(len(batch))
        if len(batch) == 1:
            async with self._gate((lane, group)):
                return await self._pool.fetchval("SELECT tammarpg.ack_events($1,$2,$3)", lane, group, batch)
        starts = _frame_starts(batch) if self._compact_ack else None
        if starts:
            try:
                count = await self._pool.fetchval("SELECT tammarpg.ack_event_frames($1,$2,$3)", lane, group, starts)
                if count is not None:
                    return count
            except asyncpg.PostgresError as error:
                if error.sqlstate not in _MISSING_ROUTINE:
                    raise
                self._compact_ack = False
        return await self._pool.fetchval("SELECT tammarpg.ack_events($1,$2,$3)", lane, group, batch)

    async def ack_event(self, lane: int, group: str, receipt: UUID) -> bool:
        return await self.ack_events(lane, group, (receipt,)) == 1

    async def fail_events(self, lane: int, group: str, receipts: Sequence[UUID], reason: str) -> int:
        batch = tuple(receipts)
        _limit(len(batch))
        return await self._pool.fetchval("SELECT tammarpg.fail_events($1,$2,$3,$4)", lane, group, batch, reason)

    async def fail_event(self, lane: int, group: str, receipt: UUID, reason: str) -> bool:
        return await self.fail_events(lane, group, (receipt,), reason) == 1

    async def dead_letters(self, lane: int, group: str, limit: int = 100) -> list[DeadLetter]:
        if self._codec.raw:
            rows = await self._pool.fetch(
                "SELECT * FROM tammarpg.consumer_dead_letters($1,$2,$3)", lane, group, _limit(limit),
            )
            return [DeadLetter(*row) for row in rows]
        rows = await self._pool.fetch(
            "SELECT * FROM tammarpg.consumer_dead_letters_wire($1,$2,$3)", lane, group, _limit(limit),
        )
        payloads, errors = self._payloads(rows, 9)
        return [
            DeadLetter(row[0], row[1], body, row[3], row[4], row[5], row[6], row[7], row[8], errors.get(i))
            for i, (row, body) in enumerate(zip(rows, payloads))
        ]

    async def redrive_events(self, lane: int, group: str, event_ids: Sequence[UUID]) -> int:
        ids = tuple(event_ids)
        _limit(len(ids))
        return await self._pool.fetchval("SELECT tammarpg.redrive_events($1,$2,$3)", lane, group, ids)

    async def discard_events(self, lane: int, group: str, event_ids: Sequence[UUID]) -> int:
        ids = tuple(event_ids)
        _limit(len(ids))
        return await self._pool.fetchval("SELECT tammarpg.discard_events($1,$2,$3)", lane, group, ids)

    async def cancel_event(self, lane: int, event_id: UUID, group: str | None = None) -> CancelResult:
        """Cancel an event that waits for its first attempt, its scheduled time or a retry.

        Without a group, this covers every group that still waits for it. If a worker holds it in any of
        them, nothing changes and the result is "processing". "not_waiting" means finished, expired, a dead
        letter or unknown. The ID stays published.
        """
        return await self._pool.fetchval("SELECT tammarpg.cancel_event($1,$2,$3)", lane, event_id, group)

    async def redrive_event(self, lane: int, group: str, event_id: UUID) -> bool:
        return await self.redrive_events(lane, group, (event_id,)) == 1

    async def discard_event(self, lane: int, group: str, event_id: UUID) -> bool:
        return await self.discard_events(lane, group, (event_id,)) == 1

    async def ready_event_lanes(
        self, group: str, *, scheduled: bool = False, after: int = 0, limit: int = 128,
    ) -> LanePage:
        """Lanes with ready events for a consumer group, with their weights when any differs from 1."""
        args = (group, scheduled, after, _limit(limit))
        if not self._legacy_turns:
            try:
                row = await self._pool.fetchrow(
                    "SELECT lanes,next_group,weights FROM tammarpg.ready_event_turns($1,$2,$3,$4)", *args,
                )
            except asyncpg.PostgresError as error:
                # Older databases lack weights, so every lane takes equal turns.
                if error.sqlstate not in _MISSING_ROUTINE:
                    raise
                self._legacy_turns = True
            else:
                return LanePage(row[0], row[1], row[2])
        row = await self._pool.fetchrow("SELECT * FROM tammarpg.ready_event_lanes($1,$2,$3,$4)", *args)
        return LanePage(row[0], row[1])

    async def event_wait(self, lane: int, group: str, *, scheduled: bool = False) -> float | None:
        """Seconds until a claim of this mode can return an event, or None when nothing will come due by itself.

        Counts schedules, retries, expired leases and rate limits.
        """
        ms = await self._pool.fetchval("SELECT tammarpg.event_wait_ms($1,$2,$3)", lane, group, scheduled)
        return None if ms is None else ms / 1000

    async def process_events(
        self, lane: int, group: str, handler: EventHandler, *, limit: int = 64,
        concurrency: int = 1, scheduled: bool = False, worker: str | None = None,
    ) -> int:
        return await self._process_claim(lane, group, handler, limit, concurrency, scheduled, worker)

    async def _process_claim(
        self, lane: int, group: str, handler: EventHandler, limit: int, concurrency: int, scheduled: bool,
        worker: str | None, claimed: Callable[[int, bool], None] | None = None,
    ) -> int:
        with self._track():
            return await process_events(
                self, lane, group, handler, _limit(limit), _limit(concurrency), scheduled, worker, claimed,
            )
