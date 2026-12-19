import asyncio
from collections.abc import Sequence
from datetime import timedelta

from ._base import QueueBase
from ._names import batch_size as _batch_size
from ._names import consumer_name, event_filters, topic_path, topic_patterns, weight as _weight
from ._types import TopicLane

_ONE_SECOND = timedelta(seconds=1)
_CACHE_LIMIT = 65536


def _retrieve(task: asyncio.Future[int]) -> None:
    # Every waiter may have been cancelled. The failure was still handled.
    if not task.cancelled():
        task.exception()


def _name(group: str | None) -> str | None:
    return None if group is None else consumer_name(group)


def _types(types: Sequence[str] | None) -> list[str] | None:
    return None if types is None else event_filters(types)


def _limit_prefix(prefix: str) -> str:
    # A limit's quota key is "topic:" and the prefix, at most 256 bytes.
    path = topic_path(prefix, True)
    if len(path) > 62 and len(path.encode()) > 250:
        raise ValueError("expected a limited topic prefix of at most 250 UTF-8 bytes")
    return path


class TopicQueue(QueueBase):
    """Topic paths, subscriptions and prefix rules. Matching runs at creation time, never per event."""

    _topic_lanes: dict[str, int]
    _topic_loads: dict[str, asyncio.Task[int]]

    async def topic(self, path: str) -> int:
        """The lane of a ':'-separated topic path, created on first use with every
        matching subscription and inherited rule. Cached per Queue, since a topic's
        lane never changes. Concurrent misses for one path share one query."""
        try:
            return self._topic_lanes[path]
        except KeyError:
            pass
        loading = self._topic_loads.get(path)
        if loading is None:
            topic_path(path)
            self._check_open()
            loading = asyncio.create_task(self._ensure_topic(path))
            loading.add_done_callback(_retrieve)
            self._topic_loads[path] = loading
        # A cancelled caller must not cancel the query that other callers await.
        return await asyncio.shield(loading)

    async def _ensure_topic(self, path: str) -> int:
        try:
            lane: int = await self._pool.fetchval("SELECT tammarpg.ensure_topic($1)", path)
        finally:
            self._topic_loads.pop(path, None)
        if lane is not None:
            lanes = self._topic_lanes
            if len(lanes) >= _CACHE_LIMIT:
                lanes.clear()
            lanes[path] = lane
        return lane

    async def topic_lanes(
        self, prefix: str = "", *, after: str | None = None, limit: int = 1000,
    ) -> list[TopicLane]:
        """Topics at or below a prefix ('' for all) in path order. Pass the last path as after."""
        if type(limit) is not int or not 1 <= limit <= 10000:
            raise ValueError("expected a page limit of 1..10000")
        rows = await self._pool.fetch(
            "SELECT lane_id,path FROM tammarpg.topic_lanes($1,$2,$3)",
            topic_path(prefix, True), None if after is None else topic_path(after), limit,
        )
        return [TopicLane(row[0], row[1]) for row in rows]

    async def create_subscription(
        self, group: str, patterns: Sequence[str], *, filters: Sequence[str] = ("*",),
        ack_timeout: timedelta = timedelta(minutes=15), max_retries: int = 0,
        retry_delay: timedelta = _ONE_SECOND, retry_max: timedelta = timedelta(minutes=5),
        required: bool = False, capacity: int | None = None, window: timedelta = _ONE_SECOND,
    ) -> int:
        """Subscribe one consumer name to every topic its patterns match, now and later.

        In a glob '*' is one segment, '**' any number, and '*' inside a segment
        matches within it. A pattern starting with '~' is a regex. Options are
        those of create_consumer_group. Returns the number of existing topics
        it subscribed. Replaying the same definition returns 0.
        """
        return await self._pool.fetchval(
            "SELECT tammarpg.create_subscription($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
            consumer_name(group), topic_patterns(patterns), event_filters(filters), ack_timeout, max_retries,
            retry_delay, retry_max, required, capacity, window,
        )

    async def drop_subscription(self, group: str) -> bool:
        """Stop matching new topics. Existing consumer groups stay."""
        return await self._pool.fetchval("SELECT tammarpg.drop_subscription($1)", consumer_name(group))

    async def set_topic_limit(
        self, prefix: str, capacity: int, window: timedelta = _ONE_SECOND, quantum: int | None = None,
    ) -> None:
        """Claims per window across every topic and consumer at or below the prefix.

        Nested limits all apply. A quantum of 1..65536 spreads a busy counter
        over prepaid shards.
        """
        if capacity is None:
            raise TypeError("use clear_topic_limit to remove a limit")
        if type(capacity) is not int or not 1 <= capacity <= 9223372036854775806:
            raise ValueError("expected a capacity of 1..9223372036854775806")
        if quantum is not None and (type(quantum) is not int or not 1 <= quantum <= 65536):
            raise ValueError("expected a quantum of 1..65536 or None")
        await self._pool.execute(
            "SELECT tammarpg.set_topic_limit($1,$2,$3,$4)", _limit_prefix(prefix), capacity, window, quantum,
        )

    async def clear_topic_limit(self, prefix: str) -> None:
        await self._pool.execute("SELECT tammarpg.clear_topic_limit($1)", _limit_prefix(prefix))

    async def pause_topic(self, prefix: str, group: str | None = None) -> None:
        """Hold one consumer, or all of them, at or below the prefix, including later topics.

        Publishing continues.
        """
        await self._pool.execute("SELECT tammarpg.pause_topic($1,$2)", topic_path(prefix, True), _name(group))

    async def resume_topic(self, prefix: str, group: str | None = None) -> None:
        """Remove a hold set on this exact prefix. Holds set elsewhere still apply."""
        await self._pool.execute("SELECT tammarpg.resume_topic($1,$2)", topic_path(prefix, True), _name(group))

    async def set_topic_weight(self, prefix: str, weight: int | None) -> None:
        """Batches per worker turn relative to other ready lanes. The nearest weighted prefix wins.

        None clears this prefix's weight.
        """
        await self._pool.execute(
            "SELECT tammarpg.set_topic_weight($1,$2)", topic_path(prefix, True),
            None if weight is None else _weight(weight),
        )

    async def set_lane_weight(self, lane: int, weight: int) -> None:
        await self._pool.execute("SELECT tammarpg.set_lane_weight($1,$2)", lane, _weight(weight))

    async def drop_events(
        self, lane: int, *, group: str | None = None, types: Sequence[str] | None = None,
        batch_size: int = 5000,
    ) -> int:
        """Discard queued and dead-lettered events, never ones a worker holds. Returns the count.

        Types use consumer filter syntax. Each statement changes at most batch_size rows.
        """
        size = _batch_size(batch_size)
        args = (lane, _name(group), _types(types), size)
        total = 0
        while True:
            # A short statement means every group was scanned to the end.
            dropped: int = await self._pool.fetchval("SELECT tammarpg.drop_events($1,$2,$3,$4)", *args)
            total += dropped
            if dropped < size:
                return total

    async def drop_topic_events(
        self, prefix: str, *, group: str | None = None, types: Sequence[str] | None = None,
        batch_size: int = 5000,
    ) -> int:
        """drop_events for every topic at or below the prefix ('' for all)."""
        args = (topic_path(prefix, True), _name(group), _types(types), _batch_size(batch_size))
        total = 0
        after: int | None = 0
        while after is not None:
            dropped, after = await self._pool.fetchrow(
                "SELECT dropped,next_group FROM tammarpg.drop_topic_events($1,$2,$3,$4,$5)", *args, after,
            )
            total += dropped
        return total

    async def drop_consumer_group(self, lane: int, group: str, batch_size: int = 5000) -> None:
        """Remove a consumer group and everything still queued for it, in bounded statements."""
        args = (lane, consumer_name(group), _batch_size(batch_size))
        while not await self._pool.fetchval("SELECT tammarpg.drop_consumer_group($1,$2,$3)", *args):
            pass
