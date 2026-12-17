import asyncio
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from datetime import timedelta
from weakref import WeakValueDictionary
from typing import TYPE_CHECKING, Any

import asyncpg

from ._batches import Batcher
from ._codec import Codec

if TYPE_CHECKING:
    from ._buffered import BufferedLane

ACK_TIMEOUT = timedelta(minutes=15)


class QueueBase:
    _pool: asyncpg.Pool
    _codec: Codec
    _auto: Batcher | None
    _fast: bool
    _write: Callable[..., Awaitable[Any]]
    _buffered: set["BufferedLane"]
    _closing: asyncio.Task[None] | None
    _active: int
    _drained: asyncio.Event
    _concurrency: int
    _gates: WeakValueDictionary[object, asyncio.Semaphore]

    def _check_open(self) -> None:
        if self._closing:
            raise RuntimeError("queue closed")

    @contextmanager
    def _track(self) -> Iterator[None]:
        self._check_open()
        self._active += 1
        try:
            yield
        finally:
            self._active -= 1
            if self._closing and not self._active:
                self._drained.set()


def watch_idle(base: Any, notify: Callable[[Exception], None]) -> Any:
    """The driver supplies a connection proxy for checked-out sessions."""
    if not callable(notify):
        raise TypeError("expected on_idle_error callback")

    class WatchedConnection(base):
        __slots__ = ()

        def __init__(self, *args: Any, **kwargs: Any):
            super().__init__(*args, **kwargs)
            self.add_termination_listener(self._disconnected)

        def _disconnected(self, connection: Any) -> None:
            if connection is self:
                notify(ConnectionError("idle PostgreSQL connection lost"))

        async def close(self, *, timeout: float | None = None) -> None:
            self.remove_termination_listener(self._disconnected)
            await super().close(timeout=timeout)

        def terminate(self) -> None:
            self.remove_termination_listener(self._disconnected)
            super().terminate()

    return WatchedConnection
