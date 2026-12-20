import asyncio
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from copy import copy
from datetime import timedelta
from weakref import WeakSet, WeakValueDictionary
from typing import TYPE_CHECKING, Any

import asyncpg

from ._batches import Batcher
from ._codec import Codec

if TYPE_CHECKING:
    from ._buffered import BufferedLane

ACK_TIMEOUT = timedelta(minutes=15)


def detached_error(error: BaseException) -> BaseException:
    """Keep the error details without the traceback frames of a finished operation."""
    copies: dict[int, BaseException] = {}
    pending: list[tuple[BaseException, BaseException]] = []

    def clone(original: BaseException) -> BaseException:
        match = copies.get(id(original))
        if match is not None:
            return match
        if isinstance(original, BaseExceptionGroup):
            result = original.derive(tuple(clone(child) for child in original.exceptions))
        else:
            try:
                result = copy(original)
            except Exception:
                result = RuntimeError(str(original))
        if result is original or not isinstance(result, BaseException):
            result = RuntimeError(str(original))
        copies[id(original)] = result
        pending.append((original, result))
        return result

    detached = clone(error)
    # Link copies only after cloning, so cyclic cause and context chains terminate.
    for original, result in pending:
        result.__traceback__ = None
        result.__cause__ = clone(original.__cause__) if original.__cause__ is not None else None
        result.__context__ = clone(original.__context__) if original.__context__ is not None else None
        result.__suppress_context__ = original.__suppress_context__
        if hasattr(original, "__notes__"):
            result.__notes__ = list(original.__notes__)
    return detached


class QueueBase:
    _pool: asyncpg.Pool
    _codec: Codec
    _auto: Batcher | None
    _fast: bool
    _write: Callable[..., Awaitable[Any]]
    _buffered: WeakSet["BufferedLane"]
    _closing: asyncio.Task[BaseException | None] | None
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
    """The driver passes its proxy for checked-out sessions, so only idle connections notify."""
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
