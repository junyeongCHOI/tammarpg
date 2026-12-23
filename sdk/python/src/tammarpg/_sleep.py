import asyncio
import socket
from typing import TYPE_CHECKING, Any

import asyncpg

if TYPE_CHECKING:
    from ._queue import Queue

QUIET = 0.25
FOREVER = 365 * 86400.0


def _keep_alive(connection: Any) -> None:
    """Without probes, a silently dropped session would never report the loss."""
    transport = getattr(connection, "_transport", None)
    sock = transport.get_extra_info("socket") if transport else None
    if sock is None or sock.family not in (socket.AF_INET, socket.AF_INET6):
        return
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    idle = getattr(socket, "TCP_KEEPIDLE", getattr(socket, "TCP_KEEPALIVE", None))
    for option, value in ((idle, 30), (getattr(socket, "TCP_KEEPINTVL", None), 10), (getattr(socket, "TCP_KEEPCNT", None), 3)):
        if option is not None:
            sock.setsockopt(socket.IPPROTO_TCP, option, value)


def _lost(connection: Any) -> bool:
    try:
        return connection.is_closed()
    except asyncpg.InterfaceError:  # The pool has already dropped it.
        return True


class Sleeper:
    """Lets one worker stop querying until there is work. It borrows a pool connection only while asleep."""

    def __init__(self, queue: "Queue", group: str, scheduled: bool):
        self._pool = queue._pool
        self._mode = group, scheduled
        self._woken = asyncio.Event()
        self.signalled = self.slept = self.closed = False

    def _signal(self, *_: object) -> None:
        self.signalled = True
        self._woken.set()

    def leave(self) -> None:
        self._woken.set()

    def close(self) -> None:
        self.closed = True
        self._woken.set()

    async def _rest(self, until: float) -> None:
        try:
            async with asyncio.timeout_at(until):
                await self._woken.wait()
        except TimeoutError:
            pass

    async def sleep(self) -> None:
        """Return once there may be work. slept is false if there was work already."""
        self.signalled = self.slept = False
        self._woken.clear()
        if self.closed:
            return
        async with self._pool.acquire() as connection:
            connection.add_termination_listener(self._signal)
            channel = None
            try:
                _keep_alive(connection)
                channel = await connection.fetchval("SELECT tammarpg.listen_events($1,$2)", *self._mode)
                await connection.add_listener(channel, self._signal)
                await self._lie_down(connection)
            except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
                # Notifications may be lost with the session, so look for work and then sleep on a new one.
                if not _lost(connection):
                    raise
                self._signal()
            finally:
                if not _lost(connection):
                    connection.remove_termination_listener(self._signal)
                    if channel is not None:
                        await connection.remove_listener(channel, self._signal)

    async def _lie_down(self, connection: Any) -> None:
        loop = asyncio.get_running_loop()
        sleeper, wait = await connection.fetchrow("SELECT * FROM tammarpg.arm_event_sleep($1,$2)", *self._mode)
        if sleeper is None:
            return
        try:
            until = loop.time() + (FOREVER if wait is None else wait / 1000)
            holders, pause = None, 0.001
            while True:
                # Transactions that were open before the sleeper became visible may still commit work without a signal.
                holders, wait = await connection.fetchrow(
                    "SELECT * FROM tammarpg.check_event_sleep($1,$2,$3)", *self._mode, holders)
                if wait is not None:
                    until = min(until, loop.time() + wait / 1000)
                if self._woken.is_set() or until <= loop.time():
                    return
                if not holders:
                    break
                await self._rest(min(until, loop.time() + pause))
                pause = min(QUIET, pause * 2)
            self.slept = True
            await self._rest(until)
            self.awake()
        finally:
            if not _lost(connection):
                await connection.execute("SELECT tammarpg.disarm_event_sleep($1,$2,$3)", *self._mode, sleeper)

    def awake(self) -> None:
        """Called at the end of a sleep, before the session has settled."""
