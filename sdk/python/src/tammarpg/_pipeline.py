"""Optional pipelined writer: a Sync after each query isolates failures and commits it."""
import asyncio
from collections import deque
from functools import partial
from typing import Any

from psycopg import AsyncConnection, errors, generators
from psycopg.adapt import PyFormat, Transformer
from psycopg.pq import ExecStatus

Request = tuple[str, tuple[Any, ...], asyncio.Future[Any]]


async def _execute(conn: AsyncConnection, batch: list[Request]) -> None:
    pg = conn.pgconn
    commands: deque[Any] = deque()
    replies = []
    for sql, params, reply in batch:
        if reply.cancelled():
            continue
        tx = Transformer(conn)
        try:
            args = [list(arg) if isinstance(arg, tuple) else arg for arg in params]
            values = tx.dump_sequence(args, [PyFormat.BINARY] * len(args))
        except Exception as exc:
            reply.set_exception(exc)
            continue
        commands.append(partial(pg.send_query_params, sql.encode(), values, tx.types, tx.formats, 1))
        commands.append(pg.pipeline_sync)
        replies.append(reply)
    if not commands:
        return
    pg.enter_pipeline_mode()
    results = await conn.wait(generators.pipeline_communicate(pg, commands))
    # Large Bind packets can still be buffered by libpq after the final Sync.
    await conn.wait(generators.send(pg))
    while len(results) < 2 * len(replies):
        rows = await conn.wait(generators.fetch_many(pg))
        if not rows:
            raise ConnectionError("missing pipeline response, commit status unknown")
        results.append(rows)
    pg.exit_pipeline_mode()
    reader = Transformer(conn)
    for i, reply in enumerate(replies):
        result, = results[2 * i]
        sync, = results[2 * i + 1]
        if sync.status != ExecStatus.PIPELINE_SYNC:
            raise ConnectionError("missing pipeline sync, commit status unknown")
        if reply.done():
            continue
        if result.status == ExecStatus.FATAL_ERROR:
            reply.set_exception(errors.error_from_result(result, encoding=conn.info.encoding))
        elif result.status == ExecStatus.TUPLES_OK and result.ntuples == result.nfields == 1:
            reader.set_pgresult(result)
            reply.set_result(reader.load_row(0, tuple)[0])
        else:
            raise ConnectionError("unexpected pipeline response, commit status unknown")


class Pipeline:
    def __init__(self, dsn: str, depth: int, connections: int):
        self._dsn = dsn
        self._depth = depth
        self._conns: list[AsyncConnection | None] = [None] * connections
        self._pending: deque[Request] = deque()
        self._busy: dict[int, asyncio.Task[None]] = {}
        self._closed = False

    async def fetchval(self, sql: str, *args: Any) -> Any:
        if self._closed:
            raise RuntimeError("publisher closed")
        if len(self._pending) >= len(self._conns) * 1024:
            raise BufferError("pending pipeline limit reached")
        reply = asyncio.get_running_loop().create_future()
        self._pending.append((sql, args, reply))
        if len(self._busy) < len(self._conns):
            slot = next(i for i in range(len(self._conns)) if i not in self._busy)
            self._busy[slot] = asyncio.create_task(self._drain(slot))
        return await reply

    async def _drain(self, slot: int) -> None:
        conn = self._conns[slot]
        try:
            while self._pending:
                batch = [self._pending.popleft() for _ in range(min(self._depth, len(self._pending)))]
                try:
                    async with asyncio.timeout(30):
                        if conn is None or conn.closed:
                            conn = await AsyncConnection.connect(self._dsn, autocommit=True)
                            self._conns[slot] = conn
                        await _execute(conn, batch)
                except BaseException as exc:
                    # A disconnect can happen after COMMIT. Never resend an uncertain write.
                    for _, _, reply in batch:
                        if not reply.done():
                            reply.set_exception(exc)
                    while self._pending:
                        _, _, reply = self._pending.popleft()
                        if not reply.done():
                            reply.set_exception(ConnectionError("publisher unavailable before send"))
                    if conn is not None:
                        try:
                            await conn.close()
                        finally:
                            self._conns[slot] = conn = None
                    if not isinstance(exc, Exception):
                        raise
        finally:
            del self._busy[slot]

    async def close(self) -> None:
        self._closed = True
        try:
            if self._busy:
                results = await asyncio.gather(
                    *(asyncio.shield(task) for task in self._busy.values()), return_exceptions=True,
                )
                for result in results:
                    if isinstance(result, BaseException):
                        raise result
        finally:
            connections, self._conns = self._conns, []
            await asyncio.gather(*(conn.close() for conn in connections if conn is not None))
