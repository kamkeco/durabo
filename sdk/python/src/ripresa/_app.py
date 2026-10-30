"""``App``: the task registry and the producer API, async first, with ``app.sync`` as its facade.

Connections: the async API uses a small pool (``pool_size``, default 4), opened on first use; the
synchronous facade has its own pool of the same size. Both are autocommit, so every call commits
on its own, unless you pass ``conn=``: then the call runs on your connection, in your transaction.
The async pool belongs to the process, whichever code opens it: a handler's first enqueue opens it
outside its attempt (``untracked``).
"""

from __future__ import annotations

import asyncio
import os
import sys
import time
import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar, cast

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool, ConnectionPool

from ._conn import Limits, connect_kwargs, log
from ._dberrors import call_async, call_sync
from ._errors import ResultTimeout, RipresaError, ValueProfileError
from ._migrate import migrate_async, migrate_sync, migration_failed, sql_dir
from ._profile import MAX_BATCH, RetryPolicy
from ._sql import CANCEL, ENQUEUE_MANY, TASK, CancelOutcome, TaskInfo, first
from ._task import EnqueueItem, SyncTaskRef, Task, TaskDecorator, TaskRef, outcome
from ._work import untracked

if TYPE_CHECKING:
    if sys.version_info >= (3, 11):
        from typing import Self
    else:
        from typing_extensions import Self

    from ._worker import Worker

R = TypeVar("R")
clog = log.getChild("client")


class App:
    """A Ripresa application: register tasks with ``@app.task``, enqueue, and run workers.

    ``dsn`` defaults to ``RIPRESA_DSN``. ``sql_dir`` is where ``migrate()`` reads the engine's
    SQL files (default: ``RIPRESA_SQL_DIR`` or the repository's ``sql/ripresa``).
    """

    def __init__(
        self, dsn: str | None = None, *, pool_size: int = 4, sql_dir: str | os.PathLike[str] | None = None
    ) -> None:
        resolved = dsn or os.environ.get("RIPRESA_DSN")
        if not resolved:
            raise RipresaError("no database: pass a DSN or set RIPRESA_DSN")
        self.dsn: str = resolved
        self.pool_size = pool_size
        self._sql_dir = Path(sql_dir) if sql_dir is not None else None
        self._tasks: dict[str, Task[Any, Any]] = {}
        self._pool: AsyncConnectionPool[psycopg.AsyncConnection[Any]] | None = None
        self._sync: SyncApp | None = None

    # -- registry ------------------------------------------------------------------------------

    def task(
        self,
        name: str,
        *,
        queue: str = "default",
        version: int = 1,
        max_attempts: int | None = None,
        retry: RetryPolicy | None = None,
    ) -> TaskDecorator:
        """Registers the decorated handler ``(ctx, payload) -> result`` as task ``name``.

        Async handlers take a ``Context``; synchronous ones take a ``SyncContext`` and run in the
        worker's thread pool. ``max_attempts`` and ``retry`` are defaults for each enqueue.
        """
        return TaskDecorator(self, name, queue=queue, version=version, max_attempts=max_attempts, retry=retry)

    def register(self, task: Task[Any, Any]) -> None:
        if task.name in self._tasks:
            raise RipresaError(f"task {task.name!r} is already registered")
        self._tasks[task.name] = task

    @property
    def tasks(self) -> Mapping[str, Task[Any, Any]]:
        return self._tasks

    def worker(self, **settings: Any) -> Worker:
        """A worker for this app's tasks; see ``Worker`` for the settings."""
        from ._worker import Worker

        return Worker(self, **settings)

    @property
    def sync(self) -> SyncApp:
        """The synchronous facade: the same producer API without ``await``."""
        if self._sync is None:
            self._sync = SyncApp(self)
        return self._sync

    # -- async producer API --------------------------------------------------------------------

    async def _get_pool(self) -> AsyncConnectionPool[psycopg.AsyncConnection[Any]]:
        """The producer pool, opened on first use. Its own tasks (its workers and its scheduler, which
        add connections and replace lost and expired ones) live as long as the pool, so they are
        started untracked: opened by a handler's first enqueue, they would otherwise be pieces of
        that attempt, cancelled when it ends (review 7, F1)."""
        if self._pool is None:
            kwargs = {"autocommit": True, **connect_kwargs(self.dsn, Limits.for_producer(), "ripresa-client")}
            with untracked():
                pool: AsyncConnectionPool[psycopg.AsyncConnection[Any]] = AsyncConnectionPool(
                    self.dsn, kwargs=kwargs, min_size=1, max_size=self.pool_size, open=False, name="ripresa-client"
                )
                self._pool = pool
                await pool.open(wait=True, timeout=30)
        return self._pool

    async def _rows(
        self, sql: Any, params: tuple[Any, ...], conn: psycopg.AsyncConnection[Any] | None = None
    ) -> list[dict[str, Any]]:
        if conn is not None:
            # The caller's transaction: invalid input is mapped, everything else is the caller's.
            caller = conn

            async def on_caller() -> list[dict[str, Any]]:
                cur = caller.cursor(row_factory=dict_row)
                await cur.execute(sql, params)
                return await cur.fetchall()

            return await call_async(on_caller, retry=False)

        async def on_pool() -> list[dict[str, Any]]:
            pool = await self._get_pool()
            async with pool.connection() as own:
                cur = own.cursor(row_factory=dict_row)
                await cur.execute(sql, params)
                return await cur.fetchall()

        return await call_async(on_pool)

    async def migrate(self) -> bool:
        """Installs the engine when the database has none; returns True if it installed. Raises
        ``ProtocolMismatch`` when the installed engine doesn't speak this SDK's protocol."""
        kwargs = connect_kwargs(self.dsn, Limits.for_producer(), "ripresa-migrate")

        async def attempt() -> bool:
            async with await psycopg.AsyncConnection.connect(self.dsn, autocommit=True, **kwargs) as conn:
                await conn.execute("set statement_timeout = 0")
                return await migrate_async(conn, self._sql_dir or sql_dir())

        try:
            return await call_async(attempt)  # a serialization failure or deadlock reruns it all
        except psycopg.Error as exc:
            raise migration_failed(exc) from None

    async def enqueue(
        self, task: Task[Any, R], payload: Any, *, conn: psycopg.AsyncConnection[Any] | None = None, **options: Any
    ) -> TaskRef[R]:
        """``task.enqueue(payload, ...)``; prefer the handle's method, which is type-checked."""
        return (await self.enqueue_many([task.item(payload, **options)], conn=conn))[0]

    async def enqueue_many(
        self, items: Sequence[EnqueueItem[R]], *, conn: psycopg.AsyncConnection[Any] | None = None
    ) -> list[TaskRef[R]]:
        """Enqueues all items or none, in one call; returns refs in request order."""
        if not items:
            return []
        _check_batch(items)
        rows = await self._rows(ENQUEUE_MANY, (Jsonb([item.to_json() for item in items]),), conn)
        return [
            TaskRef(row["task_id"], bool(row["created"]), self, items[i].task.result_type) for i, row in enumerate(rows)
        ]

    async def cancel(self, task_id: uuid.UUID | str) -> CancelOutcome:
        """Cancels a task: at once unless it's running, when its handler is asked to stop."""
        return cast("CancelOutcome", first((await self._rows(CANCEL, (_uuid(task_id),)))[0]))

    async def info(self, task_id: uuid.UUID | str) -> TaskInfo | None:
        rows = await self._rows(TASK, (_uuid(task_id),))
        return TaskInfo.from_row(rows[0]) if rows else None

    async def result(self, task_id: uuid.UUID | str, *, timeout: float | None = None, result_type: Any = Any) -> Any:
        """Polls until the task finishes; returns its decoded result or raises."""
        deadline = None if timeout is None else time.monotonic() + timeout
        pause = 0.05
        while True:
            info = await self.info(task_id)
            if info is None:
                raise RipresaError(f"no task {task_id}")
            finished, value = outcome(info, result_type)
            if finished:
                return value
            if deadline is not None and time.monotonic() >= deadline:
                raise ResultTimeout(f"task {task_id} is still {info.state} after {timeout} s")
            wait = pause if deadline is None else max(0.0, min(pause, deadline - time.monotonic()))
            await asyncio.sleep(wait)
            pause = min(pause * 1.5, 1.0)

    async def close(self) -> None:
        pool, self._pool = self._pool, None
        if pool is not None:
            await pool.close()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()


class SyncApp:
    """The synchronous producer API of an ``App``, on its own pool."""

    def __init__(self, app: App) -> None:
        self.app = app
        self._pool: ConnectionPool[psycopg.Connection[Any]] | None = None

    def _get_pool(self) -> ConnectionPool[psycopg.Connection[Any]]:
        if self._pool is None:
            kwargs = {"autocommit": True, **connect_kwargs(self.app.dsn, Limits.for_producer(), "ripresa-client")}
            pool: ConnectionPool[psycopg.Connection[Any]] = ConnectionPool(
                self.app.dsn,
                kwargs=kwargs,
                min_size=1,
                max_size=self.app.pool_size,
                open=False,
                name="ripresa-client-sync",
            )
            pool.open(wait=True, timeout=30)
            self._pool = pool
        return self._pool

    def _rows(
        self, sql: Any, params: tuple[Any, ...], conn: psycopg.Connection[Any] | None = None
    ) -> list[dict[str, Any]]:
        if conn is not None:
            caller = conn

            def on_caller() -> list[dict[str, Any]]:
                cur = caller.cursor(row_factory=dict_row)
                cur.execute(sql, params)
                return cur.fetchall()

            return call_sync(on_caller, retry=False)

        def on_pool() -> list[dict[str, Any]]:
            with self._get_pool().connection() as own:
                cur = own.cursor(row_factory=dict_row)
                cur.execute(sql, params)
                return cur.fetchall()

        return call_sync(on_pool)

    def migrate(self) -> bool:
        kwargs = connect_kwargs(self.app.dsn, Limits.for_producer(), "ripresa-migrate")
        directory = self.app._sql_dir or sql_dir()  # pyright: ignore[reportPrivateUsage]

        def attempt() -> bool:
            with psycopg.connect(self.app.dsn, autocommit=True, **kwargs) as conn:
                conn.execute("set statement_timeout = 0")
                return migrate_sync(conn, directory)

        try:
            return call_sync(attempt)
        except psycopg.Error as exc:
            raise migration_failed(exc) from None

    def enqueue_many(
        self, items: Sequence[EnqueueItem[R]], *, conn: psycopg.Connection[Any] | None = None
    ) -> list[SyncTaskRef[R]]:
        if not items:
            return []
        _check_batch(items)
        rows = self._rows(ENQUEUE_MANY, (Jsonb([item.to_json() for item in items]),), conn)
        return [
            SyncTaskRef(row["task_id"], bool(row["created"]), self.app, items[i].task.result_type)
            for i, row in enumerate(rows)
        ]

    def cancel(self, task_id: uuid.UUID | str) -> CancelOutcome:
        return cast("CancelOutcome", first(self._rows(CANCEL, (_uuid(task_id),))[0]))

    def info(self, task_id: uuid.UUID | str) -> TaskInfo | None:
        rows = self._rows(TASK, (_uuid(task_id),))
        return TaskInfo.from_row(rows[0]) if rows else None

    def result(self, task_id: uuid.UUID | str, *, timeout: float | None = None, result_type: Any = Any) -> Any:
        deadline = None if timeout is None else time.monotonic() + timeout
        pause = 0.05
        while True:
            info = self.info(task_id)
            if info is None:
                raise RipresaError(f"no task {task_id}")
            finished, value = outcome(info, result_type)
            if finished:
                return value
            if deadline is not None and time.monotonic() >= deadline:
                raise ResultTimeout(f"task {task_id} is still {info.state} after {timeout} s")
            time.sleep(pause if deadline is None else max(0.0, min(pause, deadline - time.monotonic())))
            pause = min(pause * 1.5, 1.0)

    def close(self) -> None:
        pool, self._pool = self._pool, None
        if pool is not None:
            pool.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


def _check_batch(items: Sequence[object]) -> None:
    if len(items) > MAX_BATCH:
        raise ValueProfileError("items", f"at most {MAX_BATCH} per enqueue_many, got {len(items)}")


def _uuid(value: uuid.UUID | str) -> uuid.UUID:
    return value if isinstance(value, uuid.UUID) else uuid.UUID(value)


__all__ = ["App", "SyncApp"]
