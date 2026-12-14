"""``App``: the task registry and the producer API, async first, with ``app.sync`` as its facade.

Connections: the async API uses a small pool (``pool_size``, default 4), opened on first use; the
synchronous facade has its own pool of the same size. Both are autocommit, so every call commits
on its own, unless you pass ``conn=``: then the call runs on your connection, in your transaction.
The async pool belongs to the process, whichever code opens it: a handler's first enqueue opens it
outside its attempt (``untracked``). A pooled connection the server ended while it was idle is
found so before a call is sent on it, without a round trip, and the call goes to another connection
(``_found_ended``); a call that fails once sent goes to the caller, whose outcome may be unknown.
"""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import os
import select
import time
import uuid
import weakref
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar, cast

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool, ConnectionPool

from ._clock import REAL, Clock, pool_check, pool_check_sync
from ._conn import SESSION_SETTINGS, Limits, check_session, connect_kwargs, log
from ._dberrors import call_async, call_sync
from ._encryption import Codec, Encryption
from ._errors import ResultTimeout, RipresaError, ValueProfileError
from ._hello import greet, greet_sync
from ._migrate import LOCK_WAIT, MigrateResult, check_takeover, migrate_dsn, migrate_dsn_async
from ._otel import Telemetry, send_attrs, send_name, sent, timing
from ._profile import MAX_BATCH, RetryPolicy, check_int, check_seconds, check_text
from ._schedules import Reconciled, Schedule, items, owner_name, reconciled
from ._sql import CANCEL, ENQUEUE_MANY, RECONCILE_SCHEDULES, SEND, TASK, CancelOutcome, TaskInfo, first
from ._task import EnqueueItem, SyncTaskRef, Task, TaskDecorator, TaskRef, outcome
from ._test_install import require_test_install, require_test_install_sync
from ._waits import Child, SendResult, message_json, target_json, task_uuid
from ._work import untracked

if TYPE_CHECKING:
    from typing import Self

    from ._worker import Worker

R = TypeVar("R")
clog = log.getChild("client")


class App:
    """A Ripresa application: register tasks with ``@app.task``, enqueue, and run workers.

    ``dsn`` defaults to ``RIPRESA_DSN``. ``sql_dir`` is where ``migrate()`` reads the engine's
    install files for a database without Ripresa (default: ``RIPRESA_SQL_DIR`` or the package's).
    """

    def __init__(
        self,
        dsn: str | None = None,
        *,
        pool_size: int = 4,
        sql_dir: str | os.PathLike[str] | None = None,
        owner: str | None = None,
        encryption: Encryption | None = None,
        read_plaintext: bool = False,
        tracer_provider: Any = None,
        meter_provider: Any = None,
    ) -> None:
        """``owner`` names the application for the schedules it declares (``schedule``): the set
        ``reconcile_schedules`` makes the database's, which another application's never touches.

        ``encryption`` encrypts every payload, result, step value and message this application
        stores, end to end (``ripresa.encryption.AesGcmSiv``, or your own ``ripresa.Encryption``),
        and decrypts what it reads. It then reads encrypted values only, unless ``read_plaintext``:
        set it while encryption is being turned on, for the values stored before. Every process of
        the application needs the same keys.

        ``tracer_provider`` and ``meter_provider``: OpenTelemetry's, for this application's spans and
        metrics and its workers' (the global ones by default), with the extra ``ripresa[otel]``;
        without it they are ignored, and nothing of OpenTelemetry is imported or called."""
        resolved = dsn or os.environ.get("RIPRESA_DSN")
        if not resolved:
            raise RipresaError("no database: pass a DSN or set RIPRESA_DSN")
        self.dsn: str = resolved
        self.pool_size = check_int("pool_size", pool_size, 1, MAX_BATCH)
        self.owner = owner_name(owner)
        self.codec = Codec(encryption, read_plaintext=read_plaintext)
        """How values are stored: encrypted or not (``ripresa._encryption``)."""
        self._sql_dir = Path(sql_dir) if sql_dir is not None else None
        self._tasks: dict[str, Task[Any, Any]] = {}  # by name: the highest version registered
        self._versions: dict[tuple[str, int], Task[Any, Any]] = {}  # by (name, version): every one
        self._schedules: dict[str, Schedule] = {}
        self._pool: AsyncConnectionPool[psycopg.AsyncConnection[Any]] | None = None
        self._sync: SyncApp | None = None
        # The app's clock (``_clock.py``): real unless ``ripresa.testing.install_clock`` put a
        # virtual one here, for this app and its workers only.
        self._clock: Clock = REAL
        self._providers = (tracer_provider, meter_provider)
        self.telemetry = Telemetry(tracer_provider, meter_provider)
        """Its tracer and meter (``ripresa._otel``): none without the extra."""

    @property
    def clock(self) -> Clock:
        """The app's clock: ``ripresa._clock.REAL`` unless a test installed a virtual one
        (``ripresa.testing.install_clock``), which this app and its workers then follow."""
        return self._clock

    @clock.setter
    def clock(self, clock: Clock) -> None:
        if self._pool is not None or (self._sync is not None and self._sync.opened):
            raise RuntimeError("the app's clock is set before it opens a connection")
        self._clock = clock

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

        ``version`` is the handler version (.ael/versioning.k): register several versions of
        one name, each with its own handler, and one worker serves them all, each claim running the
        handler of the claimed task's version. A handle enqueues its own version; ``app.tasks[name]``
        is the highest version registered.
        """
        return TaskDecorator(self, name, queue=queue, version=version, max_attempts=max_attempts, retry=retry)

    def register(self, task: Task[Any, Any]) -> None:
        """Internal: ``app.task``'s decorator registers each task through it."""
        key = (task.name, task.version)
        if key in self._versions:
            raise RipresaError(f"task {task.name!r} version {task.version} is already registered")
        self._versions[key] = task
        highest = self._tasks.get(task.name)
        if highest is None or highest.version < task.version:
            self._tasks[task.name] = task

    @property
    def tasks(self) -> Mapping[str, Task[Any, Any]]:
        """The registered tasks by name: for a name registered at several versions, the highest."""
        return self._tasks

    @property
    def task_versions(self) -> Mapping[tuple[str, int], Task[Any, Any]]:
        """Every registered task by ``(name, version)``: what a worker of this app serves."""
        return self._versions

    def schedule(self, name: str, task: Task[Any, Any], **definition: Any) -> Schedule:
        """Declares schedule ``name``, which runs ``task`` on ``cron`` or ``every`` (see
        ``Schedule`` for the rest); ``task.schedule(name, ...)`` says the same. Checked now, as far as
        the SDK can. Workers reconcile the declared set at startup, and so does
        ``reconcile_schedules``: what the code no longer declares is deleted, and an operator's pause
        stays. Needs ``App(owner=...)``."""
        if self.owner is None:
            raise RipresaError("declaring schedules needs the application's name: App(owner=...)")
        if name in self._schedules:
            raise RipresaError(f"schedule {name!r} is already declared")
        if self._versions.get((task.name, task.version)) is not task:
            raise RipresaError(f"schedule {name!r}: its task must be one of this app's (@app.task)")
        declared = Schedule(name, task, **definition)
        declared.item(self.codec)  # refused now rather than at the next start
        self._schedules[name] = declared
        return declared

    @property
    def schedules(self) -> Mapping[str, Schedule]:
        """The schedules this application declares, by name."""
        return self._schedules

    async def reconcile_schedules(self) -> list[Reconciled]:
        """Makes this application's schedules in the database exactly the declared ones (core
        contract, "Schedules (E10)"), as a worker does at startup; returns what happened to each."""
        listed = items(self.owner, self._schedules, self.codec)
        return reconciled(await self._rows(RECONCILE_SCHEDULES, (self.owner, Jsonb(listed))))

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
                    self.dsn,
                    kwargs=kwargs,
                    min_size=1,
                    max_size=self.pool_size,
                    open=False,
                    name="ripresa-client",
                    check=pool_check(self._clock),
                )
                self._pool = pool
                await pool.open(wait=True, timeout=30)
                try:
                    # What its sessions run with, whatever dropped the startup options (core
                    # contract, section 6, item 2): checked once, before the first call.
                    async with pool.connection() as own:
                        await greet(own)
                        cur = own.cursor(row_factory=dict_row)
                        await cur.execute(SESSION_SETTINGS)
                        limits = Limits.for_producer()
                        check_session(await cur.fetchone(), limits, limits.statement_ms, "producer client")
                except BaseException:
                    self._pool = None
                    await pool.close()
                    raise
        return self._pool

    async def _rows(
        self, sql: Any, params: tuple[Any, ...], conn: psycopg.AsyncConnection[Any] | None = None
    ) -> list[dict[str, Any]]:
        if conn is not None:
            # The caller's transaction: invalid input is mapped, everything else is the caller's.
            caller = conn

            async def on_caller() -> list[dict[str, Any]]:
                await greet(caller)  # in the caller's transaction, never committed, never retried
                cur = caller.cursor(row_factory=dict_row)
                await cur.execute(sql, params)
                return await cur.fetchall()

            await require_test_install(self)  # a virtual clock: a test install only (PY15-B1)
            with timing(self.telemetry, sql):
                return await call_async(on_caller, retry=False)

        async def on_pool() -> list[dict[str, Any]]:
            pool = await self._get_pool()
            ended = 0
            while True:
                async with pool.connection() as own:
                    if ended < pool.max_size and _found_ended(own):
                        ended += 1
                        await own.close()  # the pool replaces it; nothing was sent on it
                        continue
                    await greet(own)  # hello first on every new connection (PYA-B1)
                    cur = own.cursor(row_factory=dict_row)
                    await cur.execute(sql, params)
                    return await cur.fetchall()

        # A virtual clock: each pooled connection's checkout asks the installation (PY16-B2).
        with timing(self.telemetry, sql):
            return await call_async(on_pool)

    async def migrate(
        self,
        *,
        dry_run: bool = False,
        takeover: bool = False,
        role: str | None = None,
        lock_wait: float = LOCK_WAIT,
        bundle: str | os.PathLike[str] | None = None,
    ) -> MigrateResult:
        """Brings the database to this SDK's bundle with the migration loop (core contract, "Upgrades
        and history (E17)"), as the owner of Ripresa's schemas: installs the engine first into a
        database without it, then runs every migration the bundle has and the database hasn't, on a
        connection of its own, closed on every exit. ``dry_run`` says what a run would do and writes
        nothing. ``role``: connect as a member of the owner and ``SET ROLE`` to it. Another session
        holding the migration lock is waited for up to ``lock_wait`` seconds, then
        ``MigrationLockHeld``, with the engine's advice; ``takeover`` ends a stuck session of the
        owner, or of this login role, instead. ``bundle``: another bundle file than the package's.
        Raises ``MigrationError`` naming the call or step that failed, ``ProtocolMismatch`` when the
        result doesn't speak this SDK's protocol. On a virtual clock, a database that isn't (or isn't
        being installed as) a test install raises ``RipresaError`` before anything is sent."""
        check_takeover(dry_run=dry_run, takeover=takeover)
        await require_test_install(self, migrating=True)
        return await migrate_dsn_async(
            self.dsn, install_dir=self._sql_dir, bundle=bundle, takeover=takeover, lock_wait=lock_wait,
            role=role, dry_run=dry_run,
        )  # fmt: skip

    async def enqueue(
        self, task: Task[Any, R], payload: Any, *, conn: psycopg.AsyncConnection[Any] | None = None, **options: Any
    ) -> TaskRef[R]:
        """``task.enqueue(payload, ...)``; prefer the handle's method, which is type-checked. ``task``
        must be this App's (``@app.task``): another App's raises ``ValueProfileError`` naming it."""
        _own_task(self, task)
        return (await self.enqueue_many([task.item(payload, **options)], conn=conn))[0]

    async def enqueue_many(
        self, items: Sequence[EnqueueItem[R]], *, conn: psycopg.AsyncConnection[Any] | None = None
    ) -> list[TaskRef[R]]:
        """Enqueues all items or none, in one call; returns refs in request order. Each item must be
        one this App's tasks made (``Task.item``): another App's raises ``ValueProfileError`` naming
        it (``items[i]``) before any database call, so the batch writes nothing."""
        if not items:
            return []
        _check_batch(items, self)
        keys = _keys(items)
        with self.telemetry.span(send_name(keys), "producer", lambda: send_attrs(keys)) as span:
            rows = await self._rows(ENQUEUE_MANY, (Jsonb(_traced(items, self.telemetry)),), conn)
            sent(span, rows)
        return [
            TaskRef(row["task_id"], bool(row["created"]), self, items[i].task.result_type) for i, row in enumerate(rows)
        ]

    async def send(
        self, target: Any, topic: str, payload: Any, *, conn: psycopg.AsyncConnection[Any] | None = None
    ) -> SendResult:
        """Sends a message on ``topic`` to a task's mailbox from outside any workflow (a webhook, an
        API handler, another service). ``target`` is a task id, a task reference or a ``Child``, or
        ``{"queue": ..., "idempotency_key": ...}``, the task holding that key. Returns what the send
        did, ``delivered`` (it woke the task's waiting receive), ``queued``, ``finished`` (the task is
        final: nothing is stored) or ``not_found``, and the task it reached. The payload must fit the
        value profile inside its outcome envelope (1,048,545 bytes, 63 levels). With ``conn`` it runs
        inside your open transaction: rolling it back unsends the message. ``TaskBound`` (RP003) when
        the task holds its queue's bound of unconsumed messages. A task reference or a ``Child``
        another App made raises ``ValueProfileError`` naming ``target``: its task reads messages with
        that App's encryption, so send with that App. A task id is sent with this App's."""
        args = _send_args(target, topic, payload, self)
        return _sent(await self._rows(SEND, args, conn))

    async def cancel(self, task_id: uuid.UUID | str) -> CancelOutcome:
        """Cancels a task: at once unless it's running, when its handler is asked to stop."""
        return cast("CancelOutcome", first((await self._rows(CANCEL, (_uuid(task_id),)))[0]))

    async def info(self, task_id: uuid.UUID | str) -> TaskInfo | None:
        rows = await self._rows(TASK, (_uuid(task_id),))
        return TaskInfo.from_row(rows[0]) if rows else None

    async def result(self, task_id: uuid.UUID | str, *, timeout: float | None = None, result_type: Any = Any) -> Any:
        """Polls until the task finishes; returns its decoded result or raises."""
        deadline = _deadline(timeout)
        pause = 0.05
        while True:
            info = await self.info(task_id)
            if info is None:
                raise RipresaError(f"no task {task_id}")
            finished, value = outcome(info, result_type, self.codec)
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

    @property
    def opened(self) -> bool:
        """Whether its pool is open."""
        return self._pool is not None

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
                check=pool_check_sync(self.app.clock),
            )
            pool.open(wait=True, timeout=30)
            try:
                with pool.connection() as own:  # as in App._get_pool
                    greet_sync(own)
                    cur = own.cursor(row_factory=dict_row)
                    cur.execute(SESSION_SETTINGS)
                    limits = Limits.for_producer()
                    check_session(cur.fetchone(), limits, limits.statement_ms, "producer client")
            except BaseException:
                pool.close()
                raise
            self._pool = pool
            _open_sync.add(self)  # closed at exit unless closed before (_close_at_exit)
        return self._pool

    def _rows(
        self, sql: Any, params: tuple[Any, ...], conn: psycopg.Connection[Any] | None = None
    ) -> list[dict[str, Any]]:
        if conn is not None:
            caller = conn

            def on_caller() -> list[dict[str, Any]]:
                greet_sync(caller)
                cur = caller.cursor(row_factory=dict_row)
                cur.execute(sql, params)
                return cur.fetchall()

            require_test_install_sync(self.app)  # a virtual clock: a test install only (PY15-B1)
            with timing(self.app.telemetry, sql):
                return call_sync(on_caller, retry=False)

        def on_pool() -> list[dict[str, Any]]:
            pool = self._get_pool()
            ended = 0
            while True:
                with pool.connection() as own:
                    if ended < pool.max_size and _found_ended(own):
                        ended += 1
                        own.close()  # as in App._rows
                        continue
                    greet_sync(own)
                    cur = own.cursor(row_factory=dict_row)
                    cur.execute(sql, params)
                    return cur.fetchall()

        with timing(self.app.telemetry, sql):
            return call_sync(on_pool)  # as in App._rows: the pool's checkout asks (PY16-B2)

    def migrate(
        self,
        *,
        dry_run: bool = False,
        takeover: bool = False,
        role: str | None = None,
        lock_wait: float = LOCK_WAIT,
        bundle: str | os.PathLike[str] | None = None,
    ) -> MigrateResult:
        """``App.migrate``, synchronously."""
        check_takeover(dry_run=dry_run, takeover=takeover)
        require_test_install_sync(self.app, migrating=True)
        return migrate_dsn(
            self.app.dsn, install_dir=self.app._sql_dir, bundle=bundle, takeover=takeover,  # pyright: ignore[reportPrivateUsage]
            lock_wait=lock_wait, role=role, dry_run=dry_run,
        )  # fmt: skip

    def enqueue_many(
        self, items: Sequence[EnqueueItem[R]], *, conn: psycopg.Connection[Any] | None = None
    ) -> list[SyncTaskRef[R]]:
        """``App.enqueue_many``, synchronously: this App's items only."""
        if not items:
            return []
        _check_batch(items, self.app)
        keys = _keys(items)
        with self.app.telemetry.span(send_name(keys), "producer", lambda: send_attrs(keys)) as span:
            rows = self._rows(ENQUEUE_MANY, (Jsonb(_traced(items, self.app.telemetry)),), conn)
            sent(span, rows)
        return [
            SyncTaskRef(row["task_id"], bool(row["created"]), self.app, items[i].task.result_type)
            for i, row in enumerate(rows)
        ]

    def send(self, target: Any, topic: str, payload: Any, *, conn: psycopg.Connection[Any] | None = None) -> SendResult:
        """Sends a message to a task's mailbox; see ``App.send``."""
        return _sent(self._rows(SEND, _send_args(target, topic, payload, self.app), conn))

    def cancel(self, task_id: uuid.UUID | str) -> CancelOutcome:
        return cast("CancelOutcome", first(self._rows(CANCEL, (_uuid(task_id),))[0]))

    def reconcile_schedules(self) -> list[Reconciled]:
        """See ``App.reconcile_schedules``."""
        listed = items(self.app.owner, self.app.schedules, self.app.codec)
        return reconciled(self._rows(RECONCILE_SCHEDULES, (self.app.owner, Jsonb(listed))))

    def info(self, task_id: uuid.UUID | str) -> TaskInfo | None:
        rows = self._rows(TASK, (_uuid(task_id),))
        return TaskInfo.from_row(rows[0]) if rows else None

    def result(self, task_id: uuid.UUID | str, *, timeout: float | None = None, result_type: Any = Any) -> Any:
        deadline = _deadline(timeout)
        pause = 0.05
        while True:
            info = self.info(task_id)
            if info is None:
                raise RipresaError(f"no task {task_id}")
            finished, value = outcome(info, result_type, self.app.codec)
            if finished:
                return value
            if deadline is not None and time.monotonic() >= deadline:
                raise ResultTimeout(f"task {task_id} is still {info.state} after {timeout} s")
            time.sleep(pause if deadline is None else max(0.0, min(pause, deadline - time.monotonic())))
            pause = min(pause * 1.5, 1.0)

    def close(self) -> None:
        _open_sync.discard(self)
        pool, self._pool = self._pool, None
        if pool is not None:
            pool.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


# The synchronous facades whose pools are open, closed at interpreter exit (Python round 16, item 4).
# A script that enqueues through ``task.sync.enqueue`` and exits without closing ``app.sync`` left
# its pool to psycopg_pool's ``__del__`` at shutdown, which joins each of the pool's threads for 5 s
# once they can no longer run: 20 s and four "couldn't stop thread" warnings. ``atexit`` runs while
# the pool's (daemon) threads still run, so the close takes milliseconds.
_open_sync: weakref.WeakSet[SyncApp] = weakref.WeakSet()


def _close_at_exit() -> None:
    for facade in list(_open_sync):
        with contextlib.suppress(Exception):
            facade.close()


atexit.register(_close_at_exit)


# Why an App takes only its own handles, items and references (PY13-B1): what it stores is sealed
# with its encryption, or left plain without one, and a task reads with its own App's.
_OWN = "each App stores its values under its own encryption policy"


def _own_task(app: App, task: object) -> None:
    """``App.enqueue``'s ``task``: a handle of this App's, refused before ``Task.item`` seals anything."""
    if not isinstance(task, Task):
        raise ValueProfileError("task", "must be a task handle (@app.task)")
    if task.app is not app:
        raise ValueProfileError("task", f"belongs to another App: enqueue it with the App that registered it ({_OWN})")


def _maker(made: object) -> App | None:
    """The App a task handle, a task reference or a ``Child`` belongs to; None for anything else."""
    if isinstance(made, (Task, TaskRef, SyncTaskRef, Child)):
        return made.app
    return None


def _send_args(target: Any, topic: str, payload: Any, app: App) -> tuple[Any, ...]:
    """The producer's send's target, topic and payload, checked as the engine would (E06 rule 2). A
    task reference or a ``Child`` belongs to the App that made it, whose encryption its task reads
    messages with: another App's is refused (PY13-B1). A task id names no App."""
    owner = _maker(target)
    if owner is not None and owner is not app:
        raise ValueProfileError("target", f"belongs to another App: send to it with the App that made it ({_OWN})")
    to = target_json(target)
    check_text("topic", topic, 255)
    return (Jsonb(to), topic, Jsonb(message_json("payload", payload, app.codec)))


def _sent(rows: list[dict[str, Any]]) -> SendResult:
    row = rows[0] if rows else {}
    task_id = row.get("task_id")
    return SendResult(task_id if isinstance(task_id, uuid.UUID) else None, row.get("status", "not_found"))


def _found_ended(conn: psycopg.Connection[Any] | psycopg.AsyncConnection[Any]) -> bool:
    """Whether the server has ended this idle pooled connection already, found without a round trip
    (the stale-connection decision, round 8). A session the server ends while it is idle
    (``pg_terminate_backend``, ``idle_session_timeout``, a shutdown) sends its last error and closes
    the socket, and nothing else arrives unasked on a connection that doesn't LISTEN: so a readable
    socket is read, without waiting, and the connection is ended if that read finds it closed or
    broken, or something still waits to be read. A connection a call is sent on and that fails then
    isn't found here: that call's outcome may be unknown, and its error goes to the caller."""
    if conn.closed or conn.broken:
        return True
    pgconn = conn.pgconn
    try:
        for _ in range(3):
            if not _readable(pgconn.socket):
                return False
            pgconn.consume_input()  # what the server sent unasked; raises once the socket is closed
            if conn.broken:
                return True
    except (psycopg.Error, OSError, ValueError):
        return True
    return True


def _readable(fd: int) -> bool:
    """Whether ``fd`` has something to read, its end of stream included, without waiting."""
    if hasattr(select, "poll"):
        poller = select.poll()
        poller.register(fd, select.POLLIN | select.POLLPRI)
        return bool(poller.poll(0))
    readable, _, _ = select.select([fd], [], [], 0)
    return bool(readable)


def _check_batch(items: Sequence[object], app: App) -> None:
    """``enqueue_many``'s items: 1 to 1,000 of what ``Task.item`` makes (PY-3: the SDK's error), each
    made by one of ``app``'s tasks, with its encryption (PY13-B1): all checked before any database
    call, so a batch holding another App's item writes nothing."""
    if isinstance(items, (str, bytes)) or not isinstance(items, Sequence):  # pyright: ignore[reportUnnecessaryIsInstance]
        raise ValueProfileError("items", "must be a list of the items Task.item makes")
    if len(items) > MAX_BATCH:
        raise ValueProfileError("items", f"at most {MAX_BATCH} per enqueue_many, got {len(items)}")
    for i, item in enumerate(items):
        if not isinstance(item, EnqueueItem):
            raise ValueProfileError(f"items[{i}]", "must be an item Task.item made")
        if item.app is None:  # built by hand: no App sealed its payload
            raise ValueProfileError(f"items[{i}]", "must be an item Task.item made")
        if item.app is not app or item.task.app is not app:  # pyright: ignore[reportUnknownMemberType]
            raise ValueProfileError(
                f"items[{i}]", f"belongs to another App: enqueue it with the App whose task made it ({_OWN})"
            )


def _keys(items: Sequence[EnqueueItem[Any]]) -> list[tuple[str, str, int]]:
    """Each item's queue, task and handler version: what its ``send`` span says of the batch."""
    return [(item.queue, item.task.name, cast("int", item.options.get("handler_version", item.task.version))) for item in items]  # fmt: skip


def _traced(items: Sequence[EnqueueItem[Any]], telemetry: Telemetry) -> list[dict[str, Any]]:
    """The batch as ``enqueue_many`` takes it, each item's headers carrying the current trace context
    (the batch's ``send`` span), unless the caller set its own (``Telemetry.inject``)."""
    if telemetry.tracer is None:
        return [item.to_json() for item in items]
    out: list[dict[str, Any]] = []
    for item in items:
        body: dict[str, Any] = dict(item.to_json())
        given = cast("Mapping[str, str] | None", item.options.get("headers"))
        headers = telemetry.inject(given, item.queue, item.task.name)
        if headers:
            body["options"] = {**item.options, "headers": headers}
        out.append(body)
    return out


def _uuid(value: uuid.UUID | str) -> uuid.UUID:
    """A task id: a ``uuid.UUID`` or its text; ``ValueProfileError`` otherwise (PY-3)."""
    return task_uuid("task_id", value)


def _deadline(timeout: float | None) -> float | None:
    """When ``result`` stops waiting: ``timeout`` real seconds from now (whatever the app's clock), a
    finite number, 0 or more, at most 100 years; checked before it is converted, so a huge one is
    refused naming it (PY12-S2)."""
    if timeout is None:
        return None
    return time.monotonic() + check_seconds("timeout", timeout)


__all__ = ["App", "SyncApp"]
