"""The worker: claims tasks, runs handlers, keeps leases (core contract, section 6).

Connection use is bounded and fixed: one pool of ``pool_size`` connections (default
``min(concurrency, 4) + 1``) on the event loop for claims, ticks, checkpoints and transitions, plus
one dedicated connection in the renewal thread, and with wake-ups on (the default) one listener
session (``_listener``). Transactional steps (``ctx.transaction``) run on pools of their own,
opened with the worker and empty until a step needs a connection: up to ``concurrency``
connections for async handlers, up to ``threads`` for sync ones. Nothing else opens connections.
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import functools
import logging
import os
import random
import signal
import socket
import threading
import time
import uuid
from collections.abc import Callable, Coroutine, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import timedelta
from typing import TYPE_CHECKING, Any, ParamSpec, TypeVar

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool, ConnectionPool, PoolTimeout

from . import _faults
from ._clock import pool_check, pool_check_sync
from ._codec import debug_values as codec_debug
from ._codec import decode
from ._conn import SDK_NAME, SDK_VERSION, SESSION_SETTINGS, Limits, check_session, connect_kwargs, log
from ._context import Context, SyncContext
from ._dberrors import answerless, call_async, unanswered
from ._errors import (
    UNKNOWN_TASK,
    VALUE_PROFILE,
    Cancelled,
    CodecError,
    ContinuedAsNew,
    ControlFlow,
    LeaseLost,
    NonRetryable,
    NotATestInstall,
    ProtocolMismatch,
    Quarantined,
    RipresaError,
    StepError,
    Suspended,
    ValueProfileError,
    WorkerStopping,
)
from ._failure import describe, minimal_error
from ._health import Health
from ._health import serve as serve_health
from ._hello import greet
from ._hold import hold
from ._lease import EXIT_STUCK_HANDLER, Keeper, Lease, StuckHandler
from ._listener import Listener
from ._migrate import check_protocol
from ._otel import WORKER_ID, Telemetry, task_attrs, timing
from ._profile import MAX_BATCH, check_int, check_name, check_seconds, lease_ms
from ._run import Returned, Run
from ._schedules import items as schedule_items
from ._schedules import log_reconciled, reconciled
from ._sql import (
    ACKNOWLEDGE_CANCEL,
    CLAIM,
    COMPLETE,
    ENDS_ATTEMPT,
    FAIL,
    HEARTBEAT_WORKER,
    PROTOCOL_RANGE,
    PUT_CHECKPOINT,
    QUARANTINE,
    RECONCILE_SCHEDULES,
    REGISTER_WORKER,
    RELEASE,
    TICK,
    ClaimedTask,
    first,
)  # fmt: skip
from ._task import Task
from ._test_install import require_test_install
from ._transaction import EngineDatabase, engine_database
from ._waits import profile_problem
from ._work import CountingExecutor, begin, task_factory
from .testing import Boundary, BoundaryInfo, BoundarySignal

# Named fault points on the pool's engine calls (``_faults.py``): before the call is sent, and after
# it answered, before the SDK reads the answer.
_FAULT_BEFORE: dict[str, str] = {PUT_CHECKPOINT: "checkpoint.before_write", COMPLETE: "complete.before_send"}
_FAULT_AFTER: dict[str, str] = {PUT_CHECKPOINT: "checkpoint.committed_unanswered", CLAIM: "claim.sent"}


def _fault_at(points: dict[str, str], sql: object) -> str | None:
    return points.get(sql) if isinstance(sql, str) else None


if TYPE_CHECKING:
    from ._app import App

wlog = log.getChild("worker")
SETTLED = "its handler has settled"
_ALL = "*"  # every queue, as one shard, while the engine's shards aren't known
_RETRYABLE_DB = (psycopg.OperationalError, PoolTimeout)
_DUE_NOW_FLOOR_S = 0.01  # the maintenance loop's pause between ticks while tick reports something due now
# The claims' interval within the arm delay, jittered 0.8 to 1.2 like the poll interval: a task enqueued
# then waits at most 12 ms plus a claim's round trip, inside E07's 20 ms p99 (S5b, measured in
# docs/performance/envelope-draft.md).
_ARM_POLL_S = 0.01
P = ParamSpec("P")
T = TypeVar("T")


@dataclass
class _Slot:
    claimed: ClaimedTask
    lease: Lease
    runner: asyncio.Future[None] | None = None
    handler: asyncio.Future[Any] | None = None
    job: asyncio.Future[Any] | None = None  # a sync handler's, once it is handed to the executor
    warned: bool = False


@dataclass
class _Claimed:
    """What a round of claims took: its slots, not started yet, whether a claimed row said ``more``,
    the queues whose claim answered (those the round got to), and those whose claim gave up (the row
    without a task) or took a task."""

    slots: list[_Slot] = field(default_factory=list[_Slot])
    more: bool = False
    answered: set[str] = field(default_factory=set[str])
    gave_up: set[str] = field(default_factory=set[str])
    took: set[str] = field(default_factory=set[str])
    # A later queue's claim that failed once the round held tasks: they're dispatched all the same,
    # and the failure then takes the failed claim's back-off.
    failed: Exception | None = None


class Worker:
    """Runs an app's handlers. ``await worker.run()`` until SIGTERM/SIGINT or ``stop()``.

    * ``queues``: the queues to serve (default: every queue a registered task names);
    * ``concurrency``: handlers running at once; free slots are filled with one batch claim, and a
      freed slot is refilled at once;
    * ``lease``: seconds (or a timedelta) each claim holds a task; renewed every ``lease / 3``;
    * ``poll_interval``: the idle wait between claims, in seconds, each a uniformly random 0.8 to
      1.2 times it, so a fleet doesn't poll in step: with wake-ups, the safety poll that finds what
      no notification announced;
    * ``wake_ups``: listen for wake-up notifications (the default), so an idle worker claims a task
      as soon as it's enqueued; ``False`` only polls. The listener is one session of its own, on
      ``listener_dsn`` (default: the app's DSN): a direct or session-pooled connection, never through
      a transaction pooler, where LISTEN and session locks don't work;
    * ``arm_delay``: with wake-ups, how long an idle worker keeps claiming, every 10 ms or so, after
      its last task before it arms (default 0.25 s; 0 arms at once). A worker that gets its next task
      within it never arms between tasks, so the producers of a busy shard notify nobody, and a task
      enqueued meanwhile starts at one of those claims;
    * ``shutdown_grace``: how long running handlers get to finish after SIGTERM before their
      leases are released (a second signal skips it);
    * ``pool_size``: connections on the event loop; ``threads``: threads for sync handlers;
    * ``stuck_handler``: what happens when user code of an attempt is still running at the
      attempt's local lease deadline, after it was aborted. ``"exit"`` (the default) logs CRITICAL
      and ends the process at once with exit status ``EXIT_STUCK_HANDLER`` (70), so no code of an
      attempt runs once another worker can take its task over; every other attempt in the process
      ends with it. ``"warn"`` only logs, and the handler may act after another worker took over;
    * ``boundary``: the testing observer (``ripresa.testing``), awaited at fixed points of each
      attempt; for tests only, and free when absent;
    * ``health_port``: serve ``GET /livez`` and ``GET /readyz`` on this port (0: any free one, then
      ``health_address``), on ``health_host`` (default 127.0.0.1), from the start of ``run()`` to its
      end: 200 or 503 with ``health()`` as JSON. None (the default) serves nothing;
    * ``liveness_bound``: the seconds one pass of the claim loop may take outside its waits before
      the worker isn't live (default: 60, or twice the lease if longer);
    * ``tracer_provider``, ``meter_provider``: OpenTelemetry's, for this worker's spans and metrics
      (default: the app's, else the global ones), with the extra ``ripresa[otel]``.
    """

    def __init__(
        self,
        app: App,
        *,
        queues: Sequence[str] | None = None,
        concurrency: int = 10,
        lease: float | timedelta = 30.0,
        poll_interval: float = 1.0,
        arm_delay: float = 0.25,
        shutdown_grace: float = 30.0,
        pool_size: int | None = None,
        threads: int | None = None,
        worker_id: uuid.UUID | None = None,
        handle_signals: bool = True,
        checkpoint_page: int = 500,
        stuck_handler: StuckHandler = "exit",
        debug_values: bool = False,
        wake_ups: bool = True,
        listener_dsn: str | None = None,
        boundary: Boundary | None = None,
        health_port: int | None = None,
        health_host: str = "127.0.0.1",
        liveness_bound: float | None = None,
        reconcile_schedules: bool = True,
        tracer_provider: Any = None,
        meter_provider: Any = None,
    ) -> None:
        self.app = app
        given = app._providers  # pyright: ignore[reportPrivateUsage]
        self.telemetry = (
            app.telemetry
            if tracer_provider is None and meter_provider is None
            else Telemetry(tracer_provider or given[0], meter_provider or given[1])
        )
        self.codec = app.codec  # every attempt's values sealed and opened with the app's encryption
        if not isinstance(reconcile_schedules, bool):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise ValueProfileError("reconcile_schedules", "must be True or False")
        self.reconcile_schedules = reconcile_schedules
        if boundary is not None and not callable(boundary):
            raise ValueProfileError("boundary", "must be a function: boundary(point, info, signal)")
        self.boundary = boundary
        names = list(queues) if queues else sorted({task.queue for task in app.task_versions.values()}) or ["default"]
        self.queues = [check_name("queue", q) for q in names]
        # The engine takes at most 1,000 leases per renew and 1,000 tasks per claim.
        self.concurrency = check_int("concurrency", concurrency, 1, MAX_BATCH)
        self.lease_ms = lease_ms("lease", lease)
        # Numbers are checked before they're converted (PY12-S2): a huge one is refused, naming it.
        self.poll_interval = max(0.01, check_seconds("poll_interval", poll_interval, positive=True))
        self.shutdown_grace = check_seconds("shutdown_grace", shutdown_grace)
        # The arm delay (S5b): after its last task an idle worker claims every _ARM_POLL_S (jittered)
        # before it arms. Those claims are its cost; a task enqueued meanwhile waits for the next one.
        self.arm_delay = check_seconds("arm_delay", arm_delay)
        self._arm_poll = _ARM_POLL_S
        self._worked_at: float | None = None  # monotonic: the last claim that took a task, or a task's end
        self.pool_size = (
            min(self.concurrency, 4) + 1 if pool_size is None else check_int("pool_size", pool_size, 1, MAX_BATCH)
        )
        self.threads = self.concurrency if threads is None else check_int("threads", threads, 1, MAX_BATCH)
        self.worker_id = worker_id or uuid.uuid4()
        self.handle_signals = handle_signals
        self.checkpoint_page = check_int("checkpoint_page", checkpoint_page, 1, MAX_BATCH)
        policy: object = stuck_handler
        if policy not in ("exit", "warn"):
            raise ValueProfileError("stuck_handler", "must be 'exit' or 'warn'")
        self.stuck_handler: StuckHandler = stuck_handler
        self.debug_values = debug_values
        self.wake_ups = bool(wake_ups)
        self.listener_dsn = listener_dsn or app.dsn
        self._listener: Listener | None = None
        self._kwargs = connect_kwargs(app.dsn, Limits.for_lease(self.lease_ms), "ripresa-worker")
        # The app's clock (``_clock.py``): the engine's now() only. Leases, renewals and every cadence of
        # the worker are real monotonic time (Python round 18).
        self._clock = app.clock
        # Set by ``ripresa.testing.worker`` only, before ``run()``: user code past a limit is reported
        # to the test (``testing.StuckHandler``) instead of ending the process.
        self.on_stuck: Callable[[str], None] | None = None
        # Every registered version: one worker serves several versions of a task name (E11).
        self._caps = [{"task": t.name, "version": t.version} for t in app.task_versions.values()]
        if not 1 <= len(self._caps) <= MAX_BATCH:
            raise ValueProfileError(
                "capabilities", f"a worker runs 1 to {MAX_BATCH} tasks, this app has {len(self._caps)}"
            )
        self._running: dict[uuid.UUID, _Slot] = {}
        self._stopping = False
        self._forced = False
        # The refusal that stopped the worker: a protocol (RP002), or a virtual clock's test install (PY16-B2).
        self._refusal: ProtocolMismatch | NotATestInstall | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._wake: asyncio.Event | None = None
        self._force: asyncio.Event | None = None
        self._pool: AsyncConnectionPool[psycopg.AsyncConnection[Any]] | None = None
        self._keeper: Keeper | None = None
        self._executor: ThreadPoolExecutor | None = None
        self._last_tick = 0.0
        # Transactional steps (ctx.transaction): their own connections, in pools run() opens.
        self._tx_pool: AsyncConnectionPool[psycopg.AsyncConnection[Any]] | None = None
        self._tx_sync_pool: ConnectionPool[psycopg.Connection[Any]] | None = None
        self._engine_db: EngineDatabase | None = None
        # health(): what it reads (Python round 12, item 9).
        self.health_port = None if health_port is None else check_int("health_port", health_port, 0, 65_535)
        self.health_host = health_host
        bound = None if liveness_bound is None else check_seconds("liveness_bound", liveness_bound, positive=True)
        self.liveness_bound = bound if bound is not None else max(60.0, 2 * self.lease_ms / 1000)
        self.health_address: tuple[str, int] | None = None  # where the endpoint listens, once run() started it
        self._phase = "new"  # then starting, running, stopped
        self._registered = False
        self._answered: float | None = None  # monotonic: when the pool last answered a statement
        self._claim_since: float | None = None  # monotonic: the claim loop's stretch outside a wait began; None in one
        self._ticker: asyncio.Task[None] | None = None

    # -- public --------------------------------------------------------------------------------

    def run_sync(self) -> None:
        """Runs the worker on a new event loop until it stops."""
        asyncio.run(self.run())

    def stop(self) -> None:
        """Requests a graceful stop; a second call skips the grace period. Thread-safe."""
        loop = self._loop
        if loop is not None:
            try:
                loop.call_soon_threadsafe(self._request_stop)
            except RuntimeError:
                pass

    async def run(self) -> None:
        """Runs the worker until SIGTERM/SIGINT or ``stop()``. With ``health_port``, the health
        endpoint answers from the start, while the pool connects, to the end of the shutdown."""
        self._loop = asyncio.get_running_loop()
        self._phase = "starting"
        server: asyncio.Server | None = None
        self._clock.attach(self)  # a VirtualClock asks it before it moves (held_attempts)
        named = WORKER_ID.set(str(self.worker_id))  # its records' ripresa_worker_id, its tasks' too (2.7)
        self.telemetry.worker_started(self.concurrency, lambda: self.health().ready, str(self.worker_id))
        try:
            if self.health_port is not None:
                server = await serve_health(self.health_host, self.health_port, self.health, str(self.worker_id))
                host, port = server.sockets[0].getsockname()[:2]
                self.health_address = (str(host), int(port))
                wlog.info("health endpoint listening on http://%s:%d (GET /livez, GET /readyz)", host, port)
            await self._run()
        finally:
            self._phase = "stopped"
            self._clock.detach(self)
            if server is not None:
                server.close()
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(server.wait_closed(), 1.0)
            WORKER_ID.reset(named)

    def health(self) -> Health:
        """Whether the worker is live and whether it's ready, with the reasons (``Health``). Cheap
        and thread-safe: it reads the worker's state and asks the database nothing."""
        now = time.monotonic()
        live: list[str] = []
        ready: list[str] = []
        if self._phase == "new":
            live.append("the worker isn't running: run() hasn't started")
        elif self._phase == "stopped":
            live.append("the worker has stopped")
        elif self._phase == "running" and not self._stopping:
            ticker = self._ticker
            if ticker is not None and ticker.done():
                live.append("the tick loop has ended")
            if self._keeper is not None and not self._keeper.alive():
                live.append("lease renewal's threads have ended")
            since = self._claim_since
            if since is not None and now - since > self.liveness_bound:
                live.append(
                    f"the claim loop has been in one pass for {now - since:.1f} s, past its bound of"
                    f" {self.liveness_bound:g} s"
                )
        if not self._registered:
            ready.append("not registered yet")
        if self._stopping:
            running = len(self._running)
            ready.append(
                f"draining: a stop was asked for, and {running} running handlers get their grace period"
                if running and not self._forced
                else "stopping"
            )
        answered, recent = self._answered, max(5.0, self.lease_ms / 3000)
        if answered is None:
            ready.append("the pool hasn't answered yet")
        elif now - answered > recent:
            ready.append(f"the pool hasn't answered for {now - answered:.1f} s")
        problem = self._keeper.problem() if self._keeper is not None else None
        if problem is not None:
            ready.append(problem)
        return Health(not live, not live and not ready, tuple(live), tuple(live + ready))

    async def _run(self) -> None:
        # The stop events first: a stop() after a start that fails below finds them (PY16-S1).
        self._wake, self._force = asyncio.Event(), asyncio.Event()
        # A virtual clock against a database that isn't a test install raises here, before the pool,
        # the keeper, the listener or any claim (PY15-B1), asked at every start (PY16-B2).
        await require_test_install(self.app)
        loop = asyncio.get_running_loop()
        self._executor = ThreadPoolExecutor(self.threads, thread_name_prefix="ripresa-handler")
        kwargs = {"autocommit": True, **self._kwargs}
        self._pool = AsyncConnectionPool(
            self.app.dsn,
            kwargs=kwargs,
            min_size=1,
            max_size=self.pool_size,
            open=False,
            timeout=10.0,
            name="ripresa-worker",
            check=pool_check(self._clock),
        )
        await self._pool.open(wait=True, timeout=30.0)
        signals: list[signal.Signals] = []
        ticker: asyncio.Task[None] | None = None
        # Work a handler starts and doesn't await is user code of its attempt too.
        previous_factory = loop.get_task_factory()
        previous_executor: object = getattr(loop, "_default_executor", None)  # restored when the worker stops
        default_executor = CountingExecutor(thread_name_prefix="ripresa-default")
        loop.set_task_factory(task_factory(previous_factory))
        loop.set_default_executor(default_executor)
        previous_signals: dict[signal.Signals, Any] = {}
        try:
            check_protocol((await self.fetch(PROTOCOL_RANGE, ()))[0])
            # What the sessions run with, whatever dropped the startup options (a transaction
            # pooler): READ COMMITTED and timeouts within a third of the lease, or no start.
            check_session(
                (await self.fetch(SESSION_SETTINGS, ()))[0],
                Limits.for_lease(self.lease_ms),
                self.lease_ms // 3,
                "worker",
            )
            info = {"queues": self.queues, "capabilities": self._caps, "sdk": f"{SDK_NAME}/{SDK_VERSION}",
                    "host": socket.gethostname(), "pid": os.getpid()}  # fmt: skip
            await self.fetch(REGISTER_WORKER, (self.worker_id, Jsonb(info)))
            self._registered = True
            if self.reconcile_schedules and self.app.owner is not None:
                await self._reconcile(self.app.owner)
            self._keeper = Keeper(
                self.app.dsn, self._kwargs, self.worker_id, self.lease_ms, self._abort_threadsafe, self.stuck_handler,
                on_refused=lambda exc: self.refused(exc, "the renewal connection"), clock=self._clock,
                on_stuck=self.on_stuck,
            )  # fmt: skip
            self._keeper.start()
            if self.handle_signals and threading.current_thread() is threading.main_thread():
                for sig in (signal.SIGTERM, signal.SIGINT):
                    try:
                        previous_signals[sig] = getattr(loop, "_signal_handlers", {}).get(sig)
                        loop.add_signal_handler(sig, self._request_stop)
                        signals.append(sig)
                    except (NotImplementedError, RuntimeError):
                        pass
            wlog.info(
                "worker %s started: queues=%s concurrency=%d lease=%.1fs connections=%d+1%s stuck_handler=%s",
                self.worker_id, ",".join(self.queues), self.concurrency, self.lease_ms / 1000, self.pool_size,
                "+1" if self.wake_ups else "", self.stuck_handler,
            )  # fmt: skip
            await self._open_transaction_pools()
            ticker = self._ticker = asyncio.ensure_future(self._tick_loop())
            if self.boundary is not None:
                await self._ready(self.boundary)
            self._phase, self._claim_since = "running", time.monotonic()
            await self._claim_loop()
        finally:
            await self._shutdown(ticker)
            for sig in signals:
                loop.remove_signal_handler(sig)
                _restore_signal(loop, sig, previous_signals.get(sig))
            loop.set_task_factory(previous_factory)
            if getattr(loop, "_default_executor", None) is default_executor:
                with contextlib.suppress(AttributeError):
                    setattr(loop, "_default_executor", previous_executor)  # noqa: B010 - asyncio has no other way back
                default_executor.shutdown(wait=False)
        if self._refusal is not None:
            raise self._refusal  # a refusal on another connection than the pool's stopped it: run() says so

    # -- database ------------------------------------------------------------------------------

    def _describe(self, exc: BaseException) -> str:
        """An error for the logs: type and bounded message; a database error's primary message and
        SQLSTATE only, unless ``debug_values``."""
        return describe(exc, debug=self.debug_values)

    async def _greet(self, conn: Any) -> None:
        """``hello`` first on each of the worker's connections, a replacement's included (PYA-B1). A
        database that refuses this SDK's protocol stops the worker, as at shutdown: no more claims."""
        try:
            await greet(conn)
        except (ProtocolMismatch, NotATestInstall) as exc:
            self.refused(exc, "the worker's pool")
            raise

    def refused(self, exc: ProtocolMismatch | NotATestInstall, where: str) -> None:
        """Internal: the database refused this SDK's protocol (``RP002``), or a virtual clock found it isn't a
        test install (``NotATestInstall``, PY16-B2), on ``where``, a connection of the worker's own:
        its pool's, the listener's, the renewal connection or a transaction pool's.
        Whichever it was, the worker stops as at shutdown (PYA-B1; PY11-B2), and ``run()`` raises it.
        Thread-safe: the keeper's thread and sync handlers' steps call it too."""
        loop = self._loop
        if loop is None:
            return
        try:
            here = asyncio.get_running_loop() is loop
        except RuntimeError:
            here = False
        if here:
            self._stop_refused(exc, where)
            return
        with contextlib.suppress(RuntimeError):  # the loop is closed: the worker has stopped
            loop.call_soon_threadsafe(self._stop_refused, exc, where)

    def _stop_refused(self, exc: ProtocolMismatch | NotATestInstall, where: str) -> None:
        if self._refusal is None:
            self._refusal = exc
        if self._wake is not None and not self._stopping:
            wlog.error("%s; the worker stops (%s)", exc, where)
            self._request_stop()

    async def _reconcile(self, owner: str) -> None:
        """The app's schedules as its code declares them made the owner's set, before the first
        claim (core contract, "Schedules (E10)"; ``ripresa._schedules``). A definition the engine
        refuses stops the worker: the code declares something the database can't hold."""
        listed = schedule_items(owner, self.app.schedules, self.codec)
        log_reconciled(owner, reconciled(await self.fetch(RECONCILE_SCHEDULES, (owner, Jsonb(listed)))))

    async def _ready(self, observer: Boundary) -> None:
        """The testing observer's ``worker_ready``: registered, before the first claim. Its signal
        aborts once the worker is stopping; what it raises is logged."""
        signal = BoundarySignal(lambda: "stopping" if self._stopping else None)
        raised = await hold(observer, "worker_ready", BoundaryInfo(), signal)
        if raised is not None:
            wlog.warning("the testing observer raised at worker_ready (%s)", self._describe(raised))

    async def _listen(self, lst: Listener) -> bool:
        """Step 1, ``lst.connect()``: a database that refuses this SDK's protocol on the listener's
        session stops the worker, as on any other connection of its own (PY11-B2)."""
        try:
            return await lst.connect()
        except (ProtocolMismatch, NotATestInstall) as exc:
            self.refused(exc, "the listener's connection")
            raise

    async def fetch(
        self, sql: Any, params: tuple[Any, ...], retries: int = 3, *, lease: Lease | None = None
    ) -> list[dict[str, Any]]:
        """Internal: runs one statement on the pool. Connection failures are logged and retried, which is
        safe for every lease-owned call: they are fenced, and a repeated checkpoint returns
        ``exists``. Claims pass ``retries=0``. A lease-owned call passes its attempt's ``lease``:
        its retries are that attempt's events, logged through ``Lease.log``, so the application's
        log handlers run for them as the attempt's user code (review 6, R6-2)."""
        return (await self._fetch_measured(sql, params, retries, lease))[0]

    async def _fetch_measured(
        self, sql: Any, params: tuple[Any, ...], retries: int, lease: Lease | None = None
    ) -> tuple[list[dict[str, Any]], float]:
        """``_fetch_timed``, timed into ``ripresa.client.operation.duration``, its retries included."""
        with timing(self.telemetry, sql):
            return await self._fetch_timed(sql, params, retries, lease)

    async def _fetch_timed(
        self, sql: Any, params: tuple[Any, ...], retries: int, lease: Lease | None = None
    ) -> tuple[list[dict[str, Any]], float]:
        """Also returns the monotonic time just before the statement was sent: nothing can run
        between that moment and the send, so a lease measured from it is never overestimated. A
        call one of whose tries failed without an answer has no answer, whatever error a later try
        ends with: that try may have done what it was asked (``unanswered``; review 8, N1)."""
        assert self._pool is not None
        pool = self._pool
        attempt = 0
        lost: BaseException | None = None  # a try that failed without an answer

        async def once() -> tuple[list[dict[str, Any]], float]:
            async with pool.connection() as conn:
                await self._greet(conn)
                if _faults.ARMED is not None and (point := _fault_at(_FAULT_BEFORE, sql)) is not None:
                    await _faults.fire(point)
                cur = conn.cursor(row_factory=dict_row)
                if lease is not None and sql in ENDS_ATTEMPT:
                    lease.reporting = True  # its answer decides from now on, not a renewal's (Keeper._apply)
                sent = time.monotonic()
                await cur.execute(sql, params)
                rows = await cur.fetchall()
                self._answered = time.monotonic()  # health(): the pool answered
                if _faults.ARMED is not None and (point := _fault_at(_FAULT_AFTER, sql)) is not None:
                    await _faults.fire(point)
                return rows, sent

        while True:
            try:
                # Invalid input raises ValueProfileError; a serialization failure or a deadlock
                # rolled the call back, and it runs again.
                return await call_async(once)
            except _RETRYABLE_DB as exc:
                if attempt >= retries:
                    if lost is not None:
                        unanswered(exc, lost)
                    raise
                if lost is None and answerless(exc):
                    lost = exc
                attempt += 1
                why = self._describe(exc)
                if lease is None:
                    wlog.warning("database call failed (%s); reconnecting, retry %d of %d", why, attempt, retries)
                else:
                    lease.log(
                        logging.WARNING, "task %s: database call failed (%s); reconnecting, retry %d of %d",
                        lease.task_id, why, attempt, retries,
                    )  # fmt: skip
                await asyncio.sleep(0.2 * attempt)
            except Exception as exc:  # not retried here (the value profile's, or another SQLSTATE)
                if lost is not None:
                    unanswered(exc, lost)
                raise

    # -- claiming ------------------------------------------------------------------------------

    async def _open_transaction_pools(self) -> None:
        """Opens the pools transactional steps without a connection of their own run on, before the
        first claim. A pool's own tasks (async) or threads (sync) add connections and replace lost
        and expired ones for as long as it is open, so they belong to the worker: opened inside an
        attempt, they would be pieces of it, aborted when it ends (review 6, R6-1). The shutdown
        closes both. Neither connects before a step asks it for a connection."""
        kwargs = {"autocommit": True, **self._kwargs}
        if any(task.is_async for task in self.app.task_versions.values()):
            pool: AsyncConnectionPool[psycopg.AsyncConnection[Any]] = AsyncConnectionPool(
                self.app.dsn, kwargs=kwargs, min_size=0, max_size=self.concurrency, open=False, timeout=10.0,
                name="ripresa-transactions", check=pool_check(self._clock),
            )  # fmt: skip
            await pool.open()
            self._tx_pool = pool
        if any(not task.is_async for task in self.app.task_versions.values()):
            sync_pool: ConnectionPool[psycopg.Connection[Any]] = ConnectionPool(
                self.app.dsn, kwargs=kwargs, min_size=0, max_size=self.threads, open=False, timeout=10.0,
                name="ripresa-transactions-sync", check=pool_check_sync(self._clock),
            )  # fmt: skip
            sync_pool.open()  # starts its threads; nothing to wait for with no connection to make
            self._tx_sync_pool = sync_pool

    async def transaction_pool(self) -> AsyncConnectionPool[psycopg.AsyncConnection[Any]]:
        """Internal: the connections async transactional steps run on (``ctx.transaction`` without its own
        connection): to the engine's database, with the worker's timeouts, one per handler at most."""
        if self._tx_pool is None:
            raise RipresaError("ctx.transaction: the worker's transaction pools open when it runs")
        return self._tx_pool

    def sync_transaction_pool(self) -> ConnectionPool[psycopg.Connection[Any]]:
        """Internal: the connections sync handlers' transactional steps run on, in their threads."""
        if self._tx_sync_pool is None:
            raise RipresaError("ctx.transaction: the worker's transaction pools open when it runs")
        return self._tx_sync_pool

    async def engine_database(self) -> EngineDatabase:
        """Internal: the engine's database, as ``ripresa_v1.engine_database()`` names it, read once."""
        if self._engine_db is None:
            self._engine_db = await engine_database(self.fetch)
        return self._engine_db

    async def _claim_loop(self) -> None:
        if self.wake_ups:
            lst = self._listener = Listener(
                self.listener_dsn, [{"queue": q, "capabilities": self._caps} for q in self.queues], self.fetch,
                self.worker_id, self._clock,
            )  # fmt: skip
            await self._wake_loop(lst)
        else:
            await self._poll_loop()

    async def _poll_loop(self) -> None:
        """Claims, and when nothing is left, ticks and waits for a freed slot, the next due time or
        the poll interval (poll-only mode: core contract, "Notifications (E07)")."""
        assert self._wake is not None
        start, backoff, again = 0, 0.0, 0.0
        while not self._stopping:
            free = self.concurrency - len(self._running)
            if free <= 0:
                await self._wait(None)
                continue
            self._wake.clear()
            try:
                got = await self._claim(free, self._rotated(start))
            except ProtocolMismatch:
                raise  # a claimed row this SDK refuses: the worker stops (_refuse)
            except Exception as exc:  # noqa: BLE001 - logged, then retried with backoff
                backoff = await self._claim_failed(exc, backoff)
                continue
            self._start(got.slots)
            if got.failed is not None:
                backoff = await self._claim_failed(got.failed, backoff)  # after the tasks it held started
                continue
            backoff = 0.0
            start = (start + 1) % len(self.queues)
            filled = len(got.slots) >= free or got.more  # every slot taken, or a real task row's more
            if got.gave_up:
                # A claim stopped at its bound of heads it couldn't take (locked, or parked by flow
                # control): work may be waiting behind them. Every queue counts as one shard here
                # (section 7, Claims): claim again after the give-up back-off, 10 ms doubling to 1 s
                # while rounds keep giving up, or once a slot frees. The give-up row takes precedence
                # over the immediate repeat: a round that also filled every slot or said more resets
                # the delay, and still waits 10 ms.
                again = 0.01 if filled else min(max(0.01, again * 2), 1.0)
                await self._wait(again)
                continue
            again = 0.0
            if filled:
                continue  # every slot taken, or a claim that stopped early: more may be waiting
            # Every queue gave fewer than asked, so none has more ready now: tick, then wait for a
            # freed slot, the next due time or the poll interval.
            await self._wait(await self._idle_tick())

    async def _wake_loop(self, lst: Listener) -> None:
        """The claim loop with wake-ups, docs/design/wake-arming.md section 7's steps, per shard:
        claims run on the pool, by the shard's queues; the listener's calls, in this task, one at a
        time. A shard sleeps on its key until a notification, its back-off or the safety poll (the
        poll interval, or ``tick``'s next due time if sooner) ends the wait. A freed slot, or the
        safety poll, claims everything. Without a listener (it couldn't connect, or it was lost),
        the loop polls, and connects again meanwhile (step 8). Once a stop is asked for, no new
        listener call starts (step 7, S8): the stop is checked again after every awaited call, the
        listener's or the pool's, before the next one, and ``connect`` checks it between its own."""
        assert self._wake is not None
        lst.halt = lambda: self._stopping
        if not self._stopping and await lst.resolve(self.queues) and not self._stopping:
            await self._listen(lst)  # step 1
        todo: set[str] | None = None  # the shards to claim now; None claims every one, back-offs included
        after_work: set[str] = set()  # claimed right after a 'work' answer: nothing found backs off
        # The give-up back-off, per shard (section 7, Claims; STATUS, "Section 7, both reviews of wake
        # arming round 5"): a shard whose last claim gave up waits its own delay, 10 ms doubling to 1 s
        # while its rounds keep giving up, and a give-up on another shard leaves it alone. Until its due
        # time it's left out of every "claim everything" and isn't armed; a flag of it, a freed slot or
        # the safety poll claims it early, which ends the wait without resetting its delay.
        giveup_delay: dict[str, float] = {}  # a shard's delay, while its rounds give up
        giveup_due: dict[str, float] = {}  # when a shard on its back-off is claimed again (monotonic)

        def everything() -> set[str]:
            """Claiming everything (step 1's, step 3's, the repeat, a failed claim's): every shard but
            those on their give-up back-off. One whose due time has passed is claimed again."""
            now = time.monotonic()
            for shard in [shard for shard, at in giveup_due.items() if at <= now]:
                del giveup_due[shard]
            return (set(lst.shards) or {_ALL}) - set(giveup_due)

        poll_at, start, failing = 0.0, 0, 0.0
        releasing: set[str] = set()  # flagged shards whose keys go beside the next claim (step 5)
        while not self._stopping:
            if lst.lost is not None:
                await lst.lose(lst.lost, "its connection")
            reconnect = lst.conn is None and not lst.disabled and time.monotonic() >= lst.reconnect_at
            resolved: bool = reconnect and not self._stopping and bool(lst.shards or await lst.resolve(self.queues))
            if resolved and not self._stopping and await self._listen(lst):
                todo = everything()  # step 1
            if self._stopping:
                break  # quiet before step 7 (S8): no claim and no listener call after the stop
            free = self.concurrency - len(self._running)
            if free <= 0:
                # Every slot busy: a notification meanwhile only sets its flag. The owed handovers
                # are still paid (step 6): this worker holds no key now, and a covered worker may be
                # idle beside new work. So the wait ends at a freed slot or at the debt's next try (on
                # the session, or from the pool in poll-only mode), or at the reconnect that brings a
                # session to pay it on, whichever comes first.
                if releasing:
                    await lst.release(sorted(releasing))
                    releasing = set()
                    if self._stopping:
                        break
                due = lst.debt_due()
                await self._wait(None if due is None else max(0.0, due - time.monotonic()))
                if self._stopping:
                    break  # quiet before step 7, which pays and releases: no new listener call (S8)
                await lst.pay()
                todo = None
                continue
            to_check: set[str] = set()
            every = set(lst.shards) or {_ALL}  # until step 0 answers, every queue counts as one shard
            if lst.shards and _ALL in giveup_delay:
                del giveup_delay[_ALL]  # step 0 answered: each shard has its own back-off from now on
                giveup_due.pop(_ALL, None)
            if todo is None or todo:
                claimed_shards = every if todo is None else set(todo)
                # The claimed shards' queues, from one further at each round: no queue always goes first.
                queues = [
                    q for q in self._rotated(start) if _ALL in claimed_shards or lst.shard_of(q) in claimed_shards
                ]
                start = (start + 1) % len(self.queues)
                self._wake.clear()
                beside, releasing = releasing, set[str]()
                try:
                    got = await self._claim_beside(free, queues, lst, beside)
                except ProtocolMismatch:
                    raise  # a claimed row this SDK refuses: the worker stops (_refuse)
                except Exception as exc:  # noqa: BLE001 - logged, then retried with backoff
                    failing = await self._claim_failed(exc, failing)
                    todo = everything()
                    continue
                todo = set[str]()
                if got.slots:
                    self._worked_at = time.monotonic()  # the arm delay counts from here
                    try:
                        if not self._stopping:  # at stop no new listener call starts: step 7 releases (S8)
                            await lst.release(lst.holding())  # step 3: before a task runs, every key goes
                    finally:
                        self._start(got.slots)
                # The give-up back-off: a shard's delay resets when the round got to it and had no
                # give-up row from it, filled every free slot, or returned a real task row that says
                # more (the give-up row never counts as more). Each shard that gave up then waits its
                # own delay, doubled, or 10 ms after a reset, keeping its key (no wake_arm meanwhile).
                gave: set[str] = {lst.shard_of(q) or _ALL for q in got.gave_up}
                reached: set[str] = {lst.shard_of(q) or _ALL for q in got.answered}
                filled = len(got.slots) >= free or got.more
                for shard in reached if filled else reached - gave:
                    giveup_delay.pop(shard, None)
                    giveup_due.pop(shard, None)
                now = time.monotonic()
                for shard in gave:
                    giveup_delay[shard] = min(max(0.01, giveup_delay.get(shard, 0.0) * 2), 1.0)
                    giveup_due[shard] = now + giveup_delay[shard]
                if got.failed is not None:
                    # A later queue's claim failed: the tasks the round held run, and it backs off.
                    failing = await self._claim_failed(got.failed, failing)
                    todo = everything()
                    continue
                failing = 0.0
                if filled:
                    # More may be waiting: again at once, but a shard that gave up waits for its
                    # back-off first (the give-up row takes precedence over the immediate repeat).
                    todo = everything()
                    continue
                took: set[str] = {lst.shard_of(q) or _ALL for q in got.took}
                for channel in claimed_shards - gave - took - {_ALL}:
                    if channel in after_work:
                        lst.back_off(channel, "locked")  # the claim lost the row the test found, or refused it
                    elif lst.shards[channel].key is not None:
                        to_check.add(channel)
                after_work -= claimed_shards
                if got.slots:
                    todo = everything()  # step 3: claim everything while a slot is free
                    if todo:
                        continue
            if self._stopping:
                # Section 7, step 7 (S8): the claim loop is quiet before the final release. No new
                # listener call starts once the stop is asked for, and the call in flight has been
                # awaited, within its deadline, before the shutdown pays the debts and releases.
                break
            # Nothing left to claim now. Each call below may outlast a stop asked for meanwhile (a
            # tick, the health ping, a payment, a check): the stop is checked after each (S8).
            polled = time.monotonic() >= poll_at
            if polled:
                poll_at = time.monotonic() + await self._idle_tick()
                if self._stopping:
                    break
            if lst.conn is not None:
                await lst.health()
                if self._stopping:
                    break
            await lst.pay()  # step 6: on the session, or from the pool in poll-only mode
            if self._stopping:
                break
            if lst.conn is not None and to_check:
                for channel, state in (await lst.check(sorted(to_check))).items():
                    self._wake_state(lst, channel, state, todo, after_work)
                if self._stopping:
                    break
            # The arm delay (S5b, E07's Done-when 4): within arm_delay of its last task an idle worker
            # doesn't arm its idle shards; it claims them again every _ARM_POLL_S instead, until a claim
            # takes a task or the delay is over, and then arms. Workers that get their next task within
            # it never arm between tasks, so a busy shard's producers don't notify. Only claims: step 2
            # and every other step are unchanged, and the shards that hold a key keep it.
            claim_at: float | None = None  # the arm delay's next claim (monotonic)
            if lst.conn is not None:
                idle = lst.idle(exclude=set(giveup_due))
                until = self._arm_after() if idle else None
                if until is not None:
                    claim_at = min(until, time.monotonic() + self._arm_poll * random.uniform(0.8, 1.2))
                elif idle:
                    for channel, state in (await lst.arm(idle)).items():  # step 2
                        self._wake_state(lst, channel, state, todo, after_work)
                if polled and not to_check and (claim_at is not None or not idle):
                    await lst.round_trip()
            if todo or self._stopping:
                continue
            # Step 4: wait for a flag that counts, a back-off, the safety poll or a freed slot.
            dues = [poll_at, lst.next_due(), min(giveup_due.values(), default=None), lst.owed_due(), lst.ping_due()]
            dues.append(claim_at)
            if lst.conn is None and not lst.disabled:
                dues.append(lst.reconnect_at)
            deadline = min(due for due in dues if due is not None)
            await self._wait_any(lst, max(0.0, deadline - time.monotonic()))
            if self._stopping:
                break
            # Step 5: act on what ended it. A flagged shard's key goes beside its claim (a sentinel
            # unlocks first, then hands over), and every other shard keeps its own.
            now = time.monotonic()
            for channel in lst.take_flags():
                if lst.shards[channel].key is not None:
                    releasing.add(channel)
                todo.add(channel)
            todo.update(lst.ended_back_offs(now))
            for shard in [shard for shard, at in giveup_due.items() if now >= at]:
                todo.add(shard)  # its back-off is over: claimed again, its delay kept until a round resets it
                del giveup_due[shard]
            if claim_at is not None and now >= claim_at:
                todo.update(everything())  # the arm delay's claim; once it's over, the next pass arms
            if self._wake.is_set() or now >= poll_at or _ALL in todo:
                todo = None  # a freed slot, or the safety poll: claim everything

    def _arm_after(self) -> float | None:
        """While the arm delay runs (within ``arm_delay`` of the worker's last task): when it ends,
        monotonic. None once it's over, or before the worker's first task: it arms."""
        if self._worked_at is None or self.arm_delay <= 0:
            return None
        until = self._worked_at + self.arm_delay
        return until if time.monotonic() < until else None

    async def _claim_failed(self, exc: BaseException, delay: float) -> float:
        """A claim that failed (an error, not an answer): logged, then its back-off, 0.1 s doubling to
        5 s while claims keep failing, which a claim that answers resets. Returns the delay. The
        back-off holds whatever the listener's flags say (review 10, L6): only step 5 clears its
        event, after a claim succeeds, so waiting on it here would make one failing claim a pass. A
        freed slot or a stop still ends the wait; the flags and a lost session stay for the next pass."""
        delay = min(max(0.1, delay * 2), 5.0)
        wlog.warning("claim failed: %s; retrying in %.1f s", self._describe(exc), delay)
        await self._wait(delay)
        return delay

    async def _claim_beside(self, free: int, queues: Sequence[str], lst: Listener, releasing: set[str]) -> _Claimed:
        """Step 5's claim, with the release of the flagged shards' keys sent at once beside it: the
        release on the listener, the claim on the pool, so a wake-up costs the slower round trip
        instead of both in series, and either may answer first (``WakeArmingParallel``,
        ``WakeArmingClaimFirst``). It returns once both have answered: a task the claim took starts
        only after the release (step 3), whatever the release's outcome (a failure is step 8's)."""
        if not releasing:
            return await self._claim(free, queues)
        claim = asyncio.ensure_future(self._claim(free, queues))
        try:
            await lst.release(sorted(releasing))
        finally:
            got = await claim
        return got

    @staticmethod
    def _wake_state(lst: Listener, channel: str, state: str, todo: set[str], after_work: set[str]) -> None:
        """What a ``wake_arm`` or ``wake_check`` answer means for a shard (step 2, step 5)."""
        if state == "work":
            todo.add(channel)  # claim it: the recheck
            after_work.add(channel)
        elif state == "locked":
            lst.back_off(channel, "locked")
        elif state == "retry":
            lst.back_off(channel, "retry")
        else:  # armed, covered, empty: it sleeps on its key
            lst.sleep(channel)

    async def _wait_any(self, lst: Listener, timeout: float) -> None:
        """Waits up to ``timeout`` for a freed slot (or a stop) or the listener's event. It yields to
        the event loop even when nothing waits, so no pass of the claim loop runs without letting the
        handlers, the stop request and the SDK's own tasks in; each due in ``timeout`` is one the
        loop then acts on, so a due in the past is cleared or moved, never waited on again."""
        assert self._wake is not None
        self._claim_since = None  # health(): the claim loop waits
        try:
            if self._wake.is_set() or lst.event.is_set() or timeout <= 0:
                await asyncio.sleep(0)
                return
            waits = [asyncio.ensure_future(self._wake.wait()), asyncio.ensure_future(lst.event.wait())]
            try:
                await asyncio.wait(waits, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
            finally:
                for waiting in waits:
                    waiting.cancel()
        finally:
            self._claim_since = time.monotonic()

    def _rotated(self, start: int) -> list[str]:
        """Every queue, from the ``start``-th on: no queue always goes first."""
        at = start % len(self.queues)
        return self.queues[at:] + self.queues[:at]

    def held_attempts(self) -> list[str]:
        """Internal: the attempts holding one of this worker's leases, and those whose user code still runs
        after their slot ended, named (``VirtualClock.advance`` refuses to move while there are any)."""
        slots = list(self._running.values())
        out = [f"task {s.claimed.task} {s.claimed.task_id} (epoch {s.claimed.epoch}) holds a lease" for s in slots]
        held = {s.claimed.task_id for s in slots}
        if self._keeper is not None:
            out += [
                f"task {lease.task_id} (epoch {lease.epoch}) still runs code"
                for lease in self._keeper.lingering()
                if lease.task_id not in held
            ]
        return out

    async def _claim(self, free: int, queues: Sequence[str]) -> _Claimed:
        """``_claim_round``, held back while the app's VirtualClock moves (``Clock.enter_claim``): a
        claim starts before the move or after it, never across it, and a move waits for the claims
        in flight, their leases recorded. Free on the real clock."""
        clock = self._clock
        while not clock.enter_claim():
            if self._stopping:
                return _Claimed()
            await asyncio.sleep(0.005)
        try:
            return await self._claim_round(free, queues)
        finally:
            clock.leave_claim()

    async def _claim_round(self, free: int, queues: Sequence[str]) -> _Claimed:
        """Claims up to ``free`` tasks from ``queues``, queue by queue. Each claimed task holds a slot
        and its lease is renewed from now on, but its handler starts only with ``_start``: a
        listener gives up its keys first (section 7, step 3). Stops at a claim that gave up with
        nothing taken: its one row has no task (STATUS, a claim reports work it couldn't take). A
        claim that fails raises, unless the round already holds tasks: it then ends the round, and
        is returned in ``failed`` beside them, since the tasks already taken are always dispatched
        (section 7, Claims: "a task: take it"), whatever a later queue's claim does."""
        assert self._keeper is not None
        got = _Claimed()
        for queue in queues:
            params = (self.worker_id, queue, Jsonb(self._caps), free - len(got.slots), self.lease_ms)
            try:
                rows, sent = await self._fetch_measured(CLAIM, params, retries=0)
            except Exception as exc:
                if not got.slots:
                    raise
                got.failed = exc
                break
            got.answered.add(queue)
            if any(row.get("task_id") is None for row in rows):
                got.gave_up.add(queue)
                rows = [row for row in rows if row.get("task_id") is not None]
            try:
                parsed = [ClaimedTask.from_row(row) for row in rows]
            except ProtocolMismatch as refused:
                await self._refuse(refused, got.slots, rows)
                raise
            for claimed in parsed:
                got.more = got.more or claimed.more is True
                lease = Lease(claimed.task_id, claimed.epoch, claimed.lease_token, self.lease_ms / 1000, sent)
                lease.extra.update({
                    "ripresa_queue": claimed.queue, "ripresa_task": claimed.task,
                    "ripresa_version": claimed.handler_version, "ripresa_worker_id": str(self.worker_id),
                })  # fmt: skip
                slot = _Slot(claimed, lease)
                self._running[claimed.task_id] = slot
                self._keeper.add(lease)
                got.slots.append(slot)
            if rows:
                got.took.add(queue)
            if len(got.slots) >= free or self._stopping:
                break
        return got

    async def _refuse(self, refused: ProtocolMismatch, slots: list[_Slot], rows: list[dict[str, Any]]) -> None:
        """A claimed row this SDK refuses (one without ``run``): no row of the claim starts. Each one,
        the refused ones included, is released with its own task id, epoch and token, so its attempt
        ends ``released``, as at shutdown, and isn't charged; then the worker stops (section 6, item
        20). One that can't be released keeps its lease until it expires."""
        assert self._keeper is not None
        wlog.error("claim refused: %s; the worker stops", refused)
        for slot in slots:
            if self._running.get(slot.claimed.task_id) is slot:
                del self._running[slot.claimed.task_id]
            self._keeper.finish(slot.lease)
        fences: list[tuple[Any, Any, Any]] = [slot.claimed.fence for slot in slots]
        fences += [(row.get("task_id"), row.get("epoch"), row.get("lease_token")) for row in rows]
        for task_id, epoch, token in fences:
            try:
                status = first((await self.fetch(RELEASE, (task_id, epoch, token)))[0])
            except Exception as exc:  # noqa: BLE001 - logged; its lease expires and tick recovers it
                wlog.warning("task %s: couldn't release it (%s); its lease will expire", task_id, self._describe(exc))
                continue
            if status in ("ok", "cancelled"):  # cancelled: requested meanwhile, and the attempt still ends released
                wlog.warning(
                    "task %s released: this worker refused the claim that took it (attempt %s ends released, not"
                    " charged)", task_id, epoch,
                )  # fmt: skip
            else:
                wlog.warning("task %s: release answered %s; its lease will expire", task_id, status)

    def _start(self, slots: list[_Slot]) -> None:
        """Starts the handlers of claimed slots."""
        for slot in slots:
            slot.runner = _create(slot.lease, self._execute(slot))

    async def _wait(self, timeout: float | None) -> None:
        """The claim loop's wait for a freed slot (or a stop), up to ``timeout``: a back-off, the
        poll, or no bound while every slot is busy. ``health()`` counts none of it in a pass."""
        assert self._wake is not None
        self._claim_since = None
        try:
            await asyncio.wait_for(self._wake.wait(), timeout)
        except TimeoutError:
            pass
        finally:
            self._claim_since = time.monotonic()
        self._wake.clear()

    async def _tick(self) -> float | None:
        self._last_tick = time.monotonic()
        rows = await self.fetch(TICK, (self.worker_id, 100), retries=0)
        self.telemetry.timed("tick", time.monotonic() - self._last_tick, {"ripresa.worker.id": str(self.worker_id)})
        due_in = rows[0].get("due_in") if rows else None
        return None if due_in is None else float(due_in)

    async def _idle_tick(self) -> float:
        """Ticks, and returns how long the idle loop may wait before it polls (poll-only mode) or
        makes its safety poll (with wake-ups): a uniformly random 0.8 to 1.2 times the poll
        interval, so a fleet started together doesn't poll in step (STATUS, "Jitter"), or ``tick``'s
        next due time if that is sooner."""
        interval = self.poll_interval * random.uniform(0.8, 1.2)
        try:
            due_in = await self._tick()
        except Exception as exc:  # noqa: BLE001 - logged; the next poll retries
            wlog.warning("tick failed: %s", self._describe(exc))
            return interval
        return interval if due_in is None else min(interval, max(0.01, due_in))

    async def _tick_loop(self) -> None:
        """At least one tick a second even when every slot is busy, and a heartbeat every 5 s. A
        tick whose report says something is due now (``due_in`` 0: a job stopped at its bound with
        more to do) is followed by another at once, after a floor of 10 ms, while the reports say
        so: each tick is bounded by its 100 ms, and the floor lets claims, handlers and other
        workers' ticks in between (Python round 18, item 4)."""
        beat = 0.0
        again = False
        while True:
            pause = _DUE_NOW_FLOOR_S if again else max(0.05, self._last_tick + 1.0 - time.monotonic())
            await asyncio.sleep(pause)
            try:
                if again or time.monotonic() - self._last_tick >= 0.95:
                    due_in = await self._tick()
                    again = due_in is not None and due_in <= 0.0
                if time.monotonic() - beat >= 5.0:
                    beat = time.monotonic()
                    await self.fetch(HEARTBEAT_WORKER, (self.worker_id, self._stopping), retries=0)
            except Exception as exc:  # noqa: BLE001 - logged and retried next second
                self._last_tick = time.monotonic()
                again = False
                wlog.warning("tick or heartbeat failed: %s", self._describe(exc))

    # -- running a handler ---------------------------------------------------------------------

    async def _execute(self, slot: _Slot) -> None:
        """Runs one attempt in its ``process`` span (docs/design/observability.md, 2.6): a child of the
        context in the task's ``traceparent``, a root without one or for a run after
        ``continue_as_new`` (linked to it then); ended with the attempt's outcome. The handler, and
        every durable call it makes, run in its context."""
        claimed = slot.claimed
        run = Run(self, claimed, slot.lease)
        parent, root, links = self.telemetry.attempt_parent(claimed.headers, claimed.run)

        def attributes() -> dict[str, str | bool | int | float]:
            out = task_attrs(claimed.queue, claimed.task, claimed.handler_version, claimed.task_id)
            out.update({
                "messaging.operation.type": "process",
                "messaging.operation.name": "process",
                "messaging.message.id": str(claimed.task_id),
                "ripresa.task.epoch": claimed.epoch,
                "ripresa.task.run": claimed.run,
                "ripresa.task.failures": claimed.failures,
                "ripresa.worker.id": str(self.worker_id),
            })  # fmt: skip
            return out

        name = f"process {claimed.queue}"
        tel = self.telemetry
        slots = {"ripresa.worker.id": str(self.worker_id)}
        with tel.span(name, "consumer", attributes, parent=parent, root=root, links=links) as span:
            run.span = span
            if tel.meter is not None:
                tel.slots_used.add(1, slots)
            try:
                await self._attempt(slot, run)
            finally:
                span.set("ripresa.attempt.outcome", run.outcome)
                if tel.meter is not None:
                    tel.slots_used.add(-1, slots)

    async def _attempt(self, slot: _Slot, run: Run) -> None:
        claimed, lease = slot.claimed, slot.lease
        codec_debug.set(self.debug_values)  # this task's context, and the handler's
        if self.boundary is not None:  # the testing observer: its signal also aborts once the worker stops
            run.observer = self.boundary
            run.signal = BoundarySignal(lambda: lease.state() or ("stopping" if self._stopping else None))
        task = self.app.task_versions.get((claimed.task, claimed.handler_version))  # the claimed version's handler
        loop = asyncio.get_running_loop()
        final = False  # the reported outcome ended the task: nobody can take it over
        try:
            try:
                if run.observer is not None:
                    await run.observe("after_claim")
                if task is None:
                    await self._quarantine_unknown(claimed, lease)
                    run.outcome = "quarantined"
                    run.span.failed(Quarantined("no handler for the task"), UNKNOWN_TASK)
                    return
                await run.outline()  # what ctx.patched answers from (E11), with the first page
                await run.load(0)
                self._watch_hooks(loop)
                lease.log(logging.DEBUG, "task %s (%s) started, epoch %d", claimed.task_id, claimed.task, claimed.epoch)
                returned: Returned
                if task.is_async:
                    entry = _enter_async(run, task, Context(run), claimed.payload)
                    handler: asyncio.Future[Returned] = _create(lease, entry)
                    handler.add_done_callback(run.settled)
                    slot.handler = handler
                    returned = await handler
                else:
                    sync_ctx = SyncContext(run, loop)
                    entry_sync = functools.partial(_enter_sync, run, task, sync_ctx, claimed.payload)
                    call = functools.partial(contextvars.copy_context().run, entry_sync)
                    job = loop.run_in_executor(self._executor, call)
                    slot.job = job
                    job.add_done_callback(run.settled)
                    returned = await job
                run.check()
                # The handler has settled. What it started and still runs is aborted: it ends
                # before the history is checked and the outcome written.
                await run.quiesce(SETTLED, flush=False)
                await run.returned()  # no recorded operation left unreplayed
                if returned.error is not None:
                    raise returned.error  # the result couldn't be encoded: that fails the task
                result = returned.plain
                await run.flush()  # the failures it survived, before the completion
                if run.observer is not None:
                    await run.observe("before_complete")
            except ControlFlow as flow:
                final = await self._after(run, flow)
                return
            except asyncio.CancelledError:
                handler_ended = slot.handler is not None and slot.handler.done()
                if not handler_ended and lease.running > 0:
                    # The runner itself is cancelled (the worker is going away) while user code still
                    # runs: releasing the lease would let another worker in at once. It expires instead.
                    lease.log(
                        logging.ERROR,
                        "task %s: stopped waiting for a handler that is still running; its lease will expire",
                        run.task_id,
                    )  # fmt: skip
                    raise
                if run.halt is None and lease.reason is None:
                    # The handler raised CancelledError itself: what it started ends first.
                    if await self._quiesced(run):
                        await self._finish_call(run, RELEASE, ())
                    raise
                try:
                    run.check()
                except ControlFlow as flow:
                    final = await self._after(run, flow)
                return
            except Exception as exc:  # noqa: BLE001 - whatever a handler raises fails the task
                if run.halt is not None:
                    final = await self._after(run, run.halt)
                else:
                    final = await self._fail(run, exc)
                return
            try:
                status = first((await self.fetch(COMPLETE, (*claimed.fence, Jsonb(result)), lease=lease))[0])
            except (ValueProfileError, psycopg.DataError) as refused:
                # The engine refused the result: no retry can change that (spec issue OI-12).
                why = describe(refused)  # never the value, nor a database error's DETAIL
                final = await self._fail(run, ValueProfileError("result", f"the engine refused it: {why}"))
                return
            except Exception as exc:  # noqa: BLE001 - the lease will expire; say so
                why = self._describe(exc)
                lease.log(
                    logging.ERROR, "task %s: could not report its outcome: %s; the lease will expire", run.task_id, why
                )
                status = None
            final = status == "ok"
            run.outcome = "completed" if final else "lease_lost" if status == "lease_lost" else run.outcome
            if status is not None:
                self._reported(lease, final)
                if run.observer is not None:
                    await run.observe("after_complete", outcome=str(status), go_on=False)
            if status == "lease_lost":
                lease.log(
                    logging.WARNING,
                    "task %s: the lease was lost before its result was recorded (epoch %d)", run.task_id, claimed.epoch,
                )  # fmt: skip
            if status == "ok":
                lease.log(
                    logging.INFO, "task %s (%s) succeeded, epoch %d", claimed.task_id, claimed.task, claimed.epoch
                )
        finally:
            assert self._keeper is not None and self._wake is not None
            self._keeper.finish(lease, final)
            if self._running.get(claimed.task_id) is slot:
                del self._running[claimed.task_id]
            self._worked_at = time.monotonic()  # the arm delay counts from a task's end too
            self._wake.set()
            if run.observer is not None:  # last: every call of the attempt answered or abandoned
                await run.observe("attempt_ended", outcome=run.outcome, go_on=False)

    def _watch_hooks(self, loop: asyncio.AbstractEventLoop) -> None:
        """Installs the worker's task factory again if the application replaced it: tasks created
        meanwhile weren't tracked."""
        factory = loop.get_task_factory()
        if not getattr(factory, "ripresa", False):
            wlog.warning("the event loop's task factory was replaced; tasks created meanwhile aren't tracked")
            loop.set_task_factory(task_factory(factory))

    async def _after(self, run: Run, flow: ControlFlow) -> bool:
        """Reports what ended the attempt; True when that ended the task."""
        tid, log = run.task_id, run.lease.log
        if isinstance(flow, Suspended):
            run.outcome = "completed" if isinstance(flow, ContinuedAsNew) else "suspended"
            log(logging.DEBUG, "task %s suspended: %s", tid, flow)
        elif isinstance(flow, Cancelled):
            if flow.acknowledged:
                run.outcome = "cancelled"
                log(logging.INFO, "task %s cancelled", tid)
                return True
            if await self._quiesced(run) and await self._finish_call(run, ACKNOWLEDGE_CANCEL, ()) == "cancelled":
                run.outcome = "cancelled"
                log(logging.INFO, "task %s cancelled", tid)
                return True
        elif isinstance(flow, WorkerStopping):
            if not await self._quiesced(run):
                run.outcome = "lease_lost"
                return False
            status = await self._finish_call(run, RELEASE, ())
            if status == "ok":
                run.outcome = "released"
                log(logging.INFO, "task %s released for another worker (shutdown)", tid)
            elif status == "cancelled":
                run.outcome = "cancelled"
                log(logging.INFO, "task %s cancelled while shutting down (a cancellation was pending)", tid)
        elif isinstance(flow, LeaseLost):
            run.outcome = "lease_lost"
            run.span.failed(flow)
            log(
                logging.WARNING,
                "task %s: attempt %d abandoned after losing its lease: %s",
                tid,
                run.claimed.epoch,
                flow,
            )
            # A late claim dropped unrun (Run.admit) isn't released either: its lease runs out and
            # tick recovers the task (core contract, section 6, item 5; PY-4).
        elif isinstance(flow, Quarantined):
            # Decided by a durable call; recorded here, once none of the attempt's code runs (PYA-B4).
            run.outcome = "quarantined"
            reason = run.pending_quarantine.get("type") if run.pending_quarantine else None
            run.span.failed(flow, reason if isinstance(reason, str) else None)
            await run.record_quarantine()
        else:
            log(logging.ERROR, "task %s: unexpected control flow %r", tid, flow)
        return False

    def _reported(self, lease: Lease, final: bool) -> None:
        """The engine answered the call that ends the attempt: no more renewals, and the attempt's
        log records only report the past from now on (``Lease.log``)."""
        assert self._keeper is not None
        self._keeper.finish(lease, final)

    async def _quiesced(self, run: Run, propagated: BaseException | None = None) -> bool:
        """Aborts what the settled handler started and still runs, waits for it to end, and
        checkpoints the failures the handler survived (not ``propagated``, the one that ended it);
        False if the lease ran out meanwhile: no outcome is written then, the lease expires and the
        task runs again."""
        try:
            await run.quiesce(SETTLED, propagated=propagated)
        except ControlFlow as flow:
            run.lease.log(logging.WARNING, "task %s: its outcome isn't reported: %s", run.task_id, flow)
            return False
        return True

    async def _fail(self, run: Run, exc: Exception) -> bool:
        """Reports a handler's exception; True when that ended the task."""
        run.span.failed(exc)  # its type and code only (B5): the message and traceback go to the logs alone
        if not await self._quiesced(run, exc):
            return False
        retryable = not isinstance(exc, (NonRetryable, CodecError, ValueProfileError))
        retryable = retryable and not (isinstance(exc, StepError) and exc.retryable is False)
        report, trace = run.report(exc)  # described in the handler's frame: no user code runs now
        # An exception the value profile refuses is reported as value_profile: never retried (PY-2).
        retryable = retryable and report.get("type") != VALUE_PROFILE
        if run.observer is not None and not await run.observe("before_fail", go_on=False):
            try:
                run.check()
            except ControlFlow as flow:
                return await self._after(run, flow)
            return False
        try:
            try:
                rows = await self.fetch(FAIL, (*run.claimed.fence, Jsonb(report), retryable), lease=run.lease)
            except (ValueProfileError, psycopg.DataError) as refused:
                # Never expected (the error object is cleaned and bounded), never fatal either.
                run.lease.log(
                    logging.ERROR,
                    "task %s: the engine refused its error report (%s); reporting a minimal one",
                    run.task_id, self._describe(refused),
                )  # fmt: skip
                minimal = Jsonb(minimal_error(exc, refused))
                rows = await self.fetch(FAIL, (*run.claimed.fence, minimal, retryable), lease=run.lease)
        except Exception as db_exc:  # noqa: BLE001 - the lease will expire and count the failure
            run.lease.log(
                logging.ERROR,
                "task %s failed and reporting it failed too (%s); the lease will expire:\n%s",
                run.task_id, self._describe(db_exc), trace,
            )  # fmt: skip
            return False
        row = rows[0] if rows else {}
        status, retry_at = row.get("status", first(row)), row.get("retry_at")
        tid, attempt, log = run.task_id, run.claimed.epoch, run.lease.log
        self._reported(run.lease, status in ("failed", "cancelled"))
        run.outcome = {"retry_scheduled": "failed", "failed": "failed", "cancelled": "cancelled"}.get(
            str(status), "lease_lost"
        )
        if run.observer is not None:
            await run.observe("after_fail", outcome=str(status), go_on=False)
        if status == "retry_scheduled":
            log(logging.WARNING, "task %s failed on attempt %d; retry at %s:\n%s", tid, attempt, retry_at, trace)
        elif status == "failed":
            log(logging.ERROR, "task %s failed for good on attempt %d:\n%s", tid, attempt, trace)
        elif status == "cancelled":
            log(
                logging.INFO,
                "task %s failed on attempt %d and was cancelled (a cancellation was pending)",
                tid,
                attempt,
            )
        else:
            log(
                logging.WARNING,
                "task %s failed on attempt %d but the lease was already lost (%s)",
                tid,
                attempt,
                status,
            )
        return status in ("failed", "cancelled")

    async def _finish_call(self, run: Run, sql: Any, extra: tuple[Any, ...]) -> Any:
        try:
            status = first((await self.fetch(sql, (*run.claimed.fence, *extra), lease=run.lease))[0])
        except Exception as exc:  # noqa: BLE001 - the lease will expire; say so
            why = self._describe(exc)
            run.lease.log(
                logging.ERROR, "task %s: could not report its outcome: %s; the lease will expire", run.task_id, why
            )
            return None
        self._reported(run.lease, status == "cancelled")
        if status == "lease_lost":
            # attempt_ended says lease_lost for a call answered lease_lost (ripresa.testing), an
            # acknowledge_cancel's or a release's included: the caller sets another outcome only on
            # another answer (conformance round 9, cancel/forced-one-lease-after-request).
            run.outcome = "lease_lost"
            run.lease.log(
                logging.WARNING,
                "task %s: the lease was lost before the outcome was recorded (epoch %d)", run.task_id, run.claimed.epoch,
            )  # fmt: skip
        return status

    async def _quarantine_unknown(self, claimed: ClaimedTask, lease: Lease) -> None:
        reason = {"type": UNKNOWN_TASK, "message": f"worker {self.worker_id} has no handler for task {claimed.task!r}"}
        lease.log(logging.ERROR, "task %s quarantined: no handler for %r", claimed.task_id, claimed.task)
        await self.fetch(QUARANTINE, (*claimed.fence, Jsonb(reason)), lease=lease)

    # -- aborting and stopping -----------------------------------------------------------------

    def _abort_threadsafe(self, lease: Lease) -> None:
        """Called by the lease threads, again every 100 ms until the handler ends; at most one call
        waits for the event loop at a time, however long a handler blocks it."""
        loop = self._loop
        if loop is None or lease.abort_queued:
            return
        lease.abort_queued = True
        try:
            loop.call_soon_threadsafe(self._abort, lease)
        except RuntimeError:
            lease.abort_queued = False

    def _abort(self, lease: Lease) -> None:
        lease.abort_queued = False
        slot = self._running.get(lease.task_id)
        if slot is None or slot.lease is not lease:
            return
        if slot.handler is not None:
            if not slot.handler.done():
                slot.handler.cancel()  # again and again: a handler may catch CancelledError
        elif slot.job is not None and not slot.job.done() and not slot.warned and lease.reason in ("lost", "deadline"):
            slot.warned = True
            lease.log(
                logging.WARNING,
                "task %s: its sync handler can't be interrupted: its next durable call raises, and the process ends"
                " (exit status %d) if it is still running at the local lease deadline",
                lease.task_id, EXIT_STUCK_HANDLER,
            )  # fmt: skip

    def _request_stop(self) -> None:
        if self._wake is None or self._force is None:
            return  # its start failed before it had anything to stop (PY16-S1)
        if self._stopping:
            if not self._forced:
                self._forced = True
                wlog.warning("second stop request: releasing running tasks now")
                self._force.set()
            return
        self._stopping = True
        wlog.info("stopping: no more claims; %d running handlers get %.1f s", len(self._running), self.shutdown_grace)
        self._wake.set()

    async def _shutdown(self, ticker: asyncio.Task[None] | None) -> None:
        self._stopping = True
        loop = asyncio.get_running_loop()
        if self._listener is not None:
            # Section 7, step 7, before anything else closes: its keys go, a sentinel's handover
            # included, so producers stop notifying a worker that takes nothing more.
            try:
                await self._listener.stop()
            except Exception as exc:  # noqa: BLE001 - best effort; its session ends with the process
                wlog.warning("stopping the listener: %s", self._describe(exc))
        runners: list[asyncio.Future[Any]] = [s.runner for s in self._running.values() if s.runner is not None]
        if runners and self._force is not None:
            force: asyncio.Future[Any] = asyncio.ensure_future(self._force.wait())
            deadline = loop.time() + self.shutdown_grace
            while not force.done():
                pending = {r for r in runners if not r.done()}
                remaining = deadline - loop.time()
                if not pending or remaining <= 0:
                    break
                await asyncio.wait({*pending, force}, timeout=remaining, return_when=asyncio.FIRST_COMPLETED)
            force.cancel()
        leftover = [s for s in self._running.values() if s.runner is not None and not s.runner.done()]
        for slot in leftover:
            slot.lease.mark("stopping")
            slot.lease.take_abort()  # the watchdog delivers it again until the handler ends
            if slot.handler is not None:
                if not slot.handler.done():
                    slot.handler.cancel()
            elif slot.lease.running == 0 and slot.runner is not None:
                slot.runner.cancel()  # a sync handler that hasn't started, or SDK work
        if leftover:
            await asyncio.wait([s.runner for s in leftover if s.runner is not None], timeout=5.0)
        for slot in list(self._running.values()):
            if slot.lease.running > 0 and self._keeper is not None:
                # Never released while it runs: the lease expires, and the watchdog ends the
                # process at its local deadline if the handler is still running then.
                slot.lease.log(
                    logging.ERROR, "task %s: its handler ignores the shutdown; its lease is no longer renewed",
                    slot.lease.task_id,
                )  # fmt: skip
                self._keeper.finish(slot.lease)
        if ticker is not None:
            ticker.cancel()
        try:
            await self.fetch(HEARTBEAT_WORKER, (self.worker_id, True), retries=0)
        except Exception as exc:  # noqa: BLE001 - best effort while stopping
            wlog.debug("final heartbeat failed: %s", self._describe(exc))
        if self._keeper is not None:
            await asyncio.get_running_loop().run_in_executor(None, self._keeper.stop)
            lingering = self._keeper.lingering()
            if lingering:
                # Not done as if it were safe: the work goes on, and the watchdog ends the process
                # at its lease's local deadline if it hasn't ended by then.
                wlog.error("work a handler started is still running; waiting for it before stopping")
            while lingering:
                warn = self.stuck_handler == "warn" or self.on_stuck is not None  # the testing worker's too
                if warn and time.monotonic() >= max(lease.expires for lease in lingering):
                    wlog.critical(
                        "user code of %d attempts still runs at their local lease deadline; stopping without it"
                        " (stuck_handler='warn'): it runs on unguarded, and another worker may take its tasks over",
                        len(lingering),
                    )
                    break
                await asyncio.sleep(0.05)
                lingering = self._keeper.lingering()
        if self._tx_pool is not None:
            await self._tx_pool.close()
        if self._tx_sync_pool is not None:
            await asyncio.get_running_loop().run_in_executor(None, self._tx_sync_pool.close)
        if self._pool is not None:
            await self._pool.close()
        if self._executor is not None:
            self._executor.shutdown(wait=False, cancel_futures=True)
        wlog.info("worker %s stopped", self.worker_id)


# The first frames of a handler: from here until it ends, its user code is a piece of the attempt
# (the root), which the watchdog fences; nothing runs once the attempt may no longer act (a sync
# handler can wait in the executor's queue). The user code the SDK calls around the handler counts
# too: decoding the payload (pydantic validators, __post_init__), encoding the result (model_dump,
# serializers) and describing the exception that ends it (__str__), all done here.


async def _enter_async(run: Run, task: Task[Any, Any], ctx: Context, raw: Any) -> Returned:
    run.admit()
    work = begin(run.lease, None)
    try:
        try:
            payload = _payload(raw, task.payload_type, run)
        except CodecError as exc:
            await run.undecodable("payload", exc)
        return run.returning(await task.fn(ctx, payload))
    except Exception as exc:
        run.reporting(exc)
        raise
    finally:
        run.lease.end(work)


def _enter_sync(run: Run, task: Task[Any, Any], ctx: SyncContext, raw: Any) -> Returned:
    run.admit()
    work = begin(run.lease, None)
    try:
        try:
            payload = _payload(raw, task.payload_type, run)
        except CodecError as exc:
            ctx.undecodable_payload(exc)
        return run.returning(task.fn(ctx, payload))
    except Exception as exc:
        run.reporting(exc)
        raise
    finally:
        run.lease.end(work)


def _payload(raw: Any, tp: Any, run: Run) -> Any:
    """The payload, decrypted and decoded exactly or not at all: a stored value outside the profile
    (an integer beyond 2^53 - 1, too deep a nesting), or one the app's keys can't decrypt, is
    undecodable before user code sees it (PYA-B2; ``ripresa._encryption``)."""
    problem = profile_problem(raw, "payload")
    if problem is not None:
        raise CodecError(problem)
    return decode(run.codec.open(raw, "payload"), tp, "payload")


def _create(lease: Lease, coro: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
    """A task the worker runs for ``lease``'s attempt (its runner, its handler). Creating it runs the
    application's task factory, if it installed one before the worker's: user code, so a piece of
    the attempt while it runs."""
    if getattr(asyncio.get_running_loop().get_task_factory(), "previous", None) is None:
        return asyncio.ensure_future(coro)
    work = lease.start(None)
    try:
        return asyncio.ensure_future(coro)
    finally:
        lease.end(work)


def _restore_signal(loop: asyncio.AbstractEventLoop, sig: signal.Signals, previous: Any) -> None:
    """Gives the application back the asyncio signal handler the worker replaced, if it had one."""
    callback = getattr(previous, "_callback", None)
    if callback is None or getattr(previous, "_cancelled", False):
        return
    try:
        loop.add_signal_handler(sig, callback, *getattr(previous, "_args", ()))
    except (NotImplementedError, RuntimeError, ValueError):
        wlog.warning("could not restore the application's handler for %s", sig.name)
