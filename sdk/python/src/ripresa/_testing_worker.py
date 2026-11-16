"""``ripresa.testing.worker``: the production ``Worker`` in the test's own process and event loop
(E12's testing kit; Python round 15, item 2).

    async with testing.worker(app, queues=["orders"], clock=clock) as w:
        ref = await place_order.enqueue(order)
        await w.drain(auto_advance=True)       # claims and ticks until nothing is due or running
        await w.until(ref, "succeeded")

It is the worker ``app.worker(...)`` makes, with ``handle_signals=False`` and a short poll, run as a
task of the test's loop. One difference: user code still running past a limit (the local lease
deadline, a suspension's grace) doesn't end the process with 70; the attempt is left to its lease, the
worker stops, and the test's next ``drain``/``until``, or the block's exit, raises ``StuckHandler``.
"""

from __future__ import annotations

import asyncio
import contextlib
import threading
import time
from collections.abc import AsyncGenerator, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Any, Final, LiteralString

import psycopg

from ._clock import VirtualClock, sync_fake_now
from ._errors import RipresaError
from ._testing_faults import fault_boundary

if TYPE_CHECKING:
    from ._app import App
    from ._worker import Worker

__all__ = ["InProcessWorker", "StuckHandler", "worker"]

# Ready or running tasks of these queues; and the earliest moment something of the engine becomes
# due for them: a task's run_at (a durable sleep, a retry's back-off, a delayed enqueue), a wait's
# timeout, a start or total deadline, a schedule's next fire. Read as the test install's owner.
_BUSY: Final = (
    "select count(*) filter (where state = 'running')::int as running,"
    " count(*) filter (where state in ('ready', 'scheduled') and run_at <= ripresa.now())::int as due"
    " from ripresa.tasks where queue = any(%s)"
)
_NEXT: Final = (
    "select least("
    " (select min(run_at) from ripresa.tasks where queue = any(%(q)s) and state in ('ready', 'scheduled')),"
    " (select min(w.deadline_at) from ripresa.waits as w join ripresa.tasks as t on t.id = w.task_id"
    "   where t.queue = any(%(q)s)),"
    " (select min(least(start_deadline_at, total_deadline_at)) from ripresa.tasks"
    "   where queue = any(%(q)s) and state in ('scheduled', 'ready', 'held', 'waiting')),"
    " (select min(coalesce(s.due_at, s.next_fire_at)) from ripresa.schedules as s))"
)
_STATES: Final = (
    "select string_agg(format('%%s %%s at %%s (now %%s)', task, state, run_at, ripresa.now()), '; ')"
    " from ripresa.tasks where queue = any(%s) and state in ('ready', 'scheduled', 'running')"
)


class StuckHandler(RipresaError):
    """User code of an attempt still ran past one of its limits in an in-process testing worker,
    where a production worker would have ended the process (exit status 70)."""


class InProcessWorker:
    """What ``testing.worker`` yields; see the module's docstring."""

    def __init__(self, app: App, worker: Worker, clock: VirtualClock | None) -> None:
        self.app = app
        self.worker = worker
        self.clock = clock
        self._stuck: list[str] = []
        self._lock = threading.Lock()
        self._runner: asyncio.Task[None] | None = None
        self._db: psycopg.AsyncConnection[Any] | None = None

    def start(self) -> None:
        """Internal: starts the worker as a task of the running loop (``testing.worker`` does)."""
        self.worker.on_stuck = self.report_stuck
        self._runner = asyncio.ensure_future(self.worker.run())

    def report_stuck(self, what: str) -> None:
        """Internal: the worker's ``on_stuck``, called from its watchdog thread."""
        with self._lock:
            self._stuck.append(what)
        self.worker.stop()

    def check(self) -> None:
        """Internal: raises ``StuckHandler`` if user code got stuck, or what the worker's run raised."""
        with self._lock:
            stuck = list(self._stuck)
        if stuck:
            raise StuckHandler("; ".join(stuck))
        runner = self._runner
        if runner is not None and runner.done() and not runner.cancelled():
            exc = runner.exception()
            if exc is not None:
                raise exc

    async def _query(self, sql: LiteralString, args: Any) -> tuple[Any, ...] | None:
        if self._db is None or self._db.closed:
            self._db = await psycopg.AsyncConnection.connect(self.app.dsn, autocommit=True)
        await sync_fake_now(self.app.clock, self._db)  # asks for a test install too (PY15-B1, PY16-B2)
        return await (await self._db.execute(sql, args)).fetchone()

    async def _busy(self) -> tuple[int, int]:
        """Running tasks, and tasks due to be claimed, of the worker's queues."""
        row = await self._query(_BUSY, (self.worker.queues,))
        return (int(row[0]), int(row[1])) if row is not None else (0, 0)

    async def _next_due(self) -> float | None:
        """Seconds of the clock until the engine's next due moment for the worker's queues."""
        clock = self.clock
        if clock is None:
            return None
        row = await self._query(_NEXT, {"q": self.worker.queues})
        when: datetime | None = row[0] if row is not None else None
        return None if when is None else max(0.0, (when - clock.wall).total_seconds())

    async def drain(self, *, auto_advance: bool = False, timeout: float = 30.0, max_advances: int = 10_000) -> None:
        """Claims and ticks until no task of the worker's queues is due or running (seen twice,
        a poll apart). With ``auto_advance`` (a virtual clock only), then moves the clock to the
        engine's next due moment for those queues and goes on, until nothing more is due. It moves
        the clock only while nothing is ready or running: a running attempt's code always sees real
        time. ``timeout`` is real seconds."""
        if auto_advance and self.clock is None:
            raise ValueError("drain(auto_advance=True) needs the worker's virtual clock")
        give_up = time.monotonic() + timeout
        advances = 0
        quiet = 0
        while True:
            self.check()
            if time.monotonic() > give_up:
                row = await self._query(_STATES, (self.worker.queues,))
                raise TimeoutError(f"drain: still busy after {timeout:g} s ({row[0] if row else None})")
            running, ready = await self._busy()
            # The engine's count, and this process's: an attempt whose outcome has committed may not
            # have ended here yet, and a clock moves only once none runs (``VirtualClock.advance``).
            if ready > 0 or running > 0 or (self.clock is not None and self.clock.running()):
                quiet = 0
            else:
                quiet += 1
                if quiet >= 2:
                    due = await self._next_due() if auto_advance else None
                    if due is None:
                        return
                    advances += 1
                    if advances > max_advances:
                        raise TimeoutError(f"drain: still due after {max_advances} advances of the clock")
                    assert self.clock is not None
                    await self.clock.advance(due + 0.001)
                    quiet = 0
            await asyncio.sleep(self.worker.poll_interval)

    async def until(self, ref: Any, state: str, *, timeout: float = 30.0) -> None:
        """Waits (real seconds) until the task ``ref`` (a reference or an id) is in ``state``."""
        task_id = getattr(ref, "task_id", ref)
        give_up = time.monotonic() + timeout
        seen = None
        while True:
            self.check()
            info = await self.app.info(task_id)
            seen = info.state if info is not None else None
            if seen == state:
                return
            if time.monotonic() > give_up:
                raise TimeoutError(f"task {task_id} is {seen}, not {state}, after {timeout:g} s")
            await asyncio.sleep(self.worker.poll_interval)

    def stop(self) -> None:
        """Asks the worker to stop (the block's exit waits for it)."""
        self.worker.stop()

    async def aclose(self, timeout: float = 10.0) -> None:
        """Stops the worker and waits for it (a second stop after ``timeout``, then a cancel)."""
        self.worker.stop()
        runner = self._runner
        if runner is not None:
            done, _ = await asyncio.wait({runner}, timeout=timeout)
            if not done:
                self.worker.stop()  # the second stop skips the grace
                done, _ = await asyncio.wait({runner}, timeout=timeout)
            if not done:
                runner.cancel()
                with contextlib.suppress(BaseException):
                    await runner
        if self._db is not None:
            await self._db.close()


@contextlib.asynccontextmanager
async def worker(
    app: App,
    *,
    queues: Sequence[str] | None = None,
    clock: VirtualClock | None = None,
    stop_timeout: float = 10.0,
    **settings: Any,
) -> AsyncGenerator[InProcessWorker, None]:
    """An in-process worker for ``app`` (see the module's docstring). ``clock`` is installed on the
    app if it isn't on one yet (``testing.install_clock``); ``settings`` go to ``app.worker``, with
    ``poll_interval`` 0.05 s by default."""
    if clock is not None and app.clock is not clock:
        app.clock = clock
    current = app.clock
    virtual = current if isinstance(current, VirtualClock) else None
    settings.setdefault("poll_interval", 0.05)
    settings.setdefault("boundary", fault_boundary)  # faults armed at the ten boundary points
    w = app.worker(queues=queues, handle_signals=False, **settings)
    kit = InProcessWorker(app, w, virtual)
    kit.start()
    failed = False
    try:
        yield kit
    except BaseException:
        failed = True
        raise
    finally:
        await kit.aclose(stop_timeout)
        if not failed:
            kit.check()
