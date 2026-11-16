"""Leases: local state, background renewal and the local deadlines (core contract, section 6).

Two daemon threads per worker, so neither a handler that blocks the event loop nor a renewal that
hangs on the network can stop a lease from being renewed or a handler from being fenced:

* the **renewer** owns one dedicated synchronous connection and renews each held lease ``lease / 3``
  after its claim or last renewal, in one ``renew`` call with every other lease half way there;
* the **watchdog** does no I/O and doesn't log itself (a log handler that raises or blocks can't
  stop it: its messages go through a queue to a logging thread). It measures every lease from when
  the last successful claim or renew was *sent*, so it errs early. It aborts a handler whose lease
  hasn't been renewed for ``2 × lease / 3``, and delivers the abort again every 100 ms until the
  handler ends (an async handler can catch ``CancelledError``). If user code of an attempt is still
  running at the **local lease deadline**, the lease less a margin of 5 % (0.1 s to 1 s) for the
  watchdog's own latency, or 1 s after the attempt suspended, the watchdog ends the process at once
  with ``os._exit(EXIT_STUCK_HANDLER)``: no code of an attempt runs once another worker can take its
  task over. ``stuck_handler="warn"`` only logs, at the user's risk. The watchdog also shuts down
  the renewal socket when a call has been in flight longer than its timeout, which unblocks the
  renewer whatever the kernel's TCP timeouts are.

C code that holds the GIL (a long computation in an extension) stops both threads. As a backstop,
the keeper keeps ``faulthandler.dump_traceback_later(..., exit=True)`` armed for half the margin
after the earliest moment the watchdog would end the process itself: if it can't run by then,
faulthandler's own thread, which needs no GIL, dumps every thread's traceback (files, lines and
functions, no values) to stderr and ends the process with status 1. Computing that moment and
setting the timer is one step under one lock, taken again after every change that can move it,
before the code making the change goes on (user code of an attempt starting when none ran, the
last piece of it ending, a suspension, a step timeout giving a piece up, a finish), on every
renewal and on every watchdog tick: no computation is applied after a newer one, so an idle
tick's "nothing runs" can't cancel the timer armed for user code that started meanwhile. Every
piece of user code starts under that lock too, so no start returns before the timer covers it,
whichever thread made the first start. User code that starts past one of its attempt's limits (a
callback of an attempt that suspended long ago) gets the watchdog's treatment at once, in the
starting thread: the process ends with ``EXIT_STUCK_HANDLER``, never with faulthandler's status 1
for a moment already past. That takes over the process's one faulthandler timer while user code
runs; every keeper of the process shares it, armed for the earliest moment any of them wants, and
``exit_now`` cancels it for good.

A lease is renewed only while its attempt may go on: not once the attempt is aborted (a lost lease,
a cancellation, a shutdown past its grace) or ending (it suspends, its handler has settled, it is
quarantined: the worker aborts the attempt's other work then), or a step body was given up by its
timeout. What still runs then has until the local deadline to end. If either thread dies, the
process exits at once with ``EXIT_KEEPER_FAILED``: nothing would renew or fence the leases any more.
"""

from __future__ import annotations

import faulthandler
import json
import logging
import os
import queue
import socket
import sys
import threading
import time
import uuid
from collections.abc import Callable
from typing import Any, Literal, NoReturn

import psycopg
from psycopg.rows import dict_row

from . import _faults
from ._clock import REAL, Clock, sync_fake_now_sync  # the engine's time on the renewal connection only
from ._conn import log
from ._errors import NotATestInstall, ProtocolMismatch
from ._failure import describe
from ._hello import greet_sync
from ._sql import RENEW

Reason = Literal["lost", "deadline", "cancel_requested", "stopping"]
StuckHandler = Literal["exit", "warn"]

EXIT_STUCK_HANDLER: int = 70
"""The exit status of a worker process that ended itself because user code of an attempt was still
running at the attempt's local lease deadline, or 1 s after the attempt suspended
(``stuck_handler="exit"``, the default). Shared with the TypeScript SDK."""
EXIT_KEEPER_FAILED: int = 71
"""The exit status of a worker process whose lease keeper (the renewal or the watchdog thread)
failed: nothing would renew or fence its leases any more. Shared with the TypeScript SDK."""
SUSPEND_GRACE_S = 1.0
"""How long a handler may run on after its attempt suspended (it caught ``Suspended``)."""

_TICK_S = 0.05
_REDELIVER_S = 0.1
BUSY_RETRY_S = 0.5
"""At most this long after a renew that answered ``busy`` for a lease, the renewer asks again."""

wlog = log.getChild("worker")


def deadline_margin(lease_s: float) -> float:
    """How long before the end of a lease its local deadline falls: 5 % of it, 0.1 s to 1 s."""
    return min(1.0, max(0.1, lease_s / 20))


class _Backstop:
    """The process's one faulthandler timer, which every keeper in the process shares: armed for
    the earliest moment any of them wants the process ended (``Keeper._rearm``).

    All of it happens under ``lock``, which is re-entrant: a finalizer or a signal handler that
    starts user code while a keeper re-arms re-arms in the same thread. ``generation`` numbers the
    computations of that moment: one that finds a newer one ran meanwhile applies nothing and
    computes again, so a decision taken for an older generation never cancels or moves a newer
    timer."""

    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.generation = 0
        self.at: float | None = None  # when faulthandler ends the process, if armed
        self._wanted: dict[object, float] = {}  # by keeper: when it wants the process ended
        self._broken = False  # arming failed once: not tried again
        self._ending = False  # exit_now runs: its exit and its status win

    def want(self, keeper: object, at: float | None) -> str | None:
        """Under ``lock``: ``keeper`` wants the process ended at ``at`` (None: not at all). Sets the
        timer for the earliest moment any keeper wants; returns why it couldn't arm it, once."""
        if at is None:
            self._wanted.pop(keeper, None)
        else:
            self._wanted[keeper] = at
        target = min(self._wanted.values(), default=None)
        if self._ending or target == self.at:
            return None
        if target is None:
            self.at = None
            faulthandler.cancel_dump_traceback_later()
            return None
        if self._broken:
            return None
        stderr = sys.__stderr__
        try:
            out: Any = stderr if stderr is not None and stderr.fileno() >= 0 else 2
        except (AttributeError, OSError, ValueError):
            out = 2
        try:
            faulthandler.dump_traceback_later(max(0.001, target - time.monotonic()), exit=True, file=out)
        except Exception as exc:  # noqa: BLE001 - the watchdog itself still works
            self._broken = True
            return describe(exc)
        self.at = target
        return None

    def end(self) -> None:
        """The process ends now (``exit_now``): the timer is cancelled and never armed again."""
        self._ending = True
        locked = self.lock.acquire(timeout=0.05)  # a keeper re-arming finishes first
        try:
            faulthandler.cancel_dump_traceback_later()
            self.at = None
        finally:
            if locked:
                self.lock.release()


_backstop = _Backstop()


class Work:
    """A piece of an attempt's user code the worker tracks: the handler, or what its code started (a
    task, an executor job, a step body run on its own). ``parent`` is the piece that started it."""

    __slots__ = ("__weakref__", "deadline", "finishing", "lease", "parent", "task")

    def __init__(self, lease: Lease, parent: Work | None) -> None:
        self.lease = lease
        self.parent = parent
        self.deadline: float | None = None  # given up by a step timeout: when it must have ended
        self.task: Any = None  # the asyncio task running it, which an abort cancels; None in a thread
        self.finishing = 0  # checkpoints of steps whose function returned it is writing: not aborted

    def give_up(self) -> None:
        """A step's timeout gave up on it: renewals the handler keeps making don't extend it, so it
        has until the local deadline the lease has now."""
        self.deadline = self.lease.expires
        self.lease.changed()

    def line(self) -> frozenset[Work]:
        """This piece and the pieces that started it, up to the handler: those wait for it."""
        out: list[Work] = []
        work: Work | None = self
        while work is not None and len(out) < 10_000:
            out.append(work)
            work = work.parent
        return frozenset(out)


class Lease:
    """What this process knows about one lease. Shared between the event loop and the threads."""

    def __init__(self, task_id: uuid.UUID, epoch: int, token: Any, lease_s: float, sent_at: float) -> None:
        # Every time of a lease is real monotonic time, whatever the app's clock (Python round 18):
        # a VirtualClock moves only the engine's time, and never while a lease is held.
        self.task_id = task_id
        self.epoch = epoch
        self.token = token
        # The attempt's attributes on every record ``log`` makes (docs/design/observability.md, 2.7):
        # the worker adds the routing key and its id. Identifiers only, never a value.
        self.extra: dict[str, Any] = {"ripresa_task_id": str(task_id), "ripresa_epoch": epoch}
        self.lease_s = lease_s
        self.renewed_at = sent_at
        self.reason: Reason | None = None
        self.held = True  # renewed until the attempt reports its outcome or gives the lease up
        self.final = False  # the outcome ended the task: nobody can take it over
        self.ending: str | None = None  # why the attempt is ending: its other work is aborted
        # The call that may end the attempt (complete, fail, sleep, a wait, release, acknowledge_cancel,
        # quarantine, continue_as_new) has been sent: its own answer decides, and until the attempt goes
        # on after it, a renewal's lost or busy is neither logged nor acted on (Keeper._apply; S5c).
        self.reporting = False
        self.suspended_at: float | None = None  # when the attempt suspended (monotonic)
        self.abort_queued = False  # an abort waits for the event loop
        self.stuck_logged = False

        self._abort_sent = False
        self._redeliver_at = 0.0
        self._lock = threading.Lock()
        self._work: set[Work] = set()  # the attempt's user code running now
        self.on_change: Callable[[Lease], None] | None = None  # the keeper's: re-arms its backstop
        self.arm_lock: Any = None  # the keeper's arm lock, which every start takes (``start``)

    @property
    def deadline(self) -> float:
        """Monotonic time after which the handler must not run: 2/3 of the lease after renewal."""
        return self.renewed_at + self.lease_s * 2 / 3

    @property
    def expires(self) -> float:
        """The local lease deadline: the lease from before the last successful claim or renew was
        sent, less the margin. The database can't let another worker in before it."""
        return self.renewed_at + self.lease_s - deadline_margin(self.lease_s)

    def left(self) -> float:
        """Seconds of the lease left, measured from before the last successful claim or renew."""
        return self.renewed_at + self.lease_s - time.monotonic()

    def state(self) -> Reason | None:
        """None while the lease is good; otherwise why it isn't. Checks the deadline itself, so it
        is right even when the watchdog hasn't run yet (after SIGCONT, for example)."""
        if self.reason is None and time.monotonic() > self.deadline:
            self.mark("deadline")
        return self.reason

    def mark(self, reason: Reason) -> bool:
        """Records why the lease is no longer usable; the first reason wins. True if it changed."""
        with self._lock:
            if self.reason is not None and not (self.reason == "cancel_requested" and reason != "cancel_requested"):
                return False
            self.reason = reason
            return True

    def take_abort(self) -> bool:
        """True exactly once after the lease became unusable: whoever gets it aborts the handler
        and says why. The watchdog then delivers the abort again until the user code has ended."""
        with self._lock:
            if self.reason is None or self._abort_sent:
                return False
            self._abort_sent = True
            self._redeliver_at = time.monotonic() + _REDELIVER_S
            return True

    def take_redelivery(self, now: float) -> bool:
        """True every 100 ms while the user code of an aborted attempt is still running."""
        with self._lock:
            if not self._abort_sent or self.running <= 0 or now < self._redeliver_at:
                return False
            self._redeliver_at = now + _REDELIVER_S
            return True

    def renewed(self, sent_at: float) -> None:
        with self._lock:
            if self.reason in (None, "cancel_requested", "stopping"):
                self.renewed_at = max(self.renewed_at, sent_at)

    @property
    def running(self) -> int:
        """How many pieces of the attempt's user code are running."""
        return len(self._work)

    def start(self, parent: Work | None) -> Work:
        """A piece of the attempt's user code starts; ``end`` it when it has. It returns only once
        the keeper's backstop covers it: adding the piece, and the re-arm the first piece makes
        (``changed``), are one step under the keeper's arm lock, so a piece another thread starts
        meanwhile waits for that re-arm instead of running before it (review 5, F1)."""
        work = Work(self, parent)
        lock = self.arm_lock
        if lock is None:  # no keeper: nothing to arm
            with self._lock:
                self._work.add(work)
            return work
        with lock:
            with self._lock:
                first = not self._work
                self._work.add(work)
            if first:
                self.changed()
        return work

    def end(self, work: Work) -> None:
        """A piece has ended. The backstop is re-armed when that can move it: the last piece ended,
        or one a step timeout gave up on (the others change neither input of ``Keeper._exit_by``)."""
        with self._lock:
            if work not in self._work:
                return
            self._work.discard(work)
            moves = not self._work or work.deadline is not None
        if moves:
            self.changed()

    def others(self, line: frozenset[Work]) -> int:
        """How many pieces are running, those of ``line`` aside."""
        with self._lock:
            return sum(1 for work in self._work if work not in line)

    def pieces(self) -> list[Work]:
        """The pieces running now."""
        with self._lock:
            return list(self._work)

    def log(self, level: int, message: str, *args: Any) -> None:
        """Logs an event of this attempt through ``ripresa.worker``. The application's log handlers
        (their filters and formatters too) are user code: while they run for a record of an attempt
        the worker still holds, they are a piece of it, which the lease-deadline exit rule covers
        like a step body and which the attempt's outcome waits for (STATUS: user callbacks are user
        code). Once the attempt's outcome is reported, the engine has let go of it, its task is over
        or its local deadline has passed, the record only reports the past and is logged untracked:
        another worker may run the task already, and no exit could stop that."""
        if not wlog.isEnabledFor(level):
            return
        work = self._track()
        try:
            wlog.log(level, message, *args, stacklevel=2, extra=self.extra)
        finally:
            if work is not None:
                self.end(work)

    @staticmethod
    def log_all(leases: list[Lease], level: int, message: str, *args: Any) -> None:
        """Logs one record about several attempts' leases (a renew call's): while the application's
        log handlers run for it, they are a piece of each of those attempts, as for ``log``. The
        renewer's own records go through here, so a handler that blocks on one, holding up
        renewals, is fenced by the lease-deadline exit like any user code of those attempts."""
        if not wlog.isEnabledFor(level):
            return
        tracked: list[tuple[Lease, Work]] = []
        for lease in leases:
            work = lease._track()
            if work is not None:
                tracked.append((lease, work))
        worker = leases[0].extra.get("ripresa_worker_id") if leases else None
        extra = None if worker is None else {"ripresa_worker_id": worker}  # about several attempts: its id only
        try:
            wlog.log(level, message, *args, stacklevel=2, extra=extra)
        finally:
            for lease, work in tracked:
                lease.end(work)

    def _track(self) -> Work | None:
        """A piece for an application callback the worker calls about this attempt, started under
        the keeper's arm lock unless the attempt is no longer the worker's (see ``log``)."""
        lock = self.arm_lock
        if lock is None or not self.held or self.final:
            return None
        with lock:
            if _overdue(self, time.monotonic(), *_limits(self)) is not None:
                return None
            return self.start(None)

    def let_go(self) -> None:
        """The engine has let go of the attempt (it suspended, was cancelled or quarantined): no
        more renewals, and its code must end within ``SUSPEND_GRACE_S``, which the backstop then
        enforces too, before the handler hears of it."""
        self.held = False
        self.suspended_at = time.monotonic()
        self.changed()

    def changed(self) -> None:
        """The attempt's running user code or one of its deadlines changed in a way that can move
        the moment the keeper's backstop must end the process: the keeper re-arms it before the
        caller goes on (before the code that starts runs, before a suspension is raised)."""
        hook = self.on_change
        if hook is not None:
            hook(self)

    def given_up_until(self) -> float | None:
        """The earliest deadline of a step body given up by its timeout and still running."""
        with self._lock:
            deadlines = [work.deadline for work in self._work if work.deadline is not None]
        return min(deadlines) if deadlines else None

    @property
    def renewable(self) -> bool:
        """Renewed while the attempt may go on: not once it is aborted (lost, cancelled, stopped)
        or ending. What still runs then has until the local deadline to end."""
        return self.held and self.reason is None and self.ending is None


class Keeper:
    """Renews the worker's leases and enforces the local deadlines. Thread-safe."""

    def __init__(
        self,
        conninfo: str,
        connect_kwargs: dict[str, Any],
        worker_id: uuid.UUID,
        lease_ms: int,
        on_abort: Callable[[Lease], None],
        stuck_handler: StuckHandler = "exit",
        on_refused: Callable[[ProtocolMismatch | NotATestInstall], None] | None = None,
        clock: Clock = REAL,
        on_stuck: Callable[[str], None] | None = None,
    ) -> None:
        # The app's clock, for the engine's time on the renewal connection only (``sync_fake_now``):
        # the renewal cadence and every deadline here are real monotonic time (Python round 18).
        self._clock = clock
        # The in-process testing worker's (``ripresa.testing.worker``): user code still running past a
        # limit goes to it instead of ending the process (``StuckHandler`` in the test).
        self._on_stuck = on_stuck
        self._conninfo = conninfo
        self._kwargs = connect_kwargs
        self._worker_id = worker_id
        self._lease_ms = lease_ms
        self._interval = lease_ms / 3000
        self._call_timeout = self._interval * 0.9
        self._on_abort = on_abort
        self._on_refused = on_refused  # hello refused on the renewal connection: the worker stops (PY11-B2)
        self._stuck_handler = stuck_handler
        self._leases: dict[tuple[uuid.UUID, int], Lease] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._conn: psycopg.Connection[Any] | None = None
        self._dropped = False
        self._in_flight_since: float | None = None
        self._renewer = threading.Thread(target=_vital, args=(self._renew_loop,), name="ripresa-renewer", daemon=True)
        self._watchdog = threading.Thread(target=self._watch_then_end_log, name="ripresa-watchdog", daemon=True)
        self._arm_lock: Any = _backstop.lock  # the backstop is computed and set under it (_rearm)
        # The watchdog's records, emitted by the logging thread; None, put once the watchdog has ended,
        # ends that thread too (Astra's audit, PYA-S1: a stopped keeper left it blocked here for good).
        self._logs: queue.SimpleQueue[tuple[Lease | None, int, str, tuple[Any, ...]] | None] = queue.SimpleQueue()
        self._logger = threading.Thread(target=self._log_loop, name="ripresa-watchdog-log", daemon=True)

    def start(self) -> None:
        self._logger.start()
        self._renewer.start()
        self._watchdog.start()

    def stop(self, timeout: float = 2.0) -> None:
        """Stops renewing. The watchdog goes on fencing every attempt whose user code still runs,
        and ends when none does."""
        self._stop.set()
        self._renewer.join(timeout)
        if not any(lease.running > 0 for lease in self.snapshot()):
            self._watchdog.join(timeout)
            if not self._watchdog.is_alive():
                # Bounded: a log handler that blocks holds up neither the stop nor any fencing, and
                # the thread ends once it returns. A watchdog still fencing ends it when it ends.
                self._logger.join(timeout)
        conn, self._conn = self._conn, None
        if conn is not None:
            conn.close()

    def add(self, lease: Lease) -> None:
        lease.on_change = self._changed
        lease.arm_lock = self._arm_lock
        with self._lock:
            self._leases[(lease.task_id, lease.epoch)] = lease

    def finish(self, lease: Lease, final: bool = False) -> None:
        """The attempt reported its outcome, or gave its lease up: no more renewals. The lease stays
        under watch while user code of the attempt still runs, unless the task is over (``final``)."""
        with self._lock:
            lease.held = False
            lease.final = lease.final or final
            if lease.final or lease.running <= 0:
                self._forget(lease)
        self._rearm()

    def lingering(self) -> list[Lease]:
        """The leases whose attempt may run again elsewhere while user code of it still runs."""
        return [lease for lease in self.snapshot() if lease.running > 0 and not lease.final]

    def snapshot(self) -> list[Lease]:
        with self._lock:
            return list(self._leases.values())

    def alive(self) -> bool:
        """Whether the renewal thread and the watchdog run (``Worker.health()``). Either dying ends
        the process (``EXIT_KEEPER_FAILED``), so this is a last line of defence."""
        return self._renewer.is_alive() and self._watchdog.is_alive()

    def problem(self) -> str | None:
        """Why lease renewal isn't connected (``Worker.health()``), or None. Its connection opens at
        the first sight of a lease, so a worker that has held no lease yet has nothing wrong with it; after a
        failed renewal, it is wrong until a renewal connects again, while there is a lease to renew."""
        if self._dropped and any(lease.renewable for lease in self.snapshot()):
            return "lease renewal isn't connected: its last renewal failed, and it is connecting again"
        return None

    def _forget(self, lease: Lease) -> None:
        if self._leases.get((lease.task_id, lease.epoch)) is lease:
            del self._leases[(lease.task_id, lease.epoch)]

    # -- the renewer ---------------------------------------------------------------------------

    def _renew_loop(self) -> None:
        next_at = time.monotonic()
        failures = 0
        while not self._stop.wait(max(0.0, next_at - time.monotonic())):
            now = time.monotonic()
            held = [lease for lease in self.snapshot() if lease.renewable]
            # A lease is due a renewal interval after its claim or its last renewal was sent, its first
            # renewal included: renewed at first sight, a short task's lease raced its own complete and
            # was found lost (S5c). Once one is due, every lease at least half way there goes in the
            # same call, so a worker makes at most two calls an interval however many leases it holds.
            if not any(now >= lease.renewed_at + self._interval for lease in held):
                if held and (self._conn is None or self._conn.closed):
                    # The connection still opens at first sight of a lease, with its hello and its sync,
                    # renewing nothing: a refused hello stops the worker while its first task runs
                    # (PY11-B2), and the connection syncs with the install the lease was claimed on.
                    try:
                        self._ready(held)
                    except Exception as exc:  # noqa: BLE001 - every failure is logged and retried
                        failures = self._failed(held, exc, failures)
                        next_at = time.monotonic() + min(0.1 * failures, self._interval / 3)
                        continue
                soonest = min((lease.renewed_at + self._interval for lease in held), default=now + self._interval)
                next_at = min(soonest, now + min(self._interval, 0.2))  # a new lease is seen within 0.2 s
                continue
            leases = [lease for lease in held if now >= lease.renewed_at + self._interval / 2]
            # The renewer's records are events of the attempts it renews (Lease.log_all).
            try:
                rows, sent = self._renew(leases)
            except Exception as exc:  # noqa: BLE001 - every failure is logged and retried
                failures = self._failed(leases, exc, failures)
                next_at = time.monotonic() + min(0.1 * failures, self._interval / 3)
                continue
            if failures:
                Lease.log_all(leases, logging.WARNING, "lease renewal recovered after %d failed attempts", failures)
                failures = 0
            self._apply(leases, rows, sent)
            self._rearm(wait=False)  # the backstop moves on with the deadlines
            # A lease renewed is due an interval on. One that wasn't is due still and asked for again
            # soon, within the cadence: busy (the row's holder, a child's final transition or a send,
            # usually commits within milliseconds), or its attempt's final call is in flight.
            next_at = sent + min(self._interval / 4, BUSY_RETRY_S)

    def _failed(self, leases: list[Lease], exc: Exception, failures: int) -> int:
        """A renewal, or an opening of its connection, failed: logged and the connection dropped; a
        refused hello stops the worker. Returns the failures in a row."""
        if isinstance(exc, (ProtocolMismatch, NotATestInstall)) and self._on_refused is not None:
            self._on_refused(exc)  # thread-safe: the worker stops, as at shutdown
        failures += 1
        Lease.log_all(
            leases, logging.WARNING, "lease renewal failed (attempt %d): %s; reconnecting", failures,
            describe(exc),
        )  # fmt: skip
        self._drop(leases)
        return failures

    def _ready(self, leases: list[Lease]) -> psycopg.Connection[Any]:
        """The renewal connection, greeted, and on the app's clock."""
        conn = self._connection(leases)
        sync_fake_now_sync(self._clock, conn)  # the engine's time on the app's clock (a virtual one only)
        return conn

    def _renew(self, leases: list[Lease]) -> tuple[list[dict[str, Any]], float]:
        """One renew call; also returns when it was sent, after any reconnection."""
        payload = json.dumps(
            [{"task_id": str(x.task_id), "epoch": x.epoch, "lease_token": _token(x.token)} for x in leases]
        )
        conn = self._ready(leases)
        cur = conn.cursor(row_factory=dict_row)
        sent = time.monotonic()
        self._in_flight_since = sent
        try:
            cur.execute(RENEW, (self._worker_id, payload, self._lease_ms))
            rows = cur.fetchall()
            if _faults.ARMED is not None:
                _faults.fire_sync("renew.answer_lost")  # renewed; the keeper never reads it
            return rows, sent
        finally:
            self._in_flight_since = None

    def _apply(self, leases: list[Lease], rows: list[dict[str, Any]], sent: float) -> None:
        """Applies a renew's answers."""
        by_id = {lease.task_id: lease for lease in leases}
        for row in rows:
            task_id = _uuid(row["task_id"])
            lease = by_id.get(task_id) if task_id is not None else None
            if lease is None or not lease.held:
                continue  # its attempt reported its outcome while the renewal was in flight
            status = row["status"]
            if status == "ok":
                lease.renewed(sent)
            elif status == "cancel_requested":
                lease.renewed(sent)
                if lease.mark("cancel_requested") and lease.take_abort():
                    self._on_abort(lease)  # first: a log handler can block
                    lease.log(20, "cancellation requested for task %s; aborting its handler", lease.task_id)
            elif lease.reporting:
                # The call that ends the attempt is in flight: its own answer decides. A renewal that met
                # its row lock (busy) or came after its commit (lost) says nothing about the lease (S5c).
                continue
            elif status == "busy":
                # Another transaction holds the task's row (renew never waits for it): not renewed,
                # nothing changed. The lease is kept, still due, and asked for again soon
                # (_renew_loop); the local deadline still counts from the last successful renewal.
                lease.log(
                    20, "the lease of task %s is busy (another transaction holds its row); renewing it again",
                    lease.task_id,
                )  # fmt: skip
            elif (lease.mark("lost") or lease.reason == "lost") and lease.take_abort():
                self._on_abort(lease)
                lease.log(30, "lost the lease of task %s (epoch %d); aborting its handler", lease.task_id, lease.epoch)

    def _connection(self, leases: list[Lease]) -> psycopg.Connection[Any]:
        """The renewal connection, opened at the first sight of a lease and after a failure. Each opening
        is logged with its backend pid: the renewer's report that it is working."""
        if self._conn is None or self._conn.closed:
            conn = psycopg.connect(self._conninfo, autocommit=True, **self._kwargs)
            try:
                greet_sync(conn)  # hello first, on each renewal connection (PYA-B1)
            except BaseException:
                conn.close()
                raise
            self._conn = conn
            pid = self._conn.info.backend_pid
            if self._dropped:
                self._dropped = False
                Lease.log_all(leases, logging.WARNING, "renewal connection re-established (backend pid %d)", pid)
            else:
                Lease.log_all(leases, logging.INFO, "lease renewal connected (backend pid %d)", pid)
        return self._conn

    def _drop(self, leases: list[Lease]) -> None:
        conn, self._conn = self._conn, None
        self._dropped = True
        if conn is not None:
            try:
                conn.close()
            except Exception as exc:  # noqa: BLE001 - the connection is already broken
                Lease.log_all(leases, logging.DEBUG, "closing the broken renewal connection: %s", describe(exc))

    # -- the watchdog --------------------------------------------------------------------------

    def _watch_loop(self) -> None:
        cut_for: float | None = None
        while True:
            now = time.monotonic()
            leases = self.snapshot()
            if self._stop.is_set() and not any(lease.running > 0 for lease in leases) and self._quit():
                return
            wake = now + _TICK_S
            for lease in leases:
                if not lease.held and lease.running <= 0:
                    with self._lock:
                        if not lease.held and lease.running <= 0:  # again, under the lock: see _changed
                            self._forget(lease)
                    continue
                if lease.state() == "deadline" and lease.take_abort():
                    self._on_abort(lease)  # first: logging comes after, and can't hold this thread
                    self._log(
                        40,
                        "task %s: lease not renewed for %.1f s (2/3 of the lease); aborting its handler",
                        lease.task_id, now - lease.renewed_at, lease=lease,
                    )  # fmt: skip
                elif lease.take_redelivery(now):
                    self._on_abort(lease)
                if lease.running > 0 and not lease.final:
                    grace, given_up = _limits(lease)
                    late = _overdue(lease, now, grace, given_up)
                    if late is not None:
                        self._stuck(lease, late)
                    else:
                        for limit in (lease.expires, grace, given_up):
                            if limit is not None:
                                wake = min(wake, limit)
            self._rearm(wait=False)
            since = self._in_flight_since
            if since is not None and since != cut_for and time.monotonic() - since > self._call_timeout:
                cut_for = since
                self._cut()
                self._log(30, "lease renewal hung for %.1f s; closed its connection", time.monotonic() - since)
            time.sleep(max(0.0, min(_TICK_S, wake - time.monotonic())))

    def _stuck(self, lease: Lease, when: str) -> None:
        """User code of the attempt still runs when it must not any more."""
        why = (
            f"aborted: {lease.reason}"
            if lease.reason is not None
            else "it suspended"
            if lease.suspended_at is not None
            else lease.ending or "its handler has settled"
        )
        what = f"task {lease.task_id} (epoch {lease.epoch}): user code of this attempt is still running {when} ({why})"
        if self._on_stuck is not None:
            if not lease.stuck_logged:
                lease.stuck_logged = True
                self._on_stuck(what)
            return
        if self._stuck_handler == "exit":
            exit_now(
                f"{what}; ending the process (exit status {EXIT_STUCK_HANDLER}) so that it can't act once another"
                " worker can take the task over. Every other attempt in this process ends too; their leases expire"
            )
        if not lease.stuck_logged:
            lease.stuck_logged = True
            self._log(
                50, "%s; stuck_handler='warn': it keeps running unguarded, and another worker may take the task over",
                what, lease=lease,
            )  # fmt: skip

    def _exit_by(self, leases: list[Lease]) -> float | None:
        """When the backstop ends the process: half the margin after the earliest moment the
        watchdog would end it itself (the local deadline, the suspension grace, a given-up step
        body's deadline of an attempt whose user code runs); None when nothing would."""
        if self._stuck_handler != "exit" or self._on_stuck is not None:
            return None  # no backstop in a test's own process (``testing.worker``)
        out: float | None = None
        for lease in leases:
            if lease.running <= 0 or lease.final:
                continue
            for limit in (lease.expires, *_limits(lease)):
                if limit is not None:
                    backstop = limit + deadline_margin(lease.lease_s) / 2
                    out = backstop if out is None else min(out, backstop)
        return out

    def _changed(self, lease: Lease) -> None:
        """``lease.changed()``: what can move the backstop changed. A lease no longer watched is
        watched again when user code of its attempt starts anew (a callback of an attempt that has
        ended, say), unless its task is over; then the backstop is re-armed. User code running past
        one of its attempt's limits gets the watchdog's treatment here, in the thread making the
        change (review 5, F2): a piece started after the limit would otherwise arm the backstop for
        a moment already past, and its status 1 would beat the watchdog's 70."""
        if lease.running > 0 and not lease.final:
            with self._lock:
                self._leases.setdefault((lease.task_id, lease.epoch), lease)
            late = _overdue(lease, time.monotonic(), *_limits(lease))
            if late is not None:
                self._stuck(lease, late)  # ends the process, unless stuck_handler='warn'
        self._rearm()

    def _rearm(self, *, wait: bool = True) -> None:
        """Sets the backstop from the leases as they are now: computing when it must end the
        process and arming, moving or cancelling the timer accordingly is one step under the arm
        lock, so no computation is applied after a newer one (``_Backstop``). The changes that can
        move that moment wait for the lock; renewals and the watchdog's ticks don't, as whoever
        holds it sets the timer from the leases as they are then."""
        lock = self._arm_lock
        if not lock.acquire(timeout=-1 if wait else _TICK_S):
            return
        try:
            while True:
                _backstop.generation += 1
                generation = _backstop.generation
                at = self._exit_by(self.snapshot())
                if _backstop.generation != generation:
                    continue  # a newer computation ran meanwhile, re-entered: this one is stale
                failed = _backstop.want(self, at)
                if failed is not None:
                    self._log(30, "can't arm the faulthandler backstop for C code holding the GIL: %s", failed)
                if _backstop.generation == generation:
                    return
        finally:
            lock.release()

    def _quit(self) -> bool:
        """Renewal has stopped and no user code seemed to run: True if, checked again under the arm
        lock, none does; this keeper's backstop is then withdrawn and the watchdog ends."""
        with self._arm_lock:
            if any(lease.running > 0 for lease in self.snapshot()):
                return False
            _backstop.want(self, None)
            return True

    def _log(self, level: int, message: str, *args: Any, lease: Lease | None = None) -> None:
        """Logs from the watchdog without blocking it: the logging thread emits the record, as an
        event of ``lease``'s attempt when it is one (``Lease.log``)."""
        self._logs.put((lease, level, message, args))

    def _watch_then_end_log(self) -> None:
        """The watchdog thread: its loop, then the end of the logging thread, after its last record."""
        _vital(self._watch_loop)
        self._logs.put(None)

    def _log_loop(self) -> None:
        while True:
            item = self._logs.get()
            if item is None:
                return  # the watchdog has ended: nothing logs here any more
            lease, level, message, args = item
            try:
                if lease is not None:
                    lease.log(level, message, *args)
                else:
                    wlog.log(level, message, *args)
            except BaseException:  # noqa: BLE001, S110 - a log handler's failure is not the watchdog's
                pass

    def _cut(self) -> None:
        """Shuts the renewal socket down from this thread, which wakes the blocked renewer."""
        conn = self._conn
        if conn is None:
            return
        try:
            fd = os.dup(conn.pgconn.socket)
        except Exception:  # noqa: BLE001 - nothing to cut
            return
        sock = socket.socket(fileno=fd)
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        finally:
            sock.close()


def _limits(lease: Lease) -> tuple[float | None, float | None]:
    """A lease's limits besides its local deadline: the end of the suspension grace, and the
    earliest deadline of a step body its timeout gave up on, where they apply."""
    grace = lease.suspended_at + SUSPEND_GRACE_S if lease.suspended_at is not None else None
    return grace, lease.given_up_until()


def _overdue(lease: Lease, now: float, grace: float | None, given_up: float | None) -> str | None:
    """When, if at ``now`` user code of the lease's attempt may no longer run: past the suspension
    grace, the local lease deadline or a given-up step body's deadline. None while it may."""
    if grace is not None and now >= grace:
        return f"{SUSPEND_GRACE_S:g} s after the engine let go of its attempt"
    if now >= lease.expires:
        return "at its local lease deadline"
    if given_up is not None and now >= given_up:
        return "at the local deadline of a step body its timeout gave up on"
    return None


def exit_now(message: str, status: int = EXIT_STUCK_HANDLER) -> NoReturn:
    """Logs ``message`` at CRITICAL and ends the process at once with ``status``: no cleanup, no
    ``finally`` blocks, no atexit handlers. Logging takes locks a stuck thread may hold (a full
    stderr pipe, say) and log handlers can raise, so a backstop thread exits 20 ms later whatever
    happens. The faulthandler backstop is cancelled first, for good: this exit and its status win."""
    try:
        _backstop.end()
        threading.Thread(target=_exit_after, args=(0.02, status), name="ripresa-exit", daemon=True).start()
        wlog.critical("%s", message)
    finally:
        os._exit(status)


def _exit_after(seconds: float, status: int) -> None:
    time.sleep(seconds)
    os._exit(status)


def _vital(loop: Callable[[], None]) -> None:
    """Runs a keeper thread's loop; if it ever raises, the process exits at once: its leases would
    no longer be renewed, or no longer fenced."""
    try:
        loop()
    except BaseException as exc:  # noqa: BLE001 - whatever it is, the keeper is gone
        exit_now(
            f"the lease keeper's {threading.current_thread().name} thread failed ({describe(exc)}); ending the"
            f" process (exit status {EXIT_KEEPER_FAILED}): nothing would renew or fence its leases any more",
            EXIT_KEEPER_FAILED,
        )


def _token(token: Any) -> Any:
    return str(token) if isinstance(token, uuid.UUID) else token


def _uuid(value: Any) -> uuid.UUID | None:
    try:
        return uuid.UUID(str(value))
    except ValueError:
        return None
