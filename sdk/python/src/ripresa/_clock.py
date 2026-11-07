"""The SDK's one clock (E12's testing kit, E15's virtual time; Python round 15).

Every timing decision of an ``App`` and its worker about a lease, a renewal, a step's retry back-off,
``result()``'s polling and the engine's own clock goes through the app's ``Clock``: ``now()``
(monotonic seconds), ``sleep``/``sleep_sync``, ``wait_event`` and ``deadline``. By default it is
``REAL``, which is ``time.monotonic()``, ``asyncio.sleep()`` and ``time.sleep()`` one method call
away. ``ripresa.testing.VirtualClock`` replaces it on one ``App`` (never process-wide), and then:

- the engine follows it: each SDK-owned connection gets ``ripresa.fake_now`` set to the clock's wall
  instant before its next engine call whenever the clock moved since that connection last set it
  (``sync_fake_now``: the pools' checkout, the renewal connection and the listener's session). The
  engine honours the setting on a test install only (``ripresa.fake_now()``, 000_schemas.sql), so the
  statement that sets it asks the installation too (PY16-B2): a pooler can't route the two apart, a
  reinstall is seen at the connection's next sync, and nothing is cached across connections. A
  database that isn't a test install raises ``NotATestInstall`` (a ``RipresaError``) and sets
  nothing; ``_test_install`` asks once more before a worker's first claim and before ``migrate``;
- the SDK's sleeps on it end only when the test moves the clock (``advance``/``set``), in deadline
  order, from any thread.

Real on purpose, with either clock: libpq's and PostgreSQL's own timers (connect timeout, keepalives,
TCP user timeout, ``statement_timeout``, ``lock_timeout``), the worker's I/O cadences (claim polling,
``tick``, the listener's reconnects and pings, health), so a worker under a stopped clock still claims
what is due, and step and transaction ``timeout=`` on user code, which bound real work.
"""

from __future__ import annotations

import asyncio
import heapq
import itertools
import threading
import time
import weakref
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar

import psycopg
from psycopg.types.json import Jsonb

from ._conn import PROTOCOL
from ._errors import NotATestInstall, ProtocolMismatch
from ._hello import CLIENT, accept, greeted, mismatch, refuse

__all__ = ["REAL", "Clock", "VirtualClock", "refusal", "sync_fake_now", "sync_fake_now_sync"]

# One statement: hello (the protocol check, and the installation's test_install flag) and the
# setting, set to the clock's instant on a test install only (PY16-B2).
_SYNC_FAKE_NOW = (
    "select h.test_install is true,"
    " set_config('ripresa.fake_now', case when h.test_install then %s else '' end, false)"
    " from ripresa_v1.hello(%s, %s) as h"
)
_NO_ENGINE = frozenset({"42883", "3F000"})  # no ripresa_v1.hello: no installation


def refusal(installed: bool) -> NotATestInstall:
    """The error of an App on a virtual clock against a database that isn't a test install."""
    why = (
        "the database has no Ripresa installation"
        if not installed
        else "the installation isn't a test install (ripresa.installation.test_install is false)"
    )
    return NotATestInstall(
        f"this App runs on a virtual clock (ripresa.testing.VirtualClock), and {why}: the engine ignores"
        " ripresa.fake_now there while the App's leases would follow the virtual clock, so the engine would"
        " reclaim leases whose handlers still run. Use a virtual clock against a test install only"
        " (installed with ripresa.install_test=on, as the pytest plugin's template is)"
    )


def _translated(exc: psycopg.Error) -> BaseException:
    found = mismatch(exc)
    if found is not None:
        return found
    return refusal(False) if exc.sqlstate in _NO_ENGINE else exc


class Clock:
    """The real clock: monotonic seconds, real sleeps. Stateless; ``REAL`` is the one instance."""

    __slots__ = ("__weakref__",)
    virtual: ClassVar[bool] = False

    def now(self) -> float:
        return time.monotonic()

    def deadline(self, seconds: float) -> float:
        return self.now() + seconds

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)

    def sleep_sync(self, seconds: float) -> None:
        time.sleep(seconds)

    def wait_event(self, event: threading.Event, seconds: float) -> bool:
        """``event.wait(seconds)`` on this clock: True once the event is set."""
        return event.wait(seconds)

    @property
    def generation(self) -> int:
        return 0

    def fake_now(self) -> str:
        """The engine's ``ripresa.fake_now`` for this clock ('' for real time)."""
        return ""


REAL: Clock = Clock()


class VirtualClock(Clock):
    """Time moved only by the test: ``advance(seconds)`` and ``set(when)``.

    Install it on an ``App`` (``ripresa.testing.install_clock(app, clock)``) before the app opens a
    connection or makes a worker. ``now()`` starts at the process's monotonic time when the clock is
    made, and ``wall`` at ``start`` (default: the real time then, UTC); both stay put until moved.
    Thread-safe: sync handlers and the lease keeper's threads sleep on it too.

    It never moves backward (PY16-B1): ``set`` to an instant earlier than ``wall`` raises
    ``ValueError``, before and after any use, and every ``advance`` and forward ``set`` moves
    ``wall`` and ``now()`` by the same amount, so the engine's time and the worker's local deadlines
    never part. A database clock that jumps back under running workers is a fault for E15's fault
    injection, not something the testing clock does."""

    __slots__ = ("_gen", "_lock", "_mono", "_seq", "_sleepers", "_wall")
    virtual: ClassVar[bool] = True

    def __init__(self, start: datetime | None = None) -> None:
        when = start if start is not None else datetime.now(UTC)
        if when.tzinfo is None:
            raise ValueError("VirtualClock: start must be timezone-aware")
        self._lock = threading.Lock()
        self._mono = time.monotonic()
        self._wall = when.astimezone(UTC)
        self._gen = 1
        self._seq = itertools.count()
        # (when, order, wake, internal): internal sleeps are the SDK's own cadences (the keeper's),
        # which ``next_due`` doesn't count, so a drain doesn't move the clock for them.
        self._sleepers: list[tuple[float, int, Callable[[], None], bool]] = []

    # -- reading --------------------------------------------------------------------------------

    def now(self) -> float:
        return self._mono

    @property
    def wall(self) -> datetime:
        """The virtual wall-clock instant (UTC), which the engine sees as its ``now()``."""
        return self._wall

    @property
    def generation(self) -> int:
        """Changes whenever the clock moves; connections compare it with the one they last set."""
        return self._gen

    def fake_now(self) -> str:
        return self._wall.isoformat(timespec="microseconds")

    def next_due(self) -> float | None:
        """Seconds until the earliest sleep of user code on this clock ends (a step's retry
        back-off, say), or None when none sleeps."""
        with self._lock:
            due = [at for at, _, _, internal in self._sleepers if not internal]
            return max(0.0, min(due) - self._mono) if due else None

    # -- moving ---------------------------------------------------------------------------------

    def advance(self, seconds: float | timedelta) -> datetime:
        """Moves the wall clock and ``now()`` forward by ``seconds``; ends every sleep now due,
        earliest first. Returns ``wall``."""
        s = seconds.total_seconds() if isinstance(seconds, timedelta) else float(seconds)
        if not s >= 0:
            raise ValueError("VirtualClock.advance: seconds must be 0 or more")
        with self._lock:
            self._move(self._wall + timedelta(seconds=s))
            due = self._due()
        for wake in due:
            wake()
        return self._wall

    def set(self, when: datetime) -> datetime:
        """Sets the wall instant, which the engine sees, and moves ``now()`` by as much; what is
        then due ends. ``when`` earlier than ``wall`` raises ``ValueError`` and moves nothing: the
        clock never goes backward (PY16-B1)."""
        if when.tzinfo is None:
            raise ValueError("VirtualClock.set: when must be timezone-aware")
        target = when.astimezone(UTC)
        with self._lock:
            if target < self._wall:
                raise ValueError(
                    f"VirtualClock.set: {target.isoformat()} is earlier than the clock's {self._wall.isoformat()}:"
                    " a virtual clock never moves backward (start it where the test begins)"
                )
            self._move(target)
            due = self._due()
        for wake in due:
            wake()
        return self._wall

    def _move(self, when: datetime) -> None:
        """Under the lock: ``wall`` forward to ``when``, and ``now()`` by the same amount."""
        self._mono += (when - self._wall).total_seconds()
        self._wall = when
        self._gen += 1

    def _due(self) -> list[Callable[[], None]]:
        out: list[Callable[[], None]] = []
        while self._sleepers and self._sleepers[0][0] <= self._mono:
            out.append(heapq.heappop(self._sleepers)[2])
        return out

    def _register(self, at: float, wake: Callable[[], None], internal: bool = False) -> bool:
        """Adds a sleeper; False (not added) when ``at`` has come already."""
        with self._lock:
            if at <= self._mono:
                return False
            heapq.heappush(self._sleepers, (at, next(self._seq), wake, internal))
            return True

    # -- sleeping -------------------------------------------------------------------------------

    async def sleep(self, seconds: float) -> None:
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[None] = loop.create_future()

        def wake() -> None:
            loop.call_soon_threadsafe(_resolve, fut)

        if not self._register(self._mono + max(0.0, seconds), wake):
            await asyncio.sleep(0)
            return
        await fut

    def sleep_sync(self, seconds: float) -> None:
        woke = threading.Event()
        if self._register(self._mono + max(0.0, seconds), woke.set):
            woke.wait()

    def wait_event(self, event: threading.Event, seconds: float) -> bool:
        woke = threading.Event()
        if not self._register(self._mono + max(0.0, seconds), woke.set, internal=True):
            return event.is_set()
        while not woke.is_set():
            if event.wait(0.01):  # the stop event is real: polled every 10 ms of real time
                return True
        return event.is_set()


def _resolve(fut: asyncio.Future[None]) -> None:
    if not fut.done():
        fut.set_result(None)


# Per clock, the generation each connection last set (weak on both: a closed connection drops out).
_seen: weakref.WeakKeyDictionary[Clock, weakref.WeakKeyDictionary[Any, int]] = weakref.WeakKeyDictionary()
_seen_lock = threading.Lock()


def _stale(clock: Clock, conn: Any) -> bool:
    if not clock.virtual:
        return False
    with _seen_lock:
        conns = _seen.setdefault(clock, weakref.WeakKeyDictionary())
        return conns.get(conn) != clock.generation


def _mark(clock: Clock, conn: Any, generation: int) -> None:
    with _seen_lock:
        _seen.setdefault(clock, weakref.WeakKeyDictionary())[conn] = generation


async def sync_fake_now(clock: Clock, conn: Any) -> None:
    """Sets ``ripresa.fake_now`` on an async connection if the clock moved since it last did, in the
    statement that asks whether the installation is a test install; raises ``NotATestInstall``
    (nothing set) when it isn't, ``ProtocolMismatch`` on ``RP002``. The setting is session-wide and
    committed (a rolled-back transaction would undo it)."""
    if not _stale(clock, conn):
        return
    generation = clock.generation
    try:
        row = await (await conn.execute(_SYNC_FAKE_NOW, (clock.fake_now(), PROTOCOL, Jsonb(CLIENT)))).fetchone()
    except psycopg.Error as exc:
        found = _translated(exc)
        if not conn.autocommit and not conn.closed:
            await conn.rollback()
        if found is exc:
            raise
        raise found from None
    if not conn.autocommit:
        await conn.commit()
    if row is None or row[0] is not True:
        raise refusal(True)
    greeted(conn)  # hello answered on it
    _mark(clock, conn, generation)


def sync_fake_now_sync(clock: Clock, conn: Any) -> None:
    """``sync_fake_now`` for a sync connection."""
    if not _stale(clock, conn):
        return
    generation = clock.generation
    try:
        row = conn.execute(_SYNC_FAKE_NOW, (clock.fake_now(), PROTOCOL, Jsonb(CLIENT))).fetchone()
    except psycopg.Error as exc:
        found = _translated(exc)
        if not conn.autocommit and not conn.closed:
            conn.rollback()
        if found is exc:
            raise
        raise found from None
    if not conn.autocommit:
        conn.commit()
    if row is None or row[0] is not True:
        raise refusal(True)
    greeted(conn)
    _mark(clock, conn, generation)


def pool_check(clock: Clock) -> Callable[[Any], Any] | None:
    """An async pool's ``check`` for this clock: None (nothing at checkout) for the real one. A
    refusal is recorded for the checkout's ``greet`` to raise: raised here, the pool would only try
    other connections until its timeout."""
    if not clock.virtual:
        return None

    async def check(conn: Any) -> None:
        try:
            await sync_fake_now(clock, conn)
        except (NotATestInstall, ProtocolMismatch) as exc:
            refuse(conn, exc)
            return
        accept(conn)

    return check


def pool_check_sync(clock: Clock) -> Callable[[Any], None] | None:
    """``pool_check`` for a sync pool."""
    if not clock.virtual:
        return None

    def check(conn: Any) -> None:
        try:
            sync_fake_now_sync(clock, conn)
        except (NotATestInstall, ProtocolMismatch) as exc:
            refuse(conn, exc)
            return
        accept(conn)

    return check
