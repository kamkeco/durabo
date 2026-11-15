"""The engine's clock for tests (E12's testing kit, E15's virtual time; Python rounds 15 and 18).

An ``App``'s ``clock`` is ``REAL`` by default. ``ripresa.testing.VirtualClock`` replaces it on one
``App`` (never process-wide), and then it moves **the engine's time only**: each SDK-owned connection
gets ``ripresa.fake_now`` set to the clock's wall instant before its next engine call whenever the
clock moved since that connection last set it (``sync_fake_now``: the pools' checkout, the renewal
connection and the listener's session). The engine honours the setting on a test install only
(``ripresa.fake_now()``, 000_schemas.sql), so the statement that sets it asks the installation too
(PY16-B2): a pooler can't route the two apart, a reinstall is seen at the connection's next sync, and
nothing is cached across connections. A database that isn't a test install raises
``NotATestInstall`` (a ``RipresaError``) and sets nothing; ``_test_install`` asks once more before a
worker's first claim and before ``migrate``.

The SDK's own timers are always real monotonic time, whatever the app's clock (Python round 18, the
coordinator's decision after PY17-B1 and PY17-B2): the lease renewal cadence, the local lease
deadline and the watchdog, the stuck-handler exit, the late-claim rule, step retry back-offs,
``result()``'s timeout, claim polling, back-offs, ``tick``, the listener's reconnects and health. So a
worker's leases follow the same time as an engine that runs in real time (a production install
ignores ``fake_now``), and a virtual clock that stands still never freezes them.
"""

from __future__ import annotations

import asyncio
import contextlib
import threading
import time
import weakref
from collections.abc import AsyncGenerator, Callable
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar, Protocol

import psycopg
from psycopg.types.json import Jsonb

from ._conn import PROTOCOL
from ._errors import NotATestInstall, ProtocolMismatch, RipresaError
from ._hello import CLIENT, accept, greeted, mismatch, refuse

__all__ = ["REAL", "AttemptRunning", "Clock", "Held", "VirtualClock", "refusal", "sync_fake_now", "sync_fake_now_sync"]

# One statement: hello (the protocol check, and the installation's test_install flag) and the
# setting, set to the clock's instant on a test install only (PY16-B2).
_SYNC_FAKE_NOW = (
    "select h.test_install is true,"
    " set_config('ripresa.fake_now', case when h.test_install then %s else '' end, false)"
    " from ripresa_v1.hello(%s, %s) as h"
)
_NO_ENGINE = frozenset({"42883", "3F000"})  # no ripresa_v1.hello: no installation
_SETTLE_S = 0.5  # real seconds a move waits for attempts already ending before it refuses


def refusal(installed: bool) -> NotATestInstall:
    """The error of an App on a virtual clock against a database that isn't a test install."""
    why = (
        "the database has no Ripresa installation"
        if not installed
        else "the installation isn't a test install (ripresa.installation.test_install is false)"
    )
    return NotATestInstall(
        f"this App runs on a virtual clock (ripresa.testing.VirtualClock), and {why}: the engine ignores"
        " ripresa.fake_now there, so the clock can't move its time, and a test on this App would run"
        " against a database that may be production. Use a virtual clock against a test install only"
        " (installed with ripresa.install_test=on, as the pytest plugin's template is)"
    )


def _translated(exc: psycopg.Error) -> BaseException:
    found = mismatch(exc)
    if found is not None:
        return found
    return refusal(False) if exc.sqlstate in _NO_ENGINE else exc


class Clock:
    """The engine's real clock: ``ripresa.fake_now`` stays unset. Stateless; ``REAL`` is the one
    instance."""

    __slots__ = ("__weakref__",)
    virtual: ClassVar[bool] = False

    @property
    def generation(self) -> int:
        """Internal: changes whenever the clock moves; connections compare it with the one they last set."""
        return 0

    def fake_now(self) -> str:
        """Internal: the engine's ``ripresa.fake_now`` for this clock ('' for real time)."""
        return ""

    # A worker's claims, each from before its connection's checkout to its leases being recorded:
    # a VirtualClock holds them back while it moves (``VirtualClock.advance``). Free on this one.

    def enter_claim(self) -> bool:
        """Internal: true when a claim may start now (``leave_claim`` once it has recorded its leases)."""
        return True

    def leave_claim(self) -> None:
        """Internal: a claim ``enter_claim`` let in has recorded its leases (or failed)."""

    def attach(self, worker: Held) -> None:
        """Internal: a worker of an App on this clock starts running (``detach`` when it has stopped)."""

    def detach(self, worker: Held) -> None:
        """Internal: the worker ``attach`` named has stopped."""


class Held(Protocol):
    """What a VirtualClock asks a worker before it moves: the attempts whose code may still run."""

    def held_attempts(self) -> list[str]: ...


class AttemptRunning(RipresaError):
    """``VirtualClock.advance``/``set`` refused to move the engine's time: an attempt of a worker on
    this clock holds a lease, or its code still runs. Virtual time moves only between attempts."""


REAL: Clock = Clock()


class VirtualClock(Clock):
    """The engine's time, moved only by the test: ``advance(seconds)`` and ``set(when)``.

    Install it on an ``App`` (``ripresa.testing.install_clock(app, clock)``) before the app opens a
    connection or makes a worker. ``wall`` starts at ``start`` (default: the real time then, UTC) and
    stays put until moved; the engine of a test install sees it as its ``now()``. The SDK's own
    timers never follow it: they are real monotonic time (see the module's docstring). Thread-safe.

    It never moves while an attempt runs (Python round 18, PY17-B2): ``advance`` and ``set`` are
    coroutines that hold back new claims of every worker of the clock's Apps in this process, wait
    for the claims in flight to come back, and raise ``AttemptRunning``, naming the attempts, when
    any holds a lease or still runs code; otherwise they move the engine's time, then let claims go
    on. So no lease is held when the engine's time jumps, and an attempt's code sees real time.

    It never moves backward (PY16-B1): ``set`` to an instant earlier than ``wall`` raises
    ``ValueError`` and moves nothing. A database clock that jumps back under running workers is a
    fault for E15's fault injection, not something the testing clock does."""

    __slots__ = ("_claiming", "_gen", "_lock", "_moving", "_wall", "_workers")
    virtual: ClassVar[bool] = True

    def __init__(self, start: datetime | None = None) -> None:
        when = start if start is not None else datetime.now(UTC)
        if when.tzinfo is None:
            raise ValueError("VirtualClock: start must be timezone-aware")
        self._lock = threading.Lock()
        self._wall = when.astimezone(UTC)
        self._gen = 1
        self._claiming = 0  # claims between enter_claim and leave_claim
        self._moving = 0  # moves in progress: no claim enters meanwhile
        self._workers: weakref.WeakSet[Held] = weakref.WeakSet()

    # -- reading --------------------------------------------------------------------------------

    @property
    def wall(self) -> datetime:
        """The virtual wall-clock instant (UTC), which the engine sees as its ``now()``."""
        return self._wall

    @property
    def generation(self) -> int:
        """Internal: changes whenever the clock moves; connections compare it with the one they last set."""
        return self._gen

    def fake_now(self) -> str:
        return self._wall.isoformat(timespec="microseconds")

    def running(self) -> list[str]:
        """Internal: the attempts of this clock's workers that hold a lease or still run code, named."""
        return [what for worker in list(self._workers) for what in worker.held_attempts()]

    # -- moving ---------------------------------------------------------------------------------

    async def advance(self, seconds: float | timedelta, *, timeout: float = 30.0) -> datetime:
        """Moves the engine's wall clock forward by ``seconds``, between attempts only (see the
        class's docstring): ``AttemptRunning`` while one runs. ``timeout`` (real seconds) bounds the
        wait for claims in flight. Returns ``wall``."""
        s = seconds.total_seconds() if isinstance(seconds, timedelta) else float(seconds)
        if not s >= 0:
            raise ValueError("VirtualClock.advance: seconds must be 0 or more")
        async with self._still("advance", timeout):
            with self._lock:
                self._move(self._wall + timedelta(seconds=s))
        return self._wall

    async def set(self, when: datetime, *, timeout: float = 30.0) -> datetime:
        """Sets the wall instant, which the engine sees, between attempts only, as ``advance``.
        ``when`` earlier than ``wall`` raises ``ValueError`` and moves nothing: the clock never goes
        backward (PY16-B1)."""
        if when.tzinfo is None:
            raise ValueError("VirtualClock.set: when must be timezone-aware")
        target = when.astimezone(UTC)
        self._not_back(target)
        async with self._still("set", timeout):
            with self._lock:
                self._not_back(target)
                self._move(target)
        return self._wall

    def _not_back(self, target: datetime) -> None:
        if target < self._wall:
            raise ValueError(
                f"VirtualClock.set: {target.isoformat()} is earlier than the clock's {self._wall.isoformat()}:"
                " a virtual clock never moves backward (start it where the test begins)"
            )

    @contextlib.asynccontextmanager
    async def _still(self, what: str, timeout: float) -> AsyncGenerator[None]:
        """Holds back new claims, waits for those in flight, refuses while an attempt runs."""
        with self._lock:
            self._moving += 1
        try:
            give_up = time.monotonic() + timeout
            while True:
                with self._lock:
                    claiming = self._claiming
                if claiming == 0:
                    break
                if time.monotonic() > give_up:
                    raise TimeoutError(f"VirtualClock.{what}: {claiming} claims still in flight after {timeout:g} s")
                await asyncio.sleep(0.005)
            # An attempt whose outcome the engine has just recorded gets a moment to end here too (a
            # test that saw its task succeed may advance at once); one that holds on is refused.
            held = self.running()
            settle = time.monotonic() + _SETTLE_S
            while held and time.monotonic() < settle:
                await asyncio.sleep(0.01)
                held = self.running()
            if held:
                raise AttemptRunning(
                    f"VirtualClock.{what}: the engine's time doesn't move while an attempt runs, and"
                    f" {'; '.join(held)}. Let it end first (drain(), until()); lease expiry and renewal are"
                    " tested with a short real lease or the fault points, not with virtual time"
                )
            yield
        finally:
            with self._lock:
                self._moving -= 1

    def _move(self, when: datetime) -> None:
        """Under the lock: ``wall`` forward to ``when`` (computed by the caller, so an overflow
        raises before anything moves)."""
        self._wall = when
        self._gen += 1

    # -- the workers' side ------------------------------------------------------------------------

    def enter_claim(self) -> bool:
        with self._lock:
            if self._moving:
                return False
            self._claiming += 1
            return True

    def leave_claim(self) -> None:
        with self._lock:
            self._claiming -= 1

    def attach(self, worker: Held) -> None:
        self._workers.add(worker)

    def detach(self, worker: Held) -> None:
        self._workers.discard(worker)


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
