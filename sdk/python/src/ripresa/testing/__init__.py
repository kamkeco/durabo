"""Ripresa's testing observer: ``boundary(point, info, signal)``, a public, typed API for tests.

Pass one to a worker, ``app.worker(..., boundary=observer)``, and the worker awaits it at fixed
points of each attempt, on that attempt's own path: renewals, claims, ``tick`` and other attempts
never wait for it, so a slow observer delays its own attempt and nothing else (it can let the lease
expire, which is what a test holding an attempt at a point wants). Without one the worker awaits and
allocates nothing for it. The conformance suite's runner reports its kill points from it
(conformance/runner-protocol.md, "The SDK testing observer").

The points, in the order an attempt passes them, and what has committed when each is reached:

- ``worker_ready``: once per worker, after it registered, before its first claim (no task).
- ``after_claim``: the claim returned the task (a new epoch and lease), before its history is read.
- ``after_checkpoint``: a step's checkpoint answered ``stored`` or ``exists`` (its value, or a
  failure the handler caught, flushed before the next operation or the completion), or a
  transactional step's transaction committed.
- ``before_sleep``, ``after_sleep``: around the ``sleep`` call; ``after_sleep`` once it answered,
  with ``outcome`` (``suspended``, ``cancelled``, ``quarantined`` or ``elapsed``) and ``replayed``
  (a sleep the history holds, replayed before its wake time).
- ``before_complete``, ``after_complete``: the handler returned, its caught failures flushed, its
  history checked, its result encoded; after, ``complete`` answered.
- ``before_fail``, ``after_fail``: the same around ``fail``, its error report built.
- ``attempt_ended``: last, once per attempt, whatever ended it, with ``outcome`` (``completed``,
  ``failed``, ``suspended``, ``lease_lost``, ``cancelled``, ``released``, ``quarantined`` or
  ``aborted``): every call of the attempt has been answered or abandoned, and the SDK sends nothing
  more for it.

``signal`` aborts when the attempt may no longer act: its lease lost (a renewal said so, a call
answered ``lease_lost``, or the local deadline passed), its task's cancellation reached the worker,
or the worker stopped it (``worker_ready``'s: once the worker is stopping). A hold then ends: the
worker cancels the observer, and what it started, if still running, and carries on with its stop
handling (acknowledge, release, or nothing after a lost lease) once all of it has ended, never with
the operation that came next. An observer that raises, while it is called (before it returns an
awaitable) or while it is awaited, is the test's error, not the task's: it is logged, and the
attempt stops as at a shutdown, its lease released, nothing charged.

The observer, and every task or default-executor job it starts, is user code of the attempt it is
called for, tracked like its handler (STATUS: a testing observer's work is part of the attempt):
once the signal aborts it is cancelled, again every 100 ms, and the attempt neither releases nor
forgets its lease until it has ended. The lease-deadline exit rule covers it: still running at the
attempt's local lease deadline, it ends the process (``stuck_handler="exit"``, the default), or
runs on unguarded and is still waited for (``"warn"``). An observer that ignores its signal and
its cancellation can't outlive the lease, nor act beside the task's next attempt.

``info`` names the attempt and the operation: never a payload, a value, a result, an error's
content or a lease token.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal, Protocol

from .._clock import AttemptRunning, VirtualClock
from .._testing_faults import (
    FAULT_POINTS,
    KILL_STATUS,
    Armed,
    arm,
    arm_from_env,
    disarm,
    fault_boundary,
    fired,
    release,
)
from .._testing_worker import InProcessWorker, StuckHandler, worker
from ._history import Record, assert_once, history

if TYPE_CHECKING:
    from .._app import App

__all__ = [
    "FAULT_POINTS",
    "KILL_STATUS",
    "Armed",
    "AttemptRunning",
    "Boundary",
    "BoundaryInfo",
    "BoundaryPoint",
    "BoundarySignal",
    "InProcessWorker",
    "Record",
    "StuckHandler",
    "VirtualClock",
    "arm",
    "arm_from_env",
    "assert_once",
    "disarm",
    "fault_boundary",
    "fired",
    "history",
    "install_clock",
    "release",
    "worker",
]


def install_clock(app: App, clock: VirtualClock) -> VirtualClock:
    """Puts ``app`` and every worker made from it on ``clock`` (``ripresa._clock``): the engine of a
    test install follows it, through ``ripresa.fake_now`` on each of the app's connections. The SDK's
    own timers (leases, renewals, the local lease deadline, retry back-offs, ``result()``'s timeout)
    stay real. Only this app: another one in the process keeps its own clock. Install it before the
    app opens a connection or makes a worker; returns the clock."""
    app.clock = clock  # refused once the app has opened a pool
    return clock


BoundaryPoint = Literal[
    "worker_ready",
    "after_claim",
    "after_checkpoint",
    "before_sleep",
    "after_sleep",
    "before_complete",
    "after_complete",
    "before_fail",
    "after_fail",
    "attempt_ended",
]


@dataclass(frozen=True)
class BoundaryInfo:
    """Where an attempt is: its task and epoch (None at ``worker_ready``) and, where they apply, the
    operation's ``seq``, ``kind`` and ``name``, whether it is ``replayed``, and an ``outcome``."""

    task_id: uuid.UUID | None = None
    epoch: int | None = None
    seq: int | None = None
    kind: str | None = None
    name: str | None = None
    replayed: bool | None = None
    outcome: str | None = None


class BoundarySignal:
    """Aborts once the attempt may no longer act; ``reason`` says why (``lost``, ``deadline``,
    ``cancel_requested`` or ``stopping``), None until then."""

    __slots__ = ("_reason",)

    def __init__(self, reason: Callable[[], str | None]) -> None:
        self._reason = reason

    @property
    def reason(self) -> str | None:
        return self._reason()

    @property
    def aborted(self) -> bool:
        return self._reason() is not None

    async def wait(self) -> str:
        """Returns the reason once the signal has aborted."""
        while True:
            reason = self._reason()
            if reason is not None:
                return reason
            await asyncio.sleep(0.02)


class Boundary(Protocol):
    """The observer: an async function, or any callable returning an awaitable."""

    def __call__(self, point: BoundaryPoint, info: BoundaryInfo, signal: BoundarySignal) -> Awaitable[None]: ...


# How the worker awaits an observer at a point is the worker's own: ripresa._hold.
