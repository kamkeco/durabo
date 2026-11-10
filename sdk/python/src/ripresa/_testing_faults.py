"""``ripresa.testing``'s fault API (``_faults.py`` has the points and what each action does).

    testing.arm("transaction.commit_unanswered", "drop_answer")      # the next one, once
    testing.arm("checkpoint.before_write", "delay", seconds=0.5, at=3)
    testing.arm("after_claim", "hold"); ...; testing.release("after_claim")
    testing.disarm()                                                 # all of them

The ten boundary points fire through a testing observer: pass ``boundary=testing.fault_boundary``
to the worker (``testing.worker`` does by default). The SDK never reads ``RIPRESA_FAULTS`` itself;
a runner script that wants it calls ``testing.arm_from_env()``.
"""

from __future__ import annotations

import asyncio
import os
from typing import TYPE_CHECKING, Final, cast

from . import _faults
from ._faults import KILL_STATUS, POINTS, Action, Armed

if TYPE_CHECKING:
    from .testing import BoundaryInfo, BoundaryPoint, BoundarySignal

__all__ = [
    "FAULT_POINTS",
    "KILL_STATUS",
    "Armed",
    "arm",
    "arm_from_env",
    "disarm",
    "fault_boundary",
    "fired",
    "release",
]

FAULT_POINTS: Final = POINTS


def arm(
    point: str,
    action: Action,
    *,
    at: int = 1,
    times: int = 1,
    seconds: float = 0.0,
    error: BaseException | None = None,
) -> Armed:
    """Arms ``action`` at ``point`` for the process, replacing what was armed there: it fires the
    ``at``-th time the point is reached, and the ``times - 1`` times after. ``seconds`` is a delay's;
    ``error`` is what ``raise`` raises (default: a lost connection)."""
    return _faults.arm(Armed(point, action, at=at, times=times, seconds=seconds, error=error))


def release(point: str) -> None:
    """Lets every attempt held at ``point`` go on (the fault stays armed)."""
    armed = _faults.ARMED
    fault = armed.get(point) if armed is not None else None
    if fault is not None:
        fault.released.set()


def disarm(point: str | None = None) -> None:
    """Disarms ``point``, or every point; anything held is released."""
    _faults.disarm(point)


def fired(point: str) -> int:
    """How many times the fault armed at ``point`` has fired (0 if none is armed)."""
    armed = _faults.ARMED
    fault = armed.get(point) if armed is not None else None
    return fault.fired if fault is not None else 0


def arm_from_env(variable: str = "RIPRESA_FAULTS") -> list[Armed]:
    """Arms what ``variable`` lists, ``point:action[@at][*times][=seconds]`` separated by commas
    (``transaction.commit_unanswered:drop_answer@3``): for E15's workbench, which calls it in its own
    runner script. Raises ``ValueError`` naming an entry it can't read."""
    out: list[Armed] = []
    for entry in (part.strip() for part in os.environ.get(variable, "").split(",")):
        if not entry:
            continue
        point, sep, rest = entry.partition(":")
        if not sep:
            raise ValueError(f"{variable}: {entry!r} isn't point:action")
        rest, _, seconds = rest.partition("=")
        rest, _, times = rest.partition("*")
        action, _, at = rest.partition("@")
        try:
            action_ = cast("Action", action)  # arm checks it
            out.append(arm(point, action_, at=int(at or 1), times=int(times or 1), seconds=float(seconds or 0)))
        except ValueError as exc:
            raise ValueError(f"{variable}: {entry!r}: {exc}") from None
    return out


async def fault_boundary(point: BoundaryPoint, info: BoundaryInfo, signal: BoundarySignal) -> None:
    """A testing observer (``boundary=``) that does what is armed at the ten boundary points: ``hold``
    until released or until the attempt may no longer act, ``delay``, ``raise`` and ``drop_answer``
    (the observer raises: the attempt stops as at a shutdown), ``kill``."""
    if _faults.ARMED is None:
        return
    fault = _faults.take(point)
    if fault is None:
        return
    if fault.action == "hold":
        while not fault.released.is_set() and not signal.aborted:
            await asyncio.sleep(0.01)
    elif fault.action == "delay":
        await asyncio.sleep(fault.seconds)
    elif fault.action == "kill":
        os._exit(KILL_STATUS)
    else:
        raise _faults.error(fault)
