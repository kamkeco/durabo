"""Named fault points (E12's testing kit, E15's kill points; Python round 15, item 3).

Each place where a test may break the SDK's I/O has a stable name; ``ripresa.testing.arm`` arms an
action on one. Nothing reads the environment: E15's workbench calls ``ripresa.testing.arm_from_env()``
in its own runner script, so a production process with a stray variable arms nothing. Unarmed, a
point costs one ``None`` check (``ARMED``).

Engine-call points, where each fires:

- ``claim.sent``: a claim answered; the action runs before the SDK reads the answer.
- ``checkpoint.before_write``: before a step's ``put_checkpoint`` is sent.
- ``checkpoint.committed_unanswered``: ``put_checkpoint`` committed; before its answer is read.
- ``transaction.before_commit``: a transactional step's checkpoint is written; before its COMMIT.
- ``transaction.commit_unanswered``: that COMMIT succeeded; before the SDK learns so.
- ``renew.answer_lost``: a renewal answered; before the keeper reads the answer.
- ``complete.before_send``: before an attempt's ``complete`` is sent.
- ``listener.dropped``: before a call on the listener's session.

Actions: ``hold`` (until ``testing.release(name)``), ``raise`` (the given exception, by default a
lost connection: ``psycopg.OperationalError`` without an SQLSTATE), ``drop_answer`` (a lost
connection after the server did what it was asked: the in-doubt paths of section 6 rule 5 and item
19), ``delay`` (real seconds) and ``kill`` (``os._exit(137)``, as a SIGKILL would end it). A fault
fires at the ``at``-th time its point is reached, ``times`` times in a row.
"""

from __future__ import annotations

import asyncio
import os
import threading
from dataclasses import dataclass, field
from typing import Final, Literal

import psycopg

ENGINE_POINTS: Final = (
    "claim.sent",
    "checkpoint.before_write",
    "checkpoint.committed_unanswered",
    "transaction.before_commit",
    "transaction.commit_unanswered",
    "renew.answer_lost",
    "complete.before_send",
    "listener.dropped",
)
BOUNDARY_POINTS: Final = (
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
)
POINTS: Final = ENGINE_POINTS + BOUNDARY_POINTS
Action = Literal["hold", "raise", "drop_answer", "delay", "kill"]
ACTIONS: Final = ("hold", "raise", "drop_answer", "delay", "kill")
KILL_STATUS: Final = 137


@dataclass
class Armed:
    """One armed fault; ``hits`` counts the times its point was reached, ``fired`` its firings."""

    point: str
    action: Action
    at: int = 1
    times: int = 1
    seconds: float = 0.0
    error: BaseException | None = None
    hits: int = 0
    fired: int = 0
    released: threading.Event = field(default_factory=threading.Event)


ARMED: dict[str, Armed] | None = None
_lock = threading.Lock()


def arm(fault: Armed) -> Armed:
    global ARMED
    if fault.point not in POINTS:
        raise ValueError(f"no fault point named {fault.point!r}; the points: {', '.join(POINTS)}")
    if fault.action not in ACTIONS:
        raise ValueError(f"no fault action {fault.action!r}; the actions: {', '.join(ACTIONS)}")
    if fault.at < 1 or fault.times < 1:
        raise ValueError("a fault fires from its at-th hit (1 or more), times times (1 or more)")
    with _lock:
        armed = dict(ARMED or {})
        armed[fault.point] = fault
        ARMED = armed  # pyright: ignore[reportConstantRedefinition] - the registry, swapped whole
    return fault


def disarm(point: str | None = None) -> None:
    global ARMED
    with _lock:
        if ARMED is None:
            return
        armed = {} if point is None else {k: v for k, v in ARMED.items() if k != point}
        for fault in ARMED.values():
            if point is None or fault.point == point:
                fault.released.set()  # nothing stays held
        ARMED = armed or None  # pyright: ignore[reportConstantRedefinition]


def take(point: str) -> Armed | None:
    """Counts a hit of ``point``; the fault armed there if it fires now."""
    with _lock:
        fault = ARMED.get(point) if ARMED is not None else None
        if fault is None:
            return None
        fault.hits += 1
        if fault.hits < fault.at or fault.fired >= fault.times:
            return None
        fault.fired += 1
        return fault


def error(fault: Armed) -> BaseException:
    if fault.action == "raise" and fault.error is not None:
        return fault.error
    what = "the server's answer was dropped" if fault.action == "drop_answer" else "the connection was lost"
    return psycopg.OperationalError(f"ripresa fault {fault.point}: {what}")


async def fire(point: str) -> None:
    """At an async point: does what is armed there, if anything is due."""
    fault = take(point)
    if fault is None:
        return
    if fault.action == "hold":
        while not fault.released.is_set():
            await asyncio.sleep(0.01)
    elif fault.action == "delay":
        await asyncio.sleep(fault.seconds)
    elif fault.action == "kill":
        os._exit(KILL_STATUS)
    else:
        raise error(fault)


def fire_sync(point: str) -> None:
    """``fire`` at a point in a thread (the lease keeper's, a sync handler's)."""
    fault = take(point)
    if fault is None:
        return
    if fault.action == "hold":
        fault.released.wait()
    elif fault.action == "delay":
        fault.released.wait(fault.seconds)
    elif fault.action == "kill":
        os._exit(KILL_STATUS)
    else:
        raise error(fault)
