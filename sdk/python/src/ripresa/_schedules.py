"""Schedules declared in code (core contract, "Schedules (E10)"; E10's scope: "schedules declared in
code, which SDKs reconcile at startup").

An application names itself (``App(owner=...)``) and declares its schedules beside its tasks
(``task.schedule(name, cron=...)`` or ``app.schedule(name, task, ...)``). Reconciling
(``app.reconcile_schedules()``, and every worker at startup) makes the owner's schedules in the
database exactly the declared ones, through the engine's ``reconcile_schedules``:

- a schedule declared for the first time is **created**, one whose definition changed is
  **updated** (a new time spec starts it again from now; any change drops an occurrence waiting
  for an unfinished one), and one the code no longer declares is **deleted**: nothing fires for it
  any more, and the occurrences it created stay, as tasks;
- an operator's **pause** stays: a reconcile writes definitions, never states, so a paused schedule
  stays paused whether or not its definition changed, until an operator resumes it (deleted, it
  goes, pause and all, like any schedule the code no longer declares);
- a name another owner holds is left alone (``conflict``), and the worker logs it as an error;
- two processes reconciling at once queue up on the owner's row in the engine and end as one of
  their serial orders: the first creates, the other finds them ``unchanged``, and nothing is
  created twice.

The engine validates every definition strictly and computes every fire time; the SDK checks what
it can before the round trip (names, the policies, durations and the occurrences' enqueue options)
and raises ``ValueProfileError`` naming the field. The SDK never computes a fire time.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, cast

from ._codec import JSON, encode
from ._encryption import PLAIN, Codec
from ._errors import RipresaError, ValueProfileError
from ._profile import Deadlines, RetryPolicy, check_json, check_name, check_timestamp, duration_ms
from ._sql import enqueue_options

if TYPE_CHECKING:
    from ._task import Task

wlog = logging.getLogger("ripresa").getChild("worker")

Missed = Literal["skip", "latest", "catch_up"]
Overlap = Literal["allow", "skip", "queue_one"]
MAX_SCHEDULES = 1000  # the engine's bound per reconcile


@dataclass(frozen=True)
class Schedule:
    """A schedule the application declares: when its task runs and with what. Exactly one of ``cron``
    (a cron expression, in ``time_zone``) and ``every`` (an interval, seconds or a timedelta, counted
    from ``anchor``, an aware datetime). ``missed`` (``skip``, ``latest``, ``catch_up`` with
    ``catch_up_max``), ``grace`` and ``overlap`` (``allow``, ``skip``, ``queue_one``) are the engine's
    policies; ``priority``, ``max_attempts``, ``retry``, ``headers`` and ``deadlines`` each
    occurrence's enqueue options. None leaves the engine's default."""

    name: str
    task: Task[Any, Any]
    cron: str | None = None
    every: float | timedelta | None = None
    anchor: datetime | None = None
    time_zone: str | None = None
    payload: Any = None
    missed: Missed | None = None
    catch_up_max: int | None = None
    grace: float | timedelta | None = None
    overlap: Overlap | None = None
    priority: int | None = None
    max_attempts: int | None = None
    retry: RetryPolicy | None = None
    headers: Mapping[str, str] | None = field(default=None, hash=False)
    deadlines: Deadlines | None = None

    def item(self, codec: Codec = PLAIN) -> dict[str, JSON]:
        """Internal: the schedule as an item of the engine's ``reconcile_schedules``, checked as far as the SDK
        can before the round trip (``ValueProfileError`` naming the field). An encrypting ``codec``
        encrypts the payload deterministically: the engine finds an unchanged definition unchanged,
        and a new current key updates it once (``ripresa._encryption``)."""
        check_name("schedule name", self.name)
        if (self.cron is None) == (self.every is None):
            raise ValueProfileError("schedule", f"{self.name}: give exactly one of cron and every")
        out: dict[str, JSON] = {"name": self.name}
        if self.cron is not None:
            if not isinstance(self.cron, str) or not self.cron.strip():  # pyright: ignore[reportUnnecessaryIsInstance]
                raise ValueProfileError("cron", "must be a cron expression")
            out["cron"] = self.cron
        else:
            out["every_ms"] = duration_ms("every", cast("float | timedelta", self.every))
        if self.anchor is not None:
            out["anchor"] = check_timestamp("anchor", self.anchor)
        if self.time_zone is not None:
            if not isinstance(self.time_zone, str):  # pyright: ignore[reportUnnecessaryIsInstance]
                raise ValueProfileError("time_zone", "must be an IANA time zone name")
            out["time_zone"] = self.time_zone
        out["queue"] = self.task.queue
        out["task"] = self.task.name
        payload = codec.seal(encode(self.payload, "payload"), "payload", deterministic=True)
        check_json("payload", payload)
        out["payload"] = payload
        out["options"] = enqueue_options(
            version=self.task.version,
            priority=self.priority,
            max_attempts=self.max_attempts if self.max_attempts is not None else self.task.max_attempts,
            retry=self.retry if self.retry is not None else self.task.retry,
            headers=self.headers,
            deadlines=self.deadlines,
        )
        if self.missed is not None:
            if self.missed not in ("skip", "latest", "catch_up"):
                raise ValueProfileError("missed", "must be 'skip', 'latest' or 'catch_up'")
            out["missed"] = self.missed
        if self.catch_up_max is not None:
            if self.missed != "catch_up":
                raise ValueProfileError("catch_up_max", "only with missed='catch_up'")
            if isinstance(self.catch_up_max, bool) or not isinstance(self.catch_up_max, int):  # pyright: ignore[reportUnnecessaryIsInstance]
                raise ValueProfileError("catch_up_max", "expected an integer")
            out["catch_up_max"] = self.catch_up_max
        if self.grace is not None:
            out["grace_ms"] = duration_ms("grace", self.grace)
        if self.overlap is not None:
            if self.overlap not in ("allow", "skip", "queue_one"):
                raise ValueProfileError("overlap", "must be 'allow', 'skip' or 'queue_one'")
            out["overlap"] = self.overlap
        return out


@dataclass(frozen=True)
class Reconciled:
    """What a reconcile did to one schedule: ``created``, ``updated``, ``unchanged``, ``deleted``
    (declared no more), or ``conflict`` (another owner's name: left alone); ``next_fire_at`` as the
    engine computed it (None once deleted, or for a schedule with no fire time left)."""

    name: str
    status: str
    next_fire_at: datetime | None


def owner_name(owner: object) -> str | None:
    """``App(owner=...)``: the application's name for its schedules, a queue name's rules."""
    return None if owner is None else check_name("owner", owner)


def items(owner: str | None, schedules: Mapping[str, Schedule], codec: Codec) -> list[dict[str, JSON]]:
    """The reconcile's list: every declared schedule, checked. Raises without an owner."""
    if owner is None:
        raise RipresaError("reconciling schedules needs the application's name: App(owner=...)")
    if len(schedules) > MAX_SCHEDULES:
        raise ValueProfileError("schedules", f"at most {MAX_SCHEDULES} per application")
    return [schedule.item(codec) for schedule in schedules.values()]


def reconciled(rows: list[dict[str, Any]]) -> list[Reconciled]:
    return [Reconciled(str(row["name"]), str(row["status"]), row.get("next_fire_at")) for row in rows]


def log_reconciled(owner: str, results: list[Reconciled]) -> None:
    """The worker's report of its startup reconcile: changes at INFO, a conflict at ERROR."""
    for result in results:
        if result.status == "conflict":
            wlog.error(
                "schedule %r is another application's: this one (owner %r) declares it, and it was left alone",
                result.name, owner,
            )  # fmt: skip
        elif result.status != "unchanged":
            wlog.info(
                "schedule %r %s (owner %r), next fire at %s", result.name, result.status, owner, result.next_fire_at
            )
    changed = sum(1 for result in results if result.status not in ("unchanged", "conflict"))
    wlog.info("schedules of %r reconciled: %d declared, %d changed", owner, len(results), changed)
