"""The ``ripresa_v1`` calls this SDK makes (protocol 1), and the rows they return.

Static SQL only; every value travels as a bound parameter. Functions that return a single status
are selected with ``select * from``, so a scalar and a one-column record read the same way.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass, fields
from datetime import datetime, timedelta
from typing import Any, Final, Literal, cast

from ._codec import JSON
from ._errors import ProtocolMismatch, ValueProfileError
from ._profile import (
    Deadlines,
    RetryPolicy,
    check_headers,
    check_int,
    check_text,
    check_timestamp,
    duration_ms,
)

PROTOCOL_RANGE: Final = "select * from ripresa_v1.protocol_range()"
ENQUEUE: Final = "select task_id, created from ripresa_v1.enqueue(%s, %s, %s, %s)"
ENQUEUE_MANY: Final = "select idx, task_id, created from ripresa_v1.enqueue_many(%s) order by idx"
CANCEL: Final = "select * from ripresa_v1.cancel(%s)"
TASK: Final = "select * from ripresa_v1.task(%s)"
REGISTER_WORKER: Final = "select ripresa_v1.register_worker(%s, %s)"
HEARTBEAT_WORKER: Final = "select ripresa_v1.heartbeat_worker(%s, %s)"
CLAIM: Final = "select * from ripresa_v1.claim(%s, %s, %s, %s, %s)"
RENEW: Final = "select task_id, status, lease_expires_at from ripresa_v1.renew(%s, %s, %s)"
COMPLETE: Final = "select * from ripresa_v1.complete(%s, %s, %s, %s)"
FAIL: Final = "select * from ripresa_v1.fail(%s, %s, %s, %s, %s)"
RELEASE: Final = "select * from ripresa_v1.release(%s, %s, %s)"
ACKNOWLEDGE_CANCEL: Final = "select * from ripresa_v1.acknowledge_cancel(%s, %s, %s)"
QUARANTINE: Final = "select * from ripresa_v1.quarantine(%s, %s, %s, %s)"
# The wait until next_due_at is computed by the database, so the worker never compares clocks: from
# the engine's own now, which is the session's ripresa.fake_now where an App's VirtualClock set it
# (the SDK sets it on a test install only, '' elsewhere), or the statement's time (Python round 18:
# against statement_timestamp() alone, a stopped virtual clock fell behind real time, due_in went
# negative and the idle worker polled every 10 ms).
TICK: Final = (
    "select t.next_due_at, t.report,"
    " extract(epoch from t.next_due_at"
    " - coalesce(nullif(current_setting('ripresa.fake_now', true), '')::timestamptz, statement_timestamp())"
    ")::float8 as due_in"
    " from ripresa_v1.tick(%s, %s) t"
)
CHECKPOINTS: Final = "select seq, kind, name, value, created_at from ripresa_v1.checkpoints(%s, %s, %s)"
PUT_CHECKPOINT: Final = "select * from ripresa_v1.put_checkpoint(%s, %s, %s, %s, %s, %s, %s)"
# Patches (E11, core contract "Changing workflow code (E11)"): the run's outline, read before the
# handler at every attempt above epoch 1, and a taken patch's record, fenced as (task, epoch, token, k, id).
REPLAY_OUTLINE: Final = "select last_seq, patches from ripresa_v1.replay_outline(%s)"
PATCHED: Final = "select status, seq, kind, name from ripresa_v1.patched(%s, %s, %s, %s, %s)"
SLEEP: Final = "select * from ripresa_v1.sleep(%s, %s, %s, %s, %s, %s, %s)"
# Transactional steps (E08): on the connection that runs the step's SQL, inside its transaction:
# its id first, before the step's code runs, then the checkpoint, after it.
CURRENT_XACT: Final = "select pg_current_xact_id()::text as xact_id"
# Waits, mailboxes and child workflows (E06): lease-owned, fenced as (task, epoch, token, seq, name, ...).
SPAWN: Final = "select * from ripresa_v1.spawn(%s, %s, %s, %s, %s, %s, %s, %s)"
SEND_DURABLE: Final = "select * from ripresa_v1.send(%s, %s, %s, %s, %s, %s, %s, %s)"
RECEIVE: Final = "select * from ripresa_v1.receive(%s, %s, %s, %s, %s, %s, %s)"
WAIT_TASKS: Final = "select * from ripresa_v1.wait_tasks(%s, %s, %s, %s, %s, %s::uuid[], %s, %s, %s)"
WAIT_RESULTS: Final = "select * from ripresa_v1.wait_results(%s, %s, %s, %s)"
CONTINUE_AS_NEW: Final = "select * from ripresa_v1.continue_as_new(%s, %s, %s, %s, %s)"
# The lease-owned calls that may end the attempt: once one is sent, its answer decides (Lease.reporting).
ENDS_ATTEMPT: Final = frozenset(
    {COMPLETE, FAIL, RELEASE, ACKNOWLEDGE_CANCEL, QUARANTINE, SLEEP, RECEIVE, WAIT_TASKS, CONTINUE_AS_NEW}
)
SEND: Final = "select * from ripresa_v1.send(%s, %s, %s)"  # the producer's, from outside any workflow
# Schedules declared in code (core contract, "Schedules (E10)"): the owner's set made the list.
RECONCILE_SCHEDULES: Final = "select name, status, next_fire_at from ripresa_v1.reconcile_schedules(%s, %s)"
TRANSACTION_CHECKPOINT: Final = "select * from ripresa_v1.transaction_checkpoint(%s, %s, %s, %s, %s, %s, %s::xid8)"
ENGINE_DATABASE: Final = "select id, database from ripresa_v1.engine_database()"
# Wake-ups (E07): the shards come from the engine, on the pool; the wake_* calls run on the listener
# session alone (docs/design/wake-arming.md, section 7), and the old listener's end is checked and
# made on the pool before its owed handovers go out (step 8).
QUEUE_CHANNELS: Final = "select queue, channel, enabled from ripresa_v1.queue_channels(%s)"
PING_LISTENER: Final = "select channel, queue_usage from ripresa_v1.ping_listener(%s)"
WAKE_ARM: Final = "select channel, key, state from ripresa_v1.wake_arm(%s, %s)"
WAKE_CHECK: Final = "select channel, state from ripresa_v1.wake_check(%s, %s)"
WAKE_RELEASE: Final = "select * from ripresa_v1.wake_release(%s, %s) as handed_over"
WAKE_HANDOVER: Final = "select * from ripresa_v1.wake_handover(%s) as handed_over"
# The listener's own backend, on its own session (a session always sees its own row): the server's
# PID, which behind a session pooler the driver's isn't, and its start time as an integer, microseconds
# since the Unix epoch (section 7, step 1), kept exactly and compared in SQL against the same
# expression: never a timestamp's text, which depends on the session's TimeZone and DateStyle, nor a
# driver's timestamp type (STATUS, "Section 7, both reviews of wake arming round 5"; Astra's C1).
OWN_BACKEND: Final = (
    "select pg_backend_pid() as pid, (extract(epoch from backend_start) * 1000000)::bigint as started"
    " from pg_stat_activity where pid = pg_backend_pid()"
)
# The pool's view of the listener's session (step 1): no row, a null or false when the pool's role can't
# see it. Its start time first, then its PID.
BACKEND_SEEN: Final = (
    "select (extract(epoch from backend_start) * 1000000)::bigint = %s::bigint as same"
    " from pg_stat_activity where pid = %s"
)
# An old listener backend as the pool sees it (step 8), its start time first, then its PID: no row once
# its PID is gone; hidden when the pool's role can't see its start time; and only while that start
# time is the one recorded, the signal that ends it (never by the PID alone: a new session may have
# reused it). ended is null for another start time, true once signalled, false if it went just now.
END_BACKEND: Final = (
    "select backend_start is null as hidden,"
    " case when (extract(epoch from backend_start) * 1000000)::bigint = %s::bigint"
    " then pg_terminate_backend(pid) end as ended"
    " from pg_stat_activity where pid = %s"
)

CancelOutcome = Literal["cancelled", "cancel_requested", "already_finished", "not_found"]
TaskState = Literal[
    "scheduled", "ready", "held", "running", "waiting", "quarantined", "succeeded", "failed", "cancelled"
]
TERMINAL: Final = frozenset({"succeeded", "failed", "cancelled"})


def first(row: Mapping[str, Any] | None) -> Any:
    """The first column of a row: the status of a status-returning function."""
    if row is None:
        return None
    return next(iter(row.values()))


def enqueue_options(
    *,
    version: int,
    run_at: datetime | None = None,
    delay: float | timedelta | None = None,
    priority: int | None = None,
    max_attempts: int | None = None,
    retry: RetryPolicy | None = None,
    idempotency_key: str | None = None,
    headers: Mapping[str, str] | None = None,
    deadlines: Deadlines | None = None,
) -> dict[str, JSON]:
    """The ``p_options`` object of ``enqueue``, validated against the value profile: every refusal
    is a ``ValueProfileError`` naming the option (PY-3), never a bare ``ValueError`` or ``TypeError``."""
    opts: dict[str, JSON] = {"handler_version": check_int("handler_version", version, 1, 2_147_483_647)}
    if run_at is not None and delay is not None:
        raise ValueProfileError("delay", "pass run_at or delay, not both")
    if retry is not None and not isinstance(retry, RetryPolicy):  # pyright: ignore[reportUnnecessaryIsInstance]
        raise ValueProfileError("retry", "must be a RetryPolicy")
    if headers is not None and not isinstance(headers, Mapping):  # pyright: ignore[reportUnnecessaryIsInstance]
        raise ValueProfileError("headers", "headers map strings to strings")
    if run_at is not None:
        opts["run_at"] = check_timestamp("run_at", run_at)
    if delay is not None:
        opts["delay_ms"] = duration_ms("delay", delay)
    if priority is not None:
        opts["priority"] = check_int("priority", priority, -32_768, 32_767)
    if max_attempts is not None:
        opts["max_attempts"] = check_int("max_attempts", max_attempts, 1, 1000)
    if retry is not None:
        opts["retry"] = retry.to_json()
    if idempotency_key is not None:
        opts["idempotency_key"] = check_text("idempotency_key", idempotency_key, 512)
    if headers:
        opts["headers"] = check_headers("headers", headers)
    if deadlines is not None:
        if not isinstance(deadlines, Deadlines):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise ValueProfileError("deadlines", "must be a Deadlines")
        # As given, an empty object included: Deadlines() is sent as {}, as the reference runner
        # sends a scenario's deadlines whose members are all null (conformance, timeouts/at-their-time).
        opts["deadlines"] = cast("dict[str, JSON]", deadlines.to_json())
    return opts


NO_RUN: Final = (
    "a claimed row has no run column: the engine is older than this SDK, and idempotency keys name the"
    " task's run (contract section 6, item 20); upgrade the engine"
)


@dataclass(frozen=True)
class TaskInfo:
    """What ``ripresa_v1.task`` says about a task. ``result`` and ``error`` are plain JSON."""

    task_id: uuid.UUID
    queue: str
    task: str
    state: TaskState
    result: JSON
    error: JSON
    epoch: int
    failures: int
    max_attempts: int
    run_at: datetime | None
    enqueued_at: datetime | None
    finished_at: datetime | None
    cancel_requested: bool
    # The recovery budget (revised OI-14): lost leases since the last reset, never counted in
    # failures, and the bound snapshotted at enqueue. None from an engine without it.
    losses: int | None = None
    max_losses: int | None = None

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> TaskInfo:
        """Internal: the info from ``ripresa_v1.task``'s row."""
        values: dict[str, Any] = {f.name: row.get(f.name) for f in fields(cls)}
        return cls(**values)


@dataclass(frozen=True)
class ClaimedTask:
    """One row of ``ripresa_v1.claim``."""

    task_id: uuid.UUID
    epoch: int
    lease_token: Any
    lease_expires_at: datetime | None
    queue: str
    task: str
    handler_version: int
    payload: JSON
    headers: JSON
    failures: int
    max_attempts: int
    enqueued_at: datetime | None
    parent_id: uuid.UUID | None
    root_id: uuid.UUID | None
    deadline_at: datetime | None
    now: datetime | None  # the database's time at the claim, once the engine returns it
    # The task's run: 1, and one more at each continue_as_new (section 6, item 20's keys name it).
    run: int
    # True when the claim stopped early (it skipped its share of locked heads): claim again at once.
    # Absent (None) until the hot path's claim returns it.
    more: bool | None = None

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> ClaimedTask:
        """The row, or ``ProtocolMismatch`` for one without ``run``: it comes from an engine older
        than this SDK, and reading it as run 1 would give every run run 1's idempotency keys."""
        run = row.get("run")
        if run is None:
            raise ProtocolMismatch(NO_RUN)
        values: dict[str, Any] = {f.name: row.get(f.name) for f in fields(cls)}
        values["run"] = int(run)
        return cls(**values)

    @property
    def fence(self) -> tuple[uuid.UUID, int, Any]:
        """``(p_task_id, p_epoch, p_lease_token)`` for lease-owned calls."""
        return (self.task_id, self.epoch, self.lease_token)
