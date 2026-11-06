"""Kill points and handler_done for the Python SDK's conformance runner (conformance.py), seen from
outside the SDK. The protocol wants them from an observer the SDK offers for testing
(conformance/runner-protocol.md, "The SDK testing observer"): an SDK with ``ripresa.testing``'s
``boundary()`` gets conformance_boundary.py instead. Until ``main``'s SDK has it, this stands in for
it, in the runner's process only, never in the SDK's files:

- at psycopg's level, where every engine call of the worker's main path passes: ``AsyncCursor.execute``
  of the SDK's own connections. It sees each ``ripresa_v1`` call with its arguments and its answer
  (read, then the cursor rewound for the SDK), and can hold a call before it is sent (``before_*``)
  or its answer before the SDK reads it (``after_*``). The lease keeper's renewals run on a
  synchronous connection of their own thread, which no kill point needs, and pass untouched;
- ``AsyncTransaction.__aexit__``, where a transaction the SDK opened ends: a transactional step's
  ``after_checkpoint`` (E08) is held once its transaction's ``COMMIT`` has been answered, as the
  point is the checkpoint committed (runner-protocol.md, "Kill points"; review S1), not when
  ``transaction_checkpoint`` answers inside the still open transaction. A ``COMMIT`` without an
  answer raises it once the SDK's probe finds the checkpoint committed (``exists``);
- ``Worker._execute``, the coroutine the SDK runs each claimed attempt in: ``after_claim`` is held
  before it starts (per task, so renewals and the claim's other tasks go on), and the attempt's
  ``handler_done`` is reported once it has returned, which is when every call of the attempt has
  been answered or abandoned (the observer's ``attempt_ended``). Its outcome is the answer that ended
  the attempt, or ``lease_lost`` when the SDK gave the attempt up without one.

It never refuses, delays past a hold, or rewrites a call: fencing and replay are the SDK's (review
B3). A hold is an ``await`` in the SDK's own coroutine, so when the SDK cancels it, the hold ends
there. A hold before the attempt's last call (``after_claim``, ``after_checkpoint``, ``before_*``)
also ends as the observer's does once the SDK's lease for the attempt says why it can't go on (lost,
deadline, cancel_requested, stopping), wherever the hold is (round 10, item 2): the SDK then goes on
with its stop handling, a held answer reaching it at once and a held call going out at once (the
stand-in can't take back a call the SDK has made, which an SDK with the observer wouldn't make).
The ``after_*`` points of the calls that end the attempt hold until the suite continues them.
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import psycopg
import ripresa
from psycopg.pq import TransactionStatus

CALL = re.compile(r"ripresa_v1\s*\.\s*\"?([a-z_]+)\"?\s*\(")
WATCHED = frozenset({
    "register_worker", "claim", "checkpoints", "put_checkpoint", "sleep", "complete", "fail", "quarantine",
    "release", "acknowledge_cancel", "transaction_checkpoint",
    "receive", "wait_tasks", "continue_as_new", "spawn", "send",
})  # fmt: skip

KillPoint = Callable[..., Awaitable[None]]
# The points whose hold ends with the attempt: those before its last call (round 10, item 2).
ENDS_WITH_THE_ATTEMPT = frozenset({"after_claim", "after_checkpoint", "before_sleep", "before_complete", "before_fail"})


@dataclass
class AttemptState:
    """What the runner knows about the attempt a claim handed it: the observer's and the handler's."""

    task_id: str
    epoch: int
    run: int
    parent_id: str | None
    loaded: set[int] = field(default_factory=set)  # the seqs of the history it loaded: a sleep at one is a replay
    ops: dict[str, tuple[int, str | None]] = field(default_factory=dict)  # each durable call's op, by name
    complete_op: int | None = None
    fail_op: int | None = None
    ending: str | None = None  # the outcome an answer gave the attempt
    done: bool = False
    doubt: set[int] = field(default_factory=set)  # transactional checkpoints whose COMMIT got no answer, by seq
    continuing: bool = False  # the handler called continue_as_new (the SDK's attempt_ended says completed)
    lease: Any = None  # the SDK's Lease for the attempt: its ``reason`` says why the attempt can't go on


def _status(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return ""
    row = rows[0]
    value = row.get("status", next(iter(row.values()), None))
    return "" if value is None else str(value)


class Observer:
    def __init__(self, emit: Callable[[dict[str, Any]], None], kill_point: KillPoint) -> None:
        self.attempts: dict[str, AttemptState] = {}
        self._emit = emit
        self._kill_point = kill_point
        self.registered: asyncio.Event | None = None
        # By connection: the transactional checkpoint its open transaction stored, until it ends.
        self._committing: dict[int, tuple[AttemptState, int, str]] = {}

    def install(self) -> None:
        self.registered = asyncio.Event()
        observer = self
        execute = psycopg.AsyncCursor.execute

        async def observed(cur: Any, query: Any, params: Any = None, **kwargs: Any) -> Any:
            fn = None
            if isinstance(query, (str, bytes)):
                m = CALL.search(query if isinstance(query, str) else query.decode("utf-8", "replace"))
                fn = m.group(1) if m is not None and m.group(1) in WATCHED else None
            if fn is None:
                return await execute(cur, query, params, **kwargs)
            args = tuple(params or ())
            await observer._before(fn, args)
            result = await execute(cur, query, params, **kwargs)
            rows: list[dict[str, Any]] = []
            if cur.description is not None:
                rows = [
                    dict(r) if isinstance(r, dict) else dict(zip([c.name for c in cur.description], r))
                    for r in await cur.fetchall()
                ]
                if rows:
                    await cur.scroll(0, mode="absolute")  # rewound: the SDK reads the answer as if untouched
            await observer._after(fn, args, rows, cur.connection)
            return result

        psycopg.AsyncCursor.execute = observed  # type: ignore[method-assign]

        transaction_exit = psycopg.AsyncTransaction.__aexit__

        async def transaction_ended(tx: Any, exc_type: Any, exc: Any, tb: Any) -> Any:
            committing = exc_type is None and not tx.force_rollback
            try:
                result = await transaction_exit(tx, exc_type, exc, tb)
            except BaseException:
                observer._uncommitted(tx.connection, unknown=committing)  # a COMMIT that failed: in doubt
                raise
            if tx.connection.info.transaction_status == TransactionStatus.IDLE:  # the outermost one ended
                if committing:
                    await observer._committed(tx.connection)
                else:
                    observer._uncommitted(tx.connection, unknown=False)
            return result

        psycopg.AsyncTransaction.__aexit__ = transaction_ended  # type: ignore[method-assign]

        run_attempt = ripresa.Worker._execute  # type: ignore[attr-defined]

        async def attempt(worker: Any, slot: Any) -> None:
            state = observer.attempts.get(str(slot.claimed.task_id))
            if state is not None and state.epoch != slot.claimed.epoch:
                state = None
            outcome = "aborted"
            try:
                if state is not None:
                    state.lease = slot.lease
                    await observer._hold("after_claim", state)
                await run_attempt(worker, slot)
                outcome = "lease_lost"
            except asyncio.CancelledError:
                outcome = "lease_lost"
                raise
            finally:
                if state is not None:
                    observer.done(state, state.ending or outcome)

        ripresa.Worker._execute = attempt  # type: ignore[attr-defined]

    def _attempt(self, fn: str, args: tuple[Any, ...]) -> AttemptState | None:
        if not args:
            return None
        state = self.attempts.get(str(args[0]))
        if fn == "checkpoints":  # a history read names its task only
            return state
        return state if state is not None and len(args) > 1 and state.epoch == int(args[1]) else None

    async def _hold(self, point: str, state: AttemptState, op: int | None = None, name: str | None = None) -> None:
        """A kill point's hold. One before the attempt's last call ends as the observer's does (round 10,
        item 2): once the SDK's lease for the attempt has a reason (polled every 20 ms), without the
        suite's continue, whose late arrival then finds nothing to resume."""
        lease = state.lease
        if point not in ENDS_WITH_THE_ATTEMPT or lease is None:
            await self._kill_point(point, state, op, name)
            return
        hold = asyncio.ensure_future(self._kill_point(point, state, op, name))
        try:
            while not hold.done() and getattr(lease, "reason", None) is None:
                await asyncio.wait({hold}, timeout=0.02)
            if hold.done():
                hold.result()
        finally:
            if not hold.done():
                hold.cancel()

    async def _before(self, fn: str, args: tuple[Any, ...]) -> None:
        state = self._attempt(fn, args)
        if state is None or state.done:
            return
        if fn == "complete":
            await self._hold("before_complete", state, state.complete_op)
        elif fn == "fail":
            await self._hold("before_fail", state, state.fail_op)
        elif fn == "sleep" and int(args[3]) not in state.loaded:
            name = str(args[4])
            await self._hold("before_sleep", state, state.ops.get(name, (None, None))[0], name)

    async def _committed(self, conn: Any) -> None:
        """The transaction of ``conn`` committed: a transactional checkpoint it stored is committed."""
        pending = self._committing.pop(id(conn), None)
        if pending is not None and not pending[0].done:
            state, _, name = pending
            await self._hold("after_checkpoint", state, state.ops.get(name, (None, None))[0], name)

    def _uncommitted(self, conn: Any, *, unknown: bool) -> None:
        """The transaction of ``conn`` rolled back, or its COMMIT got no answer (``unknown``)."""
        pending = self._committing.pop(id(conn), None)
        if pending is not None and unknown:
            pending[0].doubt.add(pending[1])

    async def _after(self, fn: str, args: tuple[Any, ...], rows: list[dict[str, Any]], conn: Any = None) -> None:
        if fn == "register_worker":
            assert self.registered is not None
            self.registered.set()
            return
        if fn == "claim":
            for row in rows:
                if row.get("task_id") is None:
                    continue
                parent = row.get("parent_id")
                self.attempts[str(row["task_id"])] = AttemptState(
                    str(row["task_id"]),
                    int(row["epoch"]),
                    int(row.get("run") or 1),
                    None if parent is None else str(parent),
                )
            return
        if fn == "checkpoints":
            state = self.attempts.get(str(args[0]))
            if state is not None:
                state.loaded.update(int(r["seq"]) for r in rows)
            return
        state = self._attempt(fn, args)
        if state is None or state.done:
            return
        status = _status(rows)
        if status == "lease_lost":
            state.ending = "lease_lost"
            return
        if fn in ("put_checkpoint", "transaction_checkpoint"):
            kind = (
                "step"
                if fn == "put_checkpoint" and str(args[4]) == "step"
                else "transaction"
                if fn == "transaction_checkpoint"
                else None
            )
            if kind is None or status not in ("stored", "exists"):
                return
            name = str(args[5] if fn == "put_checkpoint" else args[4])
            op, _ = state.ops.get(name, (None, None))
            if fn == "transaction_checkpoint" and len(args) > 6 and args[6] is not None:
                # A transactional step's own checkpoint, in its open transaction (a standalone one, a
                # survived failure, names no transaction): the point waits for its COMMIT (review S1).
                seq = int(args[3])
                if status == "stored":  # in the step's transaction, or in the probe's, which rolls back
                    state.doubt.discard(seq)
                    self._committing[id(conn)] = (state, seq, name)
                elif seq in state.doubt:  # exists: the probe after a COMMIT without an answer
                    state.doubt.discard(seq)
                    await self._hold("after_checkpoint", state, op, name)
                return  # exists in the step's own transaction: committed before, by another
            await self._hold("after_checkpoint", state, op, name)
        elif fn == "sleep":
            if status == "suspended":
                name = str(args[4])
                if int(args[3]) not in state.loaded:
                    await self._hold("after_sleep", state, state.ops.get(name, (None, None))[0], name)
                state.ending = "suspended"
            elif status in ("cancelled", "quarantined"):
                state.ending = status
        elif fn == "complete" and status == "ok":
            await self._hold("after_complete", state, state.complete_op)
            state.ending = "completed"
        elif fn == "fail":
            await self._hold("after_fail", state, state.fail_op)
            state.ending = "cancelled" if status == "cancelled" else "failed"
        elif fn == "quarantine":
            state.ending = "quarantined"
        elif fn == "release":
            state.ending = "released" if status == "ok" else "cancelled"
        elif fn == "acknowledge_cancel":
            state.ending = "cancelled"
        elif fn in ("receive", "wait_tasks"):
            if status == "waiting":
                state.ending = "suspended"
            elif status in ("cancelled", "quarantined"):
                state.ending = status
        elif fn == "continue_as_new":
            state.ending = "continued" if status == "continued" else "cancelled"
        elif fn in ("spawn", "send") and status == "quarantined":
            state.ending = "quarantined"

    def done(self, state: AttemptState, outcome: str) -> None:
        """The attempt is over: report handler_done once."""
        if state.done:
            return
        state.done = True
        self._emit({"event": "handler_done", "task_id": state.task_id, "attempt": state.epoch, "outcome": outcome})
