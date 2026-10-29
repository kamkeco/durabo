"""One attempt of one task: replay state, sequence numbers and the fenced durable calls.

Shared by ``Context`` (async handlers) and ``SyncContext`` (sync handlers); its coroutines always run
on the worker's event loop. Durable operations get sequence numbers 0, 1, 2, ... in program order:
each is reserved synchronously when the call is made, before anything awaits, so the order the
calls' coroutines first run in (``asyncio.as_completed`` schedules them in any order) doesn't
matter. A checkpoint at ``seq`` that holds another kind or name means the code diverged, and the
task is quarantined with the difference.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
import uuid
import weakref
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, NoReturn, Protocol, TypeVar, cast

import psycopg
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool, ConnectionPool

from ._codec import JSON, debug_values, encode, parse_datetime
from ._conn import log
from ._errors import (
    NONDETERMINISM,
    UNDECODABLE_CHECKPOINT,
    Abandoned,
    Cancelled,
    CodecError,
    ControlFlow,
    LeaseLost,
    Nondeterminism,
    Quarantined,
    RipresaError,
    StepError,
    Suspended,
    WorkerStopping,
)
from ._failure import bounded, clean_json, error_object, traceback_of
from ._lease import Lease, Work
from ._sql import CHECKPOINTS, PUT_CHECKPOINT, QUARANTINE, SLEEP, TRANSACTION_CHECKPOINT, ClaimedTask, first
from ._stepfail import survived
from ._transaction import EngineDatabase
from ._work import current

wlog = log.getChild("worker")
C = TypeVar("C")


class Runtime(Protocol):
    """What a run needs from its worker."""

    checkpoint_page: int

    async def fetch(
        self, sql: Any, params: tuple[Any, ...], retries: int = 3, *, lease: Lease | None = None
    ) -> list[dict[str, Any]]: ...

    async def transaction_pool(self) -> AsyncConnectionPool[psycopg.AsyncConnection[Any]]: ...

    def sync_transaction_pool(self) -> ConnectionPool[psycopg.Connection[Any]]: ...

    async def engine_database(self) -> EngineDatabase: ...


@dataclass(frozen=True)
class Checkpoint:
    seq: int
    kind: str
    name: str
    value: JSON


@dataclass(frozen=True)
class Returned:
    """What a handler's first frame hands the worker: its result already encoded, or the exception
    encoding it raised. Encoding runs user code (``model_dump``, serializers), so it runs there,
    while the handler is still tracked, and not once the worker reports the outcome."""

    plain: JSON
    error: Exception | None = None


class Run:
    def __init__(self, rt: Runtime, claimed: ClaimedTask, lease: Lease) -> None:
        self.rt = rt
        self.claimed = claimed
        self.lease = lease
        self.seq = 0  # the next sequence number to reserve
        self._seq_lock = threading.Lock()  # a sync handler's own threads may make durable calls
        self.calls: weakref.WeakSet[Any] = weakref.WeakSet()  # what durable calls returned: what ctx.race takes
        self.suspending: weakref.WeakSet[Any] = weakref.WeakSet()  # those that suspend the run: ctx.race refuses them
        self.halt: ControlFlow | None = None
        # Once the attempt is ending: the pieces of its code that may go on (the line of the piece
        # ending it), and what the durable calls of the others raise.
        self.ending: tuple[frozenset[Work], ControlFlow] | None = None
        self.dropped = False  # admit() refused to start the handler
        # The database's time at the claim: from the claim itself once the engine returns it,
        # until then the lease's expiry less the lease this worker asked for.
        expires = claimed.lease_expires_at
        self.claimed_at = claimed.now or (expires - timedelta(seconds=lease.lease_s) if expires else None)
        self._checkpoints: dict[int, Checkpoint] = {}
        # Step failures by seq, not written yet: kind (step or transaction), name, record, and what
        # the handler got.
        self._failed: dict[int, tuple[str, str, dict[str, JSON], BaseException]] = {}
        self._flushing = asyncio.Lock()
        self._loaded_through = -1
        self._more = True
        self._report: tuple[BaseException, dict[str, JSON], str] | None = None

    @property
    def task_id(self) -> uuid.UUID:
        return self.claimed.task_id

    def returning(self, value: object) -> Returned:
        """Encodes the handler's result, in its first frame (see ``Returned``)."""
        try:
            return Returned(encode(value, "result"))
        except Exception as exc:  # noqa: BLE001 - the worker reports it after checking the history
            self.reporting(exc)
            return Returned(None, exc)

    def reporting(self, exc: BaseException) -> None:
        """Describes the exception that ends the handler, in its first frame: ``__str__`` and the
        traceback's objects are user code, which doesn't run once the worker reports the outcome."""
        debug = debug_values.get()
        self._report = (exc, error_object(exc), traceback_of(exc, debug=debug))

    def report(self, exc: BaseException) -> tuple[dict[str, JSON], str]:
        """The error object and the traceback to log for ``exc``: as described in the handler's
        first frame when that is where it came from, described now otherwise (the SDK's own)."""
        found = self._report
        if found is not None and found[0] is exc:
            return found[1], found[2]
        return error_object(exc), traceback_of(exc, debug=debug_values.get())

    def check(self, *, ending: bool = True) -> None:
        """Raises the run's control flow, if any: after a suspension, a lost lease, a cancellation
        request or a shutdown, no durable call may run anything; nor, once the attempt is ending,
        one of the code it aborted (not checked without ``ending``). Safe from any thread."""
        if self.halt is not None:
            raise type(self.halt)(*self.halt.args)
        if ending:
            self._check_ending()
        reason = self.lease.state()
        if reason is None:
            return
        exc: ControlFlow
        if reason in ("lost", "deadline"):
            exc = LeaseLost(f"task {self.task_id}: the lease is lost ({reason})")
        elif reason == "cancel_requested":
            exc = Cancelled(f"task {self.task_id}: cancellation requested")
        else:
            exc = WorkerStopping(f"task {self.task_id}: the worker is shutting down")
        self.halt = exc
        raise exc

    def admit(self) -> None:
        """Right before user code first runs: raises unless the attempt may act and at least half
        the lease is left, measured from before the claim (or the last renew) was sent. A claim
        whose reply came late, or a sync handler that waited long in the executor's queue, runs
        nothing: another worker may have taken the task over already. Safe from any thread."""
        left = self.lease.left()
        if self.halt is None and left < self.lease.lease_s / 2:
            self.lease.mark("deadline")
            self.dropped = True
            exc = LeaseLost(
                f"task {self.task_id}: {max(left, 0.0):.2f} s of its {self.lease.lease_s:g} s lease were left when"
                " its handler was to start, less than half: dropped without running it"
            )
            self.halt = exc
            raise exc
        self.check()

    async def load(self, upto: int) -> None:
        """Loads checkpoint pages until ``upto`` is covered or there are no more."""
        page = self.rt.checkpoint_page
        while self._more and self._loaded_through < upto:
            after = self._loaded_through
            rows = await self.rt.fetch(CHECKPOINTS, (self.task_id, after, page), lease=self.lease)
            for row in rows:
                seq = int(row["seq"])
                self._checkpoints[seq] = Checkpoint(seq, row["kind"], row["name"], row["value"])
                self._loaded_through = max(self._loaded_through, seq)
            if len(rows) < page:
                self._more = False
            self.lease.log(logging.DEBUG, "task %s: loaded %d checkpoints after seq %d", self.task_id, len(rows), after)

    def reserve(self, count: int = 1) -> int:
        """Takes the next sequence number, synchronously, when a durable call is made: in program
        order, whenever its coroutine first runs. The call's arguments are checked before, so a
        refused call takes none. ``count`` consecutive numbers for a call that takes more (a step
        with a reconcile function); returns the first. Safe from any thread."""
        self.check()
        with self._seq_lock:
            seq = self.seq
            self.seq += count
        return seq

    def register(self, call: C, *, suspends: bool = False) -> C:
        """Remembers the coroutine a durable call returns, so ``ctx.race`` can tell it from others,
        and whether it suspends the run (a sleep), which a race can't take."""
        self.calls.add(call)
        if suspends:
            self.suspending.add(call)
        return call

    async def lookup(self, seq: int, kind: str, name: str) -> Checkpoint | None:
        """Once the call reserved at ``seq`` runs: the checkpoint to replay, if there is one. The
        failures the handler survived so far are checkpointed first."""
        self.check()
        await self.flush()
        if seq > self._loaded_through:
            await self.load(seq)
        found = self._checkpoints.pop(seq, None)  # replayed once: keep only the unreplayed page
        if found is not None and (found.kind != kind or found.name != name):
            await self.diverged(seq, kind, name, {"kind": found.kind, "name": found.name})
        return found

    async def returned(self) -> None:
        """The handler returned. If its history still holds operations it didn't replay (the code
        dropped them), it diverged from that history: quarantine instead of completing. Checkpoints
        are paged, so this looks one page ahead."""
        await self.load(self.seq)
        later = sorted(seq for seq in self._checkpoints if seq >= self.seq)
        if later:
            found = self._checkpoints[later[0]]
            message = (
                f"replay diverged at seq {found.seq}: the handler returned, the history has"
                f" {found.kind} {found.name!r} there"
            )
            reason = {
                "type": NONDETERMINISM,
                "message": message[:4000],
                "seq": found.seq,
                "replayed": {"kind": "return"},
                "recorded": {"kind": found.kind, "name": found.name},
            }
            await self.quarantine(reason, Nondeterminism(message))

    def step_failed(self, seq: int, name: str, exc: Exception, kind: str = "step") -> Exception:
        """A step raised; returns what the handler gets. If the handler survives it, the failure is
        checkpointed before the handler's next durable operation or its completion (``flush``), so
        a replay raises it again instead of running the step; if it ends the handler, it isn't, and
        a retry runs the step. A failure a replay couldn't raise again exactly (its class can't be
        imported, or the rebuilt exception differs from it) becomes a ``StepError`` now already, so
        the first run and every replay agree. Never raises, whatever ``exc`` does."""
        record, delivered = survived(exc)
        self._failed[seq] = (kind, name, record, delivered)
        if delivered is not exc:
            self.lease.log(
                logging.WARNING,
                "task %s: step %r failed with %s, which a replay couldn't raise again exactly: the handler gets a"
                " StepError instead, now and on every replay",
                self.task_id, name, cast("StepError", delivered).type_name,
            )  # fmt: skip
        return delivered

    async def flush(self, propagated: BaseException | None = None) -> None:
        """Checkpoints the step failures the handler has survived so far, in seq order, once each
        however many operations start at the same time (``asyncio.gather``). Not ``propagated``,
        the exception that ended the handler (by identity): a retry runs that step again. A write
        that finds another outcome recorded for the step (``exists`` with another value) means the
        run acted on a failure its history doesn't hold: it never carries on, it quarantines the
        task as nondeterministic (review 6, R6-4)."""
        ended = [propagated] if propagated is not None else []
        async with self._flushing:
            while True:
                pending = [seq for seq in sorted(self._failed) if not any(self._failed[seq][3] is e for e in ended)]
                if not pending:
                    return
                seq = pending[0]
                kind, name, error, _ = self._failed[seq]
                written: JSON = {"error": error}
                if await self.store(seq, kind, name, written) != written:
                    note = "the step's record holds another outcome than the failure this run acted on"
                    await self.diverged(seq, kind, name, {"kind": kind, "name": name, "note": note})
                del self._failed[seq]

    def _check_ending(self) -> None:
        """Raises ``Abandoned`` in a piece of the attempt's code the ending attempt aborted."""
        ending = self.ending
        if ending is None:
            return
        here = current()
        if here is not None and here not in ending[0]:
            raise type(ending[1])(*ending[1].args)

    async def quiesce(self, why: str, line: frozenset[Work] = frozenset(), propagated: BaseException | None = None,
                      *, flush: bool = True) -> None:  # fmt: skip
        """Before an outcome that ends the attempt (complete, fail, sleep, release, quarantine):
        aborts the attempt's other tracked code, all but ``line`` and the line of the piece calling
        (a sleep's caller and the pieces waiting for it), stops renewing the lease, and waits until
        that code has ended; then checkpoints the step failures survived meanwhile (``flush``).
        Aborting cancels the pieces' tasks, again every 100 ms, and makes their durable calls raise
        ``Abandoned``; a thread ends when its code returns. If it still runs at the local lease
        deadline, the watchdog ends the process. Raises ``LeaseLost`` if the lease ran out meanwhile,
        and ``Abandoned`` if another piece is ending the attempt already."""
        lease = self.lease
        self._check_ending()
        here = current()
        keep: frozenset[Work] = line | here.line() if here is not None else line
        aborted = Abandoned(f"task {self.task_id}: the attempt is ending ({why}): this code of it is aborted")
        self.ending = (keep, aborted)
        lease.ending = why
        abort_at = 0.0
        waited = False
        while lease.others(keep) > 0:
            now = time.monotonic()
            if now >= lease.expires:
                # Only with stuck_handler='warn' (the watchdog ends the process otherwise): the
                # outcome is given up, the lease expires and the task runs again elsewhere.
                raise LeaseLost(f"task {self.task_id}: work its handler started still runs at the lease deadline")
            if now >= abort_at:
                abort_at = now + 0.1
                self._abort(keep)
            if not waited:
                waited = True
                lease.log(logging.INFO, "task %s: aborting work of the attempt before it ends (%s)", self.task_id, why)
            await asyncio.sleep(0.01)
        if lease.state() in ("lost", "deadline") or time.monotonic() > lease.deadline:
            raise LeaseLost(f"task {self.task_id}: the lease ran out while work its handler started still ran")
        if flush:
            await self.flush(propagated)

    def _abort(self, keep: frozenset[Work]) -> None:
        """Cancels the tasks of the attempt's pieces outside ``keep``, but not while they, or the
        pieces that started them, write the checkpoint of a step whose function has returned
        (``finish_step``): the next abort, 100 ms on, gets them."""
        for work in self.lease.pieces():
            task = work.task
            if work in keep or task is None or task.done() or any(line.finishing > 0 for line in work.line()):
                continue
            task.cancel()

    def _quarantined_by_engine(self, what: str) -> NoReturn:
        """The engine found a stored checkpoint corrupt and has already ended the attempt
        quarantined: the attempt's other work is aborted, and this one stops like any quarantine,
        with nothing left to report."""
        message = f"task {self.task_id}: quarantined by the engine: {what} is corrupt"
        self.lease.log(logging.ERROR, "%s", message)
        here = current()
        keep: frozenset[Work] = here.line() if here is not None else frozenset()
        self.ending = (
            keep,
            Abandoned(f"task {self.task_id}: the attempt ended (quarantined): this code of it is aborted"),
        )
        self.lease.ending = "it is quarantined"
        self._abort(keep)
        self.lease.let_go()
        exc = Quarantined(message)
        self.halt = exc
        raise exc

    async def finish_step(self, seq: int, name: str, value: JSON) -> JSON:
        """Writes the checkpoint of a step whose function has returned, even when the attempt is
        ending meanwhile (an outcome or a suspension aborting its other work): the step's effect is
        done, and a replay mustn't run it again. The write is the engine's fenced one, made only
        while the lease is held, and the piece making it isn't aborted until it is written; its
        next durable call raises ``Abandoned`` (core contract, section 6, item 9)."""
        work = current()
        if work is not None:
            work.finishing += 1
        try:
            return await self.store(seq, "step", name, value, finishing=True)
        finally:
            if work is not None:
                work.finishing -= 1

    async def store(self, seq: int, kind: str, name: str, value: JSON, *, finishing: bool = False) -> JSON:
        """Writes the checkpoint for ``seq``; returns the value that won (the first write wins), in
        the form the engine stored it: jsonb's key order and number rendering (``-0.0`` is ``0.0``
        there), so the first run decodes exactly what a replay will. ``finishing``: see
        ``finish_step``."""
        self.check(ending=not finishing)
        if kind == "transaction":  # a failure a transactional step's handler survived, written alone
            call = "transaction_checkpoint"
            params = (*self.claimed.fence, seq, name, Jsonb(value), None)  # alone: no step transaction
            rows = await self.rt.fetch(TRANSACTION_CHECKPOINT, params, lease=self.lease)
        else:
            call = "put_checkpoint"
            rows = await self.rt.fetch(
                PUT_CHECKPOINT, (*self.claimed.fence, seq, kind, name, Jsonb(value)), lease=self.lease
            )
        row: Mapping[str, Any] = rows[0] if rows else {}
        status = row.get("status", first(row))
        if status in ("stored", "exists"):
            if "value" not in row:
                raise RipresaError(f"{call} answered {status!r} without the stored value")
            return row["value"]
        if status == "conflict":
            await self.diverged(seq, kind, name, {"note": "another operation holds this seq"})
        if status == "quarantined":
            self._quarantined_by_engine(f"the checkpoint at seq {seq}")
        if status == "corrupt" and isinstance(row.get("value"), dict):
            message = f"task {self.task_id}: the checkpoint at seq {seq} is corrupt"
            await self.quarantine(dict(row["value"]), Quarantined(message))
        if status == "lease_lost":
            self.lose(call)
        raise RipresaError(f"{call} returned {status!r}")

    async def suspend(
        self, seq: int, name: str, wake_at: datetime | None, delay_ms: int | None, line: frozenset[Work]
    ) -> None:
        """Durable sleep: the engine writes the checkpoint, schedules the task and drops the lease.
        Other work of the attempt (a step not awaited, a task the handler started) is aborted and
        ends first, so none of it runs once another worker can resume the task. Returns only when
        the engine answers ``elapsed``: a replayed sleep whose wake time has come by its clock is
        over, and the attempt goes on under its lease (the work aborted for it stays aborted)."""
        await self.quiesce("it suspends", line)
        self.check()
        rows = await self.rt.fetch(SLEEP, (*self.claimed.fence, seq, name, wake_at, delay_ms), lease=self.lease)
        row: Mapping[str, Any] = rows[0] if rows else {}
        status = row.get("status", first(row))
        if status == "elapsed":
            self.lease.log(logging.INFO, "task %s: sleep %r at seq %d is over (the engine says it woke at %s)",
                           self.task_id, name, seq, row.get("wake_at"))  # fmt: skip
            self.ending = None
            self.lease.ending = None  # renewed again
            return
        if status == "suspended":
            self.lease.let_go()  # the handler has a second to end
            exc: ControlFlow = Suspended(f"task {self.task_id} sleeps until {row.get('wake_at')}")
            self.halt = exc
            raise exc
        if status == "cancelled":
            self.lease.let_go()
            exc = Cancelled(f"task {self.task_id}: cancelled instead of sleeping (a cancellation was pending)")
            exc.acknowledged = True
            self.halt = exc
            raise exc
        if status == "quarantined":
            self._quarantined_by_engine(f"the checkpoint of sleep {name!r} at seq {seq}")
        if status == "conflict":
            await self.diverged(seq, "sleep", name, {"note": "another operation holds this seq"})
        if status == "lease_lost":
            self.lose("sleep")
        raise RipresaError(f"sleep returned {status!r}")

    async def resleep(self, seq: int, name: str, found: Checkpoint, line: frozenset[Work]) -> None:
        """A replayed sleep returns once its wake time has passed by the database's clock at the
        claim. Before that (a task resumed early, say), the run suspends again until that same
        time: nothing after a durable sleep runs before its wake time (spec guarantee T8)."""
        value = found.value
        raw = cast("dict[str, Any]", value).get("wake_at") if isinstance(value, dict) else None
        try:
            wake = parse_datetime(raw) if isinstance(raw, str) else None
        except ValueError:
            wake = None
        if wake is None or wake.utcoffset() is None:
            await self.undecodable(f"checkpoint {seq} (sleep {name!r})", CodecError("no valid wake_at"))
        if self.claimed_at is None or wake <= self.claimed_at:
            return
        self.lease.log(
            logging.INFO,
            "task %s: sleep %r wakes at %s, after this claim: sleeping again until then", self.task_id, name, wake,
        )  # fmt: skip
        await self.suspend(seq, name, wake, None, line)

    def abandon(self, why: str) -> NoReturn:
        """Ends the attempt without recording anything, as after a lost lease, when it can't tell
        what its history holds: no outcome is written, the lease isn't renewed or released but
        expires, and the task runs again, replaying whatever the history holds by then."""
        self.lease.mark("lost")
        self.lease.log(
            logging.ERROR, "task %s: %s; the attempt ends without recording anything, and its lease expires (epoch %d)",
            self.task_id, why, self.claimed.epoch,
        )  # fmt: skip
        exc = LeaseLost(f"task {self.task_id}: {why}")
        self.halt = exc
        raise exc

    def lose(self, where: str) -> NoReturn:
        self.lease.mark("lost")
        self.lease.log(
            logging.WARNING, "task %s: %s found the lease lost (epoch %d)", self.task_id, where, self.claimed.epoch
        )
        exc = LeaseLost(f"task {self.task_id}: the lease is lost ({where})")
        self.halt = exc
        raise exc

    async def diverged(self, seq: int, kind: str, name: str, recorded: dict[str, Any]) -> NoReturn:
        """Nondeterminism: quarantine the task with the difference, then unwind. Diagnostics name
        the seq, kinds and names only: no checkpoint value, payload or result reaches the task's
        error or the logs."""
        message = f"replay diverged at seq {seq}: the code ran {kind} {name!r}, the history has {recorded}"
        reason = {
            "type": NONDETERMINISM,
            "message": message[:4000],
            "seq": seq,
            "replayed": {"kind": kind, "name": name},
            "recorded": recorded,
        }
        await self.quarantine(reason, Nondeterminism(message))

    async def unreplayable(self, seq: int, name: str, error: JSON, kind: str = "step") -> NoReturn:
        """A checkpointed step failure whose exception class can't be imported (or instantiated):
        without it the replay can't take the branch the first run took, so this is nondeterminism."""
        err = cast("dict[str, Any]", error) if isinstance(error, dict) else {}
        recorded = {key: str(err.get(key))[:500] for key in ("module", "type")}  # the class, never the message
        message = (
            f"replay diverged at seq {seq}: {kind} {name!r} failed with {recorded['module']}.{recorded['type']},"
            " which this code can't raise again (the class can't be imported)"
        )
        reason = {
            "type": NONDETERMINISM,
            "message": message[:4000],
            "seq": seq,
            "replayed": {"kind": kind, "name": name},
            "recorded": {"error": recorded},
        }
        await self.quarantine(reason, Nondeterminism(message))

    async def undecodable(self, what: str, exc: Exception) -> NoReturn:
        """A payload or checkpoint this code can't decode: quarantine this task alone (core
        contract, section 6, ``undecodable_checkpoint``), so the rest of a claimed batch carries on."""
        message = f"can't decode the {what}: {exc}"
        await self.quarantine({"type": UNDECODABLE_CHECKPOINT, "message": message[:4000]}, Quarantined(message))

    async def quarantine(self, reason: dict[str, Any], flow: Quarantined) -> NoReturn:
        """Quarantines the task, once the attempt's other work, aborted, has ended."""
        self.lease.log(logging.ERROR, "task %s quarantined: %s", self.task_id, reason["message"])
        reason = bounded(cast("dict[str, JSON]", clean_json(reason)))  # in the error profile, always
        await self.quiesce("it is quarantined", flush=False)
        rows = await self.rt.fetch(QUARANTINE, (*self.claimed.fence, Jsonb(reason)), lease=self.lease)
        if first(rows[0] if rows else None) == "lease_lost":
            self.lose("quarantine")
        self.lease.let_go()
        self.halt = flow
        raise flow
