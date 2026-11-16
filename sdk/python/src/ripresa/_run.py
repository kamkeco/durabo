"""One attempt of one task: replay state, sequence numbers and the fenced durable calls.

Shared by ``Context`` (async handlers) and ``SyncContext`` (sync handlers); its coroutines always run
on the worker's event loop. Durable operations get sequence numbers 0, 1, 2, ... in program order:
each is reserved synchronously when the call is made, before anything awaits, so the order the
calls' coroutines first run in (``asyncio.as_completed`` schedules them in any order) doesn't
matter. A checkpoint at ``seq`` that holds another kind or name means the code diverged, and the
task is quarantined with the difference.

The engine calls a durable call makes (its history reads, its record writes) follow one rule when
they fail past the worker's retries (core contract, section 6, item 19): with no answer, the
history may hold an outcome the handler would never see, so the attempt ends without recording
anything (``abandon``) and the error never reaches user code; a write refused with an SQLSTATE
wrote nothing, the error reaches the handler, and no durable call may follow (``spend``). A history
read that fails, refused or not, didn't return what the history holds, which may be the call's
outcome: it ends the attempt as after no answer. A record write runs to its end whatever cancels
the handler's code meanwhile, and the cancellation is delivered once its outcome is known
(``shielded``). The handler's own cancellation of a durable call spends the attempt wherever it
lands, in a record write, a step's function or a history read (``cancelled``).

A suspending call (a sleep, a receive, a child wait) never aborts the attempt's other work (section
6, item 9): it waits until every durable call that started before it has settled and been recorded
and no step function runs (``drain``), and the calls that start while it is in flight wait for its
answer at their start (``held``): resolved, they go on; suspended, they never start.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import threading
import time
import uuid
import weakref
from collections.abc import Coroutine, Generator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, NoReturn, Protocol, TypeVar, cast

import psycopg
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool, ConnectionPool, PoolTimeout

from ._codec import JSON, debug_values, encode, parse_datetime
from ._conn import log
from ._dberrors import answerless, earlier_unanswered
from ._encryption import Codec
from ._errors import (
    NONDETERMINISM,
    UNDECODABLE_CHECKPOINT,
    Abandoned,
    Cancelled,
    CodecError,
    ContinuedAsNew,
    ControlFlow,
    LeaseLost,
    Nondeterminism,
    NotATestInstall,
    ProtocolMismatch,
    Quarantined,
    RipresaError,
    StepError,
    Suspended,
    TaskBound,
    ValueProfileError,
    VersionDrained,
    WaitDeadlock,
    WorkerStopping,
)
from ._failure import bounded, clean_json, describe, error_object, traceback_of
from ._hold import hold
from ._lease import SUSPEND_GRACE_S, Lease, Work
from ._otel import NOSPAN, Span, Telemetry
from ._otel import current as current_span
from ._profile import check_name
from ._sql import (
    CHECKPOINTS,
    CONTINUE_AS_NEW,
    PATCHED,
    PUT_CHECKPOINT,
    QUARANTINE,
    REPLAY_OUTLINE,
    SLEEP,
    TRANSACTION_CHECKPOINT,
    WAIT_RESULTS,
    ClaimedTask,
    first,
)
from ._stepfail import survived
from ._transaction import EngineDatabase
from ._waits import stored_problem
from ._work import current, untracked
from .testing import Boundary, BoundaryInfo, BoundaryPoint, BoundarySignal

if TYPE_CHECKING:
    from ._app import App

wlog = log.getChild("worker")
T = TypeVar("T")
# How an engine call fails past the worker's retries: a database error, no connection, or the
# error call_async maps one to: the value profile's (22023, an input-decoding error), RP003's, RP004's,
# RP005's.
_FAILED = (psycopg.Error, PoolTimeout, ValueProfileError, TaskBound, VersionDrained, WaitDeadlock)
_POLL = 0.005  # how often a held or draining call looks again


def _utc(value: object) -> str | None:
    """A span's time attribute: ISO 8601 in UTC, whatever the session's time zone."""
    return value.astimezone(UTC).isoformat() if isinstance(value, datetime) else None


async def shielded(call: Coroutine[Any, Any, T]) -> tuple[T, asyncio.CancelledError | None]:
    """Awaits ``call`` in a task of its own, to its end, whatever cancels the calling task meanwhile
    (an engine call writing a record: core contract, section 6, item 19 (c)). Returns its result and
    the cancellation that came meanwhile, if one did, for the caller to deliver once it knows the
    outcome. The task isn't a piece of the attempt: the piece awaiting it can't end before it does,
    and neither can the attempt."""
    with untracked():
        inner = asyncio.ensure_future(call)
    cancelled: asyncio.CancelledError | None = None
    while True:
        try:
            return await asyncio.shield(inner), cancelled
        except asyncio.CancelledError as exc:
            if inner.cancelled():  # the loop is closing: nothing is left to wait for
                raise
            cancelled = exc


class Runtime(Protocol):
    """What a run needs from its worker."""

    checkpoint_page: int
    app: App  # whose tasks it runs: a child it spawns belongs to it
    codec: Codec  # how values are stored: the app's encryption, if it has one
    telemetry: Telemetry  # its tracer and meter (``_otel``): none without the extra

    async def fetch(
        self, sql: Any, params: tuple[Any, ...], retries: int = 3, *, lease: Lease | None = None
    ) -> list[dict[str, Any]]: ...

    async def transaction_pool(self) -> AsyncConnectionPool[psycopg.AsyncConnection[Any]]: ...

    def sync_transaction_pool(self) -> ConnectionPool[psycopg.Connection[Any]]: ...

    async def engine_database(self) -> EngineDatabase: ...

    def refused(self, exc: ProtocolMismatch | NotATestInstall, where: str) -> None:
        """The database refused this SDK's protocol, or isn't the test install a virtual clock needs,
        on a connection of the worker's own: the worker stops, as at shutdown. Thread-safe."""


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
        self.operations: weakref.WeakSet[Any] = weakref.WeakSet()  # spawns and sends: not steps, refused too
        self.halt: ControlFlow | None = None
        # Once the attempt is ending: the pieces of its code that may go on (the line of the piece
        # ending it), and what the durable calls of the others raise.
        self.ending: tuple[frozenset[Work], ControlFlow] | None = None
        # The database's time at the claim: from the claim itself once the engine returns it,
        # until then the lease's expiry less the lease this worker asked for.
        expires = claimed.lease_expires_at
        self.claimed_at = claimed.now or (expires - timedelta(seconds=lease.lease_s) if expires else None)
        # The loaded checkpoints the replay hasn't consumed yet (``lookup`` pops each it answers): at the
        # handler's return, any left is history the code didn't replay, whatever its seq (``returned``).
        self._checkpoints: dict[int, Checkpoint] = {}
        # Step failures by seq, not written yet: kind (step or transaction), name, record, and what
        # the handler got.
        self._failed: dict[int, tuple[str, str, dict[str, JSON], BaseException]] = {}
        self._flushing = asyncio.Lock()
        # One page load at a time: two durable calls that both need the next page would otherwise both
        # read it, and the second would put back a checkpoint the first one's call had consumed.
        self._loading = asyncio.Lock()
        self._loaded_through = -1
        # No checkpoint can exist before a task's first attempt: every holder checkpoint is written
        # by a running attempt of its task (catalog I2), every resolver row resolves a wait an
        # attempt registered (I2r), and only a claim raises the epoch. So an attempt at epoch 1
        # starts with an empty history and loads nothing: no prefetch, no page (section 6, item 10).
        # A run after continue_as_new starts empty too, but at a later epoch, and nothing in the
        # claim says so: it loads.
        self._more = claimed.epoch != 1
        self._report: tuple[BaseException, dict[str, JSON], str] | None = None
        # A durable call reached the handler with no record of what the handler saw: why. No
        # durable call may follow (``spend``).
        self.spent: str | None = None
        # Durable calls by seq: running (begun, not settled), held at their start by a suspending
        # call in flight, and the suspending calls in flight (section 6, item 9).
        self._open: dict[int, int] = {}
        self._held: set[int] = set()
        self._holding: set[int] = set()
        self._open_lock = threading.Lock()
        self.handler_settled = False  # the handler has returned or raised
        self.pending_quarantine: dict[str, JSON] | None = None  # decided, for the worker to record
        self.quarantined_at = 0.0  # when it was decided (monotonic)
        # The testing observer (ripresa.testing) and this attempt's signal, set by the worker when it
        # has one; and the attempt's outcome as attempt_ended reports it.
        self.observer: Boundary | None = None
        self.signal: BoundarySignal | None = None
        self.outcome = "aborted"
        self.span: Span = NOSPAN  # the attempt's ``process`` span, set by the worker
        self.replayed: set[int] = set()  # the seqs a checkpoint answered (``ripresa.step.duration``)
        # Patches (core contract, "Changing workflow code (E11)"): the run's history as the attempt
        # found it (``outline``: its highest seq of 0 or more, -1 for none, and its patches' ids),
        # this attempt's answers by id, and the patches it took and hasn't recorded yet, each with
        # the seq k it was taken at (the next durable call's).
        self.last_seq = -1
        self.patches: frozenset[str] = frozenset()
        self._answers: dict[str, bool] = {}
        self._taken: list[tuple[str, int]] = []

    @property
    def task_id(self) -> uuid.UUID:
        return self.claimed.task_id

    async def observe(self, point: BoundaryPoint, *, go_on: bool = True, **where: Any) -> bool:
        """The testing observer at ``point``, awaited on this attempt's own path until it returns or
        the signal aborts: then it, and what it started, is cancelled, and waited for until it has
        ended (it is a piece of the attempt: ``ripresa._hold``). True when it returned; False when the
        hold was aborted or the observer raised (logged: the attempt then stops as at a shutdown). An
        abort by the worker's stop marks the lease ``stopping``, so the stop handling follows. With
        ``go_on`` an abort raises the attempt's control flow, and the operation that came next never
        runs. Called only when ``observer`` is set: absent, it costs nothing."""
        observer, signal = self.observer, self.signal
        assert observer is not None and signal is not None
        info = BoundaryInfo(task_id=self.task_id, epoch=self.claimed.epoch, **where)
        raised = await hold(observer, point, info, signal, self.lease)
        if raised is not None:
            self.lease.log(logging.WARNING, "task %s: the testing observer raised at %s (%s); the attempt stops",
                           self.task_id, point, describe(raised))  # fmt: skip
            self.lease.mark("stopping")
        if not signal.aborted:
            return True
        if self.lease.state() is None:
            self.lease.mark("stopping")  # the worker is stopping: its stop handling, now
        if go_on:
            self.check()
        return False

    @property
    def codec(self) -> Codec:
        """How this attempt's values are stored: sealed after ``encode``, opened before ``decode``."""
        return self.rt.codec

    def settled(self, _: object = None) -> None:
        """The handler has returned or raised (a done callback of its task or job)."""
        self.handler_settled = True

    def returning(self, value: object) -> Returned:
        """Encodes the handler's result, in its first frame (see ``Returned``)."""
        try:
            return Returned(self.codec.seal(encode(value, "result"), "result"))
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
        nothing: another worker may have taken the task over already. Nor is it released: its lease
        runs out and ``tick`` recovers the task (core contract, section 6, item 5; PY-4). Safe from
        any thread."""
        left = self.lease.left()
        if self.halt is None and left < self.lease.lease_s / 2:
            self.lease.mark("deadline")
            exc = LeaseLost(
                f"task {self.task_id}: {max(left, 0.0):.2f} s of its {self.lease.lease_s:g} s lease were left when"
                " its handler was to start, less than half: dropped without running it"
            )
            self.halt = exc
            raise exc
        self.check()

    async def load(self, upto: int, what: str = "the attempt", seq: int | None = None) -> None:
        """Loads checkpoint pages until ``upto`` is covered or there are no more, for ``what`` (the
        durable call at ``seq``, say: see ``read``)."""
        page = self.rt.checkpoint_page
        async with self._loading:
            while self._more and self._loaded_through < upto:
                after = self._loaded_through
                rows = await self.read(CHECKPOINTS, (self.task_id, after, page), "checkpoints", what, seq)
                for row in rows:
                    at = int(row["seq"])  # not seq: that is the durable call's, for every page it loads
                    if at > self._loaded_through:  # each checkpoint loaded once, so consumed once
                        self._checkpoints[at] = Checkpoint(at, row["kind"], row["name"], row["value"])
                        self._loaded_through = at
                if len(rows) < page:
                    self._more = False
                self.lease.log(
                    logging.DEBUG, "task %s: loaded %d checkpoints after seq %d", self.task_id, len(rows), after
                )  # fmt: skip

    async def outline(self) -> None:
        """Reads the run's ``replay_outline`` before the handler runs, at every attempt above
        epoch 1 (rule 2): an attempt at epoch 1 has no history, so ``last_seq`` stays -1 and there
        are no patches. A run after ``continue_as_new`` reads it too: it is empty then."""
        if not self._more:
            return
        rows = await self.read(REPLAY_OUTLINE, (self.task_id,), "replay_outline", "the attempt", None)
        row: Mapping[str, Any] = rows[0] if rows else {}
        last, patches = row.get("last_seq"), row.get("patches")
        self.last_seq = int(last) if isinstance(last, int) else -1
        names = cast("list[object]", patches) if isinstance(patches, list) else []
        self.patches = frozenset(str(p) for p in names)

    def patched(self, change_id: str) -> bool:
        """``ctx.patched``'s answer (rule 3), with ``k`` the seqs reserved so far: this attempt's
        earlier answer for the id; else True when the history records it; else False when the history
        holds a checkpoint at ``k`` or later (the run passed this point without the patch); else True,
        and the patch is taken: recorded with ``k`` by the next ``flush``, before any durable call
        looks its seq up and before any outcome. Takes no seq. The id is checked first (the name rule,
        the ``ripresa:`` prefix: the value profile's error). Safe from any thread."""
        check_name("patch id", change_id)
        if change_id.startswith("ripresa:"):
            raise ValueProfileError("patch id", "ids starting with 'ripresa:' are reserved for the SDK")
        self.check()
        self._check_spent()
        with self._seq_lock:
            answer = self._answers.get(change_id)
            if answer is not None:
                return answer
            k = self.seq
            if change_id in self.patches:
                answer = True
            elif k <= self.last_seq:
                answer = False
            else:
                answer = True
                self._taken.append((change_id, k))
            self._answers[change_id] = answer
        self.lease.log(logging.DEBUG, "task %s: patch %r is %s at seq %d", self.task_id, change_id,
                       "taken" if answer else "not taken", k)  # fmt: skip
        return answer

    async def _record_patch(self, change_id: str, k: int) -> None:
        """Records a taken patch (``patched``, rule 4): ``stored`` and ``exists`` are success;
        ``conflict`` (the run holds a checkpoint at ``k`` or later, which the SDK's own order rules
        out) is nondeterminism, naming that checkpoint as recorded; ``quarantined`` (a corrupt record
        of the id) stops the attempt as an engine-made quarantine; ``lease_lost`` as always. A
        refusal (``RP003``: the run's 1,001st patch, ``TaskBound``) or no answer: see ``write``."""
        what = f"patch {change_id!r}"
        rows, cancelled = await self.write(PATCHED, (*self.claimed.fence, k, change_id), "patched", what, k)
        row: Mapping[str, Any] = rows[0] if rows else {}
        status = row.get("status")
        if status in ("stored", "exists"):
            self.deliver(cancelled, what, k)
            return
        if status == "conflict":
            note = f"the patch was taken before seq {k}, and the history holds this operation at seq {row.get('seq')}"
            recorded = {"kind": row.get("kind"), "name": row.get("name"), "note": note}
            await self.diverged(int(row.get("seq") or k), "patch", change_id, recorded)
        if status == "quarantined":
            self._quarantined_by_engine(f"the record of patch {change_id!r}")
        if status == "lease_lost":
            self.lose("patched")
        raise RipresaError(f"patched returned {status!r}")

    def reserve(self, count: int = 1) -> int:
        """Takes the next sequence number, synchronously, when a durable call is made: in program
        order, whenever its coroutine first runs. The call's arguments are checked before, so a
        refused call takes none. ``count`` consecutive numbers for a call that takes more (a step
        with a reconcile function); returns the first. None once the attempt is spent (``spend``).
        Safe from any thread."""
        self.check()
        self._check_spent()
        with self._seq_lock:
            seq = self.seq
            self.seq += count
        return seq

    def register(
        self, call: Coroutine[Any, Any, T], seq: int, what: str, *, suspends: bool = False, operation: bool = False
    ) -> Coroutine[Any, Any, T]:
        """The coroutine a durable call returns: ``call``, the durable call ``what`` at ``seq``, in
        a frame that spends the attempt when the handler's own cancellation reaches it, wherever it
        lands (``cancelled``). Remembered, so ``ctx.race`` can tell it from others, with whether it
        suspends the run (a sleep), which a race can't take."""
        wrapped = self._spending(call, seq, what)
        self.calls.add(wrapped)
        if suspends:
            self.suspending.add(wrapped)
        if operation:
            self.operations.add(wrapped)
        return wrapped

    async def _spending(self, call: Coroutine[Any, Any, T], seq: int, what: str) -> T:
        with self.opened(seq):
            try:
                return await call
            except asyncio.CancelledError:
                self.cancelled(seq, what)
                raise

    @contextlib.contextmanager
    def opened(self, seq: int) -> Generator[None, None, None]:
        """The durable call at ``seq`` runs here, from its start until it settles: a suspending
        call's ``drain`` waits for it. Safe from any thread (a sync handler's calls)."""
        with self._open_lock:
            self._open[seq] = self._open.get(seq, 0) + 1
        try:
            yield
        finally:
            with self._open_lock:
                left = self._open.get(seq, 1) - 1
                if left > 0:
                    self._open[seq] = left
                else:
                    self._open.pop(seq, None)

    async def held(self, seq: int) -> None:
        """While a suspending call with a lower ``seq`` is in flight, the call at ``seq`` waits at
        its start for its answer: resolved, it goes on; ended (suspended, cancelled), it raises that
        without running anything (section 6, item 9)."""
        if not any(s < seq for s in self._holding):
            return
        self._held.add(seq)
        try:
            while any(s < seq for s in self._holding):
                self.check()
                await asyncio.sleep(_POLL)
        except asyncio.CancelledError:
            if self.halt is None:
                raise
            # The suspending call ended the attempt and aborted its other code: this call never
            # started, and raises what ended it, as any later durable call does.
            raise type(self.halt)(*self.halt.args) from None
        finally:
            self._held.discard(seq)
        self.check()

    async def drain(self, seq: int, what: str) -> None:
        """Before the suspending call at ``seq`` asks the engine (core contract, section 6, item 9;
        E06 rule 5): it aborts nothing. It waits until every other durable call that has started
        (lower ``seq``s; in Python, a later one too if its coroutine began first) has settled, and
        so been recorded (a failure survived, in ``_failed``), and no step function given up by its
        timeout still runs; calls that start meanwhile wait for its answer (``held``), and so does
        it while a suspending call with a lower ``seq`` is in flight. Then the failures the handler
        survived are checkpointed. A call that failed meanwhile and ends the handler isn't
        recorded as survived when the handler settles within two turns of the event loop: the
        attempt is ending then, and this call raises what ends it. Raises the run's control flow
        if the attempt stops first."""
        self._holding.add(seq)
        await asyncio.sleep(0)  # tasks started before this call (gather, create_task) begin first
        waited = False
        while True:
            self.check()
            if any(s < seq for s in self._holding):
                await self.held(seq)  # a suspending call with a lower seq began after this one
                continue
            with self._open_lock:
                busy = sorted(s for s in self._open if s != seq and s not in self._held)
            if not busy and self.lease.given_up_until() is None:
                break
            if not waited:
                waited = True
                self.lease.log(
                    logging.DEBUG, "task %s: %s at seq %d waits for the durable calls before it (%s) to settle",
                    self.task_id, what, seq, ", ".join(map(str, busy)) or "step functions given up on",
                )  # fmt: skip
            await asyncio.sleep(_POLL)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        self.check()
        await self.flush()

    async def lookup(self, seq: int, kind: str, name: str) -> Checkpoint | None:
        """Once the call reserved at ``seq`` runs: the checkpoint to replay, if there is one. A
        suspending call in flight with a lower ``seq`` holds it here first (``held``). The failures
        the handler survived so far are checkpointed first. A call reserved before the attempt was
        spent runs nothing either (``spend``)."""
        self.check()
        self._check_spent()
        await self.held(seq)
        self._check_spent()
        await self.flush()
        if seq > self._loaded_through:
            await self.load(seq, f"{kind} {name!r}", seq)
        found = self._checkpoints.pop(seq, None)  # replayed once: keep only the unreplayed page
        if found is not None:
            self.replayed.add(seq)
        if found is not None and (found.kind != kind or found.name != name):
            await self.diverged(seq, kind, name, {"kind": found.kind, "name": found.name})
        # Read defensively before anything of it reaches user code: exactly the engine's form for its
        # kind, in the value profile, or the task is quarantined (section 6, item 14; PYA-B2).
        problem = None if found is None else stored_problem(found.kind, found.value)
        if problem is not None:
            await self.undecodable(f"checkpoint {seq} ({kind} {name!r})", CodecError(problem))
        return found

    async def returned(self) -> None:
        """The handler returned. If its history still holds operations it didn't replay, it diverged
        from that history (section 6, item 14): quarantine instead of completing, naming the lowest
        such seq. That is every checkpoint no durable call consumed (``lookup``), not only those at or
        after the seqs reserved: a call reserved and then cancelled or closed before it ran took its
        seq and read nothing (final review B1). Checkpoints are paged, so this looks one page ahead:
        a seq past those reserved is on the page after the last one loaded, if anywhere."""
        await self.load(self.seq, "the handler's return")
        if self._checkpoints:
            found = self._checkpoints[min(self._checkpoints)]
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
        if delivered is not exc and not (isinstance(delivered, StepError) and delivered.sqlstate is not None):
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
            # Taken patches first: every checkpoint at a seq of k or more comes after the patch
            # taken at k (rule 4), a survived failure's included.
            while self._taken:
                with self._seq_lock:
                    change_id, k = self._taken.pop(0)
                await self._record_patch(change_id, k)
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
            if time.monotonic() >= lease.expires:
                # Only with stuck_handler='warn' (the watchdog ends the process otherwise): the
                # outcome is given up, the lease expires and the task runs again elsewhere.
                raise LeaseLost(f"task {self.task_id}: work its handler started still runs at the lease deadline")
            now = time.monotonic()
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
        ``finish_step``. A failure or a cancellation meanwhile: see ``write``."""
        self.check(ending=not finishing)
        what = f"{kind} {name!r}"
        params: tuple[Any, ...]
        if kind == "transaction":  # a failure a transactional step's handler survived, written alone
            call = "transaction_checkpoint"
            params = (*self.claimed.fence, seq, name, Jsonb(value), None)  # alone: no step transaction
            rows, cancelled = await self.write(TRANSACTION_CHECKPOINT, params, call, what, seq)
        else:
            call = "put_checkpoint"
            params = (*self.claimed.fence, seq, kind, name, Jsonb(value))
            rows, cancelled = await self.write(PUT_CHECKPOINT, params, call, what, seq)
        row: Mapping[str, Any] = rows[0] if rows else {}
        status = row.get("status", first(row))
        if status in ("stored", "exists"):
            if "value" not in row:
                raise RipresaError(f"{call} answered {status!r} without the stored value")
            if self.observer is not None:
                await self.observe("after_checkpoint", seq=seq, kind=kind, name=name)
            self.deliver(cancelled, what, seq)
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
        self,
        seq: int,
        name: str,
        wake_at: datetime | None,
        delay_ms: int | None,
        line: frozenset[Work],
        replayed: bool = False,
    ) -> None:
        """Durable sleep, a suspending call: once drained (``drain``: nothing is aborted), the
        engine writes the checkpoint, schedules the task and drops the lease, and the attempt ends
        (``_ended``). Returns only when the engine answers ``elapsed``: a replayed sleep whose wake
        time has come by its clock is over, and the attempt goes on under its lease, the calls held
        meanwhile too. A failure or a cancellation meanwhile: see ``write``."""
        what = f"sleep {name!r}"
        where: dict[str, Any] = {"seq": seq, "kind": "sleep", "name": name, "replayed": replayed}
        try:
            await self.drain(seq, what)
            if self.observer is not None:
                await self.observe("before_sleep", **where)
            rows, cancelled = await self.write(
                SLEEP, (*self.claimed.fence, seq, name, wake_at, delay_ms), "sleep", what, seq
            )
            row: Mapping[str, Any] = rows[0] if rows else {}
            status = row.get("status", first(row))
            if self.observer is not None:
                await self.observe("after_sleep", **where, outcome=str(status), go_on=status == "elapsed")
            woke = row.get("wake_at")
            current_span().set("ripresa.sleep.wake_at", _utc(woke))
            if status == "suspended":
                self._ended(Suspended(f"task {self.task_id} sleeps until {row.get('wake_at')}"), line)
            if status == "cancelled":
                self._ended(self._cancelled_instead("sleeping"), line)
        finally:
            self._holding.discard(seq)
        if status == "elapsed":
            self.goes_on()
            self.lease.log(logging.INFO, "task %s: sleep %r at seq %d is over (the engine says it woke at %s)",
                           self.task_id, name, seq, row.get("wake_at"))  # fmt: skip
            self.deliver(cancelled, what, seq)
            return
        if status == "quarantined":
            self._quarantined_by_engine(f"the checkpoint of sleep {name!r} at seq {seq}")
        if status == "conflict":
            await self.diverged(seq, "sleep", name, {"note": "another operation holds this seq"})
        if status == "lease_lost":
            self.lose("sleep")
        self.goes_on()
        raise RipresaError(f"sleep returned {status!r}")

    def _cancelled_instead(self, doing: str) -> Cancelled:
        exc = Cancelled(f"task {self.task_id}: cancelled instead of {doing} (a cancellation was pending)")
        exc.acknowledged = True
        return exc

    def _ended(self, flow: ControlFlow, line: frozenset[Work]) -> NoReturn:
        """A suspending call ended the attempt (it suspended, or the task was cancelled instead): the
        engine has let go of it. Every later durable call raises ``flow`` without running anything
        (those held at their start included), the attempt's other code is aborted, and all of it has
        a second to end (``Lease.let_go``)."""
        self.halt = flow
        self.lease.let_go()
        here = current()
        keep: frozenset[Work] = line | here.line() if here is not None else line
        self.ending = (keep, Abandoned(f"task {self.task_id}: the attempt has ended: this code of it is aborted"))
        self._abort(keep)
        raise flow

    async def op(self, sql: Any, args: tuple[Any, ...], seq: int, kind: str, name: str) -> Mapping[str, Any]:
        """An E06 operation that keeps the lease (``spawn``, a durable ``send``), made at once beside
        the attempt's other work: its row once the engine stored it, or found it stored (``exists``).
        ``conflict`` is nondeterminism; ``quarantined`` (a corrupt checkpoint at ``seq``) and
        ``lease_lost`` stop the attempt (E06 rule 4). A failure: see ``write`` (RP003 is
        ``TaskBound``)."""
        what = f"{kind} {name!r}"
        rows, cancelled = await self.write(sql, (*self.claimed.fence, seq, name, *args), kind, what, seq)
        row: Mapping[str, Any] = rows[0] if rows else {}
        status = row.get("status")
        if status in ("stored", "exists"):
            self.deliver(cancelled, what, seq)
            return row
        if status == "conflict":
            await self.diverged(seq, kind, name, {"note": "another operation holds this seq"})
        if status == "quarantined":
            self._quarantined_by_engine(f"the checkpoint at seq {seq}")
        if status == "lease_lost":
            self.lose(kind)
        raise RipresaError(f"{kind} returned {status!r}")

    async def wait(
        self, sql: Any, args: tuple[Any, ...], seq: int, kind: str, name: str, line: frozenset[Work]
    ) -> JSON:
        """A wait with no checkpoint at its seq (``receive``, ``wait_tasks``), made as a sleep is,
        once drained (E06 rule 5): ``resolved`` (a message queued, the children final, a timeout of
        0) and ``exists`` return the outcome, and the attempt goes on under its lease with the calls
        held meanwhile; ``waiting`` suspends the task, ending the attempt, and ``cancelled`` cancels
        it instead (``_ended``)."""
        what = f"{kind} {name!r}"
        try:
            await self.drain(seq, what)
            rows, cancelled = await self.write(sql, (*self.claimed.fence, seq, name, *args), kind, what, seq)
            row: Mapping[str, Any] = rows[0] if rows else {}
            status = row.get("status")
            deadline = row.get("deadline_at")
            current_span().set("ripresa.wait.deadline_at", _utc(deadline))
            if status == "waiting":
                until = f", until {deadline.isoformat()} at the latest" if isinstance(deadline, datetime) else ""
                self._ended(Suspended(f"task {self.task_id} waits ({what} at seq {seq}{until})"), line)
            if status == "cancelled":
                self._ended(self._cancelled_instead("waiting"), line)
        finally:
            self._holding.discard(seq)
        if status in ("resolved", "exists"):
            self.goes_on()
            self.deliver(cancelled, what, seq)
            return cast("JSON", row.get("outcome"))
        if status == "quarantined":
            self._quarantined_by_engine(f"the checkpoint at seq {seq}")
        if status == "conflict":
            await self.diverged(seq, kind, name, {"note": "another operation holds this seq"})
        if status == "lease_lost":
            self.lose(kind)
        self.goes_on()
        raise RipresaError(f"{kind} returned {status!r}")

    async def wait_rows(self, seq: int, after: int, count: int, what: str) -> list[dict[str, Any]]:
        """The rows a child wait at ``seq`` recorded (``wait_results``), read without the lease in
        pages of the checkpoint page, from position ``after`` + 1 until ``count`` rows (E06 rule 7):
        a history read inside a durable call (``read``)."""
        rows: list[dict[str, Any]] = []
        page = self.rt.checkpoint_page
        last = after
        while len(rows) < count:
            got = await self.read(WAIT_RESULTS, (self.task_id, seq, last, page), "wait_results", what, seq)
            self.lease.log(
                logging.DEBUG, "task %s: loaded %d results of the child wait at seq %d after idx %d",
                self.task_id, len(got), seq, last,
            )  # fmt: skip
            rows.extend(got)
            if len(got) < page or not got:
                break
            last = int(got[-1]["idx"])
        return rows

    async def continue_as_new(self, payload: JSON, options: dict[str, JSON], line: frozenset[Work]) -> NoReturn:
        """Ends the run as an outcome does (E06 rule 11), not as a sleep: the attempt's other work is
        aborted and settles, the failures the handler survived are checkpointed, then the engine
        records the attempt as succeeded, deletes the history and makes the task ready with the new
        payload, its next run. No answer ends the attempt without recording anything; a refusal
        reaches the handler, and the attempt goes on under its lease (the work aborted for it stays
        aborted). It takes no seq, so a spent attempt may call it."""
        self.check()
        await self.quiesce("it continues as new", line)
        self.check()
        (rows, failure), _ = await shielded(
            self._fetch(CONTINUE_AS_NEW, (*self.claimed.fence, Jsonb(payload), Jsonb(options)))
        )
        if failure is not None:
            if answerless(failure):
                self.abandon(
                    f"continue_as_new failed with no answer ({describe(failure, limit=300)}), so the task may have"
                    " continued as new already"
                )
            self.ending = None
            self.lease.ending = None  # renewed again
            raise failure
        row: Mapping[str, Any] = rows[0] if rows else {}
        status = row.get("status")
        if status == "continued":
            self.lease.log(logging.INFO, "task %s continued as new (run %d ends; the next one starts at %s)",
                           self.task_id, self.claimed.run, row.get("run_at"))  # fmt: skip
            self._ended(ContinuedAsNew(f"task {self.task_id} continued as new"), line)
        if status == "cancelled":
            self._ended(self._cancelled_instead("continuing as new"), line)
        if status == "lease_lost":
            self.lose("continue_as_new")
        self.goes_on()
        raise RipresaError(f"continue_as_new returned {status!r}")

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
        await self.suspend(seq, name, wake, None, line, replayed=True)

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

    # -- engine calls of durable calls (core contract, section 6, item 19) -------------------------

    async def _fetch(self, sql: Any, params: tuple[Any, ...]) -> tuple[list[dict[str, Any]], BaseException | None]:
        """One lease-owned engine call, with the worker's retries: its rows, or how it failed."""
        try:
            return await self.rt.fetch(sql, params, lease=self.lease), None
        except _FAILED as exc:
            self.goes_on()  # no answer ended the attempt: what follows decides (``failed``, ``abandon``)
            return [], exc

    def goes_on(self) -> None:
        """The attempt goes on after a call that could have ended it (a sleep over, a wait resolved, a
        refusal): the renewer's answers about its lease count again (``Lease.reporting``)."""
        self.lease.reporting = False

    async def read(
        self, sql: Any, params: tuple[Any, ...], call: str, what: str, seq: int | None
    ) -> list[dict[str, Any]]:
        """An engine call that reads for ``what`` (the durable call at ``seq``): its rows. Inside a
        durable call (``seq`` given), a failure never reaches the handler, with an answer or
        without: a refused read wrote nothing, but it didn't return what the history holds either,
        and that may be the call's outcome, recorded by an earlier attempt. So the attempt ends
        without recording anything (``abandon``), as after no answer (core contract, section 6,
        item 19 (a); review 8, N2). The worker's own reads outside durable calls (the prefetch, the
        look-ahead after the handler returns) follow ``failed``: no handler is left to reach, so a
        refusal fails the attempt with its error."""
        try:
            rows, failure = await self._fetch(sql, params)
        except asyncio.CancelledError:
            if seq is not None:
                self.cancelled(seq, what, " while it read the history")
            raise
        if failure is not None:
            if seq is None or answerless(failure):
                self.failed(failure, call, what, seq)
            self.abandon(
                f"{call} for {what} at seq {seq} failed ({describe(failure, limit=300)}), so the history, which may"
                " hold that call's outcome, can't be read"
            )
        return rows

    async def write(
        self, sql: Any, params: tuple[Any, ...], call: str, what: str, seq: int
    ) -> tuple[list[dict[str, Any]], asyncio.CancelledError | None]:
        """An engine call that writes the record of ``what``, the durable call at ``seq`` (a
        checkpoint, a sleep): its rows, and the cancellation that came while it ran, if one did,
        which the caller delivers once it has read the answer (``deliver``). The call runs to its
        end whatever cancels the calling code meanwhile (``shielded``), so its outcome is always
        known: a cancellation can't leave a record the handler never hears of. A failure is handled
        as ``failed`` says, the cancellation delivered in place of a refusal's error."""
        (rows, failure), cancelled = await shielded(self._fetch(sql, params))
        if failure is not None:
            self.failed(failure, call, what, seq, cancelled)
        return rows, cancelled

    def failed(
        self, failure: BaseException, call: str, what: str, seq: int | None, cancelled: BaseException | None = None
    ) -> NoReturn:
        """Engine call ``call`` for ``what`` failed past the worker's retries. With no answer
        (``answerless``), it may have written what the handler would never see: the attempt ends
        without recording anything (``abandon``), and the error never reaches user code. Refused with
        an SQLSTATE on a session that goes on, it wrote nothing: the error is raised (or the
        cancellation that came meanwhile), and no durable call may follow (``spend``)."""
        at = f" at seq {seq}" if seq is not None else ""
        if answerless(failure):
            how = describe(failure, limit=300)
            earlier = earlier_unanswered(failure)
            if earlier is not None:  # a refusal after a try with no answer (review 8, N1)
                how = f"an earlier try had none: {describe(earlier, limit=300)}; the last try: {how}"
            self.abandon(
                f"{call} for {what}{at} failed with no answer ({how}), so the history may hold an outcome the handler"
                " would never see"
            )
        self.spend(seq, what, f"{call} failed ({describe(failure, limit=300)}), leaving no record")
        raise cancelled if cancelled is not None else failure

    def deliver(self, cancelled: asyncio.CancelledError | None, what: str, seq: int) -> None:
        """Raises the cancellation that came while the record of ``what`` was written, now that the
        write's outcome is known, in place of what the call would have given (``cancelled``)."""
        if cancelled is None:
            return
        self.cancelled(seq, what, " while its record was written")
        raise cancelled

    def cancelled(self, seq: int | None, what: str, where: str = "") -> None:
        """A cancellation reached the durable call ``what`` at ``seq`` (``where`` it landed). Unless
        the SDK itself is aborting this code (an attempt that ends, is stopped or lost its lease:
        its durable calls raise anyway), it is the handler's own (``asyncio.timeout`` around
        ``ctx.step``), and the call may have done part of what it does: run its function, recorded
        its outcome, or read a history the handler won't see. So no durable call may follow
        (``spend``), wherever it landed, and a retry replays the call (core contract, section 6,
        item 19 (c))."""
        if self.halt is None and self.ending is None and self.lease.state() is None:
            self.spend(seq, what, f"the handler's own code cancelled it{where}")

    def spend(self, seq: int | None, what: str, why: str) -> None:
        """A durable call reached the handler without a record of what the handler saw there (a
        definite refusal, or its own cancellation, wherever it landed), so a replay could take
        another branch at it: every later durable call of the attempt fails at once, and the
        handler can only return or raise; a retry of the task replays the call (section 6, item 19
        (b)). The first reason stays."""
        if self.spent is not None:
            return
        at = f" at seq {seq}" if seq is not None else ""
        self.spent = f"{what}{at}: {why}"
        self.lease.log(
            logging.WARNING, "task %s: %s; this attempt makes no durable call after it", self.task_id, self.spent
        )

    def _check_spent(self) -> None:
        if self.spent is not None:
            raise RipresaError(
                f"task {self.task_id}: {self.spent}, so this attempt can make no durable call after it: the handler"
                " can return or raise, and a retry of the task replays that call"
            )

    async def diverged(self, seq: int, kind: str, name: str, recorded: Mapping[str, Any] | None = None) -> NoReturn:
        """Nondeterminism: quarantine the task with the difference, then unwind. The reason is
        exactly ``{"type", "message", "seq", "replayed": {"kind", "name"}, "recorded": {"kind",
        "name"}}`` (core contract, "Changing workflow code (E11)", Nondeterminism's reason): what
        else is known (``recorded``'s ``note``: which check of one kind and name failed) goes into
        the message. ``recorded`` without a kind is an engine's ``conflict``, which names nothing:
        the checkpoint at ``seq`` is read to name it. Diagnostics name seqs, kinds, names and
        classes only: no checkpoint value, payload or result reaches the task's error or the logs."""
        note = None if recorded is None else recorded.get("note")
        if recorded is None or "kind" not in recorded:
            recorded = await self._recorded_at(seq)
        theirs = {"kind": str(recorded["kind"]), "name": str(recorded["name"])}
        if theirs == {"kind": kind, "name": name}:
            message = f"replay diverged at seq {seq} ({kind} {name!r})"
        else:
            message = (
                f"replay diverged at seq {seq}: the code ran {kind} {name!r}, the history has {theirs['kind']}"
                f" {theirs['name']!r} there"
            )
        if note is not None:
            message = f"{message}: {note}"
        reason = {
            "type": NONDETERMINISM,
            "message": message[:4000],
            "seq": seq,
            "replayed": {"kind": kind, "name": name},
            "recorded": theirs,
        }
        await self.quarantine(reason, Nondeterminism(message))

    async def _recorded_at(self, seq: int) -> dict[str, str]:
        """The kind and name of the checkpoint at ``seq``, read when an engine call answered
        ``conflict`` (which names nothing): the history holds another operation there, written after
        this attempt loaded it. A read that fails ends the attempt (``read``)."""
        rows = await self.read(CHECKPOINTS, (self.task_id, seq - 1, 1), "checkpoints", "the conflict", seq)
        row = rows[0] if rows and int(rows[0]["seq"]) == seq else None
        if row is None:
            return {"kind": "unknown", "name": ""}
        return {"kind": str(row["kind"]), "name": str(row["name"])}

    async def unreplayable(self, seq: int, name: str, error: JSON, kind: str = "step") -> NoReturn:
        """A checkpointed step failure whose exception class can't be imported (or instantiated):
        without it the replay can't take the branch the first run took, so this is nondeterminism,
        within one kind and name: the class goes into the message, never the error's message."""
        err = cast("dict[str, Any]", error) if isinstance(error, dict) else {}
        cls = ".".join(str(err.get(key))[:500] for key in ("module", "type"))
        note = f"it failed with {cls}, which this code can't raise again (the class can't be imported)"
        await self.diverged(seq, kind, name, {"kind": kind, "name": name, "note": note})

    async def undecodable(self, what: str, exc: Exception) -> NoReturn:
        """A payload or checkpoint this code can't decode: quarantine this task alone (core
        contract, section 6, ``undecodable_checkpoint``), so the rest of a claimed batch carries on."""
        message = f"can't decode the {what}: {exc}"
        await self.quarantine({"type": UNDECODABLE_CHECKPOINT, "message": message[:4000]}, Quarantined(message))

    async def quarantine(self, reason: dict[str, Any], flow: Quarantined) -> NoReturn:
        """Decides to quarantine the task, at once: every further durable call raises ``flow``, and
        the attempt's other tracked code, the handler included, is aborted; only the piece calling
        goes on, to raise it. Whether the handler awaits that piece is never inferred from who
        started it (a background task need not be awaited). The fenced quarantine is the worker's to
        record, through the attempt's outcome path (``record_quarantine``), once the handler and
        every tracked body have settled: recorded, the task could be resumed and run elsewhere while
        this code still ran. Nothing here waits, since the handler may itself be awaiting the call
        that raises this. The lease isn't renewed from now on (section 6, item 9; PYA-B4)."""
        self.check()
        self.lease.log(logging.ERROR, "task %s quarantined: %s", self.task_id, reason["message"])
        self.pending_quarantine = bounded(cast("dict[str, JSON]", clean_json(reason)))  # in the error profile
        self.quarantined_at = time.monotonic()
        here = current()
        keep: frozenset[Work] = frozenset({here}) if here is not None else frozenset()
        self.ending = (
            keep,
            Abandoned(f"task {self.task_id}: the attempt is ending (it is quarantined): this code of it is aborted"),
        )
        self.lease.ending = "it is quarantined"
        self.halt = flow
        self._abort(keep)
        raise flow

    async def record_quarantine(self) -> None:
        """Records the quarantine ``quarantine`` decided, once none of the attempt's user code runs:
        what still runs is aborted again every 100 ms, within the second a suspension's code gets to
        end (``SUSPEND_GRACE_S``, counted from the decision). Code still running then, or a handler
        that settled only later, is stuck: the quarantine stays unrecorded, the lease runs out (the
        watchdog's exit at its local deadline applying), and the next attempt meets the same history
        and quarantines on replay. Never raises: a lost lease or a failed call leaves it the same."""
        reason = self.pending_quarantine
        if reason is None:
            return
        self.pending_quarantine = None
        lease, epoch = self.lease, self.claimed.epoch
        until = self.quarantined_at + SUSPEND_GRACE_S
        abort_at = 0.0
        while lease.running > 0 or time.monotonic() > until:
            if time.monotonic() > until:
                lease.log(
                    logging.ERROR, "task %s: its code still ran %g s after its quarantine was decided, so the quarantine"
                    " isn't recorded: its lease runs out, and the next attempt meets the same history (epoch %d)",
                    self.task_id, SUSPEND_GRACE_S, epoch,
                )  # fmt: skip
                return
            now = time.monotonic()
            if now >= abort_at:
                abort_at = now + 0.1
                self._abort(frozenset())
            await asyncio.sleep(0.01)
        if lease.state() in ("lost", "deadline"):
            lease.log(
                logging.WARNING,
                "task %s: the lease went before its quarantine was recorded (epoch %d)",
                self.task_id,
                epoch,
            )
            return
        (rows, failure), _ = await shielded(self._fetch(QUARANTINE, (*self.claimed.fence, Jsonb(reason))))
        if failure is not None:
            lease.mark("lost")
            lease.log(
                logging.ERROR, "task %s: its quarantine couldn't be recorded (%s); its lease runs out, and the next"
                " attempt meets the same history (epoch %d)", self.task_id, describe(failure, limit=300), epoch,
            )  # fmt: skip
            return
        if first(rows[0] if rows else None) == "lease_lost":
            lease.log(
                logging.WARNING,
                "task %s: the lease was lost before its quarantine was recorded (epoch %d)",
                self.task_id,
                epoch,
            )
            return
        lease.let_go()
