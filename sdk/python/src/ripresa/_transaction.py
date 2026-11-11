"""Transactional steps (E08): a step whose SQL commits with its checkpoint, or not at all.

``ctx.transaction(name, fn)`` runs ``fn(conn)`` on a connection to the engine's database, inside a
transaction. Then, on that connection and in that transaction, ``ripresa_v1.transaction_checkpoint``
checks the lease under the task's row lock and writes the checkpoint, and the transaction commits
only when it answers ``stored`` (core contract, "Transactional steps (E08)"). So a step's rows and
its checkpoint exist together or not at all: a lost lease commits nothing, a crash before or during
the commit leaves neither, and a replay returns the stored result without running ``fn``.

* ``exists``: the step committed before (a commit whose reply was lost): roll back, so its SQL
  doesn't commit twice, and return the stored result.
* ``conflict``: the replay diverged: roll back and quarantine (nondeterminism).
* ``corrupt``: the stored checkpoint fails its schema: roll back, then quarantine with the error the
  engine returned (it can't quarantine from inside a transaction that rolls back).
* ``lease_lost``: roll back and stop.
* ``transaction_ended``: the step's code ended its transaction itself (a ``COMMIT`` or ``ROLLBACK``
  it ran), so the call runs in another transaction than the one whose id the step read first: it
  writes nothing, and the step fails with ``TransactionEnded``, never run again. A connection psycopg
  says is out of any transaction is known to be in that case without asking.

When the connection fails during the COMMIT itself, the outcome is unknown: it is settled under the
task's row lock: the same checkpoint call in a new transaction, rolled back, waits for that COMMIT
if it is still in flight, and answers ``exists`` if it committed, ``stored`` if it didn't
(``probe``); if that fails too, the attempt ends without recording anything, as after a lost lease.
Serialization failures and deadlocks roll the transaction back; the SDK owns it, so it runs it
again, a few times, each time only after ``run.check()`` says the attempt may still act. A connection
of the worker's pool found broken when the transaction begins (its server process ended while it
was idle) has run nothing: the pool replaces it, and the try starts again on another one.

An async handler's step runs in a task of its own (``guarded``): the handler's own cancellation
(``asyncio.timeout`` around ``ctx.transaction``) reaches the step's function as usual, but once the
checkpoint call is sent it waits until the transaction's outcome is known, and is delivered then.

The step's ``timeout`` bounds each try's function, as a step's does: at its expiry the function is
aborted and given up, the try fails with ``StepTimeout`` (retried like any failure) and the
transaction rolls back. A function that outlives that, or another abort, still holds the connection,
and nothing it does from then on may commit (``_Hold``): the worker's own connection is closed; the
application's is rolled back once the function settles, and a later step on it waits for that.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import contextvars
import inspect
import logging
import time
import weakref
from collections.abc import AsyncGenerator, Callable, Coroutine, Generator
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, NoReturn, TypeVar, cast

import psycopg
from psycopg import IsolationLevel
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import PoolTimeout

from . import _faults
from ._codec import JSON
from ._dberrors import TRANSIENT_RETRIES, answerless, backoff, db_message, transient, value_profile_error
from ._errors import (
    NotATestInstall,
    ProtocolMismatch,
    Quarantined,
    RipresaError,
    StepTimeout,
    TransactionEnded,
    ValueProfileError,
    WrongDatabase,
)
from ._failure import describe
from ._hello import greet, greet_sync
from ._sql import CURRENT_XACT, ENGINE_DATABASE, TRANSACTION_CHECKPOINT
from ._work import adopt, current, enter, untracked

if TYPE_CHECKING:
    from typing import Self

    from ._run import Run


@contextlib.asynccontextmanager
async def _begun_at(conn: Any, level: IsolationLevel) -> AsyncGenerator[None, None]:
    """The transactions ``conn`` begins in this block begin at ``level``: psycopg puts it in their
    ``BEGIN``. The connection's own setting is back afterwards, while it is usable."""
    previous = conn.isolation_level
    if previous != level:
        await conn.set_isolation_level(level)
    try:
        yield
    finally:
        if previous != level and conn.info.transaction_status == TransactionStatus.IDLE:
            await conn.set_isolation_level(previous)


@contextlib.contextmanager
def _begun_at_sync(conn: Any, level: IsolationLevel) -> Generator[None, None, None]:
    """``_begun_at`` for a synchronous connection."""
    previous = conn.isolation_level
    if previous != level:
        conn.isolation_level = level
    try:
        yield
    finally:
        if previous != level and conn.info.transaction_status == TransactionStatus.IDLE:
            conn.isolation_level = previous


T = TypeVar("T")
_MISSING = frozenset({"3F000", "42883", "42501"})  # no ripresa_v1, no such function, no access

Isolation = Literal["read committed", "repeatable read", "serializable"]
"""A transactional step's isolation level, as PostgreSQL spells it (``transaction_isolation``)."""
_LEVELS: dict[str, IsolationLevel] = {
    "read committed": IsolationLevel.READ_COMMITTED,
    "repeatable read": IsolationLevel.REPEATABLE_READ,
    "serializable": IsolationLevel.SERIALIZABLE,
}


def isolation_level(isolation: object) -> IsolationLevel:
    """The level of ``ctx.transaction``'s ``isolation`` option, which the step's ``BEGIN`` states
    (core contract, "Transactional steps (E08)", rule 3); ``ValueProfileError`` for anything else."""
    level = _LEVELS.get(isolation) if isinstance(isolation, str) else None
    if level is None:
        raise ValueProfileError(
            "isolation", "must be 'read committed' (the default), 'repeatable read' or 'serializable'"
        )
    return level


class EngineDatabase(NamedTuple):
    """What ``ripresa_v1.engine_database()`` says: an opaque id of the database, and its name."""

    id: str
    database: str


# The engine database of each connection an application handed ctx.transaction, once checked.
_checked: weakref.WeakKeyDictionary[Any, EngineDatabase] = weakref.WeakKeyDictionary()


class _Refused(Exception):
    """transaction_checkpoint didn't answer ``stored``: raised inside the transaction, rolling it back."""

    def __init__(self, status: object, value: JSON) -> None:
        super().__init__(status)
        self.status = status
        self.value = value


class _InDoubt(Exception):
    """The connection failed during COMMIT: whether the transaction committed is unknown. ``plain``
    is the result it was committing, for the probe that settles it."""

    def __init__(self, plain: JSON) -> None:
        super().__init__()
        self.plain = plain


class _Stale(Exception):
    """The connection was found broken when the transaction began: nothing ran on it."""


class _Phase:
    """Whether a try of the step is writing its record: from its checkpoint call until the
    transaction's outcome is known (its COMMIT, or the probe after a COMMIT without an answer)."""

    __slots__ = ("writing",)

    def __init__(self) -> None:
        self.writing = False


# An application's connection whose step function outlived its try: rolled back once it settles.
_unwinding: weakref.WeakKeyDictionary[Any, asyncio.Future[None]] = weakref.WeakKeyDictionary()
_unwinding_sync: weakref.WeakKeyDictionary[Any, concurrent.futures.Future[None]] = weakref.WeakKeyDictionary()
_helpers = concurrent.futures.ThreadPoolExecutor(thread_name_prefix="ripresa-transaction")


def _left_log(run: Run, name: str, owned: bool) -> None:
    run.lease.log(
        logging.WARNING,
        "task %s: transactional step %r: its function still runs as its try ends; %s",
        run.task_id, name,
        "the worker's connection it runs on is closed, so the server rolls its transaction back" if owned else
        "the application's connection it runs on is rolled back once it settles",
    )  # fmt: skip


class _Hold:
    """The step's transaction on ``conn``, begun at ``level`` (psycopg puts it in the ``BEGIN``) and
    ended with the try: committed, or rolled back. When the step's function still runs on the
    connection as the try ends (``left``: it outlived its timeout or an abort), nothing it does from
    then on may commit (core contract, "Transactional steps (E08)", rule 8): the worker's own
    connection is closed between two of its statements, so the server rolls the transaction back and
    its next statement fails; the application's, which isn't the SDK's to close, is rolled back once
    the function settles, and a later step on it waits for that (``_unwinding``)."""

    def __init__(self, run: Run, name: str, conn: Any, level: IsolationLevel, owned: bool) -> None:
        self.run, self.name, self.conn, self.level, self.owned = run, name, conn, level, owned
        self.left: asyncio.Future[Any] | None = None
        self._previous: Any = None
        self._tx: Any = None

    async def __aenter__(self) -> Self:
        conn = self.conn
        self._previous = conn.isolation_level
        if self._previous != self.level:
            await conn.set_isolation_level(self.level)
        self._tx = conn.transaction()
        try:
            await self._tx.__aenter__()
        except BaseException:
            await self._restore()
            raise
        return self

    async def __aexit__(self, kind: object, exc: BaseException | None, tb: object) -> bool:
        left = self.left
        if left is not None and not left.done():
            _left_log(self.run, self.name, self.owned)
            if not self.owned:
                with untracked():  # the SDK's: never aborted with the attempt
                    _unwinding[self.conn] = asyncio.ensure_future(self._unwind(left, exc))
                return False
            async with self.conn.lock:  # between two of its statements
                if not left.done():
                    await self.conn.close()
        try:
            return bool(await self._tx.__aexit__(kind, exc, tb))
        finally:
            await self._restore()

    async def _unwind(self, left: asyncio.Future[Any], exc: BaseException | None) -> None:
        await asyncio.wait({left})
        try:
            await self._tx.__aexit__(type(exc) if exc is not None else RipresaError, exc, None)  # ROLLBACK
            await self._restore()
        except Exception as error:  # noqa: BLE001 - the application's connection: it sees the error itself
            self.run.lease.log(logging.WARNING, "task %s: rolling back after transactional step %r failed: %s",
                               self.run.task_id, self.name, describe(error))  # fmt: skip

    async def _restore(self) -> None:
        """Gives the connection its own isolation setting back, ``None`` (the session's default)
        included: an application's connection keeps its level after the step (Python round 12)."""
        conn = self.conn
        if self._previous == self.level or conn.closed:
            return
        if conn.info.transaction_status == TransactionStatus.IDLE:
            await conn.set_isolation_level(self._previous)


class _HoldSync:
    """``_Hold`` for a sync handler's step, whose function runs in a helper thread under a timeout:
    the worker's connection is cancelled and closed; the application's is rolled back by the helper
    thread once the function returns."""

    def __init__(self, run: Run, name: str, conn: Any, level: IsolationLevel, owned: bool) -> None:
        self.run, self.name, self.conn, self.level, self.owned = run, name, conn, level, owned
        self.left: concurrent.futures.Future[Any] | None = None
        self._previous: Any = None
        self._tx: Any = None

    def __enter__(self) -> Self:
        conn = self.conn
        self._previous = conn.isolation_level
        if self._previous != self.level:
            conn.isolation_level = self.level
        self._tx = conn.transaction()
        try:
            self._tx.__enter__()
        except BaseException:
            self._restore()
            raise
        return self

    def __exit__(self, kind: object, exc: BaseException | None, tb: object) -> bool:
        left = self.left
        if left is not None and not left.done():
            _left_log(self.run, self.name, self.owned)
            if not self.owned:
                unwound: concurrent.futures.Future[None] = concurrent.futures.Future()
                _unwinding_sync[self.conn] = unwound
                left.add_done_callback(lambda _: self._unwind(exc, unwound))
                return False
            with contextlib.suppress(Exception):
                self.conn.cancel()  # its statement in flight, if any, ends now
            with self.conn.lock:  # between two of its statements
                if not left.done():
                    self.conn.close()
        try:
            return bool(self._tx.__exit__(kind, exc, tb))
        finally:
            self._restore()

    def _unwind(self, exc: BaseException | None, unwound: concurrent.futures.Future[None]) -> None:
        try:
            self._tx.__exit__(type(exc) if exc is not None else RipresaError, exc, None)  # ROLLBACK
            self._restore()
        except Exception as error:  # noqa: BLE001 - the application's connection: it sees the error itself
            self.run.lease.log(logging.WARNING, "task %s: rolling back after transactional step %r failed: %s",
                               self.run.task_id, self.name, describe(error))  # fmt: skip
        finally:
            unwound.set_result(None)

    def _restore(self) -> None:
        conn = self.conn
        if self._previous == self.level or conn.closed:
            return
        if conn.info.transaction_status == TransactionStatus.IDLE:
            conn.isolation_level = self._previous


async def _function(
    run: Run, name: str, fn: Callable[[Any], Any], conn: Any, timeout: float | None, hold: _Hold
) -> Any:
    """Runs the step's function on ``conn``. With ``timeout``, what it returns to await runs as a
    task of its own, a piece of the attempt: at the timeout it is cancelled and given up, and the try
    fails with ``StepTimeout``; one still running then, or after an abort, is ``hold``'s to end."""
    result = fn(conn)
    if not inspect.isawaitable(result):
        return result
    if timeout is None:
        return await result
    body = asyncio.ensure_future(result)
    work = adopt(body, run.lease, current())
    try:
        done, _ = await asyncio.wait({body}, timeout=timeout)
    except asyncio.CancelledError:
        body.cancel()
        hold.left = body
        raise
    if body in done:
        return body.result()
    body.cancel()
    work.give_up()  # if it ignores the cancellation, it has until the lease's present deadline
    hold.left = body
    raise StepTimeout(f"transaction {name!r} timed out after {timeout} s")


def _function_sync(
    run: Run, name: str, fn: Callable[[Any], Any], conn: Any, timeout: float | None, hold: _HoldSync
) -> Any:
    """``_function`` for a sync handler: with ``timeout``, the function runs in a helper thread,
    given up (not killed) at the timeout."""
    if timeout is None:
        return fn(conn)
    work = run.lease.start(current())
    job = _helpers.submit(contextvars.copy_context().run, _helper, run, work, fn, conn)
    job.add_done_callback(lambda _: run.lease.end(work))
    try:
        return job.result(timeout)
    except concurrent.futures.TimeoutError:
        if not job.cancel():
            work.give_up()  # it runs on in its thread: it has until the lease's present deadline
            hold.left = job
        raise StepTimeout(f"transaction {name!r} timed out after {timeout} s") from None


def _helper(run: Run, work: Any, fn: Callable[[Any], Any], conn: Any) -> Any:
    run.check()
    enter(work)
    return fn(conn)


async def _unwound(conn: Any) -> None:
    """Waits until a step function that outlived its try on ``conn`` has settled and been rolled back."""
    pending = _unwinding.get(conn)
    if pending is not None:
        await asyncio.wait({pending})


def _engine_row(row: dict[str, Any] | None) -> EngineDatabase:
    if row is None or not isinstance(row.get("id"), str):
        raise RipresaError("ripresa_v1.engine_database() returned no id")
    return EngineDatabase(row["id"], str(row.get("database")))


def _wrong(what: str, theirs: str, engine: EngineDatabase) -> WrongDatabase:
    return WrongDatabase(
        f"ctx.transaction: the connection is to {what} {theirs!r}, not the engine's database {engine.database!r}:"
        " a transactional step's SQL and its checkpoint commit in one transaction, so on the engine's database"
    )


def _missing(dbname: str, exc: psycopg.Error, engine: EngineDatabase) -> WrongDatabase:
    return WrongDatabase(
        f"ctx.transaction: the connection's database {dbname!r} has no Ripresa engine its role can use"
        f" ({db_message(exc)}); transactional steps run on the engine's database {engine.database!r}"
    )


def _xact(row: dict[str, Any] | None) -> str:
    """The id of the step's transaction, read by its first statement (``CURRENT_XACT``)."""
    if row is None or not isinstance(row.get("xact_id"), str):
        raise RipresaError("pg_current_xact_id() returned no id")
    return str(row["xact_id"])


def _ended(name: str) -> TransactionEnded:
    return TransactionEnded(
        f"ctx.transaction {name!r}: the step's code ended its transaction itself (it ran COMMIT or ROLLBACK),"
        " so its SQL didn't commit with the step's checkpoint: what it committed stays, the rest rolled back."
        " No checkpoint is written and the step doesn't run again; if the handler retries the task, the SQL"
        " it committed may run again"
    )


def _stored(row: dict[str, Any] | None) -> JSON:
    """The value of a ``stored`` answer; otherwise raises ``_Refused``, inside the transaction."""
    status = row.get("status") if row else None
    if status != "stored" or row is None:
        raise _Refused(status, row.get("value") if row else None)
    return row["value"]


def _mapped(exc: psycopg.Error) -> BaseException:
    """An error of the checkpoint call (not of the step's own SQL): the value profile's, mapped. The
    caller raises it outside its ``except`` block, so the database error, which can quote the
    values sent, isn't attached to it as its context (and a replay rebuilds it exactly)."""
    found = value_profile_error(exc)
    return found if found is not None else exc


async def refused(run: Run, seq: int, name: str, refusal: _Refused) -> JSON:
    """After the rollback: what a status other than ``stored`` means (see the module)."""
    if refusal.status == "exists":
        return refusal.value
    if refusal.status == "conflict":
        await run.diverged(seq, "transaction", name, {"note": "another operation holds this seq"})
    reason = cast("dict[str, Any] | None", refusal.value)
    if refusal.status == "corrupt" and isinstance(reason, dict):
        message = f"task {run.task_id}: the checkpoint at seq {seq} is corrupt"
        await run.quarantine(reason, Quarantined(message))
    if refusal.status == "lease_lost":
        run.lose("transaction_checkpoint")
    if refusal.status == "transaction_ended":
        raise _ended(name)
    raise RipresaError(f"transaction_checkpoint returned {refusal.status!r}")


def _doubt(run: Run, name: str, doubt: _InDoubt) -> None:
    why = describe(doubt.__cause__) if doubt.__cause__ is not None else "no answer"
    run.lease.log(
        logging.WARNING, "task %s: the COMMIT of transactional step %r failed with no answer (%s); asking whether"
        " it committed, under the task's row lock", run.task_id, name, why,
    )  # fmt: skip


async def _probed(run: Run, seq: int, name: str, row: dict[str, Any] | None) -> JSON | None:
    """What the probe's answer means: the stored value if the step committed, None if it didn't."""
    status = row.get("status") if row else None
    if status in ("exists", "stored"):
        verdict = "committed" if status == "exists" else "did not commit"
        run.lease.log(logging.WARNING, "task %s: transactional step %r %s", run.task_id, name, verdict)
        return row["value"] if row is not None and status == "exists" else None
    return await refused(run, seq, name, _Refused(status, row.get("value") if row else None))


async def _greet(run: Run, conn: Any) -> None:
    """``hello`` on a connection of the worker's transaction pools, a probe's included (PYA-B1): a
    database that refuses this SDK's protocol there stops the worker, as on its pool (PY11-B2)."""
    try:
        await greet(conn)
    except (ProtocolMismatch, NotATestInstall) as exc:
        run.rt.refused(exc, "a transaction pool's connection")
        raise


def _greet_sync(run: Run, conn: Any) -> None:
    """``_greet`` for the sync pool, in a sync handler's thread."""
    try:
        greet_sync(conn)
    except (ProtocolMismatch, NotATestInstall) as exc:
        run.rt.refused(exc, "a transaction pool's connection")
        raise


def _gave_up(run: Run, name: str, exc: BaseException) -> NoReturn:
    run.abandon(
        f"the COMMIT of transactional step {name!r} failed with no answer, and so did the call that asks whether"
        f" it committed ({describe(exc)})"
    )


async def probe(run: Run, seq: int, name: str, plain: JSON) -> JSON | None:
    """After a COMMIT whose outcome is unknown: the same ``transaction_checkpoint`` call, in a new
    transaction on a connection of the worker's own, rolled back. It takes the task's row lock,
    which that COMMIT holds while it is in flight, so it answers after it: ``exists``, the step
    committed (its stored value); ``stored``, it didn't (None). ``lease_lost`` stops the attempt, and
    when the probe fails too, the attempt ends without recording anything (``Run.abandon``). It
    begins at READ COMMITTED, whatever the session's default or the step's isolation: at REPEATABLE
    READ or SERIALIZABLE its snapshot, taken before it waits, can't see the row that COMMIT writes,
    and its call would fail with 40001 instead of answering ``exists`` (review 7, F3)."""
    pool = await run.rt.transaction_pool()
    stale = 0
    while True:
        try:
            async with pool.connection() as conn:
                row = await _probe(run, seq, name, plain, conn)
            return await _probed(run, seq, name, row)
        except _Stale as broken:
            stale += 1
            if stale > pool.max_size:
                _gave_up(run, name, broken.__cause__ or broken)
        except (psycopg.Error, PoolTimeout, ProtocolMismatch) as exc:
            _gave_up(run, name, exc)


async def _probe(run: Run, seq: int, name: str, plain: JSON, conn: Any) -> dict[str, Any] | None:
    begun = False
    try:
        await _greet(run, conn)  # hello first on the pool's connections (PYA-B1)
        async with _begun_at(conn, IsolationLevel.READ_COMMITTED), conn.transaction(force_rollback=True):
            cur = conn.cursor(row_factory=dict_row)
            await cur.execute(CURRENT_XACT)
            xact = _xact(await cur.fetchone())
            begun = True
            await cur.execute(TRANSACTION_CHECKPOINT, (*run.claimed.fence, seq, name, Jsonb({"ok": plain}), xact))
            row: dict[str, Any] | None = await cur.fetchone()
            return row
    except psycopg.Error as exc:
        if not begun and conn.broken:
            raise _Stale() from exc
        raise


# -- async handlers --------------------------------------------------------------------------------


async def guarded(
    run: Run,
    seq: int,
    name: str,
    fn: Callable[[Any], Any],
    connection: Any,
    level: IsolationLevel,
    timeout: float | None = None,
) -> JSON:
    """``transact`` in a task of its own, a piece of the attempt (the step's function runs in it).
    A cancellation of the calling code (the handler's own ``asyncio.timeout``, say) reaches it at
    once while the step's function runs or before, as it would in the calling task; once the try's
    checkpoint call is sent, it waits until the transaction's outcome is known, then is delivered
    in place of the step's result or failure. Either way the attempt is spent (core contract,
    section 6, item 19 (c))."""
    phase = _Phase()
    inner = asyncio.ensure_future(transact(run, seq, name, fn, connection, level, phase, timeout))
    adopt(inner, run.lease, current())  # a piece of the attempt, whatever the task factory is
    cancelled: asyncio.CancelledError | None = None
    stored: JSON = None
    while True:
        try:
            stored = await asyncio.shield(inner)
            break
        except asyncio.CancelledError as exc:
            if inner.cancelled():
                if cancelled is not None:  # it reached the step's function, before its checkpoint call
                    run.cancelled(seq, f"transaction {name!r}", " while its function ran")
                raise
            cancelled = exc
            if not phase.writing:
                inner.cancel()  # lands where the try waits now, before its checkpoint call
        except Exception:
            if cancelled is None:
                raise
            break  # the step failed meanwhile: the cancellation is delivered instead
    run.deliver(cancelled, f"transaction {name!r}", seq)
    return stored


async def transact(
    run: Run,
    seq: int,
    name: str,
    fn: Callable[[Any], Any],
    connection: Any,
    level: IsolationLevel,
    phase: _Phase | None = None,
    timeout: float | None = None,
) -> JSON:
    """One try of transactional step ``seq``: its stored envelope once committed, or found committed.
    Failing to get a connection of the worker's own (``PoolTimeout``) or to begin on one (past the
    replaced stale ones) fails the try, the step's failure like any other (rule 9)."""
    tries = stale = 0
    phase = phase or _Phase()
    pool = await run.rt.transaction_pool() if connection is None else None
    while True:
        phase.writing = False
        try:
            if pool is not None:
                async with pool.connection() as conn:
                    return await _attempt(run, seq, name, fn, conn, level, phase, timeout, True)
            await _unwound(connection)
            await _check(run, connection)
            return await _attempt(run, seq, name, fn, connection, level, phase, timeout, False)
        except _Refused as refusal:
            return await refused(run, seq, name, refusal)
        except _InDoubt as doubt:
            _doubt(run, name, doubt)
            found = await probe(run, seq, name, doubt.plain)
            if found is not None:
                return found
            raise doubt.__cause__ or doubt from None
        except _Stale as broken:
            # Every idle connection of the pool may have ended (a server restart): each is replaced.
            if pool is None or stale >= pool.max_size:
                raise broken.__cause__ or broken from None
            stale += 1
            continue
        except psycopg.Error as exc:
            if not transient(exc) or tries >= TRANSIENT_RETRIES:
                raise
            tries += 1
        # 40001 or 40P01 rolled the transaction back. fn, user code, runs again only while the
        # attempt may still act (review 6, R6-5): checked outside the except block, so the database
        # error isn't attached to what it raises.
        phase.writing = False
        await asyncio.sleep(backoff(tries))
        run.check()


async def _attempt(
    run: Run,
    seq: int,
    name: str,
    fn: Callable[[Any], Any],
    conn: Any,
    level: IsolationLevel,
    phase: _Phase,
    timeout: float | None,
    owned: bool,
) -> JSON:
    begun = committing = False
    plain: JSON = None
    stored: JSON = None  # set before the transaction commits
    try:
        if owned:
            await _greet(run, conn)  # hello first on the pool's connections; a lent one's is in _check (PYA-B1)
        async with _Hold(run, name, conn, level, owned) as hold:  # BEGIN ISOLATION LEVEL <the step's>
            cur = conn.cursor(row_factory=dict_row)
            await cur.execute(CURRENT_XACT)  # the transaction's id, before the step's code runs
            xact = _xact(await cur.fetchone())
            begun = True
            # The attempt may have stopped being able to act while the connection was acquired, the
            # transaction begun or its id read (a lost lease the keeper marked meanwhile): the step's
            # function, user code, starts only while it still can (Astra's audit, PYA-B3).
            run.check()
            value = await _function(run, name, fn, conn, timeout, hold)
            plain = run.codec.step(value, f"transaction {name!r}")  # sealed, and checked inside {"ok": ...}
            run.check()  # the attempt may no longer act: nothing commits
            if conn.info.transaction_status == TransactionStatus.IDLE:
                raise _Refused("transaction_ended", None)  # the step's code ended it: no need to ask
            failed: BaseException | None = None
            row: dict[str, Any] | None = None
            phase.writing = True  # until the outcome is known: see guarded
            try:
                params = (*run.claimed.fence, seq, name, Jsonb({"ok": plain}), xact)
                await cur.execute(TRANSACTION_CHECKPOINT, params)
                row = await cur.fetchone()
            except psycopg.Error as exc:
                failed = _mapped(exc)
            if failed is not None:
                raise failed
            stored = _stored(row)
            if _faults.ARMED is not None:
                await _faults.fire("transaction.before_commit")
            committing = True
        if _faults.ARMED is not None:
            await _faults.fire("transaction.commit_unanswered")  # committed; its answer is lost
        return stored
    except psycopg.Error as exc:
        if committing and (answerless(exc) or conn.broken):  # rule 5: no answer, whatever the class says
            raise _InDoubt(plain) from exc
        if not begun and conn.broken:
            raise _Stale() from exc
        raise


async def _check(run: Run, conn: Any) -> None:
    """An application's connection: idle, and to the engine's database (``WrongDatabase``)."""
    if conn.info.transaction_status != TransactionStatus.IDLE:
        raise RipresaError("ctx.transaction: the connection is in a transaction; the step begins and ends its own")
    engine = await run.rt.engine_database()
    found = _checked.get(conn)
    if found is None:
        missing: WrongDatabase | None = None
        try:
            async with conn.transaction():
                await greet(conn)  # the application's connection: hello in this transaction, never retried
                cur = conn.cursor(row_factory=dict_row)
                await cur.execute(ENGINE_DATABASE)
                found = _engine_row(await cur.fetchone())
        except psycopg.Error as exc:
            if exc.sqlstate not in _MISSING:
                raise
            missing = _missing(conn.info.dbname, exc, engine)
        if missing is not None or found is None:
            raise missing or RipresaError("ripresa_v1.engine_database() returned nothing")
        _checked[conn] = found
    if found.id != engine.id:
        raise _wrong("database", found.database, engine)


# -- sync handlers ---------------------------------------------------------------------------------


def transact_sync(
    run: Run,
    call: Callable[[Coroutine[Any, Any, Any]], Any],
    seq: int,
    name: str,
    fn: Callable[[Any], Any],
    connection: Any,
    level: IsolationLevel,
    timeout: float | None = None,
) -> JSON:
    """``transact`` for a sync handler, in its thread; ``call`` runs a coroutine on the worker's loop."""
    tries = stale = 0
    pool = run.rt.sync_transaction_pool() if connection is None else None
    while True:
        try:
            if pool is not None:
                with pool.connection() as conn:
                    return _attempt_sync(run, seq, name, fn, conn, level, timeout, True)
            pending = _unwinding_sync.get(connection)
            if pending is not None:
                pending.result()  # a function that outlived its try on it has settled, rolled back
            _check_sync(run, call, connection)
            return _attempt_sync(run, seq, name, fn, connection, level, timeout, False)
        except _Refused as refusal:
            return call(refused(run, seq, name, refusal))
        except _InDoubt as doubt:
            _doubt(run, name, doubt)
            found = probe_sync(run, call, seq, name, doubt.plain)
            if found is not None:
                return found
            raise doubt.__cause__ or doubt from None
        except _Stale as broken:
            if pool is None or stale >= pool.max_size:
                raise broken.__cause__ or broken from None
            stale += 1
            continue
        except psycopg.Error as exc:
            if not transient(exc) or tries >= TRANSIENT_RETRIES:
                raise
            tries += 1
        # A sync handler can't be interrupted: this check is all that keeps fn from running again
        # once the attempt may no longer act (a lost lease, a cancellation, a shutdown).
        time.sleep(backoff(tries))
        run.check()


def _attempt_sync(
    run: Run,
    seq: int,
    name: str,
    fn: Callable[[Any], Any],
    conn: Any,
    level: IsolationLevel,
    timeout: float | None,
    owned: bool,
) -> JSON:
    begun = committing = False
    plain: JSON = None
    stored: JSON = None  # set before the transaction commits
    try:
        if owned:
            _greet_sync(run, conn)
        with _HoldSync(run, name, conn, level, owned) as hold:  # BEGIN ISOLATION LEVEL <the step's>
            cur = conn.cursor(row_factory=dict_row)
            cur.execute(CURRENT_XACT)  # the transaction's id, before the step's code runs
            xact = _xact(cur.fetchone())
            begun = True
            run.check()  # as in _attempt: user code starts only while the attempt may act (PYA-B3)
            value = _function_sync(run, name, fn, conn, timeout, hold)
            if inspect.isawaitable(value):
                raise TypeError("a synchronous handler's transaction must be synchronous; use an async handler")
            plain = run.codec.step(value, f"transaction {name!r}")  # sealed, and checked inside {"ok": ...}
            run.check()  # the attempt may no longer act: nothing commits
            if conn.info.transaction_status == TransactionStatus.IDLE:
                raise _Refused("transaction_ended", None)  # the step's code ended it: no need to ask
            failed: BaseException | None = None
            row: dict[str, Any] | None = None
            try:
                cur.execute(TRANSACTION_CHECKPOINT, (*run.claimed.fence, seq, name, Jsonb({"ok": plain}), xact))
                row = cur.fetchone()
            except psycopg.Error as exc:
                failed = _mapped(exc)
            if failed is not None:
                raise failed
            stored = _stored(row)
            if _faults.ARMED is not None:
                _faults.fire_sync("transaction.before_commit")
            committing = True
        if _faults.ARMED is not None:
            _faults.fire_sync("transaction.commit_unanswered")  # committed; its answer is lost
        return stored
    except psycopg.Error as exc:
        if committing and (answerless(exc) or conn.broken):  # rule 5: no answer, whatever the class says
            raise _InDoubt(plain) from exc
        if not begun and conn.broken:
            raise _Stale() from exc
        raise


def probe_sync(run: Run, call: Callable[[Coroutine[Any, Any, Any]], Any], seq: int, name: str, plain: JSON) -> JSON:
    """``probe`` for a sync handler, in its thread, on the sync pool."""
    pool = run.rt.sync_transaction_pool()
    stale = 0
    while True:
        try:
            with pool.connection() as conn:
                row = _probe_sync(run, seq, name, plain, conn)
            return call(_probed(run, seq, name, row))
        except _Stale as broken:
            stale += 1
            if stale > pool.max_size:
                _gave_up(run, name, broken.__cause__ or broken)
        except (psycopg.Error, PoolTimeout, ProtocolMismatch) as exc:
            _gave_up(run, name, exc)


def _probe_sync(run: Run, seq: int, name: str, plain: JSON, conn: Any) -> dict[str, Any] | None:
    begun = False
    try:
        _greet_sync(run, conn)
        with _begun_at_sync(conn, IsolationLevel.READ_COMMITTED), conn.transaction(force_rollback=True):
            cur = conn.cursor(row_factory=dict_row)
            cur.execute(CURRENT_XACT)
            xact = _xact(cur.fetchone())
            begun = True
            cur.execute(TRANSACTION_CHECKPOINT, (*run.claimed.fence, seq, name, Jsonb({"ok": plain}), xact))
            row: dict[str, Any] | None = cur.fetchone()
            return row
    except psycopg.Error as exc:
        if not begun and conn.broken:
            raise _Stale() from exc
        raise


def _check_sync(run: Run, call: Callable[[Coroutine[Any, Any, Any]], Any], conn: Any) -> None:
    if conn.info.transaction_status != TransactionStatus.IDLE:
        raise RipresaError("ctx.transaction: the connection is in a transaction; the step begins and ends its own")
    engine: EngineDatabase = call(run.rt.engine_database())
    found = _checked.get(conn)
    if found is None:
        missing: WrongDatabase | None = None
        try:
            with conn.transaction():
                greet_sync(conn)
                cur = conn.cursor(row_factory=dict_row)
                cur.execute(ENGINE_DATABASE)
                found = _engine_row(cur.fetchone())
        except psycopg.Error as exc:
            if exc.sqlstate not in _MISSING:
                raise
            missing = _missing(conn.info.dbname, exc, engine)
        if missing is not None or found is None:
            raise missing or RipresaError("ripresa_v1.engine_database() returned nothing")
        _checked[conn] = found
    if found.id != engine.id:
        raise _wrong("database", found.database, engine)


async def engine_database(fetch: Callable[..., Coroutine[Any, Any, list[dict[str, Any]]]]) -> EngineDatabase:
    """The engine's own database, read on the worker's connection."""
    rows = await fetch(ENGINE_DATABASE, ())
    return _engine_row(rows[0] if rows else None)
