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

When the connection fails during the COMMIT itself, the outcome is unknown: the checkpoint is read
back on the worker's own connection, and found there, the step committed. Serialization failures and
deadlocks roll the transaction back; the SDK owns it, so it runs it again, a few times. A connection
of the worker's pool found broken when the transaction begins (its server process ended while it
was idle) has run nothing: the pool replaces it, and the try starts again on another one.
"""

from __future__ import annotations

import asyncio
import inspect
import time
import weakref
from collections.abc import Callable, Coroutine
from typing import TYPE_CHECKING, Any, NamedTuple, TypeVar, cast

import psycopg
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from ._codec import JSON, encode
from ._dberrors import TRANSIENT_RETRIES, backoff, db_message, transient, value_profile_error
from ._errors import Quarantined, RipresaError, TransactionEnded, WrongDatabase
from ._sql import CHECKPOINTS, CURRENT_XACT, ENGINE_DATABASE, TRANSACTION_CHECKPOINT

if TYPE_CHECKING:
    from ._run import Run

T = TypeVar("T")
_MISSING = frozenset({"3F000", "42883", "42501"})  # no ripresa_v1, no such function, no access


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
    """The connection failed during COMMIT: whether the transaction committed is unknown."""


class _Stale(Exception):
    """The connection was found broken when the transaction began: nothing ran on it."""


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


async def committed(run: Run, seq: int, name: str) -> JSON | None:
    """After a COMMIT whose outcome is unknown: the step's checkpoint if it committed. A commit still
    in flight holds the task's row lock, so a try made after this finds it (``exists``)."""
    rows = await run.rt.fetch(CHECKPOINTS, (run.task_id, seq - 1, 1), lease=run.lease)
    for row in rows:
        if int(row["seq"]) == seq and row["kind"] == "transaction" and row["name"] == name:
            return row["value"]
    return None


# -- async handlers --------------------------------------------------------------------------------


async def transact(run: Run, seq: int, name: str, fn: Callable[[Any], Any], connection: Any) -> JSON:
    """One try of transactional step ``seq``: its stored envelope once committed, or found committed."""
    tries = stale = 0
    pool = await run.rt.transaction_pool() if connection is None else None
    while True:
        try:
            if pool is not None:
                async with pool.connection() as conn:
                    return await _attempt(run, seq, name, fn, conn)
            await _check(run, connection)
            return await _attempt(run, seq, name, fn, connection)
        except _Refused as refusal:
            return await refused(run, seq, name, refusal)
        except _InDoubt as doubt:
            found = await committed(run, seq, name)
            if found is not None:
                return found
            raise doubt.__cause__ or doubt from None
        except _Stale as broken:
            # Every idle connection of the pool may have ended (a server restart): each is replaced.
            if pool is None or stale >= pool.max_size:
                raise broken.__cause__ or broken from None
            stale += 1
        except psycopg.Error as exc:
            if not transient(exc) or tries >= TRANSIENT_RETRIES:
                raise
            tries += 1
            await asyncio.sleep(backoff(tries))


async def _attempt(run: Run, seq: int, name: str, fn: Callable[[Any], Any], conn: Any) -> JSON:
    begun = committing = False
    try:
        async with conn.transaction():
            cur = conn.cursor(row_factory=dict_row)
            await cur.execute(CURRENT_XACT)  # the transaction's id, before the step's code runs
            xact = _xact(await cur.fetchone())
            begun = True
            result = fn(conn)
            value = await result if inspect.isawaitable(result) else result
            plain = encode(value, f"transaction {name!r}")
            run.check()  # the attempt may no longer act: nothing commits
            if conn.info.transaction_status == TransactionStatus.IDLE:
                raise _Refused("transaction_ended", None)  # the step's code ended it: no need to ask
            failed: BaseException | None = None
            row: dict[str, Any] | None = None
            try:
                params = (*run.claimed.fence, seq, name, Jsonb({"ok": plain}), xact)
                await cur.execute(TRANSACTION_CHECKPOINT, params)
                row = await cur.fetchone()
            except psycopg.Error as exc:
                failed = _mapped(exc)
            if failed is not None:
                raise failed
            stored = _stored(row)
            committing = True
        return stored
    except psycopg.Error as exc:
        if committing and exc.sqlstate is None:
            raise _InDoubt() from exc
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
) -> JSON:
    """``transact`` for a sync handler, in its thread; ``call`` runs a coroutine on the worker's loop."""
    tries = stale = 0
    pool = run.rt.sync_transaction_pool() if connection is None else None
    while True:
        try:
            if pool is not None:
                with pool.connection() as conn:
                    return _attempt_sync(run, seq, name, fn, conn)
            _check_sync(run, call, connection)
            return _attempt_sync(run, seq, name, fn, connection)
        except _Refused as refusal:
            return call(refused(run, seq, name, refusal))
        except _InDoubt as doubt:
            found = call(committed(run, seq, name))
            if found is not None:
                return found
            raise doubt.__cause__ or doubt from None
        except _Stale as broken:
            if pool is None or stale >= pool.max_size:
                raise broken.__cause__ or broken from None
            stale += 1
        except psycopg.Error as exc:
            if not transient(exc) or tries >= TRANSIENT_RETRIES:
                raise
            tries += 1
            time.sleep(backoff(tries))


def _attempt_sync(run: Run, seq: int, name: str, fn: Callable[[Any], Any], conn: Any) -> JSON:
    begun = committing = False
    try:
        with conn.transaction():
            cur = conn.cursor(row_factory=dict_row)
            cur.execute(CURRENT_XACT)  # the transaction's id, before the step's code runs
            xact = _xact(cur.fetchone())
            begun = True
            value = fn(conn)
            if inspect.isawaitable(value):
                raise TypeError("a synchronous handler's transaction must be synchronous; use an async handler")
            plain = encode(value, f"transaction {name!r}")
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
            committing = True
        return stored
    except psycopg.Error as exc:
        if committing and exc.sqlstate is None:
            raise _InDoubt() from exc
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
