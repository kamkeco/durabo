"""Transactional steps, idempotency keys and started markers (E08), on queue tx; the fault test's
workload, tx_crash, on queue txcrash.

The tests create ``public.tx_ledger (task_id uuid, epoch bigint, n int)`` in the engine's database
before a worker starts; a transactional step's rows go there, so they count its executions. The
fault test also creates ``public.tx_trace``, where tx_crash records how far each attempt got.
"""

from __future__ import annotations

import asyncio
import os
import random
import time
from typing import Any

import psycopg
import psycopg.errors
from ripresa import Context, RetryPolicy, StepError, StepTimeout, SyncContext, WrongDatabase

from tasks import FX_URL, app, fx, ledger

LEDGER = "insert into public.tx_ledger (task_id, epoch, n) values (%s, %s, %s)"
_tries: dict[str, int] = {}


def _tried(ctx: Context | SyncContext, what: str) -> int:
    key = f"{ctx.task_id}/{what}"
    _tries[key] = _tries.get(key, 0) + 1
    ledger.record(FX_URL, key, "try", task_id=str(ctx.task_id), attempt=ctx.epoch)
    return _tries[key]


@app.task("tx_basic", queue="tx")
async def tx_basic(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """A transactional step that writes a row and returns a value, then a sleep: the replay returns
    the stored value without running the step again. ``conflict``: the first try of the step meets a
    serialization failure (40001), so the SDK runs the transaction again."""

    async def debit(conn: psycopg.AsyncConnection[Any]) -> dict[str, Any]:
        if _tried(ctx, "debit") == 1 and p.get("conflict"):
            await conn.execute("do $$ begin raise exception using errcode = '40001', message = 'simulated'; end $$")
        await conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 1))
        row = await (
            await conn.execute("select count(*) from public.tx_ledger where task_id = %s", (ctx.task_id,))
        ).fetchone()
        return {"rows": int(row[0]) if row else -1, "key": ctx.idempotency_key("debit")}

    first = await ctx.transaction("debit", debit)
    await ctx.sleep(0.2)
    return {"first": first, "epoch": ctx.epoch}


@app.task("tx_basic_sync", queue="tx")
def tx_basic_sync(ctx: SyncContext, p: dict[str, Any]) -> dict[str, Any]:
    def debit(conn: psycopg.Connection[Any]) -> dict[str, Any]:
        if _tried(ctx, "debit") == 1 and p.get("conflict"):
            conn.execute("do $$ begin raise exception using errcode = '40001', message = 'simulated'; end $$")
        conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 1))
        row = conn.execute("select count(*) from public.tx_ledger where task_id = %s", (ctx.task_id,)).fetchone()
        return {"rows": int(row[0]) if row else -1, "key": ctx.idempotency_key("debit")}

    first = ctx.transaction("debit", debit)
    ctx.sleep(0.2)
    return {"first": first, "epoch": ctx.epoch}


@app.task("tx_fails", queue="tx")
async def tx_fails(ctx: Context, p: dict[str, Any]) -> str:
    """The step's function writes a row, then raises: its transaction rolls back, the handler
    survives the failure, which is checkpointed; the replay raises it again without running it."""

    async def debit(conn: psycopg.AsyncConnection[Any]) -> int:
        _tried(ctx, "debit")
        await conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 1))
        raise ValueError("insufficient funds")

    try:
        await ctx.transaction("debit", debit)
        caught = "no error"
    except ValueError as exc:
        caught = f"caught {exc}"
    await ctx.sleep(0.2)
    return caught


@app.task("tx_lease", queue="tx")
async def tx_lease(ctx: Context, p: dict[str, Any]) -> int:
    """The step's function writes a row, records that it is inside, and waits for the test's signal
    (a row in public.tx_signal), during which the test expires the lease in the database: the
    checkpoint call answers lease_lost (or a renewal finds it lost first) and nothing commits."""

    async def debit(conn: psycopg.AsyncConnection[Any]) -> int:
        await conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 1))
        if ctx.epoch == 1:
            fx(ctx, "debit", "inside", fenced=False)
            for _ in range(400):
                cur = await conn.execute("select 1 from public.tx_signal where task_id = %s", (ctx.task_id,))
                if await cur.fetchone():
                    break
                await asyncio.sleep(0.05)
        return ctx.epoch

    return await ctx.transaction("debit", debit)


RAISES = {
    "40001": "do $$ begin raise exception using errcode = '40001', message = 'simulated'; end $$",
    "40P01": "do $$ begin raise exception using errcode = '40P01', message = 'simulated'; end $$",
}


@app.task("tx_rerun_sync", queue="tx")
def tx_rerun_sync(ctx: SyncContext, p: dict[str, Any]) -> int:
    """The step's function writes a row; in its first try it records that it is inside and waits for
    the test's signal (a row in public.tx_signal), during which the test expires the lease and the
    renewer finds it lost. Then it raises ``code`` (40001 or 40P01), which the SDK answers by running
    the transaction again. A sync handler can't be interrupted, so only the SDK's check before that
    rerun keeps the function from running again in an attempt that lost its lease (review 6, R6-5)."""
    raises = RAISES[p["code"]]

    def debit(conn: psycopg.Connection[Any]) -> int:
        tries = _tried(ctx, "debit")
        conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 1))
        if ctx.epoch == 1 and tries == 1:
            fx(ctx, "debit", "inside", fenced=False)
            for _ in range(400):
                if conn.execute("select 1 from public.tx_signal where task_id = %s", (ctx.task_id,)).fetchone():
                    break
                time.sleep(0.05)
            conn.execute(raises)
        return ctx.epoch

    return ctx.transaction("debit", debit)


@app.task("tx_connections", queue="tx")
async def tx_connections(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """Transactional steps on the application's own connections: one to the engine's database
    commits; one to another Ripresa database and one to a database without Ripresa raise
    WrongDatabase before anything runs on them."""
    out: dict[str, Any] = {}

    async def write(conn: psycopg.AsyncConnection[Any]) -> str:
        await conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 1))
        return conn.info.dbname

    for label, url in (("engine", os.environ["RIPRESA_DSN"]), ("other", p["other"]), ("plain", p["plain"])):
        async with await psycopg.AsyncConnection.connect(url, autocommit=True) as conn:
            try:
                out[label] = {"ok": await ctx.transaction(f"write {label}", write, connection=conn)}
            except WrongDatabase as exc:
                out[label] = {"error": str(exc)}
    return out


@app.task("tx_ends", queue="tx")
async def tx_ends(ctx: Context, p: dict[str, Any]) -> int:
    """The step's function writes a row, then ends the step's transaction itself, as ``how`` says
    (review 6, R6-3): raw ``commit`` or ``rollback``, ``commit_begin`` (a COMMIT, then a BEGIN, so
    the checkpoint call runs in another open transaction), or psycopg's ``conn_commit`` or
    ``conn_rollback``, which psycopg refuses inside a transaction block."""
    how = p["how"]

    async def debit(conn: psycopg.AsyncConnection[Any]) -> int:
        await conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 1))
        if how in ("commit", "rollback"):
            await conn.execute(how)
        elif how == "commit_begin":
            await conn.execute("commit")
            await conn.execute("begin")
        elif how == "conn_commit":
            await conn.commit()
        elif how == "conn_rollback":
            await conn.rollback()
        return 1

    return await ctx.transaction("debit", debit)


DUPLICATE = "insert into public.tx_unique (id) values (1)"


def _saw(exc: BaseException) -> dict[str, Any]:
    """What a handler sees of a step failure."""
    return {
        "step_error": isinstance(exc, StepError),
        "class": type(exc).__name__,
        "type_name": getattr(exc, "type_name", None),
        "sqlstate": getattr(exc, "sqlstate", None),
        "message": getattr(exc, "message", None),
    }


def _duplicate() -> None:
    with psycopg.connect(os.environ["RIPRESA_DSN"], autocommit=True) as conn:
        conn.execute(DUPLICATE)


@app.task("tx_unique", queue="tx")
async def tx_unique(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """psycopg's errors are stored as {"type": "DatabaseError", "message", "sqlstate"} (contract
    section 6, item 17): a step and a transactional step whose SQL raises 23505 (the test's
    public.tx_unique holds id 1), both survived, so both are checkpointed, and a step whose SQL raises
    22P02, stored with its primary message as is. The handler records what it saw of each
    (``seen/report``), sleeps (attempt 2 replays them), and with ``raise`` lets a 23505 out of the
    handler, the task's error."""
    seen: dict[str, Any] = {}
    try:
        await ctx.step("step", _duplicate)
    except Exception as exc:  # noqa: BLE001 - what the handler sees is the test's subject
        seen["step"] = _saw(exc)

    async def insert(conn: psycopg.AsyncConnection[Any]) -> None:
        await conn.execute(DUPLICATE)

    try:
        await ctx.transaction("transaction", insert)
    except Exception as exc:  # noqa: BLE001 - what the handler sees is the test's subject
        seen["transaction"] = _saw(exc)

    def malformed() -> None:  # the step's own SQL: 22P02, whose message quotes the value
        with psycopg.connect(os.environ["RIPRESA_DSN"], autocommit=True) as conn:
            conn.execute("select 'abc'::int")

    try:
        await ctx.step("decode", malformed)
    except Exception as exc:  # noqa: BLE001 - what the handler sees is the test's subject
        seen["decode"] = _saw(exc)
    fx(ctx, "seen", "report", seen, fenced=False)
    await ctx.sleep(0.01)
    if p.get("raise"):
        _duplicate()
    return seen


@app.task("tx_aborted", queue="tx")
async def tx_aborted(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """The step's function catches an error of its own SQL without a savepoint and returns, leaving
    its transaction aborted: the checkpoint call then fails with 25P02, which is the step's failure,
    as raised (core contract, "Transactional steps (E08)", rule 6; review 7, F4)."""

    async def debit(conn: psycopg.AsyncConnection[Any]) -> int:
        await conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 1))
        try:
            await conn.execute("select 1 / 0")
        except psycopg.errors.DivisionByZero:
            pass  # no savepoint: the transaction stays aborted
        return 1

    try:
        await ctx.transaction("debit", debit)
    except Exception as exc:  # noqa: BLE001 - reported to the test
        return {"caught": type(exc).__name__, "type_name": getattr(exc, "type_name", None), "message": str(exc)}
    return {"caught": None}


async def _signalled(ctx: Context) -> None:
    """Waits for the test's row in public.tx_signal, on a connection of its own: a step's snapshot
    wouldn't see it."""
    async with await psycopg.AsyncConnection.connect(os.environ["RIPRESA_DSN"], autocommit=True) as conn:
        for _ in range(400):
            cur = await conn.execute("select 1 from public.tx_signal where task_id = %s", (ctx.task_id,))
            if await cur.fetchone():
                return
            await asyncio.sleep(0.05)


ISOLATIONS = ("read committed", "repeatable read", "serializable")
LEVEL = "select current_setting('transaction_isolation')"


@app.task("tx_isolation", queue="tx")
async def tx_isolation(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """The level each ``isolation`` option gives the step's SQL (none: read committed, whatever the
    session's default), then a real serialization failure: a serializable step reads a row, the test
    updates it meanwhile, and the step's update fails with 40001, so the transaction runs again."""

    async def level(conn: psycopg.AsyncConnection[Any]) -> str:
        row = await (await conn.execute(LEVEL)).fetchone()
        return str(row[0]) if row else ""

    levels = {"default": await ctx.transaction("default", level)}
    for option in ISOLATIONS:
        levels[option] = await ctx.transaction(option, level, isolation=option)

    async def bump(conn: psycopg.AsyncConnection[Any]) -> dict[str, int]:
        tried = _tried(ctx, "bump")
        row = await (await conn.execute("select v from public.tx_counter where id = 1")).fetchone()
        seen = int(row[0]) if row else -1
        if tried == 1:
            fx(ctx, "bump", "read", fenced=False)
            await _signalled(ctx)
        await conn.execute("update public.tx_counter set v = %s where id = 1", (seen + 1,))
        return {"seen": seen, "tries": tried}

    return {"levels": levels, "bump": await ctx.transaction("bump", bump, isolation="serializable")}


@app.task("tx_isolation_sync", queue="tx")
def tx_isolation_sync(ctx: SyncContext, p: dict[str, Any]) -> dict[str, str]:
    def level(conn: psycopg.Connection[Any]) -> str:
        row = conn.execute(LEVEL).fetchone()
        return str(row[0]) if row else ""

    levels = {"default": ctx.transaction("default", level)}
    for option in ISOLATIONS:
        levels[option] = ctx.transaction(option, level, isolation=option)
    return levels


@app.task("tx_isolation_refused", queue="tx")
async def tx_isolation_refused(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """An isolation option the SDK doesn't know is refused at the call, before it takes a number."""
    try:
        ctx.transaction("odd", lambda conn: 1, isolation="read uncommitted")  # type: ignore[arg-type]
        refused = "took a number"
    except Exception as exc:  # noqa: BLE001 - reported to the test
        refused = f"{type(exc).__name__}: {exc}"
    return {"refused": refused, "next": int(ctx.idempotency_key("next").split(":")[1])}


@app.task("tx_ends_sync", queue="tx")
def tx_ends_sync(ctx: SyncContext, p: dict[str, Any]) -> int:
    how = p["how"]

    def debit(conn: psycopg.Connection[Any]) -> int:
        conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 1))
        if how in ("commit", "rollback"):
            conn.execute(how)
        elif how == "commit_begin":
            conn.execute("commit")
            conn.execute("begin")
        elif how == "conn_commit":
            conn.commit()
        elif how == "conn_rollback":
            conn.rollback()
        return 1

    return ctx.transaction("debit", debit)


@app.task("tx_in_doubt", queue="tx")
async def tx_in_doubt(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """A transactional step on the application's own connection, through the test's proxy (``url``),
    which the test cuts while the step's COMMIT is in flight (review 6, R6-4). The handler catches
    the step's failure, so it shows which outcome the step reported."""

    async def debit(conn: psycopg.AsyncConnection[Any]) -> dict[str, int]:
        await conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 1))
        return {"debited": 1}

    async with await psycopg.AsyncConnection.connect(p["url"], autocommit=True, application_name="tx-in-doubt") as conn:
        try:
            out: dict[str, Any] = {"ok": await ctx.transaction("debit", debit, connection=conn)}
        except Exception as exc:  # noqa: BLE001 - reported to the test
            out = {"caught": type(exc).__name__}
    return {"step": out, "epoch": ctx.epoch}


@app.task("tx_survived", queue="tx")
async def tx_survived(ctx: Context, p: dict[str, Any]) -> str:
    """The step's function raises and the handler survives it; in epoch 1 it then waits for the
    test's signal (a row in public.tx_signal), and its sleep writes the failure first (review 6,
    R6-4: the test has stored another outcome for the step meanwhile)."""

    async def debit(conn: psycopg.AsyncConnection[Any]) -> int:
        await conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 1))
        raise ValueError("insufficient funds")

    try:
        await ctx.transaction("debit", debit)
        outcome = "ok"
    except ValueError:
        outcome = "caught"
    if ctx.epoch == 1:
        fx(ctx, "debit", "survived", fenced=False)
        async with await psycopg.AsyncConnection.connect(os.environ["RIPRESA_DSN"], autocommit=True) as conn:
            for _ in range(400):
                cur = await conn.execute("select 1 from public.tx_signal where task_id = %s", (ctx.task_id,))
                if await cur.fetchone():
                    break
                await asyncio.sleep(0.05)
    await ctx.sleep(0.1)
    return outcome


@app.task("tx_refused", queue="tx")
async def tx_refused(ctx: Context, p: dict[str, Any]) -> dict[str, str]:
    """Durable calls inside a transaction's function are refused; so is a connection in a transaction."""
    out: dict[str, str] = {}

    async def nested(conn: psycopg.AsyncConnection[Any]) -> str:
        try:
            await ctx.step("inner", lambda: 1)
        except Exception as exc:  # noqa: BLE001 - reported to the test
            return f"{type(exc).__name__}: {exc}"
        return "ran"

    out["nested"] = await ctx.transaction("outer", nested)
    async with await psycopg.AsyncConnection.connect(os.environ["RIPRESA_DSN"]) as conn:
        await conn.execute("select 1")  # not autocommit: a transaction is open now
        try:
            await ctx.transaction("busy", lambda c: 1, connection=conn)
            out["busy"] = "ran"
        except Exception as exc:  # noqa: BLE001 - reported to the test
            out["busy"] = f"{type(exc).__name__}: {exc}"
    return out


@app.task("keys", queue="tx")
async def keys(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """Idempotency keys: computed outside a step and inside its function, whose first attempt fails
    (the failure ends the handler, so the retry runs the step again), and in a later step of the
    same name."""
    outside = ctx.idempotency_key("charge")

    def charge() -> str:
        key = ctx.idempotency_key("charge")
        fx(ctx, "charge", f"attempt {ctx.epoch}", key, fenced=False)
        if ctx.epoch == 1:
            raise ConnectionError("the payment API timed out")
        return key

    inside = await ctx.step("charge", charge)
    again = await ctx.step("charge", lambda: ctx.idempotency_key("charge"))  # the same name, later
    return {"outside": outside, "inside": inside, "again": again}


@app.task("reconciled", queue="tx")
async def reconciled(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """A step with a reconcile function, whose external effect ("charge") is recorded in the ledger
    with the step's idempotency key. ``how`` decides what happens after the effect, in epoch 1:
    ``raise`` (the failure ends the handler: the task retries), ``exit`` (the process dies), ``retry``
    (the failure is retried in-process: max_attempts 2), ``none`` (it returns: the replay after the
    sleep runs neither function)."""
    how = p["how"]

    def charge() -> str:
        key = ctx.idempotency_key("charge")
        fx(ctx, "charge", "effect", key, fenced=False)
        if ctx.epoch == 1 and how in ("raise", "exit", "retry"):
            if how == "exit":
                os._exit(9)
            raise ConnectionError("the payment API timed out")
        return f"charged {key}"

    def reconcile() -> str:
        key = ctx.idempotency_key("charge")
        fx(ctx, "charge", "reconcile", key, fenced=False)
        return f"found {key}"

    result = await ctx.step("charge", charge, reconcile=reconcile, max_attempts=2 if how == "retry" else 1)
    after = await ctx.step("after", lambda: fx(ctx, "after", "done", fenced=False))
    if how == "none":
        await ctx.sleep(0.2)  # attempt 2 replays it, and the steps before it
    return {"result": result, "after": after, "epoch": ctx.epoch}


@app.task("reconciled_sync", queue="tx")
def reconciled_sync(ctx: SyncContext, p: dict[str, Any]) -> dict[str, Any]:
    def charge() -> str:
        key = ctx.idempotency_key("charge")
        fx(ctx, "charge", "effect", key, fenced=False)
        if ctx.epoch == 1:
            raise ConnectionError("the payment API timed out")
        return f"charged {key}"

    def reconcile() -> str:
        key = ctx.idempotency_key("charge")
        fx(ctx, "charge", "reconcile", key, fenced=False)
        return f"found {key}"

    return {"result": ctx.step("charge", charge, reconcile=reconcile), "epoch": ctx.epoch}


TRACE = "insert into public.tx_trace (task_id, epoch, step, phase, pid) values (%s, %s, %s, %s, %s)"
_trace_conn: psycopg.AsyncConnection[Any] | None = None


async def _trace(ctx: Context, step: int, phase: str) -> None:
    """Where an attempt of tx_crash is, on a connection of its own (autocommit), so the record
    stays whatever becomes of the step's transaction: the fault test classifies each kill by it."""
    global _trace_conn
    if _trace_conn is None or _trace_conn.closed:
        _trace_conn = await psycopg.AsyncConnection.connect(os.environ["RIPRESA_DSN"], autocommit=True)
    await _trace_conn.execute(TRACE, (ctx.task_id, ctx.epoch, step, phase, os.getpid()))


@app.task("tx_crash", queue="txcrash")
async def tx_crash(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """The fault test's workload: ``steps`` transactional steps, each writing one row (its index)
    and returning it, with random pauses inside each transaction and between them (the engine's
    database adds one at each commit), so that a kill lands before, at or after a commit."""
    hold = float(p.get("hold", 0.06))
    out: list[int] = []
    for i in range(int(p["steps"])):

        async def write(conn: psycopg.AsyncConnection[Any], i: int = i) -> int:
            await _trace(ctx, i, "start")
            await conn.execute(LEDGER, (ctx.task_id, ctx.epoch, i))
            await asyncio.sleep(random.uniform(0, hold))
            await _trace(ctx, i, "end")
            return i

        out.append(await ctx.transaction(f"write {i}", write))
        await _trace(ctx, i, "after")
        await asyncio.sleep(random.uniform(0, hold))
    return {"steps": out}


# The step's timeout, a function that outlives it, and a worker connection the step can't get
# (core contract, "Transactional steps (E08)", rules 8 and 9).
FIXED_0 = RetryPolicy.fixed(0)


async def _late(ctx: Context, conn: psycopg.AsyncConnection[Any]) -> str:
    """Row 2, written after the step's try has timed out: "ok", or the error that refused it."""
    try:
        await conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 2))
    except psycopg.Error as exc:
        return type(exc).__name__
    return "ok"


def _late_sync(ctx: SyncContext, conn: psycopg.Connection[Any]) -> str:
    try:
        conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 2))
    except psycopg.Error as exc:
        return type(exc).__name__
    return "ok"


@app.task("tx_timeout", queue="tx")
async def tx_timeout(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """A transactional step with a 0.5 s timeout and two tries, whose function writes row 1 and
    waits 3 s: each try times out. The function ignores the cancellation and writes row 2 at once,
    recording whether that write ran (``late<try>/report``; the attempt's end may cancel the last
    one's write before it reports). With ``app`` it runs
    on an autocommit connection of the handler's own: a rollback sent before the function settled
    would let row 2 commit. Then a second step on the same connection writes row 3."""
    own = await psycopg.AsyncConnection.connect(os.environ["RIPRESA_DSN"], autocommit=True) if p.get("app") else None

    async def slow(conn: psycopg.AsyncConnection[Any]) -> str:
        tried = _tried(ctx, "slow")
        await conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 1))
        try:
            await asyncio.sleep(3)
        except asyncio.CancelledError:
            fx(ctx, f"late{tried}", "report", await _late(ctx, conn), fenced=False)
        return "slept"

    async def after(conn: psycopg.AsyncConnection[Any]) -> int:
        await conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 3))
        return 3

    try:
        caught = None
        try:
            await ctx.transaction("slow", slow, connection=own, timeout=0.5, max_attempts=2, retry=FIXED_0)
        except StepTimeout as exc:
            caught = type(exc).__name__
        return {"caught": caught, "after": await ctx.transaction("after", after, connection=own)}
    finally:
        if own is not None:
            await own.close()


@app.task("tx_timeout_sync", queue="tx")
def tx_timeout_sync(ctx: SyncContext, p: dict[str, Any]) -> dict[str, Any]:
    """``tx_timeout`` for a sync handler: the function, in a helper thread, can't be interrupted; it
    writes row 1, sleeps 1.5 s through its 0.5 s timeout, then writes row 2."""
    own = psycopg.connect(os.environ["RIPRESA_DSN"], autocommit=True) if p.get("app") else None

    def slow(conn: psycopg.Connection[Any]) -> str:
        tried = _tried(ctx, "slow")
        conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 1))
        time.sleep(1.5)
        fx(ctx, f"late{tried}", "report", _late_sync(ctx, conn), fenced=False)
        return "slept"

    def after(conn: psycopg.Connection[Any]) -> int:
        conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 3))
        return 3

    try:
        caught = None
        try:
            ctx.transaction("slow", slow, connection=own, timeout=0.5, max_attempts=2, retry=FIXED_0)
        except StepTimeout as exc:
            caught = type(exc).__name__
        return {"caught": caught, "after": ctx.transaction("after", after, connection=own)}
    finally:
        if own is not None:
            own.close()


@app.task("tx_starved", queue="tx")
async def tx_starved(ctx: Context, p: dict[str, Any]) -> list[Any]:
    """Two transactional steps at once on a worker whose transaction pool holds one connection
    (concurrency 1): ``hold`` keeps it 11 s, so ``quick``'s checkout times out after the pool's 10 s:
    the step's failure, retried with ``tries`` 2 (its second try gets the connection), recorded as
    the step's failure with ``tries`` 1. Returns each step's result or the class of its failure."""

    async def hold(conn: psycopg.AsyncConnection[Any]) -> str:
        for _ in range(11):  # busy, never idle in its transaction for long
            await conn.execute("select pg_sleep(1)")
        return "held"

    async def quick(conn: psycopg.AsyncConnection[Any]) -> str:
        _tried(ctx, "quick")
        await conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 1))
        return "quick"

    tries = int(p.get("tries", 2))
    results = await asyncio.gather(
        ctx.transaction("hold", hold),
        ctx.transaction("quick", quick, max_attempts=tries, retry=FIXED_0),
        return_exceptions=True,
    )
    return [type(r).__name__ if isinstance(r, BaseException) else r for r in results]
