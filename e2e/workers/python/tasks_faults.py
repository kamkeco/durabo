"""Durable calls whose engine call fails or is cancelled (core contract, section 6, item 19; review 7,
F2), on queue faults.

``worker.py --faults`` installs the faults: a task's first attempt arms the one its payload names
(``{"fault": {"how": ..., "call": ..., "name": ..., "epoch": ...}}``), and the worker's fetch then
makes that call fail once, past the worker's own retries, as the review's reproduction did:

* ``lost``: the call isn't made, and raises ``OperationalError`` with no SQLSTATE: the connection
  failed, and so did every reconnect;
* ``lost_reply``: the call is made, then raises the same: its reply was lost after the server
  committed it;
* ``refused``: the call isn't made, and raises ``QueryCanceled`` (57014), an SQLSTATE on a session
  that goes on: a definite refusal, which wrote nothing;
* ``slow``: the call is made, and its reply comes 2 s later.

One fault hits the tries the worker's own retry loop makes, at ``psycopg.AsyncCursor.execute``, so
that loop runs for real (review 8, N1):

* ``lost_reply_refused`` (``put_checkpoint`` only): try 1 is made and commits, then its connection is
  closed and it raises ``OperationalError`` with no SQLSTATE, a reply lost after the commit; every
  later try of that call ends with a real ``57014`` from the server (a statement timeout on the try's
  own connection), as a retry that waits on the row lock try 1's backend still holds would.

``call`` is ``put_checkpoint`` (with the step's ``name``) or ``checkpoints`` (a page of the history
after the first); ``epoch``, the attempt it hits, is 1 unless given. Handlers print what they saw
as one JSON line on stdout: ``{"report": task id, "epoch": n, "seen": {...}}``.
"""

from __future__ import annotations

import asyncio
import functools
import json
import sys
import uuid
from typing import Any

import psycopg
import psycopg.errors
from ripresa import Context, SyncContext
from ripresa._sql import CHECKPOINTS, PUT_CHECKPOINT
from ripresa._worker import Worker

from tasks import app, fx
from tasks_tx import LEDGER

FAULTS: dict[uuid.UUID, dict[str, Any]] = {}
REPLIED: set[uuid.UUID] = set()  # tasks whose slow call has had its reply
PER_TRY = frozenset({"lost_reply_refused"})  # the faults that hit each try, not the worker's fetch


def arm(ctx: Context | SyncContext, p: dict[str, Any]) -> None:
    if ctx.epoch == 1 and isinstance(p.get("fault"), dict):
        FAULTS[ctx.task_id] = dict(p["fault"])


def report(ctx: Context | SyncContext, seen: dict[str, Any]) -> None:
    print(json.dumps({"report": str(ctx.task_id), "epoch": ctx.epoch, "seen": seen}), flush=True)


def _hits(fault: dict[str, Any], sql: Any, params: tuple[Any, ...], lease: Any) -> bool:
    if lease is None or lease.epoch != fault.get("epoch", 1) or fault["how"] in PER_TRY:
        return False
    if fault["call"] == "put_checkpoint":
        return sql is PUT_CHECKPOINT and params[5] == fault["name"]
    return fault["call"] == "checkpoints" and sql is CHECKPOINTS and params[1] >= 0


def install() -> None:
    original = Worker.fetch

    async def fetch(
        self: Worker, sql: Any, params: tuple[Any, ...], retries: int = 3, *, lease: Any = None
    ) -> list[dict[str, Any]]:
        task_id = params[0] if params else None
        fault = FAULTS.get(task_id) if isinstance(task_id, uuid.UUID) else None
        if fault is None or task_id is None or not _hits(fault, sql, params, lease):
            return await original(self, sql, params, retries, lease=lease)
        del FAULTS[task_id]
        how = fault["how"]
        print(f"fault: {how} on {fault['call']} for task {task_id}", file=sys.stderr, flush=True)
        if how == "lost":
            raise psycopg.OperationalError("simulated: the connection failed, and so did every reconnect")
        if how == "refused":
            raise psycopg.errors.QueryCanceled("simulated: canceling statement due to statement timeout")
        rows = await original(self, sql, params, retries, lease=lease)
        if how == "lost_reply":
            raise psycopg.OperationalError("simulated: the reply was lost after the server committed the call")
        if how == "slow":
            await asyncio.sleep(2.0)
            REPLIED.add(task_id)
        return rows

    Worker.fetch = fetch  # type: ignore[method-assign]
    _install_per_try()


def _per_try(query: Any, params: Any) -> dict[str, Any] | None:
    """The per-try fault this statement hits, if any: ``put_checkpoint`` (``task_id``, ``epoch``,
    token, seq, kind, ``name``, value) of the armed task, step and epoch."""
    if query is not PUT_CHECKPOINT or not isinstance(params, tuple) or len(params) < 6:
        return None
    fault = FAULTS.get(params[0]) if isinstance(params[0], uuid.UUID) else None
    if fault is None or fault["how"] not in PER_TRY or params[5] != fault["name"]:
        return None
    return fault if params[1] == fault.get("epoch", 1) else None


async def _statement_timeout(conn: psycopg.AsyncConnection[Any]) -> psycopg.Error:
    """A real 57014 from the server, on ``conn``, which goes on: a statement timeout."""
    try:
        await conn.execute("set statement_timeout = 1")
        await conn.execute("select pg_sleep(1)")
    except psycopg.errors.QueryCanceled as exc:
        return exc
    finally:
        await conn.execute("reset statement_timeout")
    raise AssertionError("pg_sleep(1) outlived a 1 ms statement timeout")


def _install_per_try() -> None:
    original = psycopg.AsyncCursor.execute

    async def execute(self: psycopg.AsyncCursor[Any], query: Any, params: Any = None, **kwargs: Any) -> Any:
        fault = _per_try(query, params)
        if fault is None:
            return await original(self, query, params, **kwargs)
        fault["tries"] = tries = fault.get("tries", 0) + 1
        task_id = params[0]
        if tries == 1:
            await original(self, query, params, **kwargs)  # autocommit: committed
            print(
                f"fault: try 1 of put_checkpoint for task {task_id} committed; its reply is lost",
                file=sys.stderr,
                flush=True,
            )
            await self.connection.close()
            raise psycopg.OperationalError("simulated: the reply was lost after the server committed the call")
        refusal = await _statement_timeout(self.connection)
        print(
            f"fault: try {tries} of put_checkpoint for task {task_id} ends with a real 57014",
            file=sys.stderr,
            flush=True,
        )
        raise refusal

    psycopg.AsyncCursor.execute = execute  # type: ignore[method-assign]


def _ran(ctx: Context | SyncContext, step: str, value: Any) -> Any:
    fx(ctx, step, "ran", fenced=False)
    return value


@app.task("doubt", queue="faults")
async def doubt(ctx: Context, p: dict[str, Any]) -> str:
    """Review 7's reproduction: a handler that catches whatever the step raises carries on."""
    arm(ctx, p)
    try:
        path = f"ok {await ctx.step('charge', functools.partial(_ran, ctx, 'charge', 42))}"
    except Exception as exc:  # noqa: BLE001 - the reproduction's broad catch
        path = f"caught {type(exc).__name__}"
    await ctx.step("after", lambda: path)
    return path


@app.task("doubt_return", queue="faults")
async def doubt_return(ctx: Context, p: dict[str, Any]) -> str:
    """Review 8's scenario (A): a handler that catches whatever the step raises, and returns."""
    arm(ctx, p)
    try:
        return f"ok {await ctx.step('charge', functools.partial(_ran, ctx, 'charge', 42))}"
    except Exception as exc:  # noqa: BLE001 - the reproduction's broad catch
        return f"caught {type(exc).__name__}"


@app.task("doubt_sync", queue="faults")
def doubt_sync(ctx: SyncContext, p: dict[str, Any]) -> str:
    arm(ctx, p)
    try:
        path = f"ok {ctx.step('charge', functools.partial(_ran, ctx, 'charge', 42))}"
    except Exception as exc:  # noqa: BLE001 - the reproduction's broad catch
        path = f"caught {type(exc).__name__}"
    ctx.step("after", lambda: path)
    return path


@app.task("history", queue="faults")
async def history(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """Two steps and a sleep: the attempt after the sleep replays them, loading a page of the history
    (one checkpoint a page, worker.py --page 1) inside step b's call."""
    arm(ctx, p)
    a = await ctx.step("a", lambda: 1)
    try:
        b: Any = await ctx.step("b", lambda: 2)
    except Exception as exc:  # noqa: BLE001 - a broad catch, which mustn't see the page's failure
        b = f"caught {type(exc).__name__}"
    await ctx.sleep(0.1)
    return {"a": a, "b": b}


@app.task("history_return", queue="faults")
async def history_return(ctx: Context, p: dict[str, Any]) -> str:
    """Review 8's scenario (B): epoch 1 records steps a and b (``"charged"``) and raises, so epoch 2
    replays them, loading a page of the history (worker.py --page 1) inside step b's call. A handler
    that catches whatever b raises returns on that path."""
    arm(ctx, p)
    await ctx.step("a", lambda: 1)
    try:
        b = await ctx.step("b", functools.partial(_ran, ctx, "b", "charged"))
    except Exception as exc:  # noqa: BLE001 - the reproduction's broad catch
        return f"caught {type(exc).__name__} at b"
    if ctx.epoch == 1:
        raise RuntimeError("epoch 1 fails after b, so epoch 2 replays")
    return f"replayed b = {b}"


@app.task("refused", queue="faults")
async def refused(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """The step's record is refused; the handler catches that, and makes another durable call."""
    arm(ctx, p)
    seen: dict[str, Any] = {}
    try:
        seen["charge"] = await ctx.step("charge", functools.partial(_ran, ctx, "charge", 42))
    except Exception as exc:  # noqa: BLE001 - reported to the test
        seen["charge"] = type(exc).__name__
    try:
        seen["after"] = await ctx.step("after", functools.partial(_ran, ctx, "after", "ran"))
    except Exception as exc:
        seen["after"] = f"{type(exc).__name__}: {exc}"
        report(ctx, seen)
        raise
    report(ctx, seen)
    return seen


@app.task("refused_sync", queue="faults")
def refused_sync(ctx: SyncContext, p: dict[str, Any]) -> dict[str, Any]:
    arm(ctx, p)
    seen: dict[str, Any] = {}
    try:
        seen["charge"] = ctx.step("charge", functools.partial(_ran, ctx, "charge", 42))
    except Exception as exc:  # noqa: BLE001 - reported to the test
        seen["charge"] = type(exc).__name__
    try:
        seen["after"] = ctx.step("after", functools.partial(_ran, ctx, "after", "ran"))
    except Exception as exc:
        seen["after"] = f"{type(exc).__name__}: {exc}"
        report(ctx, seen)
        raise
    report(ctx, seen)
    return seen


@app.task("started_sibling", queue="faults")
async def started_sibling(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """Where item 19 (b) cuts (review 8, C2): step ``slow`` has started (looked its seq up) when the
    record of its sibling ``charge`` is refused, and runs to its end, record included; ``pending``
    took its seq before both but hasn't started, and fails at once. The first attempt raises."""
    arm(ctx, p)
    seen: dict[str, Any] = {}
    refused = asyncio.Event()

    async def slow() -> str:
        await refused.wait()  # runs on once charge's refusal has reached the handler
        fx(ctx, "slow", "ran", fenced=False)
        return "slow"

    async def charge() -> Any:
        try:
            return await ctx.step("charge", functools.partial(_ran, ctx, "charge", 42))
        except Exception as exc:
            seen["charge"] = type(exc).__name__
            raise
        finally:
            refused.set()

    pending = ctx.step("pending", functools.partial(_ran, ctx, "pending", 1))  # seq 0
    done = await asyncio.gather(ctx.step("slow", slow), charge(), return_exceptions=True)  # seqs 1 and 2
    seen["slow"] = type(done[0]).__name__ if isinstance(done[0], BaseException) else done[0]
    try:
        seen["pending"] = await pending
    except Exception as exc:  # noqa: BLE001 - reported to the test
        seen["pending"] = f"{type(exc).__name__}: {exc}"
    report(ctx, seen)
    if ctx.epoch == 1:
        raise RuntimeError("the first attempt raises, so its retry replays")
    return seen


@app.task("timeout_write", queue="faults")
async def timeout_write(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """The handler's own timeout around a step lands while the step's record is written (a slow
    reply); whether that write had its reply when the timeout reached the handler is reported."""
    arm(ctx, p)
    seen: dict[str, Any] = {}
    try:
        async with asyncio.timeout(1.0):
            seen["charge"] = await ctx.step("charge", functools.partial(_ran, ctx, "charge", 42))
    except TimeoutError:
        seen["charge"] = "TimeoutError"
        seen["replied"] = ctx.task_id in REPLIED
    try:
        seen["after"] = await ctx.step("after", functools.partial(_ran, ctx, "after", "ran"))
    except Exception as exc:
        seen["after"] = f"{type(exc).__name__}: {exc}"
        report(ctx, seen)
        raise
    report(ctx, seen)
    return seen


@app.task("timeout_body", queue="faults")
async def timeout_body(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """The handler's own timeout around a step lands in the step's function, which the first attempt
    keeps waiting; the handler catches it and makes another durable call."""
    seen: dict[str, Any] = {}

    async def slow() -> str:
        fx(ctx, "slow", "ran", fenced=False)
        if ctx.epoch == 1:
            await asyncio.sleep(30.0)  # the timeout lands here
        return "slow"

    try:
        async with asyncio.timeout(0.5):
            seen["slow"] = await ctx.step("slow", slow)
    except TimeoutError:
        seen["slow"] = "TimeoutError"
    try:
        seen["after"] = await ctx.step("after", functools.partial(_ran, ctx, "after", "ran"))
    except Exception as exc:
        seen["after"] = f"{type(exc).__name__}: {exc}"
        report(ctx, seen)
        raise
    report(ctx, seen)
    return seen


@app.task("timeout_read", queue="faults")
async def timeout_read(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """Epoch 1 records steps a and b (``"charged"``) and raises; epoch 2 replays them, and the page of
    the history step b's call loads (worker.py --page 1) is slow: the handler's own timeout around b
    lands in that read. The handler catches it and makes another durable call."""
    arm(ctx, p)
    seen: dict[str, Any] = {}
    await ctx.step("a", lambda: 1)
    try:
        async with asyncio.timeout(1.0):
            seen["b"] = await ctx.step("b", functools.partial(_ran, ctx, "b", "charged"))
    except TimeoutError:
        seen["b"] = "TimeoutError"
    if ctx.epoch == 1:
        raise RuntimeError("epoch 1 fails after b, so epoch 2 replays")
    try:
        seen["after"] = await ctx.step("after", functools.partial(_ran, ctx, "after", "ran"))
    except Exception as exc:
        seen["after"] = f"{type(exc).__name__}: {exc}"
        report(ctx, seen)
        raise
    report(ctx, seen)
    return seen


@app.task("timeout_commit", queue="faults")
async def timeout_commit(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """The handler's own timeout around a transactional step lands while its COMMIT is in flight,
    on the application's connection through the test's proxy (``url``), which holds the reply."""
    seen: dict[str, Any] = {}

    async def debit(conn: psycopg.AsyncConnection[Any]) -> dict[str, int]:
        await conn.execute(LEDGER, (ctx.task_id, ctx.epoch, 1))
        return {"debited": 1}

    async with await psycopg.AsyncConnection.connect(p["url"], autocommit=True, application_name="tx-timeout") as conn:
        try:
            async with asyncio.timeout(float(p["timeout"])):
                seen["debit"] = await ctx.transaction("debit", debit, connection=conn)
        except TimeoutError:
            seen["debit"] = "TimeoutError"
    try:
        seen["after"] = await ctx.step("after", functools.partial(_ran, ctx, "after", "ran"))
    except Exception as exc:
        seen["after"] = f"{type(exc).__name__}: {exc}"
        report(ctx, seen)
        raise
    report(ctx, seen)
    return seen
