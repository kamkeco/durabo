"""Tasks the Python SDK's e2e tests run. Side effects are recorded in the e2e ledger (``e2e.fx``,
the ``fx`` fixture) through ``e2e/support/fx.py``, each on its own connection to ``FX_URL``, the way
a call to an external API lands, so tests count executions exactly. An effect is named
``<task_id>/<step>``, with the phase ``done`` (or ``start``, ``end``, ``cancelled``) and the epoch
as its attempt.
"""

from __future__ import annotations

import asyncio
import os
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import psycopg
import ripresa
from pydantic import BaseModel
from ripresa import Context, SyncContext

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "support"))
import fx as ledger

app = ripresa.App()

FX_URL = os.environ.get("FX_URL") or os.environ["RIPRESA_DSN"]
_fx_lock = threading.Lock()


def fx(ctx: Context | SyncContext, step: str, phase: str = "done", detail: Any = None, *, fenced: bool = True) -> int:
    """Records ``<task_id>/<step>`` in ``phase`` and returns how often the task has recorded it.

    ``fenced`` effects first check the lease by the local deadline (``ctx.ensure_lease()``), the
    way production code should guard an external call."""
    effect = f"{ctx.task_id}/{step}"
    with _fx_lock:
        if fenced:
            ctx.ensure_lease()
        ledger.record(FX_URL, effect, phase, task_id=str(ctx.task_id), attempt=ctx.epoch, detail=detail)
        with psycopg.connect(FX_URL, autocommit=True) as conn:
            row = conn.execute(
                "select count(*) from e2e.fx where effect = %s and phase = %s", (effect, phase)
            ).fetchone()
        return int(row[0]) if row else 0


def _work(body: str, seconds: float) -> None:
    """A slice of a slow step that doesn't yield: time.sleep blocks the loop, a spin holds the CPU."""
    if body == "blocking":
        time.sleep(seconds)
    elif body == "busy":
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            pass


@app.task("slow", queue="fencing")
async def slow(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """s1, then a slow s2 (awaiting, blocking the loop, or spinning), then an unstepped s3."""
    await ctx.step("s1", lambda: fx(ctx, "s1", "done"))

    async def s2() -> int:
        fx(ctx, "s2", "start")
        started = time.monotonic()
        try:
            while time.monotonic() - started < float(p["step_secs"]):
                if p.get("body", "async") == "async":
                    await asyncio.sleep(0.1)
                else:
                    _work(p["body"], 0.1)
        except asyncio.CancelledError:
            if p.get("record_cancel"):
                fx(ctx, "s2", "cancelled", fenced=False)
            raise
        fx(ctx, "s2", "end")
        return 2

    await ctx.step("s2", s2)
    fx(ctx, "s3", "done")
    return {"ok": True, "epoch": ctx.epoch}


@app.task("slow_sync", queue="fencing")
def slow_sync(ctx: SyncContext, p: dict[str, Any]) -> dict[str, Any]:
    ctx.step("s1", lambda: fx(ctx, "s1", "done"))

    def s2() -> int:
        fx(ctx, "s2", "start")
        _work(p.get("body", "blocking"), float(p["step_secs"]))
        fx(ctx, "s2", "end")
        return 2

    ctx.step("s2", s2)
    fx(ctx, "s3", "done")
    return {"ok": True, "epoch": ctx.epoch}


@app.task("swallow", queue="flow")
async def swallow(ctx: Context, p: dict[str, Any]) -> str:
    """User code that catches Exception around a durable sleep."""
    await ctx.step("t0", lambda: fx(ctx, "t0", "done"))
    try:
        await ctx.sleep(float(p.get("secs", 2.0)))
    except Exception:  # noqa: BLE001 - the point of the test
        fx(ctx, "swallowed", "done", fenced=False)
    try:
        await ctx.step("after", lambda: fx(ctx, "after", "done"))
    except Exception:  # noqa: BLE001
        fx(ctx, "swallowed-after", "done", fenced=False)
    return "done"


@app.task("swallow_sync", queue="flow")
def swallow_sync(ctx: SyncContext, p: dict[str, Any]) -> str:
    ctx.step("t0", lambda: fx(ctx, "t0", "done"))
    try:
        ctx.sleep(float(p.get("secs", 2.0)))
    except Exception:  # noqa: BLE001 - the point of the test
        fx(ctx, "swallowed", "done", fenced=False)
    ctx.step("after", lambda: fx(ctx, "after", "done"))
    return "done"


@app.task("swallow_base", queue="flow")
async def swallow_base(ctx: Context, p: dict[str, Any]) -> str:
    """Worse than except Exception: catching BaseException. The next durable call still raises."""
    await ctx.step("t0", lambda: fx(ctx, "t0", "done"))
    try:
        await ctx.sleep(float(p.get("secs", 1.0)))
    except BaseException:  # noqa: BLE001 - the point of the test
        fx(ctx, "caught", "done", fenced=False)
    await ctx.step("after", lambda: fx(ctx, "after", "done"))
    return "done"


@app.task("diverge", queue="flow")
async def diverge(ctx: Context, p: dict[str, Any]) -> str:
    """Code that changed between attempts: the replay meets step b where the history has a."""
    await ctx.step("a" if ctx.epoch == 1 else "b", lambda: 1)
    await ctx.sleep(float(p.get("secs", 0.2)))
    return "unreachable after the change"


@app.task("shrink", queue="flow")
async def shrink(ctx: Context, p: dict[str, Any]) -> str:
    """Code that dropped its last operations between attempts: the replay returns before the end
    of its history."""
    await ctx.step("a", lambda: 1)
    if ctx.epoch == 1:
        await ctx.step("b", lambda: 2)
        await ctx.sleep(float(p.get("secs", 0.2)))
    return "returned with history left"


@app.task("retrying", queue="flow")
async def retrying(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """A step that fails twice before it works, and one that always outlives its timeout."""

    async def flaky() -> int:
        n = fx(ctx, "flaky", "done")
        if n < 3:
            raise ConnectionError(f"attempt {n} failed")
        return n

    async def hangs() -> int:
        fx(ctx, "hangs", "start")
        await asyncio.sleep(5)
        return 0

    got = await ctx.step("flaky", flaky, max_attempts=3, retry=ripresa.RetryPolicy.fixed(0.1))
    try:
        await ctx.step("hangs", hangs, max_attempts=2, retry=ripresa.RetryPolicy.fixed(0), timeout=0.3)
        timed_out = False
    except ripresa.StepTimeout:
        timed_out = True
    return {"flaky": got, "timed_out": timed_out}


class OrderRejected(Exception):
    """Its constructor doesn't take its args back, so a replay rebuilds it without __init__."""

    def __init__(self, order_id: str, reason: str) -> None:
        super().__init__(f"order {order_id}: {reason}")
        self.order_id = order_id
        self.reason = reason


def _flaky(ctx: Context | SyncContext) -> str:
    if fx(ctx, "flaky", "done") == 1:
        raise ValueError("the first call fails")
    return "success"


def _rejects(ctx: Context | SyncContext) -> str:
    if fx(ctx, "rejects", "done") == 1:
        raise OrderRejected("o-1", "out of stock")
    return "accepted"


@app.task("caught", queue="flow")
async def caught(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """Step failures the handler survives, then a sleep: the replay raises them again without
    running the steps, so the handler takes the branches it took the first time."""
    try:
        x = await ctx.step("flaky", lambda: _flaky(ctx))
    except ValueError as exc:
        x = f"caught {type(exc).__name__}: {exc}"
    try:
        r = await ctx.step("rejects", lambda: _rejects(ctx))
    except OrderRejected as exc:
        r = f"rejected {exc.order_id} ({exc.reason}): {exc}"
    y = await ctx.step("branch", lambda: x)
    await ctx.sleep(float(p.get("secs", 0.2)))
    return {"x": x, "r": r, "y": y}


@app.task("caught_sync", queue="flow")
def caught_sync(ctx: SyncContext, p: dict[str, Any]) -> dict[str, Any]:
    try:
        x = ctx.step("flaky", lambda: _flaky(ctx))
    except ValueError as exc:
        x = f"caught {type(exc).__name__}: {exc}"
    try:
        r = ctx.step("rejects", lambda: _rejects(ctx))
    except OrderRejected as exc:
        r = f"rejected {exc.order_id} ({exc.reason}): {exc}"
    y = ctx.step("branch", lambda: x)
    ctx.sleep(float(p.get("secs", 0.2)))
    return {"x": x, "r": r, "y": y}


@app.task("caught_last", queue="flow")
async def caught_last(ctx: Context, p: dict[str, Any]) -> str:
    """The handler survives its last step's failure and completes."""

    def fails() -> str:
        fx(ctx, "fails", "done")
        raise ValueError("always")

    try:
        return await ctx.step("fails", fails)
    except ValueError:
        return "caught"


@app.task("caught_local", queue="flow")
async def caught_local(ctx: Context, p: dict[str, Any]) -> str:
    """A step failure whose class can't be imported, so a replay couldn't raise it again: the
    handler gets a StepError instead, on the first run and on the replay after the sleep."""

    class LocalError(Exception):
        pass

    def fails() -> str:
        fx(ctx, "fails", "done")
        raise LocalError("defined inside the handler")

    try:
        await ctx.step("fails", fails)
        caught = "nothing"
    except ripresa.StepError as exc:
        caught = f"StepError({exc.type_name}, {exc.message}) at epoch {ctx.epoch}"
    except LocalError:
        caught = f"LocalError at epoch {ctx.epoch}"
    seen = await ctx.step("seen", lambda: caught)
    await ctx.sleep(0.2)
    return f"{seen} / {caught}"


@app.task("caught_gather", queue="flow")
async def caught_gather(ctx: Context, p: dict[str, Any]) -> list[Any]:
    """Two steps that fail at once, both survived, then two steps started at once: every operation
    keeps its place in program order, and the replay after the sleep agrees with the first run."""

    def fails(name: str) -> str:
        fx(ctx, name, "done")
        raise ValueError(name)

    failed = await asyncio.gather(
        ctx.step("f1", lambda: fails("f1")), ctx.step("f2", lambda: fails("f2")), return_exceptions=True
    )
    seen: list[Any] = [f"{type(exc).__name__}: {exc}" for exc in failed]
    more = await asyncio.gather(
        ctx.step("x", lambda: fx(ctx, "x", "done")), ctx.step("y", lambda: fx(ctx, "y", "done"))
    )
    await ctx.sleep(float(p.get("secs", 0.2)))
    return [*seen, *more]


@app.task("uncaught", queue="flow")
async def uncaught(ctx: Context, p: dict[str, Any]) -> str:
    """A step failure that ends the handler: not checkpointed, so the retry runs the step again."""
    return await ctx.step("flaky", lambda: _flaky(ctx))


@app.task("nap", queue="flow")
async def nap(ctx: Context, p: dict[str, Any]) -> str:
    """A step, a long durable sleep, a step: nothing after the sleep may run before it ends."""
    await ctx.step("before", lambda: fx(ctx, "before", "done"))
    await ctx.sleep(float(p.get("secs", 3600)))
    await ctx.step("after", lambda: fx(ctx, "after", "done"))
    return "woke"


@app.task("until", queue="flow")
async def until(ctx: Context, p: dict[str, Any]) -> str:
    await ctx.step("before", lambda: fx(ctx, "before", "done"))
    await ctx.sleep_until(datetime.fromisoformat(p["at"]))
    await ctx.step("after", lambda: fx(ctx, "after", "done"))
    return "woke"


@app.task("many_steps", queue="flow")
async def many_steps(ctx: Context, p: dict[str, Any]) -> dict[str, int]:
    """More checkpoints than a page, so the replay prefetches several pages."""
    total = 0
    for i in range(int(p["n"])):
        total += await ctx.step(f"s{i}", lambda i=i: fx(ctx, "s", "done") and i)
    await ctx.sleep(0.2)
    last = await ctx.step("last", lambda: fx(ctx, "last", "done"))
    return {"total": total, "last": last}


@app.task("repeat", queue="flow")
async def repeat(ctx: Context, p: dict[str, Any]) -> list[int]:
    """The same step name three times, with a replay in the middle."""
    values = [await ctx.step("x", lambda: fx(ctx, "x", "done", ctx.idempotency_key("x"))) for _ in range(2)]
    await ctx.sleep(float(p.get("secs", 0.3)))
    values.append(await ctx.step("x", lambda: fx(ctx, "x", "done", ctx.idempotency_key("x"))))
    return values


def _named(ctx: Context, name: str, value: int) -> int:
    """A step function: records ``<name>`` with the step's idempotency key, and returns ``value``."""
    fx(ctx, name, "done", ctx.idempotency_key(name))
    return value


@app.task("suffix", queue="flow")
async def suffix(ctx: Context, p: dict[str, Any]) -> list[int]:
    """Absurd's occurrence-suffix collision (research/astra-report.md:39, A16): steps named literally
    ``x``, ``x`` and ``x#2``, returning 1, 2 and 3, with a sleep (so a replay) before ``x#2``. A
    scheme that names the second ``x`` ``x#2`` hands the third step the second one's 2."""
    values = [await ctx.step("x", lambda: _named(ctx, "x", 1)), await ctx.step("x", lambda: _named(ctx, "x", 2))]
    await ctx.sleep(float(p.get("secs", 0.3)))
    values.append(await ctx.step("x#2", lambda: _named(ctx, "x#2", 3)))
    return values


@app.task("when", queue="basic")
async def when(ctx: Context, at: datetime) -> dict[str, Any]:
    """A datetime payload, as another SDK or PostgreSQL writes it."""
    return {"at": at.isoformat(), "python": list(sys.version_info[:2])}


@app.task("add_async", queue="basic")
async def add_async(ctx: Context, p: dict[str, int]) -> dict[str, Any]:
    total = await ctx.step("add", lambda: p["a"] + p["b"])
    return {"sum": total, "thread": threading.current_thread().name}


@app.task("add_sync", queue="basic")
def add_sync(ctx: SyncContext, p: dict[str, int]) -> dict[str, Any]:
    total = ctx.step("add", lambda: p["a"] + p["b"])
    return {"sum": total, "thread": threading.current_thread().name}


@app.task("hold", queue="slots")
async def hold(ctx: Context, p: dict[str, Any]) -> str:
    """Records start and end around a wait; after a release (epoch > 1) it waits ``then_secs``."""
    fx(ctx, p.get("name", "hold"), "start")
    await asyncio.sleep(float(p["secs"] if ctx.epoch == 1 else p.get("then_secs", p["secs"])))
    fx(ctx, p.get("name", "hold"), "end")
    return "held"


# Handlers that don't stop when their lease is lost. Their effects are *not* guarded by
# ensure_lease: each lands on its own direct connection, as a call to an external system would.
# Epoch 1 works for ``secs`` and records a ``beat`` every 0.2 s; any later epoch returns at once.


def effect(ctx: Context | SyncContext, phase: str) -> None:
    ledger.record(FX_URL, f"{ctx.task_id}/work", phase, task_id=str(ctx.task_id), attempt=ctx.epoch)


@app.task("stuck_sync", queue="stuck")
def stuck_sync(ctx: SyncContext, p: dict[str, Any]) -> int:
    """A sync handler: a thread nothing can interrupt."""
    effect(ctx, "start")
    end = time.monotonic() + (float(p["secs"]) if ctx.epoch == 1 else 0)
    while time.monotonic() < end:
        time.sleep(0.2)
        effect(ctx, "beat")
    effect(ctx, "end")
    return ctx.epoch


@app.task("stuck_blocking", queue="stuck")
async def stuck_blocking(ctx: Context, p: dict[str, Any]) -> int:
    """An async handler that blocks the event loop: no cancellation can reach it."""
    effect(ctx, "start")
    end = time.monotonic() + (float(p["secs"]) if ctx.epoch == 1 else 0)
    while time.monotonic() < end:
        time.sleep(0.2)  # noqa: ASYNC251 - the point of the test
        effect(ctx, "beat")
    effect(ctx, "end")
    return ctx.epoch


@app.task("stuck_swallow", queue="stuck")
async def stuck_swallow(ctx: Context, p: dict[str, Any]) -> int:
    """An async handler that swallows every CancelledError."""
    effect(ctx, "start")
    end = time.monotonic() + (float(p["secs"]) if ctx.epoch == 1 else 0)
    while time.monotonic() < end:
        try:
            await asyncio.sleep(0.2)
        except asyncio.CancelledError:
            effect(ctx, "cancelled")
        effect(ctx, "beat")
    effect(ctx, "end")
    return ctx.epoch


@app.task("swallow_once", queue="stuck")
async def swallow_once(ctx: Context, p: dict[str, Any]) -> int:
    """An async handler that swallows the first CancelledError and then waits again."""
    effect(ctx, "start")
    if ctx.epoch == 1:
        try:
            await asyncio.sleep(float(p["secs"]))
        except asyncio.CancelledError:
            effect(ctx, "cancelled")
        await asyncio.sleep(float(p["secs"]))
    effect(ctx, "end")
    return ctx.epoch


_background: set[Any] = set()


def _beats(ctx: Context, secs: float) -> None:
    end = time.monotonic() + secs
    while time.monotonic() < end:
        time.sleep(0.2)
        effect(ctx, "beat")


@app.task("escaped", queue="stuck")
async def escaped(ctx: Context, p: dict[str, Any]) -> int:
    """Hands work to a task or a thread it never awaits, then waits and stops when cancelled: the
    work it started goes on after the handler has ended."""
    effect(ctx, "start")
    if ctx.epoch == 1:
        secs = float(p["secs"])
        loop = asyncio.get_running_loop()
        if p["via"] == "thread":
            work: Any = loop.run_in_executor(None, _beats, ctx, secs)
        else:

            async def beats() -> None:
                end = time.monotonic() + secs
                while time.monotonic() < end:
                    await asyncio.sleep(0.2)
                    effect(ctx, "beat")

            work = loop.create_task(beats())
        _background.add(work)
        await asyncio.sleep(secs)
    effect(ctx, "end")
    return ctx.epoch


@app.task("once", queue="late")
async def once(ctx: Context, p: dict[str, Any]) -> int:
    """An unguarded effect on the first line: a claim whose reply came too late never gets here."""
    effect(ctx, "start")
    return ctx.epoch


@app.task("once_sync", queue="late")
def once_sync(ctx: SyncContext, p: dict[str, Any]) -> int:
    effect(ctx, "start")
    return ctx.epoch


@dataclass
class Order:
    order_id: str
    cents: int
    placed: datetime


class Receipt(BaseModel):
    order_id: str
    total: int
    lines: list[int]


@app.task("typed", queue="basic")
async def typed(ctx: Context, order: Order) -> Receipt:
    """A dataclass payload, a dataclass step value and a pydantic result."""
    assert isinstance(order, Order) and isinstance(order.placed, datetime)
    doubled = await ctx.step("double", lambda: Order(order.order_id, order.cents * 2, order.placed), returns=Order)
    assert isinstance(doubled, Order) and isinstance(doubled.placed, datetime)
    return Receipt(order_id=doubled.order_id, total=doubled.cents, lines=[order.cents, order.cents])


@app.task("bad_error", queue="basic")
async def bad_error(ctx: Context, p: dict[str, Any]) -> None:
    """An exception the value profile refuses (a NUL or a lone surrogate in its message), or whose
    report must be cut (160 KB of emoji): non-retryable, or with ``retryable`` a plain exception."""
    fx(ctx, "bad_error", "done")
    messages = {"nul": "nul\0error", "surrogate": "lone \ud800 surrogate", "emoji": "😀" * 40_000}
    if p.get("retryable"):
        raise CardDeclined(messages[p["kind"]])
    raise ripresa.NonRetryable(messages[p["kind"]])


class CardDeclined(Exception):
    """A retryable exception of the application's own."""


@app.task("big_result", queue="basic")
async def big_result(ctx: Context, p: dict[str, Any]) -> list[Any]:
    """A result over the value profile's 1 MiB: as strings, or as numbers jsonb writes out in full."""
    fx(ctx, "big_result", "done")
    return [1e-300] * 4000 if p.get("floats") else ["x" * 1024] * 1100


@app.task("receipt_in", queue="basic")
async def receipt_in(ctx: Context, receipt: Receipt) -> int:
    """A pydantic payload."""
    return receipt.total


@app.task("fails", queue="basic", max_attempts=2, retry=ripresa.RetryPolicy.fixed(0))
async def fails(ctx: Context, p: dict[str, Any]) -> None:
    fx(ctx, "fails", "done")
    if p.get("non_retryable"):
        raise ripresa.NonRetryable("this payload can never work")
    raise RuntimeError("boom")
