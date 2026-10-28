"""Tasks the Python SDK's e2e tests run. Side effects go to the ``fx`` table on a separate
connection, the way a call to an external API would, so tests can count executions exactly.

    create table fx (id bigserial primary key, task_id uuid, step text, what text, epoch int,
                     pid int, value jsonb, t timestamptz not null default clock_timestamp())
"""

from __future__ import annotations

import asyncio
import json
import os
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import psycopg
import ripresa
from pydantic import BaseModel
from ripresa import Context, SyncContext

app = ripresa.App()

_fx_lock = threading.Lock()
_fx_conn: psycopg.Connection[Any] | None = None


def fx(ctx: Context | SyncContext, step: str, what: str, value: Any = None, *, fenced: bool = True) -> int:
    """Records a side effect and returns how many effects of this step the task has recorded.

    ``fenced`` effects first check the lease by the local deadline (``ctx.ensure_lease()``), the
    way production code should guard an external call."""
    global _fx_conn
    with _fx_lock:
        if fenced:
            ctx.ensure_lease()
        if _fx_conn is None or _fx_conn.closed:
            _fx_conn = psycopg.connect(os.environ["RIPRESA_DSN"], autocommit=True)
        _fx_conn.execute(
            "insert into fx (task_id, step, what, epoch, pid, value) values (%s, %s, %s, %s, %s, %s)",
            (ctx.task_id, step, what, ctx.epoch, os.getpid(), json.dumps(value)),
        )
        row = _fx_conn.execute(
            "select count(*) from fx where task_id = %s and step = %s", (ctx.task_id, step)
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
    await ctx.step("s1", lambda: fx(ctx, "s1", "exec"))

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
    fx(ctx, "s3", "exec")
    return {"ok": True, "epoch": ctx.epoch}


@app.task("slow_sync", queue="fencing")
def slow_sync(ctx: SyncContext, p: dict[str, Any]) -> dict[str, Any]:
    ctx.step("s1", lambda: fx(ctx, "s1", "exec"))

    def s2() -> int:
        fx(ctx, "s2", "start")
        _work(p.get("body", "blocking"), float(p["step_secs"]))
        fx(ctx, "s2", "end")
        return 2

    ctx.step("s2", s2)
    fx(ctx, "s3", "exec")
    return {"ok": True, "epoch": ctx.epoch}


@app.task("swallow", queue="flow")
async def swallow(ctx: Context, p: dict[str, Any]) -> str:
    """User code that catches Exception around a durable sleep."""
    await ctx.step("t0", lambda: fx(ctx, "t0", "exec"))
    try:
        await ctx.sleep(float(p.get("secs", 2.0)))
    except Exception:  # noqa: BLE001 - the point of the test
        fx(ctx, "swallowed", "exec", fenced=False)
    try:
        await ctx.step("after", lambda: fx(ctx, "after", "exec"))
    except Exception:  # noqa: BLE001
        fx(ctx, "swallowed-after", "exec", fenced=False)
    return "done"


@app.task("swallow_sync", queue="flow")
def swallow_sync(ctx: SyncContext, p: dict[str, Any]) -> str:
    ctx.step("t0", lambda: fx(ctx, "t0", "exec"))
    try:
        ctx.sleep(float(p.get("secs", 2.0)))
    except Exception:  # noqa: BLE001 - the point of the test
        fx(ctx, "swallowed", "exec", fenced=False)
    ctx.step("after", lambda: fx(ctx, "after", "exec"))
    return "done"


@app.task("swallow_base", queue="flow")
async def swallow_base(ctx: Context, p: dict[str, Any]) -> str:
    """Worse than except Exception: catching BaseException. The next durable call still raises."""
    await ctx.step("t0", lambda: fx(ctx, "t0", "exec"))
    try:
        await ctx.sleep(float(p.get("secs", 1.0)))
    except BaseException:  # noqa: BLE001 - the point of the test
        fx(ctx, "caught", "exec", fenced=False)
    await ctx.step("after", lambda: fx(ctx, "after", "exec"))
    return "done"


@app.task("diverge", queue="flow")
async def diverge(ctx: Context, p: dict[str, Any]) -> str:
    """Code that changed between attempts: the replay meets step b where the history has a."""
    await ctx.step("a" if ctx.epoch == 1 else "b", lambda: 1)
    await ctx.sleep(float(p.get("secs", 0.2)))
    return "unreachable after the change"


@app.task("retrying", queue="flow")
async def retrying(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """A step that fails twice before it works, and one that always outlives its timeout."""

    async def flaky() -> int:
        n = fx(ctx, "flaky", "exec")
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


@app.task("until", queue="flow")
async def until(ctx: Context, p: dict[str, Any]) -> str:
    await ctx.step("before", lambda: fx(ctx, "before", "exec"))
    await ctx.sleep_until(datetime.fromisoformat(p["at"].replace("Z", "+00:00")))
    await ctx.step("after", lambda: fx(ctx, "after", "exec"))
    return "woke"


@app.task("many_steps", queue="flow")
async def many_steps(ctx: Context, p: dict[str, Any]) -> dict[str, int]:
    """More checkpoints than a page, so the replay prefetches several pages."""
    total = 0
    for i in range(int(p["n"])):
        total += await ctx.step(f"s{i}", lambda i=i: fx(ctx, "s", "exec") and i)
    await ctx.sleep(0.2)
    last = await ctx.step("last", lambda: fx(ctx, "last", "exec"))
    return {"total": total, "last": last}


@app.task("repeat", queue="flow")
async def repeat(ctx: Context, p: dict[str, Any]) -> list[int]:
    """The same step name three times, with a replay in the middle."""
    values = [await ctx.step("x", lambda: fx(ctx, "x", "exec", ctx.idempotency_key("x"))) for _ in range(2)]
    await ctx.sleep(float(p.get("secs", 0.3)))
    values.append(await ctx.step("x", lambda: fx(ctx, "x", "exec", ctx.idempotency_key("x"))))
    return values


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


@app.task("fails", queue="basic", max_attempts=2, retry=ripresa.RetryPolicy.fixed(0))
async def fails(ctx: Context, p: dict[str, Any]) -> None:
    fx(ctx, "fails", "exec")
    if p.get("non_retryable"):
        raise ripresa.NonRetryable("this payload can never work")
    raise RuntimeError("boom")
