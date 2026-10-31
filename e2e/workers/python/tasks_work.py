"""Tasks for the tests of the user code the worker tracks: an outcome that ends an attempt
(complete, fail, sleep, release, quarantine) aborts the work its handler started and is written once
that work has ended, a step body its timeout gave up on can't keep the task forever, and a handler
that runs on after its suspension ends the process. Their late effects are unfenced, as an external
call's would be.
"""

from __future__ import annotations

import asyncio
import contextvars
import ctypes
import os
import struct
import sys
import time
from typing import Any

import fx as ledger
import psycopg
import ripresa
from pydantic import BaseModel, SerializerFunctionWrapHandler, model_serializer, model_validator
from ripresa import Context

from tasks import FX_URL, app, fx

_background: set[Any] = set()


def _keep(task: Any) -> None:
    _background.add(task)
    task.add_done_callback(_background.discard)


def _task_state(ctx: Context) -> str:
    with psycopg.connect(os.environ["RIPRESA_DSN"], autocommit=True) as conn:
        row = conn.execute("select state from ripresa.tasks where id = %s", (ctx.task_id,)).fetchone()
    return str(row[0]) if row else "missing"


async def _late(ctx: Context, secs: float) -> None:
    """An effect ``secs`` from now; aborted, it records the task's state it sees instead."""
    try:
        await asyncio.sleep(secs)
    except asyncio.CancelledError:
        fx(ctx, "late", f"aborted while {_task_state(ctx)}", fenced=False)
        raise
    fx(ctx, "late", "done", fenced=False)


@app.task("escape_sleep", queue="work")
async def escape_sleep(ctx: Context, p: dict[str, Any]) -> int:
    """Starts a task it never awaits, then sleeps briefly: the sleep is written without aborting it
    (section 6, item 9), and the task is aborted once the attempt has suspended."""
    if ctx.epoch == 1:
        _keep(asyncio.create_task(_late(ctx, 1.0)))
        await asyncio.sleep(0.05)  # the task has started: an abort interrupts it, not prevents it
    await ctx.sleep(0.1)
    fx(ctx, "after", "done")
    return ctx.epoch


@app.task("escape_complete", queue="work")
async def escape_complete(ctx: Context, p: dict[str, Any]) -> str:
    """Starts a task it never awaits and returns: the completion aborts the task, and is written
    once it has ended."""
    _keep(asyncio.create_task(_late(ctx, 1.0)))
    await asyncio.sleep(0.05)
    return "done"


@app.task("escape_empty_context", queue="work")
async def escape_empty_context(ctx: Context, p: dict[str, Any]) -> str:
    """A task given an empty context starts another: both are the attempt's, the completion aborts
    them."""

    async def outer() -> None:
        _keep(asyncio.create_task(_late(ctx, 1.0)))

    _keep(asyncio.create_task(outer(), context=contextvars.Context()))
    await asyncio.sleep(0.05)
    return "done"


async def _fails_later(ctx: Context) -> str:
    await asyncio.sleep(0.3)
    fx(ctx, "bg", "done")
    raise ValueError("background step failed")


async def _catching(call: Any) -> str:
    try:
        return str(await call)
    except ValueError as exc:
        return f"caught {exc}"


@app.task("failure_while_waiting", queue="work")
async def failure_while_waiting(ctx: Context, p: dict[str, Any]) -> str:
    """A step running in a task the handler doesn't await when the handler sleeps: the sleep waits
    for it (section 6, item 9), its failure, which the handler survives, is checkpointed before the
    sleep, and the replay raises it again without running the step."""
    step = ctx.step("bg", lambda: _fails_later(ctx))
    background = asyncio.create_task(_catching(step))
    _keep(background)
    await ctx.sleep(0.1)
    return await background


def _hangs(ctx: Context) -> str:
    fx(ctx, "body", "start", fenced=False)
    if ctx.epoch == 1:
        time.sleep(3600)
    return "returned"


@app.task("hanging_timeout", queue="work")
async def hanging_timeout(ctx: Context, p: dict[str, Any]) -> str:
    """A step whose body never returns, given up by its timeout; the handler catches the timeout
    and returns. The completion waits for the body, unrenewed: the process ends at the deadline."""
    try:
        got = await ctx.step("hangs", lambda: _hangs(ctx), timeout=0.5)
    except ripresa.StepTimeout:
        got = "timed out"
    return f"{got} at epoch {ctx.epoch}"


@app.task("linger_after_sleep", queue="work")
async def linger_after_sleep(ctx: Context, p: dict[str, Any]) -> int:
    """Catches its suspension and runs on: the process ends a second later."""
    try:
        await ctx.sleep(0.2)
    except BaseException:  # the point of the test: it runs on after its suspension
        fx(ctx, "caught", "done", fenced=False)
        await asyncio.sleep(3)
        fx(ctx, "lingered", "done", fenced=False)
        raise
    return ctx.epoch


@app.task("step_returns_as_attempt_ends", queue="work")
async def step_returns_as_attempt_ends(ctx: Context, p: dict[str, Any]) -> int:
    """A step in a task the handler started returns, and while its checkpoint is written (a trigger
    the test adds holds that write 1 s) the handler completes, or sleeps (``end``). The checkpoint
    is still written, so a replay doesn't run the step again. The task's next durable call raises
    Abandoned after a completion (recorded as ``next/abandoned``), and the suspension after a sleep,
    which held it until it was answered (``next/held``) (core contract, section 6, item 9)."""
    returned = asyncio.Event()

    def effect() -> int:
        fx(ctx, "effect", "done", fenced=False)
        returned.set()
        return ctx.epoch

    async def background() -> int:
        got = await ctx.step("slow_checkpoint", effect)
        if ctx.epoch == 1:
            try:
                await ctx.step("next", lambda: fx(ctx, "next", "done", fenced=False))
            except ripresa.Abandoned:
                fx(ctx, "next", "abandoned", fenced=False)
                raise
            except ripresa.Suspended:
                fx(ctx, "next", "held", fenced=False)
                raise
        return got

    task = asyncio.create_task(background())
    _keep(task)
    if ctx.epoch == 1:
        await returned.wait()
        await asyncio.sleep(0.3)  # the step's checkpoint is being written
    else:
        await task
    if p["end"] == "sleep":
        await ctx.sleep(0.1)
    return ctx.epoch


@app.task("quarantine_with_work", queue="work")
async def quarantine_with_work(ctx: Context, p: dict[str, Any]) -> int:
    """Starts a task it never awaits, then gets a step value it can't decode: the quarantine aborts
    the task, and is written once it has ended."""
    _keep(asyncio.create_task(_late(ctx, 0.5)))
    return await ctx.step("text", lambda: "not a number", returns=int)


@app.task("background_divergence", queue="work")
async def background_divergence(ctx: Context, p: dict[str, Any]) -> int:
    """Epoch 1 records a step named "original" and sleeps. Epoch 2 starts ``ctx.step("changed")``, a
    divergence at the same seq, in a task it never awaits, and works on for 400 ms whatever aborts
    it, watching its own task's state; then records what it saw (Astra's audit, PYA-B4: the child's
    quarantine was written at once, while this handler still acted)."""
    if ctx.epoch == 1:
        await ctx.step("original", lambda: 0)
        await ctx.sleep(0.05)
        return 0
    child = asyncio.create_task(ctx.step("changed", lambda: 1))
    child.add_done_callback(lambda t: None if t.cancelled() else t.exception())
    seen: set[str] = set()
    until = time.monotonic() + 0.4
    while time.monotonic() < until:
        try:
            await asyncio.sleep(0.02)
        except asyncio.CancelledError:
            pass  # an abort: this handler works on regardless, as user code may
        seen.add(_task_state(ctx))
    fx(ctx, "seen", ",".join(sorted(seen)), fenced=False)
    return ctx.epoch


@app.task("cancelled_with_work", queue="work")
async def cancelled_with_work(ctx: Context, p: dict[str, Any]) -> int:
    """Starts a task it never awaits, then raises CancelledError itself, at its first attempt: the
    release aborts the task, and comes once it has ended."""
    fx(ctx, "start", "done", fenced=False)
    if ctx.epoch == 1:
        _keep(asyncio.create_task(_late(ctx, 0.5)))
        await asyncio.sleep(0.05)
        raise asyncio.CancelledError
    return ctx.epoch


@app.task("gil_holder", queue="work")
async def gil_holder(ctx: Context, p: dict[str, Any]) -> int:
    """At its first attempt, one C call that never releases the GIL, for hours: neither the renewer
    nor the watchdog can run, so faulthandler's thread ends the process."""
    fx(ctx, "gil", "start", fenced=False)
    if ctx.epoch == 1:
        sum(range(10**14))
    return ctx.epoch


BACKSTOP_GATE: Any = None
"""Set by backstop.py's worker: the gate holding the watchdog's arming while gil_takeover starts."""
_late_connections: list[Any] = []


@app.task("gil_takeover", queue="work")
async def gil_takeover(ctx: Context, p: dict[str, Any]) -> int:
    """Review 4, R4-1. At its first attempt under backstop.py's worker, as the watchdog applies an
    arming held since before the handler started: one C call that holds the GIL for ``hold``
    seconds, then an unfenced effect sent without giving the GIL up (one write of a query on a
    connection opened before), as a C library holding the GIL would act."""
    fx(ctx, "gil", "start", fenced=False)
    gate = BACKSTOP_GATE
    if gate is None or ctx.epoch > 1:
        return ctx.epoch
    late = psycopg.connect(FX_URL, autocommit=True, sslmode="disable", gssencmode="disable")
    _late_connections.append(late)
    sql = f"select e2e.fx_record('{ctx.task_id}/late', 'done', '{ctx.task_id}', {ctx.epoch}, {os.getpid()}, null)"
    query = b"Q" + struct.pack("!I", len(sql) + 5) + sql.encode() + b"\0"  # the protocol's simple query
    libc = ctypes.PyDLL(None)  # its calls keep the GIL
    sys.setswitchinterval(100)  # no other thread is handed the GIL until this one gives it up
    gate.go.set()
    gate.applied.wait(5)
    libc.sleep(int(p["hold"]))
    libc.write(late.pgconn.socket, query, len(query))
    sys.setswitchinterval(0.005)
    return ctx.epoch


@app.task("short_sleep", queue="work")
async def short_sleep(ctx: Context, p: dict[str, Any]) -> int:
    """Sleeps once, briefly; returns the epoch that got past the sleep."""
    await ctx.sleep(float(p.get("secs", 0.2)))
    return ctx.epoch


@app.task("pause", queue="work")
async def pause(ctx: Context, p: dict[str, Any]) -> int:
    """Holds its lease for ``secs``."""
    fx(ctx, "pause", "start", fenced=False)
    await asyncio.sleep(float(p.get("secs", 3)))
    return ctx.epoch


@app.task("outcome_held", queue="work")
async def outcome_held(ctx: Context, p: dict[str, Any]) -> int:
    """Records that it runs, then returns once the test has signalled (a row in public.work_signal),
    which it does after locking the task's row: the completion then times out on that lock, and the
    worker logs that it retries it."""
    fx(ctx, "outcome", "waiting", fenced=False)
    async with await psycopg.AsyncConnection.connect(os.environ["RIPRESA_DSN"], autocommit=True) as conn:
        for _ in range(600):
            cur = await conn.execute("select 1 from public.work_signal where task_id = %s", (ctx.task_id,))
            if await cur.fetchone():
                break
            await asyncio.sleep(0.05)
    return ctx.epoch


class SlowToValidate(BaseModel):
    """Its validator blocks the event loop past the lease, then records an unfenced effect."""

    effect: str
    secs: float

    @model_validator(mode="after")
    def slow(self) -> SlowToValidate:
        ledger.record(FX_URL, self.effect, "started", attempt=0)
        time.sleep(self.secs)  # blocks the loop, as a validator calling out synchronously would
        ledger.record(FX_URL, self.effect, "validated", attempt=0)
        return self


@app.task("slow_payload", queue="work")
async def slow_payload(ctx: Context, p: SlowToValidate) -> str:
    return "decoded"


class SlowToSerialize(BaseModel):
    """Its serializer blocks the event loop past the lease, then records an unfenced effect."""

    effect: str
    secs: float

    @model_serializer(mode="wrap")
    def slow(self, handler: SerializerFunctionWrapHandler) -> Any:
        ledger.record(FX_URL, self.effect, "started", attempt=0)
        time.sleep(self.secs)  # blocks the loop, as a serializer calling out synchronously would
        ledger.record(FX_URL, self.effect, "serialized", attempt=0)
        return handler(self)


@app.task("slow_result", queue="work")
async def slow_result(ctx: Context, p: dict[str, Any]) -> SlowToSerialize:
    return SlowToSerialize(effect=str(p["effect"]), secs=float(p["secs"]))


@app.task("slow_result_sync", queue="work")
def slow_result_sync(ctx: ripresa.SyncContext, p: dict[str, Any]) -> SlowToSerialize:
    return SlowToSerialize(effect=str(p["effect"]), secs=float(p["secs"]))
