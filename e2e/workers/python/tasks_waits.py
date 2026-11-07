"""E06's tasks for the Python SDK's e2e tests (waits, mailboxes and child workflows), on the app and
ledger of tasks.py, mirroring e2e/workers/typescript/tasks-waits.ts. Parents run on queue ``waits``,
children on ``kids``, so a test decides when children run by starting a worker for ``kids``.
worker.py imports this file.
"""

from __future__ import annotations

import asyncio
import os
import time
from collections.abc import Coroutine
from typing import Any

import ripresa
from ripresa import Child, Context, NonRetryable, StepTimeout, SyncContext, TaskBound

from tasks import app, fx


@app.task("kid", queue="kids")
async def kid(ctx: Context, p: dict[str, Any]) -> int:
    """A child: records ``kid/start`` and ``kid/done``, then returns n × 2 (or fails for good with
    ``fail``, or holds until the file ``hold`` exists)."""
    fx(ctx, "kid", "start", fenced=False)
    if p.get("hold"):
        while not os.path.exists(p["hold"]):
            await asyncio.sleep(0.02)
    if p.get("fail"):
        raise NonRetryable(f"kid {p['n']} failed")
    fx(ctx, "kid", "done", p["n"], fenced=False)
    return int(p["n"]) * 2


@app.task("bad_kid", queue="kids")
async def bad_kid(ctx: Context, p: int) -> int:
    """A child whose payload (an object) can't be decoded into its type: quarantined by every worker."""
    return p


async def _spawn_all(ctx: Context, p: dict[str, Any]) -> list[Child[int]]:
    children: list[Child[int]] = []

    async def spawn_bad() -> None:
        for i in range(int(p.get("bad", 0))):
            children.append(await ctx.spawn("bad_kid", {"n": i}, queue="kids"))  # type: ignore[arg-type]

    if p.get("bad_first"):
        await spawn_bad()
    for k in p["kids"]:
        children.append(await ctx.spawn(kid, k))
    if not p.get("bad_first"):
        await spawn_bad()
    return children


def _outcome(value: Any) -> Any:
    """A wait's outcome as JSON, the way the TypeScript tasks return theirs."""
    if isinstance(value, ripresa.TimedOut):
        return {"outcome": "timeout"}
    if isinstance(value, ripresa.AllDone):
        return {"outcome": "value", "children": [_child(c) for c in value.children]}
    if isinstance(value, ripresa.FirstDone):
        return {"outcome": "value", "index": value.index, "child": _child(value.child)}
    if isinstance(value, ripresa.Received):
        return {"outcome": "value", "value": value.value}
    raise TypeError(type(value))


def _child(c: ripresa.ChildOutcome[Any]) -> dict[str, Any]:
    if isinstance(c, ripresa.ChildSucceeded):
        return {"task_id": str(c.task_id), "state": c.state, "result": c.result}
    return {"task_id": str(c.task_id), "state": c.state, "error": c.error}


@app.task("fanout", queue="waits")
async def fanout(ctx: Context, p: dict[str, Any]) -> Any:
    """Records ``before`` in a step, spawns a kid per item (and ``bad`` undecodable ones after them,
    or first with ``bad_first``), waits for all or the first (``mode``), records ``after``, and
    returns the wait's outcome; with ``summary``, counts. With ``rewait``, after a timeout it waits for
    all of them again, without one, and returns ``{first, then}``."""
    await ctx.step("before", lambda: fx(ctx, "before"))
    children = await _spawn_all(ctx, p)
    options: dict[str, Any] = {}
    if p.get("timeout") is not None:
        options["timeout"] = float(p["timeout"])
    if p.get("cancel_on_timeout") is not None:
        options["cancel_on_timeout"] = bool(p["cancel_on_timeout"])
    outcome: Any
    if p.get("mode") == "first":
        outcome = await ctx.wait_first(children, **options)
    else:
        outcome = await ctx.wait_all(children, **options)
    if p.get("rewait") and isinstance(outcome, ripresa.TimedOut):
        return {"first": _outcome(outcome), "then": _outcome(await ctx.wait_all(children, name="rewait"))}
    await ctx.step("after", lambda: fx(ctx, "after"))
    if not p.get("summary") or not isinstance(outcome, ripresa.AllDone):
        return _outcome(outcome)
    states: dict[str, int] = {}
    total = 0
    for i, c in enumerate(outcome.children):
        states[c.state] = states.get(c.state, 0) + 1
        if isinstance(c, ripresa.ChildSucceeded):
            total += int(c.result)
        if c.task_id != children[i].task_id:
            raise RuntimeError(f"child {i} is out of order")
    return {"count": len(outcome.children), "states": states, "sum": total}


@app.task("inbox", queue="waits")
async def inbox(ctx: Context, p: dict[str, Any]) -> Any:
    """Records ``before``, waits for the file ``go`` if given (plain handler code: a test requests
    cancellation meanwhile), receives on ``topic`` (with ``timeout`` if given), records ``after``,
    and returns what it received."""
    await ctx.step("before", lambda: fx(ctx, "before"))
    if p.get("go"):
        while not os.path.exists(p["go"]):
            await asyncio.sleep(0.02)
    if p.get("timeout") is not None:
        received: Any = await ctx.receive(p["topic"], timeout=float(p["timeout"]))
    else:
        received = await ctx.receive(p["topic"])
    await ctx.step("after", lambda: fx(ctx, "after"))
    return _outcome(received)


@app.task("inbox_sync", queue="waits")
def inbox_sync(ctx: SyncContext, p: dict[str, Any]) -> Any:
    """``inbox`` for a sync handler."""
    ctx.step("before", lambda: fx(ctx, "before"))
    if p.get("timeout") is not None:
        received: Any = ctx.receive(p["topic"], timeout=float(p["timeout"]))
    else:
        received = ctx.receive(p["topic"])
    ctx.step("after", lambda: fx(ctx, "after"))
    return _outcome(received)


@app.task("sender", queue="waits")
async def sender(ctx: Context, p: dict[str, Any]) -> Any:
    """Sends ``value`` to ``target`` on ``topic`` as a durable operation, records what the send did
    (``sent/done``), sleeps (a replay follows), and returns it."""
    sent = await ctx.send(p["target"], p["topic"], p["value"])
    detail = {"task_id": None if sent.task_id is None else str(sent.task_id), "delivery": sent.delivery}
    fx(ctx, "sent", "done", detail, fenced=False)
    await ctx.sleep(0.01)
    return detail


@app.task("counter", queue="waits")
async def counter(ctx: Context, p: dict[str, Any]) -> Any:
    """Each run records ``run<n>`` in a step and takes one message on ``inc``; until ``upto`` runs,
    it continues as new with what it has seen so far. Returns every message it took, in order."""
    await ctx.step(f"run{p['n']}", lambda: fx(ctx, f"run{p['n']}"))
    message = await ctx.receive("inc")
    seen = [*p["seen"], message.value]
    if p["n"] + 1 < p["upto"]:
        await ctx.continue_as_new({"n": p["n"] + 1, "seen": seen, "upto": p["upto"]})
    return {"runs": p["n"] + 1, "seen": seen}


@app.task("again", queue="waits")
async def again(ctx: Context, p: dict[str, Any]) -> Any:
    """Review 7's ``rv_again``: each run takes the step ``charge``, which records its idempotency key
    (asked inside its function, and right before it, with the run) as ``charge/start`` and returns
    it, receives with a timeout of 0 and spawns a kid, then continues as new until ``upto`` runs (3).
    Returns every run's key, and the last run's key for ``charge`` asked after the step (``next``)."""
    before = ctx.idempotency_key("charge")

    async def charge() -> str:
        key = ctx.idempotency_key("charge")
        fx(ctx, "charge", "start", {"run": ctx.run, "key": key, "ctx": key, "before": before}, fenced=False)
        if p.get("hold") and ctx.run == 2:
            while not os.path.exists(p["hold"]):
                await asyncio.sleep(0.02)
        return key

    key = await ctx.step("charge", charge)
    after = ctx.idempotency_key("charge")
    received = await ctx.receive("t", timeout=0)
    child = await ctx.spawn(kid, {"n": p["n"]})
    keys = [*p["keys"], key]
    if p["n"] + 1 < p.get("upto", 3):
        await ctx.continue_as_new({**p, "n": p["n"] + 1, "keys": keys})
    return {"keys": keys, "run": ctx.run, "received": received.outcome, "created": child.created, "next": after}


def _slow_step(ctx: Context, name: str, secs: float) -> Coroutine[Any, Any, int]:
    """A step of ``secs`` that records ``<name>/start`` and ``<name>/done`` and returns 1. Not a
    coroutine function: the step takes its seq when this is called, as the durable call itself does
    (an async helper's body, and the step in it, would only run once scheduled)."""

    async def body() -> int:
        fx(ctx, name, "start", fenced=False)
        await asyncio.sleep(secs)
        fx(ctx, name, "done", fenced=False)
        return 1

    return ctx.step(name, body)


@app.task("rv_concurrent", queue="waits")
async def rv_concurrent(ctx: Context, p: dict[str, Any]) -> Any:
    """Review 7's ``rv_concurrent``: a 300 ms step beside a receive with a timeout of 0."""
    s, r = await asyncio.gather(_slow_step(ctx, "slow", 0.3), ctx.receive("none", timeout=0))
    return {"s": s, "r": _outcome(r)}


@app.task("sleep_beside", queue="waits")
async def sleep_beside(ctx: Context, p: dict[str, Any]) -> int:
    """A 300 ms step beside a sleep, which suspends the run: the step finishes and is recorded first."""
    s, _ = await asyncio.gather(_slow_step(ctx, "slow", 0.3), ctx.sleep(0.01))
    return s


@app.task("sleep_beside_sync", queue="waits")
def sleep_beside_sync(ctx: SyncContext, p: dict[str, Any]) -> Any:
    """A sync handler's own case: a step whose 0.1 s timeout gives its 300 ms function up (it runs on
    in its helper thread), then a sleep: the sleep waits for that function to end instead of
    suspending beside it, so ``slow/done`` is recorded in the attempt that slept."""

    def body() -> int:
        fx(ctx, "slow", "start", fenced=False)
        time.sleep(0.3)
        fx(ctx, "slow", "done", fenced=False)
        return 1

    try:
        ctx.step("slow", body, timeout=0.1)
        caught = None
    except StepTimeout as exc:
        caught = type(exc).__name__
    ctx.sleep(0.01)
    return caught


@app.task("held_step", queue="waits")
async def held_step(ctx: Context, p: dict[str, Any]) -> Any:
    """A step made while a receive on ``go`` is in flight: it runs once the receive is answered,
    after the replay if it suspends. A failure of the step is recorded as ``held/done``, with its
    class's name, and raised again."""
    r, s = await asyncio.gather(ctx.receive("go"), ctx.step("after", lambda: fx(ctx, "after")), return_exceptions=True)
    if isinstance(s, BaseException):
        fx(ctx, "held", "done", type(s).__name__, fenced=False)
        raise s
    if isinstance(r, BaseException):
        raise r
    return {"r": r.value, "s": s}


@app.task("two_receives", queue="waits")
async def two_receives(ctx: Context, p: dict[str, Any]) -> Any:
    """Two concurrent receives, on ``a`` then ``b``: made one after the other, in seq order."""
    a, b = await asyncio.gather(ctx.receive("a"), ctx.receive("b"))
    return [a.value, b.value]


@app.task("bound_fails", queue="waits")
async def bound_fails(ctx: Context, p: dict[str, Any]) -> None:
    """Spawns kids until a TaskBound (RP003), which it lets propagate: the task fails with it."""
    i = 0
    while True:
        await ctx.spawn(kid, {"n": i})
        i += 1


@app.task("spent_continue", queue="waits")
async def spent_continue(ctx: Context, p: dict[str, Any]) -> Any:
    """Run 1 spawns kids until a TaskBound (RP003), which leaves its seq without a record (no durable
    call may follow it), then continues as new (rule 9 allows it); later runs return their run and
    payload."""
    if ctx.run > 1:
        return {"run": ctx.run, "n": p["n"]}
    try:
        i = 0
        while True:
            await ctx.spawn(kid, {"n": i})
            i += 1
    except TaskBound:
        pass
    await ctx.continue_as_new({"n": p["n"] + 1})


@app.task("bounded", queue="waits")
async def bounded(ctx: Context, p: dict[str, Any]) -> int:
    """Spawns ``n`` kids; a TaskBound (RP003) is recorded as ``bound``, and the durable call after it
    as ``next`` (it raises: the spawn left its seq without a record). Returns how many it spawned."""
    spawned = 0
    try:
        while spawned < p["n"]:
            await ctx.spawn(kid, {"n": spawned})
            spawned += 1
    except Exception as exc:  # noqa: BLE001 - the test's subject
        fx(ctx, "bound", "done", {"name": type(exc).__name__, "bound": getattr(exc, "bound", None)}, fenced=False)
        try:
            await ctx.step("next", lambda: 1)
        except Exception as nxt:  # noqa: BLE001 - the test's subject
            fx(ctx, "next", "done", str(nxt), fenced=False)
    return spawned


@app.task("race_refuses_e06", queue="waits")
async def race_refuses_e06(ctx: Context, p: dict[str, Any]) -> dict[str, Any]:
    """``ctx.race`` refuses waits, which suspend, and spawns and sends, which aren't steps (E06 rule
    13), before it takes a number. Each refused call took its own when called, and never runs."""
    refused: dict[str, Any] = {}
    calls = {
        "receive": lambda: ctx.receive("x", timeout=0),
        "spawn": lambda: ctx.spawn(kid, {"n": 0}),
        "send": lambda: ctx.send(ctx.task_id, "x", 1),
    }
    for what, make in calls.items():
        call = make()
        try:
            ctx.race(call)
            refused[what] = None
        except ripresa.ValueProfileError as exc:
            refused[what] = str(exc)
        finally:
            call.close()  # never awaited
    refused["quick"] = await ctx.step("quick", lambda: "ran")
    return refused


@app.task("spawn_deadlines", queue="waits")
async def spawn_deadlines(ctx: Context, p: dict[str, Any]) -> str:
    """Spawns a kid with deadlines (the enqueue option, contract section 5) on a queue no worker
    serves, so its start deadline stays on its row, and returns its id."""
    deadlines = ripresa.Deadlines(start=1.5, run=2.0005, total=60, progress=0.25)
    child = await ctx.spawn(kid, {"n": 1}, queue="deadlines_nobody", deadlines=deadlines)
    return str(child.task_id)
