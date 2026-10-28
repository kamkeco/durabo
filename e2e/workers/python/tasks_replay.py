"""Replay tasks for the re-review's regressions: the order durable calls take their sequence numbers
in, ``ctx.race``, exact failures and stored values. They register on the app of ``tasks.py`` and
record effects the same way; ``worker.py`` imports this module.
"""

from __future__ import annotations

import asyncio
import functools
from typing import Any

import ripresa
from ripresa import Context, SyncContext

from tasks import app, fx


def _named(ctx: Context, name: str) -> str:
    fx(ctx, name, "done")
    return name


def _fails() -> str:
    raise ValueError("caught")


@app.task("completed_any_order", queue="flow")
async def completed_any_order(ctx: Context, p: dict[str, Any]) -> list[str]:
    """Steps awaited through asyncio.as_completed, which schedules their coroutines in any order,
    after a caught failure and before a sleep. Each step takes its number when ``ctx.step`` is
    called, so the replay after the sleep agrees with the first run whatever runs first."""
    try:
        await ctx.step("fails", _fails)
    except ValueError:
        pass
    calls = [ctx.step(name, functools.partial(_named, ctx, name)) for name in "abcdefgh"]
    got = [await call for call in asyncio.as_completed(calls)]
    await ctx.sleep(float(p.get("secs", 0.2)))
    return sorted(got)


def _refused(call: Any) -> str:
    """What a durable call refused at the call raises, or "took a number" if it wasn't refused."""
    try:
        made = call()
    except ripresa.ValueProfileError as exc:
        return f"ValueProfileError({exc.field})"
    except ripresa.RipresaError as exc:
        return f"{type(exc).__name__}: {exc}"
    if asyncio.iscoroutine(made):
        made.close()
    return "took a number"


@app.task("nested_durable", queue="flow")
async def nested_durable(ctx: Context, p: dict[str, Any]) -> dict[str, str]:
    """Durable calls inside a step's function, sync or async, and a step named ``ripresa:...``:
    refused at the call, before they take a number, so the next step takes the number after."""

    async def nested_async() -> str:
        await asyncio.sleep(0)
        return _refused(lambda: ctx.step("inner", lambda: 1))

    def nested_sync() -> str:
        return _refused(lambda: ctx.sleep(1))

    out = {"async": await ctx.step("outer_async", nested_async)}
    out["sync"] = await ctx.step("outer_sync", nested_sync, timeout=5)
    out["reserved"] = _refused(lambda: ctx.step("ripresa:race", lambda: 1))
    out["next"] = await ctx.step("next", lambda: "ran")
    return out


@app.task("nested_durable_sync", queue="flow")
def nested_durable_sync(ctx: SyncContext, p: dict[str, Any]) -> dict[str, str]:
    out = {"sync": ctx.step("outer_sync", lambda: _refused(lambda: ctx.step("inner", lambda: 1)))}
    out["reserved"] = _refused(lambda: ctx.step("ripresa:mine", lambda: 1))
    out["next"] = ctx.step("next", lambda: "ran")
    return out
